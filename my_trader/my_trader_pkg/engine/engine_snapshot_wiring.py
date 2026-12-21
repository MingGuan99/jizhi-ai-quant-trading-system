"""B7 Engine 快照接线模块.

将 EngineContext 中的风控守卫组件自动接线到 EngineSnapshot，
支持 snapshot/restore 和 get_state/set_state 两种接口适配.

提供：
- wire_snapshot_providers: 自动发现并注册快照提供者
- startup_restore: 启动时恢复（fail-safe 语义）
- periodic_snapshot: 定期快照循环
- SnapshotDaemon: 快照守护线程管理器
- wire_and_restore: 一键接线+恢复便捷入口
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import Any, Callable

from my_trader_pkg.common.dyn_audit import CAT_META, SEV_ERROR, SEV_INFO, get_dyn_audit_emitter

logger = logging.getLogger(__name__)

# ── 名称映射 ─────────────────────────────────────────────────────────

# R8 工程债三项设计稿 §1.4：守卫键统一加 ``guard:`` 前缀，与直连键
# （``hft_strategy_state:*`` 走 save() 无代际形态）物理隔离，杜绝同一张
# snapshots 表混存两代际语义被 restore_all 整体拒绝的连坐面。
# 每账户实例（DLG/EPG/CB）带 ``:<account_id>`` 后缀；组合级单例（NEG/FF）无后缀。
GUARD_KEY_PREFIX = "guard:"


def _is_critical_restore_key(key: str) -> bool:
    """分级恢复的拒启键判定（§1.5c）：熔断器键（含每账户后缀变体）失败 = 拒启.

    资金安全红线（防重启洗熔断）；其余守卫键失败 = 告警降级继续（状态可重建）。
    """
    cb_key = GUARD_KEY_PREFIX + "circuit_breaker"
    return key == cb_key or key.startswith(cb_key + ":")


_GUARD_KEYS: list[str] = [
    "daily_loss_guard",
    "circuit_breaker",
    "engine_position_guard",
    "net_exposure_guard",
    "sector_exposure_guard",
    "fat_finger_guard",
]

_NAME_MAP: dict[str, str] = {
    "daily_loss_guard": "日内亏损守卫",
    "circuit_breaker": "熔断器",
    "engine_position_guard": "仓位守卫",
    "net_exposure_guard": "净敞口守卫",
    "sector_exposure_guard": "行业敞口守卫",
    "fat_finger_guard": "肥手指守卫",
}


def _base_guard_name(reg_key: str) -> str:
    """从注册键取守卫基名（guard:daily_loss_guard:ACCT1 → daily_loss_guard）."""
    body = reg_key[len(GUARD_KEY_PREFIX) :] if reg_key.startswith(GUARD_KEY_PREFIX) else reg_key
    return body.split(":", 1)[0]


def _register_component(
    reg_key: str,
    component: Any,
    snapshot: Any,
    providers: list[SnapshotProvider],
) -> bool:
    """按接口对检测并注册单个守卫组件；不支持的接口返回 False.

    接口优先级：snapshot()/restore() 直连 → get_state()/set_state() 适配
    （五守卫实现的是后者；SectorExposure 的报告性 snapshot() 无 restore
    不成对 → 跳过，设计稿 §1.2 决策 2）。
    """
    if component is None:
        return False
    if callable(getattr(component, "snapshot", None)) and callable(
        getattr(component, "restore", None)
    ):
        snapshot_fn = component.snapshot
        restore_fn = component.restore
    elif callable(getattr(component, "get_state", None)) and callable(
        getattr(component, "set_state", None)
    ):
        snapshot_fn = component.get_state
        restore_fn = component.set_state
    else:
        return False

    snapshot.register_provider(reg_key, snapshot_fn)
    snapshot.register_restorer(reg_key, restore_fn)
    providers.append(
        SnapshotProvider(
            key=reg_key,
            name=_NAME_MAP.get(_base_guard_name(reg_key), _base_guard_name(reg_key)),
            snapshot_fn=snapshot_fn,
            restore_fn=restore_fn,
            component=component,
        )
    )
    return True


# ── 数据结构 ─────────────────────────────────────────────────────────


@dataclass
class SnapshotProvider:
    """快照提供者描述."""

    key: str
    name: str
    snapshot_fn: Callable[[], dict]
    restore_fn: Callable[[dict], None]
    component: Any = None


# ── 内部工具 ─────────────────────────────────────────────────────────


def _emit_meta(event: str, severity: str = SEV_INFO, payload: dict[str, Any] | None = None) -> None:
    """发射 META 类审计事件（fail-safe）."""
    try:
        emitter = get_dyn_audit_emitter()
        emitter.emit(
            category=CAT_META,
            event=event,
            severity=severity,
            payload=payload or {},
        )
    except Exception:
        logger.debug("META 审计事件发射失败，按 fail-safe 忽略: %r", event, exc_info=True)
        pass


# ── 快照活性标志（拒启证据保护，审计 B2） ─────────────────────────────
# 周期快照守护确实启动过才算「引擎带守卫快照运行」；拒启路径（熔断器键恢复
# 失败 raise）不置位 → main() finally 不补存 → DB 拒启证据不被全新态覆盖。
_GUARD_SNAPSHOT_ACTIVE = threading.Event()


def mark_guard_snapshot_active() -> None:
    """标记守卫快照守护已启动（由引擎装配点在 daemon.start() 后调用）."""
    _GUARD_SNAPSHOT_ACTIVE.set()


def guard_snapshot_was_active() -> bool:
    """守卫快照守护是否启动过（进程生命周期内; 测试用 reset 复位）."""
    return _GUARD_SNAPSHOT_ACTIVE.is_set()


def reset_guard_snapshot_active_for_tests() -> None:
    _GUARD_SNAPSHOT_ACTIVE.clear()


# ── 核心函数 ─────────────────────────────────────────────────────────


def wire_snapshot_providers(ctx: Any, snapshot: Any) -> list[SnapshotProvider]:
    """自动发现 ctx 中的守卫组件并注册到 snapshot（ctx 适配形态）.

    支持两种接口：snapshot()/restore() 直连、get_state()/set_state() 适配；
    不支持任何快照接口的组件静默跳过。
    """
    providers: list[SnapshotProvider] = []
    for key in _GUARD_KEYS:
        _register_component(GUARD_KEY_PREFIX + key, getattr(ctx, key, None), snapshot, providers)

    # 发 META/SNAPSHOT_WIRED 事件
    _emit_meta("SNAPSHOT_WIRED", SEV_INFO, {"provider_count": len(providers)})

    return providers


def wire_guard_entries(snapshot: Any, entries: list[tuple[str, Any]]) -> list[SnapshotProvider]:
    """按 (注册键, 组件) 清单注册守卫快照（生产装配形态，v2）.

    生产引擎的守卫家（审计实证 2026-09-07）：DLG/EPG 每账户实例挂
    exec_client/bridge、NEG 组合级单例、CB 每账户挂 exec_client、FF 全局
    单例——EngineContext 容器在生产从未 set（未完成的迁移设计），ctx 形态
    接不到任何守卫。本函数与 ``build_guard_snapshot_entries`` 配对，从真实
    家收集实例并以账户后缀键注册。
    """
    providers: list[SnapshotProvider] = []
    for reg_key, component in entries:
        _register_component(reg_key, component, snapshot, providers)
    _emit_meta("SNAPSHOT_WIRED", SEV_INFO, {"provider_count": len(providers)})
    return providers


def build_guard_snapshot_entries(
    guards_by_account: dict[str, dict[str, Any]] | None = None,
    exec_clients_by_account: dict[str, Any] | None = None,
) -> list[tuple[str, Any]]:
    """从生产装配的真实家收集守卫快照实例清单（(注册键, 组件) 对）.

    - DLG/EPG：每账户实例（wire_multi_account_guards 返回值的
      ``daily_loss`` / ``engine_position`` 键）→ ``guard:*:<account_id>``
    - NEG：组合级单例 get_net_exposure_guard()（每账户注入同一实例，取首见）
      → ``guard:net_exposure_guard``
    - FF：全局单例 get_fat_finger_guard() → ``guard:fat_finger_guard``
    - CB：每 exec client 的 ``_circuit_breaker``（缺位跳过）+ 模块级全局
      fallback（若已被创建）→ ``guard:circuit_breaker:<account_id>`` / ``:global``
    - SectorExposure：不入（设计稿 §1.2，报告性 snapshot 保留原用途）
    """
    entries: list[tuple[str, Any]] = []
    neg_seen: Any = None
    for account_id, guards in (guards_by_account or {}).items():
        dlg = guards.get("daily_loss")
        if dlg is not None:
            entries.append((f"{GUARD_KEY_PREFIX}daily_loss_guard:{account_id}", dlg))
        epg = guards.get("engine_position")
        if epg is not None:
            entries.append((f"{GUARD_KEY_PREFIX}engine_position_guard:{account_id}", epg))
        if neg_seen is None and guards.get("net_exposure") is not None:
            neg_seen = guards["net_exposure"]
    if neg_seen is not None:
        entries.append((GUARD_KEY_PREFIX + "net_exposure_guard", neg_seen))

    for account_id, ec in (exec_clients_by_account or {}).items():
        # hasattr+直访（code_debt_private_getattr 按文件棘轮为 0，禁 getattr 私有键）
        cb = ec._circuit_breaker if hasattr(ec, "_circuit_breaker") else None
        if cb is not None:
            entries.append((f"{GUARD_KEY_PREFIX}circuit_breaker:{account_id}", cb))

    try:
        from my_trader_pkg.adapters.common import circuit_breaker as _cb_mod

        if _cb_mod._CB is not None:
            entries.append((f"{GUARD_KEY_PREFIX}circuit_breaker:global", _cb_mod._CB))
    except Exception as e:
        logger.debug("全局 fallback 熔断器快照收集失败(跳过): %s", e)

    try:
        from my_trader_pkg.risk.fat_finger_guard import get_fat_finger_guard

        entries.append((GUARD_KEY_PREFIX + "fat_finger_guard", get_fat_finger_guard()))
    except Exception as e:
        logger.debug("FatFingerGuard 快照收集失败(跳过): %s", e)

    return entries


def startup_restore(providers: list[SnapshotProvider], snapshot: Any) -> bool:
    """启动时恢复所有 provider 的状态（分级恢复，设计稿 §1.5c）.

    第八轮 G3-1 修复 (2026-09-06): 委托 ``EngineSnapshot.restore_all()``,
    消灭本函数原先自建的「逐 key load + 逐 provider restore」第二恢复路径——
    旧路径绕过 restore_all 的**代际一致性校验**, 跨轮部分失败的快照
    (guard A 来自 g1 代、guard B 来自 g2 代)会被静默混合恢复。

    分级语义（R8 工程债三项设计稿 §1.5c · 推荐口径落地）：
    - 无 providers → True（全新启动）
    - 无历史快照的 key → 该 key True（跳过）
    - **熔断器键恢复失败 → 整体 False（拒绝启动）**——资金安全红线：
      CB.set_state 自身 fail-closed（损坏→OPEN 全新冷却），本键 False
      意味着快照基础设施层故障（DB 不可读/代际不一致整体拒绝），宁拒不启
    - 其余守卫键失败 → ERROR 告警降级继续（状态可重建），整体 True
    - 代际不一致 → restore_all 全键 False → 熔断器键随之 False → 拒启；
      唯一例外是「无冷却证据」（CLOSED/零失败/无试探进度）的熔断器键, restore_all 视同
      无快照（2026-12-04 data-only ↔ 交易模式切换拒启修复）
    """
    if not providers:
        return True

    try:
        # ES-1 (audit 2026-09-16): restore 前剪枝陈旧守卫键 —— provider 集合跨运行
        # 变化（账户移除/全局熔断器本次未创建）时旧代际行残留, 毒化 restore_all
        # 的代际一致性校验致拒启且无法自愈（详见 EngineSnapshot.prune_keys_except）。
        if hasattr(snapshot, "prune_keys_except"):
            snapshot.prune_keys_except({p.key for p in providers})
        results = snapshot.restore_all()
    except Exception as e:
        logger.error(f"快照恢复失败 (restore_all 异常): {e}")
        _emit_meta(
            "SNAPSHOT_RESTORE",
            SEV_ERROR,
            {"success": False, "error": str(e)},
        )
        return False

    failed = [k for k, v in (results or {}).items() if not v]
    critical_failed = [k for k in failed if _is_critical_restore_key(k)]
    degraded = [k for k in failed if not _is_critical_restore_key(k)]
    ok = not critical_failed
    if critical_failed:
        logger.error(
            f"守卫快照恢复失败(熔断器键, 拒绝启动): failed_keys={critical_failed} "
            f"degraded_keys={degraded}"
        )
    if degraded:
        logger.error(f"守卫快照恢复失败(非熔断器键, 告警降级继续): degraded_keys={degraded}")
    _emit_meta(
        "SNAPSHOT_RESTORE",
        SEV_INFO if ok else SEV_ERROR,
        {"success": ok, "results": results, "degraded_keys": degraded},
    )
    return ok


def periodic_snapshot(
    providers: list[SnapshotProvider],
    snapshot: Any,
    interval_s: float,
    stop_event: threading.Event,
) -> None:
    """定期快照循环，直到 stop_event 被设置.

    每 interval_s 秒调用 snapshot.snapshot_all() 并发 META/SNAPSHOT_TAKEN 事件.
    """
    while not stop_event.is_set():
        stop_event.wait(interval_s)
        if stop_event.is_set():
            break
        ok = snapshot.snapshot_all()
        _emit_meta(
            "SNAPSHOT_TAKEN",
            SEV_INFO if ok else SEV_ERROR,
            {"provider_count": len(providers), "success": bool(ok)},
        )


class SnapshotDaemon:
    """快照守护线程管理器.

    封装 periodic_snapshot 的线程生命周期，
    提供 start/stop/is_running/snapshot_count 接口.
    """

    def __init__(
        self,
        snapshot: Any,
        providers: list[SnapshotProvider],
        interval_s: float = 60.0,
    ) -> None:
        self._snapshot = snapshot
        self._providers = providers
        self._interval_s = interval_s
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._snapshot_count = 0

    @property
    def is_running(self) -> bool:
        """守护线程是否在运行."""
        return self._thread is not None and self._thread.is_alive()

    @property
    def snapshot_count(self) -> int:
        """累计快照次数."""
        return self._snapshot_count

    def start(self) -> None:
        """启动守护线程（重复调用安全忽略）."""
        if self.is_running:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="snapshot-daemon",
            daemon=True,
        )
        self._thread.start()
        _emit_meta("SNAPSHOT_DAEMON_START", SEV_INFO, {"interval_s": self._interval_s})

    def stop(self) -> None:
        """停止守护线程."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        _emit_meta("SNAPSHOT_DAEMON_STOP", SEV_INFO, {"snapshot_count": self._snapshot_count})

    def _run_loop(self) -> None:
        """守护线程主体."""
        while not self._stop_event.is_set():
            self._stop_event.wait(self._interval_s)
            if self._stop_event.is_set():
                break
            ok = self._snapshot.snapshot_all()
            # 第八轮 G3 修复: 失败轮不计成功数、META 事件带 success:false,
            # 不再「快照在正常滚动」假象。
            if ok:
                self._snapshot_count += 1
            _emit_meta(
                "SNAPSHOT_TAKEN",
                SEV_INFO if ok else SEV_ERROR,
                {"provider_count": len(self._providers), "success": bool(ok)},
            )


def wire_and_restore(ctx: Any, snapshot: Any) -> tuple[list[SnapshotProvider], bool]:
    """一键接线 + 启动恢复.

    Returns
    -------
    tuple[list[SnapshotProvider], bool]
        (providers 列表, 恢复是否成功)
    """
    providers = wire_snapshot_providers(ctx, snapshot)
    success = startup_restore(providers, snapshot)
    return providers, success


__all__ = [
    "GUARD_KEY_PREFIX",
    "SnapshotDaemon",
    "SnapshotProvider",
    "build_guard_snapshot_entries",
    "guard_snapshot_was_active",
    "mark_guard_snapshot_active",
    "periodic_snapshot",
    "reset_guard_snapshot_active_for_tests",
    "startup_restore",
    "wire_and_restore",
    "wire_guard_entries",
    "wire_snapshot_providers",
]
