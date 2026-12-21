"""B21 配置变更审计模块.

监听 ConfigManager 热重载事件，将配置变更发射为 CAT_CONFIG 审计事件。
支持：
- 全量 key 监听（subscribe "*"）
- 敏感 key 脱敏（password/secret/token 等不记录新值）
- 变更来源标记（hot_reload / runtime_set / api_call）
- 批量变更聚合（同一次 reload 的多 key 合并为一条事件）

设计原则：
- 订阅式接入，不侵入 ConfigManager 核心逻辑
- fail-safe：回调异常仅 debug 日志
- 脱敏优先：宁可漏记不可泄露
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

logger = logging.getLogger("hx.config_audit")

# 敏感 key 模式（小写匹配）
#
# 2026-09-21 补登记 webhook / dsn —— **实测泄漏，非推断**：
#   本模块是 CAT_CONFIG 配置变更审计事件的**最后一道脱敏防线**（下游
#   `common/audit.py` 的 `sanitize_dict` 判定的是 payload 顶层键 `old`/`new`，
#   对这里放行的值兜不住）。实测两条出口：
#     alert.feishu_webhook → https://open.feishu.cn/open-apis/bot/v2/hook/<uuid>
#     error_reporting.dsn  → http://<public_key>@<host>/1
#   二者皆为完整凭据（webhook token 泄漏 ⇒ 可向该群投递伪造告警；DSN 泄漏
#   ⇒ 可向该项目注入事件），却在补登记前 `_is_sensitive` 恒判 False ⇒
#   明文进审计事件。
#   注：本表自 AUD-05（2026-10-01）起改为 **ConfigManager._SENSITIVE_KEY_SUBSTRINGS
#   单源 ∪ 地板集** —— manager 侧新增敏感词根自动传导到本审计防线（2026-09-21
#   泄漏教训的复发模式即「只补 manager 漏迁 auditor」）；地板集保证既有钉子
#   契约与 auditor 独有形态不被 manager 侧收缩破坏。
#   刻意保留 `_MASK = "***REDACTED***"` 形态不动 —— 既有钉子测试断言该字面量。
try:  # import 失败时地板集兜底（config_change_auditor 不应拖垮宿主）
    from my_trader_pkg.configs.manager import ConfigManager as _CM

    _MANAGER_SENSITIVE: frozenset[str] = frozenset(_CM._SENSITIVE_KEY_SUBSTRINGS)
except Exception:  # BLE001 已在 ruff ignore 列表
    _MANAGER_SENSITIVE = frozenset()

_SENSITIVE_FLOOR: frozenset[str] = frozenset(
    {
        "password",
        "secret",
        "token",
        "api_key",
        "apikey",
        "private_key",
        "credential",
        "jwt",
        "webhook",
        "dsn",
    }
)

_SENSITIVE_PATTERNS: frozenset[str] = _MANAGER_SENSITIVE | _SENSITIVE_FLOOR

_MASK = "***REDACTED***"


def _is_sensitive(key: str) -> bool:
    """判断 key 是否为敏感配置."""
    lower = key.lower()
    return any(p in lower for p in _SENSITIVE_PATTERNS)


def _mask_value(key: str, value: Any) -> Any:
    """敏感 key 的值脱敏."""
    if _is_sensitive(key):
        return _MASK
    return value


class ConfigChangeAuditor:
    """配置变更审计器.

    Parameters
    ----------
    emitter : object | None
        DynAuditEmitter 实例.
    batch_window_sec : float
        批量聚合窗口（秒），窗口内的变更合并为一条事件.
    """

    def __init__(
        self,
        emitter: Any | None = None,
        *,
        batch_window_sec: float = 2.0,
    ) -> None:
        self._emitter = emitter
        self._batch_window = batch_window_sec
        self._lock = threading.Lock()
        self._pending: list[dict[str, Any]] = []
        self._last_flush_ts: float = time.time()
        self._change_count: int = 0
        self._flush_count: int = 0
        # AUD-04: 滞留期到点强制 flush 的 daemon 定时器（重复变更重置）
        # IND-11 (独立审计 #6874): 本行连同 _arm_batch_timer / _on_batch_timer_fire /
        # _flush_unlocked 的撤销臂曾被 327021542「重建 AUD-05 单源∪地板集（修 CRLF）」
        # 整段误删 —— AUD-04 的 P2 缺陷原地复活（孤立配置变更永久滞留 pending，
        # 进程退出即丢「谁改了配置」审计事件），且本 PR 自己的钉子
        # test_aud04_isolated_change_flushed_by_timer 转红（实测 3/3 稳定红）。
        # 按 git_concurrent_delivery §8「互补的两半 → 保留双方」复原。
        self._batch_timer: threading.Timer | None = None

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def change_count(self) -> int:
        """累计捕获变更次数."""
        return self._change_count

    @property
    def flush_count(self) -> int:
        """累计发射事件次数."""
        return self._flush_count

    # ── 订阅接入 ─────────────────────────────────────────────────

    def install(self, config_manager: Any) -> None:
        """将审计回调注册到 ConfigManager.

        Parameters
        ----------
        config_manager : ConfigManager
            目标配置管理器实例.
        """
        config_manager.subscribe("*", self._on_config_change)
        logger.info("ConfigChangeAuditor 已注册到 ConfigManager")

    # ── 回调入口 ─────────────────────────────────────────────────

    def on_change(self, key: str, old_value: Any, new_value: Any, source: str = "unknown") -> None:
        """记录一次配置变更.

        Parameters
        ----------
        key : str
            配置键.
        old_value : Any
            旧值.
        new_value : Any
            新值.
        source : str
            变更来源（hot_reload / runtime_set / api_call）.
        """
        change = {
            "key": key,
            "old": _mask_value(key, old_value),
            "new": _mask_value(key, new_value),
            "source": source,
            "ts": time.time(),
        }
        with self._lock:
            self._pending.append(change)
            self._change_count += 1
            # 超过窗口则立即 flush
            now = time.time()
            if now - self._last_flush_ts >= self._batch_window:
                self._flush_unlocked()
            else:
                # AUD-04 (anchor-wave3): 聚合窗口无到期机制 —— 孤立变更（改一次
                # 后无后续变更）无限滞留 pending（进程退出即丢失审计事件）。
                # 滞留期挂 daemon 定时器到点强制 flush（重复变更重置定时器）。
                self._arm_batch_timer()

    # ── 手动 flush ───────────────────────────────────────────────

    def flush(self) -> None:
        """强制 flush 待处理变更."""
        with self._lock:
            self._flush_unlocked()

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回状态快照."""
        with self._lock:
            return {
                "change_count": self._change_count,
                "flush_count": self._flush_count,
                "pending_count": len(self._pending),
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _on_config_change(self, key: str, old_value: Any, new_value: Any) -> None:
        """ConfigManager 订阅回调."""
        try:
            self.on_change(key, old_value, new_value, source="hot_reload")
        except Exception:
            logger.debug("config_audit callback error", exc_info=True)

    def _arm_batch_timer(self) -> None:
        """AUD-04: 滞留期挂 daemon 定时器，到点强制 flush（持锁调用）.

        孤立配置变更（改一次后无后续变更）旧实现无限滞留 pending —— 仅内存,
        进程退出即丢失审计事件（「谁改了配置」承诺失效）。重复变更重置定时器,
        到点时持锁 flush（与窗口路径同锁序, 无竞态）。
        """
        if self._batch_timer is not None:
            self._batch_timer.cancel()
        timer = threading.Timer(self._batch_window, self._on_batch_timer_fire)
        timer.daemon = True
        timer.name = "config-audit-batch-timer"
        self._batch_timer = timer
        timer.start()

    def _on_batch_timer_fire(self) -> None:
        """定时器到点：若仍有滞留 pending 则强制发射."""
        with self._lock:
            self._batch_timer = None
            if self._pending:
                self._flush_unlocked()

    def _flush_unlocked(self) -> None:
        """在持锁状态下 flush（调用方必须持有 _lock）."""
        # AUD-04: flush 即撤销到点定时器（pending 已清, 无需再触发）
        timer = self._batch_timer
        self._batch_timer = None
        if timer is not None:
            timer.cancel()
        if not self._pending:
            return
        changes = self._pending[:]
        self._pending.clear()
        self._last_flush_ts = time.time()
        self._flush_count += 1

        # 发射聚合事件
        if self._emitter is not None:
            try:
                self._emitter.emit(
                    category="CONFIG",
                    event="CONFIG_CHANGE",
                    severity="INFO",
                    payload={
                        "changes": changes,
                        "count": len(changes),
                        "keys": [c["key"] for c in changes],
                    },
                )
            except Exception:
                logger.debug("config_audit emit error", exc_info=True)


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_auditor: ConfigChangeAuditor | None = None
_global_lock = threading.Lock()


def get_config_change_auditor(**kwargs: Any) -> ConfigChangeAuditor:
    """获取全局 ConfigChangeAuditor 单例."""
    global _global_auditor
    if _global_auditor is None:
        with _global_lock:
            if _global_auditor is None:
                _global_auditor = ConfigChangeAuditor(**kwargs)
    return _global_auditor


def reset_config_change_auditor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_auditor
    with _global_lock:
        _global_auditor = None


__all__ = [
    "ConfigChangeAuditor",
    "get_config_change_auditor",
    "reset_config_change_auditor_for_tests",
]
