"""运维 (Ops) AI 工具集 (Phase 1 S1.9 + Sprint 4-A 扩展).

**双通道运维专用** —— ``venue_aware=True`` 标记的工具, 显式接受 ``channel``
参数, 直接打到指定 adapter; 与一般"通道无感"工具不同 (架构 §4.5).

工具清单 (6 = 原 3 + Sprint 4-A 新 3)
====================================
1. ``check_channel_health``   —— 查询双通道健康 (只读, 任意角色)
2. ``query_channel_latency``  —— 查询双通道近期 latency 采样 (只读)
3. ``failover_channel``       —— 切换激活通道 (destructive, admin, WORM)
4. ``query_system_health`` (Sprint 4-A) —— 整体系统健康 (CPU / mem / disk / process)
5. ``restart_worker`` (Sprint 4-A) —— 重启 strategy_worker (destructive, admin, WORM)
6. ``flush_cache`` (Sprint 4-A) —— 清空 / 重建 AI 工具结果缓存 (destructive)

红线对应
========
- **R3 双通道并行不退化** (架构 §3.5):
  - 查询工具 ``check_channel_health`` / ``query_channel_latency`` **不修改路由**,
    可由任意 caller 调用.
  - ``failover_channel`` 走 ``VenueRouter.switch_to``, 重路由 + 重订阅, 同一
    交易所 venue (SH/SZ/BJ) 重定向到新 client; **已挂订单不受影响**.
- **admin 强校验** (架构 §3.5 Phase 1 S1.9 风险条目):
  ``failover_channel`` 设 ``rbac_scope=["admin"]``, ``require_confirmation=True``,
  ``audit_level="worm"``, ``rate_limit="2/min"`` (避免实盘通道抖动).
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.ops")


# ──────────────────────────────────────────────────────────────────
# 内部辅助
# ──────────────────────────────────────────────────────────────────


def _get_router() -> Any | None:
    try:
        from my_trader_pkg.execution.venue_router import get_router

        return get_router()
    except Exception:
        logger.debug("venue_router 不可用", exc_info=True)
        return None


def _list_channels_safe() -> list[str]:
    try:
        from my_trader_pkg.execution.venue_router import list_channels

        return list_channels()
    except Exception:
        return []


def _client_alive(client: Any) -> bool | None:
    """启发式: 看 client 是否有 ``is_connected`` / ``is_running`` 等方法且返回 True.

    XA-028 (2026-08-16): 没有任何健康字段可判时返回 ``None`` (未知) —— 不得
    谎报 alive (已断连但未摘除的 client 会被误报健康, 误导 failover 决策).
    """
    if client is None:
        return False
    for attr in ("is_connected", "is_running", "_connected"):
        val = getattr(client, attr, None)
        if val is True:
            return True
        if callable(val):
            alive = False
            try:
                alive = bool(val())
            except Exception:
                alive = False
            if alive:
                return True
    return None


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _check_channel_health(*, channel: str | None = None, **_: Any) -> dict[str, Any]:
    """查询通道健康状态.

    ``channel`` 不传 → 返回所有已注册通道; 传则仅该通道.
    """
    router = _get_router()
    if router is None:
        return _err("venue_router_unavailable", channels={})

    targets = [channel] if channel else list(router.known_channels)
    if channel and channel not in router.known_channels:
        return _err(
            f"unknown channel: {channel!r}",
            available_channels=list(router.known_channels),
        )

    out: dict[str, Any] = {}
    for ch in targets:
        clients = router._clients_by_channel.get(ch, {})
        data_client = clients.get("data")
        exec_client = clients.get("exec")
        out[ch] = {
            "active": (router.active_channel == ch),
            "has_data_client": data_client is not None,
            "has_exec_client": exec_client is not None,
            "data_client_alive": _client_alive(data_client),
            "exec_client_alive": _client_alive(exec_client),
            "data_client_type": type(data_client).__name__ if data_client else None,
            "exec_client_type": type(exec_client).__name__ if exec_client else None,
        }
    return _ok(
        active_channel=router.active_channel,
        channels=out,
        subscribed_count=len(router._subscribed_instruments),
    )


async def _query_channel_latency(*, channel: str | None = None, **_: Any) -> dict[str, Any]:
    """查询双通道近期 latency 采样.

    优先读 client 的 ``perf_stats`` / ``latency_summary``; 全空时返回
    ``available=false`` + ``degraded=true``, 避免伪装成完整观测.
    """
    router = _get_router()
    if router is None:
        return _err("venue_router_unavailable")

    targets = [channel] if channel else list(router.known_channels)
    if channel and channel not in router.known_channels:
        return _err(
            f"unknown channel: {channel!r}",
            available_channels=list(router.known_channels),
        )

    out: dict[str, Any] = {}
    any_sample = False
    for ch in targets:
        clients = router._clients_by_channel.get(ch, {})
        data_client = clients.get("data")
        exec_client = clients.get("exec")
        sample: dict[str, Any] = {"data": None, "exec": None}
        for kind, c in (("data", data_client), ("exec", exec_client)):
            if c is None:
                continue
            for attr in ("perf_stats", "latency_summary", "get_perf_stats"):
                stats = getattr(c, attr, None)
                if stats is None:
                    continue
                try:
                    val = stats() if callable(stats) else stats
                    if isinstance(val, dict):
                        sample[kind] = val
                        any_sample = True
                        break
                except Exception:
                    logger.debug("perf_stats 采样失败跳过: ch=%r kind=%r", ch, kind, exc_info=True)
                    continue
        out[ch] = sample
    return _ok(
        channels=out,
        available=any_sample,
        degraded=not any_sample,
        note=(
            None
            if any_sample
            else "无 client perf_stats; 请接 Prometheus 或在 adapter 暴露 latency_summary"
        ),
    )


async def _failover_channel(
    *,
    from_channel: str | None = None,
    to_channel: str,
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """切换激活通道 (调用 ``VenueRouter.switch_to``).

    - ``from_channel`` 选填用于乐观锁: 若与当前激活不一致则拒绝 (避免并发切换冲突)
    - ``to_channel`` 必填; 必须已注册
    - 返回 router 的 routing report (含 ``previous_channel`` / ``data_routed`` /
      ``resubscribed`` / ``warnings``)
    """
    if not to_channel:
        return _err("to_channel is required")
    if not reason:
        return _err("reason is required (用于审计与事后复盘)")

    router = _get_router()
    if router is None:
        return _err("venue_router_unavailable")

    current = router.active_channel
    if from_channel and from_channel != current:
        return _err(
            f"current_channel_mismatch: expected={from_channel!r} actual={current!r}",
            current_channel=current,
        )
    if to_channel not in router.known_channels:
        return _err(
            f"unknown to_channel: {to_channel!r}",
            available=list(router.known_channels),
        )

    try:
        report = router.switch_to(to_channel, operator="ai-agent")
    except Exception as e:
        logger.exception("failover_channel: switch_to 异常 (to=%s)", to_channel)
        return _err(f"switch_failed: {e}", to_channel=to_channel)

    # A-3 (audit 2026-07-24): 与 Web REST 路径对齐 —— engine 切成功后回写
    # trade_channel.json，避免 AI 切换后 UI 显示旧通道、重启被持久化值静默回滚。
    persist_ok = True
    persist_error = ""
    try:
        from my_trader_pkg.execution.trade_channel import get_manager

        get_manager().set_active(to_channel, operator="ai-agent")
    except Exception as e:
        persist_ok = False
        persist_error = str(e)
        logger.warning(
            "failover_channel: switch_to 已成功但持久化 trade_channel.json 失败: %s",
            e,
        )

    return _ok(
        from_channel=current,
        to_channel=to_channel,
        reason=reason[:500],
        report=report,
        persist_ok=persist_ok,
        persist_error=persist_error,
    )


# ──────────────────────────────────────────────────────────────────
# Sprint 4-A 新工具
# ──────────────────────────────────────────────────────────────────


async def _query_system_health(**_: Any) -> dict[str, Any]:
    """整体系统健康指标快照.

    返回字段
    --------
    - ``cpu_percent``: CPU 使用率 0-100
    - ``memory_percent``: 内存使用率 0-100
    - ``disk_percent``: 主盘使用率 0-100
    - ``process_count``: 当前进程数
    - ``uptime_sec``: 系统已运行秒
    - ``ai_service_alive``: ``MT_AI_SERVICE_URL`` 健康检查通过与否

    依赖 ``psutil`` (若不可用各字段为 None + warnings 列出原因).
    """
    payload: dict[str, Any] = {"warnings": []}

    try:
        import psutil

        payload["cpu_percent"] = round(psutil.cpu_percent(interval=0.1), 2)
        vm = psutil.virtual_memory()
        payload["memory_percent"] = round(vm.percent, 2)
        payload["memory_available_mb"] = round(vm.available / 1024 / 1024, 1)
        du = psutil.disk_usage("/")
        payload["disk_percent"] = round(du.percent, 2)
        payload["disk_free_gb"] = round(du.free / 1024 / 1024 / 1024, 2)
        payload["process_count"] = len(psutil.pids())
        payload["uptime_sec"] = int(__import__("time").time() - psutil.boot_time())
    except ImportError:
        payload["warnings"].append("psutil 未安装, 多数字段为 None")
    except Exception as e:
        payload["warnings"].append(f"psutil_error: {e}")

    # AI Service 自身健康: 优先 MT_AI_SERVICE_URL/healthz; 否则探 metrics 默认口
    try:
        import os
        import urllib.request

        url = os.environ.get("MT_AI_SERVICE_URL", "").strip()
        if not url:
            port = os.environ.get("MT_AI_METRICS_PORT", "9203").strip() or "9203"
            if port not in ("0", ""):
                url = f"http://127.0.0.1:{port}"
        if url:
            try:
                with urllib.request.urlopen(f"{url.rstrip('/')}/healthz", timeout=2) as resp:
                    payload["ai_service_alive"] = resp.status == 200
                    payload["ai_service_url"] = url
            except Exception:
                payload["ai_service_alive"] = False
                payload["ai_service_url"] = url
        else:
            payload["ai_service_alive"] = None
            payload["warnings"].append("MT_AI_SERVICE_URL / MT_AI_METRICS_PORT 未配置, 跳过自检")
    except Exception as e:
        payload["warnings"].append(f"ai_service_check_failed: {e}")

    return _ok(**payload)


async def _restart_worker(
    *,
    worker_name: str,
    reason: str = "",
    dry_run: bool = True,
    **_: Any,
) -> dict[str, Any]:
    """重启指定 strategy_worker / ai_service 进程.

    ⚠️ destructive: admin + 二次审批 + WORM 审计.
    默认 ``dry_run=True`` 仅返回会做什么, 不真重启.

    支持的 worker_name
    -----------------
    - ``strategy_worker``: HX strategy worker
    - ``ai_service``: AI Service
    - ``audit_uploader``: WORM uploader 本机进程 service
    """
    if not worker_name:
        return _err("worker_name is required")
    if not reason:
        return _err("reason is required (审计必填)")

    allowed = {"strategy_worker", "ai_service", "audit_uploader"}
    if worker_name not in allowed:
        return _err(
            f"unknown worker_name: {worker_name!r}",
            allowed=sorted(allowed),
        )

    # 映射到 本机进程 unit
    unit_map = {
        "strategy_worker": "hx-strategy-worker.service",
        "ai_service": "hx-ai-service.service",
        "audit_uploader": "hx-audit-worm-uploader.service",
    }
    unit = unit_map[worker_name]

    if dry_run:
        return _ok(
            worker_name=worker_name,
            unit=unit,
            dry_run=True,
            would_execute=f"本机进程控制 restart {unit}",
            reason=reason[:500],
            note="dry_run=False 后真重启",
        )

    # 真重启: 走 subprocess + 本机进程控制
    try:
        import asyncio
        import shutil

        if shutil.which("本机进程控制") is None:
            return _err("本机进程控制 不存在 (非 本机进程 系统), 不能远程重启")

        proc = await asyncio.create_subprocess_exec(
            "本机进程控制",
            "restart",
            unit,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
        rc = proc.returncode or 0
        if rc != 0:
            return _err(
                f"本机进程控制 restart 失败 (rc={rc})",
                stdout=stdout.decode("utf-8", errors="replace")[:500],
                stderr=stderr.decode("utf-8", errors="replace")[:500],
            )
        return _ok(
            worker_name=worker_name,
            unit=unit,
            rc=rc,
            reason=reason[:500],
            stdout=stdout.decode("utf-8", errors="replace")[:500],
        )
    except Exception as e:
        logger.exception("restart_worker 异常 (unit=%s)", unit)
        return _err(f"restart_failed: {e}", unit=unit)


async def _flush_cache(
    *,
    cache_name: str = "all",
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """清空 / 重建 AI 工具结果缓存.

    支持的 cache_name
    -----------------
    - ``ttl_cache`` / ``rag_cache``: 实测无缓存层, 返回 ``noop``
    - ``all`` (默认): 所有真实存在的缓存层 (当前为空)

    DSH 迁移 (2026-08-17): ``llm_cache`` 目标随 ``ml.llm_gateway`` 退役删除
    (自研 LLM 网关已下线, LLM 调用走 dsh), 该目标现按 unknown 处理.
    """
    if not reason:
        return _err("reason is required (审计必填)")

    targets = [] if cache_name == "all" else [cache_name]
    cleared: list[dict[str, Any]] = []
    failed = False

    for name in targets:
        if name in ("ttl_cache", "rag_cache"):
            # P2-20260524-01: ToolRegistry / RAGRetriever 实测无结果缓存层, 无可清对象.
            cleared.append({"name": name, "status": "noop", "detail": "该缓存层不存在, 无需清理"})
        else:
            failed = True
            cleared.append({"name": name, "status": "unsupported", "detail": "unknown cache_name"})

    if failed:
        return _err(
            "flush_cache 部分失败, 详见 cleared",
            cache_name=cache_name,
            cleared=cleared,
            reason=reason[:500],
        )
    return _ok(cache_name=cache_name, cleared=cleared, reason=reason[:500])


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册双通道运维 AI 工具 (Phase 1 S1.9)."""
    del dispatcher  # 未使用
    registry = get_tool_registry()

    # ── 1. check_channel_health ──────────────────────────────────────
    registry.register(
        ToolSchema(
            name="check_channel_health",
            description=(
                "查询双通道 (华鑫 tora / xtquant miniqmt) 健康状态. "
                "只读, 不修改路由; 任意角色可调用. "
                "返回每个 channel 的 data/exec client 存在与启发式可用性, "
                "以及当前激活的 channel id."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "channel": p(
                        "string",
                        "channel id (huaxin / xtquant_miniqmt); 不传 = 查全部",
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "active_channel": p("string"),
                    "channels": p("object"),
                    "subscribed_count": p("integer"),
                },
            },
            category="ops",
            latency_class="read_snapshot",
            venue_aware=True,
            rbac_scope=["trader", "pm", "admin"],
            tags=["双通道", "运维", "健康检查"],
            rate_limit="30/min",
        ),
        handler=_check_channel_health,
    )

    # ── 2. query_channel_latency ─────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_channel_latency",
            description=(
                "查询双通道近期 latency 采样 (PerfStats / latency_summary). "
                "Phase 1 仅返回 client 自带的统计; Phase 2 接 Prometheus 历史. "
                "只读; 任意角色可调用."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "channel": p("string", "channel id; 不传 = 查全部"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "active_channel": p("string"),
                    "channels": p("object"),
                    "note": p("string"),
                },
            },
            category="ops",
            latency_class="read_snapshot",
            venue_aware=True,
            rbac_scope=["trader", "pm", "admin"],
            tags=["双通道", "运维", "latency"],
            rate_limit="20/min",
        ),
        handler=_query_channel_latency,
    )

    # ── 3. failover_channel (destructive) ────────────────────────────
    registry.register(
        ToolSchema(
            name="failover_channel",
            description=(
                "切换激活通道. 重定向 SH/SZ/BJ → 新 client + 重订阅; "
                "**已挂订单不受影响**, 仅新订单走新通道. "
                "⚠️ destructive 操作: admin 权限 + 二次审批 + WORM 审计. "
                "from_channel 选填用于乐观锁 (与当前不一致则拒绝, 避免并发切换冲突). "
                "reason 必填用于事后复盘. rate_limit 严格至 2/min 防止实盘通道抖动."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "from_channel": p("string", "期望当前激活的 channel (乐观锁)"),
                    "to_channel": p("string", "目标 channel id"),
                    "reason": p("string", "切换原因 (≤500 字, 必填)"),
                },
                "required": ["to_channel", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "from_channel": p("string"),
                    "to_channel": p("string"),
                    "reason": p("string"),
                    "report": p("object"),
                    "error": p("string"),
                },
            },
            category="ops",
            latency_class="ai_decision",
            side_effect="destructive",
            venue_aware=True,
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            rollback_tool="failover_channel",
            tags=["双通道", "切换", "destructive", "需审批", "admin"],
            rate_limit="2/min",
        ),
        handler=_failover_channel,
    )

    # ── 4. query_system_health (Sprint 4-A) ──────────────────────────
    registry.register(
        ToolSchema(
            name="query_system_health",
            description=(
                "整体系统健康快照: CPU / 内存 / 磁盘 / 进程数 / uptime / AI Service alive. "
                "依赖 psutil; 缺失时各字段为 None + warnings 列出原因. 只读, 任意角色可用."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "cpu_percent": p("number"),
                    "memory_percent": p("number"),
                    "memory_available_mb": p("number"),
                    "disk_percent": p("number"),
                    "disk_free_gb": p("number"),
                    "process_count": p("integer"),
                    "uptime_sec": p("integer"),
                    "ai_service_alive": p("boolean"),
                    "warnings": p("array"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="ops",
            latency_class="read_snapshot",
            tags=["系统健康", "CPU", "内存", "磁盘"],
            rate_limit="30/min",
        ),
        handler=_query_system_health,
    )

    # ── 5. restart_worker (Sprint 4-A, destructive) ──────────────────
    registry.register(
        ToolSchema(
            name="restart_worker",
            description=(
                "重启指定 worker / 服务. ⚠️ destructive: admin + 审批 + WORM. "
                "支持 strategy_worker / ai_service / audit_uploader. "
                "默认 dry_run=true 仅返回 would_execute, dry_run=false 真重启 (本机进程控制 restart). "
                "reason 必填用于事后复盘. rate_limit 严格至 5/min."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "worker_name": p(
                        "string",
                        "worker 名",
                        enum=["strategy_worker", "ai_service", "audit_uploader"],
                    ),
                    "reason": p("string", "重启原因 ≤500 字, 必填"),
                    "dry_run": p("boolean", "true=只返回计划, false=真重启", default=True),
                },
                "required": ["worker_name", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "worker_name": p("string"),
                    "unit": p("string"),
                    "dry_run": p("boolean"),
                    "would_execute": p("string"),
                    "rc": p("integer"),
                    "stdout": p("string"),
                    "stderr": p("string"),
                    "reason": p("string"),
                    "error": p("string"),
                },
            },
            category="ops",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            tags=["重启", "本机进程", "destructive", "需审批", "admin"],
            rate_limit="5/min",
        ),
        handler=_restart_worker,
    )

    # ── 6. flush_cache (Sprint 4-A, destructive) ─────────────────────
    registry.register(
        ToolSchema(
            name="flush_cache",
            description=(
                "清空 AI 工具 / LLM / RAG 缓存. ⚠️ destructive: admin + 审批 + WORM. "
                "cache_name 支持 llm_cache / all (默认); ttl_cache / rag_cache 当前"
                "无结果缓存层返回 noop. reason 必填. 仅清缓存, 不动持久化数据."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "cache_name": p(
                        "string",
                        "缓存名",
                        enum=["ttl_cache", "llm_cache", "rag_cache", "all"],
                        default="all",
                    ),
                    "reason": p("string", "清缓存原因 ≤500 字, 必填"),
                },
                "required": ["reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "cache_name": p("string"),
                    "cleared": p("array"),
                    "reason": p("string"),
                    "error": p("string"),
                },
            },
            category="ops",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            tags=["缓存", "清空", "destructive", "需审批", "admin"],
            rate_limit="10/min",
        ),
        handler=_flush_cache,
    )

    logger.info(
        "AI 运维工具已注册 (6 个: 2 只读 + 1 destructive + Sprint 4-A 1 只读 + 2 destructive)"
    )


__all__ = ["register_all"]
