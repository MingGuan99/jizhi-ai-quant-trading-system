"""REST API 路由模块 —— 从 app.py 抽取，按功能分组。

使用 APIRouter 并通过 app.include_router() 注册到主应用。
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import json
import logging
import math
import re as _re
import shutil
import tempfile
import threading
import time as _time
from collections import defaultdict
from pathlib import Path
from typing import Any, Literal, TypedDict

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel as _BaseModel
from pydantic import Field as _Field
from starlette.background import BackgroundTask

from my_trader_pkg import terminal_auth_state
from my_trader_pkg.common.engine_start_failure import read_engine_start_failure
from my_trader_pkg.common.miniqmt_launch import (
    MAX_MANUAL_RETRIES,
    MINIQMT_LAUNCH_DIR_ENV,
    MiniQmtLaunchHealth,
    read_launch_health,
    request_launch_retry,
)
from my_trader_pkg.common.strategy_id import STRATEGY_ID_RE as _STRATEGY_ID_RE
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.env_utils import env_int, env_str, env_str_raw

try:
    from my_trader_pkg.ipc import messages

    from .. import ipc_bridge
    from ..audit_log import write_audit_log
    from ..auth import (
        User,
        auth_state_error,
        authenticate_user,
        create_access_token,
        get_current_user,
        must_change_required,
        refresh_access_token,
        require_admin,
        require_admin_or_open_read,
        require_operator,
        require_trade,
        revoke_jti,
        verify_jwt_token,
    )
    from ..auth import (
        change_password as change_password_impl,
    )
    from ..config import config
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, classify_quote_state, get_bridge
    from ..risk_summary import compute_risk_summary
    from ..schemas import (
        AuthConfigOut,
        AuthMeOut,
        AuthTokenOut,
        CommandCancelOrderRequest,
        CommandClosePositionRequest,
        CommandReversePositionRequest,
        CommandStrategyRequest,
        CommandSubmitOrderRequest,
        DataStore,
        EngineStatusOut,
        LoginRequest,
        LogoutOut,
        SystemConfigOut,
    )
    from ..ws_manager import AlertManager, SystemMetricsCollector, WebSocketManager
except ImportError:
    from my_trader_pkg.ipc import messages
    from web_monitor import ipc_bridge
    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import (
        User,
        auth_state_error,
        authenticate_user,
        create_access_token,
        get_current_user,
        must_change_required,
        refresh_access_token,
        require_admin,
        require_admin_or_open_read,
        require_operator,
        require_trade,  # 审计修复 (2026-06-19): 主块有、兜底块漏导 → 兜底分支被取时
        # 模块在 def cmd_cancel_order(... = Depends(require_trade)) 求值即 NameError,
        # 整个 api 路由(含 login)无法导入。两个 import 块必须导入相同名字集合。
        revoke_jti,
        verify_jwt_token,
    )
    from web_monitor.auth import (
        change_password as change_password_impl,
    )
    from web_monitor.config import config
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, classify_quote_state, get_bridge
    from web_monitor.risk_summary import compute_risk_summary
    from web_monitor.schemas import (
        AuthConfigOut,
        AuthMeOut,
        AuthTokenOut,
        CommandCancelOrderRequest,
        CommandClosePositionRequest,
        CommandReversePositionRequest,
        CommandStrategyRequest,
        CommandSubmitOrderRequest,
        DataStore,
        EngineStatusOut,
        LoginRequest,
        LogoutOut,
        SystemConfigOut,
    )
    from web_monitor.ws_manager import AlertManager, SystemMetricsCollector, WebSocketManager

logger = logging.getLogger(__name__)

from web_monitor.public_error import internal_http, public_error_text

api_router = APIRouter(tags=["api"])

# 共享全局变量 —— 由 app.py 在 lifespan 中注入
_data_store: DataStore | None = None
_ws_manager: WebSocketManager | None = None
_metrics_collector: SystemMetricsCollector | None = None
_alert_manager: AlertManager | None = None

_INSTRUMENT_ID_RE = _re.compile(
    r"^[A-Za-z0-9_\-]{1,32}\.(SH|SZ|BJ|SSE|SZSE|BJE|CFFEX|DCE|SHFE|CZCE|GFEX)$"
)
# MT_INTEL_DATA_DIR 缺省 —— 仓库根锚定，与 intel 侧（intel/config.py _REPO_ROOT、
# intel/heartbeat.py）同式；drift 审计 CD-2 (20260915)：原 CWD 相对
# `Path("data")/"intel"` 在 web_monitor 以非 my_trader/ 为 CWD 启动时指错目录，
# 5 个 ebb/回放只读端点全部 available=False 假象。
_INTEL_DATA_DIR_DEFAULT = Path(__file__).resolve().parents[2] / "data" / "intel"
from my_trader_pkg.common.tz_utils import CN_TZ


def _resolve_intel_data_dir(raw: str) -> Path:
    """校验 Web 读侧与独立 STATE 的 intel 落点一致。

    实现唯一权威已收编到 ``web_monitor.intel_state.resolve_intel_data_dir``
    （2026-10-15：intel_morning / intel_st / intel_themes 三处同型 guard 漏网后
    统一，禁止第二份实现）。本名保留为薄壳，供既有钉子
    （``tests/test_runtime_state_root_r9.py``）与 5 个 ebb/回放只读端点调用。
    """
    from web_monitor.intel_state import resolve_intel_data_dir

    return resolve_intel_data_dir(raw)


def _validate_params_depth(d: dict, max_depth: int, current: int = 0) -> None:
    if current > max_depth:
        raise HTTPException(
            status_code=400, detail=f"Parameters nested too deeply (max {max_depth})"
        )
    for k, v in d.items():
        if not isinstance(k, str) or len(k) > 64:
            raise HTTPException(status_code=400, detail=f"Invalid parameter key: {k!r}")
        if isinstance(v, dict):
            _validate_params_depth(v, max_depth, current + 1)
        elif isinstance(v, str) and len(v) > 1024:
            raise HTTPException(status_code=400, detail=f"Parameter value too long for key: {k!r}")
        elif not isinstance(v, (str, int, float, bool, type(None))):
            raise HTTPException(
                status_code=400, detail=f"Invalid parameter type for key {k!r}: {type(v).__name__}"
            )


def init_api_deps(
    data_store: DataStore,
    ws_manager: WebSocketManager,
    metrics_collector: SystemMetricsCollector,
    alert_manager: AlertManager,
) -> None:
    """由 app.py lifespan 调用，注入共享依赖。"""
    global _data_store, _ws_manager, _metrics_collector, _alert_manager
    _data_store = data_store
    _ws_manager = ws_manager
    _metrics_collector = metrics_collector
    _alert_manager = alert_manager


async def _dispatch_command(cmd_type: str, payload: dict) -> dict:
    """通用命令分派：桥未就绪 / Engine 不可达 / 超时 → **一律 503**。

    设计依据：需求规定"命令下发设置 3 秒超时，超时返回 HTTP 503"。
    前端只需根据 503 统一给出"Engine 暂不可用"的降级 UI，无需区分
    connection-refused 还是 timeout。业务层失败（Engine 处理后 success=False）
    仍返回 400 以便前端弹窗显示具体原因。
    """
    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    timeout = COMMAND_TIMEOUT_SEC
    try:
        ack = await bridge.send_command(cmd_type, payload, timeout=timeout)
    except ConnectionError as e:
        raise internal_http(503, "engine_unavailable", e, logger) from e
    except TimeoutError:
        raise HTTPException(
            status_code=503,
            detail=f"Engine command timeout ({timeout}s)",
        ) from None
    if not ack.get("success", False):
        err = ack.get("error") or "command failed"
        # F-002 (2026-08-16)：引擎拒绝 ack 可能携带结构化风控标记
        # (fat_finger / restricted_list / compliance)。此前一律压成 400 纯字符串，
        # 前端丢失 flags 无法差异化兜底（胖手指确认重提链路断裂）。结构化透传时
        # detail = {"message": str, "flags": {...}}；无标记的普通失败保持字符串 detail，
        # 不破坏既有调用方的字符串展示。
        flags = {
            k: ack[k]
            for k in (
                "fat_finger_triggered",
                "fat_finger_reason",
                "fat_finger_requires_confirmation",
                "fat_finger_confirm_token",
                "restricted_list_blocked",
                "restrictions",
                "compliance_blocked",
                "compliance_violations",
                "compliance_warnings",
            )
            if k in ack
        }
        if flags:
            raise HTTPException(status_code=400, detail={"message": err, "flags": flags})
        raise HTTPException(status_code=400, detail=err)
    return ack


def _get_client_ip(request: Request) -> str:
    """解析客户端真实 IP（用于登录限速与审计日志）。

    安全要点：X-Forwarded-For / X-Real-IP 均可被客户端伪造，仅当直连来源
    本身是配置的可信代理时才采信。X-Forwarded-For 取 **rightmost-untrusted**
    （从右往左跳过我方可信代理后的第一个非可信 IP），而非 leftmost ——
    在 nginx 默认的 ``$proxy_add_x_forwarded_for``（追加）配置下，leftmost
    是客户端可控值，用作限速 key 会被逐请求轮换头部绕过；rightmost 才是
    代理真实追加的连接 IP。未配可信代理或直连非可信时一律退回 TCP 连接 IP。
    """
    trusted_proxies = set(env_str("MT_WEB_TRUSTED_PROXIES").split(",")) - {""}
    remote_host = request.client.host if request.client else ""
    if trusted_proxies and remote_host in trusted_proxies:
        forwarded = request.headers.get("X-Forwarded-For", "")
        if forwarded:
            for hop in reversed(forwarded.split(",")):
                ip = hop.strip()
                if ip and ip not in trusted_proxies:
                    return ip
        # X-Forwarded-For 不可用时回退 X-Real-IP（同样仅来自可信代理才采信）
        real_ip = request.headers.get("X-Real-IP", "")
        if real_ip:
            return real_ip.strip()
    return remote_host or "unknown"


def _is_secure_connection(http_request: Request) -> bool:
    if http_request.url.scheme == "https":
        return True
    # BUG-008 修复: 仅在请求来自受信任代理时才信任 X-Forwarded-Proto 头
    # 防止攻击者伪造该头使服务器误判连接为 HTTPS
    trusted_proxies = set(env_str("MT_WEB_TRUSTED_PROXIES").split(",")) - {""}
    if not trusted_proxies:
        return False
    remote_host = http_request.client.host if http_request.client else ""
    if remote_host in trusted_proxies:
        return http_request.headers.get("x-forwarded-proto", "") == "https"
    return False


# ═══════════════════════════════════════════════════════════════
# 健康检查
# ═══════════════════════════════════════════════════════════════


# quote_channel 三态分类的权威实现在 web_monitor.ipc_bridge.classify_quote_state
# （WS EVT_DASHBOARD_METRICS 分发点同用）；本封装仅为模块内既有调用点保留，
# 避免散落第二份阈值/分支（UX 巡检 2026-08-06 收敛，禁双实现）。
def _classify_quote_state(qc: dict | None) -> str:
    return classify_quote_state(qc)


def _host_reboot_section() -> dict[str, Any]:
    """R11 ⚖C-8：宿主待重启只读检测（挂到 /api/health 的 ``host`` 段）。

    检测体在 ``my_trader_pkg.common.host_power.pending_reboot_status``（与睡眠
    防御同模块同形态）。非 Windows / 注册表读取失败 ⇒ ``state=unknown``，
    **不误报**；检测模块缺失时同样落 ``unknown`` 兜底（不得抛错拖垮 health）。
    """
    try:
        from my_trader_pkg.common.host_power import pending_reboot_status

        return pending_reboot_status()
    except Exception:  # pragma: no cover - 检测模块不可用时的兜底
        return {"state": "unknown", "reasons": [], "detail": "待重启检测模块不可用"}


def _loop_guard_section() -> dict[str, Any]:
    """P0-A（2026-09-29）：事件环存活自检只读快照（挂到 /api/health 的 ``loop_guard`` 段）。

    快照体唯一权威在 ``web_monitor.loop_guard``（阈值/触发计数/滞后观测），本处
    只做**纯内存读**（无 IO、无文件、无锁等待）—— ``/api/health`` 被前端 5s 轮询，
    不得引入阻塞（与 ``host.reboot`` 同口径）。未启用/未启动 ⇒ 如实报
    ``enabled=False``（不假装在跑）。函数内 import：避免 health 端点把监护器
    模块的导入期成本摊到 routers 导入面上。
    """
    from web_monitor.loop_guard import loop_guard_snapshot

    return loop_guard_snapshot()


# ── AI Agent IPC 探活 (已移除 2026-08-18) ──────────────────────────────
# 原 probe_ai_agent_health 探测 19882 Agent 触发 socket (MT_AGENT_SOCKET):
# 该 server 随 DSH 迁移 (#3571) 删除后探针恒 offline, /healthz 的
# ai_agent_online 与 /api/health 的 ai 段一并移除 (AI Service 的健康由
# 其自身 /healthz (MT_AI_METRICS_PORT) 与 MT_AI_REQUIRE_HFT_IPC 门控承载).


# ── 响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────────
# 逐站按处理器真实返回键集建模；分支差异用可空字段承接（**不用**
# response_model_exclude_none —— 原始响应带 null 值键，剔 None 会删键）。
# 引擎 IPC ack 的键集由 engine 侧定义、web 侧不拥有 schema，按仓库既有惯例
# 声明 dict[str, Any]（恢复 OpenAPI 形状声明，不虚构上游契约）；直返 Response
# 实例（RedirectResponse）的端点不经 response_model 管道，登记披露不硬改。


class HealthCheckOut(_BaseModel):
    """GET /api/health 响应顶层（来源：端点字面量；engine/quote/host/loop_guard
    各段键集随 bridge.cmd_health 与内核/循环守卫快照动态，保持原始行）。"""

    status: str = _Field(description="固定 ok")
    engine: dict[str, Any] = _Field(description="engine 在线态 + 命令管道健康(cmd_state/age 信号)")
    quote: dict[str, Any] = _Field(description="行情通道三态(state/age/计数/source)")
    host: dict[str, Any] = _Field(description="宿主待重启只读检测(host.reboot 三态)")
    loop_guard: dict[str, Any] = _Field(description="事件环存活自检只读快照")
    miniqmt_launch: MiniQmtLaunchHealth | None = _Field(
        default=None, description="本次 launcher 的 MiniQMT 探测、引擎启动与重试状态"
    )


class AccountsOut(_BaseModel):
    """GET /api/accounts 响应（来源：端点字面量 + attach_engine_account_truth 附加键）。

    accounts 行结构由 MT_ACCOUNTS 配置决定（id/name/client_id），保留原始行。
    """

    accounts: list[dict[str, Any]] = _Field(description="账户列表（id/name/client_id 行）")
    engine_active_account: str | None = _Field(
        default=None, description="engine 侧活动账户（bridge 离线/降级时缺省）"
    )
    account_diverged: bool | None = _Field(
        default=None, description="Web 与 engine 活动账户分歧标记（仅分歧时为 true）"
    )


class AccountSwitchOut(_BaseModel):
    """POST /api/accounts/switch 响应（来源：端点字面量）。"""

    active_account_id: str = _Field(description="切换后的活动账户 id")
    status: Literal["switched"] = _Field(description="固定 switched")
    engine_routed: bool = _Field(description="切换是否经 engine 路由生效")


class QuoteDepthLevelOut(_BaseModel):
    """五档单档行（price/size）。"""

    price: Any = _Field(description="档位价")
    size: Any = _Field(description="档位量")


class QuoteDepthOut(_BaseModel):
    """GET /api/quotes/{symbol}/depth 响应（来源：_depth_payload 字面量）。"""

    instrument_id: str = _Field(description="标的 id")
    timestamp_ns: int = _Field(description="快照时间戳（ns）")
    last_price: Any = _Field(description="最新价")
    bid_price: Any = _Field(description="买一价（快照字段）")
    ask_price: Any = _Field(description="卖一价（快照字段）")
    bids: list[QuoteDepthLevelOut] = _Field(description="买五档")
    asks: list[QuoteDepthLevelOut] = _Field(description="卖五档")
    upper_limit: Any = _Field(description="涨停价（未推送为 0.0）")
    lower_limit: Any = _Field(description="跌停价（未推送为 0.0）")
    depth_levels: int = _Field(description="原始档位数")


class QuoteLevel2Out(_BaseModel):
    """GET /api/quotes/{symbol}/level2 响应（来源：端点字面量 + _level2_payload 两键）。"""

    instrument_id: str = _Field(description="标的 id")
    timestamp_ns: int = _Field(description="快照时间戳（ns）")
    l2_metrics: dict[str, Any] | None = _Field(description="level2 衍生指标；计算失败为 null")
    l2_aggregated: dict[str, Any] | None = _Field(description="十档聚合五档；计算失败为 null")
    error: str | None = _Field(default=None, description="level2_compute_failed；成功为 null")


class MarketLevel2Out(_BaseModel):
    """GET /api/market/level2 响应（来源：端点两分支字面量并集）。

    data_store 未装配分支返回 {}，补齐为空集形状（levels={}, count=0,
    source=null），与 engine 空快照分支同语义；不做 exclude_none。
    """

    levels: dict[str, Any] = _Field(
        default={}, description="标的 id → level2 载荷（十档原始数组禁出）"
    )
    count: int = _Field(default=0, description="聚合标的数")
    source: Literal["empty", "engine_snapshot"] | None = _Field(
        default=None, description="数据来源标注；data_store 未装配分支为 null"
    )


class PoolWatchAck(_BaseModel):
    """引擎确认生效的股票池租约与操作版本。"""

    lease: str
    revision: int


class QuotesSubscribeOut(_BaseModel):
    """POST /api/quotes/subscribe 响应（来源：端点字面量）。"""

    subscribed: list[str] = _Field(description="实际订阅的标的（去重保序）")
    count: int = _Field(description="订阅数")
    pool_watch: PoolWatchAck | None = _Field(default=None, exclude_if=lambda value: value is None)


class QuotesUnsubscribeOut(_BaseModel):
    """POST /api/quotes/unsubscribe 响应（来源：端点字面量）。"""

    unsubscribed: list[str] = _Field(description="请求退订的标的")
    count: int = _Field(description="退订数")
    status: str | None = _Field(default=None, description="bridge_unavailable；正常路径缺省")
    pool_watch: PoolWatchAck | None = _Field(default=None, exclude_if=lambda value: value is None)


class SystemStatusOut(_BaseModel):
    """GET /api/system/status 响应（来源：端点字面量；子段复用 /api/health 与
    metrics/kernel 快照，键集动态，保持原始行）。"""

    status: Literal["ok", "degraded"] = _Field(description="engine 在线为 ok，否则 degraded")
    engine: dict[str, Any] = _Field(description="engine 段（同 /api/health.engine）")
    quote: dict[str, Any] = _Field(description="行情段（同 /api/health.quote）")
    process: dict[str, Any] = _Field(description="进程指标（_metrics_collector.collect()）")
    kernel: dict[str, Any] = _Field(description="内核只读快照（available/error/ts_ns/snapshot）")
    ts: int = _Field(description="服务端 epoch 秒")


class SystemSnapshotOut(_BaseModel):
    """GET /api/system/snapshot 响应（来源：端点字面量）。"""

    data_store: dict[str, Any] = _Field(description="data_store 仪表盘摘要（纯读聚合）")
    kernel: dict[str, Any] = _Field(description="内核只读快照（available/error/ts_ns/snapshot）")
    readiness: dict[str, Any] = _Field(
        description="就绪探测（ok/items/summary 或 available=False）"
    )
    ts: int = _Field(description="服务端 epoch 秒")


class BatchCancelOut(_BaseModel):
    """POST /api/commands/batch_cancel 响应（来源：_BatchCancelResults TypedDict）。"""

    cancelled: int = _Field(description="成功撤销笔数")
    failed: int = _Field(description="失败笔数")
    errors: list[dict[str, Any]] = _Field(description="逐笔失败明细（order_id/error）")


class EmergencyCloseAllOut(_BaseModel):
    """POST /api/commands/emergency_close_all 响应（来源：_emergency_close_all_via_bridge
    report 初始键 + 失败附加 error）。"""

    emergency_stop: dict[str, Any] | None = _Field(description="阶段 1 急停 ack；未执行为 null")
    positions_found: dict[str, Any] = _Field(description="账户 → 持仓清单")
    close_results: list[dict[str, Any]] = _Field(description="逐标的平仓结果")
    ok: bool = _Field(description="全平是否完全成功")
    error: str | None = _Field(default=None, description="编排中断原因；完全成功缺省")


class ConnectionStatsOut(_BaseModel):
    """GET /api/monitor/connections 响应（来源：端点两分支字面量并集）。"""

    active_connections: int = _Field(description="当前活跃 WS 连接数")
    total_connections: int = _Field(description="累计连接数")
    max_connections: int = _Field(description="配置上限")
    active_topics: list[str] = _Field(default=[], description="活跃主题（无 ws_manager 时缺省）")
    topic_subscriber_counts: dict[str, int] = _Field(
        default={}, description="主题 → 订阅数（无 ws_manager 时缺省）"
    )


class DiagnosticsSummaryOut(_BaseModel):
    """GET /api/diagnostics/summary 响应（来源：端点字面量；子段键集动态，保持原始行）。"""

    engine_status: dict[str, Any] = _Field(description="connected/ipc_bridge_active/last_event_ts")
    connections: dict[str, Any] = _Field(description="WS 连接统计（同 /api/monitor/connections）")
    infra: dict[str, Any] = _Field(
        description="基础设施健康（同 /api/infra/health，降级为 available=False）"
    )
    kernel: dict[str, Any] = _Field(description="内核只读快照（available/error/ts_ns/snapshot）")
    ts: int = _Field(description="服务端 epoch 秒")


class AlertsListOut(_BaseModel):
    """GET /api/monitor/alerts 响应（来源：端点字面量）。"""

    alerts: list[dict[str, Any]] = _Field(description="告警列表（受 limit/level 过滤）")
    total: int = _Field(description="告警总数（不受 limit 影响）")


class AlertsClearedOut(_BaseModel):
    """DELETE /api/monitor/alerts 响应（来源：端点字面量）。"""

    status: Literal["cleared"] = _Field(description="固定 cleared")


class CircuitBreakersOut(_BaseModel):
    """GET /api/monitor/circuit_breakers 响应（来源：端点字面量；行结构由
    data_store 熔断状态决定，保留原始行）。"""

    breakers: list[dict[str, Any]] = _Field(description="熔断器状态行")


class StrategyLogsOut(_BaseModel):
    """GET /api/strategies/{strategy_id}/logs 响应（来源：端点字面量；桩端点）。"""

    logs: list[Any] = _Field(description="恒为空列表（桩端点，见 implemented）")
    strategy_id: str = _Field(description="请求的策略 id")
    implemented: bool = _Field(description="恒 false（J4-30 显式标注未实现）")


class VarHistoryOut(_BaseModel):
    """GET /api/risk/var-history 响应（来源：端点三分支字面量并集）。

    成功分支 {var_history, window, confidence}；数据不足 {var_history: [], message}；
    失败 {error}。可空字段承接分支差异。
    """

    error: str | None = _Field(default=None, description="脱敏错误文案（公开错误族）；成功为 null")
    var_history: list[dict[str, Any]] = _Field(default=[], description="滚动 VaR/CVaR 序列行")
    message: str | None = _Field(default=None, description="insufficient equity data；正常缺省")
    window: int | None = _Field(default=None, description="实际窗口长度；失败分支缺省")
    confidence: float | None = _Field(default=None, description="置信水平；失败分支缺省")


@api_router.get("/api/health", response_model=HealthCheckOut)
async def health_check() -> Any:
    """R2-5.4：返回 engine + quote 通道三态，供前端 ConnectionBanner 区分
    "Engine 离线 / 在线但行情断流 / 在线活跃"。

    D-2 修复 (2026-08-05)：engine 段新增命令管道可用性信号 (cmd_state /
    last_cmd_ok_age_sec / last_cmd_error_age_sec / last_cmd_error) —— 事件通道
    在线不代表命令管道可用 (E2E 实测 backtest/run 间歇 502 / HMAC 握手失败
    时 online 恒 true)。信号由 bridge 命令往返时戳纯内存读出, 不新增任何
    IO/阻塞调用。Launcher 启动快照在线程读取，engine.online 与 status="ok" 既有语义不变。

    F-01 (J4 batch3 P3, 2026-10-24)：本端点在 PUBLIC_PATHS 免鉴权，而
    ``last_cmd_error`` 是 ``_note_cmd_error`` 的原始异常串（``f"{type(e).__name__}:
    {e}"`` / ``f"snapshot 连接失败: {e}"``，可含 IPC 管道/套接字路径、HMAC/连接
    细节）—— 公开面不再回传该键，只保留 cmd_state 与 ok/error 两个 age 信号
    （三态判读已足够）；原文仍在 bridge 内存中，供鉴权诊断面按需取用。

    严格只读，不依赖 auth；用于 本机进程 ExecHealthCheck 与前端 5s 轮询。

    R11 ⚖C-8（2026-09-24）：新增 ``host.reboot`` 段（待重启只读检测三态），
    供前端顶部可关闭横幅；检测失败/非 Windows ⇒ ``unknown``，前端不显示横幅。

    P0-A（2026-09-29）：新增 ``loop_guard`` 段（事件环存活自检只读快照），
    供事后判读卡死前兆与自终止计数；**只增字段**，既有字段语义不变。

    历史 ai 段 (AI Service Agent IPC 探活) 已随 19882 Agent 触发 server
    删除而移除 (2026-08-18)。
    """
    bridge = get_bridge()
    engine_online = bool(bridge and bridge.engine_online)
    if bridge is not None:
        cmd_fields = bridge.cmd_health()
    else:
        cmd_fields = {
            "cmd_state": "unknown",
            "last_cmd_ok_age_sec": None,
            "last_cmd_error_age_sec": None,
        }
    # F-01 (J4 batch3 P3, 2026-10-24)：免鉴权公开面摘除原始异常串
    # （来源含 IPC 管道/套接字路径、HMAC/连接细节），判读所需的三态与 age 保留。
    cmd_fields.pop("last_cmd_error", None)
    qc_raw: dict = {}
    if _data_store is not None:
        try:
            metrics = _data_store.get_engine_metrics() or {}
            qc_raw = metrics.get("quote_channel") or {}
        except Exception:
            qc_raw = {}
    launch_dir = env_str_raw(MINIQMT_LAUNCH_DIR_ENV)
    miniqmt_launch = (
        await asyncio.to_thread(read_launch_health, Path(launch_dir)) if launch_dir else None
    )
    if miniqmt_launch is not None and engine_online:
        miniqmt_launch["can_retry"] = False
    # 2026-12-03（P1 现场）：引擎异常退出的原因由 launcher 落在 STATE 根
    # logs/engine_start_failure.json；这里只读回显，文件缺失即 null（不猜）。
    start_failure = await asyncio.to_thread(read_engine_start_failure)
    last_exit_reason = start_failure.get("reason") if start_failure else None
    return {
        "status": "ok",
        "engine": {
            "online": engine_online,
            **cmd_fields,
            "start_failure": start_failure,
            "last_exit_reason": last_exit_reason,
        },
        "quote": {
            "state": _classify_quote_state(qc_raw),
            "last_emit_age_sec": qc_raw.get("last_emit_age_sec"),
            "active_instruments": qc_raw.get("active_instruments", 0),
            "emit_count": qc_raw.get("emit_count", 0),
            "drop_count": qc_raw.get("drop_count", 0),
            "source": qc_raw.get("source"),
        },
        # R11 ⚖C-8（2026-09-24 裁决）：宿主待重启只读检测，供前端顶部横幅。
        # 三态（required/not_required/unknown）；unknown 时前端不显示横幅。
        "host": {"reboot": _host_reboot_section()},
        # P0-A（2026-09-29）：事件环存活自检只读快照（enabled/running/
        # last_beat_age_sec/max_age_seen_sec/triggered_n…）。纯内存读无 I/O；
        # 卡死时本端点本就超时，该段是给「事后判读 + 未卡死时的趋势观察」用的，
        # 既有字段语义一律不变（只增字段）。
        "loop_guard": _loop_guard_section(),
        "miniqmt_launch": miniqmt_launch,
    }


class MiniQmtRetryIn(_BaseModel):
    retry_remaining: int = _Field(strict=True, ge=1, le=MAX_MANUAL_RETRIES)


@api_router.post("/api/miniqmt/retry", status_code=202, response_model=dict[str, bool])
async def retry_miniqmt(
    payload: MiniQmtRetryIn, user: User = Depends(require_admin)
) -> dict[str, bool]:
    """把重试交给当前 launcher，探测及拉起引擎仍由 launcher 执行。"""
    launch_dir = env_str_raw(MINIQMT_LAUNCH_DIR_ENV)
    bridge = get_bridge()
    if bridge is not None and bridge.engine_online:
        raise HTTPException(status_code=409, detail="引擎已在线")
    try:
        accepted = bool(launch_dir) and await asyncio.to_thread(
            request_launch_retry, Path(launch_dir), payload.retry_remaining
        )
    except OSError:
        logger.exception("MiniQMT 重试请求写入失败")
        raise HTTPException(status_code=503, detail="暂时无法提交 MiniQMT 重试") from None
    if not accepted:
        raise HTTPException(status_code=409, detail="当前状态无法重试 MiniQMT，请刷新后查看")
    return {"accepted": True}


# ═══════════════════════════════════════════════════════════════
# 登录速率限制器 (P0-16 audit/Claude-Opus-4.5)
# ═══════════════════════════════════════════════════════════════


class _LoginRateLimiter:
    """基于 IP 的登录速率限制器（内存实现）.

    P0-16 (audit/Claude-Opus-4.5): 原始 /api/auth/login 端点没有速率限制，
    攻击者可无限暴力尝试登录凭证。本实现基于 IP 追踪失败尝试次数，
    达到阈值后在 lockout 窗口内拒绝后续尝试。

    线程安全：使用 threading.Lock 保护共享状态（FastAPI 线程池模式下安全）.
    """

    def __init__(self) -> None:
        import threading

        self._lock = threading.Lock()
        self._failures: dict[str, list[float]] = defaultdict(list)

    def _cleanup(self, now: float, window: float) -> None:
        """清理过期的失败记录."""
        stale_ips: list[str] = []
        for ip, timestamps in self._failures.items():
            self._failures[ip] = [t for t in timestamps if now - t < window]
            if not self._failures[ip]:
                stale_ips.append(ip)
        for ip in stale_ips:
            del self._failures[ip]

    def check_and_record(self, ip: str, max_attempts: int, lockout_minutes: int) -> bool:
        """检查是否允许登录尝试。返回 True 表示允许，False 表示被锁.

        调用时机：登录失败后调用此方法记录尝试。
        如果 IP 在 lockout 窗口内失败超过 max_attempts 次，返回 False.
        """

        now = _time.time()
        window = lockout_minutes * 60.0
        with self._lock:
            self._cleanup(now, window)
            attempts = self._failures[ip]
            if len(attempts) >= max_attempts:
                return False
            attempts.append(now)
            return True

    def reset(self, ip: str) -> None:
        """登录成功时清除该 IP 的失败记录."""
        with self._lock:
            self._failures.pop(ip, None)


_login_limiter = _LoginRateLimiter()


# ═══════════════════════════════════════════════════════════════
# 认证
# ═══════════════════════════════════════════════════════════════


@api_router.post("/api/auth/login", response_model=AuthTokenOut)
async def login(login_req: LoginRequest, http_request: Request) -> Any:
    username = login_req.username
    password = login_req.password
    # BUG-007 修复: 使用 _get_client_ip() 解析真实 IP，反代部署下避免共享代理 IP 导致全部用户被锁定
    client_ip = _get_client_ip(http_request)

    if not username or not password:
        raise HTTPException(status_code=400, detail="Username and password required")

    # P0-16: 登录失败前检查速率限制
    if not _login_limiter.check_and_record(
        client_ip,
        config.login_max_attempts,
        config.login_lockout_minutes,
    ):
        logger.warning(
            f"Login rate limit exceeded for IP: {client_ip} "
            f"(max_attempts={config.login_max_attempts}, "
            f"lockout_minutes={config.login_lockout_minutes})"
        )
        write_audit_log(
            "LOGIN_RATE_LIMITED",
            {
                "username": username[:2] + "***",
                "ip": client_ip,
            },
            success=False,
            error="Rate limit exceeded",
        )
        raise HTTPException(
            status_code=429,
            detail=f"Too many login attempts. Try again in {config.login_lockout_minutes} minutes.",
        )

    # P1-27（审计 C-2）：auth_state.json 存在但损坏/版本不符 ⇒ fail-closed，拒绝登录并
    # 给出可操作指引；不得静默回落到包内预设明文密码。
    if auth_state_error() is not None:
        write_audit_log(
            "AUTH_STATE_CORRUPT",
            {"username": username[:2] + "***", "ip": client_ip},
            success=False,
            error="auth_state_corrupt",
        )
        raise HTTPException(
            status_code=401,
            detail=(
                "认证状态文件损坏或版本不兼容：请删除本机 auth_state.json 后重启终端以重走首启流程"
            ),
        )

    user = authenticate_user(username, password)
    if not user:
        logger.warning(f"Failed login attempt from IP: {client_ip}")
        write_audit_log(
            "LOGIN_FAILED",
            {
                "username": username[:2] + "***",
                "ip": client_ip,
            },
            success=False,
            error="Invalid credentials",
        )
        raise HTTPException(status_code=401, detail="Invalid credentials")

    # P0-16: 登录成功，清除失败记录
    _login_limiter.reset(client_ip)
    token = create_access_token(username)
    if not token:
        raise HTTPException(status_code=500, detail="Token generation failed")
    logger.info(f"User {username[:2]}*** logged in successfully")
    write_audit_log(
        "LOGIN_SUCCESS",
        {
            "username": username[:2] + "***",
            # BUG-007 家族: 与限速/FAILED 审计口径一致, 用 _get_client_ip() 解析的
            # 真实客户端 IP, 反代部署下避免记录共享代理 IP 导致取证失真。
            "ip": client_ip,
        },
    )
    response = JSONResponse(
        content={
            "access_token": token,
            "token_type": "bearer",  # nosec B105 — OAuth 固定字面量, 非凭证
            "expires_in": config.jwt_expire_minutes * 60,
            # D-011: 服务端绝对过期时间戳(ms)——前端 hx_expires_at 优先用它，
            # 规避客户端时钟偏差导致刷新后误踢/晚踢。
            "expires_at": int((_time.time() + config.jwt_expire_minutes * 60) * 1000),
            "role": user.role,
            # P1-27：首登必须改密时前端强制跳改密页（业务面由中间件 403 兜底）。
            "must_change_password": bool(user.must_change),
        }
    )
    response.set_cookie(
        key="hx_token",
        value=token,
        max_age=config.jwt_expire_minutes * 60,
        httponly=True,
        secure=_is_secure_connection(http_request),
        samesite="strict",
        path="/",
    )
    return response


class ChangePasswordRequest(_BaseModel):
    """P1-27 改密请求体（OpenAPI 契约面，见 /api/auth/change-password）。"""

    old_password: str = _Field(description="当前登录密码")
    new_password: str = _Field(description="新密码（沿用 MT_PASSWORD_MIN_LENGTH，至少 12 字符）")


class ChangePasswordOut(_BaseModel):
    """P1-27 改密响应体。"""

    changed: bool = _Field(description="改密是否成功")
    must_change_password: bool = _Field(description="改密后 must_change 标记（恒 false）")
    credentials_cleaned: bool = _Field(description="首启提示文件/credentials.env 密码行是否已回收")


@api_router.post("/api/auth/change-password", response_model=ChangePasswordOut)
async def change_password_endpoint(
    change_req: ChangePasswordRequest, http_request: Request
) -> dict:
    """P1-27 改密端点：校验旧密码与新密码强度，成功后清 must_change 并回收首启明文痕迹。

    失败：旧密码错/与旧密码相同/强度不足 → 400；未认证 → 401；持久化失败 → 500。
    成功：auth_state.json 落新哈希（不存明文）、删首启提示文件、清 credentials.env 密码行。
    """
    user = get_current_user(http_request)
    error = change_password_impl(user.username, change_req.old_password, change_req.new_password)
    if error == "bad_old_password":
        raise HTTPException(status_code=400, detail="旧密码不正确")
    if error == "same_password":
        raise HTTPException(status_code=400, detail="新密码不能与旧密码相同")
    if error == "weak_password":
        min_len = max(12, env_int("MT_PASSWORD_MIN_LENGTH", 12))
        raise HTTPException(status_code=400, detail=f"新密码强度不足（至少 {min_len} 个字符）")
    if error == "unauthorized":
        raise HTTPException(status_code=401, detail="Not authenticated")
    if error is not None:
        raise HTTPException(status_code=500, detail="服务器无法保存新密码，请稍后重试")
    cleanup = terminal_auth_state.cleanup_first_run_artifacts()
    if cleanup.failed:
        # O-2：回收失败除 warning 外必须留独立审计（改密本身已成功，不向客户端抛 500）。
        write_audit_log(
            "PASSWORD_CHANGE_CLEANUP_FAILED",
            {"username": user.username[:2] + "***", "failed": list(cleanup.failed)},
            success=False,
            error="cleanup_failed",
        )
    write_audit_log(
        "PASSWORD_CHANGED",
        {"username": user.username[:2] + "***", "credentials_cleaned": cleanup.changed},
    )
    return {
        "changed": True,
        # 改密状态布尔值，不是口令。
        "must_change_password": False,  # nosec B105
        "credentials_cleaned": cleanup.changed,
    }


@api_router.get("/api/auth/config", response_model=AuthConfigOut)
async def auth_config() -> dict:
    """公开端点：前端启动时探测后端是否启用鉴权。

    返回 ``require_auth`` 与中间件真实行为一致（``config.auth_enabled``，
    而非裸 ``MT_WEB_REQUIRE_AUTH``）——未配置 JWT secret / API key 时即使
    require_auth 环境变量为 true，中间件仍放行，前端也应跳过登录页。
    """
    return {"require_auth": bool(config.auth_enabled)}


@api_router.get("/api/auth/me", response_model=AuthMeOut)
async def whoami(request: Request) -> dict:
    # 注意：这个路由不能叫 get_current_user，否则会覆盖上面 from ..auth import get_current_user，
    # 导致 Depends(get_current_user) 误绑到本路由处理器（返回 dict 而非 User），
    # 触发 AttributeError: 'dict' object has no attribute 'role'。
    if config.auth_enabled:
        user_state = getattr(request, "state", None)
        if not (user_state and hasattr(user_state, "user")):
            raise HTTPException(status_code=401, detail="Not authenticated")
        return {"username": user_state.user.username, "role": user_state.user.role}
    # 关鉴权：与 get_current_user 同一影子会话（非生产 = admin 同权）
    user = get_current_user(request)
    return {"username": user.username, "role": user.role}


@api_router.post("/api/auth/logout", response_model=LogoutOut)
async def logout(http_request: Request) -> JSONResponse:
    auth_header = http_request.headers.get("Authorization", "")
    jti_to_revoke = None
    exp_for_revoke = 0.0
    if auth_header.startswith("Bearer "):
        token = auth_header[7:]
        payload = verify_jwt_token(token)
        if payload:
            jti_to_revoke = payload.get("jti")
            exp_for_revoke = float(payload.get("exp", 0))
    if not jti_to_revoke:
        token_cookie = http_request.cookies.get("hx_token")
        if token_cookie:
            payload = verify_jwt_token(token_cookie)
            if payload:
                jti_to_revoke = payload.get("jti")
                exp_for_revoke = float(payload.get("exp", 0))
    if jti_to_revoke:
        revoke_jti(jti_to_revoke, exp_for_revoke)
        write_audit_log(
            "LOGOUT",
            {"jti": jti_to_revoke[:8] + "***"},
        )
    response = JSONResponse(content={"status": "logged_out"})
    response.delete_cookie("hx_token", path="/", samesite="strict")
    return response


@api_router.post("/api/auth/refresh", response_model=AuthTokenOut)
async def refresh(http_request: Request) -> JSONResponse:
    """刷新 JWT token：用有效的旧 token 换取新 token。

    旧 token 将被撤销，新 token 获得完整 TTL。需提供有效的 Bearer token
    或 hx_token cookie。
    """
    token = None
    auth_header = http_request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header[7:]
    if not token:
        token = http_request.cookies.get("hx_token")
    if not token:
        raise HTTPException(status_code=401, detail="No token provided")

    new_token, payload = refresh_access_token(token)
    if not new_token or not payload:
        raise HTTPException(status_code=401, detail="Token invalid or expired")

    write_audit_log(
        "TOKEN_REFRESH",
        {"username": str(payload.get("sub", "?"))[:2] + "***"},
    )
    response = JSONResponse(
        content={
            "access_token": new_token,
            "token_type": "bearer",  # nosec B105 — OAuth 固定字面量, 非凭证
            "expires_in": config.jwt_expire_minutes * 60,
            # D-011: 与 login 同款——Tauri 前端 refresh 后用绝对过期戳更新 hx_expires_at
            "expires_at": int((_time.time() + config.jwt_expire_minutes * 60) * 1000),
            "role": payload.get("role", "viewer"),
            "must_change_password": must_change_required(str(payload.get("sub", ""))),
        }
    )
    response.set_cookie(
        key="hx_token",
        value=new_token,
        max_age=config.jwt_expire_minutes * 60,
        httponly=True,
        secure=_is_secure_connection(http_request),
        samesite="strict",
        path="/",
    )
    return response


# ═══════════════════════════════════════════════════════════════
# 多账户管理 (M-17)
# ═══════════════════════════════════════════════════════════════


@api_router.get("/api/accounts", response_model=AccountsOut)
async def get_accounts(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """多账户列表。配置 + 解析逻辑共享 ``python/accounts.py`` 单一真源。

    A-10 收敛 (2026-05-09): /api/accounts 在 api.py 与 extras.py 双重定义,
    api_router 先注册导致 extras.py 的详细版本是死代码 (client_id 字段
    返回不出去). 把详细实现搬到 api.py 这里, 删除 extras.py 的重复定义.

    F2 (独立审计 2026-09-15): 前端账户列表实际消费本端点 —— 附加 engine 对账
    (engine_active_account / account_diverged), 与 extras ``/accounts`` 共用
    ``attach_engine_account_truth`` 唯一权威实现; 查询失败降级不附加, 永不 5xx.

    示例：``MT_ACCOUNTS=sim:仿真账户:sim,a247:7×24A:24a``
    未配置 → 退回单账户 ``default``（id=default → ClientId=HUAXIN，向后兼容）。
    """
    try:
        from my_trader_pkg.execution.accounts import client_id_for, parse_accounts
    except ImportError:
        return {"accounts": [{"id": "default", "name": user.username}]}
    accts = parse_accounts()
    if len(accts) == 1 and accts[0]["id"] == "default":
        # 单账户时 UI 显示 username 比 "default" 友好
        accts[0] = {"id": "default", "name": user.username, "client_id": "HUAXIN"}
    else:
        for a in accts:
            a["client_id"] = client_id_for(a["id"])
    response: dict[str, Any] = {"accounts": accts}
    try:
        from my_trader_pkg.execution.accounts import get_active_account
    except ImportError:
        return response
    try:
        from .extras import attach_engine_account_truth
    except ImportError:
        from web_monitor.routers.extras import attach_engine_account_truth

    return await attach_engine_account_truth(response, get_active_account())


@api_router.get("/api/ebb/minute-loop", response_model=dict[str, Any])
async def get_ebb_minute_loop(
    date: str = Query(default="", description="YYYYMMDD, 缺省返回最新一份"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """退潮分歧日逐分钟回放账本 (只读展示: 持仓/成交/资金).

    数据源: data/intel/ebb/minute_loop_YYYYMMDD.json (逐分钟编排落盘产物,
    与 NT 引擎账户无关的内存纸面账本)。无文件时返回 available=False。
    """
    import json as _json

    data_root = _resolve_intel_data_dir(env_str("MT_INTEL_DATA_DIR", str(_INTEL_DATA_DIR_DEFAULT)))
    ebb_dir = Path(data_root) / "ebb"
    _date_re = _re.compile(r"^\d{8}$")
    try:
        if date:
            if not _date_re.match(date):
                raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
            path = (ebb_dir / f"minute_loop_{date}.json").resolve()
            try:
                path.relative_to(ebb_dir.resolve())
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="invalid date") from exc
            if not path.exists():
                raise HTTPException(status_code=404, detail=f"minute_loop_{date} not found")
        else:
            cands = sorted(
                p
                for p in ebb_dir.glob("minute_loop_*.json")
                if _date_re.match(p.name[len("minute_loop_") : -len(".json")])
            )
            if not cands:
                return {"available": False, "note": "no_minute_loop_data"}
            path = cands[-1]
        payload = _json.loads(path.read_text(encoding="utf-8"))
    except HTTPException:
        raise
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"ebb minute_loop read failed: {exc}") from exc
    return {
        "available": True,
        "date": payload.get("date"),
        "account": payload.get("account"),
        "final": payload.get("final"),
        "minutes": payload.get("minutes"),
    }


@api_router.get("/api/ebb/compare", response_model=dict[str, Any])
async def get_ebb_compare(
    date: str = Query(default="", description="YYYYMMDD, 缺省返回最新一份或现场重算今日"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """ebb 盘中池 vs 三级高级池对比 (只读; 无产物时 available=False)."""
    import json as _json

    data_root = _resolve_intel_data_dir(env_str("MT_INTEL_DATA_DIR", str(_INTEL_DATA_DIR_DEFAULT)))
    ebb_dir = Path(data_root) / "ebb"
    # J4-09 (2026-09-22): 补 date ^\d{8}$ 校验 + relative_to 沙箱
    # (口径对齐同文件 minute-loop / thermo 两族姊妹端点, 防路径穿越)。
    _date_re = _re.compile(r"^\d{8}$")
    try:
        if date:
            if not _date_re.match(date):
                raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
            path = (ebb_dir / f"compare_{date}.json").resolve()
            try:
                path.relative_to(ebb_dir.resolve())
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="invalid date") from exc
            if not path.exists():
                raise HTTPException(status_code=404, detail=f"compare_{date} not found")
        else:
            cands = sorted(ebb_dir.glob("compare_*.json"))
            if not cands:
                return {"available": False, "note": "no_compare_data"}
            path = cands[-1]
        payload = _json.loads(path.read_text(encoding="utf-8"))
    except HTTPException:
        raise
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"ebb compare read failed: {exc}") from exc
    return {"available": True, **payload}


@api_router.get("/api/thermo/intra", response_model=dict[str, Any])
async def get_thermo_intra(
    date: str = Query(default="", description="YYYYMMDD, 缺省返回最新一份快照"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """盘中温度计（战术层）最新快照 + 开仓节奏闸门状态 (只读; SPEC 20260907 §7 注记档).

    数据源: data/intel/thermometer_intra/thermo_intra_YYYYMMDD_HHMM.json
    (计划任务每 5 分钟落盘). gate = thermo_intraday.open_gate_state 权威 API
    (fail-open; kill-switch THERMO_INTRA_GATE). 无快照时 available=False.
    """
    import json as _json

    data_root = _resolve_intel_data_dir(env_str("MT_INTEL_DATA_DIR", str(_INTEL_DATA_DIR_DEFAULT)))
    intra_dir = Path(data_root) / "thermometer_intra"
    _date_re = _re.compile(r"^\d{8}$")
    try:
        if date:
            if not _date_re.match(date):
                raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
            cands = sorted(intra_dir.glob(f"thermo_intra_{date}_*.json"))
            if not cands:
                raise HTTPException(status_code=404, detail=f"thermo_intra_{date} not found")
        else:
            cands = sorted(intra_dir.glob("thermo_intra_*_*.json"))
            if not cands:
                return {"available": False, "note": "no_thermo_intra_snapshot"}
        path = cands[-1]
        payload = _json.loads(path.read_text(encoding="utf-8"))
    except HTTPException:
        raise
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"thermo intra read failed: {exc}") from exc
    gate: dict[str, Any]
    try:
        from my_trader_pkg.intel.config import IntelConfig
        from my_trader_pkg.intel.thermo_intraday import open_gate_state

        gate = open_gate_state(IntelConfig.from_env())
    except Exception as exc:  # fail-open 展示: 闸门查询失败不阻塞面板
        # 异常原文可能含绝对路径/内部细节, 经 200 body 直达浏览器 (app.py 全局
        # 脱敏只覆盖 HTTPException>=500, 此处是盲区); public_error_text 生产收敛为
        # fallback、dev 保留原文 (与同文件 cancel/其他 200-body error 收敛一致)
        logger.warning("thermo intra gate query failed: %s", exc)
        gate = {
            "state": "ok",
            "reason": public_error_text(f"gate_query_failed: {exc}", fallback="gate_query_failed"),
            "hints": [],
        }
    return {"available": True, "gate": gate, **payload}


@api_router.get("/api/thermo/intra/events", response_model=dict[str, Any])
async def get_thermo_intra_events(
    date: str = Query(default="", description="YYYYMMDD, 缺省返回最新一份台账"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """盘中温度计事件台账 (红点数据源; SPEC 20260907 §6.3).

    数据源: data/intel/thermometer_intra/events/events_YYYYMMDD.jsonl
    (append-only 一行一事件). 无台账时 available=False.
    """
    import json as _json

    data_root = _resolve_intel_data_dir(env_str("MT_INTEL_DATA_DIR", str(_INTEL_DATA_DIR_DEFAULT)))
    events_dir = Path(data_root) / "thermometer_intra" / "events"
    _date_re = _re.compile(r"^\d{8}$")
    try:
        if date:
            if not _date_re.match(date):
                raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
            path = events_dir / f"events_{date}.jsonl"
            if not path.exists():
                return {"available": False, "note": f"no_events_{date}"}
        else:
            cands = sorted(
                p
                for p in events_dir.glob("events_*.jsonl")
                if _date_re.match(p.name[len("events_") : -len(".jsonl")])
            )
            if not cands:
                return {"available": False, "note": "no_events"}
            path = cands[-1]
        lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        events = [_json.loads(ln) for ln in lines]
    except HTTPException:
        raise
    except (OSError, ValueError) as exc:
        raise HTTPException(
            status_code=500, detail=f"thermo intra events read failed: {exc}"
        ) from exc
    return {
        "available": True,
        "date": path.name[len("events_") : -len(".jsonl")],
        "events": events,
        "open_n": sum(1 for e in events if e.get("status") == "open"),
        "total": len(events),
    }


@api_router.get("/api/market-state", response_model=dict[str, Any])
async def get_market_state(
    date: str = Query(default="", description="YYYYMMDD, 缺省返回最新一份状态快照"),
    user: User = Depends(get_current_user),
    *,
    kind: str = "",
    qualified_id: str = "",
    research_version: str = "",
    as_of: str = "",
    version: str = "",
) -> dict[str, Any]:
    """市场状态自适应系统 (MSAS) 状态中枢最新快照 (只读; SPEC 20260910 §14-8 注记档).

    数据源: data/intel/market_state/state_YYYYMMDD.json (16:45 日频批原子落盘).
    影子期纪律: 零行为消费, 面板只读展示 (五面/R/r_eff/u_state/混沌/四层注记).
    无快照时 available=False.
    """
    import json as _json

    if kind or qualified_id:
        from my_trader_pkg.intel.market_state.board import BOARD_IDS
        from my_trader_pkg.intel.market_state.industry import BANK_INDUSTRY_ID

        valid = (
            (kind in {"stock", "index"} and _re.fullmatch(r"[0-9]{6}\.(SH|SZ)", qualified_id))
            or (kind == "board" and qualified_id in BOARD_IDS.values())
            or (kind == "industry" and qualified_id == BANK_INDUSTRY_ID)
        )
        if not valid:
            raise HTTPException(status_code=400, detail="对象类型或完整标识无效")

    data_root = _resolve_intel_data_dir(env_str("MT_INTEL_DATA_DIR", str(_INTEL_DATA_DIR_DEFAULT)))
    ms_dir = Path(data_root) / "market_state"
    if research_version:
        from my_trader_pkg.intel.market_state.research_temperature import (
            read_late_temperature_research,
        )

        if (
            not _re.fullmatch(r"[0-9]{8}", date)
            or not _re.fullmatch(r"[0-9a-f]{64}", research_version)
            or kind == "industry"
            or as_of
            or version
        ):
            raise HTTPException(status_code=400, detail="研究版需要明确业务日、版本和支持的对象")
        try:
            research_day = _dt.date.fromisoformat(date)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="研究版业务日无效") from exc
        try:
            result = read_late_temperature_research(
                ms_dir,
                research_day,
                research_version,
                kind=kind,
                qualified_id=qualified_id,
            )
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise HTTPException(status_code=422, detail="市场温度研究版本证据不可核") from exc
        if result is None:
            raise HTTPException(status_code=404, detail="所选日期没有该市场温度研究版本")
        return {"available": True, **result}
    from my_trader_pkg.intel.market_state.formal_versions import instant, read_formal_view

    try:
        as_of_at = instant(as_of) if as_of else None
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="as_of 必须是带时区的 ISO 时刻") from exc
    if (as_of or version) and (
        not date or (version and (as_of or not _re.fullmatch(r"[0-9a-f]{64}", version)))
    ):
        raise HTTPException(status_code=400, detail="正式版本或时点读取需要明确业务日，且二者互斥")
    _date_re = _re.compile(r"^\d{8}$")
    try:
        if date:
            if not _date_re.match(date):
                raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
            path = ms_dir / f"state_{date}.json"
            if not path.exists():
                raise HTTPException(status_code=404, detail=f"market_state_{date} not found")
        else:
            cands = sorted(
                p
                for p in ms_dir.glob("state_*.json")
                if _date_re.match(p.name[len("state_") : -len(".json")])
            )
            if not cands:
                return {"available": False, "note": "no_market_state_snapshot"}
            path = cands[-1]
        raw = path.read_bytes()
        payload = _json.loads(raw)
    except HTTPException:
        raise
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"market state read failed: {exc}") from exc
    if not isinstance(payload, dict) or (
        path.stem != "state_" + str(payload.get("date") or "").replace("-", "")
    ):
        raise HTTPException(status_code=500, detail="市场状态快照日期或内容不一致")
    from my_trader_pkg.intel.market_data import MarketInputError

    try:
        view = read_formal_view(ms_dir, payload, raw, as_of=as_of_at, version=version)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=422, detail="市场状态正式版证据不可核") from exc
    if view is None:
        raise HTTPException(status_code=404, detail="所选交易日没有该正式版本或时点尚未可得")
    if not kind:
        from types import SimpleNamespace

        from my_trader_pkg.intel.market_state.store import with_manual_lower

        return {
            "available": True,
            **(
                view.snapshot()
                if as_of or version
                else with_manual_lower(SimpleNamespace(market_state_dir=ms_dir), view.snapshot())
            ),
        }
    try:
        if kind == "industry":
            detail = (payload.get("layers", {}).get("industry") or {}).get("bank")
            if detail is not None and (
                not isinstance(detail, dict)
                or detail.get("kind") != kind
                or detail.get("qualified_id") != qualified_id
                or detail.get("source_date") != payload["date"]
            ):
                raise MarketInputError("银行行业读数身份不符")
        else:
            detail = view.detail(ms_dir, kind, qualified_id)
    except (MarketInputError, OSError, ValueError, KeyError, TypeError):
        return {
            "available": False,
            "market_state_version": view.version,
            "source_date": payload["date"],
            "available_at": None,
            "kind": kind,
            "qualified_id": qualified_id,
            "reason": "detail_unverified",
        }
    if detail is None:
        return {
            "available": False,
            "market_state_version": view.version,
            "source_date": payload["date"],
            "available_at": None,
            "kind": kind,
            "qualified_id": qualified_id,
            "reason": "reading_unavailable",
        }
    return {"available": True, "market_state_version": view.version, **detail}


@api_router.get("/api/nt-sim-accounts", response_model=dict[str, Any])
async def get_nt_sim_accounts(
    date: str = Query(default="", description="YYYYMMDD, 缺省上海日历今日"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """NT 引擎仿真账户只读快照 (逐户, 含各家族 paper 载体户).

    数据源是各家族落盘产物, 不是主引擎 IPC. 户名单权威
    ``intel.nt_sim_accounts.ACCOUNT_CATALOG`` (户数由目录派生, 不写死).
    无产物时仍返回全户骨架
    (status=idle), 便于前端始终能看见账户.
    """
    from my_trader_pkg.intel.nt_sim_accounts import collect_nt_sim_accounts

    _date_re = _re.compile(r"^\d{8}$")
    today = None
    if date:
        if not _date_re.match(date):
            raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
        try:
            today = _dt.datetime.strptime(date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="date must be YYYYMMDD") from exc
    try:
        return collect_nt_sim_accounts(today=today)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"nt-sim-accounts read failed: {exc}") from exc


@api_router.get("/api/nt-sim-accounts/fills", response_model=dict[str, Any])
async def get_nt_sim_fills(
    account_id: str = Query(..., description="账户标识, 取自 /api/nt-sim-accounts 的 id"),
    date: str = Query(default="", description="YYYYMMDD, 缺省上海日历今日"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """单户当日逐笔成交明细 (只读; 前端账户行展开消费).

    数据源按家族分化: 动能确认户读自家账本 JSON 的 buys/sells; 纸面组合户
    (PAPER-PF-001 / SIM-LT-001) 读各自 journal 库的 ``trades`` 表 (只读连接,
    不走 persistence 进程级单例 —— 那按 MT_STATE_DB 绑定单条泳道, 一次请求要
    服务多户会串账本)。无可核查明细的户**诚实留白并给出原因**, 不用汇总数冒充
    逐笔 —— 否则前端会把「当日成交 N 笔」误读成可点开的明细。

    账户不在 ``ACCOUNT_CATALOG`` 返回 404 (不是 500): 这是调用方传错 id。
    """
    from my_trader_pkg.intel.nt_sim_accounts import collect_nt_sim_fills

    if not account_id.strip():
        raise HTTPException(status_code=400, detail="account_id is required")
    _date_re = _re.compile(r"^\d{8}$")
    today = None
    if date:
        if not _date_re.match(date):
            raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
        try:
            today = _dt.datetime.strptime(date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="date must be YYYYMMDD") from exc
    try:
        return collect_nt_sim_fills(account_id.strip(), today=today)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"nt-sim fills read failed: {exc}") from exc


@api_router.post("/api/accounts/switch", response_model=AccountSwitchOut)
async def switch_account(
    body: dict[str, Any],
    user: User = Depends(require_trade),
) -> Any:
    account_id = (body or {}).get("account_id", "")
    if not account_id:
        raise HTTPException(status_code=400, detail="account_id is required")

    # F1 (独立审计 2026-09-15): 委托 extras._do_activate_account 唯一权威实现
    # (W-2 engine-first)。旧实现「本地先行 set_active_account + contextlib.suppress
    # 吞 IPC 全部结果」保留了 W-2 全部反模式 —— 本端点才是前端 useAccountSwitch
    # 实际调用的主路径(extras activate 系零消费方), 本 PR 首版只修了孪生端点。
    # 响应保持 {active_account_id, status} 旧契约(前端只判 HTTP ok), 新增 engine_routed。
    try:
        from .extras import _do_activate_account
    except ImportError:
        from web_monitor.routers.extras import _do_activate_account

    result = await _do_activate_account(str(account_id), user)
    return {
        "active_account_id": result.get("active", account_id),
        "status": "switched",
        "engine_routed": result.get("engine_routed", False),
    }


# ═══════════════════════════════════════════════════════════════
# 只读数据查询
# ═══════════════════════════════════════════════════════════════

# ── 持仓 / 权益 last-known-good 回填（2026-12-03 用户现场）───────────────
#
# 事故形态：终端重启后 engine 可能以 data-only 启动（交易执行客户端未挂上），
# 或引擎资产回调出现空窗 —— 此时 dashboard metrics 不含 total_equity/cash，
# 只读端点里的总权益 / 可用资金 / 持仓 / 浮动盈亏退化成「—」；Web 进程重启后
# DataStore 归零更彻底。写入侧（ipc_bridge）已把有效 tick 存入
# ``portfolio_cache``（原子落盘）；本段是读取侧：live 数据缺失时回填缓存并显式
# 标记 stale + as_of，绝不返回 None/空冒充「无数据」。live 数据恢复时原样返回
# （stale=false，不再走缓存）。
_TRADER_REASON_NOT_ATTACHED = "trader_not_attached"
_TRADER_REASON_NOT_CONFIGURED = "trader_not_configured"
_TRADER_REASON_CLIENT_DISCONNECTED = "trader_client_disconnected"
_TRADER_REASON_FUND_PENDING = "fund_snapshot_pending"
_TRADER_REASON_ENGINE_OFFLINE = "engine_offline"
_TRADER_REASON_METRICS_MISSING = "engine_metrics_unavailable"

#: launcher 启动期环境自愈留痕（task-8 契约）里的通道判定值。
_LAUNCHER_REASON_PROFILE_READY = "bigqmt_profile_ready"
_LAUNCHER_REASON_DATA_ONLY = "data_only_no_bigqmt_profile"
_BIGQMT_PROFILE_SOURCES = frozenset({"env", "hkcu", "state_profile", "none"})

#: 缓存快照中回填到 dashboard/snapshot 的账户字段（与 portfolio_cache.SNAPSHOT_KEYS 同集）。
_CACHED_ACCOUNT_KEYS = (
    "total_equity",
    "equity",
    "cash",
    "available_cash",
    "balance",
    "fund_as_of",
    "position_count",
    "unrealized_pnl",
    "positions",
)


def _finite_number(value: Any) -> float | None:
    """有限数值（bool 显式排除）；非法值返回 None。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _portfolio_cache_entry() -> dict[str, Any] | None:
    """取 last-known-good 缓存；任何缓存故障都降级为「无缓存」，不抛。"""
    entry: dict[str, Any] | None = None
    try:
        try:
            from ..portfolio_cache import get_portfolio_cache
        except ImportError:
            from web_monitor.portfolio_cache import get_portfolio_cache

        entry = get_portfolio_cache().get()
    except Exception as e:
        logger.warning("读取 portfolio last-known-good 失败（按无缓存处理）: %s", e)
    return entry


def _launcher_env_status_paths() -> list[Path]:
    """launcher 启动期留痕的候选路径（去重，按读取优先级）。

    写侧（task-8 落点硬化）固定写规范 STATE 根
    ``runtime_data_dirs()["intel"]/xtquant/launcher_env_status.json``；Web 进程
    secure_env 注入的 ``MT_INTEL_DATA_DIR`` 通常与规范根同源，但若宿主持久化过不同
    的 intel 目录，先按注入值读、缺失再回退规范根，避免静默降级。
    """
    paths: list[Path] = []
    try:
        from my_trader_pkg.common.xtquant_selfheal_io import resolve_xtquant_state_dir

        paths.append(resolve_xtquant_state_dir() / "launcher_env_status.json")
    except Exception as e:  # 路径解析失败只影响该候选源
        logger.debug("解析 xtquant 状态目录失败（改用规范 STATE 根）: %s", e)
    try:
        from my_trader_pkg.common.runtime_paths import runtime_data_dirs

        canonical = runtime_data_dirs()["intel"] / "xtquant" / "launcher_env_status.json"
        if canonical not in paths:
            paths.append(canonical)
    except Exception as e:
        logger.debug("解析规范 STATE 根失败（不留候选）: %s", e)
    return paths


def _launcher_env_status() -> dict[str, Any] | None:
    """只读 launcher 启动期环境自愈留痕（launcher_env_status.json，task-8 契约）。

    落点候选见 :func:`_launcher_env_status_paths`（注入的 intel 目录 → 规范 STATE
    根回退）。缺失 / 损坏 / 字段越界一律返回 None（不抛，不影响 dashboard 主链）。

    用途：把 launcher 的权威判定（``bigqmt_profile_ready`` vs
    ``data_only_no_bigqmt_profile``）透传到 ``trader_reason``：
    「未配置可用执行 profile」与「profile 已配但客户端未连」不再共用同一文案。
    """
    payload: Any = None
    for path in _launcher_env_status_paths():
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            # 该候选路径尚无留痕属正常（launcher 未启动过）：留痕后试下一候选。
            logger.debug("launcher_env_status 候选不存在（尝试下一候选）: %s", path)
            continue
        except (OSError, ValueError) as e:
            logger.debug("读取 launcher_env_status 失败（尝试下一候选）: %s: %s", path, e)
            continue
        break
    if not isinstance(payload, dict):
        return None
    reason = payload.get("trader_reason")
    if reason not in (_LAUNCHER_REASON_PROFILE_READY, _LAUNCHER_REASON_DATA_ONLY):
        return None
    source = payload.get("bigqmt_source")
    if not isinstance(source, str) or source not in _BIGQMT_PROFILE_SOURCES:
        source = "none"
    return {"trader_reason": reason, "bigqmt_source": source}


def _live_positions_snapshot() -> list[dict[str, Any]]:
    """实时持仓（DataStore）；读失败按空处理并留痕，不影响只读端点。"""
    if _data_store is None:
        return []
    positions: list[dict[str, Any]] = []
    try:
        positions = _data_store.get_all_positions()
    except Exception as e:
        logger.warning("读取实时持仓失败（按空处理）: %s", e)
    return positions


def _has_live_account_data(summary: dict[str, Any], live_positions: list[dict[str, Any]]) -> bool:
    """live 是否已有账户数据：任一资金字段为有限数值，或 DataStore 有实时持仓。"""
    for key in ("total_equity", "equity", "cash", "available_cash", "balance"):
        if _finite_number(summary.get(key)) is not None:
            return True
    return bool(live_positions)


def _trader_reason(
    trader_attached: bool | None,
    engine_online: bool,
    live_account_data: bool,
    launcher_reason: str = "",
) -> str:
    """账户数据缺失原因（供前端区分「未配置执行 profile / 已配但客户端未连 / 引擎离线 / 等待资金快照」）。

    优先级：显式「未挂交易客户端」最高（即使内存里还留着上一拍数据，也要提示接入
    状态）；live 数据有效则无缺失原因；其后才是引擎离线 / 等待资金快照 / 指标缺失。
    ``launcher_reason`` 来自 launcher 启动期留痕（权威通道判定），用于把
    「未配置可用大QMT profile」与「profile 已配但执行客户端未连」分开表达。
    """
    if trader_attached is False:
        if launcher_reason == _LAUNCHER_REASON_DATA_ONLY:
            return _TRADER_REASON_NOT_CONFIGURED
        if launcher_reason == _LAUNCHER_REASON_PROFILE_READY:
            return _TRADER_REASON_CLIENT_DISCONNECTED
        return _TRADER_REASON_NOT_ATTACHED
    if live_account_data:
        return ""
    if not engine_online:
        return _TRADER_REASON_ENGINE_OFFLINE
    if trader_attached is True:
        return _TRADER_REASON_FUND_PENDING
    if launcher_reason == _LAUNCHER_REASON_DATA_ONLY:
        return _TRADER_REASON_NOT_CONFIGURED
    if launcher_reason == _LAUNCHER_REASON_PROFILE_READY:
        return _TRADER_REASON_CLIENT_DISCONNECTED
    return _TRADER_REASON_METRICS_MISSING


def _dashboard_summary_with_cache(summary: dict[str, Any] | None = None) -> dict[str, Any]:
    """合并 live dashboard summary 与 last-known-good 缓存（唯一实现）。

    返回键约定（只增不改既有键）：

    - live 有效 ⇒ 原样 + ``stale=false`` / ``as_of=null`` / ``data_source="live"``；
    - live 缺失、有缓存 ⇒ 回填账户字段 + ``stale=true`` / ``as_of=<快照秒>`` /
      ``data_source="cache"``；
    - 两者都无 ⇒ 不伪造数值，``data_source="unavailable"``（前端显示「—」并给
      接入原因）；
    - 始终透出 ``engine_online`` / ``trader_attached`` / ``trader_reason``。
    """
    result = dict(summary or {})
    live_positions = _live_positions_snapshot()
    metrics: dict[str, Any] = {}
    if _data_store is not None:
        try:
            metrics = _data_store.get_engine_metrics() or {}
        except Exception as e:
            logger.warning("读取 engine metrics 失败（按空处理）: %s", e)
    bridge = get_bridge()
    engine_online = bool(bridge is not None and getattr(bridge, "engine_online", False))
    trader_attached = metrics.get("trader_attached") if isinstance(metrics, dict) else None
    if not isinstance(trader_attached, bool):
        trader_attached = None
    live_account_data = _has_live_account_data(result, live_positions)
    launcher = _launcher_env_status()
    launcher_reason = str(launcher.get("trader_reason") or "") if launcher else ""
    launcher_source = str(launcher.get("bigqmt_source") or "") if launcher else ""

    result["engine_online"] = engine_online
    result["trader_attached"] = trader_attached
    result["launcher_trader_reason"] = launcher_reason
    result["bigqmt_source"] = launcher_source
    result["trader_reason"] = _trader_reason(
        trader_attached, engine_online, live_account_data, launcher_reason
    )

    if live_account_data:
        result["stale"] = False
        result["as_of"] = None
        result["data_source"] = "live"
        return result

    entry = _portfolio_cache_entry()
    if entry is not None:
        cached = entry.get("snapshot") or {}
        for key in _CACHED_ACCOUNT_KEYS:
            if key in cached:
                result[key] = cached[key]
        result["stale"] = True
        result["as_of"] = entry.get("as_of")
        result["data_source"] = "cache"
    else:
        result["stale"] = False
        result["as_of"] = None
        result["data_source"] = "unavailable"
    return result


@api_router.get("/api/dashboard", response_model=dict[str, Any])
async def get_dashboard(user: User = Depends(get_current_user)) -> Any:
    summary = _data_store.get_dashboard_summary() if _data_store else {}
    metrics = _metrics_collector.collect() if _metrics_collector else {}
    equity = _data_store.get_equity_curve(120) if _data_store else []
    metrics = {k: v for k, v in metrics.items() if k != "error"}
    dashboard_metrics_keys = {
        "cpu_percent",
        "memory_percent",
        "memory_rss_mb",
        "latency_p99_ns",
        "throughput_per_sec",
    }
    summary.update({k: v for k, v in metrics.items() if k in dashboard_metrics_keys})
    summary["equity_curve"] = equity
    # 2026-12-03：live 资金字段缺失（trader 未接入 / asset 回调空窗 / Web 刚重启）时
    # 回填 last-known-good，并显式标 stale + as_of；恢复后 live 数据直接覆盖。
    return _dashboard_summary_with_cache(summary)


async def _opportunistic_subscribe(instruments: list[str]) -> None:
    """命中前端某标的的 /api/quotes 或 /api/kline/bars 时, 顺手让 Engine 把它
    加进 watch-list. Engine 侧的 ``_QUOTE_FILTERED_EVENT_TYPES`` 会基于此把
    全推下来的 quote_update 缩到只发给前端真正在看的标的, 解 IPC 通道被
    26k 标的全推灌爆的吞吐问题. 失败静默——不阻断业务读取.

    Engine 内 ``_cleanup_stale_watches`` 会清理 600s（``_WATCH_TTL_SECONDS``，
    BUG-XTD-405 订正：此前误写 300s）无活跃订阅的标的, 不会
    无限增长. 重复订阅幂等 (set add).
    """
    if not instruments:
        return
    bridge = get_bridge()
    if bridge is None:
        return
    try:
        await bridge.send_command(
            "subscribe_instruments",
            {"instruments": instruments, "data_types": ["quote_snapshot"]},
            timeout=2.0,
        )
    except Exception as e:
        logger.debug(f"opportunistic subscribe 失败 (非致命): {e}")


@api_router.get("/api/quotes", response_model=dict[str, Any])
async def get_quotes(
    instrument_id: str | None = None, user: User = Depends(get_current_user)
) -> Any:
    if instrument_id:
        if not _INSTRUMENT_ID_RE.match(instrument_id):
            raise HTTPException(status_code=400, detail="Invalid instrument_id format")
        # 见 _opportunistic_subscribe: 前端真正展开这只票 → Engine 加 watch-list.
        await _opportunistic_subscribe([instrument_id])
        if _data_store is None:
            raise HTTPException(status_code=404, detail="Quote not found")
        quote = _data_store.get_quote(instrument_id)
        if not quote:
            raise HTTPException(status_code=404, detail="Quote not found")
        return quote.to_dict()
    if _data_store is None:
        return {}
    return _data_store.get_all_quotes()


def _depth_payload(quote: Any) -> dict[str, Any]:
    """从 QuoteSnapshot 提取五档深度（bids/asks 逐档 zip）。"""
    bid_prices = quote.bid_prices or []
    bid_sizes = quote.bid_sizes or []
    ask_prices = quote.ask_prices or []
    ask_sizes = quote.ask_sizes or []
    return {
        "instrument_id": quote.instrument_id,
        "timestamp_ns": quote.timestamp_ns,
        "last_price": quote.last_price,
        "bid_price": quote.bid_price,
        "ask_price": quote.ask_price,
        "bids": [
            {"price": p, "size": s} for p, s in zip(bid_prices[:5], bid_sizes[:5], strict=False)
        ],
        "asks": [
            {"price": p, "size": s} for p, s in zip(ask_prices[:5], ask_sizes[:5], strict=False)
        ],
        "upper_limit": quote.upper_limit,
        "lower_limit": quote.lower_limit,
        "depth_levels": len(bid_prices),
    }


@api_router.get("/api/quotes/{symbol}/depth", response_model=QuoteDepthOut)
async def get_quote_depth(symbol: str, user: User = Depends(get_current_user)) -> Any:
    """单标的五档深度（复用 QuoteSnapshot 档位数组，无行情 404）。"""
    if not _INSTRUMENT_ID_RE.match(symbol):
        raise HTTPException(status_code=400, detail="Invalid instrument_id format")
    if _data_store is None:
        raise HTTPException(status_code=404, detail="Quote not found")
    quote = _data_store.get_quote(symbol)
    if quote is None:
        raise HTTPException(status_code=404, detail="Quote not found")
    return _depth_payload(quote)


@api_router.get("/api/market/depth", response_model=dict[str, Any])
async def get_market_depth(user: User = Depends(get_current_user)) -> Any:
    """全订阅标的五档深度聚合（无行情返回空 dict，与 /api/quotes 批量同语义）。"""
    if _data_store is None:
        return {}
    result: dict[str, Any] = {}
    for sid, q in _data_store.get_all_quotes().items():
        bp = q.get("bid_prices") or []
        bs = q.get("bid_sizes") or []
        ap = q.get("ask_prices") or []
        ask_sz = q.get("ask_sizes") or []
        result[sid] = {
            "instrument_id": sid,
            "last_price": q.get("last_price"),
            "bid_price": q.get("bid_price"),
            "ask_price": q.get("ask_price"),
            "bids": [{"price": p, "size": s} for p, s in zip(bp[:5], bs[:5], strict=False)],
            "asks": [{"price": p, "size": s} for p, s in zip(ap[:5], ask_sz[:5], strict=False)],
            "depth_levels": len(bp),
        }
    return result


def _level2_payload(
    instrument_id: str,
    bid_prices: list[Any],
    bid_sizes: list[Any],
    ask_prices: list[Any],
    ask_sizes: list[Any],
    ts_event: int,
) -> dict[str, Any]:
    """合规口径 level2：十档原始数组禁出（wire_schema 已 Deprecated），只出
    衍生指标 + 5 档聚合（``l2_metrics`` / ``l2_aggregated``，与 WS 管道同命名）。

    十档原始数组先做 None/NaN/Inf/非数值 → 0.0 清洗（保持档位对齐），避免下游
    比较/对数异常；异常由调用方捕获降级，绝不透出原始数组或 5xx。
    """
    from my_trader_pkg.level2_processor.aggregator import aggregate_10_to_5
    from my_trader_pkg.level2_processor.metrics import compute_all_metrics

    def _clean(values: list[Any]) -> list[float]:
        out: list[float] = []
        for v in values:
            if isinstance(v, bool) or v is None:
                out.append(0.0)
                continue
            try:
                fv = float(v)
            except (TypeError, ValueError):
                out.append(0.0)
                continue
            if fv != fv or fv in (float("inf"), float("-inf")):
                out.append(0.0)
                continue
            out.append(fv)
        return out

    bid_p = _clean(bid_prices)
    bid_s = _clean(bid_sizes)
    ask_p = _clean(ask_prices)
    ask_s = _clean(ask_sizes)
    metrics = compute_all_metrics(instrument_id, bid_p, bid_s, ask_p, ask_s, ts_event)
    aggregated = aggregate_10_to_5(instrument_id, bid_p, bid_s, ask_p, ask_s, ts_event)
    return {"l2_metrics": metrics.to_dict(), "l2_aggregated": aggregated.to_dict()}


@api_router.get("/api/quotes/{symbol}/level2", response_model=QuoteLevel2Out)
async def get_quote_level2(symbol: str, user: User = Depends(get_current_user)) -> Any:
    """单标的 level2（衍生指标 + 5 档聚合，合规口径；无 quote / 无行情 → 404）。"""
    if not _INSTRUMENT_ID_RE.match(symbol):
        raise HTTPException(status_code=400, detail="Invalid instrument_id format")
    if _data_store is None:
        raise HTTPException(status_code=404, detail="Quote not found")
    quote = _data_store.get_quote(symbol)
    if quote is None:
        raise HTTPException(status_code=404, detail="Quote not found")
    if not quote.bid_prices and not quote.ask_prices:
        raise HTTPException(status_code=404, detail="Quote not found")
    try:
        payload = await asyncio.to_thread(
            _level2_payload,
            symbol,
            quote.bid_prices or [],
            quote.bid_sizes or [],
            quote.ask_prices or [],
            quote.ask_sizes or [],
            int(quote.timestamp_ns),
        )
    except Exception as e:
        logger.debug("level2 计算失败 (非致命): instrument_id=%s err=%s", symbol, e)
        return {
            "instrument_id": symbol,
            "timestamp_ns": quote.timestamp_ns,
            "l2_metrics": None,
            "l2_aggregated": None,
            "error": "level2_compute_failed",
        }
    return {
        "instrument_id": symbol,
        "timestamp_ns": quote.timestamp_ns,
        **payload,
    }


@api_router.get("/api/market/level2", response_model=MarketLevel2Out)
async def get_market_level2(user: User = Depends(get_current_user)) -> Any:
    """全订阅标的 level2 聚合（合规口径；无行情返回空 levels，不 5xx）。"""
    if _data_store is None:
        return {}
    all_quotes = _data_store.get_all_quotes()

    def _build() -> dict[str, Any]:
        levels: dict[str, Any] = {}
        for sid, q in all_quotes.items():
            bp = q.get("bid_prices") or []
            ap = q.get("ask_prices") or []
            if not bp and not ap:
                continue
            try:
                levels[sid] = _level2_payload(
                    sid,
                    bp,
                    q.get("bid_sizes") or [],
                    ap,
                    q.get("ask_sizes") or [],
                    int(q.get("timestamp_ns") or 0),
                )
            except Exception as e:
                logger.debug("market level2 计算失败 (非致命): instrument_id=%s err=%s", sid, e)
                continue
        return levels

    try:
        levels = await asyncio.to_thread(_build)
    except Exception as e:
        logger.debug("market level2 聚合失败 (非致命): %s", e)
        return {"levels": {}, "count": 0, "source": "empty"}
    return {"levels": levels, "count": len(levels), "source": "engine_snapshot"}


# 一次性批量订阅上限. 自选股 + 持仓 + 默认指数 30 只就够覆盖普通看盘场景;
# 限死防止前端误传几百只把 Rust dispatch 的 watch-list 撑爆。Engine 端有
# _cleanup_stale_watches 兜底, 真正多了也只是临时. _MAX_SUBSCRIBE_BATCH 是
# 单次请求上限, 不影响累计 watch 数。
_MAX_SUBSCRIBE_BATCH = 100
_POOL_WATCH_LEASE_RE = _re.compile(r"[0-9a-f]{32}")


async def _confirm_pool_watch(
    scope: object, instruments: list[str], user: User, *, subscribe: bool
) -> dict[str, Any]:
    if not isinstance(scope, dict) or not scope.keys() <= {"lease", "revision"}:
        raise HTTPException(status_code=400, detail="Invalid pool watch request")
    lease = scope.get("lease")
    revision = scope.get("revision")
    opening = subscribe and not scope and not instruments
    valid_lease = isinstance(lease, str) and _POOL_WATCH_LEASE_RE.fullmatch(lease)
    closing = not subscribe and scope.keys() == {"lease"} and not instruments
    updating = type(revision) is int and 0 < revision <= 2**53 - 1 and bool(instruments)
    if not (opening or (valid_lease and (closing or updating))):
        raise HTTPException(status_code=400, detail="Invalid pool watch request")
    if len(instruments) > _MAX_SUBSCRIBE_BATCH:
        raise HTTPException(
            status_code=400, detail=f"Too many instruments (max {_MAX_SUBSCRIBE_BATCH})"
        )

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="Pool watch not confirmed")
    try:
        ack = await bridge.send_command(
            "subscribe_instruments" if subscribe else "unsubscribe_instruments",
            {"instruments": instruments, "pool_watch": {**scope, "owner": user.username}},
            timeout=2.0,
        )
    except Exception as exc:
        logger.debug("股票池行情订阅未收到引擎确认: %s", exc)
        raise HTTPException(status_code=503, detail="Pool watch not confirmed") from exc

    if ack.get("error") == "pool_watch_missing":
        raise HTTPException(status_code=410, detail="Pool watch lease gone")
    if ack.get("error") == "stale_pool_watch":
        raise HTTPException(status_code=409, detail="Pool watch revision superseded")
    confirmed = ack.get("pool_watch")
    if ack.get("success") is True and isinstance(confirmed, dict):
        confirmed_lease = confirmed.get("lease")
        if (
            isinstance(confirmed_lease, str)
            and _POOL_WATCH_LEASE_RE.fullmatch(confirmed_lease)
            and (opening or confirmed_lease == lease)
            and type(confirmed.get("revision")) is int
            and confirmed["revision"] == (revision if updating else 0)
        ):
            return confirmed
    raise HTTPException(status_code=503, detail="Pool watch not confirmed")


@api_router.post("/api/quotes/subscribe", response_model=QuotesSubscribeOut)
async def subscribe_quotes(
    payload: dict[str, Any], user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """批量把自选股喂进 Engine watch-list, 让 NautilusBridgeActor._on_quote 不再被
    早期 watch-list 过滤丢掉 → quote_channel.emit_count 立刻 > 0 → 前端
    ConnectionBanner 的 "Engine 未推送行情" 即时消失。

    前端登录后 / fetchInitialData 末尾 fire-and-forget 一次。重复订阅幂等 (set add)，
    600s（``_WATCH_TTL_SECONDS``）无活跃自动 cleanup。
    """
    raw = payload.get("instruments")
    if not isinstance(raw, list):
        raise HTTPException(status_code=400, detail="instruments must be a list of strings")
    instruments: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise HTTPException(status_code=400, detail="instruments must be a list of strings")
        if not _INSTRUMENT_ID_RE.match(item):
            raise HTTPException(status_code=400, detail=f"Invalid instrument_id format: {item}")
        instruments.append(item)
    # 去重保持原顺序 (dict.fromkeys 是 Py3.7+ 顺序保留)
    instruments = list(dict.fromkeys(instruments))
    if len(instruments) > _MAX_SUBSCRIBE_BATCH:
        raise HTTPException(
            status_code=400,
            detail=f"Too many instruments (max {_MAX_SUBSCRIBE_BATCH})",
        )
    if "pool_watch" in payload:
        ack = await _confirm_pool_watch(payload["pool_watch"], instruments, user, subscribe=True)
        return {"subscribed": instruments, "count": len(instruments), "pool_watch": ack}
    if not instruments:
        return {"subscribed": [], "count": 0}
    await _opportunistic_subscribe(instruments)
    return {"subscribed": instruments, "count": len(instruments)}


@api_router.post("/api/quotes/unsubscribe", response_model=QuotesUnsubscribeOut)
async def unsubscribe_quotes(
    payload: dict[str, Any], user: User = Depends(get_current_user)
) -> dict[str, Any]:
    raw = payload.get("instruments")
    if not isinstance(raw, list):
        raise HTTPException(status_code=400, detail="instruments must be a list of strings")
    instruments: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise HTTPException(status_code=400, detail="instruments must be a list of strings")
        if not _INSTRUMENT_ID_RE.match(item):
            raise HTTPException(status_code=400, detail=f"Invalid instrument_id format: {item}")
        instruments.append(item)
    instruments = list(dict.fromkeys(instruments))
    if "pool_watch" in payload:
        ack = await _confirm_pool_watch(payload["pool_watch"], instruments, user, subscribe=False)
        return {"unsubscribed": instruments, "count": len(instruments), "pool_watch": ack}
    if not instruments:
        return {"unsubscribed": [], "count": 0}
    bridge = get_bridge()
    if bridge is None:
        return {
            "unsubscribed": instruments,
            "count": len(instruments),
            "status": "bridge_unavailable",
        }
    try:
        await bridge.send_command(
            "unsubscribe_instruments", {"instruments": instruments}, timeout=2.0
        )
    except Exception as e:
        logger.debug(f"unsubscribe command send failed (non-fatal): {e}")
    return {"unsubscribed": instruments, "count": len(instruments)}


@api_router.get("/api/positions", response_model=list[dict[str, Any]])
async def get_positions(user: User = Depends(get_current_user)) -> Any:
    if _data_store is None:
        return []
    return _data_store.get_all_positions()


@api_router.get("/api/orders", response_model=list[dict[str, Any]])
async def get_orders(
    limit: int = Query(default=200, ge=1, le=2000), user: User = Depends(get_current_user)
) -> list:
    if _data_store is None:
        return []
    return _data_store.get_recent_orders(limit)


@api_router.get("/api/strategies", response_model=list[dict[str, Any]])
async def get_strategies(user: User = Depends(get_current_user)) -> Any:
    if _data_store is None:
        return []
    return _data_store.get_all_strategies()


# ═══════════════════════════════════════════════════════════════
# 策略市场 API
# ═══════════════════════════════════════════════════════════════


@api_router.get("/api/marketplace/categories", response_model=dict[str, Any])
async def marketplace_categories(user: User = Depends(get_current_user)) -> Any:
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_MARKETPLACE_GET_CATEGORIES, {})
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.get("/api/marketplace/tags", response_model=dict[str, Any])
async def marketplace_tags(user: User = Depends(get_current_user)) -> Any:
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_MARKETPLACE_GET_TAGS, {})
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.get("/api/marketplace/templates", response_model=dict[str, Any])
async def marketplace_list_templates(
    category: str | None = Query(default=None),
    search: str = Query(default=""),
    tags: str | None = Query(default=None),
    user: User = Depends(get_current_user),
) -> Any:
    payload: dict[str, Any] = {"search": search}
    if category:
        payload["category"] = category
    if tags:
        payload["tags"] = [t.strip() for t in tags.split(",") if t.strip()]
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_MARKETPLACE_LIST_TEMPLATES, payload)
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.get("/api/marketplace/templates/{template_id}", response_model=dict[str, Any])
async def marketplace_get_template(
    template_id: str,
    user: User = Depends(get_current_user),
) -> Any:
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_MARKETPLACE_GET_TEMPLATE,
            {"template_id": template_id},
        )
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.post("/api/marketplace/deploy", response_model=dict[str, Any])
async def marketplace_deploy(
    request: Request,
    user: User = Depends(require_admin),
) -> Any:
    # J4-01 (2026-09-22): 坏 JSON 直接 500 → 400 (口径对齐同文件 batch_cancel)
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON body") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Request body must be a JSON object")
    template_id = str(body.get("template_id", ""))
    if not template_id:
        raise HTTPException(status_code=400, detail="缺少 template_id")
    payload: dict[str, Any] = {"template_id": template_id}
    if "params" in body:
        payload["params"] = body["params"]
    if "symbols" in body:
        payload["symbols"] = body["symbols"]
    if "name" in body:
        payload["name"] = body["name"]
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_MARKETPLACE_DEPLOY, payload)
        write_audit_log(
            "CMD_MARKETPLACE_DEPLOY",
            {**payload, "operator": user.username},
            success=bool(ack.get("success")),
        )
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.get("/api/marketplace/instances", response_model=dict[str, Any])
async def marketplace_list_instances(user: User = Depends(get_current_user)) -> Any:
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_MARKETPLACE_LIST_INSTANCES, {})
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.post("/api/marketplace/instances/{instance_id}/{action}", response_model=dict[str, Any])
async def marketplace_control(
    instance_id: str,
    action: str,
    user: User = Depends(require_admin),
) -> Any:
    if action not in ("start", "pause", "resume", "stop"):
        raise HTTPException(status_code=400, detail=f"无效操作: {action}")
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_MARKETPLACE_CONTROL,
            {"instance_id": instance_id, "action": action},
        )
        write_audit_log(
            "CMD_MARKETPLACE_CONTROL",
            {"instance_id": instance_id, "action": action, "operator": user.username},
            success=bool(ack.get("success")),
        )
        return ack
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(503, "engine_command_failed", e, logger) from e


@api_router.get("/api/system/metrics", response_model=dict[str, Any])
async def get_system_metrics(user: User = Depends(get_current_user)) -> Any:
    if _metrics_collector is None:
        return {}
    return _metrics_collector.collect()


@api_router.get("/api/system/status", response_model=SystemStatusOut)
async def get_system_status(user: User = Depends(get_current_user)) -> Any:
    """系统状态摘要：复用 /api/health 的 engine/quote 口径 + 进程指标 + 内核快照。

    engine 离线 → status:"degraded"，绝不 5xx（离线一律降级）。
    """
    health = await health_check()
    engine = health.get("engine") or {"online": False}
    quote = health.get("quote") or {}
    metrics = _metrics_collector.collect() if _metrics_collector is not None else {}
    kernel = await _collect_kernel_summary()
    return {
        "status": "ok" if engine.get("online") else "degraded",
        "engine": engine,
        "quote": quote,
        "process": metrics,
        "kernel": kernel,
        "ts": int(_time.time()),
    }


@api_router.get("/api/system/config", response_model=SystemConfigOut)
async def get_system_config(user: User = Depends(require_admin_or_open_read)) -> Any:
    """系统配置白名单脱敏（绝不透出 _jwt_secret/_api_key_hash）。"""
    from ..config import config

    return {
        "require_auth": getattr(config, "require_auth", None),
        "is_production": getattr(config, "is_production", None),
        "host": getattr(config, "host", None),
        "port": getattr(config, "port", None),
        "api_key_configured": getattr(config, "has_api_key", None),
        "api_key_role": getattr(config, "api_key_role", None),
    }


@api_router.get("/api/system/snapshot", response_model=SystemSnapshotOut)
async def get_system_snapshot(user: User = Depends(get_current_user)) -> Any:
    """系统快照三段：data_store（纯读）+ kernel（引擎 IPC，离线降级）+ readiness（本地探测）。

    data_store 段与 ``/api/dashboard`` 共用 live+cache 合并实现（2026-12-03）：
    engine/trader 断连或资金字段缺失时回填 last-known-good 并标 stale + as_of。
    """
    summary = _data_store.get_dashboard_summary() if _data_store is not None else {}
    dashboard = _dashboard_summary_with_cache(summary)
    kernel = await _collect_kernel_summary()
    readiness: dict[str, Any] = {"available": False}
    try:
        # 纯读聚合（collect_readiness + summarize），不发告警
        # （log_readiness_summary() 默认 alert=True 会给只读 GET 端点引入告警副作用）；
        # 成功路径不写日志，失败路径记一条 WARNING（见下方 except）。
        from my_trader_pkg.engine.readiness_summary import collect_readiness, summarize

        items = collect_readiness()
        not_ready = [i for i in items if i.ok is False]
        readiness = {
            "ok": not not_ready,
            "items": [
                {"name": i.name, "ok": i.ok, "detail": i.detail, "status": i.status_text}
                for i in items
            ],
            "summary": summarize(items),
        }
    except Exception as e:  # 探测失败 → 显式降级为不可用（留痕，不静默吞异常）
        # 运行期可见性补齐（#7869 落的是 logger.debug，而本进程 root 钉在 INFO——
        # web_monitor/run_server.py:110/118-119 ⇒ 该分支运行期**不落任何日志**）。
        # 升为 WARNING 并带异常类型 + 消息摘要；异常原文只进日志、不回传响应体
        # （X-003/X-004/X-005，见 web_monitor/public_error.py）。
        logger.warning("readiness 探测失败 (非致命): %s: %s", type(e).__name__, e)
        readiness = {"available": False, "reason": "readiness_probe_failed"}
    return {
        "data_store": dashboard,
        "kernel": kernel,
        "readiness": readiness,
        "ts": int(_time.time()),
    }


@api_router.get("/api/audit/logs", response_model=list[str])
async def get_audit_logs(
    # G1 修复 (2026-08): 无鉴权模式 (MT_WEB_REQUIRE_AUTH=false) 下匿名 viewer
    # 也可读; 开启鉴权时保持 Admin-only —— 与全局鉴权策略对齐.
    user: User = Depends(require_admin_or_open_read),
    limit: int = Query(default=100, ge=1, le=500),
) -> Any:

    def _tail(path: Path, n: int) -> list[str]:
        from collections import deque

        if not path.exists():
            return []
        file_size = path.stat().st_size
        if file_size < 10_000_000:
            buf: deque[str] = deque(maxlen=n)
            with path.open("r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        buf.append(line)
            return list(buf)[-n:]
        tail_size = min(file_size, 1_000_000)
        with path.open("rb") as f:
            f.seek(max(0, file_size - tail_size))
            raw = f.read()
        lines = raw.decode("utf-8", errors="replace").splitlines()
        return [line.strip() for line in lines if line.strip()][-n:]

    # P1-10 修复 (2026-06-12): audit_log.py 已重构为委托模式, 不再有 _LOG_FILE.
    # 改用 common.audit 提供的统一审计写入器获取日志路径.
    try:
        from my_trader_pkg.common.audit import get_commands_audit_writer

        _audit_path = get_commands_audit_writer().path
        if _audit_path.exists():
            return await asyncio.to_thread(_tail, _audit_path, limit)
        return []
    except Exception as e:
        # F-05 (J4 batch3 P3, 2026-10-24)：读取失败不得与「无审计记录」同形返回
        # 200 []（管理员会误判为无事件）—— 显式 503 + 固定文案，真实原因只进日志。
        logger.warning(f"读取审计日志文件失败: {e}")
        raise internal_http(503, "audit_log_unreadable", e, logger) from e


# ═══════════════════════════════════════════════════════════════
# 策略控制
# ═══════════════════════════════════════════════════════════════


@api_router.post("/api/strategies/{strategy_id}/start", response_model=dict[str, Any])
async def start_strategy(strategy_id: str, user: User = Depends(require_operator)) -> Any:
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    payload = {"strategy_name": strategy_id}
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_STRATEGY_START, payload)
        write_audit_log("CMD_STRATEGY_START", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_STRATEGY_START",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/strategies/{strategy_id}/stop", response_model=dict[str, Any])
async def stop_strategy(strategy_id: str, user: User = Depends(require_operator)) -> Any:
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    payload = {"strategy_name": strategy_id}
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_STRATEGY_STOP, payload)
        write_audit_log("CMD_STRATEGY_STOP", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_STRATEGY_STOP",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/strategies/{strategy_id}/pause", response_model=dict[str, Any])
async def pause_strategy(strategy_id: str, user: User = Depends(require_operator)) -> Any:
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    payload = {"strategy_name": strategy_id}
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_STRATEGY_PAUSE, payload)
        write_audit_log("CMD_STRATEGY_PAUSE", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_STRATEGY_PAUSE",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/strategies/{strategy_id}/resume", response_model=dict[str, Any])
async def resume_strategy(strategy_id: str, user: User = Depends(require_operator)) -> Any:
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    payload = {"strategy_name": strategy_id}
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_STRATEGY_RESUME, payload)
        write_audit_log("CMD_STRATEGY_RESUME", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_STRATEGY_RESUME",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


# ═══════════════════════════════════════════════════════════════
# IPC 命令（写操作）
# ═══════════════════════════════════════════════════════════════


@api_router.post("/api/commands/cancel_order", response_model=dict[str, Any])
async def cmd_cancel_order(
    req: CommandCancelOrderRequest, user: User = Depends(require_trade)
) -> Any:
    payload: dict[str, Any] = {"order_id": req.order_id}
    if req.account_id:
        payload["account_id"] = req.account_id
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_CANCEL_ORDER,
            payload,
        )
        write_audit_log("CMD_CANCEL_ORDER", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_CANCEL_ORDER",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


class _BatchCancelResults(TypedDict):
    """``POST /api/commands/batch_cancel`` 的响应载荷形状（前端按此消费）。

    显式声明后，``results[...]`` 的 int 累加与 ``errors`` 列表 append 均由类型系统
    校验，无需再逐行挂类型忽略注释（P2-14 类型豁免清偿）。
    """

    cancelled: int
    failed: int
    errors: list[dict[str, Any]]


@api_router.post("/api/commands/batch_cancel", response_model=BatchCancelOut)
async def cmd_batch_cancel(req: Request, user: User = Depends(require_admin)) -> Any:
    try:
        body = await req.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON body") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Request body must be a JSON object")
    order_ids = body.get("order_ids", [])
    if not isinstance(order_ids, list):
        raise HTTPException(status_code=400, detail="order_ids must be a list")
    if len(order_ids) > 100:
        raise HTTPException(
            status_code=400,
            detail=f"Batch size limit exceeded: requested {len(order_ids)}, maximum 100",
        )
    # S-007-followup：批量撤单顶层可选 account_id，透传给每笔 IPC payload。
    # 不强校验 None / 空串，留 dispatcher `_get_exec_callback` 做"非空 ≠ default"决策；
    # 但带值时必须符合 _ACCOUNT_ID_PATTERN 防注入（与单笔 schema 对齐）。
    raw_account_id = body.get("account_id")
    account_id: str | None = None
    if raw_account_id is not None:
        if not isinstance(raw_account_id, str):
            raise HTTPException(status_code=400, detail="account_id must be a string if provided")
        _ACCOUNT_RE = _re.compile(r"^[A-Za-z0-9_\-.]{1,64}$")
        if not _ACCOUNT_RE.match(raw_account_id):
            raise HTTPException(status_code=400, detail="account_id format invalid")
        account_id = raw_account_id
    _ORDER_ID_RE = _re.compile(r"^[A-Za-z0-9_-]{1,64}$")
    results: _BatchCancelResults = {"cancelled": 0, "failed": 0, "errors": []}
    deadline = asyncio.get_running_loop().time() + 30.0
    for oid in order_ids:
        if asyncio.get_running_loop().time() > deadline:
            remaining = len(order_ids) - results["cancelled"] - results["failed"]
            if remaining > 0:
                results["failed"] += remaining
                results["errors"].append(
                    {"order_id": "*", "error": "batch timeout after 30s, remaining orders skipped"}
                )
            break
        if not isinstance(oid, str) or not oid.strip():
            results["failed"] += 1
            results["errors"].append({"order_id": oid, "error": "invalid order_id"})
            continue
        if not _ORDER_ID_RE.match(oid):
            results["failed"] += 1
            results["errors"].append({"order_id": oid, "error": "order_id format invalid"})
            continue
        payload: dict[str, Any] = {"order_id": oid}
        if account_id:
            payload["account_id"] = account_id
        try:
            await _dispatch_command(ipc_bridge.messages.CMD_CANCEL_ORDER, payload)
            results["cancelled"] += 1
            write_audit_log(
                "CMD_CANCEL_ORDER", {**payload, "operator": user.username}, success=True
            )
        except HTTPException as e:
            results["failed"] += 1
            results["errors"].append({"order_id": oid, "error": e.detail})
            write_audit_log(
                "CMD_CANCEL_ORDER",
                {**payload, "operator": user.username},
                success=False,
                error=e.detail,
            )
        except Exception as e:
            results["failed"] += 1
            results["errors"].append(
                {"order_id": oid, "error": public_error_text(str(e), fallback="cancel_failed")}
            )
            write_audit_log(
                "CMD_CANCEL_ORDER",
                {**payload, "operator": user.username},
                success=False,
                error=str(e),
            )
    return results


@api_router.post("/api/commands/submit_order", response_model=dict[str, Any])
async def cmd_submit_order(
    req: CommandSubmitOrderRequest,
    http_request: Request,
    user: User = Depends(require_trade),
) -> Any:
    if req.quantity > 1_000_000:
        raise HTTPException(
            status_code=400, detail=f"Quantity exceeds limit: {req.quantity} > 1,000,000"
        )
    if req.price is not None and _data_store is not None:
        quote = _data_store.get_quote(req.symbol)
        if quote is not None:
            upper = quote.upper_limit
            lower = quote.lower_limit
            # 关键：upper/lower 默认值为 0.0（行情未推送或非涨跌停品种），
            # 用 `>= 0` 会让 0.0 的兜底值被当成"涨停=0元"，从而 req.price > 0 时
            # 误拦下所有正常订单。必须 `> 0` 才表示"上限已设置"。
            if upper is not None and upper > 0 and req.price > upper:
                raise HTTPException(
                    status_code=400, detail=f"Price {req.price} exceeds upper limit {upper}"
                )
            if lower is not None and lower > 0 and req.price < lower:
                raise HTTPException(
                    status_code=400, detail=f"Price {req.price} below lower limit {lower}"
                )
    # 边界字段映射：REST 层惯用 symbol，引擎 on_submit_order 权威契约读 instrument_id
    # （风控链 restricted_list / fat_finger / 投资合规全部 keyed on instrument_id）。
    payload = {
        "instrument_id": req.symbol,
        "symbol": req.symbol,
        "side": req.side,
        "order_type": req.order_type,
        "quantity": req.quantity,
    }
    if req.price is not None:
        payload["price"] = req.price
    # 多账户路由：body account_id 优先（对齐 cancel/close/reverse/modify 约定），
    # 缺省回退前端 authHeaders() 每个请求都带的 X-Account-Id 头 —— 此前两端都不读，
    # Engine 侧 on_submit_order 按 payload.account_id 精确路由 (_account_execs)，
    # 缺失时落全局兜底（第一账户），UI 切到账户 B 下单实际打在账户 A。
    account_id = req.account_id
    if not account_id:
        header_account = (http_request.headers.get("X-Account-Id") or "").strip()
        if header_account:
            if not _re.match(r"^[A-Za-z0-9_\-.]{1,64}$", header_account):
                raise HTTPException(status_code=400, detail="X-Account-Id header format invalid")
            account_id = header_account
    if account_id:
        payload["account_id"] = account_id
    # F-002 (2026-08-16)：胖手指二次确认重提标记透传 —— 引擎 order_handler
    # 首次拒绝时返回 fat_finger_requires_confirmation，前端弹确认后带此标记重提。
    # 24H-001 (2026-08-17)：重提必须同时携带引擎下发的一次性确认令牌
    # (fat_finger_confirm_token)；仅凭自报布尔不再被引擎采信。
    if req.fat_finger_confirmed:
        payload["fat_finger_confirmed"] = True
    if req.fat_finger_confirm_token:
        payload["fat_finger_confirm_token"] = req.fat_finger_confirm_token
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_SUBMIT_ORDER,
            payload,
        )
        write_audit_log("CMD_SUBMIT_ORDER", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_SUBMIT_ORDER",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/commands/close_position", response_model=dict[str, Any])
async def cmd_close_position(
    req: CommandClosePositionRequest, user: User = Depends(require_trade)
) -> Any:
    payload: dict[str, Any] = {"symbol": req.symbol, "side": req.side, "quantity": req.quantity}
    if req.account_id:
        payload["account_id"] = req.account_id
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_CLOSE_POSITION,
            payload,
        )
        write_audit_log("CMD_CLOSE_POSITION", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_CLOSE_POSITION",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/commands/reverse_position", response_model=dict[str, Any])
async def cmd_reverse_position(
    req: CommandReversePositionRequest, user: User = Depends(require_trade)
) -> Any:
    payload: dict[str, Any] = {"symbol": req.symbol, "current_side": req.current_side}
    if req.account_id:
        payload["account_id"] = req.account_id
    try:
        ack = await _dispatch_command(
            ipc_bridge.messages.CMD_REVERSE_POSITION,
            payload,
        )
        write_audit_log(
            "CMD_REVERSE_POSITION", {**payload, "operator": user.username}, success=True
        )
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_REVERSE_POSITION",
            {**payload, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.post("/api/commands/strategy/start")
async def cmd_strategy_start(
    req: CommandStrategyRequest, user: User = Depends(require_operator)
) -> Any:
    if not _STRATEGY_ID_RE.match(req.strategy_name):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_name: {req.strategy_name}")
    from fastapi.responses import RedirectResponse

    return RedirectResponse(url=f"/api/strategies/{req.strategy_name}/start", status_code=307)


@api_router.post("/api/commands/strategy/stop")
async def cmd_strategy_stop(
    req: CommandStrategyRequest, user: User = Depends(require_operator)
) -> Any:
    if not _STRATEGY_ID_RE.match(req.strategy_name):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_name: {req.strategy_name}")
    from fastapi.responses import RedirectResponse

    return RedirectResponse(url=f"/api/strategies/{req.strategy_name}/stop", status_code=307)


@api_router.post("/api/commands/emergency_stop", response_model=dict[str, Any])
async def cmd_emergency_stop(request: Request, user: User = Depends(require_admin)) -> Any:
    """红色按钮：撤销所有未决订单并停止所有策略。

    项目规则 10.3 要求：Web Monitor 的 CMD_EMERGENCY_STOP 必须能在 1 秒内
    撤销所有未决订单并停止策略；审计日志必写。
    """
    client_ip = _get_client_ip(request)
    payload = {"reason": "emergency_stop", "operator": user.username}
    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        if bridge._cmd_client is not None:
            ack = await bridge._cmd_client.send_emergency(
                ipc_bridge.messages.CMD_EMERGENCY_STOP, payload
            )
        else:
            ack = await bridge.send_command(
                ipc_bridge.messages.CMD_EMERGENCY_STOP, payload, timeout=1.0
            )
    except ConnectionError as e:
        write_audit_log(
            "CMD_EMERGENCY_STOP", payload, success=False, error=str(e), source_ip=client_ip
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    except TimeoutError:
        write_audit_log(
            "CMD_EMERGENCY_STOP", payload, success=False, error="timeout", source_ip=client_ip
        )
        raise HTTPException(status_code=503, detail="Emergency stop timeout (1s)") from None
    except Exception as e:
        # F-02 (J4 batch3 P3, 2026-10-24)：非连接类异常（私有属性漂移 AttributeError /
        # send_emergency RuntimeError 等）旧实现直接冒泡 500 且无审计 —— 安全动作
        # 「失败也要留痕」在异常分支断链。先审计再收敛固定文案。
        write_audit_log(
            "CMD_EMERGENCY_STOP",
            payload,
            success=False,
            error=f"{type(e).__name__}: {e}",
            source_ip=client_ip,
        )
        raise internal_http(500, "emergency_stop_failed", e, logger) from e
    if not ack.get("success", False):
        err = ack.get("error") or "command failed"
        write_audit_log(
            "CMD_EMERGENCY_STOP", payload, success=False, error=err, source_ip=client_ip
        )
        raise HTTPException(status_code=400, detail=err)
    write_audit_log("CMD_EMERGENCY_STOP", payload, success=True, source_ip=client_ip)
    return ack


class ResumeTradingAck(_BaseModel):
    """BS-F03 急停在线恢复回执 —— 引擎 ack（risk_handler.on_resume_trading）全字段。

    返回路径的字段并集（幂等/拒绝/成功），缺一会被 response_model 过滤 ⇒
    前端消费面失真，故逐字段对齐源实现。

    ⚠ 2026-09-29 独立审计补丁：原模型漏了成功路径的 ``released_halt_reason``
    （``risk_handler.on_resume_trading`` 成功分支返回）—— 这正是本 docstring 警告的
    「缺字段被过滤」形态，会让 HTTP 面丢掉「被解除的急停原因」。
    ⚠ 2026-09-29 第三次独立复核补丁：同族还漏了成功路径的 ``strategies_restarted``
    （本通道只解急停闩、不重启策略）—— 不补则运维会误以为策略已恢复；**新增字段
    必须同步 ``risk_handler.on_resume_trading`` 的返回键集**（本模型是它唯一的过滤面）。
    """

    success: bool
    was_halted: bool
    halted: bool
    message: str | None = None
    error: str | None = None
    halt_reason: str | None = None
    released_halt_reason: str | None = None
    strategies_restarted: bool | None = None


@api_router.post("/api/commands/resume_trading", response_model=ResumeTradingAck)
async def cmd_resume_trading(
    request: Request, user: User = Depends(require_admin)
) -> ResumeTradingAck:
    """BS-F03（2026-09-28 终局轮，用户裁决「建设」）：急停在线恢复.

    权限=admin（与急停同级）；双闸在引擎侧强制——body 须带
    ``reason``（解除理由）与 ``confirm_halt_reason``（与当前急停原因逐字一致，
    先经 /api/risk/guards 的 trading_halt_reason 读到再解除）。
    """

    client_ip = _get_client_ip(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        # J4-01 同族（2026-09-22 定：坏体不入 500）：JSON 数组/字符串/null 体直接
        # ``.get`` 会抛 AttributeError → HTTP 500，且异常发生在 write_audit_log 之前
        # （连审计都不写）。此处归一为空对象，交给引擎侧 reason 闸给出 400 语义的拒绝。
        body = {}
    payload = {
        "reason": str(body.get("reason") or ""),
        "confirm_halt_reason": str(body.get("confirm_halt_reason") or ""),
        "operator": user.username,
    }
    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_bridge.messages.CMD_RESUME_TRADING, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except (ConnectionError, TimeoutError) as e:
        write_audit_log(
            "CMD_RESUME_TRADING", payload, success=False, error=str(e), source_ip=client_ip
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    except Exception as e:
        # F-02 (J4 batch3 P3, 2026-10-24)：send_command 的非连接类异常同样先审计
        # 再收敛（同 emergency_stop 口径）。
        write_audit_log(
            "CMD_RESUME_TRADING",
            payload,
            success=False,
            error=f"{type(e).__name__}: {e}",
            source_ip=client_ip,
        )
        raise internal_http(500, "resume_trading_failed", e, logger) from e
    ok = bool(ack.get("success", False)) if isinstance(ack, dict) else False
    write_audit_log(
        "CMD_RESUME_TRADING",
        payload,
        success=ok,
        error=None if ok else str(ack.get("error") if isinstance(ack, dict) else "unknown"),
        source_ip=client_ip,
    )
    if not ok:
        raise HTTPException(
            status_code=400,
            detail=str(ack.get("error") if isinstance(ack, dict) else "command failed"),
        )
    # ack 字段集与 ResumeTradingAck 逐字段对齐（见模型 docstring），收尾校验转换
    return ResumeTradingAck.model_validate(ack)


# 债-16 (2026-09-14): 一键全平进程内幂等 —— (account:symbol) → 最近下发时刻.
# 运维重试整端点时 30s 内同标的不再重复下发(防重复真单); 结果未知由人工
# 核对持仓兜底. 仅进程内有效(跨重启幂等依赖柜台侧撤单/持仓核对).
_EMERGENCY_CLOSE_IN_FLIGHT: dict[str, float] = {}
_EMERGENCY_CLOSE_DEDUP_TTL = 30.0


async def _emergency_close_all_via_bridge(bridge: Any, operator: str) -> dict[str, Any]:
    """P1-J: 一键全平编排 — 紧急停止 + 查全部持仓 + 逐标的市价平仓.

    与 scripts/emergency_close_all.py 的 run_emergency_close_all 同逻辑, 但走
    web 进程的 ``bridge.send_command`` —— 刻意不跨包 import scripts(api.py
    自身的 import fallback 已证明 web 进程运行环境不固定, 紧急平仓端点必须
    自包含、零跨包依赖才能在关键时刻可靠工作).

    bridge 须非 None. 返回结构化执行报告.
    """
    global _EMERGENCY_CLOSE_IN_FLIGHT
    report: dict = {
        "emergency_stop": None,
        "positions_found": {},
        "close_results": [],
        "ok": True,
    }

    # 阶段 1: 紧急停止(停所有策略 + 撤所有挂单), 1s SLO
    stop = await bridge.send_command(
        ipc_bridge.messages.CMD_EMERGENCY_STOP,
        {"reason": "emergency_close_all", "operator": operator},
        timeout=1.0,
    )
    report["emergency_stop"] = stop
    if not (isinstance(stop, dict) and stop.get("success")):
        report["ok"] = False

    # 阶段 2: 发现账户 + 查持仓
    diag = await bridge.send_command(
        ipc_bridge.messages.CMD_RISK_GUARDS_STATUS, {}, timeout=COMMAND_TIMEOUT_SEC
    )
    # 债-16 (2026-09-14): 取不到账户/风控状态 ≠ 无持仓 —— 旧实现 diag 异常时
    # accounts=[] → 平仓循环空 → ok 保持 True 静默返 200「成功」, 操作员以为
    # 已全平(实际 0 笔)。显式失败 + error, 失败可重试但绝不假成功。
    if not isinstance(diag, dict) or "all_accounts" not in diag:
        report["ok"] = False
        report["error"] = "取不到账户/风控状态(diag 异常), 未执行任何平仓 —— 请人工核对持仓"
        return report
    accounts = list((diag.get("all_accounts") or {}).keys())
    positions: dict[str, dict[str, int]] = {}
    errors: list[str] = []
    for acc in accounts:
        st = await bridge.send_command(
            ipc_bridge.messages.CMD_RISK_GUARDS_STATUS,
            {"account_id": acc},
            timeout=COMMAND_TIMEOUT_SEC,
        )
        ep = st.get("engine_position") if isinstance(st, dict) else None
        if isinstance(ep, dict) and ep.get("error"):
            # 单账户持仓取不到 = 该账户未知(≠ 空仓), 全局 fail 但不中断其余账户
            report["ok"] = False
            errors.append(f"{acc}: {ep['error']}")
            continue
        raw = ep.get("positions") if isinstance(ep, dict) else None
        if raw is None:
            # engine_position 键整体缺失 = 该账户持仓不可知, 同上处理
            report["ok"] = False
            errors.append(f"{acc}: 持仓状态不可用")
            continue
        acc_pos: dict[str, int] = {}
        for sym, qty in raw.items():
            # 与仓内交易端点同款防御: bool 是 int 子类(True→1 股)、非整数 float
            # 会被 int() 静默截断改小委托量 —— 均按「不可解析」处理。
            unparseable = isinstance(qty, bool) or (isinstance(qty, float) and not qty.is_integer())
            if not unparseable:
                try:
                    q = int(qty)
                except (TypeError, ValueError, OverflowError):
                    unparseable = True
            if unparseable:
                # W-1 (2026-09-15 交易动作审计): 数量不可解析 = 该标的持仓未知,
                # ≠ 无持仓(债-16 同族第三缺口)。静默 continue 会让全坏值账户以
                # 空 positions 进入平仓循环 → ok=True 假成功。0 是确定的
                # 「无持仓」仍合法跳过; 坏值必须记 error + ok=False。
                report["ok"] = False
                errors.append(f"{acc}/{sym}: 持仓数量不可解析({qty!r}), 未知≠空仓")
                continue
            if q != 0:
                acc_pos[str(sym)] = q
        if acc_pos:
            positions[acc] = acc_pos
    report["positions_found"] = positions
    if errors:
        report["errors"] = errors

    # 阶段 3: 逐标的市价平仓(尽力而为, 单笔失败不中断其余)
    # 债-16: 进程内幂等 —— 运维重试整端点时同 (account,symbol) 30s 内不再
    # 重复下发(结果未知 ≠ 失败, 防重复真单)。跨进程重启后的幂等由柜台侧
    # 撤单/持仓核对兜底(超本端点范围)。
    _now = _time.monotonic()
    for key in [
        k for k, t in _EMERGENCY_CLOSE_IN_FLIGHT.items() if _now - t > _EMERGENCY_CLOSE_DEDUP_TTL
    ]:
        _EMERGENCY_CLOSE_IN_FLIGHT.pop(key, None)
    for acc, acc_pos in positions.items():
        for sym, q in acc_pos.items():
            dedup_key = f"{acc}:{sym}"
            last = _EMERGENCY_CLOSE_IN_FLIGHT.get(dedup_key)
            if last is not None and _now - last < _EMERGENCY_CLOSE_DEDUP_TTL:
                # 债-52 (2026-09-14 二轮审计): dedup 命中 = 上一笔「结果未知」
                # 在 30s 窗口内 —— 未知 ≠ 成功, 该标的本轮未确认平掉, 整体
                # 不得报 ok=True(静默成功复活); 结果未知由人工核对持仓兜底。
                report["ok"] = False
                report["close_results"].append(
                    {
                        "account": acc,
                        "symbol": sym,
                        "side": "LONG" if q > 0 else "SHORT",
                        "quantity": abs(q),
                        "deduped": True,
                        "result_unknown": True,
                    }
                )
                continue
            _EMERGENCY_CLOSE_IN_FLIGHT[dedup_key] = _now
            side = "LONG" if q > 0 else "SHORT"
            entry: dict = {
                "account": acc,
                "symbol": sym,
                "side": side,
                "quantity": abs(q),
            }
            try:
                ack = await bridge.send_command(
                    ipc_bridge.messages.CMD_CLOSE_POSITION,
                    {
                        "symbol": sym,
                        "side": side,
                        "quantity": abs(q),
                        "account_id": acc,
                        # BS-S10（业务状态专项 20260928）: 标记应急平仓 —— 引擎侧
                        # 豁免本端点阶段 1 自己置位的急停闸。旧实现全平自锁：阶段 1
                        # halt 后阶段 3 平仓单全被拦，端点永远平不掉仓。
                        "emergency": True,
                    },
                    timeout=COMMAND_TIMEOUT_SEC,
                )
                entry["success"] = bool(ack.get("success")) if isinstance(ack, dict) else False
                if not entry["success"]:
                    entry["error"] = str(ack.get("error")) if isinstance(ack, dict) else "unknown"
                    # 债-52 (#5474 复核): 只有「引擎明确应答拒绝」的 **dict ack**
                    # 才是已知失败 → 释放幂等键, 30s 内重试立即可重发。非 dict
                    # ack(error="unknown")与异常/超时同属**结果未知** —— 平仓
                    # 是否已成交不可判, 保留键防重复真单(#5472 原保守语义)。
                    if isinstance(ack, dict):
                        _EMERGENCY_CLOSE_IN_FLIGHT.pop(dedup_key, None)
            except Exception as e:
                entry["success"] = False
                entry["error"] = f"{type(e).__name__}: {e}"
                # 结果未知: 保留幂等键(30s 内重试去重, 防重复真单)
            report["close_results"].append(entry)
            if not entry["success"]:
                report["ok"] = False
    return report


@api_router.post("/api/commands/emergency_close_all", response_model=EmergencyCloseAllOut)
async def cmd_emergency_close_all(request: Request, user: User = Depends(require_admin)) -> Any:
    """一键全平: 紧急停止(停所有策略 + 撤所有挂单) + 市价平掉所有持仓.

    比 emergency_stop 多"平仓"一步. 用于策略失控 / 行情极端需要彻底离场.
    审计日志必写.
    """
    client_ip = _get_client_ip(request)
    audit_args = {"operator": user.username}
    bridge = get_bridge()
    if bridge is None:
        write_audit_log(
            "CMD_EMERGENCY_CLOSE_ALL",
            audit_args,
            success=False,
            error="IPC bridge not initialized",
            source_ip=client_ip,
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        report = await _emergency_close_all_via_bridge(bridge, user.username)
    except ConnectionError as e:
        write_audit_log(
            "CMD_EMERGENCY_CLOSE_ALL",
            audit_args,
            success=False,
            error=str(e),
            source_ip=client_ip,
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    except TimeoutError:
        write_audit_log(
            "CMD_EMERGENCY_CLOSE_ALL",
            audit_args,
            success=False,
            error="timeout",
            source_ip=client_ip,
        )
        raise HTTPException(status_code=503, detail="Emergency close-all timeout") from None
    except Exception as e:
        # F-02 (J4 batch3 P3, 2026-10-24)：全平编排内非连接类异常（阶段 1 急停即抛
        # RuntimeError 等）旧实现直接冒泡 500 且无审计。先审计再收敛固定文案；
        # 编排函数内部不抛 HTTPException（逐笔自捕获），此处不会误吞 4xx。
        write_audit_log(
            "CMD_EMERGENCY_CLOSE_ALL",
            audit_args,
            success=False,
            error=f"{type(e).__name__}: {e}",
            source_ip=client_ip,
        )
        raise internal_http(500, "emergency_close_all_failed", e, logger) from e
    write_audit_log(
        "CMD_EMERGENCY_CLOSE_ALL",
        audit_args,
        success=bool(report.get("ok")),
        error=None if report.get("ok") else "partial failure",
        source_ip=client_ip,
    )
    if not report.get("ok"):
        # 债-52: 失败仍返 200 会被巡检/客户端误判成功(对齐 emergency_stop
        # 失败抛 503 的姊妹口径); body 保留完整 report 供人工处置。
        raise HTTPException(
            status_code=503,
            detail={"message": "emergency_close_all 未完全成功", "report": report},
        )
    return report


def _engine_capability_snapshot(bridge: Any | None) -> dict[str, Any]:
    """把 Engine 在线状态与能力快照绑定，禁止 Web 使用过期可用状态。"""

    if bridge is None or not bool(getattr(bridge, "engine_online", False)):
        return {
            "schema_version": "capability.v2",
            "capabilities": [
                {
                    "name": "algorithm_execution",
                    "enabled": False,
                    "status": "unavailable",
                    "reason": "engine_offline",
                    "source": "web_ipc_bridge",
                }
            ],
        }
    snapshot = bridge.capability_snapshot
    return snapshot if isinstance(snapshot, dict) else {}


@api_router.get("/api/commands/engine_status", response_model=EngineStatusOut)
async def cmd_engine_status(user: User = Depends(get_current_user)) -> Any:
    bridge = get_bridge()
    return {
        "connected": bool(bridge and bridge.engine_online),
        "ipc_bridge_active": bridge is not None,
        "last_event_ts": bridge.last_snapshot_ts if bridge else None,
        "capabilities": _engine_capability_snapshot(bridge),
    }


# ═══════════════════════════════════════════════════════════════
# 监控端点
# ═══════════════════════════════════════════════════════════════


@api_router.get("/api/monitor/connections", response_model=ConnectionStatsOut)
async def get_connection_stats(user: User = Depends(get_current_user)) -> Any:
    if _ws_manager is None:
        return {
            "active_connections": 0,
            "total_connections": 0,
            "max_connections": config.max_connections,
        }
    return {
        "active_connections": _ws_manager.connection_count,
        "total_connections": _ws_manager.total_connections,
        "max_connections": config.max_connections,
        "active_topics": list(_ws_manager.active_topics),
        "topic_subscriber_counts": {
            topic: _ws_manager.get_topic_subscriber_count(topic)
            for topic in _ws_manager.active_topics
        },
    }


@api_router.get("/api/diagnostics/summary", response_model=DiagnosticsSummaryOut)
async def get_diagnostics_summary(user: User = Depends(get_current_user)) -> Any:
    """诊断页聚合接口 — 单次返回 engine_status + connections + infra_health。

    C5 修复 (2026-08-07)：前端 DiagnosticsView 此前对 ``/api/commands/engine_status``、
    ``/api/monitor/connections``、``/api/infra/health`` 各起一条 10s 轮询。
    聚合后一次请求拿全部；infra 子系统故障不拖垮整体（独立 try/except 降级）。
    子口径与各独立端点完全一致（复用同一实现，无双写）。
    """
    bridge = get_bridge()
    engine_status = {
        "connected": bool(bridge and bridge.engine_online),
        "ipc_bridge_active": bridge is not None,
        "last_event_ts": bridge.last_snapshot_ts if bridge else None,
        "capabilities": _engine_capability_snapshot(bridge),
    }
    if _ws_manager is None:
        connections: dict[str, Any] = {
            "active_connections": 0,
            "total_connections": 0,
            "max_connections": config.max_connections,
        }
    else:
        connections = {
            "active_connections": _ws_manager.connection_count,
            "total_connections": _ws_manager.total_connections,
            "max_connections": config.max_connections,
            "active_topics": list(_ws_manager.active_topics),
            "topic_subscriber_counts": {
                topic: _ws_manager.get_topic_subscriber_count(topic)
                for topic in _ws_manager.active_topics
            },
        }
    try:
        try:
            from .extras import infra_health
        except ImportError:  # pragma: no cover - 顶层模块导入风格兜底
            from web_monitor.routers.extras import infra_health

        infra = await infra_health(user=user)
    except Exception as e:
        logger.debug(f"diagnostics summary infra 降级: {e}")
        infra = {"available": False}
    kernel = await _collect_kernel_summary()
    return {
        "engine_status": engine_status,
        "connections": connections,
        "infra": infra,
        "kernel": kernel,
        "ts": int(_time.time()),
    }


async def _collect_kernel_summary() -> dict[str, Any]:
    """主 HFT 内核只读快照；失败不影响 engine_status / infra。"""
    kernel: dict[str, Any] = {
        "available": False,
        "error": "engine_offline",
        "ts_ns": None,
        "snapshot": None,
    }
    bridge = get_bridge()
    if bridge is None or not getattr(bridge, "engine_online", False):
        return kernel
    try:
        raw: Any = await bridge.send_command(messages.CMD_KERNEL_SNAPSHOT, {}, timeout=2.0)
    except TimeoutError:
        kernel["error"] = "ipc_timeout"
        return kernel
    except Exception as e:
        logger.debug("diagnostics summary kernel 降级: %s", e)
        kernel["error"] = "ipc_error"
        return kernel
    if not isinstance(raw, dict):
        kernel["error"] = "ipc_error"
        return kernel
    if raw.get("success") and isinstance(raw.get("snapshot"), dict):
        return {
            "available": True,
            "error": None,
            "ts_ns": raw.get("ts_ns"),
            "snapshot": raw["snapshot"],
        }
    err = raw.get("error")
    if err == "introspect_error":
        kernel["error"] = "introspect_error"
        detail = raw.get("detail")
        if detail:
            kernel["detail"] = str(detail)[:200]
    elif err in ("node_missing", "engine_offline"):
        kernel["error"] = "engine_offline"
    else:
        kernel["error"] = "ipc_error"
    return kernel


# ═══════════════════════════════════════════════════════════════
# R9-B-4 / P1-13：客户面「一键导出诊断包」（Web 入口）
# ═══════════════════════════════════════════════════════════════
#: 同一时刻只允许一个导出任务：采集含 schtasks 子进程与日志读盘，串行避免资源放大。
_DIAGNOSTICS_EXPORT_LOCK = threading.Lock()
#: 压缩包上限：输入上界受控 —— 日志候选 <= 200 份 × 每份尾部 200KB（约 40MB 文本，
#: deflate 后通常 < 数 MB），健康快照 <= 512KB、版本指纹 < 10KB；64MB 是异常保护而非
#: 预期体量。超限即拒绝，防止异常大的日志目录把响应拖成不可控体量（客户也传不出去）。
_DIAGNOSTICS_EXPORT_MAX_BYTES = 64 * 1024 * 1024
#: 日志候选上限：超过就截断，并在包内报告里如实登记（不静默丢，也不无限采集）。
_DIAGNOSTICS_EXPORT_MAX_LOG_FILES = 200


def _diagnostics_app_root() -> Path:
    """应用根（含 my_trader_pkg/ 与 logs/）—— 与 CLI 的 --root 默认值同一口径。"""
    from my_trader_pkg.diagnostics.collector import application_root

    return application_root()


def _build_diagnostics_zip(tmp_dir: Path) -> Path:
    """阻塞式采集 + 打包（线程池执行）。临时目录由调用方创建并负责清理。

    拆开目录生命周期（目录在事件循环侧创建）是为了让**取消路径**也能删干净：
    若目录在 worker 线程内创建，请求被取消时协程拿不到路径、无人清理。
    """
    from my_trader_pkg.diagnostics.collector import build_bundle

    out_path = tmp_dir / f"diagnostics_{_project_now_cn().strftime('%Y%m%d_%H%M%S')}.zip"
    report = build_bundle(
        _diagnostics_app_root(),
        out_path,
        max_log_files=_DIAGNOSTICS_EXPORT_MAX_LOG_FILES,
    )
    # 结构化摘要：只记计数，不写客户路径 / 凭证明文（包内报告已逐项登记失败项）。
    logger.info(
        "诊断包导出完成: collected=%d failed=%d denied=%d bytes=%d",
        len(report.collected),
        len(report.failed),
        len(report.skipped_denied),
        out_path.stat().st_size,
    )
    return out_path


@api_router.get(
    "/api/diagnostics/export",
    # 响应是 ZIP 二进制：照 /api/data/export 的既有声明方式显式置 response_model=None +
    # response_class，避免 FastAPI 把 200 错列进 application/json。
    response_model=None,
    response_class=FileResponse,
)
async def export_diagnostics_bundle(
    user: User = Depends(require_admin_or_open_read),
) -> Any:
    """一键导出脱敏诊断包（zip，文件名带时间戳）。

    安全口径（A 档：Web 鉴权 / 数据外泄面）：

    - 鉴权 require_admin_or_open_read：与 /api/audit/logs 同款 —— 开鉴权时 admin-only
      （viewer / 只读 API key 一律 403），关鉴权开发姿态放行；导出物含原始日志文本，
      不得对只读角色开放（AUDIT-8836 C2）。发行默认账号即 admin，不损害客户。
    - 采集 / 脱敏 / 打包**唯一实现**在 my_trader_pkg/diagnostics/collector.py；
      日志来源 = runtime_paths.log_dir()（MT_WEB_LOG_DIR → <state>/logs），
      <app_root>/logs 仅作开发树兼容；不再采集状态根野生文件（AUDIT-8836 B1/B2）。
    - 响应体只有 zip 字节；Content-Disposition 只含 diagnostics_<时间戳>.zip，
      不含客户路径 / 用户名 / 主机名。
    - 临时文件：事件循环侧 tempfile.mkdtemp 创建，响应发送后 BackgroundTask 删除；
      采集失败 / 产物不可读 / 超限 / 审计写失败 / 请求取消（CancelledError）都立即删除。
    - 审计 fail-closed（AUDIT-8836 C1）：write_audit_log(..., raise_on_error=True)，
      AuditWriter 真实写失败（磁盘满 / 目录不可写等）会抛异常 ⇒ 拒绝导出并删临时目录。
    - 并发：进程内 threading.Lock 非阻塞抢占，忙时 429（不排队放大资源）。
    - 失败分支写结构化日志并返 500/413，不吞异常、不把内部路径塞进响应。
    """
    if not _DIAGNOSTICS_EXPORT_LOCK.acquire(blocking=False):
        raise HTTPException(status_code=429, detail="诊断包正在生成，请稍后重试")
    try:
        tmp_dir = Path(tempfile.mkdtemp(prefix="hx-diag-export-"))
        try:
            zip_path = await asyncio.to_thread(_build_diagnostics_zip, tmp_dir)
        except asyncio.CancelledError:
            # 客户端断开 / 任务取消：worker 可能仍在收尾，先删目录（其后续写入会自行失败）。
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
        except Exception:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            logger.exception("诊断包导出失败（采集/打包异常）: operator=%s", user.username)
            raise HTTPException(status_code=500, detail="诊断包生成失败，请稍后重试") from None
        try:
            size = zip_path.stat().st_size
        except OSError:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            logger.exception("诊断包导出失败（产物不可读）: operator=%s", user.username)
            raise HTTPException(status_code=500, detail="诊断包生成失败，请稍后重试") from None
        if size > _DIAGNOSTICS_EXPORT_MAX_BYTES:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            logger.error(
                "诊断包超过大小上限，已拒绝导出: bytes=%d limit=%d operator=%s",
                size,
                _DIAGNOSTICS_EXPORT_MAX_BYTES,
                user.username,
            )
            raise HTTPException(status_code=413, detail="诊断包超过大小上限，请先清理日志后重试")
        try:
            # 数据外发面（A 档）：审计写失败必须拒绝导出（raise_on_error 让失败可达）。
            write_audit_log(
                "EXPORT_DIAGNOSTICS",
                {"operator": user.username, "bytes": size},
                raise_on_error=True,
            )
        except Exception:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            logger.exception("诊断包导出审计写入失败，已拒绝导出: operator=%s", user.username)
            raise HTTPException(status_code=500, detail="诊断包生成失败，请稍后重试") from None
        return FileResponse(
            zip_path,
            media_type="application/zip",
            filename=zip_path.name,
            background=BackgroundTask(shutil.rmtree, tmp_dir, True),
        )
    finally:
        _DIAGNOSTICS_EXPORT_LOCK.release()


@api_router.get("/api/monitor/alerts", response_model=AlertsListOut)
async def get_alerts(
    limit: int = Query(default=50, ge=1, le=500),
    level: str | None = Query(default=None, pattern="^(warning|critical)$"),
    user: User = Depends(get_current_user),
) -> Any:
    if _alert_manager is None:
        return {"alerts": [], "total": 0}
    return {"alerts": _alert_manager.get_alerts(limit, level), "total": _alert_manager.total_count}


@api_router.delete("/api/monitor/alerts", response_model=AlertsClearedOut)
async def clear_alerts(user: User = Depends(require_admin)) -> Any:
    if _alert_manager is not None:
        _alert_manager.clear_alerts()
    write_audit_log("CLEAR_ALERTS", {"operator": user.username})
    return {"status": "cleared"}


@api_router.post("/api/monitor/alerts/{alert_id}/ack", response_model=dict[str, Any])
async def ack_alert(alert_id: int, user: User = Depends(get_current_user)) -> Any:
    """R5-04 (2026-09-20): 单条告警确认（灰显不删除）。未知 id → 404."""
    if _alert_manager is None:
        raise HTTPException(status_code=503, detail="alert manager unavailable")
    if not _alert_manager.ack_alert(alert_id):
        raise HTTPException(status_code=404, detail=f"alert {alert_id} not found")
    write_audit_log("ACK_ALERT", {"operator": user.username, "alert_id": alert_id})
    return {"status": "acknowledged", "alert_id": alert_id}


@api_router.post("/api/monitor/alerts/silence", response_model=dict[str, Any])
async def silence_alerts(request: Request, user: User = Depends(require_admin)) -> Any:
    """R5-04 (2026-09-20): 静默告警（按 id 单条或按 level 批量）.

    载荷: ``{"alert_id": int?, "level": "warning"|"critical"?, "minutes": int}``
    —— alert_id 与 level 二选一；minutes 必须为正整数。
    """
    if _alert_manager is None:
        raise HTTPException(status_code=503, detail="alert manager unavailable")
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid payload")
    alert_id = payload.get("alert_id")
    level = payload.get("level")
    minutes = payload.get("minutes", 30)
    if alert_id is not None and not isinstance(alert_id, int):
        raise HTTPException(status_code=400, detail="alert_id must be int")
    if level is not None and level not in ("warning", "critical", "info"):
        raise HTTPException(status_code=400, detail="level must be warning|critical|info")
    if not isinstance(minutes, int) or minutes <= 0 or minutes > 24 * 60:
        raise HTTPException(status_code=400, detail="minutes must be int in (0, 1440]")
    result = _alert_manager.silence_alert(alert_id=alert_id, level=level, minutes=minutes)
    if not result["ok"]:
        raise HTTPException(status_code=404, detail="no matching alert or invalid scope")
    write_audit_log(
        "SILENCE_ALERT",
        {
            "operator": user.username,
            "alert_id": alert_id,
            "level": level,
            "minutes": minutes,
            "affected": result["affected"],
        },
    )
    return {"status": "silenced", **result}


# R5-17② (2026-09-20): 日志级别运行时调整（盘中排障免重启）。
_LOG_LEVEL_WHITELIST = ("DEBUG", "INFO", "WARNING", "ERROR")
# F-07 (J4 batch3 P3, 2026-10-24)：logger 名白名单 —— logging registry 只增不减，
# 任意名每次调用都会常驻新建 logger；root 被调成 DEBUG 会全进程洪泛/磁盘增长。
# 仅允许本应用命名空间在线调整：root（空名）与白名单外前缀一律 400 拒绝。
# 24h 审计 2026-10-25 修正：白名单须覆盖仓内**真实** logger 命名空间——除
# ``__name__`` 形态（my_trader_pkg.*/web_monitor.*）外，活跃子系统大量使用硬编码
# 名（intel.* 170+ 处，另 research/knowledge/paper/strategy_support/common），
# 旧白名单对主导命名空间一律 400，端点「盘中排障」用途失效。冻结域 hx.* 刻意
# 不含（解冻后再议）。
_LOG_NAME_MAX_LEN = 128
_LOG_NAME_ALLOWED_PREFIXES = (
    "my_trader_pkg",
    "web_monitor",
    "intel",
    "research",
    "knowledge",
    "paper",
    "strategy_support",
    "common",
)


@api_router.post("/api/logs/level", response_model=dict[str, Any])
async def set_log_level(request: Request, user: User = Depends(require_admin)) -> Any:
    """运行时调整 logger 级别（admin + 审计留痕）.

    载荷: ``{"logger": str, "level": "DEBUG"|"INFO"|"WARNING"|"ERROR"}``
    —— logger 限本应用命名空间（``my_trader_pkg``/``web_monitor`` 及活跃子系统
    硬编码前缀 ``intel``/``research``/``knowledge``/``paper``/``strategy_support``/
    ``common``，见 ``_LOG_NAME_ALLOWED_PREFIXES``，≤128 字符）；root（空名）
    不允许在线调整（F-07，重启还原语义由启动配置管）。
    仅进程内生效（重启还原，不落配置）。
    """
    import logging as _logging

    try:
        payload = await request.json()
    except Exception:
        payload = {}
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid payload")
    logger_name = str(payload.get("logger", "")).strip()
    level = str(payload.get("level", "")).strip().upper()
    if level not in _LOG_LEVEL_WHITELIST:
        raise HTTPException(status_code=400, detail=f"level must be one of {_LOG_LEVEL_WHITELIST}")
    if not logger_name:
        raise HTTPException(status_code=400, detail="root logger 不允许在线调整（请用启动配置）")
    if len(logger_name) > _LOG_NAME_MAX_LEN:
        raise HTTPException(
            status_code=400, detail=f"logger name too long (max {_LOG_NAME_MAX_LEN})"
        )
    if not any(
        logger_name == p or logger_name.startswith(p + ".") for p in _LOG_NAME_ALLOWED_PREFIXES
    ):
        raise HTTPException(
            status_code=400,
            detail=f"logger name must be within {list(_LOG_NAME_ALLOWED_PREFIXES)}",
        )
    target = _logging.getLogger(logger_name)
    old_level = _logging.getLevelName(target.level)
    target.setLevel(getattr(_logging, level))
    write_audit_log(
        "SET_LOG_LEVEL",
        {
            "operator": user.username,
            "logger": logger_name or "<root>",
            "old": old_level,
            "new": level,
        },
    )
    return {
        "status": "ok",
        "logger": logger_name or "<root>",
        "old_level": old_level,
        "new_level": level,
    }


# R5-17① (2026-09-20): DR/演练只读面板数据源（前端 DR 卡片消费）。
# 真实 DR 仍是 R3 续验 BLOCKED 项，本端点只读 dry-run 产物，不构成真实 DR 证据。
# F-06 (J4 batch3 P3, 2026-10-24)：候选锚定 app 根（api.py parents[2]，与上方
# _INTEL_DATA_DIR_DEFAULT 的 CD-2 口径一致）——原 CWD 相对路径在 web 进程
# CWD≠仓库根时恒 available=false。
_DR_DRY_RUN_BASE = Path(__file__).resolve().parents[2]
_DR_DRY_RUN_CANDIDATES = (
    "reports/gap-remediation/v1.2/dr_drill_dry_run.json",
    "reports/gap-remediation/v1.2/dr_drill_dry_run_latest.json",
    "reports/dr_drill_dry_run.json",
)


@api_router.get("/api/dr/dry_run_latest", response_model=dict[str, Any])
async def get_dr_dry_run_latest(user: User = Depends(get_current_user)) -> Any:
    """读取最近一次 DR dry-run 演练产物（只读；文件缺失 → available=false）."""
    import json as _json
    from pathlib import Path as _Path

    for rel in _DR_DRY_RUN_CANDIDATES:
        p = _Path(_DR_DRY_RUN_BASE / rel)
        if p.exists():
            try:
                data = _json.loads(p.read_text(encoding="utf-8"))
            except Exception as e:
                # F-06：200 body 不经全局 ≥500 脱敏（X-003 盲区），解析异常原文
                # 不得外传 —— 生产收敛固定错误码（与 thermo gate 同修法）。
                return {
                    "available": False,
                    "error": public_error_text(f"parse_error: {e}", fallback="parse_error"),
                    "path": rel,
                }
            return {
                "available": True,
                "path": rel,
                "mtime": p.stat().st_mtime,
                "is_dry_run": True,
                "note": "组件预检产物，不构成真实 DR 证据（R3 续验 BLOCKED 口径）",
                "report": data,
            }
    return {"available": False, "note": "no dry-run artifact found"}


@api_router.get("/api/monitor/circuit_breakers", response_model=CircuitBreakersOut)
async def get_circuit_breakers(user: User = Depends(get_current_user)) -> Any:
    if _data_store is None:
        return {"breakers": []}
    cb_states = _data_store.get_circuit_breaker_states()
    return {"breakers": cb_states}


@api_router.put("/api/strategies/{strategy_id}/parameters", response_model=dict[str, Any])
async def update_strategy_parameters(
    strategy_id: str, params: dict, user: User = Depends(require_admin)
) -> Any:
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    if len(params) > 50:
        raise HTTPException(status_code=400, detail="Too many parameters (max 50)")
    _validate_params_depth(params, max_depth=3)
    payload = {"strategy_name": strategy_id, "parameters": params}
    try:
        ack = await _dispatch_command(ipc_bridge.messages.CMD_UPDATE_PARAMS, payload)
        write_audit_log("CMD_UPDATE_PARAMS", {**payload, "operator": user.username}, success=True)
        return ack
    except HTTPException as e:
        write_audit_log(
            "CMD_UPDATE_PARAMS",
            {"strategy_name": strategy_id, "operator": user.username},
            success=False,
            error=e.detail,
        )
        raise


@api_router.get("/api/strategies/{strategy_id}/logs", response_model=StrategyLogsOut)
async def get_strategy_logs(
    strategy_id: str,
    limit: int = Query(default=200, ge=1, le=1000),
    user: User = Depends(get_current_user),
) -> Any:
    """策略日志查询 —— **桩端点, 未实现** (J4-30, 2026-09-22 契约显式化).

    历史上恒返回 ``{"logs": []}``, 前端无法区分「无日志」与「功能未实现」；
    现响应携带 ``implemented: false`` 显式标注, 消费方应据此后退到引擎侧
    日志文件, 而不是把空列表当真值渲染。预留路径与 limit 参数形态不变,
    后续接线引擎日志管道时去掉该标记即可。
    """
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail=f"Invalid strategy_id: {strategy_id}")
    return {"logs": [], "strategy_id": strategy_id, "implemented": False}


@api_router.get("/api/risk/summary", response_model=dict[str, Any])
async def get_risk_summary(user: User = Depends(get_current_user)) -> Any:
    """实时风险摘要 — 聚合当前所有持仓、策略和权益曲线，计算 VaR/回撤/敞口等指标。

    前端 RiskView 可用此端点替代多个独立 API 调用，减少往返延迟。
    计算实现唯一权威在 ``web_monitor/risk_summary.py``（WS 'risk' 频道广播同源）。
    """
    if _data_store is None:
        return {"error": "data store not available"}

    # C3 修复 (2026-08-07): 委托共享实现, 与 WS 'risk' 频道推送同一口径
    result = compute_risk_summary(_data_store)
    # D-13 FIX: 生产环境脱敏，避免内部异常信息泄露
    if "error" in result and config.is_production:
        return {"error": "Internal error"}
    return result


@api_router.get("/api/risk/var-history", response_model=VarHistoryOut)
async def get_var_history(
    confidence: float = Query(default=0.95, ge=0.9, le=0.999),
    window: int = Query(default=100, ge=20, le=500),
    user: User = Depends(get_current_user),
) -> Any:
    """计算滚动 VaR 时间序列。

    从权益曲线计算滚动窗口的 Historical VaR 和 CVaR。
    """
    if _data_store is None:
        return {"error": "data store not available"}

    try:
        equity_curve = _data_store.get_equity_curve()
        if not equity_curve or len(equity_curve) < window:
            return {"var_history": [], "message": "insufficient equity data"}

        values = [float(e.get("value", e.get("equity", 0))) for e in equity_curve]
        returns = []
        for i in range(1, len(values)):
            if values[i - 1] > 0:
                returns.append(values[i] / values[i - 1] - 1)

        var_history = []
        for i in range(window, len(returns)):
            window_returns = returns[i - window : i]
            sorted_rets = sorted(window_returns)
            idx = int(len(sorted_rets) * (1 - confidence))
            var_val = -sorted_rets[idx] * values[min(i + 1, len(values) - 1)]
            cvar_vals = [r for r in sorted_rets[: idx + 1] if r <= sorted_rets[idx]]
            cvar_val = (
                -sum(cvar_vals) / len(cvar_vals) * values[min(i + 1, len(values) - 1)]
                if cvar_vals
                else var_val
            )

            var_history.append(
                {
                    "time": equity_curve[min(i + 1, len(equity_curve) - 1)].get("time", 0),
                    "var": round(var_val, 2),
                    "cvar": round(cvar_val, 2),
                    "confidence": confidence,
                }
            )

        return {
            "var_history": var_history,
            "window": window,
            "confidence": confidence,
        }
    except Exception as e:
        logger.error(f"/api/risk/var-history error: {e}", exc_info=True)
        return {"error": public_error_text(str(e))}
