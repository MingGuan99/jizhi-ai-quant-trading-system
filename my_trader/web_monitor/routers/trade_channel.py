"""交易通道切换 REST API.

GET  /api/trade-channel  → 当前激活通道 + 可用通道列表 + level1 全推状态
POST /api/trade-channel  → 切换激活通道，body: {"channel": "xtquant_miniqmt"}

切换成功后会通过 WebSocket ``system.status`` topic 广播
``trade_channel_changed`` 事件，让所有客户端同步.
"""

from __future__ import annotations

import logging
import re as _re
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

try:
    from my_trader_pkg.ipc import messages

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_trade_or_open
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from my_trader_pkg.execution.trade_channel import get_manager, overlay_engine_known_channels
except ImportError:
    from my_trader_pkg.ipc import messages

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_trade_or_open
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from my_trader_pkg.execution.trade_channel import get_manager, overlay_engine_known_channels

logger = logging.getLogger(__name__)

from web_monitor.public_error import internal_http

trade_channel_router = APIRouter(tags=["trade-channel"])


# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────
# 基座键集对齐 TradeChannelManager.snapshot()（trade_channel.py）；engine 对账
# / 切换回执附加键均为条件出现，全部声明为可选，不做键剔除。


class TradeChannelEntryOut(BaseModel):
    """available_channels 单条（11 键：基座 7 键 + restart-only 相关 4 键）。"""

    id: str
    label: str
    description: str
    requires_windows: bool
    is_default: bool
    is_available: bool
    unavailable_reason: str
    # 可运行时切入（False 表示只能重启切换）；与"该通道是否可用"分开表达。
    switch_available: bool | None = None
    restart_required: bool | None = None
    restart_hint: str | None = None
    restart_only: bool | None = None
    restart_reason: str | None = None


class VenueRoutingCapabilityOut(BaseModel):
    """NT rc8 公开动态 venue routing backend 能力。"""

    schema_version: str | None = None
    available: bool
    runtime_switch_available: bool | None = None
    restart_only: bool
    mode: str | None = None
    reason: str | None = None
    restart_hint: str | None = None
    backend: dict[str, bool] | None = None


class TradeChannelSnapshotOut(BaseModel):
    """来源：GET /api/trade-channel（snapshot 基座 + engine 对账条件键）。"""

    active_channel: str
    active_is_available: bool
    active_unavailable_reason: str
    level1_whole_subscribed: bool
    last_changed_ts_ms: int
    last_changed_by: str
    available_channels: list[TradeChannelEntryOut]
    engine_active_channel: str | None = None
    channel_diverged: bool | None = None
    engine_known_channels: list[str] | None = None
    engine_switchable_channels: list[str] | None = None
    venue_routing_capability: VenueRoutingCapabilityOut | None = None
    routing_capability: VenueRoutingCapabilityOut | None = None
    restart_only: bool | None = None
    runtime_switch_available: bool | None = None
    restart_reason: str | None = None
    # 引擎级：能否运行时切入别的通道（False = 需重启）；不代表激活通道不可用。
    switch_available: bool | None = None
    active_switch_available: bool | None = None


class TradeChannelSwitchOut(TradeChannelSnapshotOut):
    """来源：POST /api/trade-channel（切换后快照 + engine 回执条件键）。"""

    engine_routed: bool
    engine_report: dict[str, Any] | None = None
    engine_warning: str | None = None
    warnings: list[str] | None = None
    partial: bool | None = None


_CHANNEL_ID_RE = _re.compile(r"^[a-z][a-z0-9_]{1,31}$")

_ws_manager: Any = None


def init_trade_channel_deps(ws_manager: Any) -> None:
    """由 ``app.py`` lifespan 注入 ws_manager，用于切换后广播."""
    global _ws_manager
    _ws_manager = ws_manager


def _restart_hint_for_channel(channel_id: str) -> str:
    """目标通道的重启提示；venue_router 不可用时给中性文案（只读路径不外抛）。"""
    try:
        from my_trader_pkg.execution.venue_router import restart_hint_for_channel

        return restart_hint_for_channel(channel_id)
    except Exception:  # pragma: no cover - 仅诊断文案降级
        return "需重启引擎后切换"


@trade_channel_router.get(
    "/api/trade-channel",
    response_model=TradeChannelSnapshotOut,
    # engine 对账键为条件附加（降级不附加字段），剔 None 防 null 键出现。
    response_model_exclude_none=True,
)
async def get_trade_channel(user: User = Depends(get_current_user)) -> dict:
    """返回当前激活通道与可用通道列表.

    前端 ``TradeChannelSwitcher`` 在挂载时调用一次拿初始值；之后切换通过
    POST 触发. WS ``trade_channel_changed`` 事件用于多窗口同步.

    F3 (2026-08-08 通道切换审计): bridge 在线时以短超时查询 engine 侧
    venue_router 实际激活通道 (CMD_TRADE_CHANNEL_STATUS, 只读), 快照附加
    ``engine_active_channel``; 与 Web 持久化值不一致时附加
    ``channel_diverged=True`` 并打 WARNING —— engine 重启 fallback 到
    第一可用通道的场景此前 Web 端无感知. engine 离线 / 未装配 / 查询异常
    一律降级不附加字段, 读路径永不 5xx.
    """
    snap = get_manager().snapshot()
    bridge = get_bridge()
    if bridge is None:
        return snap
    try:
        ack = await bridge.send_command(messages.CMD_TRADE_CHANNEL_STATUS, {}, timeout=1.5)
    except Exception as e:
        # engine 离线 / ack 超时 / IPC 异常 → 无法对账, 降级返回本地快照
        logger.debug("trade_channel_status 查询失败, 降级跳过对账: %s", e)
        return snap
    if not ack.get("success", False):
        # router 未装配 (Engine 未起 / 单进程模式) → 无法对账
        return snap
    engine_channel = ack.get("active_channel")
    snap["engine_active_channel"] = engine_channel
    if engine_channel and engine_channel != snap.get("active_channel"):
        snap["channel_diverged"] = True
        logger.warning(
            "trade_channel 对账分歧: Web 持久化 active=%r, engine 实际路由=%r "
            "(engine 重启 fallback / 状态漂移, 请以 engine 为准排查)",
            snap.get("active_channel"),
            engine_channel,
        )
    overlay_engine_known_channels(
        snap,
        ack.get("known_channels"),
        ack.get("switchable_channels"),
        ack.get("routing_capability"),
    )
    return snap


@trade_channel_router.post(
    "/api/trade-channel",
    response_model=TradeChannelSwitchOut,
    # engine 回执键为条件附加（纯增量字段），剔 None 防 null 键出现。
    response_model_exclude_none=True,
)
async def post_trade_channel(
    body: dict[str, Any],
    user: User = Depends(require_trade_or_open),
) -> dict:
    channel_id = str((body or {}).get("channel", "")).strip()
    if not channel_id:
        raise HTTPException(status_code=400, detail="channel is required")
    if not _CHANNEL_ID_RE.match(channel_id):
        raise HTTPException(status_code=400, detail=f"Invalid channel id: {channel_id!r}")

    mgr = get_manager()

    # L-15 (audit_miniqmt_findings.md): 反转顺序 — 先 IPC 等 ack, 再更新 Web 内存.
    # 旧实现先 set_active 再 IPC, IPC 失败时 Web 已经切换但 engine 不知道
    # → 两边状态不一致, 用户在 UI 上看到"已切换"但下单仍走旧 venue.
    # 新实现: bridge 在线时强等 ack, 失败拒切并 5xx 报错; 单进程 Web 模式
    # (bridge 为 None) 仍 degrade 直接 set_active(无 engine 可路由, 仅 UI 偏好).
    engine_routed = False
    engine_report: dict[str, Any] = {}
    engine_warning: str | None = None
    engine_warnings: list[str] = []
    bridge = get_bridge()
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                messages.CMD_TRADE_CHANNEL_SWITCH,
                # L-10: operator 透传到 Engine 进程, 让 venue_router 的
                # VENUE_ROUTE_SWITCH 审计与 trade_channel.json 的 last_changed_by 一致.
                {"channel": channel_id, "operator": user.username},
                # F-3426-01 (G-002 收口): 切换含重订阅/bar 迁移, 引擎 3~10s 完成时
                # 3s 假超时会「Web 拒切但引擎已切」→ 下单路由与 UI 状态分叉.
                # 等待上限对齐 COMMAND_TIMEOUT_SEC (≥ 引擎 10s 执行超时).
                timeout=COMMAND_TIMEOUT_SEC,
            )
            if ack.get("success", False):
                engine_routed = True
                engine_report = {
                    k: v
                    for k, v in ack.items()
                    if k
                    in (
                        "data_routed",
                        "exec_routed",
                        "resubscribed",
                        "warnings",
                        "routing_capability",
                    )
                }
                # P1-4 (资金安全): engine 报告的 warnings (部分标的重订阅失败 /
                # bar 迁移失败等) 必须升级到响应顶层显眼字段 —— 旧实现只埋在
                # engine_report 里, 前端只看到"已切换", 用户无从得知切换是
                # 带告警完成的. 纯增量字段 (warnings / partial), 不破现有契约.
                # 注: engine 侧目标通道缺 exec client 的场景已由 venue_router
                # 原子拒切走下方 success=False → 502 分支, 到这里的 warnings
                # 都是"切换已生效但附带告警"的真实部分成功.
                engine_warnings = list(engine_report.get("warnings") or [])
            else:
                # engine 收到命令但拒绝(channel 不可用 / 内部错误).
                # 拒切, Web state 不变, 返 502 让前端弹错并保留旧 active 显示.
                error_detail = str(ack.get("error", "engine ack success=false"))
                capability = ack.get("routing_capability")
                if isinstance(capability, dict) and capability.get("restart_only"):
                    capability_reason = str(capability.get("reason") or "")
                    if capability_reason:
                        error_detail = f"{error_detail}；{capability_reason}"
                logger.warning("trade_channel_switch engine 拒绝切换: %s", error_detail)
                # P3 修复 (2026-08-16): 失败尝试此前不留审计 (仅成功切换才写),
                # 事后无法取证「谁在何时尝试切到哪、为何被拒」。
                write_audit_log(
                    "TRADE_CHANNEL_SWITCH",
                    {"channel": channel_id, "operator": user.username, "error": error_detail},
                    success=False,
                )
                raise HTTPException(
                    status_code=502,
                    # B2-04 (J4 切片6, 2026-10-25): engine 原始错误文本不得进对外
                    # detail (X-003 族; 与下方 :170/:195 internal_http 口径对齐)。
                    # 原文已留 WARNING 日志与失败审计 (取证), channel_id 为用户
                    # 输入回显保留。
                    detail=(
                        {
                            "message": (f"engine 拒绝切换 channel={channel_id!r} (详见服务端日志)"),
                            "routing_capability": capability,
                            # 引擎级 reason 只说「不支持运行时切换」，该以哪种模式重启
                            # 由目标通道决定；不补这一句，前端只能提示「需重启」却说不出
                            # 重启成什么模式（2026-11-15）。
                            "restart_hint": _restart_hint_for_channel(channel_id),
                        }
                        if isinstance(capability, dict) and capability.get("restart_only")
                        else f"engine 拒绝切换 channel={channel_id!r} (详见服务端日志)"
                    ),
                )
        except HTTPException:
            raise
        except ConnectionError as e:
            # IPC 连不上 → engine 离线. 拒切, 让 Web 与 engine 永远一致.
            write_audit_log(
                "TRADE_CHANNEL_SWITCH",
                {"channel": channel_id, "operator": user.username, "error": f"engine offline: {e}"},
                success=False,
            )
            raise internal_http(503, "engine_unavailable", e, logger) from e
        except TimeoutError as e:
            logger.warning("trade_channel_switch engine ack 超时 (%ss)", COMMAND_TIMEOUT_SEC)
            write_audit_log(
                "TRADE_CHANNEL_SWITCH",
                {
                    "channel": channel_id,
                    "operator": user.username,
                    "error": f"ack timeout ({COMMAND_TIMEOUT_SEC}s)",
                },
                success=False,
            )
            raise HTTPException(
                status_code=504,
                detail=(
                    f"engine ack timeout ({COMMAND_TIMEOUT_SEC}s), 切换未确认, 请检查 engine 状态"
                ),
            ) from e
        except Exception as e:
            logger.exception("trade_channel_switch engine IPC 异常")
            write_audit_log(
                "TRADE_CHANNEL_SWITCH",
                {"channel": channel_id, "operator": user.username, "error": f"ipc error: {e}"},
                success=False,
            )
            raise internal_http(502, "engine_ipc_error", e, logger) from e
    else:
        # 单进程 Web 模式 — 没有 engine 可路由, 仅作为 UI 偏好持久化.
        engine_warning = "ipc bridge not initialized (single-process web mode)"
        logger.warning("trade_channel_switch 未走通 Engine：%s", engine_warning)

    # 到这里说明: IPC ack 成功, 或 bridge 为 None (单进程模式 degrade).
    # 才更新 Web 内存 + 持久化 + 审计日志.
    try:
        snap = mgr.set_active(channel_id, operator=user.username)
    except ValueError as e:
        # W-5 (2026-09-15 交易动作审计): engine ack 成功后本地 set_active 拒绝
        # (Web 进程视角通道不可用 / 持久化失败) ≠ 普通参数错误 —— engine 已切换,
        # 裸 400 会让操作员以为"没切成", 实际下单路由已到新通道 (倒向分叉)。
        # 不做引擎回滚(回滚叠加切换风险), 改 409 + 披露 engine_routed 事实 + 失败审计。
        # 单进程模式(bridge None, engine_routed=False)无"已切换"事实, 维持 400。
        if not engine_routed:
            raise HTTPException(status_code=400, detail=str(e)) from e
        logger.error(
            "trade_channel_switch: engine 已切换到 %r 但 Web 本地 set_active 拒绝: %s",
            channel_id,
            e,
        )
        write_audit_log(
            "TRADE_CHANNEL_SWITCH",
            {
                "channel": channel_id,
                "operator": user.username,
                "error": f"engine switched but web-local set_active rejected: {e}",
            },
            success=False,
        )
        raise HTTPException(
            status_code=409,
            detail={
                # B2-04: 本地 ValueError 原文 (可能含路径/持久化细节) 不得进对外
                # message; 原文已留 ERROR 日志与失败审计。
                "message": (
                    f"Engine 已切换到 {channel_id!r} 但 Web 本地状态更新被拒; "
                    "下单路由以 Engine 为准, 请核对 engine 实际激活通道"
                ),
                "engine_routed": engine_routed,
                # F5 (独立审计): 通道 id 结构化透出(不只嵌 message 文本), 机器消费方可直取
                "engine_channel": channel_id,
            },
        ) from e

    write_audit_log(
        "TRADE_CHANNEL_SWITCH",
        {"channel": channel_id, "operator": user.username},
    )

    snap["engine_routed"] = engine_routed
    if engine_report:
        snap["engine_report"] = engine_report
        capability = engine_report.get("routing_capability")
        if isinstance(capability, dict):
            snap["venue_routing_capability"] = dict(capability)
            snap["routing_capability"] = dict(capability)
            if capability.get("restart_only"):
                snap["restart_only"] = True
                snap["runtime_switch_available"] = False
                snap["switch_available"] = False
                snap["active_switch_available"] = False
                snap["restart_reason"] = str(capability.get("reason") or "")
    if engine_warning:
        snap["engine_warning"] = engine_warning
    if engine_warnings:
        # P1-4: warnings 透出到响应顶层显眼字段; partial=True 表示"切换已生效
        # 但带告警" (部分标的/bar 未在新通道恢复). "already_active" 是同通道
        # 幂等 no-op, 不算 partial, 但仍如实透出.
        snap["warnings"] = engine_warnings
        snap["partial"] = any(w != "already_active" for w in engine_warnings)

    if _ws_manager is not None:
        try:
            await _ws_manager.broadcast_to_topic(
                "system.status",
                {"type": "trade_channel_changed", "data": snap},
            )
        except Exception:
            logger.exception("trade_channel_changed 广播失败")

    return snap
