"""流动性风险监控 —— 单标的指标 / 开仓前检查 / 平仓压力测试端点.

自 ``extras.py`` 第三刀拆出（P2-17 大文件拆分第三批, 2026-10-25; 原流动性段位于
``extras.py`` 1801-1941 行）; 除本文件头与已登记的函数级缝导入行外逐字平移. 唯一
消费入口是 ``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内原位
绑定, 路由经共用 ``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 测试面经 ``extras.<name>`` 对 ``get_bridge`` 做 monkeypatch
（``test_audit_dg_web_guard_ipc_20260818`` 等）。凡属缝符号, 本模块内调用点一律写成
函数级 ``from web_monitor.routers.extras import get_bridge`` —— 调用时取壳属性现值,
补丁可见, 禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
``_INSTRUMENT_ID_RE`` 自 ``extras_algo`` 导入并经壳 re-export 持有同一正则对象
（与第二刀随迁配方一致）.
"""

from __future__ import annotations

import logging
import math
from typing import Any

from fastapi import Depends, HTTPException, Request
from my_trader_pkg.ipc import messages as ipc_msgs

try:
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from .extras_algo import _INSTRUMENT_ID_RE
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.routers.extras_algo import _INSTRUMENT_ID_RE
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# 流动性风险监控
# ═══════════════════════════════════════════════════════════════


@extras_router.get(
    "/api/liquidity/metrics/{instrument_id}",
    summary="单标的流动性指标",
    # Engine ack 透传: 最小对象契约（同 extras_risk /api/risk/rules 先例）
    response_model=dict[str, Any],
)
async def liquidity_metrics(
    instrument_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """获取指定标的的流动性指标（Amihud / 价差 / 平均成交量等）。

    BUG-DG-301（D 组三轮审计，2026-08-18 IPC 透传批）：LRM 实例由 Engine 持有，
    Web 进程直读 getter 只会构造本地空单例（恒假数据）——改经 CMD_LIQUIDITY_QUERY
    透传 Engine 真实实例；Engine 离线/未启用返回 success=False + reason（degraded）。
    """
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    from web_monitor.routers.extras import get_bridge

    bridge = get_bridge()
    if bridge is None:
        return {
            "success": False,
            "reason": "Engine IPC 未连接（web 进程直读 LRM 恒为空实例，已改为透传）",
        }
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_LIQUIDITY_QUERY,
            {"action": "metrics", "instrument_id": instrument_id},
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except Exception as e:
        logger.warning(f"liquidity_metrics({instrument_id}) IPC 透传失败: {e}")
        return {"success": False, "reason": f"Engine 查询失败: {e}"}
    if not isinstance(ack, dict) or not ack.get("available", False):
        return {"success": False, "reason": (ack or {}).get("reason", "Engine LRM 不可用")}
    return {k: v for k, v in ack.items() if k != "available"}


@extras_router.post(
    "/api/liquidity/check",
    summary="开仓前流动性检查",
    # Engine ack 透传: 最小对象契约
    response_model=dict[str, Any],
)
async def liquidity_check(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """事前流动性校验：拟开仓金额是否在流动性阈值内。

    Body 字段：
      - ``instrument_id``: 标的代码
      - ``market_value``: 拟开仓市值（CNY）
      - ``total_value``: 组合总市值（可选）
    """
    body = await req.json()
    instrument_id = str(body.get("instrument_id") or "").strip()
    if not instrument_id or not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(status_code=400, detail="invalid instrument_id")
    try:
        market_value = float(body.get("market_value") or 0.0)
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=400, detail=f"Invalid market_value: {e}") from e
    # P3 修复 (2026-08-16): NaN <= 0 为 False 会逃逸正值校验, 必须显式 isfinite。
    if not math.isfinite(market_value) or market_value <= 0:
        raise HTTPException(status_code=400, detail="market_value must be a positive finite number")

    total_value: float | None = None
    if body.get("total_value") is not None:
        try:
            total_value = float(body["total_value"])
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid total_value: {e}") from e
        if not math.isfinite(total_value):
            raise HTTPException(status_code=400, detail="total_value must be finite")

    from web_monitor.routers.extras import get_bridge

    # BUG-DG-301（IPC 透传批）：经 Engine 查真实 LRM（web 进程直读恒空实例）。
    bridge = get_bridge()
    if bridge is None:
        return {"success": False, "reason": "Engine IPC 未连接"}
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_LIQUIDITY_QUERY,
            {
                "action": "check",
                "instrument_id": instrument_id,
                "market_value": market_value,
                "total_value": total_value,
            },
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except Exception as e:
        logger.warning(f"liquidity_check IPC 透传失败: {e}")
        return {"success": False, "reason": f"Engine 查询失败: {e}"}
    if not isinstance(ack, dict) or not ack.get("available", False):
        return {"success": False, "reason": (ack or {}).get("reason", "Engine LRM 不可用")}
    return {k: v for k, v in ack.items() if k != "available"}


@extras_router.post(
    "/api/liquidity/stress_test",
    summary="平仓压力测试",
    # 本地计算结构化报告: 最小对象契约
    response_model=dict[str, Any],
)
async def liquidity_stress_test(
    req: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """评估指定持仓在 N 日内清仓的冲击成本。

    Body 字段：
      - ``instrument_id``: 标的代码
      - ``position_value``: 持仓市值（CNY）
      - ``max_days``: 最大清仓日数（默认 5）
    """
    body = await req.json()
    instrument_id = str(body.get("instrument_id") or "").strip()
    if not instrument_id or not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(status_code=400, detail="invalid instrument_id")
    try:
        position_value = float(body.get("position_value") or 0.0)
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=400, detail=f"Invalid position_value: {e}") from e
    if position_value <= 0:
        raise HTTPException(status_code=400, detail="position_value must be > 0")
    try:
        max_days = int(body.get("max_days") or 5)
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=400, detail=f"Invalid max_days: {e}") from e
    if max_days <= 0 or max_days > 60:
        raise HTTPException(status_code=400, detail="max_days must be in (0, 60]")

    from web_monitor.routers.extras import get_bridge

    # BUG-DG-301（IPC 透传批）：经 Engine 查真实 LRM（web 进程直读恒空实例）。
    bridge = get_bridge()
    if bridge is None:
        return {"success": False, "reason": "Engine IPC 未连接"}
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_LIQUIDITY_QUERY,
            {
                "action": "stress_test",
                "instrument_id": instrument_id,
                "position_value": position_value,
                "max_days": max_days,
            },
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except Exception as e:
        logger.warning(f"liquidity_stress_test IPC 透传失败: {e}")
        return {"success": False, "reason": f"Engine 查询失败: {e}"}
    if not isinstance(ack, dict) or not ack.get("available", False):
        return {"success": False, "reason": (ack or {}).get("reason", "Engine LRM 不可用")}
    return {k: v for k, v in ack.items() if k != "available"}
