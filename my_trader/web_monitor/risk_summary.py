"""实时风险摘要计算 —— REST ``/api/risk/summary`` 与 WS 'risk' 频道广播的唯一权威实现。

C3 修复 (2026-08-07)：此前该计算内联在 ``routers/api.py::get_risk_summary``，
前端 RiskView 只能 5s 盲轮询 REST。现提取为纯函数，供：

- ``routers/api.py::get_risk_summary``     —— REST 端点（语义不变）
- ``ipc_bridge._on_event``                 —— 随 ``EVT_DASHBOARD_METRICS`` tick
  （Engine 1Hz 心跳）广播到 WS 'risk' 频道，前端订阅推送替代轮询。

两处共用同一实现，禁止「同语义、双实现」（authority_sources 铁律）。
"""

from __future__ import annotations

import logging
import math
from typing import Any

logger = logging.getLogger(__name__)

from web_monitor.public_error import public_error_text


def _replace_nonfinite(obj: Any) -> Any:
    """递归把非有限浮点替换为 None (F-064 消毒, 2026-08-16).

    Starlette JSONResponse 以 allow_nan=False 序列化响应体, 任何残留的
    NaN/Inf (含 dashboard/circuit_breakers/alerts 等原样透传字段) 都会让
    /api/risk/summary 整体 500。聚合字段已逐处 isfinite 守卫, 此处对
    透传字段做统一兜底消毒。
    """
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {k: _replace_nonfinite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_replace_nonfinite(v) for v in obj]
    return obj


def _safe_pnl(v: Any) -> float:
    """策略 total_pnl 防御性转换: 非数字/非有限 → 0 (P3, 2026-08-16)."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return f if math.isfinite(f) else 0.0


def compute_risk_summary(data_store: Any) -> dict[str, Any]:
    """聚合当前所有持仓、策略和权益曲线，计算 VaR/回撤/敞口等实时风险指标。

    Parameters
    ----------
    data_store : DataStore
        Web 侧内存数据源（持仓/行情/策略/dashboard/熔断/告警）。

    Returns
    -------
    dict
        与 ``GET /api/risk/summary`` 响应体同构；输入数据异常时返回
        ``{"error": ...}``（与 REST 端点历史行为一致，前端按降级处理）。
    """
    try:
        positions = data_store.get_positions()
        strategies = data_store.get_strategies()
        dashboard = data_store.get_dashboard_summary()

        total_market_value = 0.0
        total_pnl = 0.0
        total_unrealized_pnl = 0.0
        total_realized_pnl = 0.0
        total_margin = 0.0
        long_exposure = 0.0
        short_exposure = 0.0
        position_breakdown: list[dict] = []

        for pos in positions:
            side = str(pos.get("side", "")).upper()
            instrument_id = str(pos.get("instrument_id", ""))
            try:
                qty = abs(float(pos.get("quantity", 0)))
                entry_price = float(pos.get("avg_entry_price", 0))
                quote = data_store.get_quote(instrument_id) if instrument_id else None
                if quote is not None and math.isfinite(quote.last_price) and quote.last_price > 0:
                    current_price = float(quote.last_price)
                else:
                    current_price = entry_price
                unrealized = float(pos.get("unrealized_pnl", 0))
                realized = float(pos.get("realized_pnl", 0))
                margin_used = float(pos.get("margin_used", 0))
            except (TypeError, ValueError):
                logger.debug("持仓 %r 数值解析失败，跳过该持仓", instrument_id, exc_info=True)
                continue
            if not all(
                math.isfinite(v)
                for v in [qty, entry_price, current_price, unrealized, realized, margin_used]
            ):
                continue
            market_val = qty * current_price

            total_market_value += market_val
            total_pnl += unrealized + realized
            total_unrealized_pnl += unrealized
            total_realized_pnl += realized
            total_margin += margin_used

            # P3 修复 (2026-08-16): 未知/缺失方向此前一律计入空头敞口,
            # 口径误导; 现只把明确空头计入 short, 未知方向跳过敞口并留痕。
            if side in ("LONG", "BUY_LONG"):
                long_exposure += market_val
            elif side in ("SHORT", "SELL_SHORT"):
                short_exposure += market_val
            else:
                logger.warning(
                    "risk_summary: 未知持仓方向 %r (%s), 不计入多空敞口",
                    side,
                    pos.get("instrument_id", ""),
                )

            position_breakdown.append(
                {
                    "instrument_id": pos.get("instrument_id", ""),
                    "side": side,
                    "quantity": qty,
                    "market_value": round(market_val, 2),
                    "unrealized_pnl": round(unrealized, 2),
                    "realized_pnl": round(realized, 2),
                    "margin_used": round(margin_used, 2),
                }
            )

        net_exposure = long_exposure - short_exposure
        gross_exposure = long_exposure + short_exposure
        # 2026-08-08 巡检: 非法类型 float() 抛异常会丢掉整个风险摘要 → 局部化兜底。
        # F-064 修复 (2026-08-16): NaN/Inf 同属穿透 —— float("nan") 不抛异常,
        # 但 round(nan,2)=nan 进响应 dict 后 Starlette JSONResponse(allow_nan=False)
        # 序列化抛 ValueError → /api/risk/summary 整体 500 (风控面板全崩)。
        # 三处数值源统一 isfinite 守卫, 口径与 positions 循环的 continue 对齐。
        try:
            equity = float(dashboard.get("equity", 0))
        except (TypeError, ValueError):
            logger.warning(
                f"risk_summary: dashboard.equity 非数字, 降级为 0: {dashboard.get('equity')!r}"
            )
            equity = 0.0
        if not math.isfinite(equity):
            logger.warning(
                f"risk_summary: dashboard.equity 非有限值 (NaN/Inf), 降级为 0: {equity!r}"
            )
            equity = 0.0
        try:
            balance = float(dashboard.get("balance", equity))
        except (TypeError, ValueError):
            logger.warning(
                f"risk_summary: dashboard.balance 非数字, 降级为 equity: {dashboard.get('balance')!r}"
            )
            balance = equity
        if not math.isfinite(balance):
            logger.warning(
                f"risk_summary: dashboard.balance 非有限值 (NaN/Inf), 降级为 equity: {balance!r}"
            )
            balance = equity

        net_exposure_pct = (net_exposure / equity * 100) if equity > 0 else 0
        margin_ratio = (total_margin / equity * 100) if equity > 0 else 0

        try:
            daily_loss = float(data_store.get_daily_loss() or 0.0)
        except (TypeError, ValueError):
            daily_loss = 0.0
        if not math.isfinite(daily_loss):
            logger.warning(f"risk_summary: daily_loss 非有限值 (NaN/Inf), 降级为 0: {daily_loss!r}")
            daily_loss = 0.0
        max_daily_loss = data_store.get_max_daily_loss()

        cb_states = data_store.get_circuit_breaker_states()

        active_alerts = data_store.get_alert_manager_alerts()

        return _replace_nonfinite(
            {
                "positions": {
                    "count": len(positions),
                    "total_market_value": round(total_market_value, 2),
                    "total_pnl": round(total_pnl, 2),
                    "total_unrealized_pnl": round(total_unrealized_pnl, 2),
                    "total_realized_pnl": round(total_realized_pnl, 2),
                    "total_margin": round(total_margin, 2),
                    "long_exposure": round(long_exposure, 2),
                    "short_exposure": round(short_exposure, 2),
                    "net_exposure": round(net_exposure, 2),
                    "gross_exposure": round(gross_exposure, 2),
                    "net_exposure_pct": round(net_exposure_pct, 2),
                    "margin_ratio_pct": round(margin_ratio, 2),
                    "breakdown": position_breakdown,
                },
                "account": {
                    "equity": round(equity, 2),
                    "balance": round(balance, 2),
                    "daily_loss": round(daily_loss, 2),
                    "max_daily_loss": max_daily_loss,
                },
                "strategies": {
                    "count": len(strategies),
                    "active": sum(
                        1 for s in strategies if isinstance(s, dict) and s.get("is_running", False)
                    ),
                    # P3 修复 (2026-08-16): 单条策略字段非数字此前直接拖垮整个摘要。
                    "total_pnl": round(
                        sum(
                            _safe_pnl(s.get("total_pnl")) for s in strategies if isinstance(s, dict)
                        ),
                        2,
                    ),
                },
                "circuit_breakers": cb_states,
                "active_alerts": active_alerts or [],
                "dashboard": dashboard,
            }
        )
    except Exception as e:
        logger.error(f"compute_risk_summary error: {e}", exc_info=True)
        # P3 修复 (2026-08-16): 内部异常原文(路径/对象 repr)不外泄, 详情仅日志;
        # 生产收敛为固定文案, 开发保留原文便于排查 (X-003/X-004 同口径)。
        return {"error": public_error_text(str(e))}
