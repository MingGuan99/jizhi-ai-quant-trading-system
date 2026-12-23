"""便捷单成交写入本机成交日志（不依赖 NT cache 确认）。

网页平仓等便捷单绕过 NT ``submit_order``，NT cache 无对应订单；
``XtQuantCallback._resume_trade_delivery`` 要求 NT cache 已确认成交才会执行
后置 ``journal`` 阶段，因此柜台真实成交不会进入 ``trades`` 表，历史成交查询
窗口（/api/trades）看不到。本模块在柜台成交回报入站时独立落本机成交日志：
只处理 ``XTCONV-`` 便捷单，``trade_id`` 去重由 ``DailyTradeJournal.record_trade``
负责，写失败仅告警、不阻断 NT/风控主链路。
"""

from __future__ import annotations

import logging
import math
from typing import Any

logger = logging.getLogger(__name__)

CONVENIENCE_COID_PREFIX = "XTCONV-"


def _positive_float(value: Any) -> float | None:
    number: float | None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = None
    if number is None or not math.isfinite(number) or number <= 0:
        return None
    return number


def _non_negative_float(value: Any) -> float | None:
    number: float | None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = None
    if number is None or not math.isfinite(number) or number < 0:
        return None
    return number


def record_convenience_trade(
    *,
    client_order_id: Any,
    instrument_id: Any,
    side: Any,
    price: Any,
    quantity: Any,
    trade_id: Any,
    ts_ns: Any = None,
    commission: Any = 0.0,
) -> bool:
    """把一笔 ``XTCONV-`` 柜台成交写入本机成交日志；重复 trade_id 幂等。"""
    coid = str(client_order_id or "").strip()
    if not coid.startswith(CONVENIENCE_COID_PREFIX):
        return False
    symbol = str(instrument_id or "").strip()
    side_text = str(side or "").strip().upper()
    trade_key = str(trade_id or "").strip()
    if not symbol or side_text not in {"BUY", "SELL"} or not trade_key:
        return False
    fill_price = _positive_float(price)
    fill_quantity = _positive_float(quantity)
    fee = _non_negative_float(commission)
    if fill_price is None or fill_quantity is None or fee is None:
        return False
    try:
        stamp = int(ts_ns) if ts_ns else 0
    except (TypeError, ValueError, OverflowError):
        stamp = 0
    if stamp <= 0:
        # 无柜台成交时间时不得用本机 now 冒充：跨日回填/延迟重放会被归到错误
        # 交易日，历史查询按 ts_event 过滤将永久错日。宁可不写，由告警观察。
        logger.warning(
            "便捷单成交缺少柜台成交时间，未写入本机成交日志: order_id=%s trade_id=%s",
            coid,
            trade_key,
        )
        return False
    try:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        return bool(
            get_daily_journal().record_trade(
                instrument_id=symbol,
                side=side_text,
                price=fill_price,
                quantity=fill_quantity,
                commission=fee,
                trade_id=trade_key,
                order_id=coid,
                ts_event=stamp,
            )
        )
    except Exception as exc:
        logger.warning("便捷单成交写入本机成交日志失败（不影响交易回调）: %s", exc)
    return False


__all__ = ["CONVENIENCE_COID_PREFIX", "record_convenience_trade"]
