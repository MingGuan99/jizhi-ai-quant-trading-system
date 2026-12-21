"""NautilusTrader 事件序列化统一工具.

将 NT 事件对象转为 dict 的统一实现，消除 strategy_bridge_actor /
uds_connector / conditional_orders / nav_actor 四处重复实现.

rc7 订单/行情事件公开 ``to_dict``，持仓事件只公开属性与 ``create``。
持仓事件按公开属性投影；其它事件统一调用其公开序列化方法。
"""

from __future__ import annotations

import logging
from typing import Any

from nautilus_trader.model import PositionChanged, PositionClosed, PositionOpened

logger = logging.getLogger(__name__)


def _public_float(value: Any) -> float | None:
    """把 NT Money/Decimal/数值公开投影为可 JSON 编码的 float。"""
    if value is None:
        return None
    as_double = getattr(value, "as_double", None)
    if callable(as_double):
        return float(as_double())
    return float(value)


def _position_event_to_dict(
    event: PositionOpened | PositionChanged | PositionClosed,
) -> dict[str, Any]:
    """rc7 持仓事件投影：股数/元保持原单位，纳秒不经浮点转换。

    官方三类均无 to_dict/__dict__；字段取自 model 的公开属性。
    金额用 Money.as_double() 输出元，currency 单列；前端与 Worker 共用此值。
    """
    realized = event.realized_pnl
    data: dict[str, Any] = {
        "type": type(event).__name__,
        "trader_id": str(event.trader_id),
        "strategy_id": str(event.strategy_id),
        "instrument_id": str(event.instrument_id),
        "position_id": str(event.position_id),
        "account_id": str(event.account_id),
        "opening_order_id": str(event.opening_order_id),
        "entry": event.entry.name,
        "side": event.side.name,
        "signed_qty": _public_float(event.signed_qty),
        "quantity": str(event.quantity),
        "last_qty": str(event.last_qty),
        "last_px": str(event.last_px),
        "currency": str(event.currency),
        "avg_px_open": _public_float(event.avg_px_open),
        "realized_pnl": realized.as_double() if realized is not None else None,
        "event_id": str(event.event_id),
        "ts_event": event.ts_event,
        "ts_init": event.ts_init,
    }
    if isinstance(event, (PositionChanged, PositionClosed)):
        data.update(
            peak_qty=str(event.peak_qty),
            avg_px_close=_public_float(event.avg_px_close),
            realized_return=_public_float(event.realized_return),
            unrealized_pnl=event.unrealized_pnl.as_double(),
            ts_opened=event.ts_opened,
        )
    if isinstance(event, PositionClosed):
        closing_id = event.closing_order_id
        data.update(
            closing_order_id=str(closing_id) if closing_id is not None else None,
            ts_closed=event.ts_closed,
            duration=event.duration,
        )
    return data


def nt_event_to_dict(event: Any) -> dict[str, Any]:
    """将 NautilusTrader 事件对象统一转为 dict.

    兼容以下场景：
    1. rc7 持仓事件：按公开属性生成统一投影
    2. 公开方法：``type(event).to_dict(event)`` (NT 订单/行情事件)
    3. 普通实例方法: ``event.to_dict()`` (自定义 Python 事件)
    4. 已经是 dict: 直接返回
    5. 无 to_dict 方法: fallback 到 ``__dict__``
    6. 全部失败: 返回 ``{"raw": str(event)}``

    Parameters
    ----------
    event : Any
        NautilusTrader 事件对象、dict 或任意 Python 对象.

    Returns
    -------
    dict[str, Any]
        序列化后的字典，最差情况返回 ``{"raw": str(event)}``.
    """
    if isinstance(event, dict):
        return event

    if isinstance(event, (PositionOpened, PositionChanged, PositionClosed)):
        return _position_event_to_dict(event)

    cls_to_dict = getattr(type(event), "to_dict", None)
    if cls_to_dict is not None:
        try:
            d = cls_to_dict(event)
            if isinstance(d, dict):
                return d
        except TypeError:
            try:
                d = event.to_dict()
                if isinstance(d, dict):
                    return d
            except (AttributeError, TypeError, ValueError):
                logger.debug("to_dict 回退失败，按非 dict 降级: %r", type(event), exc_info=True)
                pass
        except (AttributeError, ValueError):
            logger.debug("to_dict 调用失败，按非 dict 降级: %r", type(event), exc_info=True)
            pass
        except Exception as e:
            logger.warning(
                "Unexpected error in to_dict for %s: %s",
                type(event).__name__,
                e,
            )

    if hasattr(event, "__dict__"):
        filtered = {k: v for k, v in event.__dict__.items() if not k.startswith("_")}
        if filtered:
            return filtered

    return {"raw": str(event)}


__all__ = ["nt_event_to_dict"]
