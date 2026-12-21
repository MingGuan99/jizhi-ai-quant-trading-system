"""Paper Trading 行情总线 —— 连接 SimQuoteSource 与 ExecutionClient.

数据流向::

    SimQuoteSource → PaperTradingDataClient._handle_data() → NT DataEngine
                  → PaperTradingQuoteBus → ExecutionClient.update_quote() → 撮合

这样 execution client 能在收到行情时立即扫描 pending 订单进行撮合.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable

logger = logging.getLogger(__name__)

_QuoteCallback = Callable[[dict], None]

_quote_callbacks: list[_QuoteCallback] = []
_quote_lock = threading.Lock()


def subscribe_quotes(callback: _QuoteCallback) -> None:
    """注册行情回调，收到 tick 时同步调用."""
    with _quote_lock:
        if callback not in _quote_callbacks:
            _quote_callbacks.append(callback)


def unsubscribe_quotes(callback: _QuoteCallback) -> None:
    """移除行情回调."""
    with _quote_lock:
        if callback in _quote_callbacks:
            _quote_callbacks.remove(callback)


def publish_quote(tick: dict) -> None:
    """发布合成行情到所有订阅者."""
    with _quote_lock:
        callbacks = list(_quote_callbacks)
    for cb in callbacks:
        try:
            cb(tick)
        except Exception as e:
            logger.debug("quote bus callback failed: %s", e)


def shutdown() -> None:
    """清除所有订阅（Engine 关停时调用）."""
    with _quote_lock:
        _quote_callbacks.clear()
