import datetime
from decimal import Decimal

from nautilus_trader.config import StrategyConfig
from nautilus_trader.common import LogColor
from nautilus_trader.model import BookOrder, OrderBook
from nautilus_trader.model import OrderBookDeltas, QuoteTick
from nautilus_trader.model import BookType, OrderSide, TimeInForce
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import Quantity
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/orderbook_imbalance.py ***


def _book_orders_from_quote(tick: QuoteTick) -> tuple[BookOrder, BookOrder]:
    """rc7 等价迁移辅助：QuoteTick → 两条 BookOrder（买卖各一档，order_id=0）。

    rc7 已移除 ``OrderBook.update_quote_tick``；等价语义为分别以 BUY/SELL 的
    best price/size 调 ``OrderBook.update(order, flags=0, sequence=0, ts_event=tick.ts_event)``。
    """
    bid = BookOrder(OrderSide.BUY, tick.bid_price, tick.bid_size, 0)
    ask = BookOrder(OrderSide.SELL, tick.ask_price, tick.ask_size, 0)
    return bid, ask


@dataclass
class OrderBookImbalanceConfig(StrategyConfig):
    instrument_id: InstrumentId
    max_trade_size: Decimal
    trigger_min_size: float = 100.0
    trigger_imbalance_ratio: float = 0.20
    min_seconds_between_triggers: float = 1.0
    book_type: str | BookType = "L2_MBP"
    use_quote_ticks: bool = False
    dry_run: bool = False


class OrderBookImbalance(Strategy):
    def __init__(self, config: OrderBookImbalanceConfig) -> None:
        if not (0 < config.trigger_imbalance_ratio < 1):
            raise ValueError(
                f"OrderBookImbalanceConfig 非法：trigger_imbalance_ratio={config.trigger_imbalance_ratio} "
                f"应落在 (0, 1)"
            )
        super().__init__(config)

        self.instrument: Instrument | None = None
        self.book_type: BookType | None = None
        self._book: OrderBook | None = None
        self._max_qty: Quantity = Quantity.from_str(str(config.max_trade_size))
        self._last_trigger_timestamp: datetime.datetime | None = None

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        book_type = self.config.book_type
        if isinstance(book_type, str):
            book_type = BookType.from_str(book_type)

        if self.config.use_quote_ticks:
            self.book_type = BookType.L1_MBP
            self._book = OrderBook(self.instrument.id, self.book_type)
            self.subscribe_quotes(self.instrument.id)
        else:
            self.book_type = book_type
            self.subscribe_order_book_deltas(self.instrument.id, self.book_type)

        self._last_trigger_timestamp = None

    def on_order_book_deltas(self, deltas: OrderBookDeltas) -> None:
        self.check_trigger()

    def on_quote_tick(self, tick: QuoteTick) -> None:
        if self._book is not None:
            bid, ask = _book_orders_from_quote(tick)
            self._book.update(bid, 0, 0, tick.ts_event)
            self._book.update(ask, 0, 0, tick.ts_event)
        self.check_trigger()

    def check_trigger(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        book = self._book or self.cache.order_book(self.config.instrument_id)
        if not book or not book.spread():
            return

        bid_size: Quantity | None = book.best_bid_size()
        ask_size: Quantity | None = book.best_ask_size()
        if not bid_size or bid_size <= 0 or not ask_size or ask_size <= 0:
            return

        smaller = min(bid_size, ask_size)
        larger = max(bid_size, ask_size)
        ratio = smaller / larger
        self.log.info(
            f"Book: [{bid_size}] {book.best_bid_price()} @ {book.best_ask_price()} [{ask_size}] ({ratio=:0.2f})",
        )

        if larger <= self.config.trigger_min_size:
            return
        if ratio >= self.config.trigger_imbalance_ratio:
            return
        if self._is_cooldown_active():
            return
        if self.cache.orders_inflight(strategy_id=self.strategy_id):
            return

        if bid_size > ask_size:
            side = OrderSide.BUY
            price = book.best_ask_price()
            level_size = ask_size
        else:
            side = OrderSide.SELL
            price = book.best_bid_price()
            level_size = bid_size

        self._last_trigger_timestamp = self.clock.utc_now()

        if self.config.dry_run:
            return

        trade_qty = min(level_size, self._max_qty)
        order = self.order_factory.limit(
            instrument_id=self.instrument.id,
            price=self.instrument.make_price(price),
            order_side=side,
            quantity=self.instrument.make_qty(trade_qty),
            post_only=False,
            time_in_force=TimeInForce.FOK,
        )
        self.log.info(f"Hitting! {order=}", color=LogColor.BLUE)
        self.submit_order(order)

    def _is_cooldown_active(self) -> bool:
        if self._last_trigger_timestamp is None:
            return False
        seconds_since = (self.clock.utc_now() - self._last_trigger_timestamp).total_seconds()
        return seconds_since < self.config.min_seconds_between_triggers

    def on_reset(self) -> None:
        self._book = None
        self._last_trigger_timestamp = None

    def on_stop(self) -> None:
        if self.instrument is None:
            return

        self.cancel_all_orders(self.instrument.id)
        self.close_all_positions(self.instrument.id)
