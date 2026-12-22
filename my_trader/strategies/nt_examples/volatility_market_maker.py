from decimal import Decimal

import pandas as pd
from nautilus_trader.common import LogColor
from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import CustomData as Data
from typing import Any as Event
from nautilus_trader.indicators import AverageTrueRange
from nautilus_trader.model import OrderBook
from nautilus_trader.model import (
    Bar,
    BarType,
    MarkPriceUpdate,
    OrderBookDeltas,
    QuoteTick,
    TradeTick,
)
from nautilus_trader.model import OrderSide, TimeInForce, TriggerType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import ClientId, InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import LimitOrder
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/volatility_market_maker.py ***


@dataclass
class VolatilityMarketMakerConfig(StrategyConfig):
    instrument_id: InstrumentId
    bar_type: BarType
    atr_period: int
    atr_multiple: float
    trade_size: Decimal
    emulation_trigger: str = "NO_TRIGGER"
    client_id: ClientId | None = None
    reduce_only_on_stop: bool = True


class VolatilityMarketMaker(Strategy):
    def __init__(self, config: VolatilityMarketMakerConfig) -> None:
        super().__init__(config)

        self.instrument: Instrument | None = None
        self.client_id = config.client_id

        self.atr = AverageTrueRange(config.atr_period)

        self.buy_order: LimitOrder | None = None
        self.sell_order: LimitOrder | None = None

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        self.register_indicator_for_bars(self.config.bar_type, self.atr)

        self.request_bars(
            self.config.bar_type,
            client_id=self.client_id,
            start=self.clock.utc_now() - pd.Timedelta(days=1),
        )

        self.subscribe_bars(self.config.bar_type, client_id=self.client_id)
        self.subscribe_quotes(self.config.instrument_id, client_id=self.client_id)
        self.subscribe_trades(self.config.instrument_id, client_id=self.client_id)

    def on_data(self, data: Data) -> None:
        self.log.info(repr(data), LogColor.CYAN)

    def on_instrument(self, instrument: Instrument) -> None:
        pass

    def on_order_book(self, order_book: OrderBook) -> None:
        self.log.info(repr(order_book), LogColor.CYAN)

    def on_order_book_deltas(self, deltas: OrderBookDeltas) -> None:
        self.log.info(repr(deltas), LogColor.CYAN)

    def on_quote_tick(self, tick: QuoteTick) -> None:
        self.log.info(repr(tick), LogColor.CYAN)

    def on_trade_tick(self, tick: TradeTick) -> None:
        self.log.info(repr(tick), LogColor.CYAN)

    def on_mark_price(self, update: MarkPriceUpdate) -> None:
        self.log.info(repr(update), LogColor.CYAN)

    def on_index_price(self, update: MarkPriceUpdate) -> None:
        self.log.info(repr(update), LogColor.CYAN)

    def on_bar(self, bar: Bar) -> None:
        self.log.info(repr(bar), LogColor.CYAN)

        if not self.instrument:
            self.log.error("No instrument loaded.")
            return

        if not self.indicators_initialized():
            self.log.info(
                f"Waiting for indicators to warm up [{self.cache.bar_count(self.config.bar_type)}]",
                color=LogColor.BLUE,
            )
            return

        last = self.cache.quote(self.config.instrument_id)
        if last is None:
            self.log.info("No quotes yet")
            return

        if self.buy_order and (self.buy_order.is_emulated or self.buy_order.is_open):
            self.cancel_order(self.buy_order.client_order_id)
        self.create_buy_order(last)

        if self.sell_order and (self.sell_order.is_emulated or self.sell_order.is_open):
            self.cancel_order(self.sell_order.client_order_id)
        self.create_sell_order(last)

    def create_buy_order(self, last: QuoteTick) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        price: Decimal = last.bid_price - (self.atr.value * self.config.atr_multiple)
        order: LimitOrder = self.order_factory.limit(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            price=self.instrument.make_price(price),
            time_in_force=TimeInForce.GTD,
            expire_time=self.clock.utc_now() + pd.Timedelta(minutes=10),
            post_only=True,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.buy_order = order
        self.submit_order(order, client_id=self.client_id)

    def create_sell_order(self, last: QuoteTick) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        price: Decimal = last.ask_price + (self.atr.value * self.config.atr_multiple)
        order: LimitOrder = self.order_factory.limit(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
            price=self.instrument.make_price(price),
            time_in_force=TimeInForce.GTD,
            expire_time=self.clock.utc_now() + pd.Timedelta(minutes=10),
            post_only=True,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.sell_order = order
        self.submit_order(order, client_id=self.client_id)

    def on_event(self, event: Event) -> None:
        last = self.cache.quote(self.config.instrument_id)
        if last is None:
            self.log.info("No quotes yet")
            return

        if isinstance(event, OrderFilled):
            if self.buy_order and event.order_side == OrderSide.BUY:
                if self.buy_order.is_closed:
                    self.create_buy_order(last)
            elif (
                self.sell_order and event.order_side == OrderSide.SELL and self.sell_order.is_closed
            ):
                self.create_sell_order(last)

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id, client_id=self.client_id)

        self.close_all_positions(
            instrument_id=self.config.instrument_id,
            client_id=self.client_id,
            reduce_only=self.config.reduce_only_on_stop,
        )

        self.unsubscribe_bars(self.config.bar_type, client_id=self.client_id)
        self.unsubscribe_quotes(self.config.instrument_id, client_id=self.client_id)
        self.unsubscribe_trades(self.config.instrument_id, client_id=self.client_id)

    def on_reset(self) -> None:
        self.atr.reset()
