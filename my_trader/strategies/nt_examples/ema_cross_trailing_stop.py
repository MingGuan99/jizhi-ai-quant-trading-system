from typing import Any
from decimal import Decimal

import pandas as pd
from nautilus_trader.common import LogColor
from nautilus_trader.config import StrategyConfig

from nautilus_trader.model import CustomData as Data
from typing import Any as Event
from nautilus_trader.indicators import AverageTrueRange, ExponentialMovingAverage
from nautilus_trader.model import OrderBook
from nautilus_trader.model import Bar, BarType, QuoteTick, TradeTick
from nautilus_trader.model import OrderSide, TrailingOffsetType, TriggerType
from nautilus_trader.model import OrderFilled, PositionChanged, PositionClosed, PositionOpened
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import MarketOrder, TrailingStopMarketOrder
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/ema_cross_trailing_stop.py ***


@dataclass
class EMACrossTrailingStopConfig(StrategyConfig):
    instrument_id: InstrumentId
    bar_type: BarType
    atr_period: int
    trailing_atr_multiple: float
    trailing_offset_type: str
    trigger_type: str
    trade_size: Decimal
    fast_ema_period: int = 10
    slow_ema_period: int = 20
    emulation_trigger: str = "NO_TRIGGER"


class EMACrossTrailingStop(Strategy):
    def __init__(self, config: EMACrossTrailingStopConfig) -> None:
        if not (config.fast_ema_period < config.slow_ema_period):
            raise ValueError(
                "{config.fast_ema_period=} must be less than {config.slow_ema_period=}"
            )
        super().__init__(config)

        self.instrument: Instrument | None = None
        self.tick_size = None

        self.fast_ema = ExponentialMovingAverage(config.fast_ema_period)
        self.slow_ema = ExponentialMovingAverage(config.slow_ema_period)
        self.atr = AverageTrueRange(config.atr_period)

        self.entry: Any = None
        self.trailing_stop: Any = None
        self.position_id: Any = None

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        self.tick_size = self.instrument.price_increment

        self.register_indicator_for_bars(self.config.bar_type, self.fast_ema)
        self.register_indicator_for_bars(self.config.bar_type, self.slow_ema)
        self.register_indicator_for_bars(self.config.bar_type, self.atr)

        self.request_bars(
            self.config.bar_type,
            start=self.clock.utc_now() - pd.Timedelta(days=1),
        )

        self.subscribe_quotes(self.config.instrument_id)
        self.subscribe_bars(self.config.bar_type)

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_quotes(self.config.instrument_id)
        self.unsubscribe_bars(self.config.bar_type)

    def on_reset(self) -> None:
        self.fast_ema.reset()
        self.slow_ema.reset()
        self.atr.reset()

    def on_instrument(self, instrument: Instrument) -> None:
        pass

    def on_order_book(self, order_book: OrderBook) -> None:
        pass

    def on_quote_tick(self, tick: QuoteTick) -> None:
        pass

    def on_trade_tick(self, tick: TradeTick) -> None:
        pass

    def on_bar(self, bar: Bar) -> None:
        if not self.indicators_initialized():
            self.log.info(
                f"Waiting for indicators to warm up [{self.cache.bar_count(self.config.bar_type)}]",
                color=LogColor.BLUE,
            )
            return

        if self.portfolio.is_net_flat(self.config.instrument_id):
            if self.fast_ema.value >= self.slow_ema.value:
                self.entry_buy()
            else:
                self.entry_sell()

    def entry_buy(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        order: MarketOrder = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
        )

        self.entry = order
        self.submit_order(order)

    def entry_sell(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        order: MarketOrder = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
        )

        self.entry = order
        self.submit_order(order)

    def trailing_stop_buy(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        last_quote = self.cache.quote(self.config.instrument_id)
        if not last_quote:
            self.log.warning("Cannot submit order: no quotes yet")
            return

        offset = self.atr.value * self.config.trailing_atr_multiple
        order: TrailingStopMarketOrder = self.order_factory.trailing_stop_market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            trailing_offset=Decimal(f"{offset:.{self.instrument.price_precision}f}"),
            trailing_offset_type=TrailingOffsetType.from_str(self.config.trailing_offset_type),
            trigger_type=TriggerType.from_str(self.config.trigger_type),
            reduce_only=True,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.trailing_stop = order
        self.submit_order(order, position_id=self.position_id)

    def trailing_stop_sell(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        last_quote = self.cache.quote(self.config.instrument_id)
        if not last_quote:
            self.log.warning("Cannot submit order: no quotes yet")
            return

        offset = self.atr.value * self.config.trailing_atr_multiple
        order: TrailingStopMarketOrder = self.order_factory.trailing_stop_market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
            trailing_offset=Decimal(f"{offset:.{self.instrument.price_precision}f}"),
            trailing_offset_type=TrailingOffsetType.from_str(self.config.trailing_offset_type),
            trigger_type=TriggerType.from_str(self.config.trigger_type),
            reduce_only=True,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.trailing_stop = order
        self.submit_order(order, position_id=self.position_id)

    def on_data(self, data: Data) -> None:
        pass

    def on_event(self, event: Event) -> None:
        if isinstance(event, OrderFilled):
            if self.trailing_stop and event.client_order_id == self.trailing_stop.client_order_id:
                self.trailing_stop = None
        elif isinstance(event, PositionOpened | PositionChanged):
            if self.trailing_stop:
                return
            if self.entry and event.opening_order_id == self.entry.client_order_id:
                if event.entry == OrderSide.BUY:
                    self.position_id = event.position_id
                    self.trailing_stop_sell()
                elif event.entry == OrderSide.SELL:
                    self.position_id = event.position_id
                    self.trailing_stop_buy()
        elif isinstance(event, PositionClosed):
            self.position_id = None

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
