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
from nautilus_trader.model import OrderSide, TimeInForce, TrailingOffsetType, TriggerType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import Price
from nautilus_trader.model import MarketIfTouchedOrder, TrailingStopMarketOrder
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/ema_cross_stop_entry.py ***


@dataclass
class EMACrossStopEntryConfig(StrategyConfig):
    instrument_id: InstrumentId
    bar_type: BarType
    atr_period: int
    trailing_atr_multiple: float
    trailing_offset_type: str
    trailing_offset: Decimal
    trigger_type: str
    trade_size: Decimal
    fast_ema_period: int = 10
    slow_ema_period: int = 20
    emulation_trigger: str = "NO_TRIGGER"


class EMACrossStopEntry(Strategy):
    def __init__(self, config: EMACrossStopEntryConfig) -> None:
        if not (config.fast_ema_period < config.slow_ema_period):
            raise ValueError(
                "{config.fast_ema_period=} must be less than {config.slow_ema_period=}"
            )
        super().__init__(config)

        self.fast_ema = ExponentialMovingAverage(config.fast_ema_period)
        self.slow_ema = ExponentialMovingAverage(config.slow_ema_period)
        self.atr = AverageTrueRange(config.atr_period)

        self.instrument: Instrument | None = None
        self.tick_size: Price | None = None

        self.entry: Any = None
        self.trailing_stop: Any = None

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

        self.subscribe_bars(self.config.bar_type)
        self.subscribe_quotes(self.config.instrument_id)
        self.subscribe_trades(self.config.instrument_id)

    def on_instrument(self, instrument: Instrument) -> None:
        pass

    def on_order_book(self, order_book: OrderBook) -> None:
        pass

    def on_quote_tick(self, tick: QuoteTick) -> None:
        pass

    def on_trade_tick(self, tick: TradeTick) -> None:
        pass

    def on_bar(self, bar: Bar) -> None:
        self.log.info(f"Received {bar!r}")

        if not self.indicators_initialized():
            self.log.info(
                f"Waiting for indicators to warm up [{self.cache.bar_count(self.config.bar_type)}]",
                color=LogColor.BLUE,
            )
            return

        if self.portfolio.is_net_flat(self.config.instrument_id):
            if self.entry is not None:
                self.cancel_order(self.entry.client_order_id)

            if self.fast_ema.value >= self.slow_ema.value:
                self.entry_buy(bar)
            else:
                self.entry_sell(bar)

    def entry_buy(self, last_bar: Bar) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        if not self.tick_size:
            self.log.error("No tick size loaded")
            return

        order: MarketIfTouchedOrder = self.order_factory.market_if_touched(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.IOC,
            trigger_price=self.instrument.make_price(last_bar.high + (self.tick_size * 2)),
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.entry = order
        self.submit_order(order)

    def entry_sell(self, last_bar: Bar) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        if not self.tick_size:
            self.log.error("No tick size loaded")
            return

        order: MarketIfTouchedOrder = self.order_factory.market_if_touched(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.IOC,
            trigger_price=self.instrument.make_price(last_bar.low - (self.tick_size * 2)),
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
        )

        self.entry = order
        self.submit_order(order)

    def trailing_stop_buy(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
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
        self.submit_order(order)

    def trailing_stop_sell(self) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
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
        self.submit_order(order)

    def on_data(self, data: Data) -> None:
        pass

    def on_event(self, event: Event) -> None:
        if isinstance(event, OrderFilled):
            if self.entry and event.client_order_id == self.entry.client_order_id:
                if event.order_side == OrderSide.BUY:
                    self.trailing_stop_sell()
                elif event.order_side == OrderSide.SELL:
                    self.trailing_stop_buy()
            if self.trailing_stop and event.client_order_id == self.trailing_stop.client_order_id:
                self.trailing_stop = None

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_bars(self.config.bar_type)
        self.unsubscribe_quotes(self.config.instrument_id)
        self.unsubscribe_trades(self.config.instrument_id)

    def on_reset(self) -> None:
        self.fast_ema.reset()
        self.slow_ema.reset()
        self.atr.reset()

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
