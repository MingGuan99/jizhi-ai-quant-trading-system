from decimal import Decimal

import pandas as pd
from nautilus_trader.common import LogColor
from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import CustomData as Data
from typing import Any as Event
from nautilus_trader.indicators import BollingerBands, RelativeStrengthIndex
from nautilus_trader.model import Bar, BarType
from nautilus_trader.model import OrderSide
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import MarketOrder
from nautilus_trader.trading import Strategy
from strategies._bar_guard import is_single_price_bar
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/bb_mean_reversion.py ***


@dataclass
class BBMeanReversionConfig(StrategyConfig):
    instrument_id: InstrumentId
    bar_type: BarType
    trade_size: Decimal
    bb_period: int = 20
    bb_std: float = 2.0
    rsi_period: int = 14
    rsi_upper: float = 70.0
    rsi_lower: float = 30.0
    close_positions_on_stop: bool = True


class BBMeanReversion(Strategy):
    def __init__(self, config: BBMeanReversionConfig) -> None:
        super().__init__(config)

        self.instrument: Instrument = None

        self.bb = BollingerBands(config.bb_period, config.bb_std)
        self.rsi = RelativeStrengthIndex(config.rsi_period)

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        self.register_indicator_for_bars(self.config.bar_type, self.bb)
        self.register_indicator_for_bars(self.config.bar_type, self.rsi)

        self.request_bars(
            self.config.bar_type,
            start=self.clock.utc_now() - pd.Timedelta(days=1),
        )

        self.subscribe_bars(self.config.bar_type)

    def on_bar(self, bar: Bar) -> None:
        if not self.indicators_initialized():
            self.log.info(
                f"Waiting for indicators to warm up [{self.cache.bar_count(self.config.bar_type)}]",
                color=LogColor.BLUE,
            )
            return

        if is_single_price_bar(bar):
            return

        if bar.close > self.bb.upper:  # noqa: SIM102 — 内层为多行条件,折叠降低可读性
            if self.rsi.value > self.config.rsi_upper and self.portfolio.is_net_long(
                self.config.instrument_id
            ):
                self.close_all_positions(self.config.instrument_id)
        if (
            bar.close < self.bb.lower
            and self.rsi.value < self.config.rsi_lower
            and self.portfolio.is_net_flat(self.config.instrument_id)
        ):
            self.buy()

        if (
            bar.close > self.bb.middle
            and self.portfolio.is_net_long(self.config.instrument_id)
            or bar.close < self.bb.middle
            and self.portfolio.is_net_short(self.config.instrument_id)
        ):
            self.close_all_positions(self.config.instrument_id)

    def buy(self) -> None:
        order: MarketOrder = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
        )
        self.submit_order(order)

    def sell(self) -> None:
        order: MarketOrder = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
        )
        self.submit_order(order)

    def on_data(self, data: Data) -> None:
        pass

    def on_event(self, event: Event) -> None:
        pass

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        if self.config.close_positions_on_stop:
            self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_bars(self.config.bar_type)

    def on_reset(self) -> None:
        self.bb.reset()
        self.rsi.reset()

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
