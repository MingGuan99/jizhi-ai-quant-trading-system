from datetime import timedelta
from decimal import Decimal
from typing import Any

from nautilus_trader.common import LogColor
from nautilus_trader.config import StrategyConfig

from nautilus_trader.model import CustomData as Data
from typing import Any as Event
from nautilus_trader.indicators import AverageTrueRange, ExponentialMovingAverage
from nautilus_trader.model import Bar, BarType, QuoteTick
from nautilus_trader.model import OrderSide, OrderType, TimeInForce, TriggerType
from nautilus_trader.model import ExecAlgorithmId, InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import Price
from nautilus_trader.model import OrderList
from nautilus_trader.trading import Strategy
from strategies._bar_guard import is_single_price_bar
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/ema_cross_bracket_algo.py ***


@dataclass
class EMACrossBracketAlgoConfig(StrategyConfig):
    instrument_id: InstrumentId
    bar_type: BarType
    trade_size: Decimal
    atr_period: int = 20
    fast_ema_period: int = 10
    slow_ema_period: int = 20
    bracket_distance_atr: float = 3.0
    emulation_trigger: str = "NO_TRIGGER"
    entry_exec_algorithm_id: ExecAlgorithmId | None = None
    entry_exec_algorithm_params: dict[str, Any] | None = None
    sl_exec_algorithm_id: ExecAlgorithmId | None = None
    sl_exec_algorithm_params: dict[str, Any] | None = None
    tp_exec_algorithm_id: ExecAlgorithmId | None = None
    tp_exec_algorithm_params: dict[str, Any] | None = None
    close_positions_on_stop: bool = True


class EMACrossBracketAlgo(Strategy):
    def __init__(self, config: EMACrossBracketAlgoConfig) -> None:
        if not (config.fast_ema_period < config.slow_ema_period):
            raise ValueError(
                "{config.fast_ema_period=} must be less than {config.slow_ema_period=}"
            )
        super().__init__(config)

        self.instrument: Instrument | None = None

        self.atr = AverageTrueRange(config.atr_period)
        self.fast_ema = ExponentialMovingAverage(config.fast_ema_period)
        self.slow_ema = ExponentialMovingAverage(config.slow_ema_period)

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        self.register_indicator_for_bars(self.config.bar_type, self.atr)
        self.register_indicator_for_bars(self.config.bar_type, self.fast_ema)
        self.register_indicator_for_bars(self.config.bar_type, self.slow_ema)

        self.request_bars(
            self.config.bar_type,
            start=self.clock.utc_now() - timedelta(days=1),
        )

        self.subscribe_bars(self.config.bar_type)
        self.subscribe_quotes(self.config.instrument_id)

    def on_quote_tick(self, tick: QuoteTick) -> None:
        pass

    def on_bar(self, bar: Bar) -> None:
        self.log.info(repr(bar), LogColor.CYAN)

        if not self.indicators_initialized():
            self.log.info(
                f"Waiting for indicators to warm up [{self.cache.bar_count(self.config.bar_type)}]",
                color=LogColor.BLUE,
            )
            return

        if is_single_price_bar(bar):
            return

        if self.fast_ema.value >= self.slow_ema.value:
            if self.portfolio.is_net_flat(self.config.instrument_id):
                self.cancel_all_orders(self.config.instrument_id)
                self.buy(bar)
            elif self.portfolio.is_net_short(self.config.instrument_id):
                self.close_all_positions(self.config.instrument_id)
                self.cancel_all_orders(self.config.instrument_id)
                self.buy(bar)
        elif self.fast_ema.value < self.slow_ema.value:
            if self.portfolio.is_net_flat(self.config.instrument_id):
                self.cancel_all_orders(self.config.instrument_id)
                self.sell(bar)
            elif self.portfolio.is_net_long(self.config.instrument_id):
                self.close_all_positions(self.config.instrument_id)
                self.cancel_all_orders(self.config.instrument_id)
                self.sell(bar)

    def buy(self, last_bar: Bar) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        tick_size: Price = self.instrument.price_increment
        bracket_distance: float = self.config.bracket_distance_atr * self.atr.value

        entry_price_raw = float(last_bar.close) + float(tick_size)
        entry_trigger_price = self.instrument.make_price(entry_price_raw)
        sl_trigger_price = self.instrument.make_price(entry_price_raw - bracket_distance)
        tp_price = self.instrument.make_price(entry_price_raw + bracket_distance)

        order_list: OrderList = self.order_factory.bracket(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.GTC,
            entry_order_type=OrderType.STOP_LIMIT,
            entry_price=entry_trigger_price,
            entry_trigger_price=entry_trigger_price,
            sl_trigger_price=sl_trigger_price,
            tp_price=tp_price,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
            entry_exec_algorithm_id=self.config.entry_exec_algorithm_id,
            entry_exec_algorithm_params=self.config.entry_exec_algorithm_params,
            sl_exec_algorithm_id=self.config.sl_exec_algorithm_id,
            sl_exec_algorithm_params=self.config.sl_exec_algorithm_params,
            tp_exec_algorithm_id=self.config.tp_exec_algorithm_id,
            tp_exec_algorithm_params=self.config.tp_exec_algorithm_params,
        )

        self.submit_order_list(order_list)

    def sell(self, last_bar: Bar) -> None:
        if not self.instrument:
            self.log.error("No instrument loaded")
            return

        tick_size: Price = self.instrument.price_increment
        bracket_distance: float = self.config.bracket_distance_atr * self.atr.value

        entry_price_raw = float(last_bar.low) - float(tick_size)
        entry_trigger_price = self.instrument.make_price(entry_price_raw)
        sl_trigger_price = self.instrument.make_price(entry_price_raw + bracket_distance)
        tp_price = self.instrument.make_price(entry_price_raw - bracket_distance)

        order_list: OrderList = self.order_factory.bracket(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.SELL,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.GTC,
            entry_order_type=OrderType.STOP_LIMIT,
            entry_price=entry_trigger_price,
            entry_trigger_price=entry_trigger_price,
            sl_trigger_price=sl_trigger_price,
            tp_price=tp_price,
            emulation_trigger=TriggerType.from_str(self.config.emulation_trigger),
            entry_exec_algorithm_id=self.config.entry_exec_algorithm_id,
            entry_exec_algorithm_params=self.config.entry_exec_algorithm_params,
            sl_exec_algorithm_id=self.config.sl_exec_algorithm_id,
            sl_exec_algorithm_params=self.config.sl_exec_algorithm_params,
            tp_exec_algorithm_id=self.config.tp_exec_algorithm_id,
            tp_exec_algorithm_params=self.config.tp_exec_algorithm_params,
        )

        self.submit_order_list(order_list)

    def on_data(self, data: Data) -> None:
        pass

    def on_event(self, event: Event) -> None:
        pass

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_bars(self.config.bar_type)
        self.unsubscribe_quotes(self.config.instrument_id)

    def on_reset(self) -> None:
        self.fast_ema.reset()
        self.slow_ema.reset()

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
