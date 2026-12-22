from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import QuoteTick, TradeTick
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY ***
# *** Source: nautilus_trader/examples/strategies/signal_strategy.py ***


@dataclass
class SignalStrategyConfig(StrategyConfig):
    instrument_id: InstrumentId


class SignalStrategy(Strategy):
    def __init__(self, config: SignalStrategyConfig) -> None:
        super().__init__(config)
        self.instrument: Instrument | None = None
        self.counter = 0

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        self.subscribe_trades(instrument_id=self.config.instrument_id)
        self.subscribe_quotes(instrument_id=self.config.instrument_id)

    def on_quote_tick(self, tick: QuoteTick) -> None:
        self.counter += 1
        self.publish_signal(name="counter", value=self.counter, ts_event=tick.ts_event)

    def on_trade_tick(self, tick: TradeTick) -> None:
        self.counter += 1
        self.publish_signal(name="counter", value=self.counter, ts_event=tick.ts_event)
