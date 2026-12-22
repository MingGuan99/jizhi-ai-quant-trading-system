from decimal import Decimal

from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import OrderSide, TimeInForce
from nautilus_trader.model import InstrumentId
from typing import Any as Instrument
from nautilus_trader.model import LimitOrder
from nautilus_trader.trading import Strategy
from dataclasses import dataclass

# *** THIS IS A TEST STRATEGY WITH NO ALPHA ADVANTAGE WHATSOEVER. ***
# *** IT IS NOT INTENDED TO BE USED TO TRADE LIVE WITH REAL MONEY. ***
# *** Source: nautilus_trader/examples/strategies/market_maker.py ***


@dataclass
class MarketMakerConfig(StrategyConfig):
    instrument_id: InstrumentId
    trade_size: Decimal
    order_size: Decimal = Decimal("1.0")
    max_position: Decimal = Decimal("10.0")
    tick_offset: int = 1
    min_spread: float = 0.0001


class MarketMaker(Strategy):
    def __init__(self, config: MarketMakerConfig) -> None:
        super().__init__(config)

        self.instrument: Instrument | None = None

        self.buy_order: LimitOrder | None = None
        self.sell_order: LimitOrder | None = None

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Could not find instrument for {self.config.instrument_id}")
            self.stop()
            return

        self.subscribe_quotes(self.config.instrument_id)

    def on_quote_tick(self, tick: QuoteTick) -> None:
        if not self.instrument:
            return

        if self.buy_order and self.buy_order.is_open:
            self.cancel_order(self.buy_order.client_order_id)
        if self.sell_order and self.sell_order.is_open:
            self.cancel_order(self.sell_order.client_order_id)

        bid_price = tick.bid_price - (self.instrument.price_increment * self.config.tick_offset)
        ask_price = tick.ask_price + (self.instrument.price_increment * self.config.tick_offset)

        if self.portfolio.is_net_flat(self.config.instrument_id) or self.portfolio.is_net_short(
            self.config.instrument_id,
        ):
            buy_order = self.order_factory.limit(
                instrument_id=self.config.instrument_id,
                order_side=OrderSide.BUY,
                quantity=self.instrument.make_qty(self.config.trade_size),
                price=self.instrument.make_price(bid_price),
                time_in_force=TimeInForce.GTC,
            )
            self.buy_order = buy_order
            self.submit_order(buy_order)

        if self.portfolio.is_net_flat(self.config.instrument_id) or self.portfolio.is_net_long(
            self.config.instrument_id,
        ):
            sell_order = self.order_factory.limit(
                instrument_id=self.config.instrument_id,
                order_side=OrderSide.SELL,
                quantity=self.instrument.make_qty(self.config.trade_size),
                price=self.instrument.make_price(ask_price),
                time_in_force=TimeInForce.GTC,
            )
            self.sell_order = sell_order
            self.submit_order(sell_order)

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_quotes(self.config.instrument_id)

    def on_reset(self) -> None:
        self.buy_order = None
        self.sell_order = None

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
