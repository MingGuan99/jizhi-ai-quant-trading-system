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
# *** Source: nautilus_trader/examples/strategies/grid_market_maker.py ***


@dataclass
class GridMarketMakerConfig(StrategyConfig):
    instrument_id: InstrumentId
    trade_size: Decimal
    order_size: Decimal = Decimal("1.0")
    grid_levels: int = 5
    grid_spacing: float = 0.001
    inventory_bias: float = 0.5


class GridMarketMaker(Strategy):
    def __init__(self, config: GridMarketMakerConfig) -> None:
        super().__init__(config)

        self.instrument: Instrument | None = None

        self.buy_orders: list[LimitOrder] = []
        self.sell_orders: list[LimitOrder] = []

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

        for order in self.buy_orders:
            if order.is_open:
                self.cancel_order(order.client_order_id)
        for order in self.sell_orders:
            if order.is_open:
                self.cancel_order(order.client_order_id)

        self.buy_orders.clear()
        self.sell_orders.clear()

        # NT Price / int → Decimal;下方报价计算全为 float,先归一成 float 避免
        # 后续 `Decimal - float` 抛 TypeError(否则修复 cache.position 后会在此处再崩)。
        mid_price = (float(tick.bid_price) + float(tick.ask_price)) / 2
        # 审计修复(C-NEW-1): cache.position() 只接受 PositionId,传 InstrumentId 会抛
        # TypeError(每个 quote tick 崩溃,策略不报价)。正确方法是 positions_open(instrument_id=...)
        # 返回匹配的 Position 列表;用 signed_qty(带符号净量,多正空负)而非无符号 quantity,
        # 库存偏移才有正确方向。
        positions = self.cache.positions_open(instrument_id=self.config.instrument_id)
        net_position = 0.0
        if positions:
            net_position = float(positions[0].signed_qty)

        inventory_skew = net_position * float(self.config.inventory_bias)

        for i in range(1, self.config.grid_levels + 1):
            buy_offset = i * float(self.config.grid_spacing)
            sell_offset = i * float(self.config.grid_spacing)

            buy_price = (
                mid_price - buy_offset + inventory_skew * float(self.instrument.price_increment)
            )
            sell_price = (
                mid_price + sell_offset + inventory_skew * float(self.instrument.price_increment)
            )

            buy_order = self.order_factory.limit(
                instrument_id=self.config.instrument_id,
                order_side=OrderSide.BUY,
                quantity=self.instrument.make_qty(self.config.trade_size),
                price=self.instrument.make_price(buy_price),
                time_in_force=TimeInForce.GTC,
            )
            self.buy_orders.append(buy_order)
            self.submit_order(buy_order)

            sell_order = self.order_factory.limit(
                instrument_id=self.config.instrument_id,
                order_side=OrderSide.SELL,
                quantity=self.instrument.make_qty(self.config.trade_size),
                price=self.instrument.make_price(sell_price),
                time_in_force=TimeInForce.GTC,
            )
            self.sell_orders.append(sell_order)
            self.submit_order(sell_order)

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        self.close_all_positions(self.config.instrument_id)

        self.unsubscribe_quotes(self.config.instrument_id)

    def on_reset(self) -> None:
        self.buy_orders.clear()
        self.sell_orders.clear()

    def on_save(self) -> dict[str, bytes]:
        return {}

    def on_load(self, state: dict[str, bytes]) -> None:
        pass

    def on_dispose(self) -> None:
        pass
