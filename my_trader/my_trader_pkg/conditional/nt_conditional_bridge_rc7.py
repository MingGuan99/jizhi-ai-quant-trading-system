"""rc7 条件单桥兼容层：OrderList 不可构造与未注册 Strategy 属性访问的收口。

rc7 实测（2.0.0rc7 wheel，只读探针）：
- ``nautilus_trader.model.OrderList`` **不可构造**：``TypeError: cannot create
  'nautilus_trader.model.OrderList' instances``，stub 仅有只读属性，无
  ``create`` / ``from_orders``；故 1.231 的 ``Strategy.submit_order_list(OrderList)``
  通道在 rc7 无可用载体。
- 互撤语义本身不依赖 OrderList：rc7 订单构造支持 ``contingency_type`` /
  ``linked_order_ids`` / ``order_list_id`` / ``parent_order_id``，原生
  OrderManager 按订单事件驱动 OCO/OUO。因此条件单桥改为**逐腿 submit_order**，
  本模块提供逐腿提交所需的不可变腿组 ``OrderLegGroup``（替代被移除的 OrderList
  数据结构，只承载分组标识/腿集合，不含业务语义）。
- 未注册 trader 时 ``Strategy.cache`` / ``Strategy.id`` 属性访问会抛
  ``RuntimeError``；单测/装配早期允许显式注入（``_cache_ref`` /
  ``_strategy_id_ref``），注册后仍取真实值——本模块给出惰性读取函数，桥内最小委托。
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

from nautilus_trader.model import (
    ClientOrderId,
    InstrumentId,
    OrderListId,
    StrategyId,
)

__all__ = [
    "OrderLegGroup",
    "build_leg_group",
    "effective_strategy_id",
    "safe_cache",
]


@dataclass(frozen=True)
class OrderLegGroup:
    """rc7 逐腿提交用腿组（OrderList 的不可变替代，仅承载分组标识/腿集合）。

    只读属性与 1.231 ``OrderList`` 对齐（id / instrument_id / strategy_id /
    client_order_ids() / first_client_order_id / ts_init / len），供 manager /
    bridge / 恢复侧沿用；**不承载任何互撤业务逻辑**——互撤由每条腿的
    ``contingency_type`` + ``linked_order_ids`` 字段在 rc7 原生 OrderManager 内驱动。
    """

    id: OrderListId
    instrument_id: InstrumentId
    strategy_id: StrategyId
    orders: tuple[Any, ...]
    ts_init: int

    def __len__(self) -> int:
        return len(self.orders)

    def __iter__(self) -> Iterator[Any]:
        return iter(self.orders)

    def client_order_ids(self) -> list[ClientOrderId]:
        return [order.client_order_id for order in self.orders]

    @property
    def first(self) -> Any:
        return self.orders[0]

    @property
    def first_client_order_id(self) -> ClientOrderId | None:
        return self.orders[0].client_order_id if self.orders else None

    def is_bracket(self) -> bool:
        """rc7 bracket 契约自检：entry OTO + TP/SL OUO 且 parent/reduce-only 正确."""
        if len(self.orders) != 3:
            return False
        entry, take_profit, stop_loss = self.orders
        if entry.contingency_type.name != "OTO":
            return False
        for leg in (take_profit, stop_loss):
            if leg.contingency_type.name != "OUO":
                return False
            if leg.parent_order_id != entry.client_order_id:
                return False
            if not leg.is_reduce_only:
                return False
        return True


def build_leg_group(order_list_id: OrderListId, orders: Sequence[Any]) -> OrderLegGroup:
    """由 id + 腿序列构建不可变腿组（空腿组不允许：调用方须先校验）."""
    if not orders:
        raise ValueError("OrderLegGroup 腿序列不能为空")
    first = orders[0]
    return OrderLegGroup(
        id=order_list_id,
        instrument_id=first.instrument_id,
        strategy_id=first.strategy_id,
        orders=tuple(orders),
        ts_init=int(first.ts_init),
    )


def effective_strategy_id(bridge: Any) -> Any:
    """桥的 strategy id：优先显式注入（未注册单测），否则取 rc7 注册后的真实 id."""
    ref = bridge._strategy_id_ref if hasattr(bridge, "_strategy_id_ref") else None
    return ref if ref is not None else bridge.id


def safe_cache(bridge: Any) -> Any:
    """未注册 trader 时 ``Strategy.cache`` 会抛 RuntimeError，降级为注入值/None."""
    ref = bridge._cache_ref if hasattr(bridge, "_cache_ref") else None
    if ref is not None:
        return ref
    return bridge.cache
