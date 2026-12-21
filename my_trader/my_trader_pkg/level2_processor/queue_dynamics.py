"""Level2 买卖队列动力学分析.

基于逐 tick 的 NumBidOrders / NumAskOrders 时序，计算：
  - 订单到达率 (λ) — 每秒新进入委托笔数
  - 撤单消耗率 — 每秒撤单笔数
  - cancel-to-add 比率
  - 队列不平衡比 (Queue Imbalance Ratio)
  - 队列深度衰减半衰期

原理
----
每 tick 到来时，对比当前总委托笔数与上一 tick：
  ΔN = N_curr - N_prev
  - ΔN > 0 → 净新增 (到达 - 撤单 = 正)
  - ΔN < 0 → 净撤单

结合挂单量变化推断"被动成交消耗" vs "主动撤单".
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from my_trader_pkg.level2_processor.engine import MicrostructureSnapshot


@dataclass
class QueueDynamicsAnalyzer:
    """队列动力学实时分析器.

    维护买卖两侧的订单笔数和挂单量历史，计算各类动力学指标.
    """

    window_size: int = 200
    ewma_alpha: float = 0.05

    _bid_orders_hist: deque[int] = field(default_factory=lambda: deque(maxlen=200))
    _ask_orders_hist: deque[int] = field(default_factory=lambda: deque(maxlen=200))
    _bid_vol_hist: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    _ask_vol_hist: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    _ts_hist: deque[int] = field(default_factory=lambda: deque(maxlen=200))

    _arrival_ewma_bid: float = 0.0
    _arrival_ewma_ask: float = 0.0
    _cancel_ewma_bid: float = 0.0
    _cancel_ewma_ask: float = 0.0

    def __post_init__(self: Any) -> None:
        self._bid_orders_hist = deque(maxlen=self.window_size)
        self._ask_orders_hist = deque(maxlen=self.window_size)
        self._bid_vol_hist = deque(maxlen=self.window_size)
        self._ask_vol_hist = deque(maxlen=self.window_size)
        self._ts_hist = deque(maxlen=self.window_size)

    def update(
        self,
        snap: MicrostructureSnapshot,
        bid_sizes: list[float],
        ask_sizes: list[float],
        bid_orders: list[int] | None,
        ask_orders: list[int] | None,
    ) -> None:
        """更新队列动力学指标并写入 snapshot."""
        total_bid_orders = sum(o for o in bid_orders if o > 0) if bid_orders else 0
        total_ask_orders = sum(o for o in ask_orders if o > 0) if ask_orders else 0
        total_bid_vol = sum(s for s in bid_sizes if s > 0)
        total_ask_vol = sum(s for s in ask_sizes if s > 0)

        self._bid_orders_hist.append(total_bid_orders)
        self._ask_orders_hist.append(total_ask_orders)
        self._bid_vol_hist.append(total_bid_vol)
        self._ask_vol_hist.append(total_ask_vol)
        self._ts_hist.append(snap.timestamp_ns)

        if len(self._bid_orders_hist) >= 2:
            delta_ns = snap.timestamp_ns - self._ts_hist[-2]
            if delta_ns > 0:
                dt_sec = delta_ns / 1_000_000_000.0

                delta_bid_orders = total_bid_orders - self._bid_orders_hist[-2]
                delta_ask_orders = total_ask_orders - self._ask_orders_hist[-2]

                arrival_bid = max(0.0, delta_bid_orders / dt_sec)
                arrival_ask = max(0.0, delta_ask_orders / dt_sec)
                cancel_bid = max(0.0, -delta_bid_orders / dt_sec)
                cancel_ask = max(0.0, -delta_ask_orders / dt_sec)

                self._arrival_ewma_bid = self._ewma(self._arrival_ewma_bid, arrival_bid)
                self._arrival_ewma_ask = self._ewma(self._arrival_ewma_ask, arrival_ask)
                self._cancel_ewma_bid = self._ewma(self._cancel_ewma_bid, cancel_bid)
                self._cancel_ewma_ask = self._ewma(self._cancel_ewma_ask, cancel_ask)

        snap.queue_arrival_bid = round(self._arrival_ewma_bid, 2)
        snap.queue_arrival_ask = round(self._arrival_ewma_ask, 2)
        snap.queue_cancel_bid = round(self._cancel_ewma_bid, 2)
        snap.queue_cancel_ask = round(self._cancel_ewma_ask, 2)

        total_arrival = self._arrival_ewma_bid + self._arrival_ewma_ask
        total_cancel = self._cancel_ewma_bid + self._cancel_ewma_ask
        if total_arrival + total_cancel > 0:
            snap.queue_imbalance_ratio = round(
                (total_arrival - total_cancel) / (total_arrival + total_cancel), 6
            )

    def _ewma(self, prev: float, current: float) -> float:
        return prev * (1.0 - self.ewma_alpha) + current * self.ewma_alpha

    def get_cancel_to_add_ratio(self) -> tuple[float, float]:
        """返回 (bid cancel/add, ask cancel/add)."""
        b = self._cancel_ewma_bid / self._arrival_ewma_bid if self._arrival_ewma_bid > 0 else 0.0
        a = self._cancel_ewma_ask / self._arrival_ewma_ask if self._arrival_ewma_ask > 0 else 0.0
        return round(b, 4), round(a, 4)
