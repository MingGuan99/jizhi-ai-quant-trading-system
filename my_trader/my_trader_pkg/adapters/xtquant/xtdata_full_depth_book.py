"""xtquant L2 逐笔行情驱动的千档订单簿（委托级追踪）.

基于逐笔委托（l2order）+ 逐笔成交（l2transaction）实时维护全档位买卖盘。
利用 ``entrustNo`` 逐笔跟踪每笔委托，利用 ``buyNo``/``sellNo`` 精确匹配
成交与委托的因果关系，实现委托级增减（而非整档粗糙替换）。

算法（AXOrderBook ``等待成交`` 模式改进版）
--------------------------------------------
- 逐笔委托（委买/委卖）→ ``order_map[entrustNo]`` 注册委托 + 对应价格档位增加挂单量
- 逐笔委托（撤买/撤卖，携带 entrustNo）→ 查找委托，精准扣减对应量 + 档位更新
- 逐笔成交（携带 buyNo/sellNo）→ 查找两笔委托，扣减各自量 + 对应档位更新
- 买单降序、卖单升序，不限制档位数量

用法::

    book = XtL2FullDepthBook(instrument_id)
    book.apply_order(price=10.5, volume=1000, direction=1, entrust_no="123")
    book.apply_order(price=10.6, volume=500, direction=2, entrust_no="456")
    book.apply_exec(price=10.5, volume=200, buy_no="123", sell_no="456")
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import logging
import math
from typing import Any

if TYPE_CHECKING:  # 仅供 mypy 解析类型注解（1.231 类型桩名）
    from nautilus_trader.model import BookOrder, OrderBookDepth as OrderBookDepth
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price, Quantity
else:  # 运行时：rc7/1.231 双栈动态解析
    from ._nt_compat import (
        BookOrder,
        InstrumentId,
        OrderBookDepth,
        OrderSide,
        Price,
        Quantity,
    )

logger = logging.getLogger(__name__)  # pragma: no mutate

# 入站边界审计 G9 (2026-08-16): 模块级拒收计数 + 每 100 次节流 warning
# (同 xtdata_converter._record_invalid_l2_volume 惯例; 本类未接生产链路,
# 不引入 metrics_server 注册)。
_invalid_guard_count = 0


def _record_invalid_guard(reason: str) -> None:
    global _invalid_guard_count
    _invalid_guard_count += 1
    if _invalid_guard_count % 100 == 1:
        logger.warning("xtdata 全深度簿脏数据拒收 #%d: %s", _invalid_guard_count, reason)


_DIR_BUY = 1
_DIR_SELL = 2
_DIR_CANCEL_BUY = 3
_DIR_CANCEL_SELL = 4
_DEPTH10_LEN = 10

_NULL_ORDER = BookOrder(
    side=OrderSide.NO_ORDER_SIDE, price=Price.from_str("0"), size=Quantity.from_str("0"), order_id=0
)


def _fmt(v: float) -> str:
    return f"{v:.15g}"


class XtL2FullDepthBook:
    """全档位订单簿（委托级追踪，不限深度）."""

    def __init__(self, instrument_id: InstrumentId) -> None:
        self._instrument_id = instrument_id
        self._bids: dict[float, float] = {}  # price → total_qty
        self._asks: dict[float, float] = {}
        # 委托追踪: entrustNo → {price, volume, side(1=BID/2=ASK)}
        self._order_map: dict[str, dict[str, Any]] = {}
        self._update_count: int = 0

    # ── 属性 ─────────────────────────────────────────────────────────

    @property
    def instrument_id(self) -> InstrumentId:
        return self._instrument_id

    @property
    def update_count(self) -> int:
        return self._update_count

    @property
    def order_count(self) -> int:
        return len(self._order_map)

    # ── 数据输入 ─────────────────────────────────────────────────────

    def apply_order(
        self,
        price: float,
        volume: float,
        direction: int,
        entrust_no: str = "",
    ) -> bool:
        """应用一条逐笔委托."""
        _is_cancel = direction in (_DIR_CANCEL_BUY, _DIR_CANCEL_SELL)
        if not _is_cancel and (not math.isfinite(price) or price <= 0.0):
            _record_invalid_guard(f"apply_order 非法价 {price!r}")
            return False

        if direction == _DIR_BUY:
            return self._add_order(self._bids, price, volume, entrust_no, 1)
        if direction == _DIR_SELL:
            return self._add_order(self._asks, price, volume, entrust_no, 2)
        if direction in (_DIR_CANCEL_BUY, _DIR_CANCEL_SELL):
            return self._cancel_order(entrust_no)
        return False

    def apply_exec(
        self,
        price: float,
        volume: float,
        buy_no: str = "",
        sell_no: str = "",
    ) -> bool:
        """应用一条逐笔成交，用 buyNo/sellNo 精准匹配委托."""
        if not math.isfinite(price) or price <= 0.0 or not math.isfinite(volume) or volume <= 0.0:
            _record_invalid_guard(f"apply_exec 非法价/量 {price!r}/{volume!r}")
            return False
        changed = False

        # 有委托号 → 精准减量
        if buy_no and self._reduce_order(self._bids, buy_no, volume):
            changed = True
        if sell_no and self._reduce_order(self._asks, sell_no, volume):
            changed = True

        # 没有委托号 → fallback 到试探性减档（旧行为）
        if not buy_no and not sell_no:
            if self._asks.get(price, 0.0) > 0.0:
                self._asks[price] -= volume
                if self._asks[price] <= 0.0:
                    del self._asks[price]
                self._update_count += 1
                changed = True
            if self._bids.get(price, 0.0) > 0.0:
                self._bids[price] -= volume
                if self._bids[price] <= 0.0:
                    del self._bids[price]
                self._update_count += 1
                changed = True

        return changed

    # ── 数据输出 ─────────────────────────────────────────────────────

    def get_bids(self) -> list[tuple[float, float]]:
        return sorted(self._bids.items(), key=lambda x: x[0], reverse=True)

    def get_asks(self) -> list[tuple[float, float]]:
        return sorted(self._asks.items(), key=lambda x: x[0])

    def get_bid_levels(self, n: int = _DEPTH10_LEN) -> list[BookOrder]:
        sorted_bids = self.get_bids()
        orders = []
        for p, v in sorted_bids[:n]:
            orders.append(
                BookOrder(
                    side=OrderSide.BUY,
                    price=Price.from_str(_fmt(p)),
                    size=Quantity.from_str(_fmt(v)),
                    order_id=0,
                )
            )
        while len(orders) < n:
            orders.append(_NULL_ORDER)
        return orders

    def get_ask_levels(self, n: int = _DEPTH10_LEN) -> list[BookOrder]:
        sorted_asks = self.get_asks()
        orders = []
        for p, v in sorted_asks[:n]:
            orders.append(
                BookOrder(
                    side=OrderSide.SELL,
                    price=Price.from_str(_fmt(p)),
                    size=Quantity.from_str(_fmt(v)),
                    order_id=0,
                )
            )
        while len(orders) < n:
            orders.append(_NULL_ORDER)
        return orders

    def to_order_book_depth10(
        self,
        ts_event: int = 0,
        ts_init: int = 0,
    ) -> OrderBookDepth | None:
        bids = self.get_bid_levels(_DEPTH10_LEN)
        asks = self.get_ask_levels(_DEPTH10_LEN)
        if not any(float(b.size) > 0 for b in bids) and not any(float(a.size) > 0 for a in asks):
            return None
        bid_counts = [0] * _DEPTH10_LEN
        ask_counts = [0] * _DEPTH10_LEN
        for i, b in enumerate(bids):
            if float(b.size) > 0:
                bid_counts[i] = 1
        for i, a in enumerate(asks):
            if float(a.size) > 0:
                ask_counts[i] = 1
        return OrderBookDepth(
            instrument_id=self._instrument_id,
            bids=bids,
            asks=asks,
            bid_counts=bid_counts,
            ask_counts=ask_counts,
            flags=0,
            sequence=0,
            ts_event=ts_event,
            ts_init=ts_init,
        )

    def get_full_depth(self) -> dict[str, list[tuple[float, float]]]:
        return {"bids": self.get_bids(), "asks": self.get_asks()}

    # ── 状态管理 ─────────────────────────────────────────────────────

    def reset(self) -> None:
        self._bids.clear()
        self._asks.clear()
        self._order_map.clear()
        self._update_count = 0

    # ── 内部: 委托级操作 ─────────────────────────────────────────────

    def _add_order(
        self,
        levels: dict[float, float],
        price: float,
        volume: float,
        entrust_no: str,
        side: int,
    ) -> bool:
        if not math.isfinite(volume) or volume <= 0.0:
            _record_invalid_guard(f"_add_order 非法量 {volume!r}")
            return False
        if entrust_no and entrust_no in self._order_map:
            # 重复委托号（SDK 重放/跨批交织）→ 仅更新 order_map 中的量，
            # 不再累加到 levels（防 bids/asks 与 order_map 不对称）
            existing = self._order_map[entrust_no]
            existing["volume"] = max(existing["volume"], volume)
            self._update_count += 1
            return True
        levels[price] = levels.get(price, 0.0) + volume
        self._update_count += 1
        if entrust_no:
            self._order_map[entrust_no] = {"price": price, "volume": volume, "side": side}
        return True

    def _cancel_order(self, entrust_no: str) -> bool:
        """按委托号撤单: 从 order_map 中查 → 扣减对应价格档位的量 → 清理."""
        if not entrust_no:
            return False
        entry = self._order_map.pop(entrust_no, None)
        if entry is None:
            return False
        price = entry["price"]
        vol = entry["volume"]
        side = entry["side"]
        levels = self._bids if side == 1 else self._asks
        current = levels.get(price, 0.0)
        new_vol = current - vol
        if new_vol <= 0.0:
            levels.pop(price, None)
        else:
            levels[price] = new_vol
        self._update_count += 1
        return True

    def _reduce_order(
        self,
        levels: dict[float, float],
        entrust_no: str,
        trade_vol: float,
    ) -> bool:
        """成交按委托号减量: 从订单追踪中扣减 → 剩余量更新档位."""
        entry = self._order_map.get(entrust_no)
        if entry is None:
            # 委托不在 order_map 中（可能已被撤或从未注册）
            # fallback: 不做操作，不像旧版那样暴力试探
            return False
        price = entry["price"]
        remaining = entry["volume"] - trade_vol
        if remaining <= 0.0:
            del self._order_map[entrust_no]
        else:
            entry["volume"] = remaining
        # 更新价格档位
        current = levels.get(price, 0.0)
        new_vol = current - trade_vol
        if new_vol <= 0.0:
            levels.pop(price, None)
        else:
            levels[price] = new_vol
        self._update_count += 1
        return True
