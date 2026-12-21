"""xtquant L2 逐笔委托 → NT OrderBookDelta 实时维护器.

基于 l2order 逐笔委托流维护买卖档位状态，产出 NT ``OrderBookDelta`` / ``OrderBookDeltas``
事件。l2transaction（TradeTick）不直接操作订单簿（无法可靠推导成交方向），
仅作独立事件推送。

设计约束
--------
- 无基准快照初始化：从零累积档位。早期档位不完整是已知局限（等 xsdk 支持 ``get_l2_quote``
  后可补充冷启动快照）。
- 深交所撤单混在 l2transaction (tradeFlag=3)，本模块仅消费 l2order 的
  entrustDirection=3/4 撤买/撤卖；深交所撤单需下游补充处理。
- 档位状态权威为 NT ``OrderBook``（L2_MBP）；自研只留逐笔委托 → 价档累加。
- 快照对外截断 10 档（对齐 NT OrderBookDepth10 契约）。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import logging
import math

if TYPE_CHECKING:  # 仅供 mypy 解析类型注解（1.231 类型桩名）
    from nautilus_trader.model import OrderBook
    from nautilus_trader.model import BookOrder, OrderBookDelta, OrderBookDeltas
    from nautilus_trader.model import BookAction, BookType, OrderSide, RecordFlag
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price, Quantity
else:  # 运行时：rc7/1.231 双栈动态解析
    from ._nt_compat import (
        BookAction,
        BookOrder,
        BookType,
        InstrumentId,
        OrderBook,
        OrderBookDelta,
        OrderBookDeltas,
        OrderSide,
        Price,
        Quantity,
        RecordFlag,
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
        logger.warning("xtdata 逐笔委托簿脏数据拒收 #%d: %s", _invalid_guard_count, reason)


# 逐笔委托方向常量（xtdata l2order entrustDirection 字段语义）
_ENTRUST_DIR_BUY = 1  # 委买
_ENTRUST_DIR_SELL = 2  # 委卖
_ENTRUST_DIR_CANCEL_BUY = 3  # 撤买（仅上交所）
_ENTRUST_DIR_CANCEL_SELL = 4  # 撤卖（仅上交所）

# OrderBookDelta 批处理：最多攒 MAX_BATCH_DELTAS 条或 MAX_BATCH_AGE_MS 毫秒后统一 Flush
_MAX_BATCH_DELTAS = 200
_MAX_BATCH_AGE_NS = 100_000_000  # 100ms

# 档位数量上限（对齐 NT OrderBookDepth10.DEPTH10_LEN = 10）
_MAX_LEVELS = 10


def _format_px(price: float) -> str:
    """浮点价格 → NT ``Price.from_str`` 合法字符串（与 xtdata_converter 同格式）."""
    return f"{price:.15g}" if price > 0.0 else "0.0"


def _make_level_price(price: float) -> Price:
    return Price.from_str(_format_px(price))


def _make_level_qty(volume: float) -> Quantity:
    return Quantity.from_str(_format_px(volume))


class XtL2OrderBookTracker:
    """消费 l2order 逐笔委托流，维护十档买卖盘，产出 ``OrderBookDelta`` 事件.

    用法::

        tracker = XtL2OrderBookTracker(instrument_id)
        tracker.apply_order(price=10.5, volume=1000, direction=1, order_id=1)
        deltas = tracker.flush_deltas()
        for d in deltas:
            data_client._safe_handle_data(d)

    也可一次取单条增量::

        delta = tracker.apply_order_single(price=10.5, volume=1000, direction=1, order_id=1)
        if delta is not None:
            data_client._safe_handle_data(delta)
    """

    def __init__(self, instrument_id: InstrumentId) -> None:
        self._instrument_id = instrument_id
        # 档位状态权威 = NT OrderBook（L2_MBP）。自研只留「逐笔委托 → 价档累加」。
        self._book = OrderBook(instrument_id, BookType.L2_MBP)
        self._seq: int = 0
        # 待 flush 的 delta 缓冲
        self._pending_deltas: list[OrderBookDelta] = []
        self._flush_deadline_ns: int = 0

    # ── 公开接口 ──────────────────────────────────────────────────────

    @property
    def instrument_id(self) -> InstrumentId:
        return self._instrument_id

    def apply_order(
        self,
        price: float,
        volume: float,
        direction: int,
        order_id: int = 0,
        ts_event: int = 0,
    ) -> None:
        """应用一条逐笔委托，产出 delta 放入内部缓冲区."""
        delta = self._apply_order_inner(price, volume, direction, order_id, ts_event)
        if delta is not None:
            self._pending_deltas.append(delta)

    def apply_order_single(
        self,
        price: float,
        volume: float,
        direction: int,
        order_id: int = 0,
        ts_event: int = 0,
    ) -> OrderBookDelta | None:
        """应用一条逐笔委托，直接返回单条 delta（不经过缓冲区）."""
        return self._apply_order_inner(price, volume, direction, order_id, ts_event)

    def should_flush(self, ts_now_ns: int) -> bool:
        """判断是否应因超时或攒满而 flush."""
        return len(self._pending_deltas) >= _MAX_BATCH_DELTAS or bool(
            self._flush_deadline_ns and ts_now_ns >= self._flush_deadline_ns
        )

    def flush_deltas(self, ts_init: int = 0) -> list[OrderBookDeltas]:
        """返回等待中的 ``OrderBookDeltas`` 批次并清空缓冲区."""
        if not self._pending_deltas:
            return []
        deltas = list(self._pending_deltas)
        self._pending_deltas.clear()
        self._flush_deadline_ns = 0
        if len(deltas) == 1:
            return [OrderBookDeltas(instrument_id=self._instrument_id, deltas=deltas)]
        # F_LAST 置在最后一条
        last = deltas[-1]
        deltas[-1] = OrderBookDelta(
            instrument_id=last.instrument_id,
            action=last.action,
            order=last.order,
            flags=RecordFlag.F_LAST.value,
            sequence=last.sequence,
            ts_event=last.ts_event,
            ts_init=last.ts_init,
        )
        return [OrderBookDeltas(instrument_id=self._instrument_id, deltas=deltas)]

    def get_top_n_snapshot(self, n: int = _MAX_LEVELS) -> tuple[list[BookOrder], list[BookOrder]]:
        """返回前 N 档 bids/asks 的快照（用于基准初始化或导出）.

        对外仍截断到 ``_MAX_LEVELS``（对齐 NT OrderBookDepth10 与旧自研档位上限）。
        NT OrderBook 可持有更深档位，快照不向外泄漏第 11 档。
        """
        n = min(max(int(n), 0), _MAX_LEVELS)
        bids = []
        asks = []
        for lvl in self._book.bids()[:n]:
            bids.append(
                BookOrder(
                    side=OrderSide.BUY,
                    price=lvl.price,
                    size=_make_level_qty(float(lvl.size())),
                    order_id=0,
                )
            )
        for lvl in self._book.asks()[:n]:
            asks.append(
                BookOrder(
                    side=OrderSide.SELL,
                    price=lvl.price,
                    size=_make_level_qty(float(lvl.size())),
                    order_id=0,
                )
            )
        return bids, asks

    def reset(self) -> None:
        """清空所有状态（用于标的切换或重连重置）."""
        self._book.reset()
        self._seq = 0
        self._pending_deltas.clear()
        self._flush_deadline_ns = 0

    # ── 内部方法 ──────────────────────────────────────────────────────

    def _apply_order_inner(
        self,
        price: float,
        volume: float,
        direction: int,
        order_id: int,
        ts_event: int,
    ) -> OrderBookDelta | None:
        _is_cancel = direction in (_ENTRUST_DIR_CANCEL_BUY, _ENTRUST_DIR_CANCEL_SELL)
        if not _is_cancel and (not math.isfinite(price) or price <= 0.0):
            _record_invalid_guard(f"_apply_order_inner 非法价 {price!r}")
            return None
        if direction == _ENTRUST_DIR_BUY:
            if not math.isfinite(volume) or volume <= 0.0:
                _record_invalid_guard(f"_apply_order_inner 非法量 {volume!r}")
                return None
            return self._add_to_side(OrderSide.BUY, price, volume, order_id, ts_event)
        if direction == _ENTRUST_DIR_SELL:
            if not math.isfinite(volume) or volume <= 0.0:
                _record_invalid_guard(f"_apply_order_inner 非法量 {volume!r}")
                return None
            return self._add_to_side(OrderSide.SELL, price, volume, order_id, ts_event)
        if direction == _ENTRUST_DIR_CANCEL_BUY:
            return self._remove_from_side(OrderSide.BUY, price, order_id, ts_event)
        if direction == _ENTRUST_DIR_CANCEL_SELL:
            return self._remove_from_side(OrderSide.SELL, price, order_id, ts_event)
        return None

    def _level_qty(self, side: OrderSide, price: float) -> float:
        """从 NT OrderBook 读某价档当前量；无档返回 0。"""
        px = _make_level_price(price)
        levels = self._book.bids() if side == OrderSide.BUY else self._book.asks()
        for lvl in levels:
            if lvl.price == px:
                return float(lvl.size())
        return 0.0

    def _add_to_side(
        self,
        side: OrderSide,
        price: float,
        volume: float,
        order_id: int,
        ts_event: int,
    ) -> OrderBookDelta | None:
        old = self._level_qty(side, price)
        new_vol = old + volume
        self._seq += 1
        action = BookAction.UPDATE if old > 0.0 else BookAction.ADD
        delta = self._make_delta(side, price, new_vol, action, order_id, ts_event)
        self._book.apply_delta(delta)
        return delta

    def _remove_from_side(
        self,
        side: OrderSide,
        price: float,
        order_id: int,
        ts_event: int,
    ) -> OrderBookDelta | None:
        old = self._level_qty(side, price)
        if old <= 0.0:
            return None  # 无此档位，忽略
        # 撤单消息不含委买/委卖数量，保守处理：直接删除该档
        self._seq += 1
        delta = self._make_delta(side, price, 0.0, BookAction.DELETE, order_id, ts_event)
        self._book.apply_delta(delta)
        return delta

    def _make_delta(
        self,
        side: OrderSide,
        price: float,
        volume: float,
        action: BookAction,
        order_id: int,
        ts_event: int,
    ) -> OrderBookDelta:
        sz = max(volume, 0.0)
        return OrderBookDelta(
            instrument_id=self._instrument_id,
            action=action,
            order=BookOrder(
                side=side,
                price=_make_level_price(price),
                size=_make_level_qty(sz),
                order_id=order_id,
            ),
            flags=0,
            sequence=self._seq,
            ts_event=ts_event,
            ts_init=ts_event,  # 与 data_client 的 ts_init 对齐
        )
