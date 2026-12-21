"""paper唯一缓存订单观察器；journal、费税和恢复过滤仍由既有权威注入。"""

from __future__ import annotations

import datetime as _dt
from typing import Any


class PaperCacheJournalBinding:
    """同一节点loop上有界读取原生订单缓存；不订阅typed订单的普通消息主题。

    clean仅证明当前缓存已消费。调用者必须先排空执行，再在缓存清空前flush。
    持久化失败不推进游标，失败会话始终保留降级证据。
    """

    def __init__(
        self,
        cache: Any,
        journal: Any,
        trade_date: _dt.date,
        *,
        fees: tuple[float, float, float],
        fee_fn: Any,
        reconciliation_filter: Any,
        mark_degraded: Any,
    ) -> None:
        from collections import deque

        self.cache = cache
        self.journal = journal
        self.trade_date = trade_date
        self._fees = fees
        self._fee_fn = fee_fn
        self._reconciliation_filter = reconciliation_filter
        self._mark_degraded = mark_degraded
        self._pending: Any = deque()
        self._cursor: dict[str, int] = {}
        self._completed: dict[str, tuple[int, str]] = {}
        self._failed = False
        self._observers: list[Any] = []
        self._participation_scope = self.journal.get_participation()
        if self._participation_scope is None:
            raise RuntimeError("PARTICIPATION_UNKNOWN: journal尚未登记真实参与所")
        self.journal.reload_from_db(trade_date=trade_date.isoformat())
        if self.journal.persistence_error():
            self._mark_degraded("启动journal恢复失败", trade_id="")
            raise RuntimeError("Sandbox journal恢复未确认")

    def add_order_observer(self, callback: Any) -> None:
        """注册同源订单观察者；须幂等，异常保留进度并阻止clean。"""
        if not callable(callback):
            raise TypeError("订单观察者必须可调用")
        self._observers.append(callback)

    @property
    def failed(self) -> bool:
        return self._failed

    @property
    def participation_scope(self) -> dict[str, Any]:
        """同一SQLite权威的已验证只读快照；返回副本避免消费者改写。"""
        import copy

        return copy.deepcopy(self._participation_scope)

    @property
    def participation_validated(self) -> bool:
        return self._participation_scope is not None

    @staticmethod
    def _signature(order: Any) -> tuple[int, str]:
        return int(order.event_count), str(order.status)

    @property
    def clean(self) -> bool:
        if self._failed or self._pending:
            return False
        orders = self.cache.orders()
        present = {str(order.client_order_id) for order in orders}
        if self._cursor.keys() - present or self._completed.keys() - present:
            return False
        return all(
            self._completed.get(str(order.client_order_id)) == self._signature(order)
            for order in orders
        )

    def _record_fill(self, event: Any, order: Any) -> None:
        from nautilus_trader.model import InstrumentId
        from my_trader_pkg.common.tz_utils import CN_TZ

        if self._reconciliation_filter(event, self.cache):
            return
        if (
            _dt.datetime.fromtimestamp(int(event.ts_event) // 1_000_000_000, CN_TZ).date()
            != self.trade_date
        ):
            return
        venue = str(InstrumentId.from_str(str(event.instrument_id)).venue)
        if venue not in self._participation_scope["declared_venues"]:
            raise ValueError("PARTICIPATION_UNKNOWN: 成交所未登记")
        qty = event.last_qty.as_decimal()
        px = event.last_px.as_decimal()
        if not qty.is_finite() or not px.is_finite() or qty <= 0 or px <= 0:
            raise ValueError("Sandbox成交价量必须有限且大于零")
        if str(event.currency) != "CNY":
            raise ValueError("A股paper journal仅接受CNY，不隐式换币")
        if not event.trade_id or event.trade_id not in order.trade_ids:
            raise ValueError("Sandbox成交尚未由原生缓存确认trade_id")
        fee = self._fee_fn(qty * px, event.is_sell, self._fees)
        if not fee.is_finite() or fee < 0:
            raise ValueError("Sandbox估算总费税非法")
        if (
            self.journal.record_trade(
                instrument_id=str(event.instrument_id),
                side=str(event.order_side.name),
                price=float(px),
                quantity=float(qty),
                commission=float(fee),
                trade_id=str(event.trade_id),
                order_id=str(event.client_order_id),
                ts_event=int(event.ts_event),
            )
            is not True
        ):
            raise RuntimeError("Sandbox journal成交未持久化")
        persist_error = self.journal.persistence_error()
        if persist_error:
            raise RuntimeError(persist_error)

    def poll(self, limit: int = 100) -> dict[str, Any]:
        if limit <= 0:
            raise ValueError("poll limit必须大于零")
        try:
            return self._poll(limit)
        except Exception as exc:
            self._failed = True
            self._mark_degraded(exc, trade_id="")
            return {"clean": False, "processed": 0, "pending": len(self._pending), "errors": 1}

    def _poll(self, limit: int) -> dict[str, Any]:
        from nautilus_trader.model import OrderFilled

        if limit <= 0:
            raise ValueError("poll limit必须大于零")
        if not self._pending:
            orders = self.cache.orders()
            present = {str(order.client_order_id) for order in orders}
            if self._cursor.keys() - present or self._completed.keys() - present:
                self._failed = True
                self._mark_degraded("订单缓存已清空，无法证明停机补尾", trade_id="")
                return {"clean": False, "processed": 0, "pending": 0, "errors": 1}
            self._pending.extend(order.client_order_id for order in orders)
        processed = 0
        errors = 0
        while self._pending and processed < limit:
            coid = self._pending[0]
            order = self.cache.order(coid)
            if order is None:
                self._failed = True
                errors += 1
                self._mark_degraded("待消费订单已从缓存消失", trade_id="")
                break
            key = str(coid)
            signature = self._signature(order)
            if self._completed.get(key) == signature:
                self._pending.popleft()
                processed += 1
                continue
            events = order.events()
            event: Any = None
            cursor = self._cursor.get(key, 0)
            if cursor > len(events):
                self._failed = True
                errors += 1
                self._mark_degraded("订单事件缓存发生回退", trade_id="")
                break
            try:
                while cursor < len(events) and processed < limit:
                    event = events[cursor]
                    if isinstance(event, OrderFilled):
                        self._record_fill(event, order)
                    cursor += 1
                    self._cursor[key] = cursor
                    processed += 1
                if cursor == len(events):
                    if (
                        self.journal.record_order_status(
                            order_id=key,
                            status=str(order.status),
                            instrument_id=str(order.instrument_id),
                            side=str(order.side.name),
                            order_qty=float(order.quantity.as_decimal()),
                        )
                        is not True
                    ):
                        raise RuntimeError("Sandbox journal订单状态未持久化")
                    persist_error = self.journal.persistence_error()
                    if persist_error:
                        raise RuntimeError(persist_error)
                    for observer in self._observers:
                        observer(order)
                    self._completed[key] = signature
                    self._pending.popleft()
                    if not events:
                        processed += 1
            except Exception as exc:
                self._failed = True
                errors += 1
                self._mark_degraded(exc, trade_id=str(getattr(event, "trade_id", "")))
                break
        return {
            "clean": self.clean,
            "processed": processed,
            "pending": len(self._pending),
            "errors": errors,
        }

    def flush(self, limit: int = 100, max_rounds: int = 100) -> dict[str, Any]:
        if max_rounds <= 0:
            raise ValueError("flush max_rounds必须大于零")
        result: dict[str, Any] = {"clean": False, "processed": 0, "pending": 0, "errors": 0}
        for _ in range(max_rounds):
            result = self.poll(limit)
            if result["clean"] or result["errors"]:
                break
        return result
