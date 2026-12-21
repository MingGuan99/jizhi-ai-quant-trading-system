"""条件单耐久账本（L1）—— SQLite `conditional_orders` 的唯一写入面.

建设权威：``docs/条件单彻底收敛_完整建设SPEC_20260825.md``。
NT ``Order.status`` 只做 L2；本模块不复制订单 FSM。
"""

from __future__ import annotations

import copy
import logging
import threading
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.errors import PersistenceError

logger = logging.getLogger(__name__)

TYPE_OCO = "OCO"
TYPE_BRACKET = "BRACKET"
TYPE_SIMPLE_PRICE = "SIMPLE_PRICE"
TYPE_TRAILING_STOP = "TRAILING_STOP"
TYPE_TIME_AT = "TIME_AT"

LEDGER_TYPES = frozenset(
    {TYPE_OCO, TYPE_BRACKET, TYPE_SIMPLE_PRICE, TYPE_TRAILING_STOP, TYPE_TIME_AT}
)
NT_TYPES = frozenset({TYPE_OCO, TYPE_BRACKET, TYPE_SIMPLE_PRICE})
TRIGGER_TYPES = frozenset({TYPE_TRAILING_STOP, TYPE_TIME_AT})

STATUS_PENDING_PERSIST = "PENDING_PERSIST"
STATUS_ARMED = "ARMED"
STATUS_LIVE = "LIVE"
STATUS_TERMINAL = "TERMINAL"
STATUS_ORPHAN = "ORPHAN"

LEDGER_VISIBLE = frozenset({STATUS_PENDING_PERSIST, STATUS_ARMED, STATUS_LIVE, STATUS_ORPHAN})
LEDGER_STATUSES = frozenset({*LEDGER_VISIBLE, STATUS_TERMINAL})
# 与 ConditionalOrderRepo.load_active 对齐：旧引擎运行时枚举仍须被恢复扫到。
_LEGACY_VISIBLE = frozenset({"ACTIVE", "TRAILING", "TRIGGERING", "CANCELLING", "PARTIAL_FAILED"})

# 旧引擎历史 type / status，恢复时兼容，新写入只用上表闭集。
_LEGACY_SIMPLE = "SIMPLE"
_PRICE_TRIGGERS = frozenset({"PRICE_ABOVE", "PRICE_BELOW"})


class LedgerFlushError(PersistenceError):
    """账本同步 flush 失败（创建/撤/改/恢复必须 fail-closed）."""


class LedgerError(PersistenceError):
    """账本契约错误（缺字段 / 非法 type）."""


def _jsonable(obj: Any) -> Any:
    """去掉 MagicMock / 锁等不可落盘对象，避免 deepcopy / SQLite JSON 炸掉."""
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, list):
        return [_jsonable(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    return None


def normalize_type(raw_type: str | None, payload: dict[str, Any] | None = None) -> str | None:
    """把历史 type 折成闭集；拆不了返回 None（调用方标 ORPHAN）."""
    if raw_type in LEDGER_TYPES:
        return raw_type
    if raw_type == _LEGACY_SIMPLE:
        trigger = ""
        if payload:
            trigger = str(
                payload.get("trigger_type") or payload.get("spec", {}).get("trigger_type") or ""
            )
        if trigger == "TIME_AT":
            return TYPE_TIME_AT
        if trigger in _PRICE_TRIGGERS:
            return TYPE_SIMPLE_PRICE
        return None
    return None


def now_ts() -> int:
    return int(clock.wall_sec())


def build_record(
    *,
    cond_id: str,
    cond_type: str,
    ledger_status: str,
    instrument_id: str,
    spec: dict[str, Any],
    leg_coids: list[str] | None = None,
    pending_legs: list[dict[str, Any]] | None = None,
    notes: str = "",
    created_ts: int | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """构造写入 `conditional_orders` 的完整行（列字段 + payload 同 dict）."""
    if cond_type not in LEDGER_TYPES:
        raise LedgerError(f"非法条件单 type={cond_type!r}")
    if ledger_status not in LEDGER_STATUSES:
        raise LedgerError(f"非法 ledger_status={ledger_status!r}")
    ts = now_ts()
    record: dict[str, Any] = {
        "id": cond_id,
        "type": cond_type,
        "status": ledger_status,
        "ledger_status": ledger_status,
        "symbol": instrument_id,
        "instrument_id": instrument_id,
        "leg_coids": list(leg_coids or []),
        "pending_legs": list(pending_legs or []),
        "notes": notes,
        "created_ts": created_ts if created_ts is not None else ts,
        "created_at_ns": created_ts * 1_000_000_000 if created_ts is not None else clock.wall_ns(),
        "updated_ts": ts,
        "spec": copy.deepcopy(spec),
    }
    if extra:
        record.update(extra)
    return record


class MemoryLedger:
    """进程内账本（单测替身）。语义对齐 ConditionalLedger，不碰 SQLite."""

    def __init__(self) -> None:
        self._rows: dict[str, dict[str, Any]] = {}
        self._lock = threading.RLock()
        self.fail_flush = False

    def persist_sync(self, record: dict[str, Any]) -> None:
        if self.fail_flush:
            raise LedgerFlushError("injected flush failure")
        rec = copy.deepcopy(_jsonable(record))
        rec.setdefault("ledger_status", rec.get("status", STATUS_PENDING_PERSIST))
        rec["status"] = rec["ledger_status"]
        rec["updated_ts"] = now_ts()
        with self._lock:
            if not self._rows.get(str(rec["id"]), {}).get("corporate_action_invalidated"):
                self._rows[str(rec["id"])] = rec

    def compare_and_upsert(self, expected: dict[str, Any], record: dict[str, Any]) -> bool:
        with self._lock:
            current = self._rows.get(str(expected["id"]))
            if current != expected or current.get("corporate_action_invalidated"):
                return False
            self.persist_sync(record)
            return True

    def persist_batch(self, record: dict[str, Any]) -> None:
        self.persist_sync(record)

    def flush(self) -> None:
        if self.fail_flush:
            raise LedgerFlushError("injected flush failure")

    def load_by_id(self, cond_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._rows.get(cond_id)
            return copy.deepcopy(row) if row is not None else None

    def load_active(self, collect_corrupt: list[str] | None = None) -> list[dict[str, Any]]:
        # BS-E04：内存账本无损坏面，签名与 ConditionalLedger 对齐（幂等忽略参数）
        del collect_corrupt
        with self._lock:
            return [
                copy.deepcopy(r)
                for r in self._rows.values()
                if r.get("ledger_status", r.get("status")) in LEDGER_VISIBLE | _LEGACY_VISIBLE
            ]

    def load_all(self) -> list[dict[str, Any]]:
        with self._lock:
            return [copy.deepcopy(r) for r in self._rows.values()]


class ConditionalLedger:
    """SQLite 条件单账本。沿用 `conditional_orders`，不新建第二张表."""

    def persist_sync(self, record: dict[str, Any]) -> None:
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        rec = _jsonable(dict(record))
        rec.setdefault("ledger_status", rec.get("status", STATUS_PENDING_PERSIST))
        rec["status"] = rec["ledger_status"]
        rec["updated_ts"] = now_ts()
        rec.setdefault("symbol", rec.get("instrument_id", ""))
        try:
            ConditionalOrderRepo.upsert_sync(rec)
        except LedgerFlushError:
            raise
        except Exception as e:
            raise LedgerFlushError(str(e)) from e

    def compare_and_upsert(self, expected: dict[str, Any], record: dict[str, Any]) -> bool:
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        rec = _jsonable(dict(record))
        rec["status"] = rec.get("ledger_status", rec.get("status"))
        rec["updated_ts"] = now_ts()
        try:
            return ConditionalOrderRepo.compare_and_upsert(expected, rec)
        except Exception as exc:
            raise LedgerFlushError(str(exc)) from exc

    def persist_batch(self, record: dict[str, Any]) -> None:
        """trailing 价格移动可走 20ms 批量；读/撤/恢复前必须 flush."""
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        rec = dict(record)
        rec.setdefault("ledger_status", rec.get("status", STATUS_ARMED))
        rec["status"] = rec["ledger_status"]
        rec["updated_ts"] = now_ts()
        rec.setdefault("symbol", rec.get("instrument_id", ""))
        ConditionalOrderRepo.upsert(rec)

    def flush(self) -> None:

        try:
            from my_trader_pkg.engine.persistence import _get_batch_writer

            _get_batch_writer().flush_pending_strict()
        except Exception as e:
            raise LedgerFlushError(str(e)) from e

    def load_by_id(self, cond_id: str) -> dict[str, Any] | None:
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        row = ConditionalOrderRepo.load_by_id(cond_id)
        if row is None:
            return None
        row.setdefault("ledger_status", row.get("status", STATUS_ARMED))
        return row

    def load_active(self, collect_corrupt: list[str] | None = None) -> list[dict[str, Any]]:
        """BS-E04（业务状态专项 20260928 追补）：collect_corrupt 透传 repo，
        损坏行 id 显式上浮（恢复侧据此不闭合，不再静默出恢复范围）。"""
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        rows = ConditionalOrderRepo.load_active(collect_corrupt=collect_corrupt)
        out: list[dict[str, Any]] = []
        for row in rows:
            row.setdefault("ledger_status", row.get("status", STATUS_ARMED))
            out.append(row)
        return out

    def load_all(self) -> list[dict[str, Any]]:
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        return ConditionalOrderRepo.load_all()
