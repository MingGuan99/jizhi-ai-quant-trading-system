"""券商直发便捷单的委托/成交展示投影（只读展示面）。

背景（2026-12-14 现场）：
    网页「平仓」走 ``submit_limit_order`` 便捷链，直接调券商 ``order_stock``，
    刻意不经 NT Strategy ``submit_order``（见 ``xttrader_convenience`` 类注释），
    因此 NT cache 中不存在该订单。柜台回报经 BigQMT 事件泵映射成旧 SDK 兼容
    回调后，``generate_order_accepted/filled`` 因 NT 无此订单而被执行引擎丢弃，
    网页「委托 / 成交」页因此为空；但柜台事实（事件流、查询结果）完整。

    本模块只做**券商事实的展示投影**：以 ``client_order_id`` 为稳定主键，
    把 ``XTCONV-`` 前缀的便捷单（网页平仓 / 反手 / 算法子单等）按柜台委托和
    成交事件聚合成前端 wire 订单行，经 ``EventBridge.publish_order_event``
    推给 Web，并可供快照读取。投影不参与风控、持仓、对账或任何交易决策，
    不冒充 NT 订单状态机（NT cache 仍是 NT 订单的唯一权威）。
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from datetime import datetime
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import CN_TZ

#: 只投影便捷链占位单；NT 订单（``O-`` 前缀）必须继续走 NT 事件链，避免双发。
CONVENIENCE_COID_PREFIX = "XTCONV-"

#: 有界投影行数，防长跑内存增长；只影响展示历史，不影响任何交易事实。
MAX_PROJECTED_ROWS = 500

_STATUS_MAP = {
    "UNREPORTED": "SUBMITTED",
    "WAIT_REPORTING": "SUBMITTED",
    "SUBMITTING": "SUBMITTED",
    "REPORTED": "ACCEPTED",
    "ACCEPTED": "ACCEPTED",
    "REPORTED_CANCEL": "ACCEPTED",
    "PART_SUCCEEDED": "PARTIALLY_FILLED",
    "PART_FILLED": "PARTIALLY_FILLED",
    "PARTIALLY_FILLED": "PARTIALLY_FILLED",
    "SUCCEEDED": "FILLED",
    "FILLED": "FILLED",
    "PART_CANCELED": "CANCELED",
    "PART_SUCC_CANCEL": "CANCELED",
    "CANCELED": "CANCELED",
    "CANCELLED": "CANCELED",
    "REJECTED": "REJECTED",
    "JUNK": "REJECTED",
}

_STATUS_RANK = {
    "SUBMITTED": 0,
    "ACCEPTED": 1,
    "PARTIALLY_FILLED": 2,
    "CANCELED": 3,
    "FILLED": 4,
    "REJECTED": 5,
}


def _coid(value: Any) -> str:
    return str(value or "").strip()


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(number, 0)


def _safe_float(value: Any) -> float | None:
    number: float | None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = None
    if number is None:
        return None
    return number if number > 0 else None


def _status(value: Any, fallback: str) -> str:
    token = str(value or "").strip().upper()
    return _STATUS_MAP.get(token, fallback)


def _order_type(value: Any) -> str:
    """把柜台报价/委托类型归一为网页既有四类；未知返回空串，不伪装 LIMIT。"""
    token = str(value or "").strip().upper()
    if not token:
        return ""
    if token in {"LIMIT", "FIX_PRICE", "11", "1101"}:
        return "LIMIT"
    if token in {
        "MARKET",
        "BEST5",
        "LATEST_PRICE",
        "5",
        "6",
        "7",
        "8",
        "9",
        "10",
        "12",
        "42",
        "43",
        "44",
        "45",
        "46",
        "47",
        "48",
        "1102",
        "1103",
    } or token.startswith(("MARKET_", "MARKET", "BEST")):
        return "MARKET"
    if token in {"STOP_LOSS", "STOPLOSS", "STOP_LOSS_MARKET"}:
        return "STOP_LOSS"
    if token in {"STOP_PROFIT", "TAKEPROFIT", "TAKE_PROFIT"}:
        return "STOP_PROFIT"
    return ""


def _now_ns() -> int:
    """当前本地时钟（测试可替换）；用于判断投影所属的北京时间自然日。"""
    return time.time_ns()


def _cn_day_key(now_ns: int | None = None) -> str:
    stamp = _now_ns() if now_ns is None else now_ns
    return datetime.fromtimestamp(stamp / 1_000_000_000, tz=CN_TZ).date().isoformat()


def is_current_cn_day(ts_ns: int | None) -> bool:
    """显式时间戳是否落在当前北京时间自然日（投影迟到旧事件过滤用）。"""
    return bool(ts_ns and ts_ns > 0 and _cn_day_key(int(ts_ns)) == _cn_day_key())


def _advance_status(current: str, incoming: str) -> str:
    """展示态只进不退：终态不被旧快照/乱序事件回退。"""
    if incoming not in _STATUS_RANK:
        return current
    if current in {"FILLED", "CANCELED", "REJECTED"}:
        return current
    if current not in _STATUS_RANK:
        return incoming
    return incoming if _STATUS_RANK[incoming] >= _STATUS_RANK[current] else current


class BrokerOrderProjection:
    """便捷单展示投影：线程安全、有界、可重复应用同一柜台事件。"""

    def __init__(self, max_rows: int = MAX_PROJECTED_ROWS) -> None:
        self._rows: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._seen_trades: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._publish: Callable[[dict[str, Any]], None] | None = None
        self._lock = threading.Lock()
        self._max_rows = max(1, int(max_rows))
        self._day_key = _cn_day_key()
        self._rollover_count = 0

    def _rollover_if_needed_locked(self) -> None:
        """展示投影只服务当前北京时间自然日；跨日清空，避免昨日行冒充今日委托。"""
        day_key = _cn_day_key()
        if day_key == self._day_key:
            return
        self._rows.clear()
        self._seen_trades.clear()
        self._day_key = day_key
        self._rollover_count += 1

    def _is_stale_event_locked(self, ts_ns: int | None) -> bool:
        """实例跨日清空后，迟到的旧交易日事件不得重新注回今日投影。"""
        if self._rollover_count <= 0:
            return False
        if not ts_ns or int(ts_ns) <= 0:
            # 跨日后无法证明是今日的事件（缺柜台时间）按陈旧处理，不能用本机
            # now 把旧日委托/成交重新注回今日展示。
            return True
        return _cn_day_key(int(ts_ns)) != self._day_key

    def set_publisher(self, publish: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._publish = publish

    def rows(self) -> list[dict[str, Any]]:
        with self._lock:
            self._rollover_if_needed_locked()
            rows = [dict(row) for row in self._rows.values()]
        rows.sort(key=lambda row: int(row.get("timestamp_ns", 0)), reverse=True)
        return rows

    def seed_submission(
        self,
        *,
        client_order_id: Any,
        instrument_id: str,
        side: str,
        quantity: Any,
        price: Any,
        account_id: str,
        strategy_id: str,
        ts_ns: int | None = None,
        order_type: Any = "LIMIT",
    ) -> None:
        """提交成功后写入首行；同一 coid 已有柜台事件时不回退已聚合成交量。"""
        key = _coid(client_order_id)
        if not key.startswith(CONVENIENCE_COID_PREFIX):
            return
        with self._lock:
            self._rollover_if_needed_locked()
            if self._is_stale_event_locked(ts_ns):
                return
            row = self._rows.get(key)
            if row is None:
                row = self._new_row(
                    key,
                    instrument_id,
                    side,
                    account_id,
                    strategy_id,
                    ts_ns,
                    order_type=order_type,
                )
                self._rows[key] = row
            elif not row.get("order_type"):
                row["order_type"] = _order_type(order_type)
            row["quantity"] = max(_safe_int(quantity), int(row["filled_quantity"]))
            row["price"] = _safe_float(price) or row.get("price")
            if instrument_id:
                row["instrument_id"] = instrument_id
            if side:
                row["side"] = side
            self._touch(key, row, ts_ns)
            snapshot = self._publish_locked(key)
        self._emit(snapshot)

    def apply_order(
        self,
        *,
        client_order_id: Any,
        instrument_id: str,
        side: str,
        quantity: Any,
        price: Any,
        status: Any,
        account_id: str,
        strategy_id: str = "broker-direct",
        ts_ns: int | None = None,
        order_type: Any = None,
    ) -> None:
        """应用柜台委托回报；事件可早于提交响应（现场时序），必须能独立建行。"""
        key = _coid(client_order_id)
        if not key.startswith(CONVENIENCE_COID_PREFIX):
            return
        with self._lock:
            self._rollover_if_needed_locked()
            if self._is_stale_event_locked(ts_ns):
                return
            row = self._rows.get(key)
            if row is None:
                row = self._new_row(
                    key,
                    instrument_id,
                    side,
                    account_id,
                    strategy_id,
                    ts_ns,
                    order_type=order_type,
                )
                self._rows[key] = row
            normalized_type = _order_type(order_type)
            if normalized_type:
                row["order_type"] = normalized_type
            if instrument_id:
                row["instrument_id"] = instrument_id
            if side:
                row["side"] = side
            row["quantity"] = max(
                int(row["quantity"]), _safe_int(quantity), int(row["filled_quantity"])
            )
            row["price"] = _safe_float(price) or row.get("price")
            row["status"] = _advance_status(str(row["status"]), _status(status, str(row["status"])))
            self._touch(key, row, ts_ns)
            snapshot = self._publish_locked(key)
        self._emit(snapshot)

    def apply_trade(
        self,
        *,
        client_order_id: Any,
        instrument_id: str,
        side: str,
        quantity: Any,
        price: Any,
        account_id: str,
        trade_id: Any,
        strategy_id: str = "broker-direct",
        ts_ns: int | None = None,
    ) -> None:
        """累计成交并聚合加权均价；同 ``(coid, trade_id)`` 重放幂等。"""
        key = _coid(client_order_id)
        if not key.startswith(CONVENIENCE_COID_PREFIX):
            return
        volume = _safe_int(quantity)
        fill_price = _safe_float(price)
        if volume <= 0 or fill_price is None:
            return
        normalized_trade_id = _coid(trade_id)
        if not normalized_trade_id:
            # 空成交编号无法幂等；连接回填会反复重放，宁可少展示也不虚增成交量。
            return
        dedup_key = (key, normalized_trade_id)
        with self._lock:
            self._rollover_if_needed_locked()
            if self._is_stale_event_locked(ts_ns):
                return
            if dedup_key in self._seen_trades:
                return
            self._seen_trades[dedup_key] = None
            while len(self._seen_trades) > self._max_rows * 4:
                self._seen_trades.popitem(last=False)
            row = self._rows.get(key)
            if row is None:
                row = self._new_row(
                    key,
                    instrument_id,
                    side,
                    account_id,
                    strategy_id,
                    ts_ns,
                )
                self._rows[key] = row
            if instrument_id:
                row["instrument_id"] = instrument_id
            if side:
                row["side"] = side
            known_quantity = int(row["quantity"])
            previous_qty = int(row["filled_quantity"])
            previous_notional = float(row["_notional"])
            new_qty = previous_qty + volume
            row["_notional"] = previous_notional + fill_price * volume
            row["filled_quantity"] = new_qty
            row["avg_fill_price"] = round(float(row["_notional"]) / new_qty, 6)
            row["quantity"] = max(known_quantity, new_qty)
            next_status = (
                "FILLED" if known_quantity > 0 and new_qty >= known_quantity else "PARTIALLY_FILLED"
            )
            row["status"] = _advance_status(str(row["status"]), next_status)
            self._touch(key, row, ts_ns)
            snapshot = self._publish_locked(key)
        self._emit(snapshot)

    def _new_row(
        self,
        key: str,
        instrument_id: str,
        side: str,
        account_id: str,
        strategy_id: str,
        ts_ns: int | None,
        order_type: Any = None,
    ) -> dict[str, Any]:
        return {
            "order_id": key,
            "instrument_id": str(instrument_id or ""),
            "side": str(side or "").strip().upper(),
            "order_type": _order_type(order_type),
            "quantity": 0,
            "price": None,
            "filled_quantity": 0,
            "avg_fill_price": None,
            "status": "SUBMITTED",
            "strategy_id": str(strategy_id or "broker-direct"),
            "timestamp_ns": int(ts_ns or time.time_ns()),
            "rejection_reason": "",
            "commission": None,
            "slippage": None,
            "account_id": str(account_id or ""),
            "_notional": 0.0,
        }

    def _touch(self, key: str, row: dict[str, Any], ts_ns: int | None) -> None:
        row["timestamp_ns"] = int(ts_ns or time.time_ns())
        if key in self._rows:
            self._rows.move_to_end(key)
        while len(self._rows) > self._max_rows:
            self._rows.popitem(last=False)

    def _publish_locked(self, key: str) -> dict[str, Any]:
        row = self._rows[key]
        return {k: v for k, v in row.items() if not k.startswith("_")}

    def _emit(self, snapshot: dict[str, Any]) -> None:
        with self._lock:
            publish = self._publish
        if publish is None:
            return
        publish(dict(snapshot))


_PROJECTION_ATTR = "_broker_order_projection"
_PROJECTION_INIT_LOCK = threading.Lock()


def get_broker_order_projection(client: Any) -> BrokerOrderProjection:
    """惰性获取客户端级投影（不要求所有测试替身改 ``__init__``）。"""
    with _PROJECTION_INIT_LOCK:
        projection = getattr(client, _PROJECTION_ATTR, None)
        if isinstance(projection, BrokerOrderProjection):
            return projection
        projection = BrokerOrderProjection()
        setattr(client, _PROJECTION_ATTR, projection)
        return projection


def bind_broker_order_publisher(client: Any, publish: Callable[[dict[str, Any]], None]) -> None:
    get_broker_order_projection(client).set_publisher(publish)


def broker_order_rows(client: Any) -> list[dict[str, Any]]:
    """快照读取入口：只返回已投影的券商直发单，不触碰 NT cache。"""
    projection = getattr(client, _PROJECTION_ATTR, None)
    if not isinstance(projection, BrokerOrderProjection):
        return []
    return projection.rows()


__all__ = [
    "BrokerOrderProjection",
    "CONVENIENCE_COID_PREFIX",
    "bind_broker_order_publisher",
    "broker_order_rows",
    "get_broker_order_projection",
    "is_current_cn_day",
]
