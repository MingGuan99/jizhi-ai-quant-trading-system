"""旧 xttrader mixin 需要的 SDK-compatible 外观。"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

from .execution_port import BigQmtRpcExecutionPort, ExecutionAdmissionDenied
from .health import EVENT_DEDUP_LIMIT
from .order_reconciliation import REJECTED_STATUSES, positive_oid, reconcile_rows
from .protocol import UnknownOutcome, UnsupportedCapability, ValidationError


@dataclass
class _Submission:
    payload: dict[str, Any]
    start_ns: int
    response: Any = None
    oid: int | None = None
    window_end_ns: int = 0


class ExecutionFacade:
    """只转发到 ExecutionPort；绝不暴露上游对象或官方 xtquant。"""

    def __init__(self, port: BigQmtRpcExecutionPort) -> None:
        self.port = port
        self._submit_lock = threading.RLock()
        # 未知条目不得按 TTL/FIFO 淘汰后重新发送；达到上限时阻止新单。
        self._submissions: dict[tuple[str, str], _Submission] = {}

    def start(self, *args: Any, **kwargs: Any) -> Any:
        return self.port.connect(*args, **kwargs)

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        return self.port.connect(*args, **kwargs)

    def stop(self) -> None:
        self.port.disconnect()

    def disconnect(self) -> None:
        self.port.disconnect()

    def register_callback(self, event_kind: str, callback: Callable[[Any], Any]) -> None:
        self.port.register_callback(event_kind, callback)

    def register_callback_handler(self, event_kind: str, callback: Callable[[Any], Any]) -> None:
        self.register_callback(event_kind, callback)

    def on_stock_order(self, callback: Callable[[Any], Any]) -> None:
        self.port.on_stock_order(callback)

    def on_stock_trade(self, callback: Callable[[Any], Any]) -> None:
        self.port.on_stock_trade(callback)

    def subscribe(self, *_args: Any, **_kwargs: Any) -> int:
        """BigQMT 由 bridge 管理账户事件订阅；不再调用 MiniQMT subscribe。"""
        return 0

    def set_relaxed_response_order_enabled(self, enabled: bool = True) -> None:
        """兼容旧 lifecycle 的 SDK 方法；RPC 事件顺序由 stream/seq 合同保证。"""
        del enabled
        return None

    def query_account_infos(self) -> Any:
        return self.port.query_account_infos()

    @staticmethod
    def _account_id(value: Any) -> str | None:
        """把旧 SDK 的 StockAccount/字符串参数收敛为 account_id。"""
        if value is None:
            return None
        for name in ("account_id", "account", "id"):
            candidate = getattr(value, name, None)
            if candidate not in (None, ""):
                return str(candidate)
        return str(value)

    def query_stock_asset(self, *args: Any, **kwargs: Any) -> Any:
        account_id = kwargs.pop("account_id", None)
        if args:
            account_id = self._account_id(args[0])
        return self.port.query_stock_asset(account_id, **kwargs)

    def query_stock_positions(self, *args: Any, **kwargs: Any) -> Any:
        account_id = kwargs.pop("account_id", None)
        if args:
            account_id = self._account_id(args[0])
        return self.port.query_stock_positions(account_id, **kwargs)

    def query_stock_orders(self, *args: Any, **kwargs: Any) -> Any:
        account_id = kwargs.pop("account_id", None)
        if args:
            account_id = self._account_id(args[0])
        return self.port.query_stock_orders(account_id, **kwargs)

    def query_stock_trades(self, *args: Any, **kwargs: Any) -> Any:
        account_id = kwargs.pop("account_id", None)
        if args:
            account_id = self._account_id(args[0])
        return self.port.query_stock_trades(account_id, **kwargs)

    _ORDER_TYPE_ALIASES = {"LIMIT": 1101, "MARKET": 1102, "BEST5": 1103}

    @classmethod
    def _order_type(cls, order_type: Any) -> int:
        """旧 7 参路径的 order_type 兼容数值与 LIMIT/MARKET 等别名；非法 fail-closed。"""
        if isinstance(order_type, str):
            key = order_type.strip().upper()
            if key in cls._ORDER_TYPE_ALIASES:
                return cls._ORDER_TYPE_ALIASES[key]
            raise ValueError(f"invalid order_type: {order_type!r}")
        try:
            value = int(order_type)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid order_type: {order_type!r}") from exc
        return value

    _OP_TYPE_BY_SIDE = {"BUY": 23, "SELL": 24}

    @classmethod
    def _op_type(cls, side: Any) -> int:
        """把官方 side(23/24) 或字符串(BUY/SELL) 归一为下单 op_type；非法 fail-closed。"""
        if isinstance(side, str):
            key = side.strip().upper()
            if key in cls._OP_TYPE_BY_SIDE:
                return cls._OP_TYPE_BY_SIDE[key]
            raise ValueError(f"invalid side: {side!r}; expected BUY/SELL/23/24")
        try:
            value = int(side)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid side: {side!r}; expected BUY/SELL/23/24") from exc
        if value not in (23, 24):
            raise ValueError(f"invalid side: {side!r}; expected BUY/SELL/23/24")
        return value

    def order_stock(self, *args: Any, **kwargs: Any) -> Any:
        # 官方 xttrader.order_stock 位置参数为 8 参：
        # (account, stock_code, side, quantity, price_type, price, strategy_name, order_remark)
        # 其中 side 为 23(BUY)/24(SELL)，price_type 为 11 等报价类型。
        if len(args) >= 8:
            account, code, side_arg, quantity, price_type, price, strategy_name, remark = args[:8]
        elif len(args) >= 7:
            # 兼容旧 7 参调用（price, order_type, remark），price_type 由 kwargs 补。
            account, code, side_arg, quantity, price, order_type, remark = args[:7]
            price_type = kwargs.pop("price_type", 11)
            strategy_name = kwargs.pop("strategy_name", "")
            kwargs.setdefault("order_type", self._order_type(order_type))
        else:
            if args and isinstance(args[0], Mapping):
                return self._submit_and_resolve(dict(args[0], **kwargs))
            if not args:
                return self._submit_and_resolve(dict(kwargs))
            raise ValidationError("unsupported order_stock arguments")

        op_type = self._op_type(side_arg)
        client_order_id = str(remark or "")
        payload = {
            "account_id": self._account_id(account),
            "symbol": str(code),
            "stock_code": str(code),
            "side": "BUY" if op_type == 23 else "SELL",
            "op_type": op_type,
            "quantity": quantity,
            "price_type": price_type,
            "price": price,
            "order_type": int(kwargs.pop("order_type", 1101)),
            "quick_trade": 2,
            "strategy_name": str(strategy_name or ""),
            "order_remark": client_order_id,
            "client_order_id": client_order_id,
        }
        payload.update(kwargs)
        payload["op_type"] = op_type
        return self._submit_and_resolve(payload)

    def _submit_and_resolve(self, payload: dict[str, Any]) -> int:
        payload.setdefault("account_id", getattr(self.port, "account_id", None))
        payload.setdefault("symbol", payload.get("stock_code", ""))
        client_order_id = str(payload.get("client_order_id") or "")
        if not client_order_id:
            raise ValidationError("client_order_id is required for idempotent submit")
        key = (str(payload.get("account_id")), client_order_id)
        with self._submit_lock:
            entry = self._submissions.get(key)
            if entry is not None and entry.payload != payload:
                raise ValidationError("client_order_id reused with a different order")
            if entry is None:
                if len(self._submissions) >= EVENT_DEDUP_LIMIT:
                    raise ValidationError(
                        "submit dedup capacity exhausted; reconcile before restart"
                    )
                entry = _Submission(dict(payload), time.time_ns())
                self._submissions[key] = entry
                try:
                    entry.response = self.port.submit(payload)
                except ExecutionAdmissionDenied:
                    # 此类型仅由端口发送前准入抛出；释放未发登记，保留原拒绝原因。
                    del self._submissions[key]
                    raise
                except Exception as exc:
                    # 已进入提交边界，不能从异常推断未发送。重试只查券商，不再 submit。
                    entry.response = exc
                entry.window_end_ns = time.time_ns() + int(
                    max(self.order_id_poll_timeout_s, 0.0) * 1e9
                )
            if entry.oid is None:
                entry.oid = self._resolve_order_id(entry)
            return entry.oid

    _ACCEPTED_STATUSES = frozenset(
        {"ACCEPTED", "REPORTED", "SUBMITTED", "FILLED", "PARTIALLY_FILLED", "OK", "SUCCESS"}
    )
    _REJECTED_STATUSES = REJECTED_STATUSES
    order_id_poll_timeout_s: float = 5.0
    order_id_poll_interval_s: float = 0.1

    _positive_oid = staticmethod(positive_oid)

    def _resolve_order_id(self, entry: _Submission) -> int:
        """正 oid / 明确拒单 -1 / 不可重试 UnknownOutcome，绝不返回伪编号。"""
        response = entry.response
        payload = entry.payload
        account_id = payload["account_id"]
        status = str(getattr(response, "status", "") or "").upper()
        if status in self._REJECTED_STATUSES:
            return -1
        oid = self._positive_oid(getattr(response, "order_id", None))
        if oid is not None and status in self._ACCEPTED_STATUSES:
            return oid
        deadline = time.monotonic() + max(self.order_id_poll_timeout_s, 0.0)
        errors: list[str] = []
        while True:
            snapshots: list[list[Any]] = [[], []]
            complete = [False, False]
            for index, method in enumerate(("query_stock_orders", "query_stock_trades")):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    rows = getattr(self.port, method)(
                        account_id, timeout_s=remaining / 2 if index == 0 else remaining
                    )
                    if rows is not None:
                        snapshots[index] = list(rows)
                        complete[index] = True
                except Exception as exc:
                    errors = [f"{method}: {exc}"]
            oid = reconcile_rows(
                snapshots[0],
                snapshots[1],
                payload,
                start_ns=entry.start_ns,
                end_ns=entry.window_end_ns,
                fallback_complete=all(complete) and not self._has_competing_submission(entry),
                excluded_oids={
                    other.oid
                    for other in self._submissions.values()
                    if other is not entry
                    and other.oid is not None
                    and other.oid > 0
                    and other.payload["account_id"] == account_id
                },
            )
            # 查询侧的拒单结论须等订单与成交都读完，避免遗漏相互矛盾的成交。
            # 已确认的正订单号仍可由任一查询返回，不扩大正常成交的等待屏障。
            if oid is not None and (oid > 0 or all(complete)):
                return oid
            if time.monotonic() >= deadline:
                break
            time.sleep(
                min(
                    max(self.order_id_poll_interval_s, 0.001), max(deadline - time.monotonic(), 0.0)
                )
            )
        raise UnknownOutcome(
            f"order_stock 结果 UNKNOWN，禁止重发: coid={payload['client_order_id']!r}",
            details={
                "status": "UNKNOWN",
                "retryable": False,
                "client_order_id": payload["client_order_id"],
                "account_id": account_id,
                "query_errors": errors,
                "request_id": getattr(response, "request_id", ""),
            },
        )

    def _has_competing_submission(self, entry: _Submission) -> bool:
        """未知/拒单未保留柜台编号时，不能排除其延迟成交或重复废单证据。"""
        return any(
            other is not entry
            and (other.oid is None or other.oid == -1)
            and all(
                other.payload.get(name) == entry.payload.get(name)
                for name in ("account_id", "symbol", "side")
            )
            for other in self._submissions.values()
        )

    def is_order_confirmed(self, account_id: str, oid: int) -> bool:
        """供入册确认消费已取到的券商证据，避免成交后查空误判拒单。"""
        with self._submit_lock:
            return any(
                key[0] == account_id and entry.oid == oid and oid > 0
                for key, entry in self._submissions.items()
            )

    def cancel_order_stock(self, *args: Any, **kwargs: Any) -> Any:
        # 官方签名为 (account, order_id)；BigQMT 以 order_id 作为稳定撤单键。
        if len(args) >= 2:
            account, order_id = args[:2]
            payload = {"account_id": self._account_id(account)}
            payload.update(kwargs)
            return self.port.cancel_order_stock_sysid(str(order_id), **payload)
        return self.port.cancel_order_stock(*args, **kwargs)

    def cancel_order_stock_sysid(self, *args: Any, **kwargs: Any) -> Any:
        if len(args) >= 3:
            account, _market, sysid = args[:3]
            payload = {"account_id": self._account_id(account)}
            payload.update(kwargs)
            return self.port.cancel_order_stock_sysid(str(sysid), **payload)
        return self.port.cancel_order_stock_sysid(*args, **kwargs)

    def get_request_outcome(self, *args: Any, **kwargs: Any) -> Any:
        return self.port.get_request_outcome(*args, **kwargs)

    def poll_events(self, *args: Any, **kwargs: Any) -> int:
        return self.port.poll_events(*args, **kwargs)

    def query_new_purchase_limit(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability(
            "query_new_purchase_limit is not implemented", code="query_new_purchase_limit"
        )

    def query_ipo_data(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability("query_ipo_data is not implemented", code="query_ipo_data")

    def bank_transfer_in(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability("bank_transfer_in is not implemented", code="bank_transfer_in")

    def bank_transfer_out(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability(
            "bank_transfer_out is not implemented", code="bank_transfer_out"
        )

    def query_bank_transfer_stream(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability(
            "query_bank_transfer_stream is not implemented", code="query_bank_transfer_stream"
        )

    def export_data(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedCapability("export_data is not implemented", code="export_data")


__all__ = ["ExecutionFacade"]
