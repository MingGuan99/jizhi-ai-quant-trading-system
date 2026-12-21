"""BigQMT wire protocol 与 fail-closed 验证。

应用端只接受已协商的 UTF-8 JSON wire schema。这里不依赖任何 xtquant 类型，
上游对象只能在端口边界转换为内部 DTO。
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Mapping

SCHEMA_VERSION = "1.0"
ENCODING = "json"
MAX_REQUEST_ID_COMPONENT = 256
_REQUEST_ID_RE = re.compile(r"^[0-9a-f]{64}$")


class Domain(StrEnum):
    DATA = "data"
    EXEC = "exec"


class ErrorCategory(StrEnum):
    PROTOCOL = "protocol_error"
    VALIDATION = "validation_error"
    TRANSPORT = "transport_error"
    TIMEOUT = "timeout"
    DISCONNECTED = "disconnected"
    UNSUPPORTED = "unsupported"
    UNKNOWN_OUTCOME = "unknown_outcome"
    NOT_EXECUTED = "not_executed"
    REJECTED = "rejected"


class BigQmtRpcError(RuntimeError):
    """所有 BigQMT RPC 错误的基类。"""

    category: ErrorCategory = ErrorCategory.PROTOCOL

    def __init__(
        self, message: str, *, code: str | None = None, details: Mapping[str, Any] | None = None
    ) -> None:
        super().__init__(message)
        self.code = code or self.category.value
        self.details = dict(details or {})


class ProtocolError(BigQmtRpcError):
    category = ErrorCategory.PROTOCOL


class ValidationError(BigQmtRpcError):
    category = ErrorCategory.VALIDATION


class TransportError(BigQmtRpcError):
    category = ErrorCategory.TRANSPORT


class TimeoutError(TransportError):
    category = ErrorCategory.TIMEOUT


class DisconnectedError(TransportError):
    category = ErrorCategory.DISCONNECTED


class UnsupportedCapability(BigQmtRpcError):
    category = ErrorCategory.UNSUPPORTED


class UnknownOutcome(BigQmtRpcError):
    category = ErrorCategory.UNKNOWN_OUTCOME


@dataclass(frozen=True, slots=True)
class HandshakeResult:
    schema_version: str
    encoding: str
    wire_hash: str
    capabilities: frozenset[str]


class ProtocolAdapter:
    """握手时固定 schema/encoding/hash；不根据业务报文猜测协议。"""

    def __init__(
        self,
        *,
        schema_version: str = SCHEMA_VERSION,
        encoding: str = ENCODING,
        wire_hash: str | None = None,
    ) -> None:
        self.schema_version = schema_version
        self.encoding = encoding
        self.wire_hash = (
            wire_hash or hashlib.sha256(f"{schema_version}:{encoding}".encode()).hexdigest()
        )

    def negotiate(self, response: Mapping[str, Any]) -> HandshakeResult:
        schema = str(response.get("schema_version", ""))
        encoding = str(response.get("encoding", ""))
        wire_hash = str(response.get("wire_hash", ""))
        if (
            schema != self.schema_version
            or encoding != self.encoding
            or wire_hash != self.wire_hash
        ):
            raise ProtocolError("upstream schema/encoding/wire hash mismatch")
        capabilities = response.get("capabilities", ())
        if not isinstance(capabilities, (list, tuple, set, frozenset)):
            raise ProtocolError("capabilities must be a sequence")
        return HandshakeResult(
            schema, encoding, wire_hash, frozenset(str(item) for item in capabilities)
        )


SUPPORTED_DATA_METHODS = frozenset(
    {
        "ping",
        "capability",
        "subscribe_quote",
        "subscribe_whole_quote",
        "unsubscribe_quote",
        "snapshot_quote",
        "get_full_tick",
        "get_instrument_detail",
        "get_dividend_factors",
        # HistoryPort 只读数据方法（SPEC: bigqmt_historyport_数据方法扩展_SPEC_20261103）。
        "period_query",
        "longhubang",
        "north_finance",
        "holder_num",
        "top10_holder",
        # 标准 K 线历史（1m/5m/15m/30m/60m/1d/1w/1M）。
        "history_data",
    }
)
SUPPORTED_EXEC_METHODS = frozenset(
    {
        "ping",
        "capability",
        "query_account_infos",
        "query_stock_asset",
        "query_stock_positions",
        "query_stock_orders",
        "query_stock_trades",
        "order_stock",
        "cancel_order_stock",
        "cancel_order_stock_sysid",
        "get_request_outcome",
    }
)
UNSUPPORTED_EXEC_METHODS = frozenset(
    {
        "query_new_purchase_limit",
        "query_ipo_data",
        "bank_transfer_in",
        "bank_transfer_out",
        "query_bank_transfer_stream",
        "export_data",
    }
)


def _check_text(value: str, name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_REQUEST_ID_COMPONENT:
        raise ValidationError(f"{name} must be a non-empty bounded string")
    return value


def _check_component(value: str, name: str, *, separator: str | None = None) -> str:
    """Validate a delimited key component without allowing collisions."""

    checked = _check_text(value, name)
    if separator is not None and separator in checked:
        raise ValidationError(f"{name} must not contain separator {separator!r}")
    return checked


def make_request_id(
    bridge_id: str,
    account_id: str,
    client_order_id: str,
    action: str,
    schema_version: str = SCHEMA_VERSION,
) -> str:
    """生成可重建的幂等 request_id；相同业务键永远生成相同 SHA-256。"""
    values = [bridge_id, account_id, client_order_id, action, schema_version]
    canonical = "|".join(_check_component(v, "request id component", separator="|") for v in values)
    return hashlib.sha256(canonical.encode()).hexdigest()


def make_operation_id(request_id: str, operation: str) -> str:
    if not _REQUEST_ID_RE.fullmatch(request_id):
        raise ValidationError("request_id must be a lowercase SHA-256 hex digest")
    return hashlib.sha256(
        f"{request_id}|{_check_text(operation, 'operation')}".encode()
    ).hexdigest()


def key_for_request(domain: Domain | str, bridge_id: str, account_id: str) -> str:
    d = Domain(domain)
    return (
        f"bigqmt:{d.value}:req:"
        f"{_check_component(bridge_id, 'bridge_id', separator=':')}"
        f":{_check_component(account_id, 'account_id', separator=':')}"
    )


def key_for_response(domain: Domain | str, bridge_id: str, account_id: str, request_id: str) -> str:
    d = Domain(domain)
    if not _REQUEST_ID_RE.fullmatch(request_id):
        raise ValidationError("invalid request_id")
    return (
        f"bigqmt:{d.value}:resp:"
        f"{_check_component(bridge_id, 'bridge_id', separator=':')}"
        f":{_check_component(account_id, 'account_id', separator=':')}:{request_id}"
    )


def key_for_event(domain: Domain | str, bridge_id: str, account_id: str, event_kind: str) -> str:
    d = Domain(domain)
    if d is Domain.DATA:
        if event_kind not in {"quote", "whole_quote"}:
            raise ValidationError("unsupported data event kind")
        return (
            f"bigqmt:data:{event_kind}:"
            f"{_check_component(bridge_id, 'bridge_id', separator=':')}"
            f":{_check_component(account_id, 'account_id', separator=':')}"
        )
    if event_kind not in {"order", "trade"}:
        raise ValidationError("unsupported execution event kind")
    return (
        f"bigqmt:exec:{event_kind}:"
        f"{_check_component(bridge_id, 'bridge_id', separator=':')}"
        f":{_check_component(account_id, 'account_id', separator=':')}"
    )


def consumer_group(domain: Domain | str, client_id: str, event_kind: str | None = None) -> str:
    d = Domain(domain)
    client = _check_text(client_id, "client_id")
    if d is Domain.DATA:
        return f"nt-data-{client}"
    kind = event_kind or "order"
    if kind not in {"order", "trade"}:
        raise ValidationError("execution event group must be order or trade")
    return f"nt-exec-{kind}-{client}"


def _reject_nonfinite(value: Any, path: str = "payload") -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValidationError(f"non-finite numeric value at {path}")
    if isinstance(value, Mapping):
        for k, v in value.items():
            _reject_nonfinite(v, f"{path}.{k}")
    elif isinstance(value, (list, tuple)):
        for i, v in enumerate(value):
            _reject_nonfinite(v, f"{path}[{i}]")


def canonical_json(value: Mapping[str, Any]) -> bytes:
    _reject_nonfinite(value)
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ValidationError("payload is not JSON serializable") from exc


def ensure_ok_response(response: Mapping[str, Any]) -> Mapping[str, Any]:
    """端口层 fail-closed：bridge 明确 ``ok=false`` 时不得降级成零值 DTO。"""
    if response.get("ok") is False:
        code = str(response.get("error_code") or "bridge_error")
        message = str(response.get("error") or "bridge request failed")
        raise ValidationError(f"{message} ({code})")
    return response


@dataclass(frozen=True, slots=True)
class WireEnvelope:
    domain: Domain
    schema_version: str
    bridge_id: str
    account_id: str
    event_id: str
    seq: int
    epoch: str
    emitted_ts_ns: int
    payload: Mapping[str, Any]
    request_id: str | None = None
    method: str | None = None
    ok: bool | None = None
    error_code: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.domain, Domain):
            object.__setattr__(self, "domain", Domain(self.domain))
        if not self.schema_version or not isinstance(self.schema_version, str):
            raise ValidationError("schema_version is required")
        _check_text(self.bridge_id, "bridge_id")
        _check_text(self.account_id, "account_id")
        _check_text(self.event_id, "event_id")
        _check_text(self.epoch, "epoch")
        if isinstance(self.seq, bool) or not isinstance(self.seq, int) or self.seq < 0:
            raise ValidationError("seq must be a non-negative integer")
        if (
            isinstance(self.emitted_ts_ns, bool)
            or not isinstance(self.emitted_ts_ns, int)
            or self.emitted_ts_ns <= 0
        ):
            raise ValidationError("emitted_ts_ns must be a positive nanosecond timestamp")
        if not isinstance(self.payload, Mapping):
            raise ValidationError("payload must be a mapping")
        if self.request_id is not None and not _REQUEST_ID_RE.fullmatch(self.request_id):
            raise ValidationError("invalid request_id")
        _reject_nonfinite(self.payload)

    def as_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "domain": self.domain.value,
            "schema_version": self.schema_version,
            "bridge_id": self.bridge_id,
            "account_id": self.account_id,
            "event_id": self.event_id,
            "seq": self.seq,
            "epoch": self.epoch,
            "emitted_ts_ns": self.emitted_ts_ns,
            "payload": dict(self.payload),
        }
        for name in ("request_id", "method", "ok", "error_code"):
            value = getattr(self, name)
            if value is not None:
                result[name] = value
        return result

    def encode(self) -> bytes:
        return canonical_json(self.as_dict())

    @classmethod
    def decode(cls, raw: bytes | str | Mapping[str, Any]) -> WireEnvelope:
        try:
            if isinstance(raw, Mapping):
                obj = dict(raw)
            else:
                obj = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
            raise ProtocolError("invalid UTF-8 JSON envelope") from exc
        if not isinstance(obj, Mapping):
            raise ProtocolError("envelope must be an object")
        required = {
            "domain",
            "schema_version",
            "bridge_id",
            "account_id",
            "event_id",
            "seq",
            "epoch",
            "emitted_ts_ns",
            "payload",
        }
        missing = required.difference(obj)
        if missing:
            raise ProtocolError(f"missing envelope fields: {sorted(missing)}")
        return cls(
            domain=Domain(obj["domain"]),
            schema_version=str(obj["schema_version"]),
            bridge_id=str(obj["bridge_id"]),
            account_id=str(obj["account_id"]),
            event_id=str(obj["event_id"]),
            seq=obj["seq"],
            epoch=str(obj["epoch"]),
            emitted_ts_ns=obj["emitted_ts_ns"],
            payload=obj["payload"],
            request_id=obj.get("request_id"),
            method=obj.get("method"),
            ok=obj.get("ok"),
            error_code=obj.get("error_code"),
        )


def validate_method(domain: Domain | str, method: str) -> None:
    d = Domain(domain)
    _check_text(method, "method")
    if method in UNSUPPORTED_EXEC_METHODS:
        raise UnsupportedCapability(f"{method} is not implemented", code=method)
    allowed = SUPPORTED_DATA_METHODS if d is Domain.DATA else SUPPORTED_EXEC_METHODS
    if method not in allowed:
        raise UnsupportedCapability(f"{d.value} method is not supported: {method}", code=method)


def validate_request_id(request_id: str) -> str:
    """Validate and return a canonical request identifier."""

    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise ValidationError("request_id must be a lowercase SHA-256 hex digest")
    return request_id


request_key = key_for_request
response_key = key_for_response
event_key = key_for_event


__all__ = [name for name in globals() if not name.startswith("_")]
