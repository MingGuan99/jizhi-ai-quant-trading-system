"""Redis Streams 传输适配与可测试内存实现。

生产客户端通过 duck typing 调用 redis-py，测试可使用 ``InMemoryRedis``，因而不会
把 Redis 依赖传播到所有安装模式。请求、响应与事件按 domain/account 隔离。
"""

from __future__ import annotations

import json
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .protocol import (
    Domain,
    DisconnectedError,
    TimeoutError,
    TransportError,
    ValidationError,
    WireEnvelope,
    canonical_json,
    consumer_group,
    key_for_event,
    key_for_request,
    key_for_response,
    ProtocolAdapter,
    make_request_id,
    validate_method,
    validate_request_id,
)


@dataclass(frozen=True, slots=True)
class StreamEntry:
    stream: str
    entry_id: str
    fields: Mapping[str, Any]

    @property
    def payload(self) -> Mapping[str, Any]:
        value = self.fields.get("payload", self.fields)
        if isinstance(value, bytes):
            try:
                value = value.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise TransportError("stream payload is not UTF-8") from exc
        if isinstance(value, str):
            try:
                loaded = json.loads(value)
            except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
                raise TransportError("stream payload is not JSON") from exc
            if not isinstance(loaded, Mapping):
                raise TransportError("stream payload must be an object")
            return loaded
        if isinstance(value, Mapping):
            return value
        raise TransportError("invalid stream payload")


ExecutionSequence = tuple[str, int, int, str, dict[str, tuple[int, int]]]


class CursorStore:
    """每个 domain 独立的 durable cursor；写入采用替换+fsync。"""

    def __init__(self, path: str | Path | None = None) -> None:
        self.path = Path(path) if path is not None else None
        self._values: dict[str, str] = {}
        self._load_error: Exception | None = None
        self._lock = threading.Lock()
        if self.path is not None:
            try:
                obj = json.loads(self.path.read_text(encoding="utf-8"))
                if not isinstance(obj, Mapping):
                    raise ValueError("cursor store must be an object")
                self._values = {str(k): str(v) for k, v in obj.items()}
            except (OSError, ValueError) as exc:
                if not isinstance(exc, FileNotFoundError):
                    self._load_error = exc

    def get(self, domain: Domain | str, default: str = "0-0") -> str:
        return self._values.get(Domain(domain).value, default)

    def put(self, domain: Domain | str, cursor: str) -> None:
        self._write({Domain(domain).value: str(cursor)})

    def execution_sequence(self, identity: str) -> ExecutionSequence | None:
        if self._load_error is not None:
            raise TransportError("execution sequence checkpoint could not be loaded") from (
                self._load_error
            )
        raw = self._values.get(f"exec-sequence:{identity}")
        if raw is None:
            return None
        record = json.loads(raw)
        if not isinstance(record, list) or len(record) not in (4, 5):
            raise TransportError("invalid execution sequence checkpoint")
        epoch, first_seq, seq, cursor = record[:4]
        if (
            not isinstance(epoch, str)
            or type(first_seq) is not int
            or type(seq) is not int
            or not 0 <= first_seq <= seq
            or not isinstance(cursor, str)
        ):
            raise TransportError("invalid execution sequence checkpoint")
        raw_retired = record[4] if len(record) == 5 else {}
        if not isinstance(raw_retired, dict):
            raise TransportError("invalid retired execution sequence checkpoint")
        retired: dict[str, tuple[int, int]] = {}
        for retired_epoch, bounds in raw_retired.items():
            if (
                retired_epoch == epoch
                or not isinstance(bounds, list)
                or len(bounds) != 2
                or type(bounds[0]) is not int
                or type(bounds[1]) is not int
                or not 0 <= bounds[0] <= bounds[1]
            ):
                raise TransportError("invalid retired execution sequence checkpoint")
            retired[retired_epoch] = (bounds[0], bounds[1])
        return epoch, first_seq, seq, cursor, retired

    def put_execution_sequence(self, identity: str, checkpoint: ExecutionSequence) -> None:
        self._write(
            {
                "exec": checkpoint[3],
                f"exec-sequence:{identity}": json.dumps(checkpoint, allow_nan=False),
            }
        )

    def _write(self, updates: dict[str, str]) -> None:
        with self._lock:
            values = {**self._values, **updates}
            if self.path is None:
                self._values = values
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(self.path.suffix + ".tmp")
            tmp.write_text(json.dumps(values, sort_keys=True, allow_nan=False), encoding="utf-8")
            with tmp.open("r+b") as fp:
                fp.flush()
                import os

                os.fsync(fp.fileno())
            tmp.replace(self.path)
            self._values = values

    def snapshot(self) -> dict[str, str]:
        with self._lock:
            return dict(self._values)


class InMemoryRedis:
    """Redis Streams 最小确定性替身，支持请求响应、消费组 ACK/CLAIM。"""

    def __init__(self) -> None:
        self._streams: dict[str, list[tuple[str, dict[str, Any]]]] = defaultdict(list)
        self._groups: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        self._group_cursors: dict[tuple[str, str], str] = defaultdict(lambda: "0-0")
        self._counter = 0
        self._lock = threading.RLock()
        self.request_handler: (
            Callable[[str, Mapping[str, Any]], Iterable[tuple[str, Mapping[str, Any]]] | None]
            | None
        ) = None

    def xadd(self, stream: str, fields: Mapping[str, Any], **_: Any) -> str:
        with self._lock:
            self._counter += 1
            entry_id = f"{self._counter}-0"
            self._streams[stream].append((entry_id, dict(fields)))
            return entry_id

    def xgroup_create(
        self, stream: str, groupname: str, id: str = "0-0", mkstream: bool = True, **_: Any
    ) -> bool:
        with self._lock:
            if mkstream:
                self._streams.setdefault(stream, [])
            self._groups.setdefault((stream, groupname), {})
            return True

    def xread(
        self,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
        **_: Any,
    ) -> list[tuple[bytes, list[tuple[bytes, dict[Any, Any]]]]]:
        del block
        result: list[tuple[bytes, list[tuple[bytes, dict[Any, Any]]]]] = []
        with self._lock:
            for stream, cursor in streams.items():
                entries = self._after(stream, cursor)
                if count is not None:
                    entries = entries[:count]
                if entries:
                    result.append(
                        (stream.encode(), [(eid.encode(), fields) for eid, fields in entries])
                    )
        return result

    def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
        **_: Any,
    ) -> list[tuple[bytes, list[tuple[bytes, dict[Any, Any]]]]]:
        del block
        result: list[tuple[bytes, list[tuple[bytes, dict[Any, Any]]]]] = []
        with self._lock:
            for stream, cursor in streams.items():
                group_key = (stream, groupname)
                pending = self._groups.setdefault(group_key, {})
                if cursor == ">":
                    entries = self._after(stream, self._group_cursors[group_key])
                else:
                    entries = [
                        (eid, fields)
                        for eid, fields in self._after(stream, cursor)
                        if pending.get(eid) == consumername
                    ]
                if count is not None:
                    entries = entries[:count]
                if cursor == ">" and entries:
                    for eid, _ in entries:
                        pending[eid] = consumername
                    self._group_cursors[group_key] = entries[-1][0]
                if entries:
                    result.append(
                        (stream.encode(), [(eid.encode(), fields) for eid, fields in entries])
                    )
        return result

    def xack(self, stream: str, groupname: str, *ids: str) -> int:
        with self._lock:
            pending = self._groups.setdefault((stream, groupname), {})
            removed = 0
            for eid in ids:
                if pending.pop(eid.decode() if isinstance(eid, bytes) else eid, None) is not None:
                    removed += 1
            return removed

    def xautoclaim(
        self,
        stream: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
        **_: Any,
    ) -> tuple[bytes, list[tuple[bytes, dict[Any, Any]]], list[bytes]]:
        del min_idle_time
        with self._lock:
            pending = self._groups.setdefault((stream, groupname), {})
            ids = sorted(
                (eid for eid in pending if _stream_id_key(eid) >= _stream_id_key(start_id)),
                key=_stream_id_key,
            )
            if count is not None:
                ids = ids[:count]
            claimed: list[tuple[bytes, dict[Any, Any]]] = []
            by_id = dict(self._streams.get(stream, []))
            for eid in ids:
                pending[eid] = consumername
                if eid in by_id:
                    claimed.append((eid.encode(), by_id[eid]))
            return (b"0-0", claimed, [])

    def _after(self, stream: str, cursor: str) -> list[tuple[str, dict[str, Any]]]:
        entries = sorted(self._streams.get(stream, []), key=lambda item: _stream_id_key(item[0]))
        if cursor in {"0", "0-0", "-"}:
            return list(entries)
        cursor_key = _stream_id_key(cursor)
        return [(eid, fields) for eid, fields in entries if _stream_id_key(eid) > cursor_key]


def _stream_id_key(value: str | bytes) -> tuple[int, int]:
    """Return numeric Redis Stream ID ordering (``ms-seq``)."""

    text = value.decode("utf-8") if isinstance(value, bytes) else str(value)
    try:
        millis, sequence = text.split("-", 1)
        return int(millis), int(sequence)
    except (TypeError, ValueError):
        # Keep malformed IDs deterministic while ensuring valid Redis IDs sort first.
        return (-1, -1)


class RedisStreamsTransport:
    def __init__(
        self,
        client: Any,
        *,
        domain: Domain | str,
        bridge_id: str,
        account_id: str,
        client_id: str,
        cursor_store: CursorStore | None = None,
        response_timeout_s: float = 2.0,
        claim_min_idle_ms: int = 1_000,
    ) -> None:
        self.client = client
        self.domain = Domain(domain)
        self.bridge_id = bridge_id
        self.account_id = account_id
        self.client_id = client_id
        self.cursor_store = cursor_store or CursorStore()
        self.response_timeout_s = response_timeout_s
        if (
            isinstance(claim_min_idle_ms, bool)
            or not isinstance(claim_min_idle_ms, int)
            or claim_min_idle_ms <= 0
        ):
            raise ValidationError("claim_min_idle_ms must be a positive integer")
        self.claim_min_idle_ms = int(claim_min_idle_ms)
        self.connected = False
        self._request_ids: dict[str, str] = {}
        self.protocol = ProtocolAdapter()
        self.capabilities: frozenset[str] = frozenset()

    def connect(self, *, capabilities: set[str] | None = None) -> frozenset[str]:
        try:
            ping = getattr(self.client, "ping", None)
            if ping is not None:
                ping()
        except Exception as exc:
            self.connected = False
            raise DisconnectedError(f"Redis ping failed: {exc}") from exc
        self.connected = True
        self.capabilities = frozenset(capabilities or set())
        return self.capabilities

    def handshake(self, *, required_capabilities: Iterable[str] = ()) -> frozenset[str]:
        """完成固定 schema/encoding/hash/能力握手；失败时保持 fail-closed。"""
        self._ensure_connected()
        try:
            request_id = make_request_id(
                self.bridge_id,
                self.account_id,
                self.client_id,
                "capability",
                self.protocol.schema_version,
            )
            response = self.request_response("capability", {}, request_id=request_id)
            result = self.protocol.negotiate(response)
            required = frozenset(str(item) for item in required_capabilities)
            missing = required.difference(result.capabilities)
            if missing:
                raise ValidationError(f"missing capabilities: {sorted(missing)}")
            self.capabilities = result.capabilities
            return self.capabilities
        except Exception:
            self.connected = False
            self.capabilities = frozenset()
            raise

    def disconnect(self) -> None:
        self.connected = False

    def _ensure_connected(self) -> None:
        if not self.connected:
            raise DisconnectedError("Redis transport is disconnected")

    def send_request(
        self, method: str, payload: Mapping[str, Any], *, request_id: str, ttl_ms: int | None = None
    ) -> str:
        self._ensure_connected()
        validate_method(self.domain, method)
        validate_request_id(request_id)
        if not isinstance(payload, Mapping):
            raise ValidationError("payload must be a mapping")
        stream = key_for_request(self.domain, self.bridge_id, self.account_id)
        fields = {
            "request_id": request_id,
            "method": method,
            "payload": canonical_json(dict(payload)).decode("utf-8"),
            "schema_version": "1.0",
            "domain": self.domain.value,
            "bridge_id": self.bridge_id,
            "account_id": self.account_id,
        }
        if ttl_ms is not None:
            fields["ttl_ms"] = str(int(ttl_ms))
        try:
            entry_id = self.client.xadd(stream, fields)
            self._request_ids[request_id] = str(entry_id)
            handler = getattr(self.client, "request_handler", None)
            if handler is not None:
                try:
                    responses = handler(request_id, method, dict(payload))
                except TypeError:
                    responses = handler(method, dict(payload))
                if responses:
                    if isinstance(responses, Mapping):
                        responses = (responses,)
                    response_stream = key_for_response(
                        self.domain, self.bridge_id, self.account_id, request_id
                    )
                    for item in responses:
                        if isinstance(item, tuple) and len(item) == 2:
                            rid, response = item
                        else:
                            rid, response = request_id, item
                        # fake bridge handlers often return an arbitrary correlation label;
                        # the transport stream itself is keyed by the request_id we sent.
                        response_id = request_id if not rid or rid != request_id else rid
                        self.client.xadd(
                            response_stream,
                            {
                                "request_id": response_id,
                                "payload": canonical_json(dict(response)).decode("utf-8"),
                            },
                        )
            return str(entry_id)
        except BigQmtClientError as exc:
            raise TransportError(str(exc)) from exc
        except Exception as exc:
            raise TransportError(f"XADD failed: {exc}") from exc

    def _response_cursor(self, stream: str) -> str:
        """请求发出前记录响应流末尾，避免 bridge 重启后命中上一 epoch 的旧响应。

        响应流按确定性 request_id 命名且不会自动裁剪；若从 ``0-0`` 起读，
        bridge 重启后的同 id 请求会先读到旧响应（实测 snapshot 返回 16:57 的
        asof/epoch）。这里只等本次请求之后的新 entry。
        """
        xrevrange = getattr(self.client, "xrevrange", None)
        if callable(xrevrange):
            try:
                rows = xrevrange(stream, count=1)
            except Exception:
                rows = []
            if rows:
                entry_id = rows[0][0]
                return entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
            return "0-0"
        # 内存替身未实现 XREVRANGE 时回退为全量读末条。
        rows = self.client.xread({stream: "0-0"}, count=None, block=None)
        cursor = "0-0"
        for _, messages in rows or []:
            for entry_id, _fields in messages:
                cursor = entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
        return cursor

    def request_response(
        self,
        method: str,
        payload: Mapping[str, Any],
        *,
        request_id: str,
        timeout_s: float | None = None,
    ) -> Mapping[str, Any]:
        stream = key_for_response(self.domain, self.bridge_id, self.account_id, request_id)
        cursor = self._response_cursor(stream)
        self.send_request(method, payload, request_id=request_id)
        return self.wait_response(request_id, timeout_s=timeout_s, start_id=cursor)

    def wait_response(
        self,
        request_id: str,
        *,
        timeout_s: float | None = None,
        start_id: str = "0-0",
    ) -> Mapping[str, Any]:
        self._ensure_connected()
        stream = key_for_response(self.domain, self.bridge_id, self.account_id, request_id)
        deadline = time.monotonic() + (self.response_timeout_s if timeout_s is None else timeout_s)
        cursor = start_id
        while time.monotonic() <= deadline:
            try:
                rows = self.client.xread({stream: cursor}, count=1, block=50)
            except Exception as exc:
                raise TransportError(f"XREAD response failed: {exc}") from exc
            for _, messages in rows or []:
                for entry_id, fields in messages:
                    eid = entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
                    cursor = eid
                    # 真实 redis-py 返回 bytes 键/值；不先归一化会把整条 stream
                    # 字段（request_id/payload）当成响应体交给端口 → DTO 全零。
                    fields = _decode_fields(fields)
                    got_id = fields.get("request_id", request_id)
                    if got_id != request_id:
                        continue
                    value = fields.get("payload", fields)
                    if isinstance(value, bytes):
                        try:
                            value = value.decode("utf-8")
                        except UnicodeDecodeError as exc:
                            raise TransportError("response payload is not UTF-8") from exc
                    if isinstance(value, str):
                        try:
                            value = json.loads(value)
                        except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
                            raise TransportError("response payload is not valid JSON") from exc
                    if not isinstance(value, Mapping):
                        raise TransportError("response payload must be an object")
                    return value
        raise TimeoutError(f"response timeout for {request_id}")

    def ensure_group(self, stream: str, group: str) -> None:
        try:
            self.client.xgroup_create(stream, group, id="0-0", mkstream=True)
        except Exception as exc:
            # BUSYGROUP means group already exists and is safe to reuse.
            if "BUSYGROUP" not in str(exc).upper():
                raise TransportError(f"XGROUP CREATE failed: {exc}") from exc

    def read_events(
        self,
        stream: str,
        *,
        event_kind: str | None = None,
        count: int = 100,
        block_ms: int = 50,
        consumer: str | None = None,
        claim: bool = False,
        pending_after: str | None = None,
    ) -> list[StreamEntry]:
        self._ensure_connected()
        group = consumer_group(self.domain, self.client_id, event_kind)
        consumer_name = consumer or self.client_id
        self.ensure_group(stream, group)
        try:
            if claim:
                result = self.client.xautoclaim(
                    stream,
                    group,
                    consumer_name,
                    self.claim_min_idle_ms,
                    start_id="0-0",
                    count=count,
                )
                rows = result[1] if len(result) > 1 else []
                return [
                    StreamEntry(stream, _decode(eid), _decode_fields(fields))
                    for eid, fields in rows
                ]
            # 显式 ID 只读本 consumer 的未确认消息。新消息使用 ``>``，
            # 不把用于健康观测的持久化游标传给 Redis。
            read_id = ">" if pending_after is None else pending_after
            # Redis ``BLOCK 0`` 表示永久阻塞；``block_ms=0`` 的调用方期望非阻塞
            # （生产轮询与只读探针都传 0）。必须映射成 ``None`` 去掉 BLOCK，
            # 否则真实 Redis 下首个 poll 永不返回（InMemory 替身忽略 block 掩盖了它）。
            block = (
                block_ms
                if pending_after is None
                and isinstance(block_ms, int)
                and not isinstance(block_ms, bool)
                and block_ms > 0
                else None
            )
            result = self.client.xreadgroup(
                group, consumer_name, {stream: read_id}, count=count, block=block
            )
        except Exception as exc:
            raise TransportError(f"stream read failed: {exc}") from exc
        return [
            StreamEntry(stream, _decode(eid), _decode_fields(fields or {}))
            for _, messages in (result or [])
            for eid, fields in messages
        ]

    def publish_event(self, event_kind: str, payload: Mapping[str, Any] | WireEnvelope) -> str:
        """测试桥或诊断工具写入事件 stream；生产事件仍以 Streams 为权威。"""
        self._ensure_connected()
        stream = self.event_stream(event_kind)
        data = (
            payload.encode().decode("utf-8")
            if isinstance(payload, WireEnvelope)
            else canonical_json(dict(payload)).decode("utf-8")
        )
        try:
            return str(self.client.xadd(stream, {"payload": data}))
        except Exception as exc:
            raise TransportError(f"XADD event failed: {exc}") from exc

    def claim_events(
        self,
        stream: str,
        *,
        event_kind: str | None = None,
        count: int = 100,
        consumer: str | None = None,
    ) -> list[StreamEntry]:
        return self.read_events(
            stream, event_kind=event_kind, count=count, consumer=consumer, claim=True
        )

    def ack(self, stream: str, entry_id: str, *, event_kind: str | None = None) -> int:
        group = consumer_group(self.domain, self.client_id, event_kind)
        try:
            return int(self.client.xack(stream, group, entry_id))
        except Exception as exc:
            raise TransportError(f"XACK failed: {exc}") from exc

    def ack_event(self, stream: str, entry_id: str, *, event_kind: str | None = None) -> int:
        return self.ack(stream, entry_id, event_kind=event_kind)

    def advance_cursor(self, cursor: str) -> None:
        self.cursor_store.put(self.domain, cursor)

    def cursor(self) -> str:
        return self.cursor_store.get(self.domain)

    def execution_sequence(self) -> ExecutionSequence | None:
        return self.cursor_store.execution_sequence(self._execution_checkpoint_identity())

    def advance_execution_sequence(self, checkpoint: ExecutionSequence) -> None:
        self.cursor_store.put_execution_sequence(self._execution_checkpoint_identity(), checkpoint)

    def _execution_checkpoint_identity(self) -> str:
        return json.dumps([self.bridge_id, self.account_id, self.client_id], allow_nan=False)

    def event_stream(self, event_kind: str) -> str:
        return key_for_event(self.domain, self.bridge_id, self.account_id, event_kind)


def _decode(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


def _decode_fields(fields: Mapping[Any, Any]) -> dict[str, Any]:
    return {_decode(k): (_decode(v) if isinstance(v, bytes) else v) for k, v in fields.items()}


class BigQmtClientError(Exception):
    pass


RedisTransport = RedisStreamsTransport
FakeRedis = InMemoryRedis

__all__ = [name for name in globals() if not name.startswith("_")]
