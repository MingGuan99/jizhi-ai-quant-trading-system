"""BigQMT 交易端口：幂等请求、回报事件和 UNKNOWN 保留。"""

from __future__ import annotations

import logging
from collections import OrderedDict
from dataclasses import dataclass, replace
from time import monotonic_ns, time_ns
from typing import Any, Callable, Iterable, Mapping

from .data_port import BigQmtRpcDataPort
from .dto import AccountInfoDTO, AssetDTO, OrderDTO, PositionDTO, RequestOutcomeDTO, TradeDTO
from .dto import ChannelAdmissionContext
from .execution_admission import ExecutionAdmission
from .health import (
    BoundedEventDedup,
    EVENT_DEDUP_LIMIT,
    HealthMonitor,
    HealthState,
    TransportObservation,
)
from .protocol import (
    Domain,
    SCHEMA_VERSION,
    TimeoutError,
    UnknownOutcome,
    UnsupportedCapability,
    ValidationError,
    WireEnvelope,
    ensure_ok_response,
    make_operation_id,
    make_request_id,
    validate_method,
)
from .redis_transport import RedisStreamsTransport, StreamEntry

_EXECUTION_EVENT_BUFFER_LIMIT = 1024
_log = logging.getLogger(__name__)


class ExecutionAdmissionDenied(ValidationError):
    """端口准入明确拒绝：当前操作尚未登记请求或进入传输。"""


@dataclass(frozen=True, slots=True)
class _BufferedEvent:
    kind: str
    entry: StreamEntry
    envelope: WireEnvelope
    dto: OrderDTO | TradeDTO


@dataclass(frozen=True, slots=True)
class ExecutionResponse:
    request_id: str
    status: str
    result: Any = None
    order_id: str | None = None
    operation_id: str | None = None
    message: str = ""

    @property
    def accepted(self) -> bool:
        return self.status.upper() in {"ACCEPTED", "OK", "SUCCESS"}

    @property
    def unknown(self) -> bool:
        return self.status.upper() in {"UNKNOWN", "PENDING", "TIMEOUT"}


class BigQmtRpcExecutionPort:
    def __init__(
        self,
        transport: RedisStreamsTransport,
        *,
        bridge_id: str | None = None,
        account_id: str | None = None,
        client_id: str | None = None,
        admission: ExecutionAdmission | None = None,
        data_port: Any | None = None,
        data_health_provider: Any | None = None,
        heartbeat_sec: float = 1.0,
        rpc_timeout_sec: float = 3.0,
        recovery_timeout_sec: float = 15.0,
        reconnect_backoff_sec: Iterable[float] = (0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
    ) -> None:
        self.transport = transport
        self.bridge_id = bridge_id or transport.bridge_id
        self.account_id = account_id or transport.account_id
        self.client_id = client_id or transport.client_id
        self.heartbeat_sec = max(0.001, float(heartbeat_sec))
        self.rpc_timeout_sec = max(0.001, float(rpc_timeout_sec))
        self.recovery_timeout_sec = max(0.001, float(recovery_timeout_sec))
        self.reconnect_backoff_sec = tuple(
            max(0.0, float(value)) for value in reconnect_backoff_sec
        ) or (0.5,)
        # 执行域只读取行情域的健康事实，不调用行情方法或持有行情状态机。
        # ``data_port`` 是兼容性别名；新接线优先使用显式 provider。
        self._data_health_provider = (
            data_health_provider if data_health_provider is not None else data_port
        )
        self.health = HealthMonitor(
            domain="exec",
            heartbeat_interval_ns=int(self.heartbeat_sec * 1e9),
            recovery_timeout_ns=int(self.recovery_timeout_sec * 1e9),
        )
        self.admission = admission or ExecutionAdmission()
        self._connected = False
        self._callbacks: dict[str, list[Callable[[Any], Any]]] = {"order": [], "trade": []}
        # 有界 FIFO 映射：cancel 经 `_pending.get(...) or make_request_id(...)`
        # 确定性重算兜底，淘汰最老条目后行为不变（同一 client_order_id 重算
        # 得同一 request_id）；无界 dict 属长跑内存泄漏。
        self._pending: OrderedDict[str, str] = OrderedDict()
        self._outcomes: OrderedDict[str, RequestOutcomeDTO] = OrderedDict()
        # 消息幂等键必须包含 domain/stream/epoch/event_id；order_id 只用于
        # 生命周期关联，不能承担消息去重职责。
        self._seen_events = BoundedEventDedup()
        self._event_buffer: dict[tuple[str, int], _BufferedEvent] = {}
        # 同一代执行域的委托和成交共享序号，Redis 仍按独立 stream 读取。
        self._waiting_for_sequence: tuple[str, int, int] | None = None
        self._confirmed_missing: tuple[str, int] | None = None
        self._first_sequence: int | None = None
        self._retired_sequences: dict[str, tuple[int, int]] = {}
        self._checking_initial_epoch: str | None = None
        self._pending_event_cursors: dict[str, str] = {}
        self._deferred_event_streams: set[str] = set()
        self._transition_deferred_streams: set[str] = set()
        self._current_epoch_page_full = False
        self._replaying_pending_events = False

    @property
    def observation(self) -> TransportObservation:
        observation = self.health.observation
        waiting = self._waiting_for_sequence
        if not observation.healthy:
            return observation
        if waiting is not None:
            return replace(
                observation,
                state=HealthState.RECOVERING,
                last_error=f"waiting for execution event sequence {waiting[1]}",
            )
        if self._replaying_pending_events or self._checking_initial_epoch is not None:
            return replace(
                observation, state=HealthState.RECOVERING, last_error="replaying pending events"
            )
        return observation

    @property
    def connected(self) -> bool:
        return self._connected

    def _remember_pending(self, client_order_id: str, request_id: str) -> None:
        """记 client_order_id → request_id；FIFO 有界防长跑泄漏。

        淘汰后的 cancel 走 `or make_request_id(...)` 确定性重算，得到同一
        request_id（键由 bridge/account/coid/method 派生），行为不变。
        """
        self._pending[client_order_id] = request_id
        if len(self._pending) > EVENT_DEDUP_LIMIT:
            self._pending.popitem(last=False)

    def _remember_outcome(self, request_id: str, outcome: RequestOutcomeDTO) -> None:
        """本地 outcome 记忆（超时不确定分支/查询结果）；FIFO 有界防长跑泄漏。"""
        self._outcomes[request_id] = outcome
        if len(self._outcomes) > EVENT_DEDUP_LIMIT:
            self._outcomes.popitem(last=False)

    def connect(self, *, required_capabilities: Iterable[str] = ()) -> TransportObservation:
        self.health.set_state(HealthState.CONNECTING)
        try:
            capabilities = self.transport.connect()
            if required_capabilities and hasattr(self.transport, "handshake"):
                capabilities = self.transport.handshake(required_capabilities=required_capabilities)
            self.health.connected(capabilities=set(capabilities))
            if required_capabilities and not self.health.capability_probe(
                set(capabilities), set(required_capabilities)
            ):
                raise UnsupportedCapability(str(self.health.observation.last_error))
            checkpoint = self.transport.execution_sequence()
            if checkpoint is not None:
                epoch, self._first_sequence, seq, cursor, self._retired_sequences = checkpoint
                self.health.restore_sequence(epoch=epoch, seq=seq, cursor=cursor)
            self._pending_event_cursors = {"order": "0-0", "trade": "0-0"}
            self._replaying_pending_events = True
            self._connected = True
        except Exception as exc:
            self._connected = False
            self.health.mark_error(exc, blocked=isinstance(exc, UnsupportedCapability))
            raise
        return self.observation

    def disconnect(self) -> None:
        self.transport.disconnect()
        self._connected = False
        self.health.set_state(HealthState.DISCONNECTED)

    def heartbeat_due(self, now_ns: int | None = None) -> bool:
        return self.health.heartbeat_due(now_ns)

    def heartbeat(self, *, timeout_s: float | None = None) -> TransportObservation:
        """Probe the bridge using the execution domain ping contract."""
        if not self._connected:
            return self.observation
        request_id = make_request_id(
            self.bridge_id, self.account_id, self.client_id, "execution_heartbeat"
        )
        try:
            response = self.transport.request_response(
                "ping",
                {"domain": Domain.EXEC.value},
                request_id=request_id,
                timeout_s=self.rpc_timeout_sec if timeout_s is None else timeout_s,
            )
            ensure_ok_response(response)
        except Exception as exc:
            self.health.mark_error(exc)
            raise
        return self.health.mark_heartbeat()

    def reconnect_delay(self, attempt: int) -> float:
        index = max(1, int(attempt)) - 1
        return self.reconnect_backoff_sec[min(index, len(self.reconnect_backoff_sec) - 1)]

    def recovery_timed_out(self, now_ns: int | None = None) -> bool:
        return self.health.recovery_timed_out(now_ns)

    start = connect
    stop = disconnect

    def register_callback(self, event_kind: str, callback: Callable[[Any], Any]) -> None:
        if event_kind not in self._callbacks:
            raise ValidationError("event_kind must be order or trade")
        if callback not in self._callbacks[event_kind]:
            self._callbacks[event_kind].append(callback)

    def on_stock_order(self, callback: Callable[[Any], Any]) -> None:
        self.register_callback("order", callback)

    def on_stock_trade(self, callback: Callable[[Any], Any]) -> None:
        self.register_callback("trade", callback)

    def _call(
        self,
        method: str,
        payload: Mapping[str, Any],
        *,
        request_id: str | None = None,
        timeout_s: float | None = None,
    ) -> Mapping[str, Any]:
        validate_method(Domain.EXEC, method)
        rid = request_id or make_request_id(
            self.bridge_id, self.account_id, str(payload.get("client_order_id", method)), method
        )
        try:
            response = self.transport.request_response(
                method,
                payload,
                request_id=rid,
                timeout_s=self.rpc_timeout_sec if timeout_s is None else timeout_s,
            )
        except TimeoutError:
            if method not in {"order_stock", "cancel_order_stock", "cancel_order_stock_sysid"}:
                # 只读查询没有待判定的副作用；不得额外查 outcome 耗尽对账总预算。
                raise
            outcome = self.get_request_outcome(rid)
            if outcome.is_not_executed:
                return {"request_id": rid, "status": "NOT_EXECUTED", "outcome": outcome}
            self._remember_outcome(rid, outcome)
            raise UnknownOutcome(
                f"request outcome is uncertain: {rid}",
                details={"request_id": rid, "outcome": outcome},
            ) from None
        return ensure_ok_response(response)

    def query_account_infos(self) -> list[AccountInfoDTO]:
        response = self._call("query_account_infos", {})
        rows = response.get(
            "accounts", response.get("data", response if isinstance(response, list) else [])
        )
        return [
            AccountInfoDTO(
                account_id=str(row.get("account_id", self.account_id)),
                account_type=str(row.get("account_type", "STOCK")),
                status=str(row.get("status", "")),
                raw=dict(row),
            )
            for row in rows
            if isinstance(row, Mapping)
        ]

    def query_stock_asset(self, account_id: str | None = None) -> AssetDTO:
        aid = account_id or self.account_id
        response = self._call("query_stock_asset", {"account_id": aid})
        data = response.get("asset", response)
        return AssetDTO(
            account_id=aid,
            cash=_dec(data.get("cash")),
            frozen_cash=_dec(data.get("frozen_cash")),
            market_value=_dec(data.get("market_value")),
            total_asset=_dec(data.get("total_asset")),
            raw=dict(data),
        )

    def query_stock_positions(self, account_id: str | None = None) -> list[PositionDTO]:
        aid = account_id or self.account_id
        response = self._call("query_stock_positions", {"account_id": aid})
        rows = response.get("positions", response.get("data", []))
        return [
            PositionDTO(
                account_id=aid,
                symbol=str(row.get("symbol", row.get("stock_code", ""))),
                volume=int(row.get("volume", row.get("持仓量", 0))),
                can_use_volume=int(row.get("can_use_volume", row.get("可用数量", 0))),
                open_price=_dec(row.get("open_price", row.get("avg_price"))),
                market_value=_dec(row.get("market_value")),
                raw=dict(row),
            )
            for row in rows
            if isinstance(row, Mapping)
        ]

    def query_stock_orders(
        self, account_id: str | None = None, *, timeout_s: float | None = None
    ) -> list[OrderDTO]:
        aid = account_id or self.account_id
        response = self._call("query_stock_orders", {"account_id": aid}, timeout_s=timeout_s)
        rows = response.get("orders", response.get("data", []))
        orders = [self._order_from(row, aid) for row in rows if isinstance(row, Mapping)]
        return self._enrich_order_volumes(orders, aid, timeout_s)

    def _enrich_order_volumes(
        self, orders: list[OrderDTO], account_id: str, timeout_s: float | None
    ) -> list[OrderDTO]:
        """柜台 ORDER 行缺委托量时，用同一柜台成交聚合补齐。

        2026-12-02 真机：大QMT ``query_stock_orders`` 只回 SysID/状态/价格，没有
        委托量；`OrderStatusReport.quantity=0` 被适配层丢弃 → NT 拿不到订单锚点，
        连带丢弃全部成交，启动对账报 "Unresolved positions ... generate_missing_orders
        is disabled" 中止。成交行自带数量且 SysID 与委托一致，用它补委托量是
        「用柜台自己的事实」补缺，不伪造数量；聚合不到的委托保持原值（仍会被丢弃，
        由上层 fail-closed 显示缺口）。
        """
        missing = [order for order in orders if order.volume <= 0]
        if not missing:
            return orders
        try:
            trades = self.query_stock_trades(account_id, timeout_s=timeout_s)
        except Exception:
            _log.warning("query_stock_orders: 委托缺数量，成交聚合补齐失败", exc_info=True)
            return orders
        filled: dict[str, int] = {}
        for trade in trades:
            key = str(trade.order_sysid or trade.order_id or "")
            if key:
                filled[key] = filled.get(key, 0) + int(trade.volume)
        enriched: list[OrderDTO] = []
        patched = 0
        for order in orders:
            if order.volume > 0:
                enriched.append(order)
                continue
            qty = filled.get(str(order.order_sysid or order.order_id or ""), 0)
            if qty > 0:
                patched += 1
                enriched.append(
                    replace(order, volume=qty, traded_volume=max(order.traded_volume, qty))
                )
            else:
                enriched.append(order)
        if patched:
            _log.warning(
                "query_stock_orders: %d/%d 笔委托缺委托量，已按柜台成交聚合补齐",
                patched,
                len(orders),
            )
        return enriched

    def query_stock_trades(
        self, account_id: str | None = None, *, timeout_s: float | None = None
    ) -> list[TradeDTO]:
        aid = account_id or self.account_id
        response = self._call("query_stock_trades", {"account_id": aid}, timeout_s=timeout_s)
        rows = response.get("trades", response.get("data", []))
        return [self._trade_from(row, aid) for row in rows if isinstance(row, Mapping)]

    def bind_data_health_provider(self, provider: Any | None) -> None:
        """绑定 MiniQMT 行情客户端的只读健康事实源。"""
        self._data_health_provider = provider

    def _data_health(self) -> str:
        """读取行情域健康状态；无法判定时返回 ``UNKNOWN``。"""
        provider = self._data_health_provider
        if provider is None:
            return "UNKNOWN"
        # BigQMT DataPort 只能服务只读备援，不能成为 MiniQMT 行情事实源。
        if isinstance(provider, BigQmtRpcDataPort):
            return "UNKNOWN"

        # 允许上游提供一个纯快照函数，避免执行端反向调用 DataPort 业务方法。
        for name in ("data_health", "get_data_health"):
            value = getattr(provider, name, None)
            if callable(value):
                try:
                    value = value()
                except Exception:
                    return "UNKNOWN"
            if value is not None:
                state = _health_state_value(value)
                return state if state is not None else "UNKNOWN"

        status = getattr(provider, "get_subscription_status", None)
        if callable(status):
            try:
                snapshot = status()
            except Exception:
                return "UNKNOWN"
            if isinstance(snapshot, Mapping):
                state = _health_state_value(snapshot)
                if state is not None:
                    return state

        observation = getattr(provider, "observation", None)
        if observation is None:
            health = getattr(provider, "health", None)
            observation = getattr(health, "observation", None)
        state = _health_state_value(observation)
        if state is not None:
            return state

        # 只有连接布尔值不能证明收到新鲜行情，不能据此放行。
        return "UNKNOWN"

    @staticmethod
    def _requires_fresh_quote(payload: Mapping[str, Any]) -> bool:
        """显式需求只能加强准入；市价/最新价不能被 False 标记降级。"""
        explicit = payload.get("requires_fresh_data")
        if explicit:
            return True
        order_type = payload.get("order_type")
        if isinstance(order_type, str):
            if order_type.strip().upper() in {"MARKET", "BEST5"}:
                return True
        elif order_type in (1102, 1103):
            return True
        # 官方 xttrader.md「报价类型」：11 为 FIX_PRICE；其余最新价及
        # 沪深市价类型均依赖行情。不要把 facade 默认 order_type=1101
        # 当成显式限价事实，也不猜测各 SDK 版本的市价常量枚举。
        price_type = payload.get("price_type")
        return price_type is not None and price_type != 11

    def submit(
        self,
        order: Mapping[str, Any] | None = None,
        *,
        requires_fresh_data: bool | None = None,
        **kwargs: Any,
    ) -> ExecutionResponse:
        payload = dict(order or {})
        payload.update(kwargs)
        requires_fresh_data = bool(requires_fresh_data) or self._requires_fresh_quote(payload)
        # 该字段只属于通道准入上下文，不得泄漏到 bridge wire payload。
        payload.pop("requires_fresh_data", None)
        client_order_id = str(payload.get("client_order_id") or payload.get("order_remark") or "")
        if not client_order_id:
            raise ValidationError("client_order_id is required for idempotent submit")
        self._require_admission("submit", requires_fresh_data=bool(requires_fresh_data))
        request_id = make_request_id(
            self.bridge_id, self.account_id, client_order_id, "order_stock"
        )
        self._remember_pending(client_order_id, request_id)
        response = self._call("order_stock", payload, request_id=request_id)
        return self._execution_response(response, request_id)

    def order_stock(self, *args: Any, **kwargs: Any) -> ExecutionResponse:
        if args and isinstance(args[0], Mapping):
            return self.submit(args[0], **kwargs)
        return self.submit(**kwargs)

    def cancel(
        self, client_order_id: str, *, order_id: str | None = None, **kwargs: Any
    ) -> ExecutionResponse:
        self._require_admission("cancel")
        parent_request_id = self._pending.get(client_order_id) or make_request_id(
            self.bridge_id, self.account_id, client_order_id, "order_stock"
        )
        operation_id = make_operation_id(parent_request_id, "cancel_order_stock")
        payload = {"client_order_id": client_order_id, "order_id": order_id, **kwargs}
        payload = {k: v for k, v in payload.items() if v is not None}
        response = self._call("cancel_order_stock", payload, request_id=operation_id)
        result = self._execution_response(response, operation_id)
        return ExecutionResponse(
            result.request_id,
            result.status,
            result.result,
            result.order_id,
            operation_id,
            result.message,
        )

    def cancel_order_stock(self, *args: Any, **kwargs: Any) -> ExecutionResponse:
        client_order_id = str(kwargs.pop("client_order_id", args[0] if args else ""))
        return self.cancel(client_order_id, **kwargs)

    def cancel_order_stock_sysid(self, sysid: str, **kwargs: Any) -> ExecutionResponse:
        self._require_admission("cancel")
        payload = {"sysid": sysid, **kwargs}
        operation_id = make_operation_id(
            make_request_id(self.bridge_id, self.account_id, sysid, "order_stock"),
            "cancel_order_stock_sysid",
        )
        response = self._call("cancel_order_stock_sysid", payload, request_id=operation_id)
        return self._execution_response(response, operation_id)

    def get_request_outcome(self, request_id: str) -> RequestOutcomeDTO:
        validate_method(Domain.EXEC, "get_request_outcome")
        response = self.transport.request_response(
            "get_request_outcome",
            {"request_id": request_id},
            request_id=make_request_id(
                self.bridge_id, self.account_id, request_id, "get_request_outcome"
            ),
            timeout_s=self.rpc_timeout_sec,
        )
        data = response.get("outcome", response)
        outcome = RequestOutcomeDTO(
            request_id=request_id,
            status=str(data.get("status", "UNKNOWN")),
            order_id=data.get("order_id"),
            message=str(data.get("message", "")),
            operation_id=data.get("operation_id"),
            raw=dict(data),
        )
        self._remember_outcome(request_id, outcome)
        return outcome

    def poll_events(self, *, count: int = 100, block_ms: int = 0, claim: bool = False) -> int:
        # 给缺号预留一个槽，避免远期回报填满缓存后再也读不到前序回报。
        self._current_epoch_page_full = False
        room = _EXECUTION_EVENT_BUFFER_LIMIT - len(self._event_buffer)
        read_count = min(count, (room - 1) // 2)
        if read_count > 0:
            for kind in self._deferred_event_streams:
                self._pending_event_cursors[kind] = "0-0"
            self._deferred_event_streams.clear()
            self._read_event_buffer(count=read_count, block_ms=block_ms, claim=claim)
        elif count > 0 and self._waiting_for_sequence is not None:
            self._read_event_buffer(
                count=1, block_ms=0, claim=False, wanted=self._waiting_for_sequence[:2]
            )
        total = self._dispatch_ordered_events()
        self._replaying_pending_events = bool(
            self._pending_event_cursors
            or self._deferred_event_streams
            or self._transition_deferred_streams
        )
        return total

    def _read_stream_events(
        self, stream: str, kind: str, *, count: int, block_ms: int, claim: bool
    ) -> list[StreamEntry]:
        cursor = self._pending_event_cursors.get(kind)
        if cursor is not None and not claim:
            entries = self.transport.read_events(
                stream, event_kind=kind, count=count, pending_after=cursor
            )
            if entries:
                return entries
            del self._pending_event_cursors[kind]
        return self.transport.read_events(
            stream, event_kind=kind, count=count, block_ms=block_ms, claim=claim
        )

    def _read_event_buffer(
        self, *, count: int, block_ms: int, claim: bool, wanted: tuple[str, int] | None = None
    ) -> None:
        for kind in ("order", "trade"):
            stream = self.transport.event_stream(kind)
            entries = self._read_stream_events(
                stream, kind, count=count, block_ms=block_ms, claim=claim
            )
            for entry in entries:
                try:
                    envelope = WireEnvelope.decode(entry.payload)
                    self._validate_event(envelope, kind)
                    dto = (
                        self._order_from(envelope.payload, self.account_id, envelope)
                        if kind == "order"
                        else self._trade_from(envelope.payload, self.account_id, envelope)
                    )
                except Exception as exc:
                    self.health.mark_error(exc)
                    self.transport.ack(stream, entry.entry_id, event_kind=kind)
                    continue
                if envelope.epoch == self.health.observation.epoch and (
                    len(entries) == count or kind in self._pending_event_cursors
                ):
                    self._current_epoch_page_full = True
                if envelope.epoch == self.health.observation.epoch and (
                    self._first_sequence is not None
                    and self._first_sequence <= envelope.seq <= self.health.last_seq
                ):
                    self.transport.ack(stream, entry.entry_id, event_kind=kind)
                    continue
                position = (envelope.epoch, envelope.seq)
                previous = self._event_buffer.get(position)
                if previous is not None:
                    if previous.kind != kind or previous.envelope != envelope:
                        reason = f"conflicting execution event sequence {envelope.seq}"
                        self.health.mark_error(reason)
                        del self._event_buffer[position]
                        raise ValidationError(reason)
                    if (previous.entry.stream, previous.entry.entry_id) != (stream, entry.entry_id):
                        self.transport.ack(stream, entry.entry_id, event_kind=kind)
                    continue
                if wanted is not None and position != wanted:
                    # 暂缺空位时让非前序回报留在 Redis 待确认列表，释放空间再重放。
                    self._deferred_event_streams.add(kind)
                    continue
                self._event_buffer[position] = _BufferedEvent(kind, entry, envelope, dto)
            if entries and kind in self._pending_event_cursors and not claim:
                self._pending_event_cursors[kind] = entries[-1].entry_id

    def _dispatch_ordered_events(self) -> int:
        total = 0
        epochs = dict.fromkeys(epoch for epoch, _ in self._event_buffer)
        current = self.health.observation.epoch
        rank = {epoch: index for index, epoch in enumerate(epochs)}
        positions = sorted(
            self._event_buffer,
            key=lambda key: (
                key[0] not in self._retired_sequences,
                key[0] != current,
                rank[key[0]],
                key[1],
            ),
        )
        for position in positions:
            event = self._event_buffer[position]
            observed = self.health.observation
            epoch, seq = position
            retired_sequence = self._retired_sequences.get(epoch)
            if retired_sequence is not None:
                if retired_sequence[0] <= seq <= retired_sequence[1]:
                    self.transport.ack(
                        event.entry.stream, event.entry.entry_id, event_kind=event.kind
                    )
                    del self._event_buffer[position]
                    continue
                if self._confirmed_missing != position:
                    self._confirmed_missing = position
                    self.health.mark_gap(f"uncovered execution sequence {seq} from a retired epoch")
                return total
            same_epoch = epoch == observed.epoch
            transitioning = bool(observed.epoch and not same_epoch)
            if transitioning and self._current_epoch_page_full:
                self._checking_initial_epoch = epoch
                # 旧代还有可能有下一页，只保留新代首个候选，其余仍由 Redis 保存。
                for buffered_position in tuple(self._event_buffer):
                    if buffered_position[0] != current and buffered_position != position:
                        delayed = self._event_buffer.pop(buffered_position)
                        self._transition_deferred_streams.add(delayed.kind)
                return total
            if (
                self._connected
                and self._checking_initial_epoch != epoch
                and ((self._first_sequence is None and seq > 1) or transitioning)
            ):
                # 换代先再读两流，给旧代尾页和新代前序回报一个读取机会。
                self._checking_initial_epoch = epoch
                return total
            if same_epoch and self._first_sequence is not None and seq < self._first_sequence:
                if self._confirmed_missing != position:
                    self._confirmed_missing = position
                    self.health.mark_gap(
                        f"execution event {event.envelope.seq} precedes the verified sequence "
                        f"{self._first_sequence}"
                    )
                return total
            expected = self.health.last_seq + 1 if same_epoch else 1
            if self._first_sequence is not None and expected < seq:
                # 先等下一轮两路读取，超时才让既有健康机确认真正的缺口。
                now = monotonic_ns()
                waiting = self._waiting_for_sequence
                if waiting is None or waiting[:2] != (epoch, expected):
                    waiting = self._waiting_for_sequence = (epoch, expected, now)
                if self._confirmed_missing != waiting[:2] and (
                    now - waiting[2] >= self.health.heartbeat_interval_ns
                    or len(self._event_buffer) + 2 >= _EXECUTION_EVENT_BUFFER_LIMIT
                ):
                    self._confirmed_missing = waiting[:2]
                    self.health.mark_gap(f"sequence gap {expected - 1}->{event.envelope.seq}")
                return total
            total += self._dispatch_event(event)
            del self._event_buffer[position]
            if self._confirmed_missing == position:
                self._confirmed_missing = None
            if transitioning and self._transition_deferred_streams:
                self._deferred_event_streams.update(self._transition_deferred_streams)
                self._transition_deferred_streams.clear()
                return total
        self._waiting_for_sequence = None
        self._checking_initial_epoch = None
        return total

    def _dispatch_event(self, event: _BufferedEvent) -> int:
        kind, entry, envelope = event.kind, event.entry, event.envelope
        event_key = (self.health.domain, entry.stream, envelope.epoch, envelope.event_id)
        current_epoch = self.health.observation.epoch
        first_seq = self._first_sequence if envelope.epoch == current_epoch else None
        if first_seq is not None and envelope.seq <= self.health.last_seq:
            self.transport.ack(entry.stream, entry.entry_id, event_kind=kind)
            return 0
        if event_key not in self._seen_events:
            try:
                for callback in tuple(self._callbacks[kind]):
                    callback(event.dto)
            except Exception as exc:
                self.health.mark_error(exc)
                raise
            self._seen_events.add(event_key)
        retired = self._retired_sequences
        if first_seq is None:
            first_seq = envelope.seq
            if self._first_sequence is not None and current_epoch != envelope.epoch:
                retired = {**retired, current_epoch: (self._first_sequence, self.health.last_seq)}
        try:
            self.transport.advance_execution_sequence(
                (envelope.epoch, first_seq, envelope.seq, entry.entry_id, retired)
            )
        except Exception as exc:
            self.health.mark_error(exc)
            raise
        self._first_sequence = first_seq
        self._retired_sequences = retired
        self.health.mark_event(
            event_id=envelope.event_id,
            seq=envelope.seq,
            epoch=envelope.epoch,
            emitted_ts_ns=envelope.emitted_ts_ns,
            cursor=entry.entry_id,
            stream=entry.stream,
        )
        self.transport.ack(entry.stream, entry.entry_id, event_kind=kind)
        return 1

    def complete_recovery(
        self, *, epoch: str | None = None, cursor: str | None = None
    ) -> TransportObservation:
        """由执行 client 在快照/UNKNOWN 对账屏障完成后解除恢复状态。"""
        if self._confirmed_missing is None:
            if epoch is not None and epoch != self.health.observation.epoch:
                self._first_sequence = None
            self.health.mark_recovered(epoch=epoch, cursor=cursor)
        return self.observation

    def _validate_event(self, envelope: WireEnvelope, kind: str) -> None:
        if envelope.domain is not Domain.EXEC or envelope.schema_version != SCHEMA_VERSION:
            raise ValidationError("invalid execution event envelope")
        if envelope.bridge_id != self.bridge_id or envelope.account_id != self.account_id:
            raise ValidationError("bridge/account mismatch")
        if (
            kind == "order"
            and not envelope.payload.get("order_id")
            and not envelope.payload.get("order_sysid")
            and not envelope.payload.get("client_order_id")
        ):
            raise ValidationError("order event requires order_id or client_order_id")
        if kind == "trade" and not envelope.payload.get("trade_id"):
            raise ValidationError("trade event requires trade_id")

    def _require_admission(self, operation: str, *, requires_fresh_data: bool = False) -> None:
        observation = self.observation
        context = ChannelAdmissionContext(
            bridge_id=self.bridge_id,
            account_id=self.account_id,
            client_id=self.client_id,
            execution_health=observation.state.value,
            data_health=self._data_health() if requires_fresh_data else "UNKNOWN",
            capabilities=observation.capabilities,
            requires_fresh_data=requires_fresh_data,
            operation=operation,
        )
        decision = self.admission.admit(context, operation=operation)
        if not decision.allowed:
            reason = f"{observation.state.value}: {observation.last_error or 'no detail'}"
            raise ExecutionAdmissionDenied(
                f"execution admission denied: {decision.rule_id} (exec={reason})",
                code=decision.rule_id,
                details={
                    "cause": decision.cause,
                    "operation": operation,
                    "execution_state": observation.state.value,
                    "execution_reason": observation.last_error,
                },
            )

    def _execution_response(
        self, response: Mapping[str, Any], request_id: str
    ) -> ExecutionResponse:
        result = response.get("result", response.get("data"))
        return ExecutionResponse(
            request_id=request_id,
            status=str(
                response.get("status", "ACCEPTED" if response.get("ok", True) else "REJECTED")
            ),
            result=result,
            order_id=response.get("order_id"),
            operation_id=response.get("operation_id"),
            message=str(response.get("message", response.get("error", ""))),
        )

    @staticmethod
    def _order_from(
        row: Mapping[str, Any], account_id: str, envelope: WireEnvelope | None = None
    ) -> OrderDTO:
        return OrderDTO(
            account_id=str(row.get("account_id") or account_id),
            symbol=str(row.get("symbol", row.get("stock_code", ""))),
            order_id=str(row.get("order_id") or row.get("order_sysid") or ""),
            client_order_id=str(row.get("client_order_id") or row.get("order_remark") or ""),
            order_status=str(row.get("order_status", row.get("status", ""))),
            order_type=str(row.get("order_type", "")),
            side=str(row.get("side", "")),
            price=_dec(row.get("price")),
            volume=int(row.get("volume", row.get("order_volume", 0))),
            traded_volume=int(row.get("traded_volume", 0)),
            order_seq=int(row.get("order_seq", envelope.seq if envelope else 0)),
            event_id=envelope.event_id if envelope else str(row.get("event_id", "")),
            raw=dict(row),
        )

    @staticmethod
    def _trade_from(
        row: Mapping[str, Any], account_id: str, envelope: WireEnvelope | None = None
    ) -> TradeDTO:
        return TradeDTO(
            account_id=str(row.get("account_id") or account_id),
            symbol=str(row.get("symbol", row.get("stock_code", ""))),
            trade_id=str(row.get("trade_id", row.get("traded_id", ""))),
            order_id=str(row.get("order_id") or row.get("order_sysid") or ""),
            client_order_id=str(row.get("client_order_id") or row.get("order_remark") or ""),
            side=str(row.get("side", "")),
            price=_dec(row.get("price", row.get("traded_price"))),
            volume=int(row.get("volume", row.get("traded_volume", 0))),
            trade_ts_ns=int(row.get("trade_ts_ns", envelope.emitted_ts_ns if envelope else 0)),
            event_id=envelope.event_id if envelope else str(row.get("event_id", "")),
            raw=dict(row),
        )


def _dec(value: Any):
    from decimal import Decimal

    if value is None:
        return Decimal("0")
    try:
        result = Decimal(str(value))
    except Exception as exc:
        raise ValidationError(f"invalid decimal value: {value!r}") from exc
    if not result.is_finite():
        raise ValidationError("decimal value must be finite")
    return result


def _health_state_value(value: Any) -> str | None:
    """归一化行情健康快照中的状态字段。"""
    if isinstance(value, Mapping):
        # 局部订阅丢失/待恢复和全推订阅失败均优先于全推近期有回调。
        if (
            value.get("subscriptions_lost")
            or value.get("pending_resubscribe")
            or value.get("whole_market_failed")
        ):
            return HealthState.STALE.value
        for key in ("data_health", "health", "state", "whole_quote_state"):
            if key in value:
                state = _health_state_value(value[key])
                return state if state is not None else "UNKNOWN"
        return None
    if value is None:
        return None
    state = getattr(value, "state", value)
    if isinstance(state, HealthState):
        return state.value
    if not isinstance(state, str):
        return None
    text = state.strip().upper()
    if text == "UNKNOWN":
        return text
    return text if text in {item.value for item in HealthState} else None


ExecutionPort = BigQmtRpcExecutionPort

__all__ = ["BigQmtRpcExecutionPort", "ExecutionPort", "ExecutionResponse"]
