"""BigQMT 行情端口。"""

from __future__ import annotations

from collections import deque
from time import time_ns
from typing import Any, Callable, Iterable, Mapping, Sequence

from .dto import (
    DividendFactorsDTO,
    HistoryBarDTO,
    HolderNumDTO,
    InstrumentDetailDTO,
    LonghubangDTO,
    NorthFinanceDTO,
    PeriodBarDTO,
    QuoteDTO,
    SnapshotDTO,
    SubscriptionDTO,
    Top10HolderDTO,
)
from .health import HealthMonitor, HealthState, TransportObservation
from .protocol import (
    Domain,
    SCHEMA_VERSION,
    UnsupportedCapability,
    ValidationError,
    WireEnvelope,
    ensure_ok_response,
    make_request_id,
    validate_method,
)
from .redis_transport import RedisStreamsTransport, StreamEntry


class BigQmtRpcDataPort:
    """只负责行情/合约/公司行为 RPC，不触碰交易端口或官方 xtquant。"""

    def __init__(
        self,
        transport: RedisStreamsTransport,
        *,
        bridge_id: str | None = None,
        account_id: str | None = None,
        client_id: str | None = None,
        queue_size: int = 2048,
        freshness_ns: int = 5_000_000_000,
        stale_sec: float | None = None,
        heartbeat_sec: float = 1.0,
        recovery_timeout_sec: float = 15.0,
        reconnect_backoff_sec: Iterable[float] = (0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
    ) -> None:
        self.transport = transport
        self.bridge_id = bridge_id or transport.bridge_id
        self.account_id = account_id or transport.account_id
        self.client_id = client_id or transport.client_id
        if stale_sec is not None:
            freshness_ns = max(1, int(float(stale_sec) * 1e9))
        self.heartbeat_sec = max(0.001, float(heartbeat_sec))
        self.recovery_timeout_sec = max(0.001, float(recovery_timeout_sec))
        self.reconnect_backoff_sec = tuple(
            max(0.0, float(value)) for value in reconnect_backoff_sec
        ) or (0.5,)
        self.health = HealthMonitor(
            domain="data",
            freshness_ns=freshness_ns,
            heartbeat_interval_ns=int(self.heartbeat_sec * 1e9),
            recovery_timeout_ns=int(self.recovery_timeout_sec * 1e9),
        )
        self._queue: deque[tuple[StreamEntry, WireEnvelope, str]] = deque(maxlen=queue_size)
        self._queue_size = queue_size
        self._callbacks: list[Callable[[QuoteDTO], Any]] = []
        self._subscriptions: dict[str, SubscriptionDTO] = {}
        # bridge 逐标订阅会回一组 subscription_id；统一按组记录，退订时整组退。
        self._subscription_groups: dict[str, tuple[str, ...]] = {}
        self._epoch = ""
        self._seq = 0
        self._connected = False
        self._last_quotes: dict[str, QuoteDTO] = {}

    @property
    def observation(self) -> TransportObservation:
        return self.health.observation

    @property
    def connected(self) -> bool:
        return self._connected

    def connect(self, *, required_capabilities: Iterable[str] = ()) -> TransportObservation:
        self.health.set_state(HealthState.CONNECTING)
        try:
            capabilities = self.transport.connect()
            if required_capabilities and hasattr(self.transport, "handshake"):
                capabilities = self.transport.handshake(required_capabilities=required_capabilities)
            self.health.connected(epoch=self._epoch, capabilities=set(capabilities))
            if required_capabilities and not self.health.capability_probe(
                set(capabilities), set(required_capabilities)
            ):
                raise UnsupportedCapability(str(self.health.observation.last_error))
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
        """Probe the bridge without touching subscription or business state."""
        if not self._connected:
            return self.observation
        request_id = make_request_id(
            self.bridge_id, self.account_id, self.client_id, "data_heartbeat"
        )
        try:
            response = self.transport.request_response(
                "ping",
                {"domain": Domain.DATA.value},
                request_id=request_id,
                timeout_s=self.heartbeat_sec if timeout_s is None else timeout_s,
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

    def get_subscription_status(self) -> dict[str, Any]:
        """返回 backend-neutral 订阅/健康快照，供引擎观测层消费。"""
        return {
            "connected": self._connected,
            "health": self.observation.state.value,
            "epoch": self.observation.epoch,
            "subscriptions": len(self._subscriptions),
            "gap_count": self.health.gap_count,
            "overflow_count": self.health.overflow_count,
        }

    def reset_subscription_state(self) -> None:
        """重连前丢弃旧 bridge 会话的 subscription_id。"""
        self._subscriptions.clear()
        self._subscription_groups.clear()

    def get_last_quote_ts_event_ns(self, symbol: str | None = None) -> int:
        """返回最近一笔桥接行情的源时间戳；无数据返回 0。"""
        if symbol:
            quote = self._last_quotes.get(str(symbol))
            return int(quote.source_ts_ns) if quote else 0
        return max((int(quote.source_ts_ns) for quote in self._last_quotes.values()), default=0)

    def has_received_tick(self) -> bool:
        return bool(self._last_quotes)

    def get_last_tick_age_seconds(self) -> float:
        if not self._last_quotes:
            return 0.0
        latest_recv = max(int(quote.recv_ts_ns) for quote in self._last_quotes.values())
        return max(0.0, (time_ns() - latest_recv) / 1_000_000_000)

    def register_quote_callback(self, callback: Callable[[QuoteDTO], Any]) -> None:
        if callback not in self._callbacks:
            self._callbacks.append(callback)

    def unregister_quote_callback(self, callback: Callable[[QuoteDTO], Any]) -> None:
        if callback in self._callbacks:
            self._callbacks.remove(callback)

    def subscribe_quote(
        self, symbols: Iterable[str], *, callback: Callable[[QuoteDTO], Any] | None = None
    ) -> SubscriptionDTO:
        if callback is not None:
            self.register_quote_callback(callback)
        symbols_tuple = tuple(dict.fromkeys(str(s) for s in symbols if str(s)))
        if not symbols_tuple:
            raise ValidationError("at least one symbol is required")
        validate_method(Domain.DATA, "subscribe_quote")
        request_id = make_request_id(
            self.bridge_id, self.account_id, ",".join(symbols_tuple), "subscribe_quote"
        )
        response = ensure_ok_response(
            self.transport.request_response(
                "subscribe_quote", {"symbols": list(symbols_tuple)}, request_id=request_id
            )
        )
        if response.get("accepted") is False:
            self.health.mark_error(str(response.get("error", "subscription rejected")))
            raise ValidationError(str(response.get("error", "subscription rejected")))
        subscription_ids, entries = _subscription_entries(response, symbols_tuple, request_id)
        epoch = str(response.get("epoch", self._epoch))
        seq = int(response.get("seq", self._seq))
        # bridge 逐标订阅时每个标的各有一个订阅号；按订阅号登记其真正覆盖的标的，
        # 禁止把整组标的挂到每个订阅号上（记录未订阅标的）。
        for subscription_id, entry_symbols in entries:
            self._subscriptions[subscription_id] = SubscriptionDTO(
                subscription_id=subscription_id,
                symbols=entry_symbols,
                epoch=epoch,
                seq=seq,
                accepted=True,
            )
            self._subscription_groups[subscription_id] = subscription_ids
        self._epoch = epoch or self._epoch
        self._seq = seq
        self.health.connected(epoch=self._epoch, capabilities=self.health.observation.capabilities)
        return SubscriptionDTO(
            subscription_id=subscription_ids[0],
            symbols=symbols_tuple,
            epoch=epoch,
            seq=seq,
            accepted=True,
        )

    def subscribe_whole_quote(
        self, *, callback: Callable[[QuoteDTO], Any] | None = None
    ) -> SubscriptionDTO:
        """全推订阅端口；本期未接线（生产 BigQMT 行情只走逐标 ``subscribe_quote``）。

        bridge 侧要求显式市场/合约代码，而本方法尚不携带 codes，调用会以
        ``ok=false`` 被 fail-closed，绝不伪装成功。接线时需先确定 codes 来源。
        """
        if callback is not None:
            self.register_quote_callback(callback)
        validate_method(Domain.DATA, "subscribe_whole_quote")
        request_id = make_request_id(self.bridge_id, self.account_id, "*", "subscribe_whole_quote")
        response = ensure_ok_response(
            self.transport.request_response("subscribe_whole_quote", {}, request_id=request_id)
        )
        return self._subscription_from_response(response, ("*",), request_id)

    def _subscription_from_response(
        self, response: Mapping[str, Any], symbols: tuple[str, ...], request_id: str
    ) -> SubscriptionDTO:
        if response.get("accepted") is False:
            raise ValidationError(str(response.get("error", "subscription rejected")))
        subscription_ids, entries = _subscription_entries(response, symbols, request_id)
        epoch = str(response.get("epoch", self._epoch))
        seq = int(response.get("seq", self._seq))
        for subscription_id, entry_symbols in entries:
            self._subscriptions[subscription_id] = SubscriptionDTO(
                subscription_id=subscription_id,
                symbols=entry_symbols,
                epoch=epoch,
                seq=seq,
                accepted=True,
            )
            self._subscription_groups[subscription_id] = subscription_ids
        self._epoch = epoch or self._epoch
        self._seq = seq
        return SubscriptionDTO(
            subscription_id=subscription_ids[0],
            symbols=symbols,
            epoch=epoch,
            seq=seq,
            accepted=True,
        )

    def unsubscribe_quote(self, subscription_id: str) -> bool:
        validate_method(Domain.DATA, "unsubscribe_quote")
        group = self._subscription_groups.pop(str(subscription_id), None)
        targets = group or (str(subscription_id),)
        ok = True
        for target in targets:
            request_id = make_request_id(
                self.bridge_id, self.account_id, target, "unsubscribe_quote"
            )
            response = self.transport.request_response(
                "unsubscribe_quote", {"subscription_id": target}, request_id=request_id
            )
            self._subscriptions.pop(target, None)
            self._subscription_groups.pop(target, None)
            ok = ok and bool(response.get("ok", response.get("accepted", True)))
        return ok

    def snapshot_quote(self, symbol: str) -> SnapshotDTO:
        validate_method(Domain.DATA, "snapshot_quote")
        request_id = make_request_id(self.bridge_id, self.account_id, symbol, "snapshot_quote")
        response = ensure_ok_response(
            self.transport.request_response(
                "snapshot_quote", {"symbol": symbol}, request_id=request_id
            )
        )
        payload = response.get("quote", response.get("data", response))
        if (
            isinstance(payload, Mapping)
            and symbol in payload
            and isinstance(payload[symbol], Mapping)
        ):
            payload = payload[symbol]
        if not isinstance(payload, Mapping) or not payload:
            raise ValidationError("snapshot response quote must be a non-empty object")
        quote = QuoteDTO.from_mapping(payload, recv_ts_ns=time_ns())
        # 空快照/错标不得产出 symbol=""、last=0、source_ts_ns=0 的 complete DTO。
        if quote.symbol != symbol:
            raise ValidationError(
                f"snapshot symbol mismatch: requested {symbol!r}, got {quote.symbol!r}"
            )
        if int(quote.source_ts_ns) <= 0:
            raise ValidationError("snapshot quote source_ts_ns must be positive")
        return SnapshotDTO(
            symbol=symbol,
            quote=quote,
            asof_ts_ns=int(response.get("asof_ts_ns", quote.source_ts_ns)),
            complete=True,
        )

    # SDK-compatible alias used by existing query seams.
    get_full_tick = snapshot_quote

    def get_instrument_detail(self, symbol: str) -> InstrumentDetailDTO:
        validate_method(Domain.DATA, "get_instrument_detail")
        request_id = make_request_id(
            self.bridge_id, self.account_id, symbol, "get_instrument_detail"
        )
        response = ensure_ok_response(
            self.transport.request_response(
                "get_instrument_detail", {"symbol": symbol}, request_id=request_id
            )
        )
        return InstrumentDetailDTO(
            symbol=symbol,
            exchange=str(response.get("exchange", "")),
            price_tick=_decimal_or_zero(
                response.get("price_tick", response.get("price_tick_size"))
            ),
            lot_size=int(response.get("lot_size", 100)),
            upper_limit=_decimal_or_none(response.get("upper_limit")),
            lower_limit=_decimal_or_none(response.get("lower_limit")),
            raw=dict(response),
        )

    def get_dividend_factors(self, symbol: str) -> DividendFactorsDTO:
        validate_method(Domain.DATA, "get_dividend_factors")
        request_id = make_request_id(
            self.bridge_id, self.account_id, symbol, "get_dividend_factors"
        )
        response = ensure_ok_response(
            self.transport.request_response(
                "get_dividend_factors", {"symbol": symbol}, request_id=request_id
            )
        )
        # 官方 get_divid_factors 返回 DataFrame，bridge 已摊平成因子记录列表；raw 必须是
        # 该列表本身，位置侧 apply_xtdata_factors 直接消费 records，零改动消费方。
        factors = response.get("factors")
        if factors is None:
            first = response.get("factor")
            factors = [first] if isinstance(first, Mapping) else []
        records = [dict(row) for row in factors if isinstance(row, Mapping)]
        first_row = records[0] if records else {}
        ex_date_value = first_row.get("ex_date")
        if ex_date_value is None:
            ex_date_value = first_row.get("time")
        if ex_date_value is None:
            ex_date_value = response.get("ex_date", "")
        return DividendFactorsDTO(
            symbol=symbol,
            ex_date=str(ex_date_value),
            # 官方字段 interest 是每股股利；cash/cash_dividend 兼容旧平铺响应。
            cash=_decimal_or_zero(
                first_row.get(
                    "interest",
                    first_row.get(
                        "cash",
                        response.get("cash", response.get("cash_dividend")),
                    ),
                )
            ),
            share_ratio=_decimal_or_zero(
                first_row.get(
                    "share_ratio",
                    first_row.get("stock_dividend", _share_ratio_of(first_row)),
                )
            ),
            raw=records,
        )

    # ------------------------------------------------------------------
    # HistoryPort 只读数据方法（SPEC: bigqmt_historyport_数据方法扩展_SPEC_20261103）
    # 请求/响应键以 qmt_bridge/bigqmt_stream_bridge_py36.py::dispatch_data 为准：
    # 响应统一是 {ok, rows, columns, records, truncated, ...}，行序列只取 records
    # （rows 是摊平后的总行数计数，不是行列表）。

    def period_query(
        self,
        symbol: str,
        *,
        period: str = "1d",
        start: str = "",
        end: str = "",
        count: int = 500,
        fields: Sequence[str] | None = None,
    ) -> list[PeriodBarDTO]:
        """查询 period 型历史/特色数据（K 线或涨停表现、公告、互动易等）。

        ``fields`` 仅为前向兼容保留：桥接端固定以 ``get_market_data_ex([], ...)``
        取全列，没有字段投影参数，故不下发（不向桥接端发送它不认的键）。
        ``period`` 的合法集合由桥接端白名单校验，客户端不复制第二份名单。
        """
        validate_method(Domain.DATA, "period_query")
        payload: dict[str, Any] = {
            "symbol": symbol,
            "period": period,
            "max_rows": _positive_count(count),
        }
        _put_dates(payload, start, end)
        request_id = make_request_id(
            self.bridge_id,
            self.account_id,
            _request_key(symbol, period, start, end),
            "period_query",
        )
        response = ensure_ok_response(
            self.transport.request_response("period_query", payload, request_id=request_id)
        )
        return [
            PeriodBarDTO.from_mapping(record, symbol=symbol, period=period)
            for record in _history_records(response)
        ]

    def history_data(
        self,
        symbol: str,
        *,
        period: str = "1d",
        start: str = "",
        end: str = "",
        count: int = 500,
    ) -> list[HistoryBarDTO]:
        """查询标准 K 线（``1m/5m/15m/30m/60m/1d/1w/1M``）。

        ``period`` 的合法集合由桥接端校验（``invalid_period`` fail-closed），客户端
        不复制第二份名单；``start``/``end`` 支持 ``YYYYMMDD`` 与 ``YYYYMMDDHHMMSS``，
        桥接端原样透传，分钟级区间可精确到时段。``records=[]`` 是合法空集。
        """
        validate_method(Domain.DATA, "history_data")
        payload: dict[str, Any] = {
            "symbol": symbol,
            "period": period,
            "max_rows": _positive_count(count),
        }
        _put_dates(payload, start, end)
        request_id = make_request_id(
            self.bridge_id,
            self.account_id,
            _request_key(symbol, period, start, end),
            "history_data",
        )
        response = ensure_ok_response(
            self.transport.request_response("history_data", payload, request_id=request_id)
        )
        return [
            HistoryBarDTO.from_mapping(record, symbol=symbol, period=period)
            for record in _history_records(response)
        ]

    def longhubang(
        self,
        *,
        start: str = "",
        end: str = "",
        count: int = 100,
        symbols: Sequence[str] | None = None,
    ) -> list[LonghubangDTO]:
        """龙虎榜。

        桥接端要求显式 ``stock_codes``（无标的直接回 ``invalid_request``），
        故在入参从简之上补可选 ``symbols``；不传则本地 fail-closed，
        不发一条注定被拒的 RPC。
        """
        validate_method(Domain.DATA, "longhubang")
        codes = tuple(dict.fromkeys(str(item) for item in symbols or () if str(item)))
        if not codes:
            raise ValidationError("longhubang requires at least one symbol")
        payload: dict[str, Any] = {
            "stock_codes": list(codes),
            "max_rows": _positive_count(count),
        }
        _put_dates(payload, start, end)
        request_id = make_request_id(
            self.bridge_id, self.account_id, _request_key(*codes), "longhubang"
        )
        response = ensure_ok_response(
            self.transport.request_response("longhubang", payload, request_id=request_id)
        )
        default_symbol = codes[0] if len(codes) == 1 else ""
        return [
            LonghubangDTO.from_mapping(record, symbol=default_symbol)
            for record in _history_records(response)
        ]

    def north_finance(self, *, period: str = "1d", count: int = 100) -> list[NorthFinanceDTO]:
        """北向资金（period 只允许 ``1d``/``1m``，由桥接端校验）。"""
        validate_method(Domain.DATA, "north_finance")
        payload: dict[str, Any] = {"period": period, "max_rows": _positive_count(count)}
        request_id = make_request_id(
            self.bridge_id, self.account_id, _request_key(period or "1d"), "north_finance"
        )
        response = ensure_ok_response(
            self.transport.request_response("north_finance", payload, request_id=request_id)
        )
        return [
            NorthFinanceDTO.from_mapping(record, period=period)
            for record in _history_records(response)
        ]

    def holder_num(self, symbol: str) -> HolderNumDTO | None:
        """股东户数；桥接端正常空集时返回 ``None``（空 ≠ 失败）。"""
        validate_method(Domain.DATA, "holder_num")
        payload: dict[str, Any] = {"symbol": symbol}
        request_id = make_request_id(self.bridge_id, self.account_id, symbol, "holder_num")
        response = ensure_ok_response(
            self.transport.request_response("holder_num", payload, request_id=request_id)
        )
        return HolderNumDTO.from_records(_history_records(response), symbol=symbol)

    def top10_holder(self, symbol: str) -> list[Top10HolderDTO]:
        """十大股东。

        桥接端要求 ``data_name`` ∈ {holder, flow_holder}；本期固定 ``holder``
        （十大股东），十大流通股东待有消费方时再加 keyword 暴露。
        """
        validate_method(Domain.DATA, "top10_holder")
        payload: dict[str, Any] = {"symbol": symbol, "data_name": _TOP10_HOLDER_DATA_NAME}
        request_id = make_request_id(self.bridge_id, self.account_id, symbol, "top10_holder")
        response = ensure_ok_response(
            self.transport.request_response("top10_holder", payload, request_id=request_id)
        )
        return [
            Top10HolderDTO.from_mapping(record, symbol=symbol)
            for record in _history_records(response)
        ]

    def poll(self, *, count: int = 100, block_ms: int = 0, claim: bool = False) -> int:
        """从行情 stream 读事件并入队；业务回调由 ``drain`` 执行。"""
        accepted = 0
        if count <= 0:
            return 0
        for event_kind in ("quote", "whole_quote"):
            stream = self.transport.event_stream(event_kind)
            entries = self.transport.read_events(
                stream, event_kind=event_kind, count=count, block_ms=block_ms, claim=claim
            )
            for entry in entries:
                try:
                    envelope = WireEnvelope.decode(entry.payload)
                    self._validate_event(envelope)
                except Exception as exc:
                    self.health.mark_error(exc)
                    self.transport.ack(stream, entry.entry_id, event_kind=event_kind)
                    continue
                if len(self._queue) >= self._queue_size:
                    self._queue.popleft()
                    self.health.mark_overflow()
                self._queue.append((entry, envelope, event_kind))
                accepted += 1
        return accepted

    def _validate_event(self, envelope: WireEnvelope) -> None:
        if envelope.domain is not Domain.DATA:
            raise ValidationError("data port received a non-data event")
        if envelope.schema_version != SCHEMA_VERSION:
            raise ValidationError(f"unsupported schema_version: {envelope.schema_version}")
        if envelope.bridge_id != self.bridge_id or envelope.account_id != self.account_id:
            raise ValidationError("bridge/account mismatch")
        source_ts_ns = envelope.payload.get("source_ts_ns")
        if not isinstance(source_ts_ns, int) or source_ts_ns <= 0:
            raise ValidationError("source_ts_ns is required")

    def drain(self, *, limit: int | None = None) -> int:
        emitted = 0
        while self._queue and (limit is None or emitted < limit):
            entry, envelope, event_kind = self._queue.popleft()
            if not self.health.mark_event(
                event_id=envelope.event_id,
                seq=envelope.seq,
                epoch=envelope.epoch,
                emitted_ts_ns=envelope.payload["source_ts_ns"],
                cursor=entry.entry_id,
                stream=entry.stream,
            ):
                self.transport.ack(entry.stream, entry.entry_id, event_kind=event_kind)
                continue
            try:
                quote = QuoteDTO.from_mapping(envelope.payload, recv_ts_ns=time_ns())
            except Exception as exc:
                self.health.mark_error(exc)
                self.transport.ack(entry.stream, entry.entry_id, event_kind=event_kind)
                continue
            self._last_quotes[quote.symbol] = quote
            for callback in tuple(self._callbacks):
                try:
                    callback(quote)
                except Exception as exc:
                    self.health.mark_error(exc)
            self.transport.advance_cursor(entry.entry_id)
            self.transport.ack(entry.stream, entry.entry_id, event_kind=event_kind)
            emitted += 1
        return emitted

    def poll_and_drain(
        self,
        *,
        limit: int | None = None,
        count: int = 100,
        block_ms: int = 0,
        claim: bool = False,
    ) -> int:
        """轮询两类行情事件后按 ``limit`` 执行回调。"""
        self.poll(count=count, block_ms=block_ms, claim=claim)
        return self.drain(limit=limit)

    def complete_recovery(
        self, *, epoch: str | None = None, cursor: str | None = None
    ) -> TransportObservation:
        """由 Data client 在订阅重放/快照重同步完成后解除恢复屏障。"""
        return self.health.mark_recovered(epoch=epoch, cursor=cursor)


#: 桥接端 ``top10_holder`` 的 ``data_name``：holder=十大股东，flow_holder=十大流通股东。
_TOP10_HOLDER_DATA_NAME = "holder"


def _put_dates(payload: dict[str, Any], start: str, end: str) -> None:
    """桥接端日期键是 ``start_time``/``end_time``（内部按日粒度截前 8 位）。"""
    if start:
        payload["start_time"] = start
    if end:
        payload["end_time"] = end


def _request_key(*parts: str) -> str:
    """把查询参数拼成 request_id 组件；空段用 '-' 占位，避免空组件被协议层拒绝。"""
    return ":".join(part if part else "-" for part in parts)


def _positive_count(count: int) -> int:
    """``count`` 映射到桥接端 ``max_rows``；非正数在客户端 fail-closed。

    桥接端对 ``max_rows<=0`` 会静默回落到默认 500，调用方无从察觉，故这里先拒。
    """
    if isinstance(count, bool):
        raise ValidationError(f"count must be a positive integer: {count!r}")
    try:
        value = int(count)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"count must be a positive integer: {count!r}") from exc
    if value <= 0:
        raise ValidationError(f"count must be a positive integer: {count!r}")
    return value


def _history_records(response: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """取 HistoryPort 响应里的 ``records`` 行序列。

    ``records=[]`` 是合法空集；缺 ``records`` 或形状不对则是协议不匹配，
    必须 fail-closed，不能静默当空结果（空 ≠ 失败 ≠ 缺字段）。
    """
    if "records" not in response:
        raise ValidationError("history response is missing records")
    raw_records = response["records"]
    if not isinstance(raw_records, (list, tuple)):
        raise ValidationError("history response records must be a sequence")
    records: list[Mapping[str, Any]] = []
    for item in raw_records:
        if not isinstance(item, Mapping):
            raise ValidationError("history response records must be objects")
        records.append(dict(item))
    return records


def _subscription_ids(response: Mapping[str, Any], request_id: str) -> tuple[str, ...]:
    """解出 bridge 的订阅号组；多标逐标订阅时每个标的一个订阅号。"""
    raw = response.get("subscription_ids")
    if isinstance(raw, (list, tuple)):
        ids = tuple(str(item) for item in raw if item is not None and str(item))
        if ids:
            return ids
    return (str(response.get("subscription_id", request_id)),)


def _subscription_entries(
    response: Mapping[str, Any], symbols: tuple[str, ...], request_id: str
) -> tuple[tuple[str, ...], list[tuple[str, tuple[str, ...]]]]:
    """把订阅号与各自真正覆盖的标的配对。

    逐标订阅时 bridge 回 ``subscription_ids`` 与按序对齐的 ``symbols``；旧 bridge
    只回单个订阅号时按整组标的登记。
    """
    subscription_ids = _subscription_ids(response, request_id)
    raw_symbols = response.get("symbols")
    if isinstance(raw_symbols, (list, tuple)) and len(raw_symbols) == len(subscription_ids):
        aligned = [str(item) if item is not None else "" for item in raw_symbols]
        if all(aligned):
            return subscription_ids, [
                (subscription_id, (symbol,))
                for subscription_id, symbol in zip(subscription_ids, aligned, strict=True)
            ]
    return subscription_ids, [(subscription_id, symbols) for subscription_id in subscription_ids]


def _share_ratio_of(row: Mapping[str, Any]) -> Any:
    """官方除权字段里每股送转比例 = stockBonus + stockGift。"""
    parts = []
    for name in ("stockBonus", "stockGift"):
        value = row.get(name)
        if value is None:
            continue
        parts.append(_decimal_or_zero(value))
    if not parts:
        return None
    total = parts[0]
    for item in parts[1:]:
        total += item
    return total


def _decimal_or_zero(value: Any):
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


def _decimal_or_none(value: Any):
    if value is None:
        return None
    return _decimal_or_zero(value)


DataPort = BigQmtRpcDataPort

__all__ = ["BigQmtRpcDataPort", "DataPort"]
