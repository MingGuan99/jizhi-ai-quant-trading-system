"""MiniQuote/xtdata 实时行情 provider。

该适配器只接收调用方显式注入的 ``xtdata`` 对象，不负责发现、拉起或切换
终端。实时主行情固定使用 ``miniquote_xtdata_realtime``；BigQMT 的 RPC
provider 不会从本模块隐式接管行情。
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from ..models import Coverage, DatasetRequest, DatasetResult, DatasetStatus, ErrorClass
from ..provider import PRIMARY_REALTIME_SOURCE_KIND, validate_realtime_profile

MINIQUOTE_REALTIME_CAPABILITIES = frozenset(
    {"data.quote", "data.snapshot", "connect", "subscribe", "whole_quote", "tick"}
)


def _result(
    request: DatasetRequest,
    *,
    provider_instance_id: str,
    status: DatasetStatus,
    reason_code: str,
    error_class: ErrorClass,
    data: Any = None,
    observed_n: int = 0,
    provenance: Mapping[str, Any] | None = None,
) -> DatasetResult:
    expected = max(len(request.symbols), 1)
    return DatasetResult.from_request(
        request,
        status=status,
        provider_id=PRIMARY_REALTIME_SOURCE_KIND,
        provider_instance_id=provider_instance_id,
        reason_code=reason_code,
        error_class=error_class,
        coverage=Coverage(observed_n, expected, observed_n / expected * 100.0, "symbols"),
        data=data,
        provenance={"source_kind": PRIMARY_REALTIME_SOURCE_KIND, **dict(provenance or {})},
    )


class MiniquoteRealtimeProvider:
    """xtdata 实时/快照薄适配。

    ``xtdata`` 的连接、全推和 tick 回调均必须由调用方提供；调用失败只返回
    ``MISSING``，不会自动创建 BigQMT fallback。主行情切换由
    :func:`select_realtime_provider` 负责显式选择。
    """

    provider_id = PRIMARY_REALTIME_SOURCE_KIND
    source_kind = PRIMARY_REALTIME_SOURCE_KIND

    def __init__(
        self,
        xtdata: Any,
        *,
        receipt: Mapping[str, object],
        provider_instance_id: str | None = None,
        stale_after_s: float = 15.0,
    ) -> None:
        validate_realtime_profile(self.source_kind, receipt, role="primary")
        if float(stale_after_s) <= 0:
            raise ValueError("stale_after_s 必须为正数")
        self.xtdata = xtdata
        self.provider_instance_id = provider_instance_id or (
            f"{self.provider_id}-{uuid.uuid4().hex[:10]}"
        )
        self.capabilities = MINIQUOTE_REALTIME_CAPABILITIES
        self._connected = False
        self._whole_quote_seq: int | None = None
        self._tick_count = 0
        self._last_tick_mono = 0.0
        self._last_error: str | None = None
        self._stale_after_s = float(stale_after_s)

    @property
    def connected(self) -> bool:
        return self._connected

    def connect(self) -> Mapping[str, Any]:
        method = getattr(self.xtdata, "connect", None)
        if not callable(method):
            raise RuntimeError("MiniQuote xtdata 缺少 connect()")
        try:
            result = method()
            if result is False:
                raise RuntimeError("MiniQuote xtdata.connect() 返回失败")
        except Exception as exc:
            self._connected = False
            self._last_error = str(exc)
            raise
        self._connected = True
        self._last_error = None
        return self.health_snapshot()

    def subscribe_whole_quote(
        self,
        markets: Sequence[str] = ("SH", "SZ", "BJ"),
        *,
        callback: Callable[[Any], None] | None = None,
    ) -> int:
        if not self._connected:
            raise RuntimeError("MiniQuote realtime provider 尚未 connect()")
        method = getattr(self.xtdata, "subscribe_whole_quote", None)
        if not callable(method):
            raise RuntimeError("MiniQuote xtdata 缺少 subscribe_whole_quote()")
        wrapped = self._on_tick if callback is None else self._wrap_callback(callback)
        sequence = method(list(markets), callback=wrapped)
        try:
            sequence_int = int(sequence)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"MiniQuote subscribe_whole_quote 返回非法序号: {sequence!r}"
            ) from exc
        # xtdata 文档约定订阅成功序号必须大于 0，0 也表示失败。
        if sequence_int <= 0:
            raise RuntimeError(f"MiniQuote subscribe_whole_quote 失败: {sequence!r}")
        self._whole_quote_seq = sequence_int
        return sequence_int

    def _wrap_callback(self, callback: Callable[[Any], None]) -> Callable[[Any], None]:
        def wrapped(payload: Any) -> None:
            self._record_tick(payload)
            callback(payload)

        return wrapped

    def _on_tick(self, payload: Any) -> None:
        self._record_tick(payload)

    def _record_tick(self, payload: Any) -> None:
        if payload is None:
            return
        self._tick_count += 1
        self._last_tick_mono = time.monotonic()

    def health_snapshot(self, *, now_mono: float | None = None) -> dict[str, Any]:
        now = time.monotonic() if now_mono is None else float(now_mono)
        age = None if self._last_tick_mono <= 0 else max(0.0, now - self._last_tick_mono)
        if not self._connected:
            state = "DISCONNECTED"
        elif self._whole_quote_seq is None:
            state = "CONNECTED"
        elif self._tick_count == 0:
            state = "SUBSCRIBED"
        elif age is not None and age > self._stale_after_s:
            state = "STALE"
        else:
            state = "HEALTHY"
        return {
            "provider_id": self.provider_id,
            "source_kind": self.source_kind,
            "state": state,
            "connected": self._connected,
            "whole_quote_active": self._whole_quote_seq is not None,
            "whole_quote_seq": self._whole_quote_seq,
            "tick_count": self._tick_count,
            "last_tick_age_s": age,
            "last_error": self._last_error,
        }

    def resolve(self, request: DatasetRequest) -> DatasetResult:
        if request.dataset not in {"quote", "snapshot", "stock_snapshot"}:
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_NOT_DECLARED",
                error_class=ErrorClass.CONTRACT,
            )
        if request.fill_data:
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="FILL_DATA_FORBIDDEN",
                error_class=ErrorClass.CONTRACT,
            )
        if not self._connected:
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.MISSING,
                reason_code="XTDATA_NOT_CONNECTED",
                error_class=ErrorClass.SOURCE,
                provenance=self.health_snapshot(),
            )
        health = self.health_snapshot()
        if health["state"] == "STALE":
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.STALE,
                reason_code="XTDATA_STALE",
                error_class=ErrorClass.SOURCE,
                provenance=health,
            )
        method = getattr(self.xtdata, "get_full_tick", None)
        if not callable(method):
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.MISSING,
                reason_code="XTDATA_SNAPSHOT_UNAVAILABLE",
                error_class=ErrorClass.SOURCE,
            )
        symbols = tuple(request.symbols)
        try:
            raw = method(list(symbols))
            rows = self._normalize_rows(raw, symbols)
        except Exception as exc:
            return _result(
                request,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.MISSING,
                reason_code="XTDATA_SNAPSHOT_READ_FAILED",
                error_class=ErrorClass.SOURCE,
                provenance={"error": str(exc)},
            )
        return _result(
            request,
            provider_instance_id=self.provider_instance_id,
            status=DatasetStatus.OK if rows else DatasetStatus.EMPTY,
            reason_code="DATA_RETURNED" if rows else "NO_RECORDS",
            error_class=ErrorClass.SOURCE,
            data=rows,
            observed_n=len(rows),
            provenance=self.health_snapshot(),
        )

    @staticmethod
    def _normalize_rows(raw: Any, symbols: Sequence[str]) -> list[dict[str, Any]]:
        if not isinstance(raw, Mapping):
            return []
        rows: list[dict[str, Any]] = []
        for symbol in symbols:
            value = raw.get(symbol)
            if isinstance(value, Mapping):
                rows.append({"symbol": symbol, **dict(value)})
        return rows


__all__ = ["MINIQUOTE_REALTIME_CAPABILITIES", "MiniquoteRealtimeProvider"]
