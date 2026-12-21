"""BigQMT RPC/HistoryPort 到 MarketDataProvider 的只读薄适配。

``BigQmtRpcDataPort`` 已经负责 Redis、协议和 DTO 校验；本模块只做数据集
路由、能力证据闸和统一五态结果封装。HistoryPort 的请求器通过依赖注入提供，
从而不会在生产进程中偷偷导入 MiniQMT 或官方 ``xtquant``。
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, cast

from ..models import Coverage, DatasetRequest, DatasetResult, DatasetStatus, ErrorClass
from ..provider import validate_provider_id, validate_source_kind

BIGQMT_RPC_CAPABILITIES = frozenset(
    {
        "data.quote",
        "data.snapshot",
        "data.instrument_detail",
        "data.dividend_factors",
    }
)
BIGQMT_HISTORY_CAPABILITIES = frozenset(
    {
        # 与 bridge DATA_CAPABILITIES 中已公布的历史面能力一一对应：
        # 标准 K 线走 history_data，迅投研特色 period 走 period_query。
        "data.history_data",
        "data.period_query",
        "data.longhubang",
        "data.north_finance",
    }
)
_FORBIDDEN_SOURCE_MARKERS = frozenset(
    {"miniqmt_xtquant", "miniqmt", "xtquant", "xtdata_datadir", "xtdata"}
)


class CapabilityEvidenceError(ValueError):
    """能力收据缺失、摘要不符或尚未证明。"""


@dataclass(frozen=True, slots=True)
class CapabilityEvidence:
    """已验证的能力收据摘要。"""

    capability: str
    path: str
    sha256: str
    status: str = "PROVEN"

    def as_dict(self) -> dict[str, str]:
        return {
            "capability": self.capability,
            "path": self.path,
            "sha256": self.sha256,
            "status": self.status,
        }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_capability_evidence(
    evidence: Mapping[str, Any] | str | Path,
    *,
    capability: str,
    require_proven: bool = True,
) -> CapabilityEvidence:
    """读取并校验能力证据文件。

    ``sha256`` 针对证据文件原始 UTF-8 字节计算；证据 JSON 必须**显式声明**
    ``capability``/``method`` 与 ``status``（或 ``quality_status``）。这样 provider
    不会把握手全集当成某个数据集已经在真机上验证，也不允许由 pack 自报 ``status``
    冒充证据结论。
    """

    item = dict(evidence) if isinstance(evidence, Mapping) else {"path": str(evidence)}
    path_value = item.get("path")
    if not path_value:
        raise CapabilityEvidenceError(f"缺少 {capability} 的证据路径")
    path = Path(str(path_value))
    if not path.is_file():
        raise CapabilityEvidenceError(f"能力证据文件不存在: {path}")
    actual_sha = _sha256(path)
    expected_sha = str(item.get("sha256") or actual_sha).lower()
    if expected_sha != actual_sha:
        raise CapabilityEvidenceError(
            f"能力证据摘要不匹配: {path} expected={expected_sha} actual={actual_sha}"
        )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CapabilityEvidenceError(f"能力证据不是有效 JSON: {path}") from exc
    if not isinstance(payload, Mapping):
        raise CapabilityEvidenceError("能力证据根必须是对象")
    payload_capability = str(payload.get("capability") or payload.get("method") or "").strip()
    if not payload_capability:
        raise CapabilityEvidenceError(f"能力证据未声明 capability/method: {path}")
    if payload_capability != capability:
        raise CapabilityEvidenceError(
            f"能力证据 capability 不匹配: expected={capability} got={payload_capability}"
        )
    payload_status = payload.get("status") or payload.get("quality_status")
    if require_proven and str(payload_status or "").upper() != "PROVEN":
        raise CapabilityEvidenceError(
            f"能力证据尚未 PROVEN: {capability} status={payload_status!r}"
        )
    status = str(payload_status or item.get("status") or "")
    return CapabilityEvidence(capability, str(path), actual_sha, status.upper() or "PROVEN")


def _reject_forbidden_source(value: Any) -> None:
    text = str(value or "").strip().lower()
    if text in _FORBIDDEN_SOURCE_MARKERS or any(
        text.startswith(f"{marker}.") for marker in _FORBIDDEN_SOURCE_MARKERS
    ):
        raise ValueError(f"禁止在 BigQMT provider 中使用来源: {value!r}")


def _jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value):
        return _jsonable(dataclasses.asdict(cast(Any, value)))
    if hasattr(value, "as_dict") and callable(value.as_dict):
        return _jsonable(value.as_dict())
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat) and not isinstance(value, (str, bytes)):
        return isoformat()
    if hasattr(value, "__str__") and type(value).__name__ == "Decimal":
        return str(value)
    return value


def _trace_id(provider_instance_id: str, request: DatasetRequest) -> str:
    as_of = request.as_of if isinstance(request.as_of, str) else request.as_of.isoformat()
    raw = f"{provider_instance_id}:{request.dataset}:{request.business_day}:{as_of}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _result(
    request: DatasetRequest,
    *,
    provider_id: str,
    provider_instance_id: str,
    status: DatasetStatus,
    reason_code: str,
    error_class: ErrorClass,
    data: Any = None,
    observed_n: int = 0,
    latest_data_day: date | str | None = None,
    provenance: Mapping[str, Any] | None = None,
    capability_evidence: Mapping[str, Any] | None = None,
) -> DatasetResult:
    requested_n = len(request.symbols)
    # 历史查询按标的返回多条记录，覆盖率分母不能仍按标的数计算，
    # 否则合法的多行结果会被错误判定为 observed_n > expected_n。
    expected_n = max(requested_n, observed_n)
    unit = "symbols" if requested_n else "records"
    pct = 100.0 if expected_n == 0 else round(observed_n / expected_n * 100.0, 6)
    return DatasetResult.from_request(
        request,
        status=status,
        provider_id=provider_id,
        provider_instance_id=provider_instance_id,
        reason_code=reason_code,
        error_class=error_class,
        coverage=Coverage(observed_n, expected_n, pct, unit),
        latest_data_day=latest_data_day or request.business_day,
        provenance=dict(provenance or {}),
        data=data,
        trace_id=_trace_id(provider_instance_id, request),
        capability_evidence=dict(capability_evidence) if capability_evidence else None,
    )


def _legacy_blocked_result(
    request: DatasetRequest,
    *,
    provider_id: str,
    provider_instance_id: str,
) -> DatasetResult:
    """BigQMT 执行桥在行情域的固定阻断结果。

    provider 实例与能力证据保留用于历史审计；任何新请求都不能从执行桥
    读取行情，也不能把失败转成 MiniQMT/其它来源的 fallback。
    """

    return _result(
        request,
        provider_id=provider_id,
        provider_instance_id=provider_instance_id,
        status=DatasetStatus.BLOCKED,
        reason_code="LEGACY_BIGQMT_DATA_PROVIDER_BLOCKED",
        error_class=ErrorClass.CONTRACT,
        provenance={"source_kind": provider_id, "legacy": True},
    )


class BigQmtRpcProvider:
    """已退役的实时/快照 BigQMT provider（仅保留历史证据兼容面）。"""

    provider_id = "bigqmt_rpc"
    source_kind = "bigqmt_rpc"
    _DATASET_CAPABILITY = {
        "quote": "data.quote",
        "snapshot": "data.snapshot",
        "stock_snapshot": "data.snapshot",
        "instrument_detail": "data.instrument_detail",
        "dividend_factors": "data.dividend_factors",
    }

    def __init__(
        self,
        data_port: Any,
        *,
        provider_instance_id: str | None = None,
        capability_evidence: Mapping[str, Mapping[str, Any] | str | Path] | None = None,
        required_capabilities: Sequence[str] = (),
        require_evidence: bool = True,
    ) -> None:
        _reject_forbidden_source(type(data_port).__module__)
        validate_provider_id(self.provider_id)
        validate_source_kind(self.source_kind)
        self.data_port = data_port
        bridge_id = str(getattr(data_port, "bridge_id", "bigqmt"))
        self.provider_instance_id = (
            provider_instance_id or f"{self.provider_id}-{bridge_id}-{uuid.uuid4().hex[:10]}"
        )
        self.capability_evidence = dict(capability_evidence or {})
        self.required_capabilities = frozenset(str(item) for item in required_capabilities)
        self.require_evidence = bool(require_evidence)
        self.capabilities: frozenset[str] = frozenset()

    def connect(self) -> Any:
        observation = self.data_port.connect(required_capabilities=self.required_capabilities)
        self.capabilities = frozenset(getattr(observation, "capabilities", ()))
        if not self.capabilities and hasattr(self.data_port, "transport"):
            self.capabilities = frozenset(getattr(self.data_port.transport, "capabilities", ()))
        return observation

    def _evidence(self, capability: str) -> Mapping[str, Any] | None:
        raw = self.capability_evidence.get(capability)
        if raw is None:
            if self.require_evidence:
                raise CapabilityEvidenceError(f"缺少能力证据: {capability}")
            return None
        return load_capability_evidence(raw, capability=capability).as_dict()

    def resolve(self, request: DatasetRequest) -> DatasetResult:
        if request.purpose != "test":
            return _legacy_blocked_result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
            )

        # 仅允许契约测试复演旧实现；生产、shadow 和 measurement 均固定 BLOCKED。
        capability = self._DATASET_CAPABILITY.get(request.dataset)
        if capability is None:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_NOT_DECLARED",
                error_class=ErrorClass.CONTRACT,
            )
        if request.fill_data:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="FILL_DATA_FORBIDDEN",
                error_class=ErrorClass.CONTRACT,
            )
        try:
            evidence = self._evidence(capability)
        except CapabilityEvidenceError as exc:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_EVIDENCE_INVALID",
                error_class=ErrorClass.QUALITY,
                provenance={"error": str(exc)},
            )
        advertised = frozenset(self.capabilities)
        if advertised and capability not in advertised:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_NOT_ADVERTISED",
                error_class=ErrorClass.CONTRACT,
                capability_evidence=evidence,
            )
        window = request.window or {}
        symbols = request.symbols or tuple(str(item) for item in window.get("symbols", ()))
        rows: list[dict[str, Any]] = []
        try:
            for symbol in symbols:
                if request.dataset in {"snapshot", "stock_snapshot", "quote"}:
                    value = self.data_port.snapshot_quote(symbol)
                    row = _jsonable(value)
                    if isinstance(row, Mapping) and row.get("quote") is not None:
                        row = {
                            "symbol": symbol,
                            **_jsonable(row["quote"]),
                            "asof_ts_ns": row.get("asof_ts_ns", 0),
                        }
                elif request.dataset == "instrument_detail":
                    row = _jsonable(self.data_port.get_instrument_detail(symbol))
                else:
                    row = _jsonable(self.data_port.get_dividend_factors(symbol))
                if isinstance(row, Mapping):
                    rows.append(dict(row))
        except Exception as exc:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.MISSING,
                reason_code="BIGQMT_RPC_READ_FAILED",
                error_class=ErrorClass.SOURCE,
                data=rows,
                observed_n=len(rows),
                provenance={"error": str(exc), "source_kind": self.source_kind},
                capability_evidence=evidence,
            )
        status = DatasetStatus.OK if rows else DatasetStatus.EMPTY
        return _result(
            request,
            provider_id=self.provider_id,
            provider_instance_id=self.provider_instance_id,
            status=status,
            reason_code="DATA_RETURNED" if rows else "NO_RECORDS",
            error_class=ErrorClass.SOURCE,
            data=rows,
            observed_n=len(rows),
            provenance={
                "source_kind": self.source_kind,
                "bridge_id": getattr(self.data_port, "bridge_id", ""),
            },
            capability_evidence=evidence,
        )


class BigQmtHistoryPortProvider:
    """已退役的只读 HistoryPort provider（仅保留历史证据兼容面）。

    ``requester`` 可以是 ``RedisStreamsTransport.request_response`` 或等价函数；
    由调用方提供 transport，provider 不自行下载历史数据。
    """

    provider_id = "bigqmt_historyport"
    source_kind = "bigqmt_historyport"
    _DATASET_CAPABILITY = {
        "stock_daily": "data.history_data",
        "index_daily": "data.history_data",
        "limit_pool": "data.period_query",
        "longhubang": "data.longhubang",
        "north_finance": "data.north_finance",
    }

    def __init__(
        self,
        requester: Callable[..., Mapping[str, Any]] | Any,
        *,
        provider_instance_id: str | None = None,
        capability_evidence: Mapping[str, Mapping[str, Any] | str | Path] | None = None,
        capabilities: Sequence[str] = (),
        require_evidence: bool = True,
    ) -> None:
        _reject_forbidden_source(type(requester).__module__)
        validate_provider_id(self.provider_id)
        validate_source_kind(self.source_kind)
        self.requester = requester
        bridge_id = str(getattr(requester, "bridge_id", "bigqmt-history"))
        self.provider_instance_id = (
            provider_instance_id or f"{self.provider_id}-{bridge_id}-{uuid.uuid4().hex[:10]}"
        )
        self.capability_evidence = dict(capability_evidence or {})
        self.capabilities = frozenset(str(item) for item in capabilities)
        self.require_evidence = bool(require_evidence)

    def _evidence(self, capability: str) -> Mapping[str, Any] | None:
        raw = self.capability_evidence.get(capability)
        if raw is None:
            if self.require_evidence:
                raise CapabilityEvidenceError(f"缺少能力证据: {capability}")
            return None
        return load_capability_evidence(raw, capability=capability).as_dict()

    def _call(self, method: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        target = self.requester
        if callable(target):
            try:
                response = target(method, dict(payload))
            except TypeError:
                response = target(method=method, payload=dict(payload))
        else:
            fn = getattr(target, "request_response", None)
            if not callable(fn):
                raise TypeError("HistoryPort requester 必须可调用或提供 request_response")
            request_id = f"market-data-{method}-{uuid.uuid4().hex}"
            response = fn(method, dict(payload), request_id=request_id)
        if not isinstance(response, Mapping):
            raise TypeError("HistoryPort response 必须是 mapping")
        return response

    def resolve(self, request: DatasetRequest) -> DatasetResult:
        if request.purpose != "test":
            return _legacy_blocked_result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
            )

        # 仅允许契约测试复演旧实现；生产、shadow 和 measurement 均固定 BLOCKED。
        capability = self._DATASET_CAPABILITY.get(request.dataset)
        if capability is None:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_NOT_DECLARED",
                error_class=ErrorClass.CONTRACT,
            )
        if request.fill_data:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="FILL_DATA_FORBIDDEN",
                error_class=ErrorClass.CONTRACT,
            )
        try:
            evidence = self._evidence(capability)
        except CapabilityEvidenceError as exc:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_EVIDENCE_INVALID",
                error_class=ErrorClass.QUALITY,
                provenance={"error": str(exc)},
            )
        if self.capabilities and capability not in self.capabilities:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="CAPABILITY_NOT_ADVERTISED",
                error_class=ErrorClass.CONTRACT,
                capability_evidence=evidence,
            )
        window = dict(request.window or {})
        symbols = request.symbols or tuple(str(item) for item in window.get("symbols", ()))
        start = str(window.get("start_time") or window.get("start") or request.business_day)
        end = str(window.get("end_time") or window.get("end") or request.business_day)
        method = {
            "stock_daily": "history_data",
            "index_daily": "history_data",
            "longhubang": "longhubang",
            "north_finance": "north_finance",
        }.get(request.dataset)
        if method is None:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.BLOCKED,
                reason_code="DATASET_ROUTE_UNIMPLEMENTED",
                error_class=ErrorClass.CONTRACT,
                capability_evidence=evidence,
            )
        rows: list[dict[str, Any]] = []
        try:
            if method in {"period_query", "history_data"}:
                period = str(window.get("period") or "1d")
                for symbol in symbols:
                    if method == "history_data":
                        payload = {
                            "codes": [symbol],
                            "period": period,
                            "start_time": start,
                            "end_time": end,
                            "max_rows": int(window.get("max_rows", 5000)),
                        }
                    else:
                        payload = {
                            "stock_code": symbol,
                            "period": period,
                            "start_time": start,
                            "end_time": end,
                            "download": False,
                            "max_rows": int(window.get("max_rows", 5000)),
                        }
                    response = self._call(method, payload)
                    if not bool(response.get("ok", False)):
                        code = str(response.get("error_code") or "data_failed")
                        status = (
                            DatasetStatus.BLOCKED
                            if code in {"unsupported", "invalid_period"}
                            else DatasetStatus.MISSING
                        )
                        return _result(
                            request,
                            provider_id=self.provider_id,
                            provider_instance_id=self.provider_instance_id,
                            status=status,
                            reason_code=f"HISTORYPORT_{code.upper()}",
                            error_class=ErrorClass.CONTRACT
                            if status is DatasetStatus.BLOCKED
                            else ErrorClass.SOURCE,
                            data=rows,
                            observed_n=len(rows),
                            provenance={"method": method, "error": response.get("error", "")},
                            capability_evidence=evidence,
                        )
                    rows.extend(
                        dict(item)
                        for item in response.get("records", ())
                        if isinstance(item, Mapping)
                    )
                    if bool(response.get("over_budget")) or bool(response.get("truncated")):
                        return _result(
                            request,
                            provider_id=self.provider_id,
                            provider_instance_id=self.provider_instance_id,
                            status=DatasetStatus.STALE,
                            reason_code="HISTORYPORT_RESULT_TRUNCATED",
                            error_class=ErrorClass.QUALITY,
                            data=rows,
                            observed_n=len(rows),
                            provenance={
                                "method": method,
                                "over_budget": bool(response.get("over_budget")),
                            },
                            capability_evidence=evidence,
                        )
            else:
                payload = dict(window)
                payload.update({"codes": list(symbols), "start_time": start, "end_time": end})
                response = self._call(method, payload)
                if not bool(response.get("ok", False)):
                    code = str(response.get("error_code") or "data_failed")
                    status = (
                        DatasetStatus.BLOCKED if code == "unsupported" else DatasetStatus.MISSING
                    )
                    return _result(
                        request,
                        provider_id=self.provider_id,
                        provider_instance_id=self.provider_instance_id,
                        status=status,
                        reason_code=f"HISTORYPORT_{code.upper()}",
                        error_class=ErrorClass.CONTRACT
                        if status is DatasetStatus.BLOCKED
                        else ErrorClass.SOURCE,
                        provenance={"method": method, "error": response.get("error", "")},
                        capability_evidence=evidence,
                    )
                rows.extend(
                    dict(item) for item in response.get("records", ()) if isinstance(item, Mapping)
                )
        except Exception as exc:
            return _result(
                request,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                status=DatasetStatus.MISSING,
                reason_code="BIGQMT_HISTORYPORT_READ_FAILED",
                error_class=ErrorClass.SOURCE,
                data=rows,
                observed_n=len(rows),
                provenance={"method": method, "error": str(exc)},
                capability_evidence=evidence,
            )
        status = DatasetStatus.OK if rows else DatasetStatus.EMPTY
        return _result(
            request,
            provider_id=self.provider_id,
            provider_instance_id=self.provider_instance_id,
            status=status,
            reason_code="DATA_RETURNED" if rows else "NO_RECORDS",
            error_class=ErrorClass.SOURCE,
            data=rows,
            observed_n=len(rows),
            provenance={"method": method, "source_kind": self.source_kind},
            capability_evidence=evidence,
        )


__all__ = [
    "BIGQMT_HISTORY_CAPABILITIES",
    "BIGQMT_RPC_CAPABILITIES",
    "BigQmtHistoryPortProvider",
    "BigQmtRpcProvider",
    "CapabilityEvidence",
    "CapabilityEvidenceError",
    "load_capability_evidence",
]
