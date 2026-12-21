"""MarketDataProvider 端口的不可变值对象。

本模块只描述取数请求、结果和覆盖率，不负责下载、写库或写池。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Self, cast

from .errors import MarketDataContractError

_RFC3339_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def _parse_business_day(value: dt.date | str) -> dt.date:
    if isinstance(value, dt.datetime):
        raise MarketDataContractError("business_day 必须是交易所本地日期，不能传 datetime")
    if isinstance(value, str):
        try:
            value = dt.date.fromisoformat(value)
        except ValueError as exc:
            raise MarketDataContractError(f"business_day 不是 YYYY-MM-DD: {value!r}") from exc
    if not isinstance(value, dt.date):
        raise MarketDataContractError("business_day 必须是 date 或 YYYY-MM-DD")
    return value


def _parse_as_of(value: dt.datetime | str) -> dt.datetime:
    if isinstance(value, str):
        if not _RFC3339_RE.fullmatch(value):
            raise MarketDataContractError("as_of 必须是带时区的 RFC3339")
        value = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, dt.datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise MarketDataContractError("as_of 必须是带时区的 datetime")
    return value.astimezone(dt.UTC)


def _iso(value: dt.date | dt.datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
    return value.isoformat()


def _canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


class DatasetStatus(StrEnum):
    """provider 结果的唯一五态集合。"""

    OK = "OK"
    EMPTY = "EMPTY"
    MISSING = "MISSING"
    STALE = "STALE"
    BLOCKED = "BLOCKED"


class ErrorClass(StrEnum):
    SOURCE = "SOURCE"
    CONTRACT = "CONTRACT"
    QUALITY = "QUALITY"
    PROVIDER_INTERNAL = "PROVIDER_INTERNAL"


@dataclass(frozen=True, slots=True)
class Coverage:
    observed_n: int
    expected_n: int
    pct: float
    unit: str

    def __post_init__(self) -> None:
        if self.observed_n < 0 or self.expected_n < 0:
            raise MarketDataContractError("coverage 计数不得为负")
        if not self.unit or not isinstance(self.unit, str):
            raise MarketDataContractError("coverage.unit 必须非空")
        if not 0.0 <= float(self.pct) <= 100.0:
            raise MarketDataContractError("coverage.pct 必须在 0..100")
        if self.expected_n and self.observed_n > self.expected_n:
            raise MarketDataContractError("coverage.observed_n 不得超过 expected_n")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> Self:
        try:
            observed = int(value["observed_n"])
            expected = int(value["expected_n"])
            pct = float(value["pct"])
            unit = str(value["unit"])
        except (KeyError, TypeError, ValueError) as exc:
            raise MarketDataContractError("coverage 缺少 observed_n/expected_n/pct/unit") from exc
        return cls(observed, expected, pct, unit)

    def as_dict(self) -> dict[str, Any]:
        return {
            "observed_n": self.observed_n,
            "expected_n": self.expected_n,
            "pct": self.pct,
            "unit": self.unit,
        }


@dataclass(frozen=True, slots=True)
class DatasetRequest:
    """单个数据集请求；缺少价格口径或填充标志会直接拒绝。"""

    dataset: str
    business_day: dt.date | str
    as_of: dt.datetime | str
    symbols: tuple[str, ...] = ()
    window: Mapping[str, Any] | None = None
    price_basis: str | None = None
    fill_data: bool | None = None
    expected_scope: Mapping[str, Any] = field(default_factory=dict)
    purpose: str = "production"
    cutoff_id: str = "afterclose"
    min_coverage: float = 0.0

    def __post_init__(self) -> None:
        if not self.dataset or not isinstance(self.dataset, str):
            raise MarketDataContractError("dataset 必须是非空字符串")
        object.__setattr__(self, "business_day", _parse_business_day(self.business_day))
        object.__setattr__(self, "as_of", _parse_as_of(self.as_of))
        symbols = tuple(str(symbol) for symbol in self.symbols)
        if not symbols and self.window is None:
            raise MarketDataContractError("symbols 与 window 至少提供一个")
        if self.window is not None and not isinstance(self.window, Mapping):
            raise MarketDataContractError("window 必须是 mapping")
        object.__setattr__(self, "symbols", symbols)
        if self.price_basis is None or not str(self.price_basis):
            raise MarketDataContractError("price_basis 必填")
        if not isinstance(self.fill_data, bool):
            raise MarketDataContractError("fill_data 必须显式传 bool")
        if self.purpose not in {"production", "shadow", "measurement", "test"}:
            raise MarketDataContractError(f"非法 purpose: {self.purpose}")
        if not self.cutoff_id:
            raise MarketDataContractError("cutoff_id 必填")
        if not 0.0 <= float(self.min_coverage) <= 100.0:
            raise MarketDataContractError("min_coverage 必须在 0..100")
        # expected_scope 允许在测试请求构建前省略；生产调用必须显式给 scope，
        # 避免误把全市场和子集混用。
        if self.dataset and not self.expected_scope and self.purpose == "production":
            raise MarketDataContractError("production 请求必须提供 expected_scope")

    def as_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "business_day": _iso(cast(dt.date, self.business_day)),
            "as_of": _iso(cast(dt.datetime, self.as_of)),
            "symbols": list(self.symbols),
            "window": dict(self.window) if self.window is not None else None,
            "price_basis": self.price_basis,
            "fill_data": self.fill_data,
            "expected_scope": dict(self.expected_scope),
            "purpose": self.purpose,
            "cutoff_id": self.cutoff_id,
            "min_coverage": self.min_coverage,
        }


@dataclass(frozen=True, slots=True)
class DatasetResult:
    """provider 对单次请求的标准化结果。"""

    dataset: str
    status: DatasetStatus
    provider_id: str
    provider_instance_id: str
    reason_code: str
    error_class: ErrorClass | str
    coverage: Coverage
    latest_data_day: dt.date | str | None
    price_basis: str
    fill_data: bool
    provenance: Mapping[str, Any]
    data: Any = None
    trace_id: str = ""
    snapshot_id: str | None = None
    capability_evidence: Mapping[str, Any] | None = None
    reference: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        if not self.dataset or not self.provider_id or not self.provider_instance_id:
            raise MarketDataContractError("result 的 dataset/provider 身份必须非空")
        status = DatasetStatus(self.status)
        object.__setattr__(self, "status", status)
        try:
            error_class = ErrorClass(self.error_class)
        except ValueError as exc:
            raise MarketDataContractError(f"非法 error_class: {self.error_class}") from exc
        object.__setattr__(self, "error_class", error_class)
        if not isinstance(self.fill_data, bool):
            raise MarketDataContractError("result.fill_data 必须是 bool")
        if not self.price_basis:
            raise MarketDataContractError("result.price_basis 必填")
        if self.latest_data_day is not None:
            object.__setattr__(self, "latest_data_day", _parse_business_day(self.latest_data_day))
        if not self.reason_code:
            raise MarketDataContractError("reason_code 必填")
        if not isinstance(self.provenance, Mapping):
            raise MarketDataContractError("provenance 必须是 mapping")
        if (
            status in {DatasetStatus.OK, DatasetStatus.EMPTY}
            and self.error_class == ErrorClass.PROVIDER_INTERNAL
        ):
            raise MarketDataContractError("OK/EMPTY 不得使用 PROVIDER_INTERNAL")

    @classmethod
    def from_request(
        cls,
        request: DatasetRequest,
        *,
        status: DatasetStatus,
        provider_id: str,
        provider_instance_id: str,
        reason_code: str,
        error_class: ErrorClass | str = ErrorClass.SOURCE,
        coverage: Coverage | None = None,
        latest_data_day: dt.date | str | None = None,
        provenance: Mapping[str, Any] | None = None,
        data: Any = None,
        trace_id: str = "",
        snapshot_id: str | None = None,
        capability_evidence: Mapping[str, Any] | None = None,
        reference: Mapping[str, Any] | None = None,
    ) -> Self:
        return cls(
            dataset=request.dataset,
            status=status,
            provider_id=provider_id,
            provider_instance_id=provider_instance_id,
            reason_code=reason_code,
            error_class=error_class,
            coverage=coverage or Coverage(0, 0, 0.0, "records"),
            latest_data_day=latest_data_day,
            price_basis=request.price_basis or "",
            fill_data=bool(request.fill_data),
            provenance=dict(provenance or {}),
            data=data,
            trace_id=trace_id,
            snapshot_id=snapshot_id,
            capability_evidence=dict(capability_evidence)
            if capability_evidence is not None
            else None,
            reference=dict(reference) if reference is not None else None,
        )

    @property
    def ok(self) -> bool:
        return self.status in {DatasetStatus.OK, DatasetStatus.EMPTY}

    def as_dict(self, *, include_data: bool = True) -> dict[str, Any]:
        result: dict[str, Any] = {
            "dataset": self.dataset,
            "status": self.status.value,
            "provider_id": self.provider_id,
            "provider_instance_id": self.provider_instance_id,
            "reason_code": self.reason_code,
            "error_class": (
                self.error_class.value
                if isinstance(self.error_class, ErrorClass)
                else str(self.error_class)
            ),
            "coverage": self.coverage.as_dict(),
            "latest_data_day": _iso(cast(dt.date | None, self.latest_data_day)),
            "price_basis": self.price_basis,
            "fill_data": self.fill_data,
            "provenance": dict(self.provenance),
            "trace_id": self.trace_id,
            "snapshot_id": self.snapshot_id,
            "capability_evidence": dict(self.capability_evidence)
            if self.capability_evidence is not None
            else None,
            "reference": dict(self.reference) if self.reference is not None else None,
        }
        if include_data:
            result["data"] = self.data
        return result

    @property
    def business_payload_hash(self) -> str:
        payload = self.data if self.data is not None else []
        return hashlib.sha256(_canonical(payload)).hexdigest()
