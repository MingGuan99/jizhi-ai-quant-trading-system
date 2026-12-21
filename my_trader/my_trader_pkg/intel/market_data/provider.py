"""MarketDataProvider 协议与离线 FakeProvider。"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from .errors import MarketDataContractError, MarketInputError, UnsupportedProviderError
from .models import DatasetRequest, DatasetResult, DatasetStatus, ErrorClass

ALLOWED_SOURCE_KINDS = frozenset(
    {
        "bigqmt_rpc",
        "bigqmt_historyport",
        "miniquote_xtdata_history",
        "miniquote_xtdata_realtime",
        "lakehouse_snapshot",
        "artifact_store",
        "fake",
    }
)
# BigQMT 标签可保留历史证据；进入生产仍须明确备用角色及健康、来源血缘。
REGISTERED_PROVIDER_PAIRS = frozenset(
    {
        ("miniquote_xtdata_history", "miniquote_xtdata_history"),
        ("miniquote_xtdata_realtime", "miniquote_xtdata_realtime"),
        ("bigqmt_historyport", "bigqmt_historyport"),
        ("bigqmt_rpc", "bigqmt_rpc"),
    }
)
# BigQMT 标签保留在 schema 白名单中，供 HistoryPort/执行诊断读取；生产行情只
# 能使用 MiniQMT + xtdata 的历史与实时端口。不要把 LEGACY_SOURCE_KINDS 加回
# 生产 pack 或实时 fallback 白名单。
LEGACY_SOURCE_KINDS = frozenset({"bigqmt_rpc", "bigqmt_historyport"})
CANONICAL_HISTORY_SOURCE_KIND = "miniquote_xtdata_history"
CANONICAL_REALTIME_SOURCE_KIND = "miniquote_xtdata_realtime"
CANONICAL_SOURCE_KINDS = frozenset({CANONICAL_HISTORY_SOURCE_KIND, CANONICAL_REALTIME_SOURCE_KIND})
PRODUCTION_SOURCE_KINDS = frozenset({*CANONICAL_SOURCE_KINDS, "fake"})
_ARTIFACT_STORAGE_SOURCE_KINDS = frozenset({"artifact_store"})
FORBIDDEN_PROVIDER_IDS = frozenset({"miniqmt_xtquant", "miniqmt", "xtquant"})

# 实时生产 profile 只登记 MiniQuote；BigQMT 实时 fallback 已退役。
REALTIME_SOURCE_KINDS = frozenset({CANONICAL_REALTIME_SOURCE_KIND})
PRIMARY_REALTIME_SOURCE_KIND = CANONICAL_REALTIME_SOURCE_KIND
# 兼容历史调用方的符号保留，但不再是任何生产白名单成员。
BIGQMT_REALTIME_FALLBACK_SOURCE_KIND = "bigqmt_rpc"
_REALTIME_RECEIPT_FIELDS = frozenset(
    {"receipt_id", "source_kind", "tested_at", "capabilities", "quality_receipt", "business_hash"}
)


@dataclass(frozen=True, slots=True)
class RealtimeProviderSelection:
    """单次运行的实时 provider 选择结果。

    主行情固定为独立的 MiniQuote/xtdata。BigQMT fallback 已退役，不允许
    通过显式收据或隐式切换进入本对象。
    """

    primary_source_kind: str
    fallback_source_kind: str | None = None
    fallback_receipt_id: str | None = None


def _validate_realtime_receipt(
    source_kind: str,
    receipt: Mapping[str, object] | None,
    *,
    role: str,
) -> str:
    """校验实时收据公共字段及 provider 角色。"""

    if role not in {"primary", "candidate", "fallback"}:
        raise MarketDataContractError(f"非法实时 provider 角色: {role!r}")
    if role == "fallback":
        raise UnsupportedProviderError(
            "BigQMT realtime fallback 已退役；实时生产行情只能使用独立 MiniQuote/xtdata"
        )
    if source_kind not in REALTIME_SOURCE_KINDS:
        if source_kind in LEGACY_SOURCE_KINDS:
            raise UnsupportedProviderError(
                "BigQMT realtime fallback 已退役；实时生产行情只能使用独立 MiniQuote/xtdata"
            )
        if source_kind in FORBIDDEN_PROVIDER_IDS or source_kind in {
            "xtdata_realtime",
            "miniqmt_xtquant",
        }:
            raise UnsupportedProviderError(f"禁止的实时行情 provider: {source_kind!r}")
        raise MarketDataContractError(f"未登记的实时行情 provider: {source_kind!r}")
    if role == "primary" and source_kind != PRIMARY_REALTIME_SOURCE_KIND:
        raise UnsupportedProviderError(
            "主行情必须使用独立 MiniQuote/xtdata；BigQMT 不能作为实时 fallback"
        )
    if not isinstance(receipt, Mapping):
        raise UnsupportedProviderError(
            f"实时 provider {source_kind!r} 尚未取得交易时段真实收据，状态保持 BLOCKED"
        )
    missing = _REALTIME_RECEIPT_FIELDS - set(receipt)
    if missing:
        raise UnsupportedProviderError(
            f"实时 provider {source_kind!r} 收据字段缺失 {sorted(missing)}，状态保持 BLOCKED"
        )
    if str(receipt.get("source_kind")) != source_kind:
        raise MarketDataContractError("实时 provider 收据 source_kind 不匹配")
    if str(receipt.get("status", "")).upper() not in {"READY", "PASS"}:
        raise UnsupportedProviderError(
            f"实时 provider {source_kind!r} 收据未达 READY/PASS，状态保持 BLOCKED"
        )
    for field in ("receipt_id", "tested_at", "quality_receipt", "business_hash"):
        if not isinstance(receipt.get(field), str) or not str(receipt[field]).strip():
            raise MarketDataContractError(f"实时 provider 收据 {field} 必须是非空字符串")
    capabilities = receipt.get("capabilities")
    if not isinstance(capabilities, (list, tuple, set, frozenset)) or not capabilities:
        raise MarketDataContractError("实时 provider 收据 capabilities 必须是非空集合")
    capability_names = {str(item) for item in capabilities}
    if not {"subscribe", "whole_quote"} <= capability_names:
        raise UnsupportedProviderError(
            f"实时 provider {source_kind!r} 收据缺少 subscribe/whole_quote 能力，状态保持 BLOCKED"
        )
    if source_kind == PRIMARY_REALTIME_SOURCE_KIND:
        required_runtime = {"connect", "tick", "history_download"}
        if not required_runtime <= capability_names:
            raise UnsupportedProviderError(
                "MiniQuote 实时收据必须同时证明 connect/tick/history_download 能力，状态保持 BLOCKED"
            )
    return source_kind


def validate_realtime_profile(
    source_kind: str,
    receipt: Mapping[str, object] | None = None,
    *,
    role: str = "primary",
) -> str:
    """校验实时 provider；默认角色是主行情（独立 MiniQuote）。"""

    return _validate_realtime_receipt(source_kind, receipt, role=role)


def validate_realtime_fallback(
    source_kind: str,
    receipt: Mapping[str, object] | None = None,
) -> str:
    """拒绝已退役的 BigQMT realtime fallback。"""

    del receipt
    raise UnsupportedProviderError(
        "BigQMT realtime fallback 已退役；实时生产行情只能使用独立 MiniQuote/xtdata"
    )


def select_realtime_provider(
    *,
    primary_source_kind: str = PRIMARY_REALTIME_SOURCE_KIND,
    fallback_source_kind: str | None = None,
    fallback_receipt: Mapping[str, object] | None = None,
) -> RealtimeProviderSelection:
    """选择实时 provider，不执行隐式 fallback。"""

    if primary_source_kind != PRIMARY_REALTIME_SOURCE_KIND:
        raise UnsupportedProviderError(
            "主行情必须使用 miniquote_xtdata_realtime，BigQMT 不能直接成为主行情"
        )
    if fallback_source_kind is not None:
        del fallback_receipt
        raise UnsupportedProviderError(
            "BigQMT realtime fallback 已退役；不得通过 fallback_source_kind 接入生产行情"
        )
    return RealtimeProviderSelection(primary_source_kind=PRIMARY_REALTIME_SOURCE_KIND)


def _source_root(value: Any) -> str:
    """返回 provider/source 声明的 canonical 根身份。"""

    return str(value or "").strip().lower().split("/", 1)[0]


def _validate_provider_source_alignment(
    item: Mapping[str, Any], *, name: str, dataset: bool
) -> None:
    """拒绝 provider/source 身份漂移，并要求数据集带能力证据。"""

    provider_key = "provider_id" if dataset else "producer_id"
    provider = item.get(provider_key)
    source = item.get("source_kind")
    provider_root = _source_root(provider)
    source_root = _source_root(source)
    if not provider_root:
        raise MarketInputError(f"{name}.{provider_key} 必须声明 canonical provider")
    if source is not None and not source_root:
        raise MarketInputError(f"{name}.source_kind 不能为空")
    # artifact_store 只表示物理存储位置，生产者身份仍由 producer_id 给出。
    if (
        source_root
        and source_root not in _ARTIFACT_STORAGE_SOURCE_KINDS
        and (
            (dataset and str(provider).strip().lower() != str(source).strip().lower())
            or (not dataset and provider_root != source_root)
        )
    ):
        raise MarketInputError(f"{name} provider_id/source_kind 不一致: {provider!r} != {source!r}")
    if dataset:
        evidence = item.get("capability_evidence")
        if not isinstance(evidence, Mapping) or not evidence:
            raise MarketInputError(f"{name}.capability_evidence 必须是非空对象")


def validate_source_mix(
    payload: Mapping[str, Any], *, names: tuple[str, ...] | None = None
) -> None:
    """一个消费截面只绑定一个真实来源，artifact 的物理存储标签不参与判源。"""
    sources = set()
    for section, field in (("datasets", "provider_id"), ("artifacts", "producer_id")):
        for name, item in payload[section].items():
            if names is None or name in names:
                sources.add(_source_root(item.get(field)))
    if len(sources) > 1:
        raise MarketInputError("生产截面禁止混源")


def validate_production_source_kind(
    source_kind: str,
    *,
    realtime: bool = False,
    profile: Mapping[str, Any] | None = None,
    dataset: bool = True,
) -> str:
    """生产行情只接受 MiniQMT，历史 BigQMT 标签仅供证据读取。"""
    normalized = str(source_kind).strip().lower()
    expected = CANONICAL_REALTIME_SOURCE_KIND if realtime else CANONICAL_HISTORY_SOURCE_KIND
    legacy_error = f"生产行情禁止 legacy BigQMT 来源: {source_kind!r}，应使用 {expected!r}"
    if profile is not None:
        try:
            _, bound_source, _, _ = validate_provider_binding(profile, dataset=dataset)
        except ValueError as exc:
            if normalized in LEGACY_SOURCE_KINDS:
                raise UnsupportedProviderError(legacy_error) from exc
            raise
        if bound_source != normalized:
            raise MarketInputError("生产来源与真实 producer/profile 不一致")
    if normalized == expected:
        return normalized
    if normalized in LEGACY_SOURCE_KINDS:
        raise UnsupportedProviderError(legacy_error)
    raise UnsupportedProviderError(f"生产行情来源必须是 {expected!r}，收到 {source_kind!r}")


def is_legacy_source_kind(source_kind: str) -> bool:
    """识别仅供历史证据读取的 BigQMT 标签。"""

    return str(source_kind).strip().lower() in LEGACY_SOURCE_KINDS


def validate_production_input_source(
    item: Mapping[str, Any], *, dataset: bool, realtime: bool = False
) -> str:
    """校验实际行情来源；artifact 的物理存储标签不替代生产者身份。"""

    source = str(item.get("source_kind") or "").strip().lower()
    if dataset:
        actual = validate_production_source_kind(source, realtime=realtime)
        if str(item.get("provider_id") or "").strip().lower() != actual:
            raise UnsupportedProviderError("dataset 必须声明匹配真实来源的 provider_id")
        validate_provider_binding(item)
        return actual
    producer_root = _source_root(item.get("producer_id"))
    actual = validate_production_source_kind(producer_root, realtime=realtime)
    if source and source not in {"artifact_store", actual}:
        raise UnsupportedProviderError("artifact source_kind 与实际 producer 来源不一致")
    return actual


@runtime_checkable
class MarketDataProvider(Protocol):
    """单次运行的取数端口；实现不得下载、写库或隐式切换 provider。"""

    provider_id: str
    provider_instance_id: str
    capabilities: frozenset[str]

    def resolve(self, request: DatasetRequest) -> DatasetResult:
        """按 request 的截止时点和口径返回标准化五态结果。"""


def validate_provider_binding(
    item: Mapping[str, Any], *, dataset: bool = True
) -> tuple[str, str, str, dict[str, Any]]:
    """统一校验 producer profile 与消费 dataset 的来源配对及主备证据。"""

    normalized = dict(item)
    provenance = item.get("provenance")
    provenance = provenance if isinstance(provenance, Mapping) else {}
    if dataset:
        for field in ("provider_id", "source_kind"):
            value = item.get(field)
            if not isinstance(value, str) or not value.strip():
                raise MarketInputError(f"provider_profile.{field} 必须是非空字符串")
            normalized[field] = value.strip().lower()
        provider_id, source_kind = normalized["provider_id"], normalized["source_kind"]
    else:
        producer = item.get("producer_id")
        if not isinstance(producer, str) or not producer.strip():
            raise MarketInputError("artifact.producer_id 必须是非空字符串")
        provider_id = _source_root(producer)
        source = item.get("source_kind")
        source_kind = (
            provider_id if source in (None, "artifact_store") else str(source).strip().lower()
        )
    validate_source_kind(source_kind)
    primary_sources = {"miniquote_xtdata_history", "miniquote_xtdata_realtime"}
    backup_sources = {"bigqmt_rpc", "bigqmt_historyport"}
    if provider_id != source_kind or source_kind not in primary_sources | backup_sources:
        raise MarketInputError(
            f"provider_profile 未登记 provider/source_kind: {provider_id!r}/{source_kind!r}"
        )
    role = str(item.get("role") or provenance.get("provider_role") or "primary").strip().lower()
    if source_kind in primary_sources:
        if role != "primary":
            raise UnsupportedProviderError(
                "MiniQMT 主来源必须使用 role=primary 且 provider/source_kind 同名"
            )
        if (
            dataset
            and source_kind == "miniquote_xtdata_history"
            and item.get("fill_data") is not False
        ):
            raise MarketInputError("MiniQMT 历史主来源必须显式 fill_data=False")
    else:
        if role != "fallback":
            raise UnsupportedProviderError("BigQMT 只能登记为显式 fallback")
        health = (
            item.get("fallback_health")
            or item.get("health_check")
            or provenance.get("fallback_health")
            or provenance.get("health_check")
        )
        if not isinstance(health, Mapping) or str(health.get("status", "")).upper() not in {
            "READY",
            "PASS",
            "HEALTHY",
        }:
            raise UnsupportedProviderError(
                "provider_profile.fallback_health 未达到 READY/PASS/HEALTHY"
            )
        if health.get("healthy") is not True and health.get("fallback_allowed") is not True:
            raise UnsupportedProviderError(
                "provider_profile.fallback_health 未提供允许 fallback 的真实健康收据"
            )
        normalized["fallback_health"] = dict(health)
    normalized["role"] = role
    return provider_id, source_kind, role, normalized


def validate_provider_id(provider_id: str) -> str:
    if not provider_id or provider_id in FORBIDDEN_PROVIDER_IDS:
        raise UnsupportedProviderError(f"禁止的行情 provider: {provider_id!r}")
    return provider_id


def validate_source_kind(source_kind: str) -> str:
    if source_kind in {"miniqmt_xtquant", "miniqmt", "xtquant"}:
        raise UnsupportedProviderError(f"禁止的行情 source_kind: {source_kind!r}")
    if source_kind not in ALLOWED_SOURCE_KINDS:
        raise MarketDataContractError(f"未登记的 source_kind: {source_kind!r}")
    return source_kind


class FakeProvider:
    """契约测试专用 provider，可按数据集注入结果或函数。"""

    def __init__(
        self,
        results: Mapping[str, DatasetResult | Callable[[DatasetRequest], DatasetResult]]
        | None = None,
        *,
        capabilities: set[str] | frozenset[str] | None = None,
        provider_instance_id: str | None = None,
    ) -> None:
        self.provider_id = "fake"
        self.provider_instance_id = provider_instance_id or f"fake-{uuid.uuid4().hex[:12]}"
        self.capabilities = frozenset(capabilities or ())
        self._results = dict(results or {})
        self.requests: list[DatasetRequest] = []

    def resolve(self, request: DatasetRequest) -> DatasetResult:
        self.requests.append(request)
        if request.dataset not in self.capabilities and request.dataset not in self._results:
            return DatasetResult.from_request(
                request,
                status=DatasetStatus.BLOCKED,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                reason_code="CAPABILITY_NOT_DECLARED",
                error_class=ErrorClass.CONTRACT,
            )
        value = self._results.get(request.dataset)
        if callable(value):
            value = value(request)
        if value is None:
            return DatasetResult.from_request(
                request,
                status=DatasetStatus.EMPTY,
                provider_id=self.provider_id,
                provider_instance_id=self.provider_instance_id,
                reason_code="NO_RECORDS",
                error_class=ErrorClass.SOURCE,
            )
        if not isinstance(value, DatasetResult):
            raise MarketDataContractError("FakeProvider 注入值必须是 DatasetResult 或 callable")
        if value.dataset != request.dataset:
            raise MarketDataContractError("FakeProvider 结果 dataset 与请求不一致")
        return value
