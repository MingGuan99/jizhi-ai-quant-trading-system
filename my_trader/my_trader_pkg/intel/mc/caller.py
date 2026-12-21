"""MC 行情输入 gate-only caller。

本模块只负责把显式 ``McMarketDataPort`` 的输入送入 MC 独立 resolver，生成统一
收据并在失败时 fail-closed。这里不导入 ``pool_chain``、``series_worker`` 或任何
生产 writer；调用方若需要在验证通过后继续处理，只能显式传入回调。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import inspect
import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from my_trader_pkg.intel.market_data import MarketInputPack
from my_trader_pkg.intel.market_data.provider import validate_realtime_profile
from my_trader_pkg.intel.mc.market_input import resolve_mc_market_input

_BATCHES = frozenset({"mc_daily", "mc_realtime"})
_QUALITY_PASS = frozenset({"PASS", "PROVEN", "OK", "HEALTHY", "READY"})
_IMPLICIT_XTDATA = frozenset(
    {
        "xtdata",
        "xtquant",
        "miniqmt",
        "miniqmt_xtquant",
        "xtdata_history",
        "xtdata_realtime",
    }
)


@runtime_checkable
class McMarketDataPort(Protocol):
    """MC caller 的显式行情输入端口。

    实现必须返回 ``MarketInputPack`` 或其完整 payload。实现不得自行 fallback、
    混源或调用旧 ``xtdata`` 旁路；caller 会再次核验返回的来源和质量证据。
    """

    def get_market_input(
        self,
        *,
        batch: str,
        business_day: dt.date,
        profile: Mapping[str, Any] | None = None,
    ) -> MarketInputPack | Mapping[str, Any]:
        """返回显式声明来源的 MC MarketInputPack。"""


@dataclass(frozen=True, slots=True)
class McInputReceipt(Mapping[str, Any]):
    """MC 输入 gate 的统一、可序列化收据。"""

    status: str
    batch: str
    business_day: str
    ok: bool = False
    rc: int = 2
    preserve_previous: bool = True
    degraded: bool = False
    receipt_id: str = ""
    pack_id: str | None = None
    pack_sha256: str | None = None
    provider_id: str | None = None
    source_kind: str | None = None
    quality_status: str | None = None
    reason_code: str | None = None
    error: str | None = None
    market_input: Mapping[str, Any] | None = None
    evidence: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.status not in {"OK", "BLOCKED"}:
            raise ValueError(f"非法 MC receipt status: {self.status!r}")
        if self.status == "OK" and (not self.ok or self.rc != 0 or self.preserve_previous):
            raise ValueError("OK receipt 必须 ok=true、rc=0 且 preserve_previous=false")
        if self.status == "BLOCKED" and (self.ok or self.rc != 2 or not self.preserve_previous):
            raise ValueError("BLOCKED receipt 必须 ok=false、rc=2 且 preserve_previous=true")
        if self.batch not in _BATCHES:
            raise ValueError(f"非法 MC batch: {self.batch!r}")
        if not self.business_day:
            raise ValueError("business_day 必填")

    def as_dict(self) -> dict[str, Any]:
        """返回不含可变内部引用的 JSON 友好对象。"""

        return {
            "status": self.status,
            "ok": self.ok,
            "rc": self.rc,
            "degraded": self.degraded,
            "preserve_previous": self.preserve_previous,
            "receipt_id": self.receipt_id,
            "batch": self.batch,
            "business_day": self.business_day,
            "pack_id": self.pack_id,
            "pack_sha256": self.pack_sha256,
            "provider_id": self.provider_id,
            "source_kind": self.source_kind,
            "quality_status": self.quality_status,
            "reason_code": self.reason_code,
            "error": self.error,
            "market_input": dict(self.market_input) if self.market_input is not None else None,
            "evidence": dict(self.evidence),
        }

    def __getitem__(self, key: str) -> Any:
        return self.as_dict()[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self.as_dict())

    def __len__(self) -> int:
        return len(self.as_dict())


def _receipt_id(
    *, status: str, batch: str, business_day: str, pack_sha256: str | None, reason_code: str | None
) -> str:
    payload = json.dumps(
        [status, batch, business_day, pack_sha256 or "", reason_code or ""],
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return "mc-input-" + hashlib.sha256(payload).hexdigest()[:24]


def _blocked(
    *,
    batch: str,
    business_day: dt.date,
    reason_code: str,
    error: str,
    evidence: Mapping[str, Any] | None = None,
    pack_id: str | None = None,
    pack_sha256: str | None = None,
    provider_id: str | None = None,
    source_kind: str | None = None,
    quality_status: str | None = None,
) -> McInputReceipt:
    day = business_day.isoformat()
    return McInputReceipt(
        status="BLOCKED",
        ok=False,
        rc=2,
        preserve_previous=True,
        batch=batch,
        business_day=day,
        receipt_id=_receipt_id(
            status="BLOCKED",
            batch=batch,
            business_day=day,
            pack_sha256=pack_sha256,
            reason_code=reason_code,
        ),
        pack_id=pack_id,
        pack_sha256=pack_sha256,
        provider_id=provider_id,
        source_kind=source_kind,
        quality_status=quality_status,
        reason_code=reason_code,
        error=error,
        evidence=dict(evidence or {}),
    )


def _call_port(
    port: McMarketDataPort,
    *,
    batch: str,
    business_day: dt.date,
    profile: Mapping[str, Any] | None,
) -> Any:
    """调用显式 port 方法；兼容同一端口的 keyword/positional 实现。"""

    names = ("get_market_input", "fetch_market_input", "fetch", "resolve", "load")
    method = next(
        (getattr(port, name, None) for name in names if callable(getattr(port, name, None))), None
    )
    if method is None:
        raise TypeError("McMarketDataPort 缺少 get_market_input/fetch_market_input 方法")
    kwargs = {"batch": batch, "business_day": business_day, "profile": profile}
    try:
        return method(**kwargs)
    except TypeError as keyword_error:
        # 一些轻量测试桩只声明 positional 参数；只在签名确实不接受关键字时重试。
        try:
            signature = inspect.signature(method)
        except (TypeError, ValueError):
            signature = None
        if signature is not None:
            accepts_kwargs = any(
                parameter.kind == inspect.Parameter.VAR_KEYWORD
                for parameter in signature.parameters.values()
            )
            if accepts_kwargs or set(kwargs) <= set(signature.parameters):
                # 签名接受这组关键字时，TypeError 来自实现本身；不能再次调用，
                # 否则可能重复写入、重复请求或掩盖原始异常。
                raise
        try:
            return method(batch, business_day, profile)
        except TypeError as positional_error:
            raise keyword_error from positional_error


def _pack_from_result(result: Any) -> MarketInputPack:
    if isinstance(result, MarketInputPack):
        return result
    if isinstance(result, Mapping):
        if isinstance(result.get("pack"), MarketInputPack):
            return result["pack"]
        payload = result.get("pack") if isinstance(result.get("pack"), Mapping) else result
        if isinstance(payload, Mapping):
            return MarketInputPack.from_dict(payload, verify_references=False)
    raise TypeError("MC port 必须返回 MarketInputPack 或完整 pack payload")


def _profile_source(profile: Mapping[str, Any] | None) -> str | None:
    if profile is None:
        return None
    value = profile.get("source_kind")
    return str(value).strip() if isinstance(value, str) and value.strip() else None


def _reject_implicit_source(source: str | None) -> str | None:
    if source is None:
        return "行情输入缺少显式 source_kind/provider profile"
    normalized = source.strip().lower()
    if normalized in _IMPLICIT_XTDATA:
        return f"拒绝隐式 xtdata source_kind: {source!r}"
    return None


def _inspect_sources(
    pack: MarketInputPack,
    *,
    profile: Mapping[str, Any] | None,
) -> tuple[str | None, str | None, str | None, dict[str, Any]]:
    payload = pack.payload
    sources: set[str] = set()
    providers: set[str] = set()
    producers: set[str] = set()
    quality: set[str] = set()
    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    for item in datasets.values():
        if not isinstance(item, Mapping):
            continue
        for key, target in (("source_kind", sources), ("provider_id", providers)):
            value = item.get(key)
            if isinstance(value, str) and value.strip():
                target.add(value.strip())
        provenance = item.get("provenance")
        q = (
            provenance.get("quality_status")
            if isinstance(provenance, Mapping)
            else item.get("quality_status")
        )
        if isinstance(q, str) and q.strip():
            quality.add(q.strip().upper())
    for item in artifacts.values():
        if not isinstance(item, Mapping):
            continue
        for key, target in (("source_kind", sources), ("producer_id", producers)):
            value = item.get(key)
            if isinstance(value, str) and value.strip():
                target.add(value.strip())
        q = item.get("quality_status")
        if isinstance(q, str) and q.strip():
            quality.add(q.strip().upper())
    profile_source = _profile_source(profile)
    if profile_source:
        sources.add(profile_source)
    if len(sources) > 1:
        raise ValueError("MC 输入混用多个 source_kind: " + ",".join(sorted(sources)))
    source = next(iter(sources), None)
    source_error = _reject_implicit_source(source)
    if source_error:
        raise ValueError(source_error)
    if profile_source and source and profile_source != source:
        raise ValueError(f"profile source_kind 与 pack 不一致: {profile_source!r} != {source!r}")
    if len(providers) > 1:
        raise ValueError("MC 输入混用多个 provider_id: " + ",".join(sorted(providers)))
    provider = next(iter(providers), None)
    if profile is not None:
        profile_provider = profile.get("provider_id")
        if profile_provider is not None and str(profile_provider).strip() != provider:
            raise ValueError("profile provider_id 与 pack 不一致")
    quality_status = next(iter(quality), None) if len(quality) == 1 else None
    if len(quality) > 1:
        raise ValueError("MC 输入质量状态不一致: " + ",".join(sorted(quality)))
    if quality_status is not None and quality_status not in _QUALITY_PASS:
        raise ValueError(f"MC 输入 quality_status 未通过: {quality_status}")
    return (
        source,
        provider,
        quality_status,
        {
            "source_kinds": sorted(sources),
            "provider_ids": sorted(providers),
            "producer_ids": sorted(producers),
            "quality_statuses": sorted(quality),
        },
    )


def _validate_profile(
    *, batch: str, profile: Mapping[str, Any] | None, source_kind: str | None
) -> None:
    if batch != "mc_realtime":
        return
    if not isinstance(profile, Mapping):
        raise ValueError("mc_realtime 缺少显式 realtime profile")
    realtime = profile.get("realtime_receipt", profile)
    if not isinstance(realtime, Mapping):
        raise ValueError("mc_realtime realtime profile 必须是对象")
    if source_kind is None:
        raise ValueError("mc_realtime profile 缺少 source_kind")
    validate_realtime_profile(source_kind, realtime)


def resolve_and_guard(
    port: McMarketDataPort,
    business_day: dt.date,
    *,
    batch: str = "mc_daily",
    profile: Mapping[str, Any] | None = None,
    quality_store: Any | None = None,
    require_quality_receipt: bool = False,
    writer: Callable[[McInputReceipt], Any] | None = None,
) -> McInputReceipt:
    """通过 MC 输入闸并返回统一 receipt。

    ``BLOCKED`` 在调用 writer 前返回，且固定 ``preserve_previous=True``。caller
    自身不持有旧池/series，也不连接任何隐式行情源。
    """

    if not isinstance(business_day, dt.date) or isinstance(business_day, dt.datetime):
        raise TypeError("business_day 必须是 date")
    if batch not in _BATCHES:
        raise ValueError(f"不支持的 MC batch: {batch}")
    try:
        result = _call_port(port, batch=batch, business_day=business_day, profile=profile)
        pack = _pack_from_result(result)
        source, provider, quality_status, source_evidence = _inspect_sources(pack, profile=profile)
        _validate_profile(batch=batch, profile=profile, source_kind=source)
        decision = resolve_mc_market_input(
            pack,
            business_day,
            batch=batch,
            quality_store=quality_store,
            require_quality_receipt=require_quality_receipt,
        )
    except Exception as exc:
        return _blocked(
            batch=batch,
            business_day=business_day,
            reason_code="MC_INPUT_GUARD_BLOCKED",
            error=str(exc),
        )
    if decision.get("status") != "OK":
        return _blocked(
            batch=batch,
            business_day=business_day,
            reason_code=str(decision.get("error_code") or "MC_INPUT_GUARD_BLOCKED"),
            error=str(decision.get("error") or "MC 输入校验失败"),
            evidence=source_evidence,
            pack_id=str(decision.get("market_input", {}).get("pack_id") or "") or None,
            pack_sha256=str(decision.get("market_input", {}).get("pack_sha256") or "") or None,
            provider_id=provider,
            source_kind=source,
            quality_status=quality_status,
        )
    evidence = dict(source_evidence)
    market_input = decision.get("market_input")
    if isinstance(market_input, Mapping):
        evidence["market_input"] = dict(market_input)
    pack_id = str(market_input.get("pack_id") or "") if isinstance(market_input, Mapping) else ""
    pack_sha = (
        str(market_input.get("pack_sha256") or "") if isinstance(market_input, Mapping) else ""
    )
    receipt = McInputReceipt(
        status="OK",
        ok=True,
        rc=0,
        preserve_previous=False,
        batch=batch,
        business_day=business_day.isoformat(),
        receipt_id=_receipt_id(
            status="OK",
            batch=batch,
            business_day=business_day.isoformat(),
            pack_sha256=pack_sha or None,
            reason_code=None,
        ),
        pack_id=pack_id or None,
        pack_sha256=pack_sha or None,
        provider_id=provider,
        source_kind=source,
        quality_status=quality_status,
        market_input=market_input if isinstance(market_input, Mapping) else None,
        evidence=evidence,
    )
    if writer is not None:
        try:
            writer(receipt)
        except Exception as exc:
            return _blocked(
                batch=batch,
                business_day=business_day,
                reason_code="MC_WRITER_BLOCKED",
                error=str(exc),
                evidence=evidence,
                pack_id=receipt.pack_id,
                pack_sha256=receipt.pack_sha256,
                provider_id=provider,
                source_kind=source,
                quality_status=quality_status,
            )
    return receipt


__all__ = ["McInputReceipt", "McMarketDataPort", "resolve_and_guard"]
