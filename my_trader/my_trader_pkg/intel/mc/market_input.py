"""mc 批次的 MarketInputPack 闸。

当前仓库没有独立的 mc 池写入口，因此先把 P5 的输入边界落成可复用 resolver。
未来 mc writer 接线时只能消费该 resolver 返回的 pack 证据，不能恢复旧的直连取数。

**接线状态（2026-11-24 股票池审计 BC-15 核实）**：本包无生产调用方（仅 ``caller`` 与
``tests/test_intel_mc_*``），属预留输入边界、尚未生效的生产闸；不得据其存在推断 mc
泳道已有 pack 闸。来源白名单不含 ``fake``：FakeProvider 只服务契约测试，测试需要时
monkeypatch ``_MC_ALLOWED_SOURCES`` / ``_MC_DAILY_SOURCES`` 注入。
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.intel.market_data.errors import MarketInputError

_MC_BATCHES = frozenset({"mc_daily", "mc_realtime"})
_MC_ALLOWED_SOURCES = frozenset({"miniquote_xtdata_history", "miniquote_xtdata_realtime"})
_MC_DAILY_SOURCES = frozenset({"miniquote_xtdata_history"})


class McMarketInputError(MarketInputError):
    """mc 批次缺少可消费的统一行情输入。"""


def _source_root(value: Any) -> str:
    return str(value or "").strip().lower().split("/", 1)[0]


def _validate_source_contract(payload: Mapping[str, Any], *, batch: str) -> None:
    """校验 MC 输入的 provider/source 身份与能力证据。"""

    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    if not isinstance(datasets, Mapping) or not isinstance(artifacts, Mapping):
        raise McMarketInputError("mc 批次 datasets/artifacts 必须是对象")
    seen: set[str] = set()
    for name, item in (*datasets.items(), *artifacts.items()):
        if not isinstance(item, Mapping):
            raise McMarketInputError(f"mc 输入 {name} 必须是对象")
        is_dataset = name in datasets
        provider = item.get("provider_id") or item.get("producer_id")
        source = item.get("source_kind") or provider
        if is_dataset and not isinstance(item.get("source_kind"), str):
            raise McMarketInputError(f"mc 输入 {name} 缺少 source_kind")
        provider_root = _source_root(provider)
        source_root = _source_root(source)
        if not provider_root or not source_root:
            raise McMarketInputError(f"mc 输入 {name} 缺少 provider_id/source_kind")
        if source_root != "artifact_store" and provider_root != source_root:
            raise McMarketInputError(
                f"mc 输入 {name} provider_id/source_kind 不一致: {provider!r} != {source!r}"
            )
        allowed = _MC_DAILY_SOURCES if batch == "mc_daily" else _MC_ALLOWED_SOURCES
        if source_root not in allowed:
            raise McMarketInputError(f"mc 输入 {name} 来源不承担该批次行情: {source!r}")
        seen.add(source_root)
        if is_dataset:
            evidence = item.get("capability_evidence")
            if not isinstance(evidence, Mapping) or not evidence:
                raise McMarketInputError(f"mc 输入 {name}.capability_evidence 缺失")
    if not seen:
        raise McMarketInputError("mc 批次缺少 provider/source_kind 证据")


def validate_mc_market_input_pack(
    pack: Any,
    business_day: dt.date,
    *,
    batch: str = "mc_daily",
    quality_store: Any | None = None,
    require_quality_receipt: bool = False,
) -> dict[str, Any]:
    """验证 mc 批次 pack，生产路径可强制复核真实质量收据。"""

    if batch not in _MC_BATCHES:
        raise McMarketInputError(f"不支持的 mc 批次: {batch}")
    if pack is None:
        raise McMarketInputError("mc 批次缺少 MarketInputPack")
    validator = getattr(pack, "validate_for_batch", None)
    if not callable(validator):
        raise McMarketInputError("mc 批次只接受带批次校验能力的 MarketInputPack")
    try:
        payload = validator(batch, verify_references=True)
    except Exception as exc:
        raise McMarketInputError(f"mc 批次 MarketInputPack 校验失败: {exc}") from exc
    if not isinstance(payload, Mapping):
        raise McMarketInputError("mc 批次 MarketInputPack 校验结果必须是对象")
    _validate_source_contract(payload, batch=batch)
    expected_day = business_day.isoformat()
    if str(payload.get("business_day")) != expected_day:
        raise McMarketInputError(
            f"mc 批次业务日不一致: pack={payload.get('business_day')!r}, expected={expected_day!r}"
        )
    providers: set[str] = set()
    for item in (*payload.get("datasets", {}).values(), *payload.get("artifacts", {}).values()):
        if isinstance(item, Mapping):
            for key in ("provider_id", "source_kind"):
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    providers.add(value.strip())
    if not providers:
        raise McMarketInputError("mc 批次缺少 provider/source_kind 证据")
    if require_quality_receipt:
        quality_validator = getattr(pack, "validate_quality_for_batch", None)
        if not callable(quality_validator):
            raise McMarketInputError("mc live 批次缺少 QualityRunStore 质量校验入口")
        if quality_store is None:
            from my_trader_pkg.market.data_quality import QualityRunStore

            quality_store = QualityRunStore()
        try:
            quality_validator(
                batch,
                quality_store=quality_store,
                verify_references=True,
                allow_warnings=False,
            )
        except Exception as exc:
            raise McMarketInputError(f"mc 批次质量收据未通过: {exc}") from exc
    return {
        "batch": batch,
        "pack_id": str(payload.get("pack_id") or ""),
        "pack_sha256": str(getattr(pack, "pack_sha256", "") or ""),
        "business_day": expected_day,
        "purpose": str(payload.get("purpose") or ""),
        "cutoff_id": str(payload.get("cutoff_id") or ""),
        "datasets": sorted(str(name) for name in payload.get("datasets", {})),
        "artifacts": sorted(str(name) for name in payload.get("artifacts", {})),
        "provider_profiles": sorted(providers),
        "quality_receipt_verified": require_quality_receipt,
    }


def resolve_mc_market_input(
    pack: Any,
    business_day: dt.date,
    *,
    batch: str = "mc_daily",
    quality_store: Any | None = None,
    require_quality_receipt: bool = False,
) -> dict[str, Any]:
    """返回 mc 消费决策；失败时返回 BLOCKED，供 writer 保留旧结论。"""

    try:
        evidence = validate_mc_market_input_pack(
            pack,
            business_day,
            batch=batch,
            quality_store=quality_store,
            require_quality_receipt=require_quality_receipt,
        )
    except McMarketInputError as exc:
        return {
            "ok": False,
            "status": "BLOCKED",
            "degraded": False,
            "error_code": "MC_MARKET_INPUT_BLOCKED",
            "error": str(exc),
            "batch": batch,
            "business_day": business_day.isoformat(),
            "preserve_previous": True,
        }
    return {
        "ok": True,
        "status": "OK",
        "degraded": False,
        "batch": batch,
        "business_day": business_day.isoformat(),
        "preserve_previous": False,
        "market_input": evidence,
    }


__all__ = [
    "McMarketInputError",
    "resolve_mc_market_input",
    "validate_mc_market_input_pack",
]
