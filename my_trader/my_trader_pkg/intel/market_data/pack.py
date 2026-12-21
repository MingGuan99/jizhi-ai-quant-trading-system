"""MarketInputPack 的 schema、规范化摘要和原子读写。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from .errors import MarketInputError, UnsupportedProviderError
from .models import _canonical
from .provider import (
    ALLOWED_SOURCE_KINDS,
    PRODUCTION_SOURCE_KINDS,
    CANONICAL_REALTIME_SOURCE_KIND,
    _source_root,
    _ARTIFACT_STORAGE_SOURCE_KINDS,
    _validate_provider_source_alignment,
    validate_production_input_source,
    LEGACY_SOURCE_KINDS,
    validate_production_source_kind,
    validate_source_mix,
    validate_source_kind,
)
from .pack_lineage import _validate_lineage_ref, _validate_production_lineage
from .publication import (
    commit_pack_publication,
    is_historical_contract as _is_historical_contract,
)
from .registry import get_batch_requirement

SCHEMA_VERSION = 1
_SHA256_RE = re.compile(r"[0-9a-f]{64}")
PURPOSES = frozenset({"production", "shadow", "measurement", "test", "backfill"})
REQUIRED_TOP_LEVEL = frozenset(
    {
        "schema_version",
        "pack_id",
        "purpose",
        "created_at",
        "expires_at",
        "producer_release",
        "business_day",
        "cutoff_id",
        "as_of",
        "expected_scope",
        "datasets",
        "artifacts",
    }
)
REQUIRED_DATASET_FIELDS = frozenset(
    {
        "provider_id",
        "source_kind",
        "reference",
        "coverage",
        "latest_data_day",
        "price_basis",
        "fill_data",
        "capability_evidence",
        "provenance",
    }
)
QUALITY_PASS_STATES = frozenset({"PASS", "PROVEN", "OK", "HEALTHY", "READY"})
_LINEAGE_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_PRODUCTION_LINEAGE_FIELDS = (
    "manifest_ref",
    "quality_evidence",
    "collection_receipt",
    "producer_run_id",
    "business_day",
    "as_of",
    "cutoff_id",
)

LANE_CUTOFF_IDS: dict[str, str] = {
    "universe": "afterclose",
    "st_scan": "afterclose",
    "thermometer": "afterclose",
    # bc_validate 只消费盘后截面（BC-12）：函数级取包也钉 afterclose，不认其他截面。
    "bc_validate": "afterclose",
}


def canonical_json_bytes(value: Mapping[str, Any]) -> bytes:
    return _canonical(value)


def canonical_sha256(value: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_rfc3339(value: Any, field_name: str) -> dt.datetime:
    if not isinstance(value, str):
        raise MarketInputError(f"{field_name} 必须是 RFC3339 字符串")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MarketInputError(f"{field_name} 不是合法 RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MarketInputError(f"{field_name} 必须带时区")
    return parsed


def _validate_reference(reference: Any, field_name: str) -> None:
    if not isinstance(reference, Mapping):
        raise MarketInputError(f"{field_name}.reference 必须是对象")
    path = reference.get("path")
    digest = reference.get("sha256")
    if not isinstance(path, str) or not Path(path).is_absolute():
        raise MarketInputError(f"{field_name}.reference.path 必须是绝对路径")
    if not isinstance(digest, str) or _LINEAGE_SHA256.fullmatch(digest.lower()) is None:
        raise MarketInputError(f"{field_name}.reference.sha256 必须是 64 位十六进制摘要")


def validate_pack(
    payload: Mapping[str, Any],
    *,
    verify_references: bool = False,
    allow_legacy_sources: bool = False,
) -> dict[str, Any]:
    if not isinstance(payload, Mapping):
        raise MarketInputError("pack 根节点必须是对象")
    missing = REQUIRED_TOP_LEVEL - payload.keys()
    if missing:
        raise MarketInputError(f"pack 缺少必填字段: {sorted(missing)}")
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise MarketInputError(f"不支持的 pack schema_version: {payload.get('schema_version')!r}")
    if payload.get("purpose") not in PURPOSES:
        raise MarketInputError(f"非法 pack purpose: {payload.get('purpose')!r}")
    if not isinstance(payload.get("pack_id"), str) or not payload["pack_id"]:
        raise MarketInputError("pack_id 必须非空")
    if not isinstance(payload.get("business_day"), str):
        raise MarketInputError("business_day 必须是 YYYY-MM-DD")
    try:
        dt.date.fromisoformat(payload["business_day"])
    except ValueError as exc:
        raise MarketInputError("business_day 不是 YYYY-MM-DD") from exc
    cutoff_id = payload.get("cutoff_id")
    if not isinstance(cutoff_id, str) or not cutoff_id.strip():
        raise MarketInputError("cutoff_id 必须是非空字符串")
    for field_name in ("created_at", "expires_at", "as_of"):
        _parse_rfc3339(payload[field_name], field_name)
    if not isinstance(payload.get("datasets"), Mapping) or not isinstance(
        payload.get("artifacts"), Mapping
    ):
        raise MarketInputError("datasets/artifacts 必须是对象")
    if not isinstance(payload.get("expected_scope"), Mapping):
        raise MarketInputError("expected_scope 必须是对象")
    for dataset, item in payload["datasets"].items():
        if not isinstance(dataset, str) or not isinstance(item, Mapping):
            raise MarketInputError("datasets 键和值必须是字符串/对象")
        missing_dataset = REQUIRED_DATASET_FIELDS - item.keys()
        if missing_dataset:
            raise MarketInputError(f"dataset {dataset} 缺少字段: {sorted(missing_dataset)}")
        source_kind = item.get("source_kind")
        try:
            normalized_source = str(source_kind).strip().lower()
            if not allow_legacy_sources and normalized_source not in PRODUCTION_SOURCE_KINDS:
                raise ValueError(f"生产行情禁止来源: {source_kind!r}")
            validate_source_kind(normalized_source)
        except Exception as exc:
            raise MarketInputError(f"dataset {dataset} source_kind 非法") from exc
        _validate_provider_source_alignment(item, name=f"datasets.{dataset}", dataset=True)
        if payload.get("purpose") in {"production", "backfill"}:
            _validate_consumption_source(
                item, name=dataset, dataset=True, verify_lineage=verify_references
            )
        _validate_reference(item["reference"], f"datasets.{dataset}")
        if not isinstance(item.get("coverage"), Mapping):
            raise MarketInputError(f"dataset {dataset}.coverage 必须是对象")
        if not isinstance(item.get("fill_data"), bool):
            raise MarketInputError(f"dataset {dataset}.fill_data 必须显式 bool")
        if not isinstance(item.get("price_basis"), str) or not item["price_basis"]:
            raise MarketInputError(f"dataset {dataset}.price_basis 必填")
        if not isinstance(item.get("provenance"), Mapping):
            raise MarketInputError(f"dataset {dataset}.provenance 必须是对象")
        if verify_references:
            reference = item["reference"]
            if (
                not Path(reference["path"]).is_file()
                or file_sha256(reference["path"]) != reference["sha256"].lower()
            ):
                raise MarketInputError(f"dataset {dataset}.reference 摘要不符或文件不存在")
        if payload.get("purpose") in {"production", "backfill"}:
            _validate_production_lineage(
                item,
                name=f"datasets.{dataset}",
                payload=payload,
                verify_references=verify_references,
            )
    for name, item in payload["artifacts"].items():
        if not isinstance(item, Mapping):
            raise MarketInputError(f"artifact {name} 必须是对象")
        for field_name in (
            "artifact_type",
            "producer_id",
            "artifact_schema_version",
            "reference",
            "business_day",
            "as_of",
            "quality_status",
            "producer_run_id",
        ):
            if field_name not in item:
                raise MarketInputError(f"artifact {name} 缺少字段: {field_name}")
        source_kind = item.get("source_kind")
        if source_kind is not None:
            try:
                normalized_source = str(source_kind).strip().lower()
                if not allow_legacy_sources and normalized_source not in (
                    PRODUCTION_SOURCE_KINDS | _ARTIFACT_STORAGE_SOURCE_KINDS
                ):
                    raise ValueError(f"生产行情禁止来源: {source_kind!r}")
                validate_source_kind(normalized_source)
            except Exception as exc:
                raise MarketInputError(f"artifact {name} source_kind 非法") from exc
        _validate_provider_source_alignment(item, name=f"artifacts.{name}", dataset=False)
        if payload.get("purpose") == "production":
            producer_root = _source_root(item.get("producer_id"))
            try:
                validate_production_input_source(
                    item,
                    dataset=False,
                    realtime=producer_root == CANONICAL_REALTIME_SOURCE_KIND,
                )
            except UnsupportedProviderError as exc:
                raise MarketInputError(f"artifact {name} 生产行情来源拒绝: {exc}") from exc
        if payload.get("purpose") in {"production", "backfill"}:
            _validate_consumption_source(
                item, name=name, dataset=False, verify_lineage=verify_references
            )
            if item["artifact_type"] != name:
                raise MarketInputError(f"artifact {name} 类型与输入名称不一致")
            _validate_production_lineage(
                item,
                name=f"artifacts.{name}",
                payload=payload,
                verify_references=verify_references,
                dataset=False,
            )
        _validate_reference(item["reference"], f"artifacts.{name}")
        if verify_references:
            reference = item["reference"]
            if (
                not Path(reference["path"]).is_file()
                or file_sha256(reference["path"]) != reference["sha256"].lower()
            ):
                raise MarketInputError(f"artifact {name}.reference 摘要不符或文件不存在")
    if payload["purpose"] in {"production", "backfill"}:
        validate_source_mix(payload)
    return dict(payload)


def _producer_identity(item: Mapping[str, Any], *, dataset: bool, name: str) -> tuple[str, str]:
    """返回单条输入的唯一生产者身份，并拒绝模糊/复合身份。"""
    producer_key = "provider_id" if dataset else "producer_id"
    producer = item.get(producer_key)
    origin = item.get("provenance", {}) if dataset else item
    run_id = origin.get("producer_run_id")
    if not isinstance(producer, str) or not producer.strip():
        raise MarketInputError(f"{name} 的 {producer_key} 必须是非空字符串")
    if not isinstance(run_id, str) or not run_id.strip():
        raise MarketInputError(f"{name} 的 producer_run_id 必须是非空字符串")
    alias_key = "producer_id" if dataset else "provider_id"
    alias = item.get(alias_key)
    if alias is not None and alias != producer:
        raise MarketInputError(f"{name} 同时声明了冲突的 producer/provider 身份")
    return producer, run_id


def _validate_consumption_source(
    item: Mapping[str, Any], *, name: str, dataset: bool, verify_lineage: bool = False
) -> str:
    producer = item.get("provider_id" if dataset else "producer_id")
    source = item.get("source_kind")
    source = _source_root(producer) if source in (None, "artifact_store") else str(source)
    source = validate_production_source_kind(
        source, realtime=source == CANONICAL_REALTIME_SOURCE_KIND, profile=item, dataset=dataset
    )
    if verify_lineage or source in LEGACY_SOURCE_KINDS:
        provenance = item.get("provenance") if dataset else item
        if not isinstance(provenance, Mapping):
            raise MarketInputError(f"{name} 缺少真实来源血缘")
        for field, key in (("manifest_ref", "source_id"), ("collection_receipt", "source_kind")):
            receipt = _validate_lineage_ref(
                provenance.get(field), f"{name}.{field}", verify_references=True
            )
            if receipt["payload"].get(key) != source or (
                field == "collection_receipt"
                and _source_root(receipt["payload"].get("producer_id")) != source
            ):
                label = "生产来源血缘不一致"
                if source in LEGACY_SOURCE_KINDS:
                    label = "生产行情禁止 legacy BigQMT 来源冒用其他 provider 血缘"
                raise MarketInputError(f"{name}: {label}")
    return source


def _validate_batch_item_alignment(
    item: Mapping[str, Any],
    *,
    name: str,
    dataset: bool,
    business_day: str,
    as_of: dt.datetime,
) -> tuple[str, str]:
    producer, _ = _producer_identity(item, dataset=dataset, name=name)
    # 批次入口复核生产来源，test/measurement 标签不授予豁免。
    _validate_provider_source_alignment(item, name=name, dataset=dataset)
    try:
        _validate_consumption_source(item, name=name, dataset=dataset)
    except ValueError as exc:
        raise MarketInputError(str(exc)) from exc
    if dataset:
        provenance = item.get("provenance")
        if not isinstance(provenance, Mapping):
            raise MarketInputError(f"{name}.provenance 必须是对象")
        quality_status = provenance.get("quality_status")
        if "business_day" in provenance and provenance["business_day"] != business_day:
            raise MarketInputError(f"{name} 的 business_day 与 pack 不一致")
        if (
            "as_of" in provenance
            and _parse_rfc3339(provenance["as_of"], f"{name}.provenance.as_of") != as_of
        ):
            raise MarketInputError(f"{name} 的 as_of 与 pack 不一致")
        latest_data_day = item.get("latest_data_day")
        if (
            latest_data_day is not None
            and _parse_rfc3339(f"{latest_data_day}T00:00:00Z", f"{name}.latest_data_day")
            .date()
            .isoformat()
            > business_day
        ):
            raise MarketInputError(f"{name}.latest_data_day 晚于 pack.business_day")
    else:
        quality_status = item.get("quality_status")
        if item.get("business_day") != business_day:
            raise MarketInputError(f"{name} 的 business_day 与 pack 不一致")
        if _parse_rfc3339(item.get("as_of"), f"{name}.as_of") != as_of:
            raise MarketInputError(f"{name} 的 as_of 与 pack 不一致")
    if not isinstance(quality_status, str) or not quality_status.strip():
        raise MarketInputError(f"{name}.quality_status 必填")
    return producer, quality_status.upper()


def validate_pack_for_batch(
    payload: Mapping[str, Any],
    batch: str,
    *,
    verify_references: bool = False,
    expected_business_day: dt.date | str | None = None,
    expected_cutoff_id: str | None = None,
    historical_date: dt.date | None = None,
) -> dict[str, Any]:
    """按 BATCH_REQUIREMENTS 校验必需项及身份、时间、质量；可选项可缺失或降级。"""
    value = validate_pack(payload, verify_references=verify_references)
    if value["purpose"] == "backfill":
        from .universe_backfill import validate_backfill_contract

        validate_backfill_contract(
            value, historical_date, batch=batch, verify_references=verify_references
        )
    elif historical_date is not None:
        from .universe_backfill import ERR_HISTORICAL_DATE_REQUIRES_BACKFILL

        raise MarketInputError(
            f"{ERR_HISTORICAL_DATE_REQUIRES_BACKFILL}: 历史入口只接受 backfill pack"
        )
    try:
        requirement = get_batch_requirement(batch)
    except KeyError as exc:
        raise MarketInputError(str(exc)) from exc
    if requirement.optional_policy not in {
        "display_only",
        "drop_dimension",
        "degrade_only",
        "none",
    }:
        raise MarketInputError(f"{batch} 的 optional_policy 非法: {requirement.optional_policy!r}")
    business_day = value["business_day"]
    if expected_business_day is not None:
        expected_day = (
            expected_business_day.isoformat()
            if isinstance(expected_business_day, dt.date)
            else str(expected_business_day)
        )
        if business_day != expected_day:
            raise MarketInputError(
                f"batch {batch} 业务日不一致: pack={business_day!r}, expected={expected_day!r}"
            )
    if expected_cutoff_id is not None and value["cutoff_id"] != expected_cutoff_id:
        raise MarketInputError(
            f"batch {batch} cutoff_id 不一致: pack={value['cutoff_id']!r}, "
            f"expected={expected_cutoff_id!r}"
        )
    as_of = _parse_rfc3339(value["as_of"], "as_of")
    datasets = value["datasets"]
    artifacts = value["artifacts"]
    for name in set(datasets).intersection(artifacts):
        raise MarketInputError(f"{name} 同时出现在 datasets 与 artifacts")

    def _item(name: str) -> tuple[Mapping[str, Any] | None, bool]:
        if name in datasets:
            return datasets[name], True
        if name in artifacts:
            return artifacts[name], False
        return None, True

    for name in requirement.required:
        item, is_dataset = _item(name)
        if item is None:
            raise MarketInputError(f"batch {batch} 缺少 required 输入: {name}")
        _, quality_status = _validate_batch_item_alignment(
            item, name=name, dataset=is_dataset, business_day=business_day, as_of=as_of
        )
        if quality_status not in QUALITY_PASS_STATES:
            raise MarketInputError(
                f"batch {batch} 的 required 输入 {name} quality_status={quality_status!r} 未达到通过状态"
            )
    validate_source_mix(value, names=requirement.required)
    for name in requirement.optional:
        item, is_dataset = _item(name)
        if item is not None:
            _validate_batch_item_alignment(
                item, name=name, dataset=is_dataset, business_day=business_day, as_of=as_of
            )
    return value


def _daily_quality_age_limit(
    value: Mapping[str, Any],
    name: str,
    item: Mapping[str, Any],
    limit: float,
    now: dt.datetime | None,
    *,
    dataset: bool = True,
) -> float:
    """日频盘后截面沿用原收据；消费窗口止于下一交易日 09:15（正常完成界限）。

    2026-11-30 用户裁决（``pool_contract.md`` §7）：业务日 D 的产物只要在
    ``next_trading_day(D)`` 09:15 前完成落盘，一律按正常产出验收。故合法窗口取
    ``[D 00:00, carry_over_deadline(D))``，节前/周五产物跨周末与长假仍然可用；
    截止算术只有 ``market.trading_session.carry_over_deadline`` 一个家，不按自然日
    加一推导。同时仍受包寿命（``expires_at``）约束，真正过期（越过窗口或包寿命）
    或未来时间一律拒绝，且有效寿命上限由同一条截止线推出。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.market.trading_session import carry_over_deadline
    from my_trader_pkg.research.dataset_manifest import validate_manifest

    # 数据集名来自 BATCH_REQUIREMENTS 的固定日频合同，不由 provider 名授予时效。
    primary_daily = {"stock_daily", "index_daily", "calendar"}
    auxiliary_daily = {
        "sector_members",
        "instrument_detail",
        "financial",
        "limit_pool",
        "industry_sw1",
    }
    if name not in primary_daily | auxiliary_daily:
        return limit
    if value["purpose"] != "production" or value["cutoff_id"] != "afterclose":
        return limit
    now = _parse_rfc3339((now or dt.datetime.now(dt.UTC)).isoformat(), "now")
    day = dt.date.fromisoformat(value["business_day"])
    created = _parse_rfc3339(value["created_at"], "created_at")
    expires = _parse_rfc3339(value["expires_at"], "expires_at")
    as_of = _parse_rfc3339(value["as_of"], "as_of")
    now_cn = now.astimezone(CN_TZ)
    created_cn = created.astimezone(CN_TZ)
    as_of_cn = as_of.astimezone(CN_TZ)
    # 业务日 D 的盘后截面可服务到下一交易日 09:15（盘前竞价前）；越过即视为过期。
    deadline = carry_over_deadline(day)
    day_start = dt.datetime.combine(day, dt.time(0, 0), CN_TZ)
    if (
        now_cn >= deadline
        or created_cn < day_start
        or created_cn >= deadline
        or as_of_cn < day_start
        or as_of_cn >= deadline
        or created > now
        or as_of > now
        or expires <= now
        or expires <= created
        or item.get("latest_data_day", None if dataset else item.get("business_day"))
        != day.isoformat()
    ):
        raise MarketInputError(f"{name} 日频截面业务日或有效期无效")
    provenance = item["provenance"] if dataset else item
    manifest_ref = _validate_lineage_ref(
        provenance["manifest_ref"], f"{name}.manifest_ref", verify_references=True
    )
    manifest = validate_manifest(manifest_ref["payload"], verify_content_hash=True)
    observed = _parse_rfc3339(manifest.source_observed_at, "source_observed_at")
    manifest_as_of = _parse_rfc3339(manifest.as_of, "manifest.as_of")
    # 独立日频补件保留原封存时点；同日先封存、后组合不重盖质量时间。
    manifest_time_matches = (
        manifest_as_of == as_of
        if name in primary_daily
        else observed <= manifest_as_of <= as_of and manifest_as_of.astimezone(CN_TZ).date() == day
    )
    if (
        manifest.schema_version != 2
        or manifest.dataset_id != name
        or manifest.quality_state != "valid"
        or manifest.source_id
        != (item["provider_id"] if dataset else _source_root(item["producer_id"]))
        or manifest.capture_run_id != provenance["producer_run_id"]
        or manifest.quality_report_ref != provenance["quality_evidence"]["run_id"]
        or not manifest_time_matches
        or observed.astimezone(CN_TZ).date() != day
        or observed > now
        or len(manifest.partitions) != 1
        or manifest.partitions[0]["sha256"] != item["reference"]["sha256"]
    ):
        raise MarketInputError(f"{name} 日频 manifest 与截面血缘不一致")
    # 有效寿命上限由同一条截止线推出：包寿命与「封存时点到下一交易日 09:15」
    # 两者取小，节前/周五产物因此不会被按自然日 1 天寿命提前判死。
    return min((expires - created).total_seconds(), (deadline - created).total_seconds())


def validate_pack_quality_for_batch(
    payload: Mapping[str, Any],
    batch: str,
    *,
    quality_store: Any,
    verify_references: bool = False,
    max_age_seconds: float = 300.0,
    daily_snapshot_cadence: bool = False,
    now: dt.datetime | None = None,
    min_score: float = 95.0,
    allow_warnings: bool = False,
    historical_date: dt.date | None = None,
    quality_anchor: dt.datetime | None = None,
) -> dict[str, Any]:
    """用 run_id、dataset_hash 和原收据重过质量闸；无效证据拒绝并保留旧结论。

    ``quality_anchor``（历史日专用，显式）把 300s 新鲜度窗口锚定到**封包时点**而不是
    重放墙钟：历史日包的质量原件随包封存，数小时后重放时 ``now - created_at`` 必然
    超过 300s，但「质量原件与封包同一事务」这一事实仍可核。锚定时仍只允许
    ``[anchor - max_age_seconds, anchor + max_age_seconds]`` 内的收据 —— 窗口长度
    不变、不放大，且收据的 run_id/dataset_hash/文件摘要仍逐项重验；生产当日路径
    （不传 ``quality_anchor``）完全不受影响。
    """
    if quality_store is None or not callable(getattr(quality_store, "require", None)):
        raise MarketInputError("quality_store 必须提供 QualityRunStore.require")
    value = validate_pack_for_batch(
        payload, batch, verify_references=verify_references, historical_date=historical_date
    )
    anchor: dt.datetime | None = None
    effective_max_age = max_age_seconds
    if quality_anchor is not None:
        if quality_anchor.tzinfo is None or quality_anchor.utcoffset() is None:
            raise MarketInputError("quality_anchor 必须带时区")
        reference_now = now or dt.datetime.now(dt.UTC)
        elapsed = (reference_now - quality_anchor).total_seconds()
        if elapsed < 0:
            raise MarketInputError("quality_anchor 不得晚于当前时点")
        anchor = quality_anchor
        # require() 的判据是 ``now - created_at <= max_age``；补上 (now - anchor) 后
        # 下界正好是 anchor - max_age，窗口长度不变。
        effective_max_age = max_age_seconds + elapsed
    requirement = get_batch_requirement(batch)
    datasets = value["datasets"]
    artifacts = value["artifacts"]

    def _required_item(name: str) -> Mapping[str, Any]:
        item = datasets.get(name) or artifacts.get(name)
        if not isinstance(item, Mapping):
            raise MarketInputError(f"batch {batch} 缺少 required 输入: {name}")
        return item

    consumed_names = requirement.required + tuple(
        name for name in requirement.optional if name in datasets or name in artifacts
    )
    for name in consumed_names:
        item = _required_item(name)
        provenance = item.get("provenance") if name in datasets else item
        if not isinstance(provenance, Mapping):
            raise MarketInputError(f"{name}.quality_evidence 缺失")
        evidence = provenance.get("quality_evidence")
        if not isinstance(evidence, Mapping):
            raise MarketInputError(f"{name}.quality_evidence 缺失")
        run_id = evidence.get("run_id")
        dataset_hash = evidence.get("dataset_hash")
        if not isinstance(run_id, str) or not run_id.strip():
            raise MarketInputError(f"{name}.quality_evidence.run_id 无效")
        if not isinstance(dataset_hash, str) or len(dataset_hash) != 64:
            raise MarketInputError(f"{name}.quality_evidence.dataset_hash 无效")
        try:
            age_limit = effective_max_age
            if daily_snapshot_cadence:
                age_limit = _daily_quality_age_limit(
                    value, name, item, age_limit, now, dataset=name in datasets
                )
            checked = quality_store.require(
                run_id,
                dataset_hash=dataset_hash,
                max_age_seconds=age_limit,
                min_score=min_score,
                allow_warnings=allow_warnings,
            )
            if anchor is not None:
                # 锚定时点之后 max_age 内封存的质量原件才属于同一次封包事务；
                # 更晚的收据无法证明与 pack 同源（且可能是另一次重封）。
                created = dt.datetime.fromtimestamp(checked["created_at"], dt.UTC)
                if created > anchor + dt.timedelta(seconds=max_age_seconds):
                    raise ValueError("QUALITY_RUN_AFTER_HISTORICAL_ANCHOR")
            if verify_references and value["purpose"] in {"production", "backfill"}:
                from my_trader_pkg.market.data_quality import QualityRunStore

                actual = json.loads(Path(item["reference"]["path"]).read_text(encoding="utf-8"))
                if QualityRunStore.data_hash(actual) != dataset_hash:
                    raise ValueError("QUALITY_RUN_DATASET_MISMATCH")
                # 只读取调用方已授权根下的原 run 文件，绝不从包中推导存储根。
                receipt_path = Path(quality_store.root) / f"{run_id}.json"
                receipt_digest = evidence.get("receipt_sha256")
                receipt_ref = evidence.get("receipt") or evidence.get("receipt_ref")
                if receipt_ref is not None:
                    if Path(receipt_ref["path"]).resolve() != receipt_path.resolve():
                        raise ValueError("QUALITY_RUN_RECEIPT_ROOT_MISMATCH")
                    if receipt_digest not in (None, receipt_ref["sha256"]):
                        raise ValueError("QUALITY_RUN_RECEIPT_SHA_MISMATCH")
                    receipt_digest = receipt_ref["sha256"]
                if file_sha256(receipt_path) != receipt_digest:
                    raise ValueError("QUALITY_RUN_RECEIPT_SHA_MISMATCH")
                if age_limit != max_age_seconds and anchor is None:
                    from my_trader_pkg.common.tz_utils import CN_TZ

                    quality_day = dt.datetime.fromtimestamp(checked["created_at"], CN_TZ).date()
                    if quality_day.isoformat() != value["business_day"]:
                        raise ValueError("QUALITY_RUN_BUSINESS_DAY_MISMATCH")
        except Exception as exc:
            raise MarketInputError(f"{name} 质量收据未通过: {exc}") from exc
    return value


@dataclass(frozen=True, slots=True)
class MarketInputPack:
    payload: Mapping[str, Any]

    def __post_init__(self) -> None:
        validate_pack(self.payload)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any], *, verify_references: bool = False) -> Self:
        value = validate_pack(payload, verify_references=verify_references)
        return cls(value)

    def validate_for_batch(
        self,
        batch: str,
        *,
        verify_references: bool = False,
        expected_business_day: dt.date | str | None = None,
        expected_cutoff_id: str | None = None,
        historical_date: dt.date | None = None,
    ) -> dict[str, Any]:
        return validate_pack_for_batch(
            self.payload,
            batch,
            verify_references=verify_references,
            expected_business_day=expected_business_day,
            expected_cutoff_id=expected_cutoff_id,
            historical_date=historical_date,
        )

    def validate_quality_for_batch(
        self,
        batch: str,
        *,
        quality_store: Any,
        verify_references: bool = False,
        max_age_seconds: float = 300.0,
        daily_snapshot_cadence: bool = False,
        now: dt.datetime | None = None,
        min_score: float = 95.0,
        allow_warnings: bool = False,
        historical_date: dt.date | None = None,
        quality_anchor: dt.datetime | None = None,
    ) -> dict[str, Any]:
        return validate_pack_quality_for_batch(
            self.payload,
            batch,
            quality_store=quality_store,
            verify_references=verify_references,
            max_age_seconds=max_age_seconds,
            daily_snapshot_cadence=daily_snapshot_cadence,
            now=now,
            min_score=min_score,
            allow_warnings=allow_warnings,
            historical_date=historical_date,
            quality_anchor=quality_anchor,
        )

    @classmethod
    def read(
        cls,
        path: str | Path,
        *,
        expected_sha256: str | None = None,
        verify_references: bool = False,
    ) -> Self:
        file_path = Path(path)
        try:
            raw = file_path.read_bytes()
            payload = json.loads(raw.decode("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MarketInputError(f"无法读取 pack: {file_path}") from exc
        if (
            expected_sha256 is not None
            and expected_sha256.lower() != hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
        ):
            raise MarketInputError("pack 摘要不符")
        return cls.from_dict(payload, verify_references=verify_references)

    def as_dict(self) -> dict[str, Any]:
        return json.loads(json.dumps(self.payload, ensure_ascii=False, allow_nan=False))

    @property
    def pack_sha256(self) -> str:
        return canonical_sha256(self.payload)

    def write(self, path: str | Path) -> str:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        raw = canonical_json_bytes(self.payload) + b"\n"
        # 临时名不得再嵌 target 全名：发布链的 target 已在
        # market-input-pack-runs/<64 位包摘要>/market-input-pack.json（目录即 220 字符），
        # 旧前缀 .<target.name>. 再叠 8 位随机与 .tmp 后实测 272 字符，顶破
        # Windows MAX_PATH(260) 报 [Errno 2]，发布被记成 BLOCKED（2026-11-23 复现）。
        # 与本目录内其它封存件一样只留短令牌；名称不对外承约（消费者只读 pack 原件路径）。
        fd, tmp_name = tempfile.mkstemp(prefix=".pack-", suffix=".tmp", dir=target.parent)
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, target)
        finally:
            if tmp.exists():
                tmp.unlink()
        return self.pack_sha256


SWITCH_PROFILE_REQUIRED_FIELDS = frozenset(
    {
        "provider_id",
        "source_kind",
        "capabilities",
        "fields",
        "time_window",
        "fill_data",
        "price_basis",
        "coverage",
        "quality_receipt",
        "business_hash",
    }
)


def _switch_profile_error(profile: Mapping[str, Any]) -> str | None:
    missing = sorted(SWITCH_PROFILE_REQUIRED_FIELDS - set(profile))
    if missing:
        return "provider profile 缺少字段: " + ",".join(missing)
    if not isinstance(profile.get("provider_id"), str) or not str(profile["provider_id"]).strip():
        return "provider_id 必须非空"
    try:
        validate_source_kind(str(profile["source_kind"]))
    except Exception as exc:
        return str(exc)
    capabilities = profile.get("capabilities")
    capability_names = (
        {str(item) for item in capabilities}
        if isinstance(capabilities, (list, tuple, set))
        else set()
    )
    is_realtime = (
        bool({"subscribe", "whole_quote", "tick"} & capability_names)
        or profile.get("realtime") is True
    )
    try:
        validate_production_source_kind(str(profile["source_kind"]), realtime=is_realtime)
    except Exception as exc:
        return str(exc)
    if not isinstance(capabilities, (list, tuple, set)) or not capabilities:
        return "capabilities 必须是非空集合"
    if not isinstance(profile.get("fields"), (list, tuple, set)) or not profile["fields"]:
        return "fields 必须是非空集合"
    if not isinstance(profile.get("time_window"), Mapping):
        return "time_window 必须是对象"
    if not isinstance(profile.get("fill_data"), bool):
        return "fill_data 必须显式为 bool"
    if not isinstance(profile.get("price_basis"), str) or not str(profile["price_basis"]).strip():
        return "price_basis 必须非空"
    if not isinstance(profile.get("coverage"), Mapping):
        return "coverage 必须是对象"
    if not isinstance(profile.get("quality_receipt"), (str, Mapping)):
        return "quality_receipt 必须是字符串或对象"
    business_hash = profile.get("business_hash")
    if not isinstance(business_hash, str) or not _SHA256_RE.fullmatch(business_hash.lower()):
        return "business_hash 必须是 64 位十六进制 SHA-256"
    return None


def switch_market_input_pack(
    candidate: MarketInputPack,
    *,
    profile: Mapping[str, Any],
    target_path: str | Path,
    receipt_path: str | Path,
    heartbeat_path: str | Path | None = None,
    expected_business_day: dt.date | str | None = None,
    expected_cutoff_id: str | None = None,
    publication_metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """封存不可变版本，原子提交唯一当前授权收据。"""
    payload = candidate.as_dict()
    if _is_historical_contract(payload, publication_metadata or {}):
        raise MarketInputError("backfill pack 禁止切换生产发布")
    expected_day = (
        expected_business_day.isoformat()
        if isinstance(expected_business_day, dt.date)
        else expected_business_day
    )
    profile_error = _switch_profile_error(profile)
    if expected_day is not None and payload.get("business_day") != expected_day:
        profile_error = (
            f"candidate pack 同日闸拒绝: pack={payload.get('business_day')!r}, "
            f"expected={expected_day!r}"
        )
    elif expected_cutoff_id is not None and payload.get("cutoff_id") != expected_cutoff_id:
        profile_error = (
            f"candidate pack 同日闸拒绝: cutoff_id={payload.get('cutoff_id')!r}, "
            f"expected={expected_cutoff_id!r}"
        )
    if profile_error is None:
        source_kinds = {
            str(item["source_kind"])
            for key in ("datasets", "artifacts")
            for item in payload.get(key, {}).values()
            if item.get("source_kind")
        }
        if source_kinds and source_kinds != {str(profile["source_kind"]).strip()}:
            profile_error = "candidate pack 混用多个 source_kind 或与 profile 不一致: " + ",".join(
                sorted(source_kinds)
            )
    return commit_pack_publication(
        candidate,
        target=Path(target_path),
        receipt=Path(receipt_path),
        heartbeat=Path(heartbeat_path) if heartbeat_path is not None else None,
        business_day=expected_day,
        cutoff_id=expected_cutoff_id,
        profile=profile,
        metadata=publication_metadata or {},
        now=lambda: dt.datetime.now(dt.UTC),
        error=profile_error,
    )
