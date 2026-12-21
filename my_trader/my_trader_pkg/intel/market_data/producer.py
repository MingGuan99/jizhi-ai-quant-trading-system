"""MarketInputPack producer：把真实收据组装为可消费行情包。

生产包必须绑定 collection、quality、manifest 三条证据链。所有引用均在
producer 边界重新读取并校验文件 SHA，避免仅凭调用方传入的字符串或假收据放行。
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.research.dataset_manifest import validate_manifest

from .errors import MarketInputError
from .pack import MarketInputPack, _is_historical_contract, file_sha256
from .provider import validate_provider_binding

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_COLLECTION_RECEIPT_SCHEMA = "collection-receipt.v1"
_QUALITY_PASS_STATES = frozenset({"PASS", "PROVEN", "OK", "HEALTHY", "READY"})


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MarketInputError(f"{field} 必须是非空字符串")
    return value.strip()


def _sha(value: Any, field: str) -> str:
    text = _text(value, field).lower()
    if _SHA256_RE.fullmatch(text) is None:
        raise MarketInputError(f"{field} 必须是 64 位十六进制 SHA256")
    return text


def _rfc3339(value: Any, field: str) -> str:
    text = _text(value, field)
    try:
        parsed = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MarketInputError(f"{field} 不是合法 RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MarketInputError(f"{field} 必须带时区")
    return parsed.isoformat()


def _reference(value: Any, field: str, *, json_file: bool = False) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise MarketInputError(f"{field} 必须是引用对象")
    path = Path(_text(value.get("path"), f"{field}.path"))
    if not path.is_absolute():
        raise MarketInputError(f"{field}.path 必须是绝对路径")
    digest = _sha(value.get("sha256"), f"{field}.sha256")
    if json_file and path.suffix.lower() != ".json":
        raise MarketInputError(f"{field}.path 必须指向 JSON receipt")
    if not path.is_file() or file_sha256(path) != digest:
        raise MarketInputError(f"{field} 文件不存在或摘要不符")
    return {"path": str(path), "sha256": digest}


def _read_json_mapping(ref: Mapping[str, str], field: str) -> dict[str, Any]:
    try:
        value = json.loads(Path(ref["path"]).read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MarketInputError(f"{field} 不是可读 JSON") from exc
    if not isinstance(value, Mapping):
        raise MarketInputError(f"{field} 必须是 JSON 对象")
    return dict(value)


def _validate_profile(profile: Mapping[str, Any]) -> tuple[str, str, str, dict[str, Any]]:
    return validate_provider_binding(profile)


def _quality_evidence(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise MarketInputError(f"{field} 必须是非空质量收据")
    status = _text(value.get("status"), f"{field}.status").upper()
    if status not in _QUALITY_PASS_STATES:
        raise MarketInputError(f"{field}.status 未达到通过状态: {status}")
    run_id = _text(value.get("run_id"), f"{field}.run_id")
    dataset_hash = _sha(value.get("dataset_hash"), f"{field}.dataset_hash")
    result = dict(value)
    result.update({"run_id": run_id, "dataset_hash": dataset_hash, "status": status})
    quality_ref = value.get("receipt") or value.get("receipt_ref") or value.get("quality_receipt")
    if quality_ref is not None:
        result["receipt"] = _reference(quality_ref, f"{field}.receipt", json_file=True)
    elif value.get("receipt_sha256") is not None:
        result["receipt_sha256"] = _sha(value.get("receipt_sha256"), f"{field}.receipt_sha256")
    else:
        raise MarketInputError(f"{field} 缺少真实质量收据引用及 SHA")
    return result


def _manifest(
    value: Any,
    field: str,
    *,
    dataset: str,
    reference: Mapping[str, str],
    reference_payload: Any,
    quality: Mapping[str, Any],
    expected_hash: Any = None,
) -> tuple[dict[str, str], dict[str, Any], str]:
    ref = _reference(value, field, json_file=True)
    payload = _read_json_mapping(ref, field)
    if payload.get("schema_version") != 2:
        raise MarketInputError(f"{field} 只接受 DatasetManifest schema2")
    manifest = validate_manifest(payload, verify_content_hash=True)
    if manifest.quality_state != "valid":
        raise MarketInputError(f"{field} quality_state 未达到 valid")
    if manifest.dataset_id != dataset or manifest.quality_report_ref != quality["run_id"]:
        raise MarketInputError(f"{field} dataset/质量收据身份不一致")
    if payload.get("manifest_hash", manifest.manifest_hash) != manifest.manifest_hash:
        raise MarketInputError(f"{field} manifest_hash 与内容不一致")
    if len(manifest.partitions) != 1:
        raise MarketInputError(f"{field} JSON reference 必须绑定唯一完整分区")
    partition = manifest.partitions[0]
    partition_path = (Path(ref["path"]).parent / partition["path"]).resolve()
    rows = (
        reference_payload
        if isinstance(reference_payload, list)
        else reference_payload.get("rows")
        if isinstance(reference_payload, Mapping)
        else None
    )
    if (
        partition_path != Path(reference["path"]).resolve()
        or partition["sha256"] != reference["sha256"]
        or not isinstance(rows, list)
        or partition["rows"] != len(rows)
    ):
        raise MarketInputError(f"{field} partition 内容与 reference 不一致")
    digest = ref["sha256"]
    if expected_hash is not None and _sha(expected_hash, f"{field}.sha256") != digest:
        raise MarketInputError(f"{field} SHA 与 manifest_hash 不一致")
    return ref, payload, digest


def _collection_receipt(
    receipt: Mapping[str, Any],
    *,
    dataset: str,
    provider_id: str,
    source_kind: str,
    business_day: str,
    as_of: str,
    cutoff_id: str,
) -> tuple[str, dict[str, Any]]:
    if receipt.get("schema_version") != _COLLECTION_RECEIPT_SCHEMA:
        raise MarketInputError(f"{dataset} collection receipt schema_version 非法")
    if receipt.get("artifact_type") != dataset:
        raise MarketInputError(f"{dataset} collection receipt artifact_type 不一致")
    if _text(receipt.get("producer_id"), f"{dataset}.receipt.producer_id") != provider_id:
        raise MarketInputError(f"{dataset} receipt producer_id 与 provider_profile 不一致")
    if _text(receipt.get("source_kind"), f"{dataset}.receipt.source_kind") != source_kind:
        raise MarketInputError(f"{dataset} receipt source_kind 与 provider_profile 不一致")
    if _text(receipt.get("business_day"), f"{dataset}.receipt.business_day") != business_day:
        raise MarketInputError(f"{dataset} receipt business_day 与 pack 不一致")
    if _rfc3339(receipt.get("as_of"), f"{dataset}.receipt.as_of") != as_of:
        raise MarketInputError(f"{dataset} receipt as_of 与 pack 不一致")
    if _text(receipt.get("cutoff_id"), f"{dataset}.receipt.cutoff_id") != cutoff_id:
        raise MarketInputError(f"{dataset} receipt cutoff_id 与 pack 不一致")
    producer_run_id = _text(receipt.get("producer_run_id"), f"{dataset}.receipt.producer_run_id")
    quality = _quality_evidence(receipt.get("quality"), f"{dataset}.receipt.quality")
    snapshot = _reference(receipt.get("snapshot"), f"{dataset}.receipt.snapshot", json_file=True)
    snapshot_payload = _read_json_mapping(snapshot, f"{dataset}.receipt.snapshot")
    identity = (
        "artifact_type",
        "artifact_schema_version",
        "producer_id",
        "producer_run_id",
        "business_day",
        "as_of",
        "cutoff_id",
        "source_kind",
        "payload_sha256",
        "quality",
    )
    if snapshot_payload.get("schema_version") != "collection-snapshot.v1" or any(
        snapshot_payload.get(key) != receipt.get(key) for key in identity
    ):
        raise MarketInputError(f"{dataset} collection receipt 与 snapshot 身份不一致")
    payload_hash = QualityRunStore.data_hash(snapshot_payload.get("payload"))
    if payload_hash != receipt.get("payload_sha256") or payload_hash != quality["dataset_hash"]:
        raise MarketInputError(f"{dataset} snapshot 内容与质量收据摘要不一致")
    receipt_ref = _reference(receipt.get("receipt"), f"{dataset}.receipt.receipt", json_file=True)
    actual_receipt = _read_json_mapping(receipt_ref, f"{dataset}.receipt.receipt")
    expected_receipt = {key: value for key, value in receipt.items() if key != "receipt"}
    if actual_receipt not in (expected_receipt, dict(receipt)):
        raise MarketInputError(f"{dataset} collection receipt 内容与引用文件不一致")
    return producer_run_id, {
        "quality": quality,
        "collection_receipt": receipt_ref,
        "snapshot": snapshot,
        "payload_sha256": payload_hash,
    }


def build_market_input_pack(
    *,
    pack_metadata: Mapping[str, Any],
    provider_profile: Mapping[str, Any],
    dataset_refs: Mapping[str, Mapping[str, Any]],
    collection_receipts: Mapping[str, Mapping[str, Any]],
    artifacts: Mapping[str, Mapping[str, Any]] | None = None,
    manifest_refs: Mapping[str, Mapping[str, Any]] | None = None,
) -> MarketInputPack:
    """从已封存 collection/quality/manifest 收据组装不可变行情包。"""

    if not isinstance(pack_metadata, Mapping) or not isinstance(provider_profile, Mapping):
        raise MarketInputError("pack_metadata/provider_profile 必须是 mapping")
    if (
        _is_historical_contract(pack_metadata)
        and _text(pack_metadata.get("purpose", "production"), "pack_metadata.purpose") != "backfill"
    ):
        raise MarketInputError("历史标记必须显式使用 backfill purpose，禁止丢弃历史身份")
    if not isinstance(dataset_refs, Mapping) or not dataset_refs:
        raise MarketInputError("dataset_refs 必须是非空 mapping")
    if set(dataset_refs) != set(collection_receipts):
        raise MarketInputError("dataset_refs 与 collection_receipts 必须逐项对应")
    if artifacts:
        raise MarketInputError(
            "producer 当前只组装 dataset refs；artifact 必须由独立 producer 发布"
        )
    provider_id, source_kind, role, profile = _validate_profile(provider_profile)
    business_day = _text(pack_metadata.get("business_day"), "pack_metadata.business_day")
    try:
        dt.date.fromisoformat(business_day)
    except ValueError as exc:
        raise MarketInputError("pack_metadata.business_day 必须是 YYYY-MM-DD") from exc
    as_of = _rfc3339(pack_metadata.get("as_of"), "pack_metadata.as_of")
    cutoff_id = _text(pack_metadata.get("cutoff_id"), "pack_metadata.cutoff_id")
    datasets: dict[str, dict[str, Any]] = {}
    for name, raw_ref in dataset_refs.items():
        dataset = _text(name, "dataset name")
        if not isinstance(raw_ref, Mapping):
            raise MarketInputError(f"{dataset} dataset_ref 必须是 mapping")
        producer_run_id, receipt_info = _collection_receipt(
            collection_receipts[dataset],
            dataset=dataset,
            provider_id=provider_id,
            source_kind=source_kind,
            business_day=business_day,
            as_of=as_of,
            cutoff_id=cutoff_id,
        )
        reference = _reference(raw_ref.get("reference"), f"{dataset}.reference")
        try:
            reference_payload = json.loads(Path(reference["path"]).read_text(encoding="utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MarketInputError(f"{dataset}.reference 必须是可读 JSON 内容") from exc
        if QualityRunStore.data_hash(reference_payload) != receipt_info["payload_sha256"]:
            raise MarketInputError(f"{dataset}.reference 内容与 collection snapshot/质量收据不一致")
        manifest_value = raw_ref.get("manifest_ref") or (manifest_refs or {}).get(dataset)
        manifest_ref, manifest_payload, manifest_sha = _manifest(
            manifest_value,
            f"{dataset}.manifest_ref",
            dataset=dataset,
            reference=reference,
            reference_payload=reference_payload,
            quality=receipt_info["quality"],
            expected_hash=raw_ref.get("manifest_sha256") or raw_ref.get("manifest_hash"),
        )
        quality = _quality_evidence(
            raw_ref.get("quality_evidence") or receipt_info["quality"],
            f"{dataset}.quality_evidence",
        )
        if quality != receipt_info["quality"]:
            raise MarketInputError(f"{dataset} quality_evidence 与 collection 质量收据不一致")
        capability = raw_ref.get("capability_evidence") or profile.get("capability_evidence")
        if not isinstance(capability, Mapping) or not capability:
            raise MarketInputError(f"{dataset}.capability_evidence 必须是非空 mapping")
        fill_data = raw_ref.get("fill_data", profile.get("fill_data"))
        if not isinstance(fill_data, bool):
            raise MarketInputError(f"{dataset}.fill_data 必须显式 bool")
        coverage = raw_ref.get("coverage", profile.get("coverage"))
        if not isinstance(coverage, Mapping):
            raise MarketInputError(f"{dataset}.coverage 必须是 mapping")
        provenance = dict(raw_ref.get("provenance") or {})
        provenance.update(
            {
                "producer_run_id": producer_run_id,
                "business_day": business_day,
                "as_of": as_of,
                "cutoff_id": cutoff_id,
                "quality_status": quality["status"],
                "quality_evidence": quality,
                "collection_receipt": receipt_info["collection_receipt"],
                "manifest_ref": manifest_ref,
                "manifest_sha256": manifest_sha,
                "manifest_hash": manifest_sha,
                "provider_role": role,
            }
        )
        if role == "fallback":
            provenance["fallback_health"] = profile["fallback_health"]
        if "legacy_adapter" in raw_ref and raw_ref["legacy_adapter"] != "json_rows_v1":
            raise MarketInputError(
                f"{dataset}.legacy_adapter 未登记: {raw_ref['legacy_adapter']!r}"
            )
        datasets[dataset] = {
            "provider_id": provider_id,
            "source_kind": source_kind,
            "reference": reference,
            **(
                {"legacy_adapter": raw_ref["legacy_adapter"]} if "legacy_adapter" in raw_ref else {}
            ),
            "coverage": dict(coverage),
            "latest_data_day": raw_ref.get("latest_data_day", business_day),
            "price_basis": _text(
                raw_ref.get("price_basis", profile.get("price_basis")), f"{dataset}.price_basis"
            ),
            "fill_data": fill_data,
            "capability_evidence": dict(capability),
            "provenance": provenance,
        }
    payload = {
        "schema_version": 1,
        "pack_id": _text(pack_metadata.get("pack_id"), "pack_metadata.pack_id"),
        "purpose": _text(pack_metadata.get("purpose", "production"), "pack_metadata.purpose"),
        "created_at": _rfc3339(pack_metadata.get("created_at"), "pack_metadata.created_at"),
        "expires_at": _rfc3339(pack_metadata.get("expires_at"), "pack_metadata.expires_at"),
        "producer_release": _text(
            pack_metadata.get("producer_release"), "pack_metadata.producer_release"
        ),
        "business_day": business_day,
        "cutoff_id": cutoff_id,
        "as_of": as_of,
        "expected_scope": dict(pack_metadata.get("expected_scope") or {}),
        "datasets": datasets,
        "artifacts": dict(artifacts or {}),
        "lineage": {name: dict(item["provenance"]) for name, item in datasets.items()},
    }
    if not payload["expected_scope"]:
        raise MarketInputError("pack_metadata.expected_scope 必须非空")
    try:
        return MarketInputPack.from_dict(payload, verify_references=True)
    except Exception as exc:
        raise MarketInputError(f"生成 MarketInputPack 失败: {exc}") from exc


__all__ = ["build_market_input_pack"]
