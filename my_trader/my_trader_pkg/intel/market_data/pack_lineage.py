"""生产行情包的采集、数据和质量血缘校验唯一实现。"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .errors import MarketInputError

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


def validate_manifest_evidence(payload: Mapping[str, Any], name: str) -> None:
    """数据集清单按自身正式 schema 校验，拒绝矛盾的通过状态。"""
    if payload.get("schema_version") != 2:
        raise MarketInputError(f"{name} manifest 只接受 schema2")
    if payload.get("schema_version") == 2:
        from my_trader_pkg.research.dataset_manifest import validate_manifest

        manifest = validate_manifest(payload, verify_content_hash=True)
        if payload.get("manifest_hash", manifest.manifest_hash) != manifest.manifest_hash:
            raise MarketInputError(f"{name} manifest_hash 与内容不一致")
        if manifest.quality_state != "valid":
            raise MarketInputError(f"{name} manifest.status 未达到 valid")
        if "status" not in payload:
            return
    status = str(payload.get("status") or payload.get("quality_state") or "").upper()
    if status not in QUALITY_PASS_STATES:
        raise MarketInputError(f"{name} manifest.status 未达到通过状态: {status}")


def _validate_lineage_ref(
    value: Any,
    field_name: str,
    *,
    verify_references: bool,
    require_json: bool = True,
) -> dict[str, Any]:
    """校验 lineage 收据引用；production 不接受空引用或伪摘要。"""

    from .pack import file_sha256

    if not isinstance(value, Mapping):
        raise MarketInputError(f"{field_name} 必须是引用对象")
    path = value.get("path")
    digest = value.get("sha256")
    if not isinstance(path, str) or not Path(path).is_absolute():
        raise MarketInputError(f"{field_name}.path 必须是绝对路径")
    if require_json and Path(path).suffix.lower() != ".json":
        raise MarketInputError(f"{field_name}.path 必须指向 JSON receipt")
    if not isinstance(digest, str) or _LINEAGE_SHA256.fullmatch(digest.lower()) is None:
        raise MarketInputError(f"{field_name}.sha256 必须是 64 位十六进制摘要")
    normalized = {"path": str(Path(path)), "sha256": digest.lower()}
    if verify_references:
        if not Path(path).is_file() or file_sha256(path) != normalized["sha256"]:
            raise MarketInputError(f"{field_name} 文件不存在或摘要不符")
        try:
            parsed = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MarketInputError(f"{field_name} 不是合法 JSON") from exc
        if require_json and not isinstance(parsed, Mapping):
            raise MarketInputError(f"{field_name} 必须是 JSON 对象")
        normalized["payload"] = parsed
    return normalized


def _validate_production_lineage(
    item: Mapping[str, Any],
    *,
    name: str,
    payload: Mapping[str, Any],
    verify_references: bool,
    dataset: bool = True,
) -> None:
    if (
        dataset
        and item.get("source_kind") == "miniquote_xtdata_history"
        and item.get("fill_data") is not False
    ):
        raise MarketInputError(f"{name} MiniQMT 历史主来源必须显式 fill_data=False")
    provenance = item.get("provenance") if dataset else item
    if not isinstance(provenance, Mapping):
        raise MarketInputError(f"{name}.provenance 必须是对象")
    fields = _PRODUCTION_LINEAGE_FIELDS if dataset else _PRODUCTION_LINEAGE_FIELDS[:-1]
    missing = [field for field in fields if field not in provenance]
    if missing:
        raise MarketInputError(f"{name}.provenance 缺少血缘字段: {missing}")
    identity_fields: tuple[str, ...] = ("producer_run_id", "business_day", "as_of")
    if dataset or "cutoff_id" in provenance:
        identity_fields += ("cutoff_id",)
    for field in identity_fields:
        value = provenance.get(field)
        if not isinstance(value, str) or not value.strip():
            raise MarketInputError(f"{name}.provenance.{field} 必须是非空字符串")
    if provenance["business_day"] != payload["business_day"]:
        raise MarketInputError(f"{name}.provenance.business_day 与 pack 不一致")
    if provenance["as_of"] != payload["as_of"]:
        raise MarketInputError(f"{name}.provenance.as_of 与 pack 不一致")
    if "cutoff_id" in provenance and provenance["cutoff_id"] != payload["cutoff_id"]:
        raise MarketInputError(f"{name}.provenance.cutoff_id 与 pack 不一致")
    manifest = _validate_lineage_ref(
        provenance["manifest_ref"],
        f"{name}.provenance.manifest_ref",
        verify_references=verify_references,
    )
    manifest_hash = provenance.get("manifest_sha256") or provenance.get("manifest_hash")
    if (
        not isinstance(manifest_hash, str)
        or _LINEAGE_SHA256.fullmatch(manifest_hash.lower()) is None
    ):
        raise MarketInputError(f"{name}.provenance.manifest_sha256/manifest_hash 必须是 64 位摘要")
    if manifest_hash.lower() != manifest["sha256"]:
        raise MarketInputError(f"{name}.provenance.manifest_hash 与 manifest_ref.sha256 不一致")
    collection = _validate_lineage_ref(
        provenance["collection_receipt"],
        f"{name}.provenance.collection_receipt",
        verify_references=verify_references,
    )
    quality = provenance["quality_evidence"]
    if not isinstance(quality, Mapping):
        raise MarketInputError(f"{name}.provenance.quality_evidence 必须是对象")
    if not isinstance(quality.get("run_id"), str) or not str(quality["run_id"]).strip():
        raise MarketInputError(f"{name}.provenance.quality_evidence.run_id 必须非空")
    dataset_hash = quality.get("dataset_hash")
    if not isinstance(dataset_hash, str) or _LINEAGE_SHA256.fullmatch(dataset_hash.lower()) is None:
        raise MarketInputError(f"{name}.provenance.quality_evidence.dataset_hash 无效")
    status = str(quality.get("status", "")).upper()
    if status not in QUALITY_PASS_STATES:
        raise MarketInputError(f"{name}.provenance.quality_evidence.status 未通过: {status}")
    quality_ref = quality.get("receipt") or quality.get("receipt_ref")
    if quality_ref is not None:
        _validate_lineage_ref(
            quality_ref,
            f"{name}.provenance.quality_evidence.receipt",
            verify_references=verify_references,
        )
    elif (
        not isinstance(quality.get("receipt_sha256"), str)
        or _LINEAGE_SHA256.fullmatch(str(quality["receipt_sha256"]).lower()) is None
    ):
        raise MarketInputError(f"{name}.provenance.quality_evidence 缺少真实 receipt SHA")
    if verify_references:
        _validate_lineage_payload_binding(
            item, name, provenance, manifest, collection, payload=payload, dataset=dataset
        )


def _validate_lineage_payload_binding(
    item: Mapping[str, Any],
    name: str,
    provenance: Mapping[str, Any],
    manifest: Mapping[str, Any],
    collection: Mapping[str, Any],
    *,
    payload: Mapping[str, Any],
    dataset: bool,
) -> None:
    """把实际消费的数据、采集快照和质量收据钉到同一事实。"""

    from my_trader_pkg.market.data_quality import QualityRunStore

    from .provider import _source_root

    input_name = name.removeprefix("datasets.").removeprefix("artifacts.")
    receipt = collection["payload"]
    if receipt.get("schema_version") != "collection-receipt.v1":
        raise MarketInputError(f"{name} collection receipt 版本非法")
    source = item["source_kind"] if dataset else _source_root(item["producer_id"])
    expected = {
        "artifact_type": input_name,
        "source_kind": source,
        **{key: provenance[key] for key in ("producer_run_id", "business_day", "as_of")},
        "cutoff_id": provenance["cutoff_id"] if dataset else payload["cutoff_id"],
    }
    if dataset:
        expected["producer_id"] = item["provider_id"]
    else:
        expected["artifact_schema_version"] = item["artifact_schema_version"]
        if (
            item["artifact_type"] != input_name
            or _source_root(receipt.get("producer_id")) != source
        ):
            raise MarketInputError(f"{name} collection receipt 身份与 artifact 不一致")
    if any(receipt.get(key) != value for key, value in expected.items()):
        raise MarketInputError(f"{name} collection receipt 身份与 dataset 不一致")
    if manifest["payload"].get("dataset_id") != input_name:
        raise MarketInputError(f"{name} manifest.dataset_id 与 dataset 不一致")
    validate_manifest_evidence(manifest["payload"], name)
    if manifest["payload"].get("schema_version") == 2:
        declared = manifest["payload"]
        partitions = declared.get("partitions", [])
        reference = item["reference"]
        if (
            declared.get("quality_report_ref") != provenance["quality_evidence"]["run_id"]
            or (
                not dataset
                and (
                    declared.get("capture_run_id") != item["producer_run_id"]
                    or declared.get("source_id") != source
                    or declared.get("as_of") != item["as_of"]
                )
            )
            or len(partitions) != 1
            or (Path(manifest["path"]).parent / partitions[0]["path"]).resolve()
            != Path(reference["path"]).resolve()
            or partitions[0]["sha256"] != reference["sha256"]
        ):
            raise MarketInputError(f"{name} manifest 内容或质量收据身份不一致")
    snapshot = _validate_lineage_ref(
        receipt.get("snapshot"), f"{name}.collection.snapshot", verify_references=True
    )["payload"]
    if not dataset and "snapshot" in item:
        declared_snapshot = _validate_lineage_ref(
            item["snapshot"], f"{name}.snapshot", verify_references=True
        )
        if any(declared_snapshot[key] != receipt["snapshot"][key] for key in ("path", "sha256")):
            raise MarketInputError(f"{name} snapshot 引用与 collection receipt 不一致")
    if snapshot.get("schema_version") != "collection-snapshot.v1":
        raise MarketInputError(f"{name} collection snapshot 版本非法")
    identity_keys = (
        *expected,
        "producer_id",
        "artifact_schema_version",
        "payload_sha256",
        "quality",
    )
    if any(snapshot.get(key) != receipt.get(key) for key in identity_keys):
        raise MarketInputError(f"{name} collection snapshot 与 receipt 不一致")
    payload_hash = QualityRunStore.data_hash(snapshot.get("payload"))
    if payload_hash != receipt.get("payload_sha256"):
        raise MarketInputError(f"{name} snapshot payload 摘要不符")
    reference = item["reference"]
    try:
        content = json.loads(Path(reference["path"]).read_text(encoding="utf-8"))
        content_hash = QualityRunStore.data_hash(content)
    except (OSError, UnicodeDecodeError, ValueError, TypeError) as exc:
        raise MarketInputError(f"{name} reference 无法按 JSON 数据验证") from exc
    if content_hash != payload_hash:
        raise MarketInputError(f"{name} reference 数据与 collection snapshot 不一致")
    if manifest["payload"].get("schema_version") == 2:
        rows = (
            content
            if isinstance(content, list)
            else content.get("rows")
            if isinstance(content, Mapping)
            else None
        )
        if not isinstance(rows, list) or partitions[0]["rows"] != len(rows):
            raise MarketInputError(f"{name} manifest 分区行数与 reference 内容不一致")
    quality = provenance["quality_evidence"]
    collected_quality = receipt.get("quality")
    if (
        not isinstance(collected_quality, Mapping)
        or any(
            quality.get(key) != collected_quality.get(key)
            for key in ("run_id", "dataset_hash", "status", "receipt_sha256")
        )
        or quality["dataset_hash"] != payload_hash
    ):
        raise MarketInputError(f"{name} quality 与 collection 数据身份不一致")
    quality_ref = quality.get("receipt") or quality.get("receipt_ref")
    if quality_ref is not None:
        verified = _validate_lineage_ref(
            quality_ref, f"{name}.quality.receipt", verify_references=True
        )
        envelope = verified["payload"]
        quality_payload = envelope.get("payload")
        if (
            not isinstance(quality_payload, Mapping)
            or envelope.get("sha256") != QualityRunStore.data_hash(quality_payload)
            or any(
                quality_payload.get(key) != quality.get(key)
                for key in ("run_id", "dataset_hash", "status")
            )
            or verified["sha256"] != collected_quality.get("receipt_sha256")
        ):
            raise MarketInputError(f"{name} quality receipt 内容与 collection 不一致")
