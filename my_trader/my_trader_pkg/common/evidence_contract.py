"""SPEC Q.1 验收证据元数据契约校验。"""

from __future__ import annotations

import re
import hashlib
import json
from datetime import datetime
from typing import Any


_SHA_RE = re.compile(r"^[0-9a-f]{40,64}$")


def validate_evidence_contract(
    evidence: dict[str, Any], *, require_trace: bool = True
) -> dict[str, Any]:
    errors: list[str] = []
    for key in ("code_sha", "config_hash", "generated_at"):
        if not str(evidence.get(key) or "").strip():
            errors.append(f"missing:{key}")
    if evidence.get("code_sha") and not _SHA_RE.fullmatch(str(evidence["code_sha"]).lower()):
        errors.append("invalid:code_sha")
    if evidence.get("config_hash") and not _SHA_RE.fullmatch(str(evidence["config_hash"]).lower()):
        errors.append("invalid:config_hash")
    if require_trace and not str(evidence.get("run_trace_id") or "").strip():
        errors.append("missing:run_trace_id")
    try:
        datetime.fromisoformat(str(evidence.get("generated_at")).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        errors.append("invalid:generated_at")
    artifacts = evidence.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        errors.append("missing:artifacts")
    else:
        for item in artifacts:
            if (
                not isinstance(item, dict)
                or not item.get("path")
                or not _SHA_RE.fullmatch(str(item.get("sha256", "")).lower())
            ):
                errors.append("invalid:artifact")
                break
    return {
        "schema_version": "evidence-contract.v1",
        "valid": not errors,
        "errors": sorted(set(errors)),
    }


# 业务对象权威表：账户命名证据不得冒充 Iceberg REST Catalog。
EVIDENCE_OBJECTS = {
    "GAP-01": "iceberg_rest_catalog",
    "GAP-02": "online_feature_store",
    "GAP-03": "signal_reconciliation",
    "GAP-04": "tradable_nav",
    "GAP-05": "data_quality",
    "GAP-06": "production_security",
    "GAP-07": "knowledge_filter",
    "GAP-08": "algorithm_execution",
    "GAP-09": "trace_chain",
    "GAP-10": "account_pool_isolation",
    "GAP-11": "clock_consistency",
    "GAP-12": "schema_config_governance",
    "GAP-13": "installer_integrity",
    "GAP-14": "disaster_recovery",
    "GAP-15": "dependency_health",
    "GAP-16": "fault_soak",
    "ACCOUNT_CATALOG": "account_catalog",
    "EVIDENCE": "evidence_governance",
    "ACCEPTANCE": "platform_acceptance",
}
RUN_IDENTITY_FIELDS = ("code_sha", "config_hash", "run_trace_id")
EVIDENCE_IDENTITY_FIELDS = (
    *RUN_IDENTITY_FIELDS,
    "source_gap",
    "source_system",
    "test_scope",
    "environment_scope",
    "outcome",
    "generated_at",
    "command",
)
TEXT_MEDIA_TYPES = {"application/json", "text/markdown"}


def canonical_bytes(raw: bytes, media_type: str) -> bytes:
    """文本只统一 UTF-8 BOM 与行尾；二进制不转换，不重排 JSON。"""
    if media_type in TEXT_MEDIA_TYPES:
        return raw.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
    if media_type == "application/octet-stream":
        return raw
    raise ValueError(f"unsupported_media_type:{media_type}")


def evidence_hashes(raw: bytes, media_type: str) -> dict[str, Any]:
    """生成器与校验器共用的字节协议。原始摘要仅记录检出形态。"""
    canonical = canonical_bytes(raw, media_type)
    return {
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size": len(raw),
        "canonical_sha256": hashlib.sha256(canonical).hexdigest(),
        "canonical_size": len(canonical),
        "media_type": media_type,
        "normalization": "utf8-lf-no-bom.v1" if media_type in TEXT_MEDIA_TYPES else "raw.v1",
    }


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate_json_key:{key}")
        result[key] = value
    return result


def _reject_constant(value: str) -> Any:
    raise ValueError(f"invalid_json_constant:{value}")


def load_evidence_json(raw: bytes) -> dict[str, Any]:
    """拒绝重复字段和非标准数值，避免两个消费者解释同一证据不同。"""
    result = json.loads(
        raw.decode("utf-8-sig"), object_pairs_hook=_unique_object, parse_constant=_reject_constant
    )
    if not isinstance(result, dict):
        raise ValueError("evidence_must_be_object")
    return result


def validate_run_identity(data: dict[str, Any]) -> list[str]:
    errors = []
    if not re.fullmatch(r"[0-9a-f]{40}", str(data.get("code_sha", ""))):
        errors.append("invalid:code_sha")
    if not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", str(data.get("config_hash", ""))):
        errors.append("invalid:config_hash")
    if not isinstance(data.get("run_trace_id"), str) or not data["run_trace_id"].strip():
        errors.append("missing:run_trace_id")
    try:
        timestamp = datetime.fromisoformat(str(data.get("generated_at", "")))
        if timestamp.utcoffset() is None:
            raise ValueError("timezone_required")
    except ValueError:
        errors.append("invalid:generated_at")
    return errors


def validate_evidence_identity(data: dict[str, Any]) -> list[str]:
    errors = validate_run_identity(data)
    gap = data.get("source_gap")
    if not isinstance(gap, str) or gap not in EVIDENCE_OBJECTS:
        errors.append("invalid:source_gap")
    elif data.get("source_system") != EVIDENCE_OBJECTS[gap]:
        errors.append("object_mismatch")
    if data.get("test_scope") not in (
        "component",
        "integration",
        "real_environment",
        "historical_reference",
    ):
        errors.append("invalid:test_scope")
    if data.get("outcome") not in ("passed", "failed", "blocked", "not_run"):
        errors.append("invalid:outcome")
    for key in ("command", "environment_scope"):
        if not isinstance(data.get(key), str) or not data[key].strip():
            errors.append(f"missing:{key}")
    if data.get("test_scope") == "real_environment" and data.get("environment_scope") not in (
        "windows_miniqmt",
        "production_replica",
        "real_service",
    ):
        errors.append("real_environment_scope_required")
    return errors


__all__ = [
    "validate_evidence_contract",
    "canonical_bytes",
    "evidence_hashes",
    "load_evidence_json",
    "validate_evidence_identity",
    "validate_run_identity",
    "EVIDENCE_OBJECTS",
    "EVIDENCE_IDENTITY_FIELDS",
    "RUN_IDENTITY_FIELDS",
]
