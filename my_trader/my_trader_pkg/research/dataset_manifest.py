"""DatasetManifest schema2 的规范化、校验和 CoreLedger 接线。

CoreLedger 是运行事实和写入权威；本模块只负责把数据集输入规范化为可复算
的 manifest，并在写入前执行更严格的时间、分区和摘要校验。失败、未知及
空数据不会被提升为 ``valid``。
"""

from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import PurePosixPath
import re
from typing import Any, cast

from my_trader_pkg.common.contracts import DatasetManifestEnvelope

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_QUALITY_STATES = frozenset({"valid", "degraded", "unknown", "rejected"})


def _normalize(value: Any) -> Any:
    """返回只包含稳定 JSON 类型的值；非有限浮点数必须显式拒绝。"""

    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("规范化 JSON 不允许 NaN/Infinity")
        return value
    if isinstance(value, Mapping):
        return {
            str(key): _normalize(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted(
            (_normalize(item) for item in value),
            key=lambda item: json.dumps(item, ensure_ascii=False, sort_keys=True, allow_nan=False),
        )
    if hasattr(value, "to_mapping"):
        return _normalize(value.to_mapping())
    if hasattr(value, "value"):
        return _normalize(value.value)
    raise TypeError(f"无法规范化类型: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    """生成 manifest/hash 共用的稳定 JSON 表示。"""

    return json.dumps(
        _normalize(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def canonical_hash(value: Any) -> str:
    """对稳定 JSON 计算 SHA-256 十六进制摘要。"""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _parse_time(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} 必须是带时区 ISO8601 字符串")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field} 不是合法 ISO8601 时间") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError(f"{field} 必须包含时区")
    return result


def _validate_partition(partition: Mapping[str, Any], *, index: int) -> tuple[str, int, str]:
    if not isinstance(partition, Mapping):
        raise ValueError(f"partitions[{index}] 必须是对象")
    path = partition.get("path")
    if not isinstance(path, str) or not path.strip():
        raise ValueError(f"partitions[{index}].path 不能为空")
    normalized = PurePosixPath(path.replace("\\", "/"))
    if normalized.is_absolute() or ".." in normalized.parts or str(normalized) in {".", ""}:
        raise ValueError(f"partitions[{index}].path 必须是相对路径且不能上跳")
    rows = partition.get("rows")
    if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0:
        raise ValueError(f"partitions[{index}].rows 必须是非负整数")
    digest = partition.get("sha256")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
        raise ValueError(f"partitions[{index}].sha256 必须是 64 位十六进制摘要")
    part_date = partition.get("date")
    if part_date is not None:
        if not isinstance(part_date, str):
            raise ValueError(f"partitions[{index}].date 必须是 YYYY-MM-DD")
        try:
            date.fromisoformat(part_date)
        except ValueError as exc:
            raise ValueError(f"partitions[{index}].date 不是合法日期") from exc
    return str(normalized), rows, digest


class DatasetManifest(DatasetManifestEnvelope):
    """DatasetManifest 的研究侧严格视图；不依赖 CoreLedger writer。"""

    def validate(self) -> None:
        super().validate()
        if self.quality_state not in _QUALITY_STATES:
            raise ValueError("非法 quality_state")
        observed = _parse_time(self.source_observed_at, "source_observed_at")
        available = _parse_time(self.available_at, "available_at")
        as_of = _parse_time(self.as_of, "as_of")
        if observed > available or available > as_of:
            raise ValueError("manifest 时间必须满足 source_observed_at <= available_at <= as_of")
        if not _SHA256.fullmatch(self.content_hash):
            raise ValueError("content_hash 必须是 64 位十六进制摘要")
        seen: set[str] = set()
        total_rows = 0
        for index, partition in enumerate(self.partitions):
            path, rows, _digest = _validate_partition(partition, index=index)
            if path in seen:
                raise ValueError(f"重复分区路径: {path}")
            seen.add(path)
            total_rows += rows
        if self.quality_state == "valid" and total_rows == 0:
            raise ValueError("空数据集不得标记 valid")
        if self.quality_state == "valid" and not self.quality_report_ref.strip():
            raise ValueError("valid manifest 必须绑定 quality receipt")

    @property
    def canonical_mapping(self) -> dict[str, Any]:
        self.validate()
        return _normalize(super().to_mapping())

    @property
    def manifest_hash(self) -> str:
        """manifest 身份摘要；不把派生的 ``manifest_hash`` 自身纳入输入。"""

        return canonical_hash(self.canonical_mapping)

    def to_mapping(self) -> dict[str, Any]:
        mapping = dict(self.canonical_mapping)
        mapping["manifest_hash"] = self.manifest_hash
        return mapping


def manifest_content_hash(partitions: Sequence[Mapping[str, Any]]) -> str:
    """按路径排序后计算分区元数据的内容摘要。"""

    checked: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, partition in enumerate(partitions):
        path, rows, digest = _validate_partition(partition, index=index)
        if path in seen:
            raise ValueError(f"重复分区路径: {path}")
        seen.add(path)
        checked.append({"path": path, "rows": rows, "sha256": digest})
    return canonical_hash(sorted(checked, key=lambda item: item["path"]))


def validate_manifest(
    manifest: DatasetManifest | Mapping[str, Any], *, verify_content_hash: bool = False
) -> DatasetManifest:
    """校验并返回严格 manifest；可选验证 content_hash 是否可由分区重算。"""

    value = (
        manifest
        if isinstance(manifest, DatasetManifest)
        else cast(DatasetManifest, DatasetManifest.from_mapping(manifest))
    )
    value.validate()
    if verify_content_hash and value.content_hash != manifest_content_hash(value.partitions):
        raise ValueError("content_hash 与 partitions 不一致")
    return value


def manifest_hash(manifest: DatasetManifest | Mapping[str, Any]) -> str:
    """计算已校验 manifest 的可复算身份摘要。"""

    return validate_manifest(manifest).manifest_hash


def build_manifest(**fields: Any) -> DatasetManifest:
    """从字段构建并校验 manifest；未显式给 content_hash 时按分区重算。"""

    partitions = fields.get("partitions")
    if not isinstance(partitions, Sequence) or isinstance(partitions, (str, bytes)):
        raise ValueError("partitions 必须是数组")
    fields = dict(fields)
    fields.setdefault("content_hash", manifest_content_hash(partitions))
    value = cast(DatasetManifest, DatasetManifest.from_mapping(fields))
    return validate_manifest(value, verify_content_hash=True)


# 这些名称只作公开语义别名，算法仍归上面的唯一实现。
build_dataset_manifest = build_manifest
canonical_manifest_json = canonical_json


def record_quality_receipt_and_manifest(
    ledger: Any,
    *,
    run_id: str,
    manifest: DatasetManifest | Mapping[str, Any],
    checks: Mapping[str, Any],
    quality_receipt_id: str | None = None,
    report_ref: str,
    receipt_id: str | None = None,
    manifest_id: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> tuple[str, str]:
    """把 quality receipt 和 manifest 按同一 CoreLedger 运行顺序绑定。

    两个写入口均由 CoreLedger 自身负责幂等和事务边界；本桥接不另建第二套
    台账，也不把失败结果伪装成成功。
    """

    value = validate_manifest(manifest)
    receipt_ref = quality_receipt_id or value.quality_report_ref
    if receipt_ref != value.quality_report_ref:
        raise ValueError("quality_receipt_id 必须与 manifest.quality_report_ref 一致")
    if not isinstance(report_ref, str) or not report_ref.strip():
        raise ValueError("report_ref 不能为空")
    if not isinstance(checks, Mapping) or not checks:
        raise ValueError("checks 不能为空对象")
    if value.quality_state == "valid":
        invalid = [
            key
            for key, check in checks.items()
            if check is False
            or (isinstance(check, Mapping) and check.get("status") not in {"pass", "valid"})
        ]
        if invalid:
            raise ValueError(f"失败质量检查不得标记 valid: {invalid}")
    resolved_manifest_id = manifest_id or f"manifest-{value.manifest_hash}"
    return ledger.record_quality_manifest_pair(
        run_id=run_id,
        manifest=value.to_mapping(),
        checks=checks,
        report_ref=report_ref,
        receipt_id=receipt_id or receipt_ref,
        manifest_id=resolved_manifest_id,
        metadata=metadata,
    )


__all__ = [
    "DatasetManifest",
    "build_dataset_manifest",
    "build_manifest",
    "canonical_hash",
    "canonical_json",
    "canonical_manifest_json",
    "manifest_hash",
    "manifest_content_hash",
    "record_quality_receipt_and_manifest",
    "validate_manifest",
]
