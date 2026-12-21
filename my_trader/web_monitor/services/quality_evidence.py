"""Web 上传行情的质量证据窄适配器。

该模块只把 ``QualityRunStore`` 的结果投影成可传输的
``DatasetManifest``/``QualityReceipt``。上传数据没有平台运行身份，因而
只能标记为 ``evidence_only``；这里不导入 CoreLedger，也不复制质量判定。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.market.data_quality import QualityRunStore, ValidationResult

EVIDENCE_AUTHORITY = "source/import evidence"
EVIDENCE_OPERATION = "evidence_only"
EVIDENCE_SCHEMA = "quality-evidence.v1"
MANIFEST_SCHEMA = "dataset-manifest.v1"


@dataclass(frozen=True)
class DatasetManifest:
    """上传数据的身份投影，不代表运行时输入或生产数据集。"""

    dataset_hash: str
    row_count: int
    columns: tuple[str, ...]
    generated_at: float
    manifest_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": MANIFEST_SCHEMA,
            "dataset_hash": self.dataset_hash,
            "row_count": self.row_count,
            "columns": list(self.columns),
            "generated_at": self.generated_at,
            "manifest_hash": self.manifest_hash,
            "authority": EVIDENCE_AUTHORITY,
            "operation_kind": EVIDENCE_OPERATION,
        }


@dataclass(frozen=True)
class QualityReceipt:
    """质量判定的 evidence-only 投影；不是 CoreLedger 运行收据。"""

    quality_evidence_id: str
    receipt_id: str
    dataset_hash: str
    manifest_hash: str
    status: str
    consumption_gate: dict[str, Any]
    generated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": EVIDENCE_SCHEMA,
            "receipt_kind": "quality_evidence",
            "quality_evidence_id": self.quality_evidence_id,
            "receipt_id": self.receipt_id,
            "dataset_hash": self.dataset_hash,
            "manifest_hash": self.manifest_hash,
            "status": self.status,
            "consumption_gate": dict(self.consumption_gate),
            "generated_at": self.generated_at,
            "authority": EVIDENCE_AUTHORITY,
            "operation_kind": EVIDENCE_OPERATION,
            "platform_run_id": None,
            "core_ledger_bridge": None,
        }


def _manifest(
    rows: Sequence[Mapping[str, Any]], dataset_hash: str, generated_at: float
) -> DatasetManifest:
    columns = tuple(sorted({str(key) for row in rows for key in row}))
    base = {
        "schema_version": MANIFEST_SCHEMA,
        "dataset_hash": dataset_hash,
        "row_count": len(rows),
        "columns": list(columns),
        "generated_at": generated_at,
        "authority": EVIDENCE_AUTHORITY,
        "operation_kind": EVIDENCE_OPERATION,
    }
    return DatasetManifest(
        dataset_hash=dataset_hash,
        row_count=len(rows),
        columns=columns,
        generated_at=generated_at,
        manifest_hash=QualityRunStore.data_hash(base),
    )


def publish_quote_evidence(
    rows: Sequence[Mapping[str, Any]],
    report: ValidationResult,
    *,
    store: QualityRunStore | None = None,
) -> dict[str, Any]:
    """持久化质量产物并返回 evidence-only manifest/receipt。

    ``publish`` 或回读失败都会向调用方抛出异常，调用方必须 fail-closed，
    不得返回“已生成收据”的成功响应。
    """

    if not rows or any(not isinstance(row, Mapping) for row in rows):
        raise ValueError("QUALITY_ROWS_MUST_BE_OBJECTS")
    if store is None:
        store = QualityRunStore()
    dataset_hash = QualityRunStore.data_hash(rows)
    persisted = store.publish(report, dataset_hash=dataset_hash)
    persisted = store.read(persisted["run_id"], dataset_hash=dataset_hash)
    generated_at = float(persisted["created_at"])
    manifest = _manifest(rows, dataset_hash, generated_at)
    receipt = QualityReceipt(
        quality_evidence_id=str(persisted["run_id"]),
        receipt_id=f"quality-evidence-{persisted['run_id']}",
        dataset_hash=dataset_hash,
        manifest_hash=manifest.manifest_hash,
        status=str(persisted["status"]),
        consumption_gate=dict(persisted["consumption_gate"]),
        generated_at=generated_at,
    )
    return {
        "persisted": persisted,
        "dataset_manifest": manifest.to_dict(),
        "quality_receipt": receipt.to_dict(),
    }


def read_quality_evidence(
    run_id: str,
    *,
    dataset_hash: str,
    store: QualityRunStore | None = None,
) -> dict[str, Any]:
    """从唯一 ``QualityRunStore`` 读取并标记 evidence-only 元数据。"""

    if store is None:
        store = QualityRunStore()
    return {**store.read(run_id, dataset_hash=dataset_hash), **evidence_metadata()}


def evidence_metadata() -> dict[str, Any]:
    """固定响应元数据，明确此 API 不创建平台运行身份。"""

    return {
        "evidence_only": True,
        "authority": EVIDENCE_AUTHORITY,
        "operation_kind": EVIDENCE_OPERATION,
        "platform_run_id": None,
        "core_ledger_bridge": None,
    }


__all__ = [
    "DatasetManifest",
    "QualityReceipt",
    "EVIDENCE_AUTHORITY",
    "EVIDENCE_OPERATION",
    "evidence_metadata",
    "publish_quote_evidence",
    "read_quality_evidence",
]
