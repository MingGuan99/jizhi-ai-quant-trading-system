"""跨域无 IO 数据合同。

该模块只定义不可变 envelope 和稳定映射，不导入 CoreLedger、NT、DuckDB、FastAPI
或任何 writer。运行账本和研究域通过 mapping/ID/hash 消费这些合同。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from collections.abc import Mapping
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any, Protocol


@dataclass(frozen=True)
class DatasetManifestEnvelope:
    """DatasetManifest schema2 的无 IO 基础 envelope。

    ``manifest_ref_hash`` 是跨域 envelope 的引用字段；研究侧
    ``DatasetManifest.manifest_hash`` 是由 canonical mapping 派生的身份摘要，
    不进入 envelope 的构造字段，避免继承时覆盖只读 property。旧 mapping 的
    ``manifest_hash`` 仅对本基础类兼容映射为 ``manifest_ref_hash``。
    """

    schema_version: int
    dataset_id: str
    dataset_version: str
    source_id: str
    capture_run_id: str
    source_service_version: str
    source_observed_at: str
    available_at: str
    as_of: str
    calendar_version: str
    security_master_version: str
    adjustment_policy: str
    partitions: tuple[Mapping[str, Any], ...]
    content_hash: str
    quality_state: str
    lineage_parent_ids: tuple[str, ...]
    quality_report_ref: str
    # 新字段保持可选，兼容已经落盘的 schema2 manifest；新生产收据应显式提供。
    manifest_ref_hash: str | None = None
    provider_profile: str | None = None
    quality_receipt_id: str | None = None
    pit_status: str = "unknown"
    # 仅用于保留从 mapping 读入时的显式字段集合；不参与 dataclass 比较或构造。
    # schema2 旧 manifest 没有这些字段，不能因默认值被重新写入 canonical mapping。
    _provided_fields: frozenset[str] = field(
        default_factory=frozenset, init=False, repr=False, compare=False
    )

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> DatasetManifestEnvelope:
        required = {
            "schema_version",
            "dataset_id",
            "dataset_version",
            "source_id",
            "capture_run_id",
            "source_service_version",
            "source_observed_at",
            "available_at",
            "as_of",
            "calendar_version",
            "security_master_version",
            "adjustment_policy",
            "partitions",
            "content_hash",
            "quality_state",
            "lineage_parent_ids",
            "quality_report_ref",
        }
        if not isinstance(value, Mapping) or not required.issubset(value):
            raise ValueError("DatasetManifest 缺少必需字段")
        partitions = value["partitions"]
        lineage = value["lineage_parent_ids"]
        if not isinstance(partitions, (list, tuple)) or not isinstance(lineage, (list, tuple)):
            raise ValueError("DatasetManifest partitions/lineage_parent_ids 必须是数组")
        result = cls(
            schema_version=value["schema_version"],
            dataset_id=value["dataset_id"],
            dataset_version=value["dataset_version"],
            source_id=value["source_id"],
            capture_run_id=value["capture_run_id"],
            source_service_version=value["source_service_version"],
            source_observed_at=value["source_observed_at"],
            available_at=value["available_at"],
            as_of=value["as_of"],
            calendar_version=value["calendar_version"],
            security_master_version=value["security_master_version"],
            adjustment_policy=value["adjustment_policy"],
            partitions=tuple(partitions),
            content_hash=value["content_hash"],
            quality_state=value["quality_state"],
            lineage_parent_ids=tuple(lineage),
            quality_report_ref=value["quality_report_ref"],
            manifest_ref_hash=value.get("manifest_ref_hash")
            if value.get("manifest_ref_hash") is not None
            else (
                value.get("manifest_hash")
                if not isinstance(getattr(cls, "manifest_hash", None), property)
                else None
            ),
            provider_profile=value.get("provider_profile"),
            quality_receipt_id=value.get("quality_receipt_id"),
            pit_status=value.get("pit_status", "unknown"),
        )
        provided_fields = {
            name
            for name in (
                "manifest_ref_hash",
                "provider_profile",
                "quality_receipt_id",
                "pit_status",
            )
            if name in value
        }
        # 基础 envelope 仍兼容旧 mapping 的 manifest_hash 引用；研究侧
        # DatasetManifest 自身拥有同名派生 property，因此不应把它当作输入字段。
        if "manifest_hash" in value and not isinstance(
            getattr(cls, "manifest_hash", None), property
        ):
            provided_fields.add("manifest_ref_hash")
        object.__setattr__(result, "_provided_fields", frozenset(provided_fields))
        result.validate()
        return result

    def validate(self) -> None:
        if self.schema_version != 2:
            raise ValueError("DatasetManifest 只支持 schema_version=2")
        required_text = (
            "dataset_id",
            "dataset_version",
            "source_id",
            "capture_run_id",
            "source_service_version",
            "source_observed_at",
            "available_at",
            "as_of",
            "calendar_version",
            "security_master_version",
            "content_hash",
            "quality_report_ref",
        )
        for name in required_text:
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 不能为空")
        if self.adjustment_policy not in {"none", "front", "back", "server_adjusted"}:
            raise ValueError("非法 adjustment_policy")
        if self.quality_state not in {"valid", "degraded", "unknown", "rejected"}:
            raise ValueError("非法 DatasetManifest quality_state")
        if not self.partitions:
            raise ValueError("DatasetManifest partitions 不能为空")
        if any(not isinstance(item, Mapping) for item in self.partitions):
            raise ValueError("DatasetManifest partition 必须是对象")
        if any(not isinstance(item, str) or not item.strip() for item in self.lineage_parent_ids):
            raise ValueError("lineage_parent_ids 必须只包含非空字符串")
        for name in ("manifest_ref_hash", "provider_profile", "quality_receipt_id"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"{name} 不能是空字符串")
        if self.pit_status not in {"verified", "unverified", "missing", "unknown"}:
            raise ValueError("非法 pit_status")

    def to_mapping(self) -> dict[str, Any]:
        self.validate()
        mapping: dict[str, Any] = {
            "schema_version": self.schema_version,
            "dataset_id": self.dataset_id,
            "dataset_version": self.dataset_version,
            "source_id": self.source_id,
            "capture_run_id": self.capture_run_id,
            "source_service_version": self.source_service_version,
            "source_observed_at": self.source_observed_at,
            "available_at": self.available_at,
            "as_of": self.as_of,
            "calendar_version": self.calendar_version,
            "security_master_version": self.security_master_version,
            "adjustment_policy": self.adjustment_policy,
            "partitions": [dict(item) for item in self.partitions],
            "content_hash": self.content_hash,
            "quality_state": self.quality_state,
            "lineage_parent_ids": list(self.lineage_parent_ids),
            "quality_report_ref": self.quality_report_ref,
        }
        # 旧 schema2 canonical/hash 只包含旧字段。新字段仅在从输入显式提供，
        # 或直接构造时使用了非默认值时加入，避免默认 None/unknown 改写旧身份摘要。
        if "manifest_ref_hash" in self._provided_fields or self.manifest_ref_hash is not None:
            mapping["manifest_ref_hash"] = self.manifest_ref_hash
        if "provider_profile" in self._provided_fields or self.provider_profile is not None:
            mapping["provider_profile"] = self.provider_profile
        if "quality_receipt_id" in self._provided_fields or self.quality_receipt_id is not None:
            mapping["quality_receipt_id"] = self.quality_receipt_id
        if "pit_status" in self._provided_fields or self.pit_status != "unknown":
            mapping["pit_status"] = self.pit_status
        return mapping


@dataclass(frozen=True)
class ExperimentRunEnvelope:
    """离线实验运行的 schema-only envelope；不承担账本写入。"""

    schema_version: int
    experiment_id: str
    source_revision: str
    as_of: str
    status: str
    manifest_hash: str | None = None
    provider_profile: str | None = None
    quality_receipt_id: str | None = None
    pit_status: str = "unknown"

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> ExperimentRunEnvelope:
        required = {"schema_version", "experiment_id", "source_revision", "as_of", "status"}
        if not isinstance(value, Mapping) or not required.issubset(value):
            raise ValueError("ExperimentRunEnvelope 缺少必需字段")
        result = cls(
            schema_version=value["schema_version"],
            experiment_id=value["experiment_id"],
            source_revision=value["source_revision"],
            as_of=value["as_of"],
            status=value["status"],
            manifest_hash=value.get("manifest_hash"),
            provider_profile=value.get("provider_profile"),
            quality_receipt_id=value.get("quality_receipt_id"),
            pit_status=value.get("pit_status", "unknown"),
        )
        result.validate()
        return result

    def validate(self) -> None:
        if self.schema_version != 1:
            raise ValueError("ExperimentRunEnvelope 只支持 schema_version=1")
        for name in ("experiment_id", "source_revision", "as_of", "status"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 不能为空")
        if self.status not in {"running", "succeeded", "failed"}:
            raise ValueError("非法实验运行状态")
        for name in ("manifest_hash", "provider_profile", "quality_receipt_id"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"{name} 不能是空字符串")
        if self.pit_status not in {"verified", "unverified", "missing", "unknown"}:
            raise ValueError("非法 pit_status")

    def to_mapping(self) -> dict[str, Any]:
        self.validate()
        return {
            "schema_version": self.schema_version,
            "experiment_id": self.experiment_id,
            "source_revision": self.source_revision,
            "as_of": self.as_of,
            "status": self.status,
            "manifest_hash": self.manifest_hash,
            "provider_profile": self.provider_profile,
            "quality_receipt_id": self.quality_receipt_id,
            "pit_status": self.pit_status,
        }


class ExperimentLedgerWriter(Protocol):
    """实验编排依赖的最小 writer 形状；具体 CoreLedger 由外部 adapter 注入。"""

    def __enter__(self) -> Any: ...

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool | None: ...


class ExperimentLedgerFactory(Protocol):
    def __call__(
        self, directory: Path, source_revision: str, run_id: str
    ) -> AbstractContextManager[Any]: ...


__all__ = [
    "DatasetManifestEnvelope",
    "ExperimentLedgerFactory",
    "ExperimentLedgerWriter",
    "ExperimentRunEnvelope",
]
