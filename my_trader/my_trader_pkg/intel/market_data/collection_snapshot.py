"""不可变信息采集快照与质量收据绑定。

采集器只负责取得事实；本模块负责把一次采集结果封存成不可覆盖的快照，
并把快照内容摘要绑定到 :class:`QualityRunStore` 的消费闸收据。pack 只能
引用本模块产出的 snapshot/receipt，不应直接引用会继续追加的 raw 文件或
可变 SQLite 视图。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from contextlib import suppress
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.market.data_quality import QualityRunStore

from .pack import file_sha256
from .provider import validate_source_kind

SNAPSHOT_SCHEMA_VERSION = "collection-snapshot.v1"
RECEIPT_SCHEMA_VERSION = "collection-receipt.v1"
_SHA256 = re.compile(r"[0-9a-f]{64}")
#: 采集快照文件名里 run 身份的定长上限（字符）。
#:
#: Windows MAX_PATH=260（LongPathsEnabled=0，本机实测）下，门禁长 TEMP
#: （<repo>/.gate-tmp/run-<ts>-<pid>，56 字符）+ pytest 自建的
#: pytest-of-<user>/pytest-<n> 已占 82 字符；再叠 run 目录、collection/snapshots、
#: .publish.lock 与 atomic_write_json 的 .tmp.<pid>.<tid>，无界的 run 身份会把整条
#: 路径顶破（历史日包最深路径实测 293 字符）。18 是「保留 hhmmss（9 字符）+ 分隔符 + 8 位
#: 摘要」的定长，与仓内 _output 的 8 位 hex 同口径；超过时收口，未超过时原样保留
#: （确定性、去重语义不变）。
_RUN_TOKEN_MAX = 18


def _canonical_hash(value: Any) -> str:
    """与 ``QualityRunStore.data_hash`` 相同的字节口径。"""

    return QualityRunStore.data_hash(value)


def _iso_day(value: dt.date | str) -> str:
    if isinstance(value, dt.datetime):
        raise ValueError("business_day 不得带时间")
    text = value.isoformat() if isinstance(value, dt.date) else str(value)
    try:
        return dt.date.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise ValueError("business_day 必须是 YYYY-MM-DD") from exc


def _rfc3339(value: dt.datetime | str, field_name: str) -> str:
    text = value.isoformat() if isinstance(value, dt.datetime) else str(value)
    try:
        parsed = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} 不是合法 RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field_name} 必须带时区")
    return parsed.isoformat()


def _required_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} 必须是非空字符串")
    return value


def _validate_sha(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not _SHA256.fullmatch(value.lower()):
        raise ValueError(f"{field_name} 必须是 64 位十六进制摘要")
    return value.lower()


def _quality_file_sha(quality_store: QualityRunStore, run_id: str) -> str:
    path = quality_store.root / f"{run_id}.json"
    if not path.is_file():
        raise ValueError(f"质量收据文件不存在: {path}")
    return file_sha256(path)


def _quality_binding(
    quality_store: QualityRunStore,
    *,
    quality_run_id: str,
    payload_hash: str,
    max_quality_age_seconds: float,
    min_score: float,
    allow_warnings: bool,
) -> dict[str, Any]:
    checked = quality_store.require(
        quality_run_id,
        dataset_hash=payload_hash,
        max_age_seconds=max_quality_age_seconds,
        min_score=min_score,
        allow_warnings=allow_warnings,
    )
    if checked.get("status") != "PASS":
        raise ValueError(f"质量收据未通过消费闸: {checked.get('status')!r}")
    gate = checked.get("consumption_gate")
    if gate != {"allowed": True, "reason": "QUALITY_OK"}:
        raise ValueError("质量收据消费闸身份不一致")
    return {
        "run_id": checked["run_id"],
        "dataset_hash": checked["dataset_hash"],
        "status": checked["status"],
        "consumption_gate": gate,
        "receipt_sha256": _quality_file_sha(quality_store, checked["run_id"]),
    }


def _snapshot_file_matches(path: Path, expected: Mapping[str, Any]) -> bool:
    """判断目标是否仍是本次发布写入的同一份 snapshot。

    只在 receipt 尚未落位时用于补偿清理。读取或解析失败一律保守地视为不匹配，
    避免把外部留下的损坏/异构文件误删。
    """

    current: Any = None
    try:
        current = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        # 读取或解析失败按不匹配处理，调用方不会删除未知内容。
        current = None
    return isinstance(current, Mapping) and dict(current) == dict(expected)


def _cleanup_orphan_snapshot(
    snapshot_path: Path,
    receipt_path: Path,
    expected_snapshot: Mapping[str, Any],
) -> None:
    """持发布锁时，只清理同内容且没有收据的孤儿快照。"""

    if receipt_path.exists() or not snapshot_path.is_file():
        return
    if not _snapshot_file_matches(snapshot_path, expected_snapshot):
        return
    with suppress(OSError):
        snapshot_path.unlink()
        # 清理失败不改变原始写异常；下次重试会再次经过本补偿路径。


def _run_token(producer_run_id: str, stamp: str) -> str:
    """把 run 身份压成**有界**的文件名 token。

    业务日已在文件名 ``<stamp>`` 段出现，run 身份里重复的同一业务日不再重复占位；
    仍超过 :data:`_RUN_TOKEN_MAX` 时保留前缀并接 8 位摘要（覆盖完整 run 身份，
    32bit，与 ``_output`` 的 8 位 hex 同口径）。摘要确定性由 run 身份决定，因此
    同一 run 重复发布仍映射到同一文件名，撞名继续由 ``overwrite=False`` fail-closed。
    """

    token = re.sub(r"[^A-Za-z0-9_.-]+", "_", producer_run_id)
    if len(token) <= _RUN_TOKEN_MAX:
        return token
    shortened = token.replace(f"-{stamp}", "", 1)
    digest = hashlib.sha256(producer_run_id.encode("utf-8")).hexdigest()[:8]
    return f"{shortened[: _RUN_TOKEN_MAX - 9]}-{digest}"


def _paths(
    root: Path, artifact_type: str, business_day: str, producer_run_id: str
) -> tuple[Path, Path]:
    safe_type = re.sub(r"[^A-Za-z0-9_.-]+", "_", artifact_type)
    stamp = business_day.replace("-", "")
    name = f"{safe_type}-{stamp}-{_run_token(producer_run_id, stamp)}.json"
    return (
        root / "snapshots" / name,
        root / "receipts" / name,
    )


def build_collection_snapshot(
    root: str | Path,
    *,
    artifact_type: str,
    artifact_schema_version: int | str,
    producer_id: str,
    producer_run_id: str,
    business_day: dt.date | str,
    as_of: dt.datetime | str,
    cutoff_id: str,
    source_kind: str,
    payload: Any,
    quality_store: QualityRunStore,
    quality_run_id: str,
    bridge: Mapping[str, Any] | None = None,
    max_quality_age_seconds: float = 300.0,
    min_score: float = 95.0,
    allow_warnings: bool = False,
) -> dict[str, Any]:
    """封存一次采集结果，并返回可直接写入 ``ArtifactRef`` 的收据。

    ``payload`` 的摘要先与 ``QualityRunStore`` 绑定，再写入不可覆盖的快照。
    同一 ``artifact_type/business_day/producer_run_id`` 重复发布会抛出
    ``FileExistsError``，不覆盖已有事实。
    """

    artifact_type = _required_text(artifact_type, "artifact_type")
    producer_id = _required_text(producer_id, "producer_id")
    producer_run_id = _required_text(producer_run_id, "producer_run_id")
    cutoff_id = _required_text(cutoff_id, "cutoff_id")
    source_kind = validate_source_kind(_required_text(source_kind, "source_kind"))
    day = _iso_day(business_day)
    as_of_text = _rfc3339(as_of, "as_of")
    if not isinstance(artifact_schema_version, (int, str)) or isinstance(
        artifact_schema_version, bool
    ):
        raise ValueError("artifact_schema_version 必须是 int 或 str")
    if not isinstance(bridge, Mapping):
        bridge = {} if bridge is None else dict(bridge)

    payload_hash = _canonical_hash(payload)
    quality = _quality_binding(
        quality_store,
        quality_run_id=quality_run_id,
        payload_hash=payload_hash,
        max_quality_age_seconds=max_quality_age_seconds,
        min_score=min_score,
        allow_warnings=allow_warnings,
    )
    snapshot_path, receipt_path = _paths(Path(root), artifact_type, day, producer_run_id)
    snapshot = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "artifact_type": artifact_type,
        "artifact_schema_version": artifact_schema_version,
        "producer_id": producer_id,
        "producer_run_id": producer_run_id,
        "business_day": day,
        "as_of": as_of_text,
        "cutoff_id": cutoff_id,
        "source_kind": source_kind,
        "payload_sha256": payload_hash,
        "quality": quality,
        "bridge": dict(bridge),
        "payload": payload,
    }
    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    # 收据落位前的快照可能仍在发布。判定孤儿、写入及补偿使用同一把跨进程锁。
    with exclusive_file_lock(snapshot_path.with_suffix(".publish.lock")):
        if receipt_path.exists():
            raise FileExistsError(f"采集收据已存在: {receipt_path}")
        _cleanup_orphan_snapshot(snapshot_path, receipt_path, snapshot)
        atomic_write_json(snapshot_path, snapshot, durable=True, overwrite=False)
        try:
            receipt = {
                "schema_version": RECEIPT_SCHEMA_VERSION,
                "artifact_type": artifact_type,
                "artifact_schema_version": artifact_schema_version,
                "producer_id": producer_id,
                "producer_run_id": producer_run_id,
                "business_day": day,
                "as_of": as_of_text,
                "cutoff_id": cutoff_id,
                "source_kind": source_kind,
                "payload_sha256": payload_hash,
                "snapshot": {
                    "path": str(snapshot_path.resolve()),
                    "sha256": file_sha256(snapshot_path),
                },
                "quality": quality,
                "bridge": dict(bridge),
            }
            atomic_write_json(receipt_path, receipt, durable=True, overwrite=False)
        except Exception:
            _cleanup_orphan_snapshot(snapshot_path, receipt_path, snapshot)
            raise
    receipt_sha = file_sha256(receipt_path)
    return {
        **receipt,
        "receipt": {"path": str(receipt_path.resolve()), "sha256": receipt_sha},
    }


def validate_collection_receipt(
    receipt: Mapping[str, Any],
    *,
    quality_store: QualityRunStore,
    max_quality_age_seconds: float = 300.0,
    min_score: float = 95.0,
    allow_warnings: bool = False,
) -> dict[str, Any]:
    """验证 receipt、snapshot、摘要、身份和 QualityRunStore 闸结果。"""

    if not isinstance(receipt, Mapping) or receipt.get("schema_version") != RECEIPT_SCHEMA_VERSION:
        raise ValueError("collection receipt 版本非法")
    required = (
        "artifact_type",
        "artifact_schema_version",
        "producer_id",
        "producer_run_id",
        "business_day",
        "as_of",
        "cutoff_id",
        "source_kind",
        "payload_sha256",
        "snapshot",
        "quality",
    )
    missing = [name for name in required if name not in receipt]
    if missing:
        raise ValueError(f"collection receipt 缺少字段: {missing}")
    day = _iso_day(receipt["business_day"])
    as_of_text = _rfc3339(receipt["as_of"], "as_of")
    source_kind = validate_source_kind(_required_text(receipt["source_kind"], "source_kind"))
    payload_hash = _validate_sha(receipt["payload_sha256"], "payload_sha256")
    snapshot_ref = receipt["snapshot"]
    if not isinstance(snapshot_ref, Mapping):
        raise ValueError("snapshot 必须是引用对象")
    snapshot_path = Path(_required_text(snapshot_ref.get("path"), "snapshot.path"))
    if not snapshot_path.is_absolute():
        raise ValueError("snapshot.path 必须是绝对路径")
    expected_snapshot_sha = _validate_sha(snapshot_ref.get("sha256"), "snapshot.sha256")
    if not snapshot_path.is_file() or file_sha256(snapshot_path) != expected_snapshot_sha:
        raise ValueError("snapshot 文件不存在或摘要不符")
    try:
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("snapshot 不是合法 JSON") from exc
    if (
        not isinstance(snapshot, Mapping)
        or snapshot.get("schema_version") != SNAPSHOT_SCHEMA_VERSION
    ):
        raise ValueError("snapshot 版本非法")
    identity_keys = (
        "artifact_type",
        "artifact_schema_version",
        "producer_id",
        "producer_run_id",
        "business_day",
        "as_of",
        "cutoff_id",
        "source_kind",
        "payload_sha256",
    )
    if any(snapshot.get(key) != receipt.get(key) for key in identity_keys):
        raise ValueError("receipt 与 snapshot 身份不一致")
    payload = snapshot.get("payload")
    if _canonical_hash(payload) != payload_hash:
        raise ValueError("snapshot payload 摘要不符")
    if snapshot.get("quality") != receipt.get("quality"):
        raise ValueError("receipt 与 snapshot 质量收据不一致")
    receipt_bridge = receipt.get("bridge", {})
    snapshot_bridge = snapshot.get("bridge", {})
    if not isinstance(receipt_bridge, Mapping) or not isinstance(snapshot_bridge, Mapping):
        raise ValueError("bridge 必须是对象")
    if dict(snapshot_bridge) != dict(receipt_bridge):
        raise ValueError("receipt 与 snapshot bridge 血缘不一致")
    quality = receipt["quality"]
    if not isinstance(quality, Mapping):
        raise ValueError("quality 必须是对象")
    quality_run_id = _required_text(quality.get("run_id"), "quality.run_id")
    binding = _quality_binding(
        quality_store,
        quality_run_id=quality_run_id,
        payload_hash=payload_hash,
        max_quality_age_seconds=max_quality_age_seconds,
        min_score=min_score,
        allow_warnings=allow_warnings,
    )
    if dict(binding) != dict(quality):
        raise ValueError("receipt 质量收据与 QualityRunStore 当前读回不一致")
    return {
        "receipt": dict(receipt),
        "snapshot": dict(snapshot),
        "payload": payload,
        "payload_sha256": payload_hash,
        "source_kind": source_kind,
        "business_day": day,
        "as_of": as_of_text,
    }


__all__ = [
    "RECEIPT_SCHEMA_VERSION",
    "SNAPSHOT_SCHEMA_VERSION",
    "build_collection_snapshot",
    "validate_collection_receipt",
]
