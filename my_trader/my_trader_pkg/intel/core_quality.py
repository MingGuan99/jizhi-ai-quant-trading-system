"""CoreLedger 质量收据与 DatasetManifest 的原子桥接。"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

DEFAULT_QUERY_LIMIT = 100
MAX_QUERY_LIMIT = 1000

_QUALITY_SCHEMA = """
CREATE TABLE IF NOT EXISTS quality_receipts (
    receipt_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    quality_state TEXT NOT NULL,
    report_ref TEXT NOT NULL,
    checks_json TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_quality_receipts_run ON quality_receipts(run_id, recorded_at);
CREATE TABLE IF NOT EXISTS dataset_manifests (
    manifest_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    dataset_version TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    quality_state TEXT NOT NULL,
    manifest_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    UNIQUE(dataset_id, dataset_version)
);
CREATE INDEX IF NOT EXISTS idx_dataset_manifests_dataset ON dataset_manifests(dataset_id, dataset_version);
"""


def _required(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} 不能为空")
    return value.strip()


def _json_object(value: Mapping[str, Any] | None, field: str) -> str:
    try:
        return json.dumps(
            dict(value or {}),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 必须是可序列化 JSON 对象") from exc


def _page(limit: int, offset: int) -> tuple[int, int]:
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > MAX_QUERY_LIMIT
    ):
        raise ValueError(f"limit 必须在 1..{MAX_QUERY_LIMIT} 内")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset 必须是非负整数")
    return limit, offset


def ensure_quality_schema(conn: sqlite3.Connection) -> None:
    for statement in _QUALITY_SCHEMA.split(";"):
        if statement.strip():
            conn.execute(statement)


class CoreQualityLedgerMixin:
    """供 CoreLedger 复用的质量域 writer/reader，不创建第二账本。"""

    _conn: sqlite3.Connection

    def _record_event(
        self, run_id: str, event_type: str, status: str, detail: Mapping[str, Any] | None = None
    ) -> None:
        raise NotImplementedError

    def record_quality_manifest_pair(
        self,
        *,
        run_id: str,
        manifest: Mapping[str, Any],
        checks: Mapping[str, Any],
        report_ref: str,
        receipt_id: str,
        manifest_id: str,
        metadata: Mapping[str, Any] | None = None,
    ) -> tuple[str, str]:
        conn = self._conn
        ensure_quality_schema(conn)
        rid = _required(run_id, "run_id")
        receipt = _required(receipt_id, "receipt_id")
        mid = _required(manifest_id, "manifest_id")
        report = _required(report_ref, "report_ref")
        if not isinstance(manifest, Mapping) or not manifest:
            raise ValueError("manifest 必须是非空对象")
        if not isinstance(checks, Mapping) or not checks:
            raise ValueError("checks 必须是非空对象")
        dataset_id = _required(manifest.get("dataset_id"), "manifest.dataset_id")
        dataset_version = _required(manifest.get("dataset_version"), "manifest.dataset_version")
        content_hash = _required(manifest.get("content_hash"), "manifest.content_hash")
        quality_state = _required(manifest.get("quality_state"), "manifest.quality_state")
        if quality_state not in {"valid", "degraded", "unknown", "rejected"}:
            raise ValueError(f"非法 manifest quality_state: {quality_state}")
        manifest_json = json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
        checks_json = _json_object(checks, "checks")
        metadata_json = _json_object(metadata, "metadata")
        now = datetime.now(UTC).isoformat(timespec="seconds")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            run = conn.execute("SELECT status FROM platform_runs WHERE run_id=?", (rid,)).fetchone()
            if run is None:
                raise ValueError(f"run_id 不存在: {rid}")
            if run[0] != "running":
                raise ValueError(f"只有 running 运行允许登记质量收据: {rid}")
            conn.execute(
                "INSERT INTO quality_receipts(receipt_id,run_id,quality_state,report_ref,checks_json,metadata_json,recorded_at) VALUES(?,?,?,?,?,?,?)",
                (receipt, rid, quality_state, report, checks_json, metadata_json, now),
            )
            self._record_event(
                rid, "quality_receipt_recorded", quality_state, {"receipt_id": receipt}
            )
            conn.execute(
                "INSERT INTO dataset_manifests(manifest_id,run_id,dataset_id,dataset_version,content_hash,quality_state,manifest_json,recorded_at) VALUES(?,?,?,?,?,?,?,?)",
                (
                    mid,
                    rid,
                    dataset_id,
                    dataset_version,
                    content_hash,
                    quality_state,
                    manifest_json,
                    now,
                ),
            )
            self._record_event(
                rid, "dataset_manifest_recorded", quality_state, {"manifest_id": mid}
            )
        return receipt, mid

    def quality_receipts(
        self, run_id: str, *, limit: int = DEFAULT_QUERY_LIMIT, offset: int = 0
    ) -> list[dict[str, Any]]:
        limit, offset = _page(limit, offset)
        ensure_quality_schema(self._conn)
        rows = self._conn.execute(
            "SELECT * FROM quality_receipts WHERE run_id=? ORDER BY recorded_at, receipt_id LIMIT ? OFFSET ?",
            (_required(run_id, "run_id"), limit, offset),
        ).fetchall()
        return [dict(row) for row in rows]

    def dataset_manifests(
        self, dataset_id: str, *, limit: int = DEFAULT_QUERY_LIMIT, offset: int = 0
    ) -> list[dict[str, Any]]:
        limit, offset = _page(limit, offset)
        ensure_quality_schema(self._conn)
        rows = self._conn.execute(
            "SELECT * FROM dataset_manifests WHERE dataset_id=? ORDER BY recorded_at, manifest_id LIMIT ? OFFSET ?",
            (_required(dataset_id, "dataset_id"), limit, offset),
        ).fetchall()
        return [dict(row) for row in rows]


__all__ = [
    "CoreQualityLedgerMixin",
    "DEFAULT_QUERY_LIMIT",
    "MAX_QUERY_LIMIT",
    "ensure_quality_schema",
]
