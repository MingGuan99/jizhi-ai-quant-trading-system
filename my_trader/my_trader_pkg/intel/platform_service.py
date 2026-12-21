"""核心投研平台本地服务的只读观察面。

写入仍由 :mod:`core_contract` 的唯一账本 writer 负责；本模块只使用 SQLite
只读连接生成有界摘要，供 Web Monitor 和本地诊断使用。数据库缺失、schema
不完整或读取失败均返回 ``blocked``，不会创建目录、初始化 schema 或返回空的
成功状态。
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.core_contract import (
    CORE_SCHEMA_NAME,
    CORE_SCHEMA_VERSION,
    CoreContractError,
    validate_core_schema,
)

CORE_DATABASE_ENV = "MT_INTEL_CORE_DATABASE"
CORE_DATABASE_FILENAME = "intel_platform_core.sqlite"
MAX_ARTIFACT_IDS = 20

_REQUIRED_TABLES = {
    "core_schema_meta",
    "platform_tasks",
    "platform_sources",
    "platform_runs",
    "platform_run_events",
    "platform_artifacts",
}

_STATUS_QUERIES = {
    "platform_tasks": "SELECT status, COUNT(*) FROM platform_tasks GROUP BY status",
    "platform_sources": "SELECT status, COUNT(*) FROM platform_sources GROUP BY status",
    "platform_runs": "SELECT status, COUNT(*) FROM platform_runs GROUP BY status",
}


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def core_database_path(state_root: Path | None = None) -> Path:
    """解析核心账本路径；只接受绝对环境变量，不读 worktree 或安装目录。"""

    configured = env_str_raw(CORE_DATABASE_ENV).strip()
    if configured:
        path = Path(configured)
        if not path.is_absolute():
            raise ValueError(f"{CORE_DATABASE_ENV} 必须是绝对路径")
        return path
    if state_root is None:
        from my_trader_pkg.common.runtime_paths import terminal_state_root

        state_root = terminal_state_root()
    return state_root / CORE_DATABASE_FILENAME


def _blocked(path: Path, error_code: str, detail: str | None = None) -> dict[str, Any]:
    return {
        "observed_at": _now(),
        "source": "core_ledger",
        "state": "blocked",
        "as_of": None,
        "run_id": None,
        "artifact_ids": [],
        "error_code": error_code,
        "detail_ref": "/api/intel/ops/core/summary",
        "data": {"database_path": str(path), "detail": detail},
    }


def _count_by_status(conn: sqlite3.Connection, table: str) -> dict[str, int]:
    rows = conn.execute(_STATUS_QUERIES[table]).fetchall()
    return {str(row[0]): int(row[1]) for row in rows}


class CorePlatformService:
    """只读读取核心运行账本的本地服务。"""

    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path

    @classmethod
    def from_state_root(cls, state_root: Path) -> CorePlatformService:
        return cls(core_database_path(state_root))

    @classmethod
    def from_runtime(cls) -> CorePlatformService:
        return cls(core_database_path())

    def summary(self) -> dict[str, Any]:
        path = self.database_path
        if not path.is_file():
            return _blocked(path, "core_db_missing")
        try:
            # as_uri 保留 Windows 盘符；mode=ro 禁止此服务创建或修改数据库。
            uri = f"{path.resolve().as_uri()}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=2.0)
            conn.row_factory = sqlite3.Row
        except (OSError, sqlite3.Error, ValueError) as exc:
            return _blocked(path, "core_db_unreadable", str(exc))
        try:
            tables = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            missing = sorted(_REQUIRED_TABLES - tables)
            if missing:
                return _blocked(path, "core_schema_incomplete", ",".join(missing))
            meta = conn.execute(
                "SELECT schema_name,schema_version,migration_id,source_revision,target_revision,"
                "candidate_id,applied_at FROM core_schema_meta WHERE singleton=1"
            ).fetchone()
            if meta is None:
                return _blocked(path, "core_migration_receipt_missing")
            if meta[0] != CORE_SCHEMA_NAME or meta[1] != CORE_SCHEMA_VERSION:
                return _blocked(path, "core_schema_metadata_invalid")
            if any(
                not isinstance(meta[index], str) or not meta[index].strip() for index in range(2, 7)
            ):
                return _blocked(path, "core_schema_metadata_invalid")
            try:
                validate_core_schema(conn)
            except CoreContractError as exc:
                return _blocked(path, "core_schema_invalid", str(exc))
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                return _blocked(path, "core_integrity_failed", str(integrity))
            task_counts = _count_by_status(conn, "platform_tasks")
            source_counts = _count_by_status(conn, "platform_sources")
            run_counts = _count_by_status(conn, "platform_runs")
            artifact_count = int(
                conn.execute("SELECT COUNT(*) FROM platform_artifacts").fetchone()[0]
            )
            latest = conn.execute(
                "SELECT run_id,task_id,batch_id,status,quality_state,heartbeat_at,completed_at "
                "FROM platform_runs ORDER BY COALESCE(started_at, completed_at) DESC, rowid DESC LIMIT 1"
            ).fetchone()
            artifact_ids = [
                str(row[0])
                for row in conn.execute(
                    "SELECT artifact_id FROM platform_artifacts ORDER BY published_at DESC LIMIT ?",
                    (MAX_ARTIFACT_IDS,),
                )
            ]
            total = (
                sum(task_counts.values())
                + sum(source_counts.values())
                + sum(run_counts.values())
                + artifact_count
            )
            return {
                "observed_at": _now(),
                "source": "core_ledger",
                "state": "healthy" if total else "empty",
                "as_of": str(meta[6]),
                "run_id": str(latest[0]) if latest else None,
                "artifact_ids": artifact_ids,
                "error_code": None,
                "detail_ref": "/api/intel/ops/core/summary",
                "data": {
                    "database_path": str(path),
                    "schema_name": str(meta[0]),
                    "schema_version": int(meta[1]),
                    "migration_id": str(meta[2]),
                    "source_revision": str(meta[3]),
                    "target_revision": str(meta[4]),
                    "candidate_id": str(meta[5]),
                    "task_counts": task_counts,
                    "source_counts": source_counts,
                    "run_counts": run_counts,
                    "artifact_count": artifact_count,
                    "latest_run": dict(latest) if latest else None,
                },
            }
        except (sqlite3.Error, OSError, ValueError) as exc:
            return _blocked(path, "core_summary_failed", str(exc))
        finally:
            conn.close()


__all__ = [
    "CORE_DATABASE_ENV",
    "CORE_DATABASE_FILENAME",
    "CorePlatformService",
    "core_database_path",
]
