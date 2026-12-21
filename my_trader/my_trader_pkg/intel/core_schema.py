"""A 股投研平台核心运行 schema 与启动前迁移基础。

本模块只承载核心平台的最小 schema 合同：``CORE_SCHEMA_*`` 常量、目标表 DDL、
迁移身份（:class:`CoreMigrationSpec` / :class:`MigrationReceipt`）以及启动前的
一次迁移与完整性校验入口。运行账本
:class:`my_trader_pkg.intel.core_contract.CoreLedger` 复用本模块的连接、收据校验
与 schema 校验，迁移失败口径与 ``BEGIN IMMEDIATE`` 事务边界保持不变。
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

CORE_SCHEMA_NAME = "intel_platform_core"
CORE_SCHEMA_VERSION = 1
CORE_MIGRATION_ID = "intel-platform-core-20261008"

RUN_STATUSES = frozenset({"queued", "running", "succeeded", "degraded", "failed", "blocked"})
TERMINAL_RUN_STATUSES = frozenset({"succeeded", "degraded", "failed", "blocked"})
ARTIFACT_STATES = frozenset({"valid", "degraded", "rejected", "deduplicated", "blocked", "unknown"})
DEFAULT_QUERY_LIMIT = 100
MAX_QUERY_LIMIT = 1000
MAX_OFFSET = 100_000
MAX_LINEAGE_NODES = 1000
MAX_LINEAGE_DEPTH = 100

_CORE_TABLES = (
    "core_schema_meta",
    "platform_tasks",
    "platform_sources",
    "platform_runs",
    "platform_run_events",
    "platform_artifacts",
)

_CORE_REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "core_schema_meta": (
        "singleton",
        "schema_name",
        "schema_version",
        "migration_id",
        "source_revision",
        "target_revision",
        "candidate_id",
        "applied_at",
    ),
    "platform_tasks": (
        "task_id",
        "task_name",
        "execution_class",
        "status",
        "config_hash",
        "source_revision",
        "registered_at",
        "retired_at",
        "metadata_json",
    ),
    "platform_sources": (
        "source_id",
        "source_name",
        "status",
        "config_hash",
        "registered_at",
        "metadata_json",
    ),
    "platform_runs": (
        "run_id",
        "task_id",
        "batch_id",
        "parent_run_id",
        "attempt_no",
        "status",
        "source_revision",
        "candidate_id",
        "started_at",
        "completed_at",
        "heartbeat_at",
        "quality_state",
        "error_code",
        "error_message",
        "resource_group",
        "lineage_parent_ids",
        "metadata_json",
    ),
    "platform_run_events": (
        "event_id",
        "run_id",
        "event_type",
        "occurred_at",
        "status",
        "detail_json",
    ),
    "platform_artifacts": (
        "artifact_id",
        "run_id",
        "artifact_kind",
        "locator",
        "content_hash",
        "schema_version",
        "parser_version",
        "quality_state",
        "published_at",
        "ingested_at",
        "biz_date",
        "available_at",
        "lineage_parent_ids",
        "metadata_json",
    ),
}

_CORE_TABLE_INFO_QUERIES = {
    "core_schema_meta": "PRAGMA table_info(core_schema_meta)",
    "platform_tasks": "PRAGMA table_info(platform_tasks)",
    "platform_sources": "PRAGMA table_info(platform_sources)",
    "platform_runs": "PRAGMA table_info(platform_runs)",
    "platform_run_events": "PRAGMA table_info(platform_run_events)",
    "platform_artifacts": "PRAGMA table_info(platform_artifacts)",
}

_CORE_SCHEMA = """
CREATE TABLE IF NOT EXISTS core_schema_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_name TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    migration_id TEXT NOT NULL,
    source_revision TEXT NOT NULL,
    target_revision TEXT NOT NULL,
    candidate_id TEXT NOT NULL,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS platform_tasks (
    task_id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    execution_class TEXT NOT NULL CHECK(execution_class IN ('resident', 'finite')),
    status TEXT NOT NULL CHECK(status IN ('active', 'retired')),
    config_hash TEXT NOT NULL,
    source_revision TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    retired_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS platform_sources (
    source_id TEXT PRIMARY KEY,
    source_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active', 'degraded', 'retired')),
    config_hash TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS platform_runs (
    run_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    parent_run_id TEXT,
    attempt_no INTEGER NOT NULL CHECK(attempt_no > 0),
    status TEXT NOT NULL CHECK(status IN ('queued', 'running', 'succeeded', 'degraded', 'failed', 'blocked')),
    source_revision TEXT NOT NULL,
    candidate_id TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    heartbeat_at TEXT,
    quality_state TEXT NOT NULL CHECK(quality_state IN ('valid', 'degraded', 'unknown', 'rejected')),
    error_code TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    resource_group TEXT NOT NULL DEFAULT '',
    lineage_parent_ids TEXT NOT NULL DEFAULT '[]',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE(task_id, batch_id, attempt_no)
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_platform_runs_active
ON platform_runs(task_id, batch_id)
WHERE status IN ('queued', 'running');

CREATE INDEX IF NOT EXISTS idx_platform_runs_batch
ON platform_runs(batch_id, started_at);

CREATE INDEX IF NOT EXISTS idx_platform_runs_status
ON platform_runs(status, heartbeat_at);

CREATE TABLE IF NOT EXISTS platform_run_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    status TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_platform_run_events_run
ON platform_run_events(run_id, event_id);

CREATE TABLE IF NOT EXISTS platform_artifacts (
    artifact_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    artifact_kind TEXT NOT NULL,
    locator TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    quality_state TEXT NOT NULL CHECK(quality_state IN ('valid', 'degraded', 'rejected', 'deduplicated', 'blocked', 'unknown')),
    published_at TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    biz_date TEXT NOT NULL,
    available_at TEXT NOT NULL,
    lineage_parent_ids TEXT NOT NULL DEFAULT '[]',
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_platform_artifacts_run
ON platform_artifacts(run_id, artifact_kind);

CREATE INDEX IF NOT EXISTS idx_platform_artifacts_biz_date
ON platform_artifacts(biz_date, available_at);
"""


class CoreContractError(ValueError):
    """核心合同输入或迁移状态不满足要求。"""


@dataclass(frozen=True)
class CoreMigrationSpec:
    """一次目标 schema 切换的不可省略身份。"""

    source_revision: str
    target_revision: str
    candidate_id: str
    migration_id: str = CORE_MIGRATION_ID
    schema_version: int = CORE_SCHEMA_VERSION

    def validate(self) -> None:
        for name in ("source_revision", "target_revision", "candidate_id", "migration_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise CoreContractError(f"{name} 不能为空")
        if self.schema_version != CORE_SCHEMA_VERSION:
            raise CoreContractError(f"不支持核心 schema v{self.schema_version}")


@dataclass(frozen=True)
class MigrationReceipt:
    schema_name: str
    schema_version: int
    migration_id: str
    source_revision: str
    target_revision: str
    candidate_id: str
    applied: bool


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _connect(path: Path | str, *, require_existing: bool = False) -> sqlite3.Connection:
    conn = (
        sqlite3.connect(Path(path).resolve().as_uri() + "?mode=rw", uri=True)
        if require_existing
        else sqlite3.connect(str(path))
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {str(row[0]) for row in rows}


def _validate_meta(conn: sqlite3.Connection, spec: CoreMigrationSpec) -> bool:
    row = conn.execute(
        "SELECT schema_name, schema_version, migration_id, source_revision, "
        "target_revision, candidate_id FROM core_schema_meta WHERE singleton=1"
    ).fetchone()
    if row is None:
        return False
    expected = (
        CORE_SCHEMA_NAME,
        spec.schema_version,
        spec.migration_id,
        spec.source_revision,
        spec.target_revision,
        spec.candidate_id,
    )
    actual = tuple(row)
    if actual != expected:
        raise CoreContractError(
            "核心 schema 迁移元数据不一致，拒绝混用不同候选："
            f"expected={expected!r}, actual={actual!r}"
        )
    return True


def ensure_core_schema(conn: sqlite3.Connection) -> None:
    """创建核心目标表；不会推断 revision，也不会读取旧 schema。"""

    # ``Connection.executescript`` 会先隐式提交已有事务。迁移调用方在这里持有
    # ``BEGIN IMMEDIATE``，因此逐条执行固定 DDL，确保 schema 与迁移收据同一事务。
    for statement in _CORE_SCHEMA.split(";"):
        sql = statement.strip()
        if sql:
            conn.execute(sql)


def validate_core_schema(conn: sqlite3.Connection) -> dict[str, tuple[str, ...]]:
    """返回并校验目标表列清单，供启动闸和迁移收据复用。"""

    tables = _table_names(conn)
    missing = [table for table in _CORE_TABLES if table not in tables]
    if missing:
        raise CoreContractError(f"核心 schema 缺少表: {missing}")
    result: dict[str, tuple[str, ...]] = {}
    for table in _CORE_TABLES:
        rows = conn.execute(_CORE_TABLE_INFO_QUERIES[table]).fetchall()
        columns = tuple(str(row[1]) for row in rows)
        if not columns:
            raise CoreContractError(f"核心 schema 表无列: {table}")
        missing_columns = [
            column for column in _CORE_REQUIRED_COLUMNS[table] if column not in columns
        ]
        if missing_columns:
            raise CoreContractError(f"核心 schema 表缺少列: {table}: {missing_columns}")
        result[table] = columns
    return result


def migrate_core_database(path: Path | str, spec: CoreMigrationSpec) -> MigrationReceipt:
    """在启动前完成核心 schema 一次迁移，并验证完整性。"""

    spec.validate()
    db_path = Path(path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect(db_path)
    try:
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if integrity != "ok":
            raise CoreContractError(f"SQLite integrity_check 未通过: {integrity}")
        existing = _table_names(conn)
        has_meta = "core_schema_meta" in existing
        has_partial = bool(existing.intersection(set(_CORE_TABLES)) - {"core_schema_meta"})
        if has_partial and not has_meta:
            raise CoreContractError("发现无迁移收据的部分核心 schema，拒绝猜测并继续")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            ensure_core_schema(conn)
            if _validate_meta(conn, spec):
                applied = False
            else:
                conn.execute(
                    "INSERT INTO core_schema_meta(singleton,schema_name,schema_version,"
                    "migration_id,source_revision,target_revision,candidate_id,applied_at) "
                    "VALUES(1,?,?,?,?,?,?,?)",
                    (
                        CORE_SCHEMA_NAME,
                        spec.schema_version,
                        spec.migration_id,
                        spec.source_revision,
                        spec.target_revision,
                        spec.candidate_id,
                        _utc_now(),
                    ),
                )
                applied = True
            validate_core_schema(conn)
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if integrity != "ok":
            raise CoreContractError(f"SQLite 迁移后 integrity_check 未通过: {integrity}")
        return MigrationReceipt(
            schema_name=CORE_SCHEMA_NAME,
            schema_version=spec.schema_version,
            migration_id=spec.migration_id,
            source_revision=spec.source_revision,
            target_revision=spec.target_revision,
            candidate_id=spec.candidate_id,
            applied=applied,
        )
    finally:
        conn.close()


def core_schema_inventory(conn: sqlite3.Connection) -> dict[str, tuple[str, ...]]:
    """给 D0 inventory 使用的核心 schema 清单。"""

    return validate_core_schema(conn)
