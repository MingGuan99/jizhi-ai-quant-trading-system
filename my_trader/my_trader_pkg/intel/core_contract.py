"""A 股投研平台核心运行合同与 SQLite 账本。

本模块只承载核心平台的最小持久化合同：任务/来源注册、运行尝试、产物和
运行事件。业务域继续使用 :mod:`my_trader_pkg.intel.store` 的既有表；本模块
不为任何后置域提供 fallback，也不读取旧 schema。迁移必须带完整的源/目标
revision、migration_id 和 candidate_id，缺一项即拒绝启动。

迁移策略是一把切换：数据库没有核心 schema 时创建目标表；已有目标 schema
且迁移元数据完全一致时幂等返回；任何版本、候选或 revision 不一致都 fail
closed，避免把不同交付候选混在同一本账中。

schema/迁移实现（DDL、迁移元数据与 schema 校验）已拆至
:mod:`my_trader_pkg.intel.core_schema`，本模块保留账本读写与运行合同入口；
质量收据原子桥由 :mod:`my_trader_pkg.intel.core_quality` 提供。
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterator

from my_trader_pkg.intel.core_quality import CoreQualityLedgerMixin
from my_trader_pkg.intel.core_runtime_import_contract import (
    RuntimeRunImportError,
    RuntimeRunImportIdentity,
    validate_finished_runtime_receipt,
    validate_runtime_task_definition,
)
from my_trader_pkg.intel.core_schema import (
    ARTIFACT_STATES,
    CORE_MIGRATION_ID,
    CORE_SCHEMA_NAME,
    CORE_SCHEMA_VERSION,
    DEFAULT_QUERY_LIMIT,
    MAX_LINEAGE_DEPTH,
    MAX_LINEAGE_NODES,
    MAX_OFFSET,
    MAX_QUERY_LIMIT,
    TERMINAL_RUN_STATUSES,
    CoreContractError,
    CoreMigrationSpec,
    MigrationReceipt,
    _CORE_REQUIRED_COLUMNS,
    _CORE_SCHEMA,
    _CORE_TABLES,
    _CORE_TABLE_INFO_QUERIES,
    _connect,
    _table_names,
    _utc_now,
    _validate_meta,
    core_schema_inventory,
    ensure_core_schema,
    migrate_core_database,
    validate_core_schema,
)


def _required(value: str, field: str) -> str:
    if not isinstance(value, str):
        raise CoreContractError(f"{field} 必须是字符串")
    text = value.strip()
    if not text:
        raise CoreContractError(f"{field} 不能为空")
    return text


def _json_object(value: Mapping[str, Any] | None, field: str) -> str:
    payload = {} if value is None else dict(value)
    try:
        return json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError) as exc:
        raise CoreContractError(f"{field} 必须是可序列化 JSON 对象") from exc


def _json_ids(values: list[str] | tuple[str, ...] | None, field: str) -> str:
    ids = [] if values is None else list(values)
    if any(not isinstance(item, str) or not item.strip() for item in ids):
        raise CoreContractError(f"{field} 必须只包含非空字符串 ID")
    return json.dumps(ids, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _bounded_page(*, limit: int | None, offset: int, cursor: int | str | None) -> tuple[int, int]:
    """校验只读分页参数，默认有界且拒绝不确定输入。"""

    page_limit = DEFAULT_QUERY_LIMIT if limit is None else limit
    if isinstance(page_limit, bool) or not isinstance(page_limit, int):
        raise CoreContractError("limit 必须为整数")
    if page_limit < 1 or page_limit > MAX_QUERY_LIMIT:
        raise CoreContractError(f"limit 必须在 1..{MAX_QUERY_LIMIT} 范围内")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise CoreContractError("offset 必须为非负整数")
    if offset > MAX_OFFSET:
        raise CoreContractError(f"offset 必须在 0..{MAX_OFFSET} 范围内")
    if cursor is not None:
        if offset:
            raise CoreContractError("cursor 与 offset 不能同时使用")
        if isinstance(cursor, bool) or not isinstance(cursor, (int, str)):
            raise CoreContractError("cursor 必须是非负整数偏移")
        if isinstance(cursor, str) and not cursor.strip().isdigit():
            raise CoreContractError("cursor 必须是非负整数偏移")
        try:
            cursor_offset = int(cursor)
        except (OverflowError, TypeError, ValueError) as exc:
            raise CoreContractError("cursor 必须是非负整数偏移") from exc
        if cursor_offset < 0:
            raise CoreContractError("cursor 必须是非负整数偏移")
        if cursor_offset > MAX_OFFSET:
            raise CoreContractError(f"cursor 必须在 0..{MAX_OFFSET} 范围内")
        offset = cursor_offset
    return page_limit, offset


@dataclass(frozen=True)
class RunRecord:
    run_id: str
    task_id: str
    batch_id: str
    attempt_no: int
    status: str
    quality_state: str


class CoreLedger(CoreQualityLedgerMixin):
    """核心运行账本的单连接 writer/reader。"""

    def __init__(self, conn: sqlite3.Connection, spec: CoreMigrationSpec) -> None:
        spec.validate()
        self._spec = spec
        self._conn = conn
        self._conn.row_factory = sqlite3.Row
        if not _validate_meta(self._conn, spec):
            raise CoreContractError("CoreLedger 必须绑定已完成迁移的 schema 收据")
        validate_core_schema(self._conn)

    @classmethod
    def open(cls, path: Path | str, spec: CoreMigrationSpec) -> CoreLedger:
        migrate_core_database(path, spec)
        return cls(_connect(path), spec)

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> CoreLedger:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def _record_event(
        self, run_id: str, event_type: str, status: str, detail: Mapping[str, Any] | None = None
    ) -> None:
        self._conn.execute(
            "INSERT INTO platform_run_events(run_id,event_type,occurred_at,status,detail_json) "
            "VALUES(?,?,?,?,?)",
            (run_id, event_type, _utc_now(), status, _json_object(detail, "detail")),
        )

    def _require_active_task(self, task_id: str) -> None:
        row = self._conn.execute(
            "SELECT status FROM platform_tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        if row is None or row[0] != "active":
            raise CoreContractError(f"task_id 未注册或已退役: {task_id}")

    def _validate_parent_run(
        self,
        *,
        parent_run_id: str,
        child_run_id: str,
        batch_id: str,
        source_revision: str,
        candidate_id: str,
    ) -> None:
        """校验父运行存在、同一批次 scope 且祖先链无环。

        batch_id/source_revision/candidate_id 沿父链必须一致；task_id 标识批内
        节点（父=编排伞任务、子=阶段任务），父子允许不同，不参与一致性比较。
        """

        seen: set[str] = set()
        current = parent_run_id
        depth = 0
        while current is not None:
            if current == child_run_id or current in seen:
                raise CoreContractError(f"parent_run_id 形成环: {parent_run_id}")
            depth += 1
            if depth > MAX_LINEAGE_DEPTH:
                raise CoreContractError(f"parent_run_id 血缘深度超出上限: {MAX_LINEAGE_DEPTH}")
            if len(seen) >= MAX_LINEAGE_NODES:
                raise CoreContractError(f"parent_run_id 血缘节点数超出上限: {MAX_LINEAGE_NODES}")
            seen.add(current)
            row = self._conn.execute(
                "SELECT batch_id,parent_run_id,source_revision,candidate_id "
                "FROM platform_runs WHERE run_id=?",
                (current,),
            ).fetchone()
            if row is None:
                raise CoreContractError(f"parent_run_id 不存在: {current}")
            scope = (row["batch_id"], row["source_revision"], row["candidate_id"])
            expected = (batch_id, source_revision, candidate_id)
            if scope != expected:
                raise CoreContractError("父运行与子运行 scope/revision/candidate 不一致")
            current = row["parent_run_id"]

    def _validate_lineage_parents(
        self,
        *,
        run_id: str,
        artifact_id: str,
        lineage_parent_ids: list[str] | tuple[str, ...] | None,
    ) -> None:
        """校验父 artifact/run 存在、批次 scope 一致，并拒绝可达环。

        batch_id/source_revision/candidate_id 必须与当前运行一致；task_id 标识
        批内节点，跨阶段血缘允许两侧属于不同 task 的 run，不参与一致性比较。
        """

        parent_ids = [] if lineage_parent_ids is None else list(lineage_parent_ids)
        if any(not isinstance(item, str) or not item.strip() for item in parent_ids):
            raise CoreContractError("lineage_parent_ids 必须只包含非空字符串 ID")
        if len(set(parent_ids)) != len(parent_ids):
            raise CoreContractError("lineage_parent_ids 不得重复")
        child_run = self._conn.execute(
            "SELECT batch_id,source_revision,candidate_id FROM platform_runs WHERE run_id=?",
            (run_id,),
        ).fetchone()
        if child_run is None:
            raise CoreContractError(f"run_id 不存在: {run_id}")
        expected = tuple(child_run)
        visiting: set[str] = set()
        visited: set[str] = set()
        nodes_seen = 0
        stack: list[tuple[str, int, bool]] = [
            (parent_id, 1, True) for parent_id in reversed(parent_ids)
        ]
        while stack:
            node_id, depth, entering = stack.pop()
            if not entering:
                visiting.remove(node_id)
                continue
            if node_id in (artifact_id, run_id):
                raise CoreContractError(f"lineage_parent_ids 形成环: {node_id}")
            if node_id in visiting:
                raise CoreContractError(f"lineage_parent_ids 形成环: {node_id}")
            if depth > MAX_LINEAGE_DEPTH:
                raise CoreContractError(f"lineage_parent_ids 血缘深度超出上限: {MAX_LINEAGE_DEPTH}")
            if node_id in visited:
                continue
            nodes_seen += 1
            if nodes_seen > MAX_LINEAGE_NODES:
                raise CoreContractError(
                    f"lineage_parent_ids 血缘节点数超出上限: {MAX_LINEAGE_NODES}"
                )
            artifact = self._conn.execute(
                "SELECT artifact_id,run_id,lineage_parent_ids FROM platform_artifacts WHERE artifact_id=?",
                (node_id,),
            ).fetchone()
            if artifact is not None:
                parent_run = self._conn.execute(
                    "SELECT batch_id,source_revision,candidate_id FROM platform_runs WHERE run_id=?",
                    (artifact["run_id"],),
                ).fetchone()
                if parent_run is None:
                    raise CoreContractError(f"父 artifact 的 run_id 不存在: {artifact['run_id']}")
                if tuple(parent_run) != expected:
                    raise CoreContractError(
                        "父 artifact 与当前运行 scope/revision/candidate 不一致"
                    )
                try:
                    parents = json.loads(artifact["lineage_parent_ids"])
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise CoreContractError(f"父 artifact 血缘字段无效: {node_id}") from exc
                if not isinstance(parents, list):
                    raise CoreContractError(f"父 artifact 血缘字段必须为数组: {node_id}")
                visited.add(node_id)
                visiting.add(node_id)
                stack.append((node_id, depth, False))
                for parent in reversed(parents):
                    if not isinstance(parent, str) or not parent.strip():
                        raise CoreContractError(f"父 artifact 血缘 ID 无效: {node_id}")
                    stack.append((parent, depth + 1, True))
                continue
            parent_run = self._conn.execute(
                "SELECT batch_id,parent_run_id,source_revision,candidate_id "
                "FROM platform_runs WHERE run_id=?",
                (node_id,),
            ).fetchone()
            if parent_run is None:
                raise CoreContractError(f"lineage parent artifact/run 不存在: {node_id}")
            if (
                parent_run["batch_id"],
                parent_run["source_revision"],
                parent_run["candidate_id"],
            ) != expected:
                raise CoreContractError("父运行与当前运行 scope/revision/candidate 不一致")
            visited.add(node_id)
            visiting.add(node_id)
            stack.append((node_id, depth, False))
            ancestor = parent_run["parent_run_id"]
            if ancestor is not None:
                stack.append((ancestor, depth + 1, True))

    def register_task(
        self,
        *,
        task_id: str,
        task_name: str,
        execution_class: str,
        config_hash: str,
        source_revision: str,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        """注册核心任务；同一 task_id 的合同变更必须显式退役后再注册新 ID。"""

        values = {
            "task_id": task_id,
            "task_name": task_name,
            "config_hash": config_hash,
            "source_revision": source_revision,
        }
        for field, value in values.items():
            _required(value, field)
        if source_revision != self._spec.source_revision:
            raise CoreContractError("任务 source_revision 必须与已迁移 schema 一致")
        if execution_class not in {"resident", "finite"}:
            raise CoreContractError(f"非法 execution_class: {execution_class}")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            existing = self._conn.execute(
                "SELECT task_name,execution_class,status,config_hash,source_revision "
                "FROM platform_tasks WHERE task_id=?",
                (task_id,),
            ).fetchone()
            expected = (task_name, execution_class, "active", config_hash, source_revision)
            if existing is not None:
                if tuple(existing) != expected:
                    raise CoreContractError(f"task_id 已登记但合同不一致: {task_id}")
                return
            self._conn.execute(
                "INSERT INTO platform_tasks(task_id,task_name,execution_class,status,config_hash,"
                "source_revision,registered_at,metadata_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    task_id,
                    task_name,
                    execution_class,
                    "active",
                    config_hash,
                    source_revision,
                    _utc_now(),
                    _json_object(metadata, "metadata"),
                ),
            )

    def register_source(
        self,
        *,
        source_id: str,
        source_name: str,
        config_hash: str,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        """注册来源；配置指纹不一致时拒绝静默覆盖。"""

        for field, value in {
            "source_id": source_id,
            "source_name": source_name,
            "config_hash": config_hash,
        }.items():
            _required(value, field)
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            existing = self._conn.execute(
                "SELECT source_name,status,config_hash FROM platform_sources WHERE source_id=?",
                (source_id,),
            ).fetchone()
            expected = (source_name, "active", config_hash)
            if existing is not None:
                if tuple(existing) != expected:
                    raise CoreContractError(f"source_id 已登记但合同不一致: {source_id}")
                return
            self._conn.execute(
                "INSERT INTO platform_sources(source_id,source_name,status,config_hash,registered_at,metadata_json) "
                "VALUES(?,?,?,?,?,?)",
                (
                    source_id,
                    source_name,
                    "active",
                    config_hash,
                    _utc_now(),
                    _json_object(metadata, "metadata"),
                ),
            )

    def retire_task(self, task_id: str) -> None:
        task = _required(task_id, "task_id")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            row = self._conn.execute(
                "SELECT status FROM platform_tasks WHERE task_id=?", (task,)
            ).fetchone()
            if row is None:
                raise CoreContractError(f"task_id 不存在: {task}")
            self._conn.execute(
                "UPDATE platform_tasks SET status='retired', retired_at=? WHERE task_id=?",
                (_utc_now(), task),
            )

    def import_finished_runtime_run(
        self,
        *,
        receipt_bytes: bytes,
        receipt_sha256: str,
        receipt_locator: str,
        identity: RuntimeRunImportIdentity,
        hash_scope: Mapping[str, Any],
        task_name: str,
    ) -> RunRecord:
        """保真导入当前正式协议的已闭有限业务运行，不触发业务或补造产物。

        摘要针对原字节；profile/registry 是调用方核实的外部配对资料，须在任务
        runtime_import_identity 表达任务定义来源，运行来源独立保留。定义只随更高
        epoch 前进；晚到旧代只追加事实。身份核对和写入共用 BEGIN IMMEDIATE。
        """
        try:
            parsed = validate_finished_runtime_receipt(
                receipt_bytes=receipt_bytes,
                receipt_sha256=receipt_sha256,
                receipt_locator=receipt_locator,
                identity=identity,
                hash_scope=hash_scope,
                imported_at=datetime.now(UTC),
            )
        except RuntimeRunImportError as exc:
            raise CoreContractError(str(exc)) from exc
        receipt, import_contract = parsed.receipt, parsed.import_contract
        pairing = import_contract["execution_origin"]
        status, batch = parsed.status, parsed.batch_id
        name = _required(task_name, "task_name")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            existing = self._conn.execute(
                "SELECT * FROM platform_runs WHERE run_id=?",
                (identity.run_id,),
            ).fetchone()
            if existing is not None:
                previous = json.loads(existing["metadata_json"]).get("runtime_import", {})
                if any(previous.get(key) != value for key, value in import_contract.items()):
                    raise CoreContractError("同 run_id 已有不同摘要或导入身份")
                columns = ("run_id", "task_id", "batch_id", "attempt_no", "status", "quality_state")
                return RunRecord(*(existing[column] for column in columns))
            self._register_imported_task(identity, name, pairing)
            definition = self._conn.execute(
                "SELECT metadata_json FROM platform_tasks WHERE task_id=?", (identity.task_id,)
            ).fetchone()[0]
            parsed.metadata["task_definition_origin"] = json.loads(definition)[
                "runtime_import_identity"
            ]
            metadata = _json_object({"runtime_import": parsed.metadata}, "runtime_import")
            attempt = self._conn.execute(
                "SELECT COALESCE(MAX(attempt_no),0)+1 FROM platform_runs WHERE task_id=? AND batch_id=?",
                (identity.task_id, batch),
            ).fetchone()[0]
            values = (
                identity.run_id,
                identity.task_id,
                batch,
                attempt,
                status,
                identity.code_sha,
                identity.release_id,
                receipt["started_at"],
                receipt["finished_at"],
                "unknown",
                identity.group,
                metadata,
            )
            self._conn.execute(
                "INSERT INTO platform_runs(run_id,task_id,batch_id,attempt_no,status,source_revision,"
                "candidate_id,started_at,completed_at,quality_state,resource_group,metadata_json) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                values,
            )
            self._conn.execute(
                "INSERT INTO platform_run_events(run_id,event_type,occurred_at,status,detail_json) "
                "VALUES(?,?,?,?,?)",
                (
                    identity.run_id,
                    "runtime_run_imported",
                    receipt["finished_at"],
                    status,
                    _json_object(import_contract, "import_contract"),
                ),
            )
        return RunRecord(identity.run_id, identity.task_id, batch, attempt, status, "unknown")

    def _register_imported_task(
        self, identity: RuntimeRunImportIdentity, name: str, pairing: dict[str, Any]
    ) -> None:
        """在同一 writer 事务维护单调任务定义，不让旧代覆盖当前定义。"""
        task = self._conn.execute(
            "SELECT execution_class,status,metadata_json,config_hash,source_revision FROM platform_tasks WHERE task_id=?",
            (identity.task_id,),
        ).fetchone()
        metadata = {"runtime_import_identity": pairing}
        if task is not None:
            try:
                epoch, current_metadata = validate_runtime_task_definition(dict(task), identity)
            except RuntimeRunImportError as exc:
                raise CoreContractError(str(exc)) from exc
            if identity.epoch <= epoch:
                return
            if task["status"] != "active":
                raise CoreContractError("较新任务定义不能复活已退役任务")
            current_metadata["runtime_import_identity"] = pairing
            self._conn.execute(
                "UPDATE platform_tasks SET task_name=?,config_hash=?,source_revision=?,metadata_json=? "
                "WHERE task_id=?",
                (
                    name,
                    identity.task_config_hash,
                    identity.code_sha,
                    _json_object(current_metadata, "metadata"),
                    identity.task_id,
                ),
            )
            return
        self._conn.execute(
            "INSERT INTO platform_tasks(task_id,task_name,execution_class,status,config_hash,"
            "source_revision,registered_at,metadata_json) VALUES(?,?,'finite','active',?,?,?,?)",
            (
                identity.task_id,
                name,
                identity.task_config_hash,
                identity.code_sha,
                _utc_now(),
                _json_object(metadata, "metadata"),
            ),
        )

    def start_run(
        self,
        *,
        task_id: str,
        batch_id: str,
        source_revision: str,
        candidate_id: str,
        attempt_no: int = 1,
        run_id: str | None = None,
        parent_run_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        queued: bool = False,
    ) -> RunRecord:
        task = _required(task_id, "task_id")
        batch = _required(batch_id, "batch_id")
        revision = _required(source_revision, "source_revision")
        candidate = _required(candidate_id, "candidate_id")
        if revision != self._spec.source_revision or candidate != self._spec.candidate_id:
            raise CoreContractError("运行合同 revision/candidate_id 必须与已迁移 schema 一致")
        if isinstance(attempt_no, bool) or not isinstance(attempt_no, int) or attempt_no < 1:
            raise CoreContractError("attempt_no 必须为正整数")
        rid = _required(run_id, "run_id") if run_id is not None else f"run-{uuid.uuid4().hex}"
        parent = None if parent_run_id is None else _required(parent_run_id, "parent_run_id")
        status = "queued" if queued else "running"
        now = _utc_now()
        started_at = None if queued else now
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            self._require_active_task(task)
            if parent is not None:
                self._validate_parent_run(
                    parent_run_id=parent,
                    child_run_id=rid,
                    batch_id=batch,
                    source_revision=revision,
                    candidate_id=candidate,
                )
            self._conn.execute(
                "INSERT INTO platform_runs(run_id,task_id,batch_id,parent_run_id,attempt_no,status,"
                "source_revision,candidate_id,started_at,heartbeat_at,quality_state,metadata_json) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    rid,
                    task,
                    batch,
                    parent,
                    attempt_no,
                    status,
                    revision,
                    candidate,
                    started_at,
                    None if queued else now,
                    "unknown",
                    _json_object(metadata, "metadata"),
                ),
            )
            self._record_event(rid, "run_queued" if queued else "run_started", status)
        return RunRecord(rid, task, batch, attempt_no, status, "unknown")

    def mark_running(self, run_id: str) -> None:
        rid = _required(run_id, "run_id")
        now = _utc_now()
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            row = self._conn.execute(
                "SELECT status FROM platform_runs WHERE run_id=?", (rid,)
            ).fetchone()
            if row is None:
                raise CoreContractError(f"run_id 不存在: {rid}")
            if row[0] != "queued":
                raise CoreContractError(f"只能将 queued 运行置为 running: {rid}")
            self._conn.execute(
                "UPDATE platform_runs SET status='running', started_at=?, heartbeat_at=? WHERE run_id=?",
                (now, now, rid),
            )
            self._record_event(rid, "run_started", "running")

    def heartbeat(self, run_id: str) -> None:
        rid = _required(run_id, "run_id")
        with self._conn:
            row = self._conn.execute(
                "SELECT status FROM platform_runs WHERE run_id=?", (rid,)
            ).fetchone()
            if row is None:
                raise CoreContractError(f"run_id 不存在: {rid}")
            if row[0] != "running":
                raise CoreContractError(f"只有 running 运行允许 heartbeat: {rid}")
            self._conn.execute(
                "UPDATE platform_runs SET heartbeat_at=? WHERE run_id=?", (_utc_now(), rid)
            )

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        quality_state: str,
        error_code: str = "",
        error_message: str = "",
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        rid = _required(run_id, "run_id")
        if status not in TERMINAL_RUN_STATUSES:
            raise CoreContractError(f"非法终态: {status}")
        if quality_state not in {"valid", "degraded", "unknown", "rejected"}:
            raise CoreContractError(f"非法质量状态: {quality_state}")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            row = self._conn.execute(
                "SELECT status FROM platform_runs WHERE run_id=?", (rid,)
            ).fetchone()
            if row is None:
                raise CoreContractError(f"run_id 不存在: {rid}")
            if row[0] in TERMINAL_RUN_STATUSES:
                raise CoreContractError(f"运行终态不可覆盖: {rid}")
            if row[0] != "running":
                raise CoreContractError(f"只有 running 运行允许结束: {rid}")
            self._conn.execute(
                "UPDATE platform_runs SET status=?, quality_state=?, completed_at=?, heartbeat_at=?, "
                "error_code=?, error_message=? WHERE run_id=?",
                (status, quality_state, _utc_now(), _utc_now(), error_code, error_message, rid),
            )
            self._record_event(rid, "run_finished", status, detail)

    def record_artifact(
        self,
        *,
        run_id: str,
        artifact_kind: str,
        locator: str,
        content_hash: str,
        schema_version: str,
        parser_version: str,
        quality_state: str,
        published_at: str,
        ingested_at: str,
        biz_date: str,
        available_at: str,
        lineage_parent_ids: list[str] | tuple[str, ...] | None = None,
        artifact_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> str:
        rid = _required(run_id, "run_id")
        aid = (
            _required(artifact_id, "artifact_id")
            if artifact_id is not None
            else f"art-{uuid.uuid4().hex}"
        )
        fields = {
            "artifact_kind": artifact_kind,
            "locator": locator,
            "content_hash": content_hash,
            "schema_version": schema_version,
            "parser_version": parser_version,
            "published_at": published_at,
            "ingested_at": ingested_at,
            "biz_date": biz_date,
            "available_at": available_at,
        }
        for name, value in fields.items():
            _required(value, name)
        if quality_state not in ARTIFACT_STATES:
            raise CoreContractError(f"非法产物质量状态: {quality_state}")
        with self._conn:
            run = self._conn.execute(
                "SELECT status FROM platform_runs WHERE run_id=?", (rid,)
            ).fetchone()
            if run is None:
                raise CoreContractError(f"run_id 不存在: {rid}")
            if run[0] != "running":
                raise CoreContractError(f"只有 running 运行允许发布产物: {rid}")
            self._validate_lineage_parents(
                run_id=rid,
                artifact_id=aid,
                lineage_parent_ids=lineage_parent_ids,
            )
            self._conn.execute(
                "INSERT INTO platform_artifacts(artifact_id,run_id,artifact_kind,locator,content_hash,"
                "schema_version,parser_version,quality_state,published_at,ingested_at,biz_date,available_at,"
                "lineage_parent_ids,metadata_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    aid,
                    rid,
                    artifact_kind,
                    locator,
                    content_hash,
                    schema_version,
                    parser_version,
                    quality_state,
                    published_at,
                    ingested_at,
                    biz_date,
                    available_at,
                    _json_ids(lineage_parent_ids, "lineage_parent_ids"),
                    _json_object(metadata, "metadata"),
                ),
            )
            self._record_event(rid, "artifact_published", quality_state, {"artifact_id": aid})
        return aid

    def run(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM platform_runs WHERE run_id=?", (_required(run_id, "run_id"),)
        ).fetchone()
        return dict(row) if row else None

    def artifacts(
        self,
        run_id: str,
        *,
        limit: int = DEFAULT_QUERY_LIMIT,
        offset: int = 0,
        cursor: int | str | None = None,
    ) -> list[dict[str, Any]]:
        page_limit, page_offset = _bounded_page(limit=limit, offset=offset, cursor=cursor)
        rows = self._conn.execute(
            "SELECT * FROM platform_artifacts WHERE run_id=? ORDER BY artifact_id LIMIT ? OFFSET ?",
            (_required(run_id, "run_id"), page_limit, page_offset),
        ).fetchall()
        return [dict(row) for row in rows]

    def events(
        self,
        run_id: str,
        *,
        limit: int = DEFAULT_QUERY_LIMIT,
        offset: int = 0,
        cursor: int | str | None = None,
    ) -> list[dict[str, Any]]:
        page_limit, page_offset = _bounded_page(limit=limit, offset=offset, cursor=cursor)
        rows = self._conn.execute(
            "SELECT * FROM platform_run_events WHERE run_id=? ORDER BY event_id LIMIT ? OFFSET ?",
            (_required(run_id, "run_id"), page_limit, page_offset),
        ).fetchall()
        return [dict(row) for row in rows]


__all__ = [
    "ARTIFACT_STATES",
    "CORE_MIGRATION_ID",
    "CORE_SCHEMA_NAME",
    "CORE_SCHEMA_VERSION",
    "DEFAULT_QUERY_LIMIT",
    "MAX_LINEAGE_DEPTH",
    "MAX_LINEAGE_NODES",
    "MAX_OFFSET",
    "MAX_QUERY_LIMIT",
    "CoreContractError",
    "CoreLedger",
    "CoreMigrationSpec",
    "MigrationReceipt",
    "RunRecord",
    "core_schema_inventory",
    "ensure_core_schema",
    "migrate_core_database",
    "validate_core_schema",
]
