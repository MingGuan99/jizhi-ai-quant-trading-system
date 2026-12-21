"""G4 撤单重挂耐久协调器的支撑层（SPEC §7.2 / §7.4）。

本模块承载：状态/发送窗口枚举与允许迁移表、只读视图、异常、SQLite schema、
连接与 CAS 原语、查询方法、发送窗口 CAS、UNKNOWN/冻结。主协调器
``cancel_replace.CancelReplaceCoordinator`` 继承 ``_StorageMixin`` 并补齐业务状态机、
谱系预算、R03 与跨重启恢复。

拆分原因：单文件超过 1000 行会顶破 ``python_large_files`` 棘轮（新大文件零豁免）。
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

from my_trader_pkg.engine.persistence import get_pool, make_connection_pool

logger = logging.getLogger(__name__)


from .cancel_replace_schema import (
    _ALLOWED_TRANSITIONS,
    _ATTEMPT_TRANSITIONS,
    _CLEAR_UNKNOWN_EVIDENCE_KEYS,
    _OP_SELECT,
    _P,
    _SCHEMA_STATEMENTS,
    _SCHEMA_VERSION,
    _TERMINAL_SQL,
    TERMINAL_OPERATION_STATES,
    UNCERTAIN_LEAF_STATES,
    UNCERTAIN_SEND_STATES,
    AttemptView,
    BudgetStatus,
    BudgetView,
    CancelAttemptView,
    CancelSdkReturnView,
    DeliveryLedgerUnavailable,
    FreezeScopeView,
    OldTerminalStatus,
    OperationConflict,
    OperationNotFound,
    OperationState,
    OperationView,
    RecoverableView,
    SendWindowState,
    _DeliveryLedger,
)


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _state_value(value: object) -> str:
    if isinstance(value, StrEnum):
        return value.value
    return str(value)


def _require_positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} 必须是正整数，收到 {value!r}")
    return value


def _require_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} 必须是整数，收到 {value!r}")
    return value


# ---------------------------------------------------------------------------
# 主协调器
# ---------------------------------------------------------------------------


class _StorageMixin:
    """连接/事务/CAS/查询/发送窗口/UNKNOWN 冻结的存储层。"""

    # 具体协调器（cancel_replace.CancelReplaceCoordinator）提供的 CAS/账本原语；
    # 这里只做类型声明，避免 mixin 与类体实现循环耦合。真实实现永远由子类覆盖，
    # 故占位实现直接抛错（绝不产生静默 None 返回）。
    def _attempt_cas(self, *args: Any, **kwargs: Any) -> bool:
        raise NotImplementedError

    def _op_cas(self, *args: Any, **kwargs: Any) -> bool:
        raise NotImplementedError

    def _ledger(self) -> Any:
        raise NotImplementedError

    def __init__(
        self,
        delivery_ledger: _DeliveryLedger | None = None,
        *,
        lot_size: int = 1,
        db_path: str | Path | None = None,
    ) -> None:
        """``delivery_ledger`` 缺省惰性装配 G2 ``ExecutionDeliveryRepo``。

        ``lot_size`` 为合法交易单位（缺省 1 股；A 股买入场景由调用方传 100）。
        ``db_path`` 仅供测试/独立组件使用，缺省走全局 ``get_pool()``（``MT_STATE_DB``）。
        """
        if isinstance(lot_size, bool) or not isinstance(lot_size, int) or lot_size <= 0:
            raise ValueError(f"lot_size 必须是正整数，收到 {lot_size!r}")
        self._delivery_ledger = delivery_ledger
        self._lot_size = lot_size
        self._closed = False
        self._schema_lock = threading.Lock()
        self._owned_pool = None
        # 会话 generation：重启恢复会推进它；旧会话的写 CAS 因 < 库内 generation 被拒绝。
        self._session_generation = _now_ms()
        if db_path is not None:
            self._owned_pool = make_connection_pool(Path(db_path))
        self._ensure_schema()

    # -- 基础设施 ---------------------------------------------------------

    def _pool(self) -> Any:
        if self._owned_pool is not None:
            return self._owned_pool
        return get_pool()

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        if self._closed:
            raise RuntimeError("协调器已 close()，不能再访问数据库")
        pool = self._pool()
        conn = pool.get()
        try:
            yield conn
        finally:
            pool.release()

    @contextmanager
    def _atomic(self) -> Iterator[sqlite3.Connection]:
        """写事务：``BEGIN IMMEDIATE`` 串行化同进程写者，异常必回滚。"""
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise

    def _ensure_schema(self) -> None:
        with self._schema_lock:
            with self._connection() as conn:
                for statement in _SCHEMA_STATEMENTS:
                    conn.execute(statement)
                conn.execute(
                    f"INSERT OR IGNORE INTO {_P}meta (key, value) VALUES ('schema_version', ?)",
                    (str(_SCHEMA_VERSION),),
                )
                row = conn.execute(  # nosemgrep: trader-invariant.sql-fstring-execute
                    f"SELECT value FROM {_P}meta WHERE key = 'schema_version'"  # nosec B608
                ).fetchone()
            version = int(row["value"]) if row is not None else _SCHEMA_VERSION
            if version > _SCHEMA_VERSION:
                raise RuntimeError(
                    f"cancel_replace schema_version={version} 高于本端代码 "
                    f"{_SCHEMA_VERSION}，拒绝以旧代码打开更高版本库"
                )
            if version < _SCHEMA_VERSION:
                self._migrate_schema(from_version=version)

    def _migrate_schema(self, *, from_version: int) -> None:
        """低版本库无损迁移（事务内重建，崩溃安全；只升不降）。

        v1→v2：freeze 主键扩入 operation_id。旧表改名后按 v2 结构重建并全量拷贝
        冻结行——冻结是 UNKNOWN 场景的资金防线，迁移绝不丢行、绝不静默解冻。
        表名/结构为纯字面量（模块前缀常量的固定展开，非用户输入），值经参数绑定。
        """
        if from_version < 1 or from_version >= _SCHEMA_VERSION:
            return
        with self._atomic() as conn:
            conn.execute(
                "ALTER TABLE cancel_replace_freeze RENAME TO cancel_replace_freeze_v1_migrating"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS cancel_replace_freeze ("
                "account_id TEXT NOT NULL, "
                "instrument_id TEXT NOT NULL, "
                "operation_id TEXT NOT NULL DEFAULT '', "
                "reason TEXT NOT NULL DEFAULT '', "
                "created_ms INTEGER NOT NULL, "
                "PRIMARY KEY (account_id, instrument_id, operation_id))"
            )
            conn.execute(
                "INSERT INTO cancel_replace_freeze "
                "(account_id, instrument_id, operation_id, reason, created_ms) "
                "SELECT account_id, instrument_id, operation_id, reason, created_ms "
                "FROM cancel_replace_freeze_v1_migrating"
            )
            conn.execute("DROP TABLE cancel_replace_freeze_v1_migrating")
            conn.execute(
                "UPDATE cancel_replace_meta SET value = ? WHERE key = 'schema_version'",
                (str(_SCHEMA_VERSION),),
            )
        logger.warning(
            "[G4] cancel_replace schema v%s→v%s 迁移完成（freeze 主键扩入 operation_id，冻结行全量保留）",
            from_version,
            _SCHEMA_VERSION,
        )

    def close(self) -> None:
        """释放资源：仅关闭本实例私有连接池；全局池由 persistence 统一管理。"""
        if self._closed:
            return
        self._closed = True
        if self._owned_pool is not None:
            self._owned_pool.close_all()
            self._owned_pool = None

    # -- 行 -> 视图 -------------------------------------------------------

    @staticmethod
    def _op_view(row: sqlite3.Row) -> OperationView:
        return OperationView(
            operation_id=row["operation_id"],
            lineage_id=row["lineage_id"],
            account_id=row["account_id"],
            old_client_order_id=row["old_client_order_id"],
            old_broker_order_id=row["old_broker_order_id"],
            instrument_id=row["instrument_id"],
            target_total=row["target_total"],
            new_quantity=row["new_quantity"],
            params_hash=row["params_hash"],
            generation=row["generation"],
            epoch=row["epoch"],
            state=row["state"],
            version=row["version"],
            old_terminal_status=row["old_terminal_status"],
            old_cumulative_filled=row["old_cumulative_filled"],
            old_fills_confirmed=bool(row["old_fills_confirmed"]),
            last_attempt_id=row["last_attempt_id"],
            old_terminal_evidence=row["old_terminal_evidence"],
            frozen=bool(row["is_frozen"]),
        )

    @staticmethod
    def _attempt_view(row: sqlite3.Row) -> AttemptView:
        accepted = row["accepted"]
        return AttemptView(
            attempt_id=row["attempt_id"],
            operation_id=row["operation_id"],
            kind=row["kind"],
            state=row["state"],
            requested_quantity=row["requested_quantity"],
            request_payload=row["request_payload"],
            client_order_id=row["client_order_id"],
            seq=row["seq"],
            broker_order_id=row["broker_order_id"],
            accepted=None if accepted is None else bool(accepted),
            detail=row["detail"],
            version=row["version"],
        )

    @staticmethod
    def _cancel_attempt_view(row: sqlite3.Row) -> CancelAttemptView:
        return CancelAttemptView(
            attempt_id=row["attempt_id"],
            operation_id=row["operation_id"],
            request_payload=row["request_payload"],
            created_ms=row["created_ms"],
        )

    # -- 查询 -------------------------------------------------------------

    def operation(self, operation_id: str) -> OperationView | None:
        with self._connection() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
        return None if row is None else self._op_view(row)

    def attempt(self, attempt_id: str) -> AttemptView | None:
        with self._connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
        return None if row is None else self._attempt_view(row)

    def attempts_for(self, operation_id: str) -> list[AttemptView]:
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE operation_id = ? ORDER BY created_ms, rowid",  # nosec B608
                (operation_id,),
            ).fetchall()
        return [self._attempt_view(row) for row in rows]

    def cancel_attempt(self, attempt_id: str) -> CancelAttemptView | None:
        with self._connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_P}cancel_attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
        return None if row is None else self._cancel_attempt_view(row)

    def cancel_attempts_for(self, operation_id: str) -> list[CancelAttemptView]:
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM {_P}cancel_attempt WHERE operation_id = ? "  # nosec B608
                "ORDER BY created_ms, rowid",
                (operation_id,),
            ).fetchall()
        return [self._cancel_attempt_view(row) for row in rows]

    def cancel_sdk_return(self, attempt_id: str) -> CancelSdkReturnView | None:
        """查询撤单尝试的 SDK 返回映射（跨重启保留；无映射返回 None）。"""
        with self._connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_P}cancel_attempt_sdk WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
        if row is None:
            return None
        return CancelSdkReturnView(
            attempt_id=str(row["attempt_id"]),
            operation_id=str(row["operation_id"]),
            seq=str(row["seq"]),
            broker_order_id=str(row["broker_order_id"]),
            returned_ms=int(row["returned_ms"]),
        )

    def record_cancel_sdk_returned(
        self, attempt_id: str, *, seq: str = "", broker_order_id: str = ""
    ) -> bool:
        """耐久记录撤单尝试的 SDK 返回映射；两字段均空则视为无可追溯映射、返回 False。

        仅在该 ``attempt_id`` 已耐久登记为撤单尝试后写入；否则返回 False（不得为
        未登记尝试伪造映射）。重复调用幂等覆盖（同一 attempt 的映射以最新为准）。
        """
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id 必须是非空字符串")
        seq_text = "" if seq is None else str(seq)
        broker_text = "" if broker_order_id is None else str(broker_order_id)
        if not seq_text and not broker_text:
            return False
        with self._atomic() as conn:
            row = conn.execute(
                f"SELECT operation_id FROM {_P}cancel_attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if row is None:
                return False
            operation_id = str(row["operation_id"])
            conn.execute(
                f"INSERT INTO {_P}cancel_attempt_sdk "  # nosec B608
                "(attempt_id, operation_id, seq, broker_order_id, returned_ms) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(attempt_id) DO UPDATE SET "
                "seq = excluded.seq, broker_order_id = excluded.broker_order_id, "
                "returned_ms = excluded.returned_ms",
                (attempt_id, operation_id, seq_text, broker_text, _now_ms()),
            )
        return True

    def schema_snapshot(self) -> dict[str, Any]:
        with self._connection() as conn:
            row = conn.execute(  # nosemgrep: trader-invariant.sql-fstring-execute
                f"SELECT value FROM {_P}meta WHERE key = 'schema_version'"  # nosec B608
            ).fetchone()
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE ? ORDER BY name",
                (f"{_P}%",),
            ).fetchall()
        version = int(row["value"]) if row is not None else _SCHEMA_VERSION
        return {
            "schema_version": version,
            "tables": [str(row["name"]) for row in rows],
        }

    # -- 发送窗口 ---------------------------------------------------------

    def begin_send_attempt(
        self,
        operation_id: str,
        attempt_id: str,
        *,
        requested_quantity: int,
        request_payload: str = "",
        client_order_id: str = "",
    ) -> bool:
        """登记一次新单尝试（PREPARED）：ID/参数/预算先耐久，再允许取得发送许可。

        前置（P1-1）：操作必须已到 ``READY_TO_SUBMIT``（旧单真实终态 + 成交完整 +
        预算放行），且调用方必须提供已耐久的非空 ``client_order_id``；否则明确拒绝，
        不允许「撤单请求刚发出就下新单」。
        """
        _require_positive_int(requested_quantity, "requested_quantity")
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id 必须是非空字符串")
        if not isinstance(client_order_id, str) or not client_order_id.strip():
            raise ValueError("client_order_id 必须由调用方提供非空耐久 ID")
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                raise ValueError(f"操作不存在: {operation_id}")
            op = self._op_view(row)
            if op.state != OperationState.READY_TO_SUBMIT.value:
                raise ValueError(
                    f"操作 {operation_id} 当前状态 {op.state}，未到 READY_TO_SUBMIT，"
                    "旧单终态/成交/预算未确认前禁止登记新单尝试"
                )
            existing = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if existing is not None:
                view = self._attempt_view(existing)
                return (
                    view.operation_id == operation_id
                    and view.requested_quantity == requested_quantity
                    and view.request_payload == request_payload
                    and view.client_order_id == client_order_id
                )
            dup = conn.execute(
                f"SELECT attempt_id FROM {_P}attempt WHERE operation_id = ? "  # nosec B608
                "AND client_order_id = ? LIMIT 1",
                (operation_id, client_order_id),
            ).fetchone()
            if dup is not None:
                raise ValueError(
                    f"操作 {operation_id} 已存在 client_order_id={client_order_id} 的尝试"
                )
            now = _now_ms()
            conn.execute(
                f"INSERT INTO {_P}attempt ("  # nosec B608
                " attempt_id, operation_id, kind, state, version,"
                " requested_quantity, request_payload, client_order_id, seq,"
                " broker_order_id, accepted, detail, settled, generation,"
                " created_ms, updated_ms"
                ") VALUES (?, ?, 'SUBMIT', ?, 0, ?, ?, ?, '', '', NULL, '', 0, ?, ?, ?)",
                (
                    attempt_id,
                    operation_id,
                    SendWindowState.PREPARED.value,
                    requested_quantity,
                    request_payload,
                    client_order_id,
                    self._session_generation,
                    now,
                    now,
                ),
            )
            conn.execute(
                f"UPDATE {_P}operation SET last_attempt_id = ?, updated_ms = ? "  # nosec B608
                "WHERE operation_id = ?",
                (attempt_id, now, operation_id),
            )
            return True

    def authorize_handoff(self, attempt_id: str) -> bool:
        """CAS 取得「首次公共 submit 前」的交接许可；同一操作只允许一个尝试成功。

        取得 handoff 许可才把操作从 ``READY_TO_SUBMIT`` 推进到
        ``NEW_ATTEMPT_DURABLE``——网关在发送前仍看到 READY_TO_SUBMIT（P1-1）。
        R03 恢复路径在 ``prepare_recovery_attempt`` 已把操作推进到
        ``NEW_ATTEMPT_DURABLE``，此时只校验「该尝试就是最近耐久尝试」。
        并发多 worker 场景：操作 CAS 失败即视为交接失败（回滚尝试状态），
        绝不让第二个尝试同时取得发送许可（独立盲审 2026-10-27 P2）。
        """
        with self._atomic() as conn:
            row = conn.execute(
                f"SELECT operation_id FROM {_P}attempt WHERE attempt_id = ? AND state = ?",  # nosec B608
                (attempt_id, SendWindowState.PREPARED.value),
            ).fetchone()
            if row is None:
                return False
            op_row = conn.execute(
                f"{_OP_SELECT} WHERE o.operation_id = ?", (str(row["operation_id"]),)
            ).fetchone()
            if op_row is None:
                return False
            op = self._op_view(op_row)
            allowed_states = (
                OperationState.READY_TO_SUBMIT.value,
                OperationState.NEW_ATTEMPT_DURABLE.value,
            )
            if op.state not in allowed_states:
                return False
            if op.last_attempt_id != attempt_id:
                return False
            advanced = self._attempt_cas(
                conn,
                attempt_id,
                from_states=frozenset({SendWindowState.PREPARED.value}),
                to_state=SendWindowState.NT_HANDOFF_AUTHORIZED.value,
            )
            if not advanced:
                return False
            if op.state == OperationState.READY_TO_SUBMIT.value and not self._op_cas(
                conn,
                op.operation_id,
                from_states=frozenset({op.state}),
                to_state=OperationState.NEW_ATTEMPT_DURABLE.value,
            ):
                # 并发者已推进操作：回滚本尝试，确保只有一个 handoff 成功。
                self._attempt_cas(
                    conn,
                    attempt_id,
                    from_states=frozenset({SendWindowState.NT_HANDOFF_AUTHORIZED.value}),
                    to_state=SendWindowState.PREPARED.value,
                )
                return False
            return True

    def mark_send_started(self, attempt_id: str) -> bool:
        """CAS 取得「adapter 调 SDK 前」的发送许可；同一尝试只成功一次。"""
        with self._atomic() as conn:
            return self._attempt_cas(
                conn,
                attempt_id,
                from_states=frozenset({SendWindowState.NT_HANDOFF_AUTHORIZED.value}),
                to_state=SendWindowState.SDK_SEND_STARTED.value,
            )

    def _op_row_by_attempt(
        self, conn: sqlite3.Connection, attempt_row: sqlite3.Row
    ) -> sqlite3.Row | None:
        return conn.execute(
            f"{_OP_SELECT} WHERE o.operation_id = ?",
            (str(attempt_row["operation_id"]),),
        ).fetchone()

    def _confirmed_or_none(self, account_id: str, order_id: str) -> int | None:
        """账本已确认成交量；不可用/异常返回 None（调用方 fail-closed）。"""
        if not order_id:
            return None
        value: int | None = None
        try:
            value = self._ledger().confirmed_fill_quantity(account_id=account_id, order_id=order_id)
        except Exception as exc:
            logger.warning("[G4] 账本确认量不可用（fail-closed）: %s", exc)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return value

    def record_sdk_returned(
        self,
        attempt_id: str,
        *,
        seq: str = "",
        broker_order_id: str = "",
    ) -> bool:
        """记录 SDK 已返回（seq/柜台号落库；**仍不等于接受**）。

        回报可能先于 RPC 返回：若该尝试已进入 BROKER_RESULT_CONFIRMED，只补写
        seq/broker_order_id 映射并保持已确认状态，不把状态回退。
        """
        with self._atomic() as conn:
            row = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if row is None:
                return False
            view = self._attempt_view(row)
            if view.state == SendWindowState.SDK_SEND_STARTED.value:
                if not self._attempt_cas(
                    conn,
                    attempt_id,
                    from_states=frozenset({view.state}),
                    to_state=SendWindowState.SDK_RETURNED.value,
                    extra_set="seq = ?, broker_order_id = ?",
                    extra_params=(seq, broker_order_id),
                ):
                    return False
                self._mark_operation_requested(conn, row)
                return True
            if view.state in (
                SendWindowState.SDK_RETURNED.value,
                SendWindowState.BROKER_RESULT_CONFIRMED.value,
                SendWindowState.OUTCOME_UNKNOWN.value,
            ):
                if view.seq and seq and view.seq != seq:
                    return False
                if (
                    view.broker_order_id
                    and broker_order_id
                    and (view.broker_order_id != broker_order_id)
                ):
                    return False
                conn.execute(
                    f"UPDATE {_P}attempt SET seq = CASE WHEN seq = '' THEN ? ELSE seq END, "  # nosec B608
                    "broker_order_id = CASE WHEN broker_order_id = '' THEN ? "
                    "ELSE broker_order_id END, updated_ms = ? WHERE attempt_id = ?",
                    (seq, broker_order_id, _now_ms(), attempt_id),
                )
                if view.state == SendWindowState.SDK_RETURNED.value:
                    self._mark_operation_requested(conn, row)
                return True
            return False

    def _mark_operation_requested(self, conn: sqlite3.Connection, attempt_row: sqlite3.Row) -> None:
        """新单提交已发出：操作 NEW_ATTEMPT_DURABLE → NEW_REQUESTED（幂等）。"""
        op_row = self._op_row_by_attempt(conn, attempt_row)
        if op_row is None:
            return
        op = self._op_view(op_row)
        if op.state == OperationState.NEW_ATTEMPT_DURABLE.value:
            self._op_cas(
                conn,
                op.operation_id,
                from_states=frozenset({op.state}),
                to_state=OperationState.NEW_REQUESTED.value,
            )

    def confirm_broker_result(
        self,
        attempt_id: str,
        *,
        accepted: bool,
        detail: str = "",
    ) -> bool:
        """柜台回报/查询核对：接受 → BROKER_RESULT_CONFIRMED + NEW_ACCEPTED。

        拒绝必须走 :meth:`record_broker_rejected`（要求零成交证据）。
        """
        if not isinstance(accepted, bool):
            raise ValueError("accepted 必须是 bool")
        if not accepted:
            return self.record_broker_rejected(attempt_id, evidence=detail or "broker_rejected")
        from_states = frozenset(
            {
                SendWindowState.SDK_SEND_STARTED.value,
                SendWindowState.SDK_RETURNED.value,
                SendWindowState.OUTCOME_UNKNOWN.value,
            }
        )
        with self._atomic() as conn:
            if not self._attempt_cas(
                conn,
                attempt_id,
                from_states=from_states,
                to_state=SendWindowState.BROKER_RESULT_CONFIRMED.value,
                extra_set="accepted = ?",
                extra_params=(1,),
                detail=detail,
            ):
                return False
            row = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if row is not None:
                op_row = self._op_row_by_attempt(conn, row)
                if op_row is not None:
                    op = self._op_view(op_row)
                    if op.state in (
                        OperationState.NEW_ATTEMPT_DURABLE.value,
                        OperationState.NEW_REQUESTED.value,
                        OperationState.OUTCOME_UNKNOWN.value,
                    ):
                        self._op_cas(
                            conn,
                            op.operation_id,
                            from_states=frozenset({op.state}),
                            to_state=OperationState.NEW_ACCEPTED.value,
                        )
            return True

    def close_attempt_not_sent(self, attempt_id: str, *, evidence: str) -> bool:
        """关闭尝试的唯一合法方式之一：**明确本地未发送证据**（且尚未取得 SDK 许可）。

        PREPARED / NT_HANDOFF_AUTHORIZED 可关闭；``evidence`` 必填（如风险 Denied 且
        未取得 SDK 许可、旧路径已终止）。普通异常/查询空/NT INITIALIZED 不构成证据。
        """
        if not isinstance(evidence, str) or not evidence.strip():
            raise ValueError("close_attempt_not_sent 必须提供明确的本地未发送证据")
        from_states = frozenset(
            {
                SendWindowState.PREPARED.value,
                SendWindowState.NT_HANDOFF_AUTHORIZED.value,
            }
        )
        with self._atomic() as conn:
            return self._attempt_cas(
                conn,
                attempt_id,
                from_states=from_states,
                to_state=SendWindowState.CLOSED_NOT_SENT.value,
                detail=evidence,
            )

    def record_broker_rejected(self, attempt_id: str, *, evidence: str) -> bool:
        """关闭尝试的唯一合法方式之二：**柜台明确拒绝且零成交**（evidence 必填）。"""
        if not isinstance(evidence, str) or not evidence.strip():
            raise ValueError("record_broker_rejected 必须提供柜台拒绝证据")
        from_states = frozenset(
            {
                SendWindowState.SDK_SEND_STARTED.value,
                SendWindowState.SDK_RETURNED.value,
                SendWindowState.OUTCOME_UNKNOWN.value,
            }
        )
        with self._atomic() as conn:
            row = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if row is None:
                return False
            view = self._attempt_view(row)
            if view.state not in from_states:
                return False
            order_id = view.broker_order_id or view.client_order_id
            op_row = self._op_row_by_attempt(conn, row)
            if op_row is None:
                return False
            op = self._op_view(op_row)
            confirmed = self._confirmed_or_none(op.account_id, order_id)
            if confirmed is None:
                logger.error("[G4] 无法证明柜台拒绝且零成交（账本不可用）: %s", attempt_id)
                return False
            if confirmed > 0:
                logger.error(
                    "[G4] 柜台拒绝但已有成交 %s 股，不能关闭尝试: %s", confirmed, attempt_id
                )
                return False
            if not self._attempt_cas(
                conn,
                attempt_id,
                from_states=from_states,
                to_state=SendWindowState.BROKER_REJECTED.value,
                extra_set="accepted = ?",
                extra_params=(0,),
                detail=evidence,
            ):
                return False
            if op.state in (
                OperationState.NEW_ATTEMPT_DURABLE.value,
                OperationState.NEW_REQUESTED.value,
            ):
                self._op_cas(
                    conn,
                    op.operation_id,
                    from_states=frozenset({op.state}),
                    to_state=OperationState.NEW_REJECTED.value,
                )
            return True

    # -- UNKNOWN / 冻结 ---------------------------------------------------

    def is_frozen(self, account_id: str, instrument_id: str) -> bool:
        """该账户/证券是否冻结（空证券号 = 账户级冻结，按 fail-closed 匹配）。"""
        with self._connection() as conn:
            row = conn.execute(
                f"SELECT 1 AS hit FROM {_P}freeze WHERE account_id = ? "  # nosec B608
                "AND (instrument_id = ? OR instrument_id = '')",
                (account_id, instrument_id),
            ).fetchone()
        return row is not None

    def freeze_scopes(self) -> list[FreezeScopeView]:
        """查询全部冻结 scope（UNKNOWN 与晚到矛盾共用；测试/运维对账用）。"""
        with self._connection() as conn:
            rows = conn.execute(  # nosemgrep: trader-invariant.sql-fstring-execute
                f"SELECT * FROM {_P}freeze ORDER BY account_id, instrument_id"  # nosec B608
            ).fetchall()
        return [FreezeScopeView(**dict(row)) for row in rows]

    def _freeze(
        self,
        conn: sqlite3.Connection,
        *,
        account_id: str,
        instrument_id: str,
        operation_id: str,
        reason: str,
    ) -> bool:
        cur = conn.execute(
            f"INSERT OR IGNORE INTO {_P}freeze "
            "(account_id, instrument_id, operation_id, reason, created_ms) "
            "VALUES (?, ?, ?, ?, ?)",
            (account_id, instrument_id, operation_id, reason, _now_ms()),
        )
        return cur.rowcount == 1

    def mark_outcome_unknown(
        self,
        operation_id: str,
        *,
        attempt_id: str,
        reason: str,
        generation: int | None = None,
    ) -> bool:
        """发送结果未知：op/attempt → OUTCOME_UNKNOWN 并冻结账户/证券，绝不自动重发。"""
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id 必须是非空字符串")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("mark_outcome_unknown 必须给出未知原因")
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return False
            op = self._op_view(row)
            if op.state in TERMINAL_OPERATION_STATES:
                return False
            if generation is not None and op.generation != generation:
                return False
            attempt_row = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if attempt_row is None:
                return False
            attempt = self._attempt_view(attempt_row)
            if attempt.operation_id != operation_id:
                return False
            known_unknown = attempt.state == SendWindowState.OUTCOME_UNKNOWN.value
            if not known_unknown and attempt.state not in UNCERTAIN_SEND_STATES:
                return False
            if not known_unknown:
                self._attempt_cas(
                    conn,
                    attempt_id,
                    from_states=frozenset({attempt.state}),
                    to_state=SendWindowState.OUTCOME_UNKNOWN.value,
                    detail=reason,
                )
            if op.state != OperationState.OUTCOME_UNKNOWN.value:
                self._op_cas(
                    conn,
                    operation_id,
                    from_states=frozenset({op.state}),
                    to_state=OperationState.OUTCOME_UNKNOWN.value,
                )
            self._freeze(
                conn,
                account_id=op.account_id,
                instrument_id=op.instrument_id,
                operation_id=operation_id,
                reason=reason,
            )
            return True

    def _has_unknown_attempts(self, op: OperationView) -> bool:
        """谱系内是否已有发送结果未知的尝试（COMPLETED 前置闸）。"""
        with self._connection() as conn:
            row = conn.execute(
                f"SELECT 1 FROM {_P}attempt WHERE operation_id = ? AND state = ? LIMIT 1",  # nosec B608
                (op.operation_id, SendWindowState.OUTCOME_UNKNOWN.value),
            ).fetchone()
        return row is not None

    def priority_cancel_replacement(self, operation_id: str) -> bool:
        """晚到矛盾是否已标记“优先撤替换单”（耐久标记）。"""
        op = self.operation(operation_id)
        if op is None:
            return False
        return "priority_cancel_replacement" in str(op.old_terminal_evidence or "")

    def purge_unknown(self, *, ttl_seconds: float = 0.0) -> int:
        """显式 no-op：UNKNOWN 永不按 TTL 清理（跨日保留，必须人工对账核销）。"""
        logger.warning(
            "[G4] purge_unknown(ttl_seconds=%s) 被忽略：发送结果未知的尝试不按 TTL 释放",
            ttl_seconds,
        )
        return 0

    def _advance_to(self, operation_id: str, target: OperationState) -> OperationState | None:
        """按版本 CAS 把操作推进到目标状态（失败返回 None，不静默成功）。"""
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return None
            op = self._op_view(row)
            if not self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({op.state}),
                to_state=target.value,
                expected_version=op.version,
            ):
                return None
        return target

    def mark_cancel_outcome_unknown(
        self,
        operation_id: str,
        *,
        attempt_id: str,
        reason: str,
        generation: int | None = None,
    ) -> bool:
        """撤单结果未知（撤单尝试已耐久、SDK 异常/超时）：op → OUTCOME_UNKNOWN + 冻结。

        与 ``mark_outcome_unknown`` 的分工：后者核对**新单发送尝试**（attempt 表），
        本方法核对**撤单尝试**（cancel_attempt 表），供 adapter 撤单入口在 SDK 异常时
        fail-closed 使用；绝不把函数返回值当终态。
        """
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id 必须是非空字符串")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("mark_cancel_outcome_unknown 必须给出未知原因")
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return False
            op = self._op_view(row)
            if op.state in TERMINAL_OPERATION_STATES:
                return False
            if generation is not None and op.generation != generation:
                return False
            durable = conn.execute(
                f"SELECT 1 AS hit FROM {_P}cancel_attempt WHERE attempt_id = ?",  # nosec B608
                (attempt_id,),
            ).fetchone()
            if durable is None:
                return False
            if op.state != OperationState.OUTCOME_UNKNOWN.value:
                self._op_cas(
                    conn,
                    operation_id,
                    from_states=frozenset({op.state}),
                    to_state=OperationState.OUTCOME_UNKNOWN.value,
                )
            self._freeze(
                conn,
                account_id=op.account_id,
                instrument_id=op.instrument_id,
                operation_id=operation_id,
                reason=reason,
            )
            return True
