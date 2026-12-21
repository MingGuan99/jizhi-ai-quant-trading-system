"""G4 撤单重挂的枚举、只读视图与 SQLite schema（SPEC §7.2 / §7.4）。

本模块从 ``cancel_replace_support`` 拆出：单文件超过 1000 行会顶破
``python_large_files`` 棘轮（新大文件零豁免）。语义零改动，仅搬家；
``cancel_replace_support`` 再导出全部名字，``cancel_replace`` 公共 API 不变。
"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol


_P = "cancel_replace_"
# v2（独立审计 2026-10-27 P1-2）：freeze 主键从 (account_id, instrument_id) 扩为
# (account_id, instrument_id, operation_id)——同 scope 多操作并发 UNKNOWN 时各自冻结
# 互不覆盖；v1 库由 _ensure_schema 无损重建迁移（冻结行全量拷贝，不丢安全状态）。
_SCHEMA_VERSION = 2

# ---------------------------------------------------------------------------
# 状态常量
# ---------------------------------------------------------------------------


class OperationState(StrEnum):
    """撤单重挂操作的耐久状态（SPEC §7.2）。"""

    REGISTERED = "REGISTERED"
    CANCEL_ATTEMPT_DURABLE = "CANCEL_ATTEMPT_DURABLE"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    OLD_TERMINAL_OBSERVED = "OLD_TERMINAL_OBSERVED"
    OLD_FILLS_CONFIRMED = "OLD_FILLS_CONFIRMED"
    READY_TO_SUBMIT = "READY_TO_SUBMIT"
    NEW_ATTEMPT_DURABLE = "NEW_ATTEMPT_DURABLE"
    NEW_REQUESTED = "NEW_REQUESTED"
    NEW_ACCEPTED = "NEW_ACCEPTED"
    BUDGET_CONFIRMED = "BUDGET_CONFIRMED"
    COMPLETED = "COMPLETED"
    # 分支
    CANCEL_REJECTED = "CANCEL_REJECTED"
    OLD_FILLED = "OLD_FILLED"
    NO_REMAINING = "NO_REMAINING"
    TARGET_EXCEEDED = "TARGET_EXCEEDED"
    NEW_DENIED = "NEW_DENIED"
    NEW_REJECTED = "NEW_REJECTED"
    RECOVERY_ACCEPTED = "RECOVERY_ACCEPTED"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
    RECONCILING = "RECONCILING"


class SendWindowState(StrEnum):
    """单次新单尝试的发送窗口状态（SPEC §7.4）。"""

    PREPARED = "PREPARED"
    NT_HANDOFF_AUTHORIZED = "NT_HANDOFF_AUTHORIZED"
    SDK_SEND_STARTED = "SDK_SEND_STARTED"
    SDK_RETURNED = "SDK_RETURNED"
    BROKER_RESULT_CONFIRMED = "BROKER_RESULT_CONFIRMED"
    CLOSED_NOT_SENT = "CLOSED_NOT_SENT"
    BROKER_REJECTED = "BROKER_REJECTED"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"


class BudgetStatus(StrEnum):
    """预算算术结论。"""

    OK = "OK"
    NO_REMAINING = "NO_REMAINING"
    TARGET_EXCEEDED = "TARGET_EXCEEDED"
    INVALID_LOT = "INVALID_LOT"


class OldTerminalStatus(StrEnum):
    """旧单柜台终态（只接受 SPEC 明确列出的三种）。"""

    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    FILLED = "FILLED"

    @classmethod
    def parse(cls, value: object) -> OldTerminalStatus:
        try:
            return cls(str(value))
        except ValueError as exc:
            raise ValueError(f"旧单终态只接受 CANCELLED/REJECTED/FILLED，收到 {value!r}") from exc


TERMINAL_OPERATION_STATES: frozenset[str] = frozenset(
    {
        OperationState.COMPLETED.value,
        OperationState.CANCEL_REJECTED.value,
        OperationState.OLD_FILLED.value,
        OperationState.NO_REMAINING.value,
        OperationState.TARGET_EXCEEDED.value,
        OperationState.NEW_DENIED.value,
        OperationState.NEW_REJECTED.value,
        OperationState.RECOVERY_ACCEPTED.value,
    }
)

#: 发送窗口里「可能已发送、结果未知」的状态：计入 U，且绝不允许自动重发。
UNCERTAIN_SEND_STATES: frozenset[str] = frozenset(
    {
        SendWindowState.NT_HANDOFF_AUTHORIZED.value,
        SendWindowState.SDK_SEND_STARTED.value,
        SendWindowState.SDK_RETURNED.value,
    }
)

#: 计入 U 的全部尝试状态（活跃或结果未知）。
UNCERTAIN_LEAF_STATES: frozenset[str] = UNCERTAIN_SEND_STATES | {
    SendWindowState.OUTCOME_UNKNOWN.value,
    SendWindowState.BROKER_RESULT_CONFIRMED.value,
}

#: 允许迁移表；非法迁移一律返回 False（不抛异常），由测试钉住。
_ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    OperationState.REGISTERED.value: frozenset(
        {
            OperationState.CANCEL_ATTEMPT_DURABLE.value,
            OperationState.CANCEL_REJECTED.value,
            OperationState.OLD_FILLED.value,
            OperationState.NO_REMAINING.value,
            OperationState.TARGET_EXCEEDED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
            OperationState.RECOVERY_ACCEPTED.value,
        }
    ),
    OperationState.CANCEL_ATTEMPT_DURABLE.value: frozenset(
        {
            OperationState.CANCEL_REQUESTED.value,
            OperationState.CANCEL_REJECTED.value,
            OperationState.OLD_TERMINAL_OBSERVED.value,
            OperationState.OLD_FILLED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.CANCEL_REQUESTED.value: frozenset(
        {
            OperationState.CANCEL_REJECTED.value,
            OperationState.OLD_TERMINAL_OBSERVED.value,
            OperationState.OLD_FILLED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.OLD_TERMINAL_OBSERVED.value: frozenset(
        {
            OperationState.OLD_FILLS_CONFIRMED.value,
            OperationState.NO_REMAINING.value,
            OperationState.TARGET_EXCEEDED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.OLD_FILLS_CONFIRMED.value: frozenset(
        {
            OperationState.READY_TO_SUBMIT.value,
            OperationState.NO_REMAINING.value,
            OperationState.TARGET_EXCEEDED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
            OperationState.RECOVERY_ACCEPTED.value,
        }
    ),
    OperationState.READY_TO_SUBMIT.value: frozenset(
        {
            OperationState.NEW_ATTEMPT_DURABLE.value,
            OperationState.NEW_DENIED.value,
            OperationState.NO_REMAINING.value,
            OperationState.TARGET_EXCEEDED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
            OperationState.RECOVERY_ACCEPTED.value,
        }
    ),
    OperationState.NEW_ATTEMPT_DURABLE.value: frozenset(
        {
            OperationState.NEW_REQUESTED.value,
            OperationState.NEW_ACCEPTED.value,
            OperationState.NEW_REJECTED.value,
            OperationState.NEW_DENIED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.NEW_REQUESTED.value: frozenset(
        {
            OperationState.NEW_ACCEPTED.value,
            OperationState.NEW_REJECTED.value,
            OperationState.NEW_DENIED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.NEW_ACCEPTED.value: frozenset(
        {
            OperationState.BUDGET_CONFIRMED.value,
            OperationState.COMPLETED.value,
            OperationState.RECOVERY_ACCEPTED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.BUDGET_CONFIRMED.value: frozenset(
        {
            OperationState.COMPLETED.value,
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.OUTCOME_UNKNOWN.value: frozenset(
        {
            OperationState.NEW_ACCEPTED.value,
            OperationState.COMPLETED.value,
            OperationState.RECONCILING.value,
        }
    ),
    OperationState.RECONCILING.value: frozenset(
        {
            OperationState.COMPLETED.value,
            OperationState.NO_REMAINING.value,
            OperationState.TARGET_EXCEEDED.value,
            OperationState.CANCEL_REJECTED.value,
        }
    ),
    OperationState.RECOVERY_ACCEPTED.value: frozenset(),
    OperationState.COMPLETED.value: frozenset(),
    OperationState.CANCEL_REJECTED.value: frozenset(
        {
            OperationState.RECOVERY_ACCEPTED.value,
            OperationState.CANCEL_ATTEMPT_DURABLE.value,
        }
    ),
    OperationState.OLD_FILLED.value: frozenset(),
    OperationState.NO_REMAINING.value: frozenset(),
    OperationState.TARGET_EXCEEDED.value: frozenset(),
    OperationState.NEW_DENIED.value: frozenset(
        {
            OperationState.NEW_ATTEMPT_DURABLE.value,
            OperationState.RECOVERY_ACCEPTED.value,
        }
    ),
    OperationState.NEW_REJECTED.value: frozenset(
        {
            OperationState.NEW_ATTEMPT_DURABLE.value,
            OperationState.RECOVERY_ACCEPTED.value,
        }
    ),
}

_ATTEMPT_TRANSITIONS: dict[str, frozenset[str]] = {
    SendWindowState.PREPARED.value: frozenset(
        {
            SendWindowState.NT_HANDOFF_AUTHORIZED.value,
            SendWindowState.CLOSED_NOT_SENT.value,
            SendWindowState.BROKER_REJECTED.value,
            SendWindowState.OUTCOME_UNKNOWN.value,
        }
    ),
    SendWindowState.NT_HANDOFF_AUTHORIZED.value: frozenset(
        {
            SendWindowState.SDK_SEND_STARTED.value,
            SendWindowState.BROKER_REJECTED.value,
            SendWindowState.OUTCOME_UNKNOWN.value,
            # op CAS 失败时回滚到 PREPARED（authorize_handoff 单赢家机制的后半段），
            # 允许败者尝试重新走授权；独立审计 2026-10-27 P2-1：缺该出边使回滚恒 False。
            SendWindowState.PREPARED.value,
        }
    ),
    SendWindowState.SDK_SEND_STARTED.value: frozenset(
        {
            SendWindowState.SDK_RETURNED.value,
            SendWindowState.BROKER_RESULT_CONFIRMED.value,
            SendWindowState.BROKER_REJECTED.value,
            SendWindowState.OUTCOME_UNKNOWN.value,
        }
    ),
    SendWindowState.SDK_RETURNED.value: frozenset(
        {
            SendWindowState.BROKER_RESULT_CONFIRMED.value,
            SendWindowState.BROKER_REJECTED.value,
            SendWindowState.OUTCOME_UNKNOWN.value,
        }
    ),
    SendWindowState.OUTCOME_UNKNOWN.value: frozenset(
        {
            SendWindowState.BROKER_RESULT_CONFIRMED.value,
            SendWindowState.BROKER_REJECTED.value,
        }
    ),
    SendWindowState.BROKER_RESULT_CONFIRMED.value: frozenset(),
    SendWindowState.BROKER_REJECTED.value: frozenset(),
    SendWindowState.CLOSED_NOT_SENT.value: frozenset(),
}


class OperationConflict(RuntimeError):
    """同一 operation_id 异参重复登记，或同一旧单已存在活动操作。"""


class OperationNotFound(KeyError):
    """operation_id 不存在。"""


class DeliveryLedgerUnavailable(RuntimeError):
    """成交交付账本不可用：**不得**降级为「零成交」，必须 fail-closed。"""


class _DeliveryLedger(Protocol):
    """本模块只消费的最小账本接口（由 G2 ExecutionDeliveryRepo 实现）。"""

    def confirmed_fill_quantity(self, *, account_id: str, order_id: str) -> int: ...

    def has_pending_facts(self, *, account_id: str, order_id: str) -> bool: ...


# ---------------------------------------------------------------------------
# 视图
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OperationView:
    operation_id: str
    lineage_id: str
    account_id: str
    old_client_order_id: str
    old_broker_order_id: str
    instrument_id: str
    target_total: int
    new_quantity: int
    params_hash: str
    generation: int
    epoch: int
    state: str
    version: int
    old_terminal_status: str
    old_cumulative_filled: int | None
    old_fills_confirmed: bool
    last_attempt_id: str
    old_terminal_evidence: str = ""
    frozen: bool = False


@dataclass(frozen=True)
class AttemptView:
    attempt_id: str
    operation_id: str
    kind: str
    state: str
    requested_quantity: int
    request_payload: str
    client_order_id: str = ""
    seq: str = ""
    broker_order_id: str = ""
    accepted: bool | None = None
    detail: str = ""
    version: int = 0


@dataclass(frozen=True)
class CancelAttemptView:
    attempt_id: str
    operation_id: str
    request_payload: str
    created_ms: int


@dataclass(frozen=True)
class CancelSdkReturnView:
    """撤单尝试经 SDK 返回的柜台映射（attempt → seq/broker_order_id，跨重启可追溯）。"""

    attempt_id: str
    operation_id: str
    seq: str
    broker_order_id: str
    returned_ms: int


@dataclass(frozen=True)
class BudgetView:
    operation_id: str
    target_total: int
    confirmed_lineage_fill: int
    uncertain_leaves: int
    remaining: int
    status: str
    no_remaining: bool = False
    target_exceeded: bool = False
    invalid_lot: bool = False


@dataclass(frozen=True)
class RecoverableView:
    """重启后需要核对的非终态操作（不代表可自动重发）。"""

    operation_id: str
    lineage_id: str
    account_id: str
    instrument_id: str
    state: str
    frozen: bool
    last_attempt_id: str
    attempt_state: str
    priority_cancel_replacement: bool


# ---------------------------------------------------------------------------
# SQL schema（自建表，幂等）
# ---------------------------------------------------------------------------


_TERMINAL_SQL = ", ".join(f"'{state}'" for state in sorted(TERMINAL_OPERATION_STATES))

# v2 freeze 表 DDL 单独成常量：_ensure_schema 的 v1→v2 迁移需在旧表改名后原样重建。
_FREEZE_TABLE_DDL = f"""CREATE TABLE IF NOT EXISTS {_P}freeze (
        account_id TEXT NOT NULL,
        instrument_id TEXT NOT NULL,
        operation_id TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT '',
        created_ms INTEGER NOT NULL,
        PRIMARY KEY (account_id, instrument_id, operation_id)
    )"""

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    f"""CREATE TABLE IF NOT EXISTS {_P}meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )""",
    f"""CREATE TABLE IF NOT EXISTS {_P}operation (
        operation_id TEXT PRIMARY KEY,
        lineage_id TEXT NOT NULL,
        account_id TEXT NOT NULL,
        old_client_order_id TEXT NOT NULL,
        old_broker_order_id TEXT NOT NULL DEFAULT '',
        instrument_id TEXT NOT NULL,
        target_total INTEGER NOT NULL,
        new_quantity INTEGER NOT NULL,
        params_hash TEXT NOT NULL,
        generation INTEGER NOT NULL DEFAULT 0,
        epoch INTEGER NOT NULL DEFAULT 0,
        state TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 0,
        old_terminal_status TEXT NOT NULL DEFAULT '',
        old_terminal_evidence TEXT NOT NULL DEFAULT '',
        old_cumulative_filled INTEGER,
        old_fills_confirmed INTEGER NOT NULL DEFAULT 0,
        last_attempt_id TEXT NOT NULL DEFAULT '',
        created_ms INTEGER NOT NULL,
        updated_ms INTEGER NOT NULL
    )""",
    f"""CREATE UNIQUE INDEX IF NOT EXISTS {_P}operation_active_scope
        ON {_P}operation (account_id, old_client_order_id)
        WHERE state NOT IN ({_TERMINAL_SQL})""",
    f"""CREATE UNIQUE INDEX IF NOT EXISTS {_P}operation_active_lineage
        ON {_P}operation (account_id, lineage_id)
        WHERE state NOT IN ({_TERMINAL_SQL})""",
    f"""CREATE TABLE IF NOT EXISTS {_P}attempt (
        attempt_id TEXT PRIMARY KEY,
        operation_id TEXT NOT NULL,
        kind TEXT NOT NULL DEFAULT 'SUBMIT',
        state TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 0,
        requested_quantity INTEGER NOT NULL DEFAULT 0,
        request_payload TEXT NOT NULL DEFAULT '',
        client_order_id TEXT NOT NULL DEFAULT '',
        seq TEXT NOT NULL DEFAULT '',
        broker_order_id TEXT NOT NULL DEFAULT '',
        accepted INTEGER,
        detail TEXT NOT NULL DEFAULT '',
        settled INTEGER NOT NULL DEFAULT 0,
        generation INTEGER NOT NULL DEFAULT 0,
        created_ms INTEGER NOT NULL,
        updated_ms INTEGER NOT NULL
    )""",
    f"""CREATE INDEX IF NOT EXISTS {_P}attempt_by_operation
        ON {_P}attempt (operation_id, created_ms)""",
    f"""CREATE TABLE IF NOT EXISTS {_P}cancel_attempt (
        attempt_id TEXT PRIMARY KEY,
        operation_id TEXT NOT NULL,
        request_payload TEXT NOT NULL DEFAULT '',
        created_ms INTEGER NOT NULL
    )""",
    f"""CREATE INDEX IF NOT EXISTS {_P}cancel_attempt_by_operation
        ON {_P}cancel_attempt (operation_id, created_ms)""",
    f"""CREATE TABLE IF NOT EXISTS {_P}cancel_attempt_sdk (
        attempt_id TEXT PRIMARY KEY,
        operation_id TEXT NOT NULL,
        seq TEXT NOT NULL DEFAULT '',
        broker_order_id TEXT NOT NULL DEFAULT '',
        returned_ms INTEGER NOT NULL
    )""",
    _FREEZE_TABLE_DDL,
)

_OP_SELECT = (
    f"SELECT o.*,"  # nosec B608
    " EXISTS(SELECT 1 FROM cancel_replace_freeze AS f"
    " WHERE f.account_id = o.account_id AND f.instrument_id = o.instrument_id)"
    " AS is_frozen"
    f" FROM {_P}operation AS o"
)

_CLEAR_UNKNOWN_EVIDENCE_KEYS: tuple[str, ...] = (
    "broker_terminal_observed",
    "delivery_complete",
    "quantity_reconciled",
    "fee_reconciled",
    "participants_complete",
)


@dataclass(frozen=True)
class FreezeScopeView:
    """冻结记录（UNKNOWN 与晚到矛盾共用；同 scope 多操作各占一行，v2 起按操作留痕）。"""

    account_id: str
    instrument_id: str
    operation_id: str
    reason: str
    created_ms: int
