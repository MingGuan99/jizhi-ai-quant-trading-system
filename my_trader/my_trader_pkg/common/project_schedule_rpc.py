"""任务名上的 Windows 提交围栏。业务槽过期不证明系统不会迟到执行旧请求。"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from abc import ABC, abstractmethod
from contextlib import AbstractContextManager, closing
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Iterable, Literal, Mapping

from my_trader_pkg.common.project_schedule_ledger import (
    ACTIVE_SLOT_STATUSES,
    legacy_request_slots,
)
from my_trader_pkg.common.unknown import Unknown, is_unknown

if TYPE_CHECKING:
    from my_trader_pkg.common.project_schedule import SlotLedger


class SubmissionUnavailable(RuntimeError):
    """注册或短状态围栏暂不可用。"""


@dataclass(frozen=True)
class SubmissionDenied:
    """原槽写事务内拒绝放行后的已提交结果。"""

    outcome: str


class WindowsRequestRejected(RuntimeError):
    """任务服务明确拒绝了本次请求。"""


NativeRequestOutcome = Literal["accepted", "rejected", "unknown"]


@dataclass(frozen=True)
class NativeWindowsRequest:
    task_id: str
    physical_task_name: str
    registration_id: str
    invocation_id: str
    slot: str | None = None


_IDENTITY = ("task_id", "slot", "registration_id", "invocation_id")

WINDOWS_RECOVERY_PRODUCER = "register_project_scheduler.windows_quarantine_recovery"
_RECOVERY_NAME_PREFIX = "mynautilustrader-f03-"


@dataclass(frozen=True)
class WindowsRecoveryMemento:
    recovery_id: str
    task_id: str
    registration_id: str
    old_task_name: str

    @property
    def new_task_name(self) -> str:
        key = json.dumps(
            [self.task_id.casefold(), self.recovery_id], ensure_ascii=False, allow_nan=False
        )
        return _RECOVERY_NAME_PREFIX + hashlib.sha256(key.encode()).hexdigest()


@dataclass(frozen=True)
class WindowsRecoveryProof:
    kind: str
    status: str
    producer: str
    recovery: WindowsRecoveryMemento
    prior_state_sha256: str
    receipt_sha256: str


@dataclass(frozen=True)
class WindowsRecoveryJournal:
    memento: WindowsRecoveryMemento
    phase: str
    prior_state_sha256: str
    prepared: dict[str, Any]
    committed: dict[str, Any] | None


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        is not None
    )


def _create_recovery_tables(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schedule_windows_recovery ("
        "recovery_id TEXT PRIMARY KEY, task TEXT NOT NULL, new_name TEXT COLLATE NOCASE UNIQUE,"
        "intent TEXT NOT NULL, prepared TEXT NOT NULL, committed TEXT)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS schedule_windows_recovery_preparing "
        "ON schedule_windows_recovery(task) WHERE committed IS NULL"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schedule_windows_quarantined_slots ("
        "task TEXT NOT NULL, slot TEXT NOT NULL, recovery_id TEXT NOT NULL, PRIMARY KEY(task,slot))"
    )


def is_recovery_task_name(name: str) -> bool:
    """是否为隔离恢复轮换后的物理名（``mynautilustrader-f03-`` + 64 位十六进制摘要）。

    形态与 ``WindowsRecoveryMemento.new_task_name`` 同源：前缀常量与 sha256 摘要长度都取自它。
    """
    prefix = _RECOVERY_NAME_PREFIX
    digest = name[len(prefix) :] if name.startswith(prefix) else ""
    return len(digest) == hashlib.sha256().digest_size * 2 and all(
        char in "0123456789abcdef" for char in digest
    )


def windows_task_name_key(name: str) -> str:
    """统一 Windows 绝对或相对任务路径的大小写及分隔符比较。"""
    return name.replace("/", "\\").strip("\\").casefold()


def _record_task_name(record: Mapping[str, Any]) -> str:
    name = record.get("physical_task_name", record.get("task_id"))
    return name if isinstance(name, str) else ""


def _active_name(conn: sqlite3.Connection, task: str) -> str:
    row = conn.execute(
        "SELECT new_name FROM schedule_windows_recovery WHERE task=? AND committed IS NOT NULL "
        "ORDER BY rowid DESC LIMIT 1",
        (task,),
    ).fetchone()
    return task if row is None else row[0]


def _preparing(conn: sqlite3.Connection, task: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM schedule_windows_recovery WHERE task=? AND committed IS NULL", (task,)
        ).fetchone()
        is not None
    )


def binding_matches(conn: sqlite3.Connection, task: str, physical_task_name: str) -> bool:
    """全局登记身份仍由现有收据围栏核验；这里核任务当前的物理名。"""
    name = windows_task_name_key(physical_task_name) if isinstance(physical_task_name, str) else ""
    if not name or windows_task_name_key(task).startswith(_RECOVERY_NAME_PREFIX):
        return False
    row = conn.execute(
        "SELECT new_name,committed IS NOT NULL FROM schedule_windows_recovery "
        "WHERE task=? ORDER BY rowid DESC LIMIT 1",
        (task,),
    ).fetchone()
    return (
        name == windows_task_name_key(task)
        if row is None
        else bool(row[1] and name == windows_task_name_key(row[0]))
    )


def record_binding_matches(conn: sqlite3.Connection, task: str, record: Mapping[str, Any]) -> bool:
    return binding_matches(conn, task, record.get("physical_task_name", task))


def active_slot(
    conn: sqlite3.Connection, task: str, pattern: str | None
) -> tuple[str, str, str] | None:
    return conn.execute(
        "SELECT slot,status,detail FROM schedule_slots WHERE task=? AND (? IS NULL OR slot LIKE ?) "
        "AND status IN (?,?,?,?,?) AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) ORDER BY slot LIMIT 1",
        (task, pattern, pattern, *ACTIVE_SLOT_STATUSES),
    ).fetchone()


def start_candidates(conn: sqlite3.Connection) -> list[tuple[str, str, str, str]]:
    return conn.execute(
        "SELECT task,slot,status,detail FROM schedule_slots "
        "WHERE status IN ('claimed','submitted','preparing','unknown') "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_requests rpc "
        "WHERE rpc.kind='native' AND rpc.task=schedule_slots.task AND rpc.slot=schedule_slots.slot)"
    ).fetchall()


# 只有仍在等待明确终态的槽位才算「未解决」。missed/failed 是显式终态（与 completed
# 同级），不是未解决：把它们算进 unresolved 会让 project_scheduler 的 dispatch_ok
# 因历史终态永久为 false，并让 LIMIT 100 窗口被历史终态占满、掩盖真正的 unknown。
# submitted 的「已受理未确认」由本模块 schedule_windows_requests 账本单列呈现，
# 不在本窗口重复计入（同一语义只留一份权威实现）。
UNRESOLVED_SLOT_STATUSES = ("claimed", "unknown", "preparing", "blocked")


def unresolved_slots(conn: sqlite3.Connection, *, limit: int | None = 100) -> list[dict[str, str]]:
    """仍未取得显式终态的槽位，按槽位倒序取最近 ``limit`` 条（默认 100）。

    只查 ``claimed/unknown/preparing/blocked`` 这类仍在等待外部终态的记录；
    ``missed``/``failed`` 是显式终态（与 ``completed`` 同级），混入会让心跳
    永久为 false，并让 LIMIT 100 窗口被历史终态占满、掩盖真正的 ``unknown``。
    ``limit=None`` 返回全量，只供按日拆分后分别限窗使用。
    """
    sql = (
        "SELECT task,slot,status,detail FROM schedule_slots WHERE status IN (?,?,?,?) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) ORDER BY slot DESC"
    )
    params: tuple[object, ...] = UNRESOLVED_SLOT_STATUSES
    if limit is not None:
        sql += " LIMIT ?"
        params = (*UNRESOLVED_SLOT_STATUSES, limit)
    rows = conn.execute(sql, params).fetchall()
    return [dict(zip(("task", "slot", "status", "detail"), row, strict=True)) for row in rows]


def split_unresolved_slots(
    rows: list[dict[str, str]], today: date
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """按槽位业务日拆分未终态：当日活动窗 vs 历史遗留（SCH-V2-04）。

    历史行只作显式待办披露，不参与当日派发健康；当日行仍按原口径阻断。
    不清除、不改写任何历史证据。
    """
    active: list[dict[str, str]] = []
    historical: list[dict[str, str]] = []
    for row in rows:
        slot = str(row.get("slot") or "")
        try:
            slot_day = date.fromisoformat(slot[:10])
        except ValueError:
            active.append(row)  # 不可解析的行保持原阻断语义，避免静默放行。
            continue
        (active if slot_day >= today else historical).append(row)
    return active, historical


def active_claims_read_only(
    path: Path,
    tasks: Iterable[str],
    *,
    registration: bool = False,
    guard_missing_wrappers: bool = False,
    today: date | None = None,
    owner_proven_dead: bool = False,
) -> list[dict[str, Any]]:
    """注册围栏跨日只读查询；缺库/坏库抛错，不建目录或表。

    ``owner_proven_dead`` 口径见 ``project_schedule_fence.active_claims``。
    """
    from my_trader_pkg.common.project_schedule_fence import active_claims

    names = sorted(set(tasks))
    if not names and (not registration or not path.is_file()):
        return []
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    ) as conn:
        return active_claims(
            conn,
            names,
            registration,
            guard_missing_wrappers,
            today=today,
            owner_proven_dead=owner_proven_dead,
        )


def read_slot_for_start(path: Path, task: str, slot: str) -> tuple[str, str] | None:
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    ) as conn:
        # 旧库可能缺任一隔离表。启动围栏和原槽读取必须共享一个快照。
        conn.execute("BEGIN")
        if _table_exists(conn, "schedule_windows_quarantined_slots") and _slot_quarantined(
            conn, task, slot
        ):
            return None
        if _table_exists(conn, "schedule_windows_recovery") and _preparing(conn, task):
            return None
        return conn.execute(
            "SELECT status,detail FROM schedule_slots WHERE task=? AND slot=?", (task, slot)
        ).fetchone()


def _raw(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)


def _journal(row: tuple[str, str, str | None]) -> WindowsRecoveryJournal:
    intent, prepared, committed = row
    return WindowsRecoveryJournal(
        WindowsRecoveryMemento(**json.loads(intent)),
        "preparing" if committed is None else "committed",
        hashlib.sha256(prepared.encode()).hexdigest(),
        json.loads(prepared),
        None if committed is None else json.loads(committed),
    )


def read_windows_recovery(conn: sqlite3.Connection, task: str) -> WindowsRecoveryJournal | None:
    row = conn.execute(
        "SELECT intent,prepared,committed FROM schedule_windows_recovery WHERE task=? "
        "ORDER BY rowid DESC LIMIT 1",
        (task,),
    ).fetchone()
    return None if row is None else _journal(row)


def _recovery_by_id(conn: sqlite3.Connection, recovery_id: str) -> WindowsRecoveryJournal | None:
    row = conn.execute(
        "SELECT intent,prepared,committed FROM schedule_windows_recovery WHERE recovery_id=?",
        (recovery_id,),
    ).fetchone()
    return None if row is None else _journal(row)


def _recovery_snapshot(conn: sqlite3.Connection, memento: WindowsRecoveryMemento) -> dict[str, Any]:
    task = memento.task_id
    if any(
        row.get("kind") == "native"
        for row in requests(conn, physical_task_name=memento.old_task_name)
    ):
        raise SubmissionUnavailable("原生任务仍有未决 Windows 请求，须核原生任务的失权和排空凭据")
    pending = [row for row in requests(conn, task) if row.get("kind") != "native"]
    pending_by_slot = {row["slot"]: row for row in pending}
    legacy_slots = [
        row["slot"] for row in pending if row["status"] == "legacy_windows_request_unknown"
    ]
    rows = conn.execute(
        "SELECT slot,status,detail FROM schedule_slots WHERE task=? "
        "AND (status IN (?,?,?,?,?) OR slot IN (SELECT value FROM json_each(?))) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_requests rpc "
        "WHERE rpc.kind='native' AND rpc.task=schedule_slots.task AND rpc.slot=schedule_slots.slot) "
        "ORDER BY slot",
        (task, *ACTIVE_SLOT_STATUSES, _raw(legacy_slots)),
    ).fetchall()
    missing = pending_by_slot.keys() - {slot for slot, _, _ in rows}
    for slot in sorted(missing):
        row = conn.execute(
            "SELECT status,detail FROM schedule_slots WHERE task=? AND slot=?", (task, slot)
        ).fetchone()
        if row is None:
            raise SubmissionUnavailable("未决 Windows 请求缺原槽记录")
        rows.append((slot, *row))
    records = []
    for slot, status, raw in rows:
        record = json.loads(raw)
        if not isinstance(record, dict):
            raise SubmissionUnavailable("旧槽证据无法解析为调用对象")
        name = _record_task_name({**record, "task_id": record.get("task_id", task)})
        request = pending_by_slot.get(slot, {})
        registration = record.get("registration_id")
        legacy = request.get("status") == "legacy_windows_request_unknown"
        if (
            windows_task_name_key(name) != windows_task_name_key(memento.old_task_name)
            or (registration != memento.registration_id and not (legacy and registration is None))
            or request.get("registration_id", registration) != registration
            or (
                record.get("task_id", task if legacy else None),
                record.get("slot", slot if legacy else None),
            )
            != (task, slot)
            or (
                request.get("invocation_id")
                and request["invocation_id"] != record.get("invocation_id")
            )
        ):
            raise SubmissionUnavailable("旧任务名、登记或调用身份与账本不符")
        records.append({"slot": slot, "status": status, "detail": raw})
    old_task_name = _active_name(conn, task)
    return {
        "requests": [{**row, "physical_task_name": old_task_name} for row in pending],
        "slots": records,
    }


def prepare_windows_recovery(
    conn: sqlite3.Connection, memento: WindowsRecoveryMemento
) -> WindowsRecoveryJournal:
    """在调用 Windows 隔离步骤前封存旧身份，只冻结目标任务。"""
    existing = _recovery_by_id(conn, memento.recovery_id)
    if existing is not None:
        if existing.memento != memento:
            raise SubmissionUnavailable("恢复编号已经绑定其他身份")
        return existing
    if (
        not all(isinstance(value, str) and value.strip() for value in asdict(memento).values())
        or not binding_matches(conn, memento.task_id, memento.old_task_name)
        or windows_task_name_key(memento.old_task_name)
        == windows_task_name_key(memento.new_task_name)
    ):
        raise SubmissionUnavailable("恢复必须从现行物理任务名迁到全新名称")
    snapshot = _recovery_snapshot(conn, memento)
    if not snapshot["requests"]:
        raise SubmissionUnavailable("未找到需要隔离的旧 Windows 请求")
    conn.execute(
        "INSERT INTO schedule_windows_recovery VALUES (?,?,?,?,?,NULL)",
        (
            memento.recovery_id,
            memento.task_id,
            memento.new_task_name,
            _raw(asdict(memento)),
            _raw(snapshot),
        ),
    )
    return _journal((_raw(asdict(memento)), _raw(snapshot), None))


def _checked_proof(
    journal: WindowsRecoveryJournal, proof: WindowsRecoveryProof, kind: str
) -> dict[str, Any]:
    if (
        not isinstance(proof, WindowsRecoveryProof)
        or proof.kind != kind
        or proof.status != "confirmed"
        or proof.producer != WINDOWS_RECOVERY_PRODUCER
        or proof.recovery != journal.memento
        or proof.prior_state_sha256 != journal.prior_state_sha256
        or not isinstance(proof.receipt_sha256, str)
        or re.fullmatch("[a-f0-9]{64}", proof.receipt_sha256) is None
    ):
        raise SubmissionUnavailable("失权或排空凭据缺失、未确认或不属于本次恢复")
    return asdict(proof)


def commit_windows_recovery(
    conn: sqlite3.Connection,
    memento: WindowsRecoveryMemento,
    *,
    old_action_fence: WindowsRecoveryProof,
    old_writer_drain: WindowsRecoveryProof,
) -> WindowsRecoveryJournal:
    """已核证的隔离事务只解除现行占用，旧槽和原始 RPC 确认位留作历史。"""
    journal = _recovery_by_id(conn, memento.recovery_id)
    if journal is None or journal.memento != memento:
        raise SubmissionUnavailable("恢复必须先持久化同一 memento")
    proofs = {
        "old_action_fence": _checked_proof(journal, old_action_fence, "old_action_fenced"),
        "old_writer_drain": _checked_proof(journal, old_writer_drain, "old_writer_drained"),
    }
    if journal.committed is not None:
        if journal.committed["proofs"] != proofs:
            raise SubmissionUnavailable("已提交恢复的凭据不可改写")
        return journal

    snapshot = _recovery_snapshot(conn, memento)
    conn.executemany(
        "INSERT INTO schedule_windows_quarantined_slots VALUES (?,?,?)",
        [(memento.task_id, row["slot"], memento.recovery_id) for row in snapshot["slots"]],
    )
    conn.execute(
        "DELETE FROM schedule_windows_requests WHERE kind='wrapped' AND task=?",
        (memento.task_id,),
    )
    committed = _raw({"proofs": proofs, "snapshot": snapshot})
    conn.execute(
        "UPDATE schedule_windows_recovery SET committed=? WHERE recovery_id=?",
        (committed, memento.recovery_id),
    )
    return _journal((_raw(asdict(memento)), _raw(journal.prepared), committed))


def _slot_quarantined(conn: sqlite3.Connection, task: str, slot: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM schedule_windows_quarantined_slots WHERE task=? AND slot=?", (task, slot)
        ).fetchone()
        is not None
    )


def transition_allowed(
    conn: sqlite3.Connection,
    task: str,
    slot: str,
    status: str,
    confirmed_wrapper: Mapping[str, Any] | None,
) -> bool:
    if _slot_quarantined(conn, task, slot):
        return False
    if confirmed_wrapper is not None:
        return (confirmed_wrapper.get("task_id"), confirmed_wrapper.get("slot")) == (
            task,
            slot,
        ) and record_binding_matches(conn, task, confirmed_wrapper)
    return status != "running" or not _preparing(conn, task)


def _rpc_table_columns(conn: sqlite3.Connection) -> set[str]:
    return {row[1] for row in conn.execute("PRAGMA table_info(schedule_windows_requests)")}


def _create_request_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schedule_windows_requests ("
        "task TEXT NOT NULL, slot TEXT, registration_id TEXT NOT NULL, invocation_id TEXT NOT NULL,"
        "rpc_accepted INTEGER NOT NULL, wrapper_claimed INTEGER NOT NULL,"
        "kind TEXT NOT NULL, physical_task_name TEXT NOT NULL, physical_task_key TEXT NOT NULL,"
        "native_result TEXT, rpc_error TEXT, PRIMARY KEY(kind,task,registration_id,invocation_id),"
        "CHECK (kind IN ('wrapped','native')), CHECK (kind='native' OR slot IS NOT NULL),"
        "CHECK (native_result IS NULL OR native_result IN ('accepted','rejected')))"
    )


def create_rpc_table(conn: sqlite3.Connection) -> None:
    _create_recovery_tables(conn)
    columns = _rpc_table_columns(conn)
    if columns and "kind" not in columns:
        old_rows = conn.execute(
            "SELECT task,slot,registration_id,invocation_id,rpc_accepted,wrapper_claimed "
            "FROM schedule_windows_requests"
        ).fetchall()
        conn.execute("DROP TABLE schedule_windows_requests")
        _create_request_table(conn)
        for row in old_rows:
            name = _active_name(conn, row[0])
            conn.execute(
                "INSERT INTO schedule_windows_requests VALUES (?,?,?,?,?,?,'wrapped',?,?,NULL,NULL)",
                (*row, name, windows_task_name_key(name)),
            )
    else:
        _create_request_table(conn)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS schedule_pending_windows_name "
        "ON schedule_windows_requests(physical_task_key) WHERE native_result IS NULL"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS schedule_native_windows_slot "
        "ON schedule_windows_requests(task,slot) WHERE kind='native'"
    )
    # 部分索引的谓词须与 legacy_request_slots 的旧客户端超时判据一致。
    conn.execute(
        "CREATE INDEX IF NOT EXISTS schedule_legacy_rpc ON schedule_slots(task,slot) "
        "WHERE status IN ('claimed','waiting','blocked','submitted','preparing','running','unknown','missed') AND "
        "(json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout')=1 OR "
        "json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout_count')>0)"
    )


def _identity(record: Mapping[str, Any]) -> tuple[str, ...] | Unknown:
    values = tuple(record.get(key) for key in _IDENTITY)
    if not all(isinstance(value, str) and value for value in values):
        return Unknown("提交或包装运行身份不完整")
    return tuple(value for value in values if isinstance(value, str))


def pin_request(conn: sqlite3.Connection, record: Mapping[str, Any]) -> bool:
    identity = _identity(record)
    if is_unknown(identity):
        return False
    name = _record_task_name(record)
    return (
        conn.execute(
            "INSERT INTO schedule_windows_requests VALUES (?,?,?,?,0,0,'wrapped',?,?,NULL,NULL) "
            "ON CONFLICT DO NOTHING",
            (*identity, name, windows_task_name_key(name)),
        ).rowcount
        == 1
    )


def acknowledge_request(
    conn: sqlite3.Connection,
    record: Mapping[str, Any],
    *,
    accepted: bool = False,
    claimed: bool = False,
) -> None:
    """两个同次凭据可乱序到达；本地 RPC 超时或失败没有接受凭据。"""
    identity = _identity(record)
    if is_unknown(identity) or windows_task_name_key(
        _record_task_name(record)
    ) != windows_task_name_key(_active_name(conn, identity[0])):
        return
    conn.execute(
        "UPDATE schedule_windows_requests "
        "SET rpc_accepted=max(rpc_accepted,?), wrapper_claimed=max(wrapper_claimed,?) "
        "WHERE kind='wrapped' AND task=? AND slot=? AND registration_id=? AND invocation_id=? "
        "AND physical_task_key=?",
        (int(accepted), int(claimed), *identity, windows_task_name_key(_record_task_name(record))),
    )
    conn.execute(
        "DELETE FROM schedule_windows_requests "
        "WHERE kind='wrapped' AND task=? AND slot=? AND registration_id=? AND invocation_id=? "
        "AND rpc_accepted=1 AND wrapper_claimed=1",
        identity,
    )


_WRAPPED_COLUMNS = (
    "task",
    "slot",
    "registration_id",
    "invocation_id",
    "rpc_accepted",
    "wrapper_claimed",
)
_NATIVE_COLUMNS = (
    "task",
    "slot",
    "registration_id",
    "invocation_id",
    "physical_task_name",
    "rpc_error",
)


def requests(
    conn: sqlite3.Connection,
    task: str | None = None,
    *,
    physical_task_name: str | None = None,
) -> list[dict[str, Any]]:
    """只读查询未决请求；旧库在首次写入转换前仍可提供原登记证据。"""
    key = None if physical_task_name is None else windows_task_name_key(physical_task_name)
    legacy = legacy_request_slots(
        conn, task, has_quarantine=_table_exists(conn, "schedule_windows_quarantined_slots")
    )
    result = [
        {"task": name, "slot": slot, "status": "legacy_windows_request_unknown"}
        for name, slot, detail in legacy
        if key is None
        or key == windows_task_name_key(_record_task_name({"task_id": name, **json.loads(detail)}))
    ]
    columns = _rpc_table_columns(conn)
    if not columns:
        return result
    if "kind" not in columns:
        return result + _read_legacy_wrapped_requests(conn, task, key)
    rows = conn.execute(
        "SELECT task,slot,registration_id,invocation_id,rpc_accepted,wrapper_claimed,"
        "kind,physical_task_name,rpc_error FROM schedule_windows_requests "
        "WHERE native_result IS NULL AND (? IS NULL OR task=?) "
        "AND (? IS NULL OR physical_task_key=?) ORDER BY task",
        (task, task, key, key),
    )
    for row in rows:
        if row[6] == "wrapped":
            result.append(_wrapped_request(row[:6], _active_name(conn, row[0])))
        else:
            result.append(_native_record((*row[:4], row[7], row[8]), "unknown"))
    return result


def _read_legacy_wrapped_requests(
    conn: sqlite3.Connection,
    task: str | None,
    key: str | None,
) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT task,slot,registration_id,invocation_id,rpc_accepted,wrapper_claimed "
        "FROM schedule_windows_requests WHERE (? IS NULL OR task=?) ORDER BY task",
        (task, task),
    )
    has_recovery = _table_exists(conn, "schedule_windows_recovery")
    result = []
    for row in rows:
        name = _active_name(conn, row[0]) if has_recovery else row[0]
        if key is None or key == windows_task_name_key(name):
            result.append(_wrapped_request(row, name))
    return result


def _wrapped_request(row: tuple, name: str) -> dict[str, Any]:
    request = {"status": "windows_request_pending", **dict(zip(_WRAPPED_COLUMNS, row, strict=True))}
    if name != row[0]:
        request["physical_task_name"] = name
    return request


def _native_record(row: tuple, result: NativeRequestOutcome) -> dict[str, Any]:
    return {"kind": "native", "status": result, **dict(zip(_NATIVE_COLUMNS, row, strict=True))}


def _native_identity(request: NativeWindowsRequest) -> tuple[str, str | None, str, str, str]:
    return (
        request.task_id,
        request.slot,
        request.registration_id,
        request.invocation_id,
        windows_task_name_key(request.physical_task_name),
    )


def native_scheduled_request(
    task: str, slot: str, record: Mapping[str, Any]
) -> NativeWindowsRequest:
    if (record.get("task_id"), record.get("slot")) != (task, slot):
        raise SubmissionUnavailable("原生计划请求与认领槽身份不符")
    return NativeWindowsRequest(
        task,
        _record_task_name(record),
        record.get("registration_id", ""),
        record.get("invocation_id", ""),
        slot,
    )


def pin_native_request(conn: sqlite3.Connection, request: NativeWindowsRequest) -> bool:
    if (
        not isinstance(request.registration_id, str)
        or (request.slot is None and not request.registration_id.strip())
        or not all(
            isinstance(value, str) and value.strip()
            for value in (request.task_id, request.invocation_id, request.physical_task_name)
        )
        or not binding_matches(conn, request.task_id, request.physical_task_name)
        or requests(conn, physical_task_name=request.physical_task_name)
    ):
        return False
    identity = _native_identity(request)
    return (
        conn.execute(
            "INSERT INTO schedule_windows_requests VALUES (?,?,?,?,0,0,'native',?,?,NULL,NULL) "
            "ON CONFLICT DO NOTHING",
            (*identity[:4], request.physical_task_name, identity[4]),
        ).rowcount
        == 1
    )


def read_native_request(
    conn: sqlite3.Connection, request: NativeWindowsRequest
) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT task,slot,registration_id,invocation_id,physical_task_name,rpc_error,native_result "
        "FROM schedule_windows_requests WHERE kind='native' AND task=? AND slot IS ? "
        "AND registration_id=? AND invocation_id=? AND physical_task_key=?",
        _native_identity(request),
    ).fetchone()
    return None if row is None else _native_record(row[:-1], row[-1] or "unknown")


def settle_native_request(
    conn: sqlite3.Connection,
    request: NativeWindowsRequest,
    outcome: NativeRequestOutcome,
    error: str | None,
) -> bool:
    """保留同次 RPC 凭据，并同步推进仍由原调用持有的计划槽。"""
    if outcome not in {"accepted", "rejected", "unknown"}:
        raise ValueError("原生 Windows 请求结果不明")
    identity = _native_identity(request)
    changed = conn.execute(
        "UPDATE schedule_windows_requests SET native_result=?,rpc_accepted=?,rpc_error=? "
        "WHERE kind='native' AND task=? AND slot IS ? AND registration_id=? AND invocation_id=? "
        "AND physical_task_key=? AND native_result IS NULL",
        (None if outcome == "unknown" else outcome, int(outcome == "accepted"), error, *identity),
    ).rowcount
    if changed and request.slot is not None:
        _settle_native_slot(conn, request, identity, outcome, error)
    return bool(changed)


def _settle_native_slot(
    conn: sqlite3.Connection,
    request: NativeWindowsRequest,
    identity: tuple[str, str | None, str, str, str],
    outcome: NativeRequestOutcome,
    error: str | None,
) -> None:
    row = conn.execute(
        "SELECT detail FROM schedule_slots WHERE task=? AND slot=? AND status='unknown'",
        (request.task_id, request.slot),
    ).fetchone()
    if row is None:
        return
    try:
        detail = json.loads(row[0])
    except ValueError:
        return  # 槽明细不可信，单独保留已核的 Windows 请求证据。
    if (
        not isinstance(detail, dict)
        or detail.get("windows_request_kind") != "native"
        or tuple(detail.get(key) for key in _IDENTITY) != identity[:4]
        or windows_task_name_key(_record_task_name(detail)) != identity[4]
    ):
        return
    detail["windows_rpc_status"] = outcome
    if error is not None:
        detail["submission_error"] = error
    else:
        detail.pop("submission_error", None)
    if outcome == "rejected":
        detail["not_started"] = True
    status = "submitted" if outcome == "accepted" else outcome
    conn.execute(
        "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=?",
        (
            status,
            json.dumps(detail, ensure_ascii=False, allow_nan=False),
            request.task_id,
            request.slot,
        ),
    )


def acknowledge_missed_wrapper(
    conn: sqlite3.Connection, task: str, registration_id: str, physical_task_name: str | None
) -> None:
    """迟到 wrapper 只确认本物理任务名对应的错过槽。"""
    if not binding_matches(conn, task, task if physical_task_name is None else physical_task_name):
        return
    row = conn.execute(
        "SELECT slots.detail FROM schedule_windows_requests rpc "
        "JOIN schedule_slots slots ON slots.task=rpc.task AND slots.slot=rpc.slot "
        "WHERE rpc.kind='wrapped' AND rpc.task=? AND rpc.registration_id=? AND slots.status='missed'",
        (task, registration_id),
    ).fetchone()
    if row is not None:
        record = json.loads(row[0])
        if record.get("not_started") is True:
            acknowledge_request(conn, record, claimed=True)


class WindowsRequestLedger(ABC):
    """通过槽账本的短事务读写 Windows 请求及恢复记录。"""

    @abstractmethod
    def _connect(self) -> AbstractContextManager[sqlite3.Connection]: ...

    def windows_binding_matches(self, task: str, physical_task_name: str) -> bool:
        with self._connect() as conn:
            return binding_matches(conn, task, physical_task_name)

    def read_windows_recovery(self, task: str) -> WindowsRecoveryJournal | None:
        with self._connect() as conn:
            return read_windows_recovery(conn, task)

    def prepare_windows_recovery(self, memento: WindowsRecoveryMemento) -> WindowsRecoveryJournal:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return prepare_windows_recovery(conn, memento)

    def commit_windows_recovery(
        self,
        memento: WindowsRecoveryMemento,
        *,
        old_action_fence: WindowsRecoveryProof,
        old_writer_drain: WindowsRecoveryProof,
    ) -> WindowsRecoveryJournal:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return commit_windows_recovery(
                conn, memento, old_action_fence=old_action_fence, old_writer_drain=old_writer_drain
            )

    def start_submission(
        self,
        task: str,
        slot: str,
        expected: str,
        record: Mapping[str, Any],
        *,
        wrapped: bool,
        before_pin: Callable[[sqlite3.Connection], SubmissionDenied | None] | None = None,
    ) -> str | SubmissionDenied | None:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            current = conn.execute(
                "SELECT status,detail FROM schedule_slots WHERE task=? AND slot=?", (task, slot)
            ).fetchone()
            if current != ("claimed", expected):
                return None
            physical_name = record.get("physical_task_name", task)
            if not binding_matches(conn, task, physical_name):
                return None
            if wrapped and requests(conn, physical_task_name=physical_name):
                return None
            if before_pin is not None and (denied := before_pin(conn)) is not None:
                return denied
            if wrapped:
                if record.get("registration_id") and not pin_request(conn, record):
                    return None
                status = "claimed"
            else:
                request = native_scheduled_request(task, slot, record)
                if not pin_native_request(conn, request):
                    return None
                record = {
                    **record,
                    "windows_request_kind": "native",
                    "windows_rpc_status": "unknown",
                    # 原生直跑没有 runner 回传终态，账本显式区分「等回报」与「不回传」。
                    "expects_terminal_result": False,
                }
                status = "unknown"
            raw = json.dumps(record, ensure_ascii=False, allow_nan=False)
            conn.execute(
                "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=?",
                (status, raw, task, slot),
            )
            return raw

    def start_native_windows_request(self, request: NativeWindowsRequest) -> bool:
        """手工调用只认领其真实调用身份，不构造计划槽。"""
        if request.slot is not None:
            raise ValueError("计划请求须与原计划槽一并提交")
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return pin_native_request(conn, request)

    def record_native_windows_result(
        self,
        request: NativeWindowsRequest,
        outcome: NativeRequestOutcome,
        error: str | None = None,
    ) -> bool:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return settle_native_request(conn, request, outcome, error)

    def read_native_windows_request(self, request: NativeWindowsRequest) -> dict[str, Any] | None:
        with self._connect() as conn:
            return read_native_request(conn, request)

    def acknowledge_windows_request(self, record: Mapping[str, Any]) -> None:
        with self._connect() as conn:
            acknowledge_request(conn, record, accepted=True)

    def acknowledge_missed_wrapper(
        self, task: str, registration_id: str, physical_task_name: str | None = None
    ) -> None:
        with self._connect() as conn:
            acknowledge_missed_wrapper(conn, task, registration_id, physical_task_name)

    def pending_windows_requests(
        self, task: str | None = None, *, physical_task_name: str | None = None
    ) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return requests(conn, task, physical_task_name=physical_task_name)


def run_native_windows_request(
    ledger: SlotLedger, request: NativeWindowsRequest, launch: Callable[[str], Any]
) -> str:
    """提交已持久化的原生意图。确收只证明 Windows 接受了本次请求。"""
    outcome: NativeRequestOutcome = "accepted"
    error = None
    try:
        accepted = launch(request.physical_task_name)
        if accepted is not None and accepted is not True:
            raise RuntimeError("Windows 未确认接受请求")
    except WindowsRequestRejected as exc:
        outcome, error = "rejected", str(exc)
    except Exception as exc:
        outcome, error = "unknown", str(exc)
    ledger.record_native_windows_result(request, outcome, error)
    return "submitted" if outcome == "accepted" else f"{outcome}: {error}"


def submit_claim(
    ledger: SlotLedger,
    task: str,
    slot: str,
    detail: Mapping[str, Any],
    launch: Callable[[str], Any],
    claim_guard: Callable[[], AbstractContextManager],
    *,
    wrapped: bool,
) -> str:
    """原子标记已进入可能提交的阶段，再调用 Windows。"""
    from my_trader_pkg.common.project_schedule_readiness import submit_claim as submit_checked

    return submit_checked(ledger, task, slot, detail, launch, claim_guard, wrapped=wrapped)
