"""项目派发器的有界只读输入核验。认领与提交由宿主线程负责。"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import stat
import uuid
from collections.abc import Mapping
from concurrent.futures import Future
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime
from functools import partial
from pathlib import Path
from threading import Lock
from time import monotonic
from typing import TYPE_CHECKING, Any, Callable, Literal

from my_trader_pkg.common.bounded_executor import BoundedThreadPoolExecutor
from my_trader_pkg.common import project_schedule_rpc
from my_trader_pkg.common.project_schedule_ledger import (
    MISSED_UNREADY_REASON_SEP,
    recovery_detail,
    unclaimed_missed,
)
from my_trader_pkg.common.project_schedule_observation import (
    SlotObservations,
    keeps_prior_conclusion,
    observed_detail,
)
from my_trader_pkg.common.project_schedule_rpc import SubmissionUnavailable
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from my_trader_pkg.common.project_schedule import SlotLedger, SlotWindow

_LOG = logging.getLogger(__name__)
_WORKERS = 2
_NARROW_WINDOW_S = 60
_RECHECK_MIN_S = 60.0
_RECHECK_FACTOR = 3.0
_RECHECK_MAX_S = 600.0
_AUTHORIZATION = "readiness_authorization"
_PUBLICATION_PENDING = "waiting: 已认领的发布指针暂待复核"
_REFRESH_PENDING = "waiting: 同槽输入变化，等待重新核验"
_BEFORE_SLOT = "waiting: 原槽尚未到启动时点"
_UNATTEMPTED = "已认领的输入授权已失效或无法复核"
_WAIT_BY_STATE = {
    "publication_pending": _PUBLICATION_PENDING,
    "refresh": _REFRESH_PENDING,
    "before_slot": _BEFORE_SLOT,
}
type RecoveryValidator = Callable[[datetime, Mapping[str, Any]], SlotWindow]
type _BindingState = Literal["valid", "publication_pending", "refresh", "before_slot", "invalid"]


def _regular_file(snapshot: os.stat_result) -> tuple[int, int, int, int]:
    if not stat.S_ISREG(snapshot.st_mode) or snapshot.st_ino <= 0:
        raise ValueError("缺可识别的本机文件身份")
    return snapshot.st_dev, snapshot.st_ino, snapshot.st_size, snapshot.st_mtime_ns


@dataclass(frozen=True)
class PublicationDigest:
    """后台把受检原字节绑定到发布文件代，宿主只复核原子替换下的文件身份。"""

    path: Path
    identity: tuple[int, int, int, int, int] | None
    sha256: str | None = None

    @classmethod
    def observe(cls, path: Path) -> PublicationDigest:
        if not path.is_absolute():
            raise ValueError("发布指针没有绝对路径")
        try:
            current = path.stat()
        except FileNotFoundError:
            return cls(path, None)
        return cls(path, (*_regular_file(current), current.st_ctime_ns))

    @classmethod
    def _read(cls, path: Path, *, include_body: bool) -> tuple[PublicationDigest, bytes]:
        before = cls.observe(path)
        if before.identity is None:
            raise FileNotFoundError(str(path))
        with path.open("rb") as handle:
            opened = _regular_file(os.fstat(handle.fileno()))
            raw = handle.read() if include_body else b""
            digest = hashlib.sha256(raw) if include_body else hashlib.file_digest(handle, "sha256")
            finished = _regular_file(os.fstat(handle.fileno()))
        # Windows 的 stat 与 fstat 对 ctime 口径不同，路径前后用同一 stat 口径。
        if opened != before.identity[:4] or finished != opened or cls.observe(path) != before:
            raise ValueError("发布指针在核验期间变化")
        return cls(path, before.identity, digest.hexdigest()), raw

    @classmethod
    def capture(cls, path: Path) -> tuple[PublicationDigest, bytes]:
        return cls._read(path, include_body=True)

    @classmethod
    def verified(cls, path: Path, expected_sha256: str) -> PublicationDigest:
        witness, _ = cls._read(path, include_body=False)
        if witness.sha256 != expected_sha256:
            raise ValueError("已核发布指针的原字节摘要变化")
        return witness

    def is_current(self) -> bool | Unknown:
        try:
            current = self.observe(self.path)
        except (OSError, ValueError) as exc:
            return Unknown(f"无法核验发布指针文件代: {exc}")
        return self.identity == current.identity

    def to_record(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "identity": list(self.identity) if self.identity is not None else None,
            "sha256": self.sha256,
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> PublicationDigest:
        path = Path(record["path"])
        identity = record["identity"]
        sha256 = record["sha256"]
        if (
            not path.is_absolute()
            or not isinstance(identity, list)
            or len(identity) != 5
            or any(type(value) is not int for value in identity)
            or identity[1] <= 0
            or not isinstance(sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", sha256) is None
        ):
            raise ValueError("原发布授权缺可核文件代与摘要")
        return cls(path, (identity[0], identity[1], identity[2], identity[3], identity[4]), sha256)


@dataclass(frozen=True)
class DatabaseVersion:
    connection_id: str
    value: int


class DatabaseVersions:
    """以宿主独占的同一只读连接观察 SQLite 提交，重启或换库后旧代不可续用。"""

    def __init__(self) -> None:
        self._lock = Lock()
        self._closed = False
        self._db: tuple[Path, tuple[int, ...], str, sqlite3.Connection] | None = None

    def close(self) -> None:
        self._closed = True
        if self._lock.acquire(blocking=False):
            try:
                self._disconnect()
            finally:
                self._lock.release()

    def _disconnect(self) -> None:
        if self._db is not None:
            self._db[3].close()
            self._db = None

    def observe(self, path: Path) -> DatabaseVersion | None | Unknown:
        return self._read(path=path)

    def is_current(self, expected: DatabaseVersion) -> bool:
        current = self._read(connection_id=expected.connection_id)
        # 读值未知没有沿用原版本的资格，调用方保留原认领并等复验。
        return isinstance(current, DatabaseVersion) and current == expected

    def _read(
        self, *, path: Path | None = None, connection_id: str | None = None
    ) -> DatabaseVersion | None | Unknown:
        if not self._lock.acquire(blocking=False):
            return Unknown("SQLite 数据版本观察连接忙")
        try:
            if self._closed:
                return None
            if path is not None:
                self._open_if_needed(path)
            db = self._db
            if db is None or (connection_id is not None and connection_id != db[2]):
                return None
            if _regular_file(db[0].stat())[:2] != db[1]:
                return None
            with closing(db[3].execute("PRAGMA data_version")) as cursor:
                row = cursor.fetchone()
            if row is None:
                return Unknown("SQLite 没有返回数据版本")
            if _regular_file(db[0].stat())[:2] != db[1]:
                return None
            return DatabaseVersion(db[2], row[0])
        except (OSError, ValueError, sqlite3.Error) as exc:
            return Unknown(f"无法核验 SQLite 数据版本: {exc}")
        finally:
            self._lock.release()
            if self._closed:
                self.close()

    def _open_if_needed(self, path: Path) -> None:
        if not path.is_absolute():
            raise ValueError("题材数据库没有绝对路径")
        identity = _regular_file(path.stat())[:2]
        if self._db is not None and self._db[:2] == (path, identity):
            return
        self._disconnect()
        connection = sqlite3.connect(
            path.as_uri() + "?mode=ro", uri=True, timeout=0, check_same_thread=False
        )
        try:
            if _regular_file(path.stat())[:2] != identity:
                raise ValueError("题材数据库在打开期间换版")
        except (OSError, ValueError):
            connection.close()
            raise
        self._db = (path, identity, uuid.uuid4().hex, connection)


@dataclass(frozen=True)
class DispatchGate:
    """唯一输入读取方给出的证据；进程活心跳本身不构成 ready。"""

    status: str
    reason: str = ""
    evidence: Mapping[str, Any] = field(default_factory=dict)
    publications: tuple[PublicationDigest, ...] = ()
    input_expires_at: datetime | None = None
    database_version: DatabaseVersion | None = None
    cache_unready: bool = True

    def publications_current(self) -> bool:
        return all(publication.is_current() is True for publication in self.publications)

    def inputs_expired(self, at: datetime) -> bool:
        return self.input_expires_at is not None and at >= self.input_expires_at

    def observations_current(self, versions: DatabaseVersions | None) -> bool:
        return self.publications_current() and (
            self.database_version is None
            or (versions is not None and versions.is_current(self.database_version))
        )

    def claim_binding(self, day: date, deadline: datetime, manifest_sha256: str) -> dict | None:
        if (
            not self.publications
            and self.input_expires_at is None
            and self.database_version is None
        ):
            return None
        version = self.database_version
        return {
            "business_day": day.isoformat(),
            "deadline": deadline.isoformat(),
            "manifest_sha256": manifest_sha256,
            "publications": [publication.to_record() for publication in self.publications],
            "input_expires_at": self.input_expires_at.isoformat()
            if self.input_expires_at
            else None,
            "database_version": [version.connection_id, version.value] if version else None,
        }


def needs_input_readiness(
    runtime: Mapping[str, Any], *, wrapped: bool, component_resume: bool
) -> bool:
    """补跑、财务补件和已登记的收据输入先核验，其他准点动作沿用原业务入口。"""
    if runtime.get("catchup", "never") == "bounded" or component_resume:
        return True
    return wrapped and _has_publication_contract(runtime)


def _has_publication_contract(runtime: Mapping[str, Any]) -> bool:
    contract = runtime.get("market_input", {})
    return isinstance(contract, Mapping) and contract.get("source") in (
        "publication_receipt",
        "registered_theme_receipt",
    )


def submit_claim(
    ledger: SlotLedger,
    task: str,
    slot: str,
    detail: Mapping[str, Any],
    launch: Callable[[str], Any],
    claim_guard: Callable[[], AbstractContextManager],
    *,
    wrapped: bool,
    expected_detail: str | None = None,
    before_pin: Callable[[sqlite3.Connection], project_schedule_rpc.SubmissionDenied | None]
    | None = None,
    before_launch: Callable[[], _BindingState] | None = None,
) -> str:
    """原子标记已进入可能提交的阶段，再调用 Windows。"""
    expected = (
        expected_detail
        if expected_detail is not None
        else json.dumps(detail, ensure_ascii=False, allow_nan=False)
    )
    attempted = dict(detail)
    attempted.pop("submission_pending", None)

    try:
        with claim_guard():
            raw = ledger.start_submission(
                task, slot, expected, attempted, wrapped=wrapped, before_pin=before_pin
            )
            if isinstance(raw, project_schedule_rpc.SubmissionDenied):
                return raw.outcome
            if raw is None:
                return "waiting: 原认领已推进或本任务名仍有未决请求"
    except (OSError, sqlite3.Error, SubmissionUnavailable) as exc:
        return f"waiting: 提交围栏不可用，原认领尚未提交: {exc}"

    if before_launch is not None and (state := before_launch()) != "valid":
        waiting = _WAIT_BY_STATE.get(state)
        try:
            reverted = _revert_unattempted_submission(
                ledger,
                task,
                slot,
                raw,
                expected,
                wrapped=wrapped,
                reason=None if waiting else _UNATTEMPTED,
            )
        except (OSError, sqlite3.Error) as exc:
            return f"unknown: Windows 尚未调用，原请求占用无法结清: {exc}"
        if not reverted:
            return "unknown: Windows 尚未调用，原请求或槽身份已变化"
        return waiting or f"missed: {_UNATTEMPTED}"

    if not wrapped:
        request = project_schedule_rpc.native_scheduled_request(task, slot, attempted)
        return project_schedule_rpc.run_native_windows_request(ledger, request, launch)

    outcome = "submitted"
    try:
        if launch(project_schedule_rpc._record_task_name(attempted) or task) is False:
            raise RuntimeError("Windows 未确认接受请求")
    except Exception as exc:
        attempted["submission_error"] = str(exc)
        outcome = f"unknown: {exc}"
    if outcome == "submitted":
        ledger.acknowledge_windows_request(attempted)
    status = outcome.split(":", 1)[0]
    if ledger.transition(
        task,
        slot,
        ("claimed",),
        status,
        json.dumps(attempted, ensure_ascii=False, allow_nan=False),
        expected_detail=raw,
    ):
        return outcome
    actual = ledger.read(task, slot)
    if actual is None:
        return "unknown: 原槽状态不可核"
    try:
        owner = json.loads(actual[1])
    except ValueError:
        return "unknown: 原槽调用身份不可核"
    if (
        not isinstance(owner, dict)
        or project_schedule_rpc._identity(owner) != project_schedule_rpc._identity(detail)
        or project_schedule_rpc.windows_task_name_key(project_schedule_rpc._record_task_name(owner))
        != project_schedule_rpc.windows_task_name_key(
            project_schedule_rpc._record_task_name(detail)
        )
    ):
        return "unknown: 原槽调用身份已变化"
    return actual[0]


def _revert_unattempted_submission(
    ledger: SlotLedger,
    task: str,
    slot: str,
    pinned: str,
    original_claim: str,
    *,
    wrapped: bool,
    reason: str | None,
) -> bool:
    """仅撤回本调用亲自确认尚未发出的请求，保留并发或已消费请求。"""
    original = json.loads(original_claim)
    identity = project_schedule_rpc._identity(original)
    if is_unknown(identity) or identity[:2] != (task, slot):
        return False
    if original.get("submission_pending") is not True:
        return False
    physical = project_schedule_rpc._record_task_name(original)
    status, next_raw = "claimed", original_claim
    if reason is not None:
        original.pop("submission_pending")
        original.update(reason=reason, not_started=True)
        status = "missed"
        next_raw = json.dumps(original, ensure_ascii=False, allow_nan=False)
    with ledger._connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        current = conn.execute(
            "SELECT status,detail FROM schedule_slots WHERE task=? AND slot=?", (task, slot)
        ).fetchone()
        if current != ("claimed" if wrapped else "unknown", pinned):
            return False
        if not project_schedule_rpc.binding_matches(
            conn, task, physical
        ) or not project_schedule_rpc.transition_allowed(conn, task, slot, status, None):
            return False
        removed = conn.execute(
            "DELETE FROM schedule_windows_requests WHERE task=? AND slot=? "
            "AND registration_id=? AND invocation_id=? AND physical_task_key=? AND kind=? "
            "AND rpc_accepted=0 AND wrapper_claimed=0 AND native_result IS NULL AND rpc_error IS NULL",
            (
                *identity,
                project_schedule_rpc.windows_task_name_key(physical),
                "wrapped" if wrapped else "native",
            ),
        ).rowcount
        if removed != 1:
            return False
        conn.execute(
            "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=?",
            (status, next_raw, task, slot),
        )
        return True


def _binding_state(
    binding: object,
    scheduled: datetime,
    deadline: datetime,
    manifest: str,
    clock: Callable[[], datetime],
    versions: DatabaseVersions | None,
    *,
    required: bool,
) -> _BindingState:
    try:
        day = scheduled.astimezone(CN_TZ).date()
        expires, database_changed = deadline, False
        publication_pending = False
        if binding is not None or required:
            if (
                not isinstance(binding, Mapping)
                or binding["business_day"] != day.isoformat()
                or datetime.fromisoformat(binding["deadline"]) != deadline
                or binding["manifest_sha256"] != manifest
                or not binding["publications"]
            ):
                return "invalid"
            for ref in binding["publications"]:
                current = PublicationDigest.from_record(ref).is_current()
                if current is False:
                    return "invalid"
                publication_pending |= is_unknown(current)
            if not publication_pending and (raw_version := binding["database_version"]) is not None:
                connection_id, value = raw_version
                database_changed = versions is None or not versions.is_current(
                    DatabaseVersion(connection_id, value)
                )
            if (raw_expiry := binding["input_expires_at"]) is not None:
                expires = min(deadline, datetime.fromisoformat(raw_expiry))
        checked = clock()
        if checked.tzinfo is None or checked.astimezone(CN_TZ).date() != day or checked >= expires:
            return "invalid"
        if checked < scheduled:
            return "before_slot"
        if publication_pending:
            return "publication_pending"
        return "refresh" if database_changed else "valid"
    except (KeyError, TypeError, ValueError):
        return "invalid"


def runner_binding_valid(
    binding: object, scheduled: datetime, deadline: datetime, manifest: str, clock: Callable
) -> bool:
    """runner 跨进程复核派发器绑定（A-03 步骤 3）：与派发前同一判据，只认 valid。

    runner 没有派发器独占的 SQLite 观察连接，带数据库版本的授权在此恒为 refresh（不成立）。
    """
    state = _binding_state(binding, scheduled, deadline, manifest, clock, None, required=True)
    return state == "valid"


@dataclass(frozen=True)
class ClaimSubmitter:
    ledger: SlotLedger
    launch: Callable[[str], bool | None]
    guard: Callable[[], AbstractContextManager]
    registration_id: str
    manifest: str
    clock: Callable[[], datetime]
    throttle: ReadinessThrottle | None
    readiness: Callable[[str, Mapping[str, Any], date, datetime], DispatchGate] | None

    @property
    def versions(self) -> DatabaseVersions | None:
        return self.throttle.database_versions if self.throttle is not None else None

    def requires_binding(self, runtime: Mapping[str, Any], wrapped: bool, component: bool) -> bool:
        return bool(self.manifest) and (
            component or (wrapped and _has_publication_contract(runtime))
        )

    def readiness_key(
        self,
        task: str,
        window: SlotWindow,
        deadline: datetime,
        physical: str,
        record: str | Mapping[str, Any] | None,
        primary: tuple[str, str, str] | None = None,
    ) -> ReadinessKey:
        return ReadinessKey(
            task,
            window.slot,
            window.scheduled.date(),
            (self.registration_id, self.manifest),
            (window.scheduled, window.deadline),
            deadline,
            physical,
            record if isinstance(record, str) else recovery_identity(record),
            primary,
        )

    def missed(
        self, paused: str | None, existing: tuple[str, str] | None, task: str, window: SlotWindow
    ) -> tuple[str, str]:
        """未认领过窗 missed 并入本进程对该槽的最后观测（A-12）；仍可被前缀识别。"""
        detail, outcome = unclaimed_missed(paused, existing)
        seen = None if self.throttle is None else self.throttle.last_observation(task, window)
        if seen is None:
            return detail, outcome
        sep = "；" if MISSED_UNREADY_REASON_SEP in detail else MISSED_UNREADY_REASON_SEP
        return f"{detail}{sep}派发器观测: {seen}", outcome  # outcome 形状保持不变

    def note_in_flight(self, task: str, slot: str, existing: tuple[str, str] | None) -> None:
        """A-03 步骤 2（按 R4 建议裁决，已由用户采纳）：截止前核验在途写账本 waiting 行。

        满整分钟才写、跨整分钟才改写，绝不当就绪；容量不足未提交不算在途；已有上次业务结论
        保留原因不覆盖。诊断写入失败（锁忙、SQLite 错误）只记日志：不改判本拍、不记锁观测。
        """
        if self.throttle is None or keeps_prior_conclusion(existing):
            return
        try:  # 未满一分钟或本分钟已写则不去抢注册/提交锁
            waiting = self.throttle.in_flight_waiting(task, slot)
            if waiting is not None and observed_detail(existing) != waiting:
                with self.guard():
                    self.ledger.observe(task, slot, "waiting", waiting)
        except (OSError, sqlite3.Error, SubmissionUnavailable, TypeError, ValueError) as exc:
            _LOG.info("核验在途诊断行未写入，下一拍重试: %s %s %s", task, slot, exc)

    def bind(
        self, detail: dict[str, Any], gate: DispatchGate, day: date, deadline: datetime
    ) -> None:
        binding = gate.claim_binding(day, deadline, self.manifest)
        if binding is None:
            detail.pop(_AUTHORIZATION, None)
        else:
            detail[_AUTHORIZATION] = binding

    def submit(
        self,
        task: str,
        slot: str,
        detail: Mapping[str, Any],
        *,
        wrapped: bool,
        scheduled: datetime,
        deadline: datetime,
        binding_required: bool,
        expected_detail: str | None = None,
        validate_recovery: RecoveryValidator | None = None,
    ) -> str:
        """取得写权后和实际调用前各复核一次原启动窗口与输入授权。"""
        raw = (
            expected_detail
            if expected_detail is not None
            else json.dumps(detail, ensure_ascii=False, allow_nan=False)
        )

        def current_state() -> _BindingState:
            if validate_recovery is not None:
                try:
                    if validate_recovery(self.clock(), detail).entry_deadline != deadline:
                        raise ValueError("同槽恢复截止变化")
                except (AttributeError, KeyError, TypeError, ValueError):
                    return "invalid"
            return self._state(detail, scheduled, deadline, binding_required)

        def before_pin(conn: sqlite3.Connection) -> project_schedule_rpc.SubmissionDenied | None:
            state = current_state()
            if state == "valid":
                return None
            if waiting := _WAIT_BY_STATE.get(state):
                return project_schedule_rpc.SubmissionDenied(waiting)
            return self._deny_unattempted(conn, task, slot, raw)

        return submit_claim(
            self.ledger,
            task,
            slot,
            detail,
            self.launch,
            self.guard,
            wrapped=wrapped,
            expected_detail=raw,
            before_pin=before_pin,
            before_launch=current_state,
        )

    def _state(
        self, detail: Mapping[str, Any], scheduled: datetime, deadline: datetime, required: bool
    ) -> _BindingState:
        return _binding_state(
            detail.get(_AUTHORIZATION),
            scheduled,
            deadline,
            self.manifest,
            self.clock,
            self.versions,
            required=required,
        )

    @staticmethod
    def _deny_unattempted(
        conn: sqlite3.Connection, task: str, slot: str, raw: str
    ) -> project_schedule_rpc.SubmissionDenied:
        reason = _UNATTEMPTED
        pending = json.loads(raw)
        physical = pending.get("physical_task_name", task)
        if (
            pending.get("submission_pending") is not True
            or not project_schedule_rpc.transition_allowed(conn, task, slot, "missed", None)
            or project_schedule_rpc.requests(conn, physical_task_name=physical)
        ):
            return project_schedule_rpc.SubmissionDenied(f"waiting: {reason}")
        pending.update(reason=reason, not_started=True)
        pending.pop("submission_pending")
        changed = conn.execute(
            "UPDATE schedule_slots SET status='missed',detail=? WHERE task=? AND slot=? "
            "AND status='claimed' AND detail=?",
            (json.dumps(pending, ensure_ascii=False, allow_nan=False), task, slot, raw),
        ).rowcount
        status = "missed" if changed == 1 else "waiting"
        return project_schedule_rpc.SubmissionDenied(f"{status}: {reason}")

    def resume(
        self,
        task: str,
        slot: str,
        raw: str,
        current: datetime,
        spec: Mapping[str, Any],
        *,
        wrapped: bool,
        binding_required: bool,
        validate: RecoveryValidator,
    ) -> str | None | Unknown:
        try:
            pending = json.loads(raw)
            if (
                not isinstance(pending, dict)
                or pending.get("submission_pending") is not True
                or (pending.get("registration_id"), pending.get("task_id"), pending.get("slot"))
                != (self.registration_id, task, slot)
            ):
                return None
            recovery = recovery_detail(raw)
            if is_unknown(recovery):
                return recovery
            window = validate(current, pending)
            if recovery is not None:
                self._check_recovery_identity(pending, wrapped)
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            _LOG.debug("旧 claimed 证据不可核，保留原槽位：%s", exc)
            return Unknown(f"原认领证据不可核: {exc}")
        deadline = window.entry_deadline if recovery is not None else window.deadline
        # 已通过原失败排空与同槽授权核验的包裹动作，沿原入口在 runner 复核业务输入。
        binding_required = binding_required and recovery is None
        validate_recovery = validate if recovery is not None else None
        if current >= deadline and pending.get(_AUTHORIZATION) is None and not binding_required:
            return None
        state = self._state(pending, window.scheduled, deadline, binding_required)
        if state == "publication_pending":
            return _PUBLICATION_PENDING
        if state == "refresh":
            return self._refresh(
                task,
                slot,
                raw,
                pending,
                current,
                window,
                deadline,
                spec,
                wrapped,
                binding_required,
                validate_recovery,
            )
        return self.submit(
            task,
            slot,
            pending,
            wrapped=wrapped,
            scheduled=window.scheduled,
            deadline=deadline,
            binding_required=binding_required,
            expected_detail=raw,
            validate_recovery=validate_recovery,
        )

    @staticmethod
    def _check_recovery_identity(pending: Mapping[str, Any], wrapped: bool) -> None:
        invocation_id = pending.get("invocation_id")
        if (
            not wrapped
            or pending.get("manual_approval") is not None
            or pending.get("started_at")
            or not isinstance(invocation_id, str)
            or not invocation_id.strip()
            or invocation_id == pending["recovery_authorization"]["previous_invocation_id"]
        ):
            raise ValueError("原同槽恢复身份不可核")

    def _refresh(
        self,
        task: str,
        slot: str,
        raw: str,
        pending: Mapping[str, Any],
        current: datetime,
        window: SlotWindow,
        deadline: datetime,
        spec: Mapping[str, Any],
        wrapped: bool,
        binding_required: bool,
        validate_recovery: RecoveryValidator | None,
    ) -> str:
        if self.throttle is None or self.readiness is None:
            return _REFRESH_PENDING
        day = current.date()
        key = self.readiness_key(
            task, window, deadline, pending.get("physical_task_name", task), raw
        )
        try:
            gate = self.throttle.check(key, self.clock(), partial(self.readiness, task, spec, day))
        except Exception as exc:  # 单次只读核验错误保留原槽并继续同拍其他任务。
            _LOG.warning("原认领输入重新核验失败（%s %s）: %s", task, slot, exc)
            return _REFRESH_PENDING
        if gate is None or gate.status != "ready" or gate.database_version is None:
            return _REFRESH_PENDING
        renewed = gate.claim_binding(day, deadline, self.manifest)
        previous = pending[_AUTHORIZATION]
        if renewed is None or any(
            renewed[key] != previous[key] for key in ("publications", "input_expires_at")
        ):
            return _REFRESH_PENDING
        updated = {**pending, "input_evidence": dict(gate.evidence), _AUTHORIZATION: renewed}
        return self.submit(
            task,
            slot,
            updated,
            wrapped=wrapped,
            scheduled=window.scheduled,
            deadline=deadline,
            binding_required=binding_required,
            expected_detail=raw,
            validate_recovery=validate_recovery,
        )


def recovery_identity(recovery: Mapping[str, Any] | None) -> str | None:
    if recovery is None:
        return None
    return json.dumps(
        {key: value for key, value in recovery.items() if key != "dispatch_observation"},
        sort_keys=True,
        allow_nan=False,
    )


def narrow_window(scheduled: datetime, deadline: datetime) -> bool:
    """启动窗是否属窄窗（核验预留执行位与探测失败重探共用同一口径）。"""
    return (deadline - scheduled).total_seconds() <= _NARROW_WINDOW_S


@dataclass(frozen=True)
class ReadinessKey:
    task_id: str
    slot: str
    business_day: date
    registration: tuple[str, str]  # 登记身份与已核清单摘要
    nominal_window: tuple[datetime, datetime]
    deadline: datetime
    physical_name: str
    recovery_record: str | None
    primary_record: tuple[str, str, str] | None

    @property
    def narrow(self) -> bool:
        scheduled, normal_deadline = self.nominal_window
        return narrow_window(scheduled, max(self.deadline, normal_deadline))

    @property
    def task_slot(self) -> tuple[str, str]:
        return self.task_id, self.slot

    def in_window(self, at: datetime) -> bool:
        return (
            at.tzinfo is not None
            and at.astimezone(CN_TZ).date() == self.business_day
            and at < self.deadline
        )


@dataclass(frozen=True)
class _ReadinessResult:
    gate: DispatchGate
    started_at: datetime
    finished_at: datetime
    finished: float
    elapsed: float


@dataclass
class _PendingProbe:
    future: Future[_ReadinessResult | None]
    reserved: bool
    discarded: bool = False


class ReadinessThrottle(SlotObservations):
    """宿主轮询单飞核验，ready 只交付一次，未就绪结论按实测耗时退避。"""

    def __init__(self, clock: Callable[[], datetime], *, heartbeat_s: float) -> None:
        super().__init__()  # A-12 / A-03 步骤 2 的槽位观测，不参与放行
        self._clock = clock
        self._heartbeat_s = heartbeat_s
        self._pending: dict[ReadinessKey, _PendingProbe] = {}
        self._last: dict[ReadinessKey, tuple[float, float, DispatchGate]] = {}
        self.database_versions = DatabaseVersions()
        # 在途总数不超过 worker 数。另留同等队列空间给关闭哨兵，退出时无需等 I/O。
        self._executor = BoundedThreadPoolExecutor(
            max_workers=_WORKERS,
            max_queue_size=2 * _WORKERS,
            thread_name_prefix="schedule_readiness",
        )
        self._reserved = BoundedThreadPoolExecutor(
            max_workers=1, max_queue_size=2, thread_name_prefix="schedule_readiness_narrow"
        )

    def close(self) -> None:
        for probe in self._pending.values():
            probe.future.cancel()
        self._pending.clear()
        self._last.clear()
        self._executor.shutdown(wait=False)
        self._reserved.shutdown(wait=False)
        self.database_versions.close()

    def invalidate(self) -> None:
        """登记暂停时撤销旧结果，仍在读的工作继续计入容量。"""
        self._last.clear()
        for probe in self._pending.values():
            probe.discarded = True

    def maintain(self, at: datetime, registration: tuple[str, str]) -> None:
        self.prune_observations(at)
        tick = monotonic()
        for key, probe in list(self._pending.items()):
            if key.registration != registration or not key.in_window(at):
                probe.discarded = True
            if probe.discarded and probe.future.done():
                del self._pending[key]
        for key, (expires, _, _) in list(self._last.items()):
            if expires <= tick or key.registration != registration or not key.in_window(at):
                del self._last[key]

    def check(
        self, key: ReadinessKey, at: datetime, compute: Callable[[datetime], DispatchGate]
    ) -> DispatchGate | None:
        """提交后台核验或消费已完成结果，挂起和容量不足时立即返回。"""
        gate = self._check(key, at, compute)
        in_flight = gate is None and any(  # 只有真在读才算在途；容量不足未提交不算
            prior.task_slot == key.task_slot and not probe.future.done()
            for prior, probe in self._pending.items()
        )
        self.note_check(key.task_slot, at, in_flight=in_flight)
        return gate

    def _check(
        self, key: ReadinessKey, at: datetime, compute: Callable[[datetime], DispatchGate]
    ) -> DispatchGate | None:
        if not key.in_window(at):
            return None
        self.maintain(at, key.registration)
        for prior, pending in self._pending.items():
            if prior != key and prior.task_slot == key.task_slot:
                pending.discarded = True
                if not pending.future.done():
                    return None
        remaining = (key.deadline - at).total_seconds()
        cached = self._last.get(key)
        if cached is not None and remaining > cached[1] and self._unready_current(cached[2], at):
            return cached[2]
        self._last.pop(key, None)
        probe = self._pending.get(key)
        if probe is not None:
            if not probe.future.done():
                return None
            del self._pending[key]
            if not probe.discarded:
                result = probe.future.result()
                if (
                    result is not None
                    and result.started_at <= result.finished_at <= at
                    and (result.gate.status == "ready" or self._unready_current(result.gate, at))
                ):
                    return self._accept(key, at, result)
        self._submit(key, compute)
        return None

    def _unready_current(self, gate: DispatchGate, at: datetime) -> bool:
        return gate.observations_current(self.database_versions) and not gate.inputs_expired(at)

    def _submit(self, key: ReadinessKey, compute: Callable[[datetime], DispatchGate]) -> None:
        running = [item for item in self._pending.values() if not item.future.done()]
        reserved = key.narrow and not any(item.reserved for item in running)
        if not reserved and sum(not item.reserved for item in running) >= _WORKERS:
            return
        executor = self._reserved if reserved else self._executor
        future: Future[_ReadinessResult | None] = Future()
        if executor.submit(self._run, key, compute, future):
            self._pending[key] = _PendingProbe(future, reserved)

    def _run(
        self,
        key: ReadinessKey,
        compute: Callable[[datetime], DispatchGate],
        future: Future[_ReadinessResult | None],
    ) -> None:
        if not future.set_running_or_notify_cancel():
            return
        try:
            started_at = self._clock()
            if not key.in_window(started_at):
                future.set_result(None)
                return
            started = monotonic()
            gate = compute(started_at)
            finished = monotonic()
            finished_at = self._clock()
            result = (
                _ReadinessResult(gate, started_at, finished_at, finished, finished - started)
                if key.in_window(finished_at)
                else None
            )
        except Exception as exc:  # 交给宿主沿原合同记输入不可得
            future.set_exception(exc)
        else:
            future.set_result(result)

    def _accept(self, key: ReadinessKey, at: datetime, result: _ReadinessResult) -> DispatchGate:
        gate = result.gate
        if gate.status in {"waiting", "blocked"} and gate.cache_unready:
            # 预留一次实测长度的重验和派发心跳；短窗口内恢复逐拍核验。
            reserve = max(_RECHECK_MIN_S, result.elapsed + self._heartbeat_s)
            interval = min(
                _RECHECK_MAX_S,
                max(_RECHECK_MIN_S, _RECHECK_FACTOR * result.elapsed),
                (key.deadline - result.finished_at).total_seconds() - reserve,
            )
            if interval > 0 and (key.deadline - at).total_seconds() > reserve:
                self._last[key] = (result.finished + interval, reserve, gate)
                if result.elapsed >= _RECHECK_MIN_S:
                    _LOG.warning(
                        "输入核验耗时 %.1fs（%s %s → %s），%.0fs 内复用该结论",
                        result.elapsed,
                        key.task_id,
                        key.slot,
                        gate.status,
                        interval,
                    )
        return gate
