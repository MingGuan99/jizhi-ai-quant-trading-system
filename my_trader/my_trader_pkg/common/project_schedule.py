"""按北京时间解释任务清单；Windows 仅保管执行动作和保活入口。"""

from __future__ import annotations

import logging
import sqlite3
import json
import hashlib
import math
import uuid
import tomllib
from collections.abc import Mapping as _MappingABC
from contextlib import AbstractContextManager, closing, contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from functools import partial
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping

from my_trader_pkg.common import project_schedule_ledger, project_schedule_rpc
from my_trader_pkg.common import project_schedule_readiness
from my_trader_pkg.common.project_schedule_ledger import (
    MISSED_UNREADY_REASON_SEP,
    PAUSED_OUTCOME_PREFIX,
    RECOVERY_BINDING_KEYS as _RECOVERY_BINDING_KEYS,
    UNCLAIMED_MISSED_DETAILS,
    recovery_detail,
    retry_takeover_of,
    source_overlap_blocker,
    unclaimed_missed_detail,
)
from my_trader_pkg.common.project_schedule_rpc import (
    SubmissionUnavailable,
    submit_claim as submit_claim,
)
from my_trader_pkg.common.project_schedule_orphans import OrphanRequestLedger
from my_trader_pkg.common.project_schedule_readiness import DispatchGate as DispatchGate
from my_trader_pkg.common.next_session import weekly_slot_due
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.common.project_completion_evidence import (
    ACCEPTED_UNVERIFIED,
    completion_evidence,
    completion_evidence_state,
    failed_attempt_is_drained,
    submitted_slot_state,
)

_LOG = logging.getLogger(__name__)

# 兼容既有 `from project_schedule import ...` 的再导出面；实现已抽到独立模块。
_COMPLETION_EVIDENCE_REEXPORTS = (
    ACCEPTED_UNVERIFIED,
    completion_evidence_state,
    submitted_slot_state,
)

_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
REGISTRATION_RECEIPT = "project_scheduler_registration.json"
EXECUTION_CONTRACT_VERSION = 2
MARKET_COMPONENT_KEY = "market_component_resume"
MARKET_PRIMARY = "mynautilustrader_intel_market_data_sync"
MARKET_RETRY = f"{MARKET_PRIMARY}_retry"
MARKET_TERMINAL_KEY = "market_sync_terminal"
#: 注册收据把所有任务写成禁用（例如把运行期临时禁用态快照成永久禁用）时的显式阻断项。
#: 必须炸响而不是返回空：2026-11-20 15:40 生产链因此整轮静默未派发。
ALL_DISABLED_DISPATCH_CONTROL = "blocked: 所有任务登记为禁用（疑似注册快照被临时禁用态污染）"
_SLOT_LOOKUP_SQL = "SELECT status, detail FROM schedule_slots WHERE task=? AND slot=?"


def claim_registration_lock(state: Path, *, wait_s: float = 0):
    """注册和派发共用单飞锁；实现与自持残留自愈见 ``project_schedule_control.claim_registration_lock``。"""
    from my_trader_pkg.common.project_schedule_control import (
        claim_registration_lock as _claim,
    )

    return _claim(state, wait_s=wait_s)


@contextmanager
def submission_guard(state: Path, *, wait_s: float = 0):
    """持久化认领与注册身份共用的围栏。"""
    lock, descriptor = claim_registration_lock(state, wait_s=wait_s)
    try:
        yield
    finally:
        lock.release(descriptor)


@dataclass(frozen=True)
class ExecutionProof:
    """同轮执行终态与业务产物证明；缺身份的成功不得抑制或授权晚批。"""

    state: str
    reason: str = ""
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SlotWindow:
    """当日唯一业务槽及最晚可启动边界，所有调用入口共用。"""

    slot: str
    scheduled: datetime
    deadline: datetime
    entry_deadline: datetime
    business_cutoff: datetime | None = None
    execution_deadline: datetime | None = None


def task_schedules(spec: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """同一任务的多个显式槽；原动作自身仍负责既有兜底条件。"""
    schedules: list[Mapping[str, Any]] = [spec]
    for extra in spec.get("additional_schedules", []):
        if not isinstance(extra, Mapping) or set(extra) != {"type", "days", "at"}:
            raise ValueError("附加排程必须显式且仅含 type/days/at")
        if extra["type"] != "weekly":
            raise ValueError("附加排程只支持显式周槽")
        schedules.append({**spec, **extra})
    return schedules


def requires_runner(spec: Mapping[str, Any]) -> bool:
    """有启动/业务截止的动作必须在 Windows 真正拉起时再验一次。"""
    if spec.get("type") == "once":
        return False
    runtime = spec.get("runtime", {})
    return bool(
        runtime.get("invocation_identity") == "required"
        or runtime.get("catchup") == "bounded"
        or runtime.get("start_deadline")
        or runtime.get("business_cutoff")
    )


def identity_only(spec: Mapping[str, Any]) -> bool:
    runtime = spec.get("runtime", {})
    return runtime.get("invocation_identity") == "required" and not (
        runtime.get("catchup") == "bounded"
        or runtime.get("start_deadline")
        or runtime.get("business_cutoff")
    )


def slot_window(spec: Mapping[str, Any], now: datetime) -> SlotWindow | None:
    """never 只允许当前槽，bounded 只补当日已声明且预算容纳的窗口。"""
    if now.tzinfo is None:
        raise ValueError("调度时刻必须带时区")
    now = now.astimezone(CN_TZ)
    if not spec.get("enabled", True) or spec["type"] == "once":
        return None
    runtime = spec.get("runtime", {})
    if runtime.get("calendar_policy") not in {None, "natural_day", "strict_trading"}:
        raise ValueError("未知日历策略")
    policy = runtime.get("catchup", "never")
    if policy not in {"never", "bounded"}:
        raise ValueError(f"未知补跑策略: {policy}")
    if spec["type"] == "minute":
        key = due_slot(spec, now)
        if key is None:
            return None
        scheduled = now.replace(second=0, microsecond=0)
    else:
        planned_time = time.fromisoformat(spec["at"])
        scheduled = datetime.combine(now.date(), planned_time, CN_TZ)
        key = due_slot(spec, scheduled)
        if key is None or now < scheduled:
            return None
    deadline = scheduled + timedelta(minutes=1)
    entry_deadline = datetime.combine(now.date() + timedelta(days=1), time.min, CN_TZ)
    if policy == "bounded":
        if runtime.get("retry_kind") != "rerunnable":
            raise ValueError("bounded 补跑必须明确可重跑")
        deadline = datetime.combine(
            now.date(), time.fromisoformat(runtime["catchup_deadline"]), CN_TZ
        )
        entry_deadline = deadline
    if runtime.get("start_deadline"):
        start_limit = datetime.combine(
            now.date(), time.fromisoformat(runtime["start_deadline"]), CN_TZ
        )
        start_limit += timedelta(seconds=float(runtime.get("scheduler_jitter_s", 0)))
        deadline = min(deadline, start_limit)
        entry_deadline = min(entry_deadline, start_limit)
    cutoff = None
    cutoff_values = []
    for cutoff_key in ("business_cutoff", "window_end"):
        value = runtime.get(cutoff_key)
        if value:
            try:
                cutoff_values.append(
                    datetime.combine(now.date(), time.fromisoformat(str(value)), CN_TZ)
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{cutoff_key} 必须是 HH:MM[:SS]") from exc
    if cutoff_values:
        try:
            timeout_s = float(runtime["timeout_s"])
            grace_s = float(runtime.get("grace_s", 0))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("窗口截止必须声明 timeout_s/grace_s") from exc
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s 必须是正有限秒数")
        if not math.isfinite(grace_s) or grace_s < 0:
            raise ValueError("grace_s 必须是非负有限秒数")
        cutoff = min(cutoff_values)
        budget = timeout_s + grace_s
        deadline = min(deadline, cutoff - timedelta(seconds=budget))
        entry_deadline = min(entry_deadline, cutoff - timedelta(seconds=budget))
    if "retry_limit" in runtime:
        retry_limit = runtime["retry_limit"]
        if type(retry_limit) is not int or retry_limit < 1:
            raise ValueError("retry_limit 必须是正整数")
    if "retry_cooldown_s" in runtime:
        try:
            cooldown_s = float(runtime["retry_cooldown_s"])
        except (TypeError, ValueError) as exc:
            raise ValueError("retry_cooldown_s 必须是有限秒数") from exc
        if not math.isfinite(cooldown_s) or cooldown_s < 0:
            raise ValueError("retry_cooldown_s 必须是非负有限秒数")
    if runtime.get("window_start"):
        scheduled = max(
            scheduled,
            datetime.combine(now.date(), time.fromisoformat(runtime["window_start"]), CN_TZ),
        )
        if now < scheduled:
            return None
    if deadline <= scheduled:
        raise ValueError("声明窗口无法容纳启动与完整执行预算")
    return SlotWindow(key, scheduled, deadline, entry_deadline, cutoff)


def validate_claim_window(
    spec: Mapping[str, Any], slot: str, now: datetime, record: Mapping[str, Any]
) -> SlotWindow:
    """准点认领与业务入口分开；原失败恢复只能消费同槽的显式有限授权。"""
    if now.tzinfo is None:
        raise ValueError("业务入口必须带时区")
    now = now.astimezone(CN_TZ)
    if record.get("manual_approval") is not None:  # 人工批复独立窗口；普通 claim 语义不变。
        from my_trader_pkg.common.manual_approval import validate_manual_approval_claim

        return validate_manual_approval_claim(spec, slot, now, record)
    stamp = datetime.fromisoformat(slot)
    if stamp.tzinfo is None or stamp.astimezone(CN_TZ).date() != now.date():
        raise ValueError("恢复或业务入口不能跨业务日")
    windows = [
        slot_window(schedule, stamp if schedule["type"] == "minute" else now)
        for schedule in task_schedules(spec)
    ]
    window = next((item for item in windows if item is not None and item.slot == slot), None)
    if window is None or now >= window.entry_deadline:
        raise ValueError("业务入口已超过原槽最晚启动点或业务日期失配")
    claimed_at = datetime.fromisoformat(record.get("scheduled_claimed_at", record["claimed_at"]))
    if claimed_at.tzinfo is None or not window.scheduled <= claimed_at < window.deadline:
        raise ValueError("本轮并非在原准点/补跑窗口内认领")
    authorization = record.get("recovery_authorization")
    if "previous_attempts" in record and authorization is None:
        raise ValueError("恢复历史缺少原授权，不能按首次槽提交")
    if authorization is not None:
        prior = record.get("previous_attempts", [])
        if (
            not isinstance(authorization, Mapping)
            or not isinstance(prior, list)
            or not prior
            or not isinstance(prior[-1], Mapping)
        ):
            raise ValueError("恢复授权或原执行历史结构非法")
        authorized = datetime.fromisoformat(authorization["authorized_at"])
        until = datetime.fromisoformat(authorization["authorized_until"])
        retry_claim = datetime.fromisoformat(record["claimed_at"])
        if (
            not prior
            or not failed_attempt_is_drained(prior[-1])
            or any(
                prior[-1].get(key) != record.get(key)
                for key in ("task_id", "slot", "registration_id")
            )
            or prior[-1].get("invocation_id") != authorization["previous_invocation_id"]
            or any(value.tzinfo is None for value in (authorized, until, retry_claim))
            or authorized.date() != now.date()
            or until.date() != now.date()
            or not authorized <= retry_claim <= now < until <= window.entry_deadline
            or type(authorization.get("retry_count")) is not int
            or authorization["retry_count"] < 1
        ):
            raise ValueError("同槽失败恢复授权已过期或原失败子树不可核")
        return SlotWindow(
            window.slot,
            window.scheduled,
            window.deadline,
            min(window.entry_deadline, until),
            window.business_cutoff,
        )
    return window


def validate_invocation_start(
    task_id: str,
    slot: str,
    now: datetime,
    *,
    root: Path | None = None,
    invocation_id: str | None = None,
    state_root: Path | None = None,
) -> SlotWindow:
    """原业务入口晚于宿主被调度时，再使用同一 TOML/槽算法核实际启动边界。"""
    app = root or Path(__file__).resolve().parents[2]
    manifest = (app / "configs/scheduled_tasks.toml").read_bytes()
    spec = tomllib.loads(manifest.decode("utf-8"))["tasks"][task_id]
    if invocation_id is None:
        windows = [slot_window(schedule, now) for schedule in task_schedules(spec)]
        window = next((item for item in windows if item is not None and item.slot == slot), None)
        if window is None:
            raise ValueError("业务槽或日期失配")
    if invocation_id is not None:  # 先核认领再解析窗口：人工批复允许跨到下一交易日 09:15
        state_raw = state_root if state_root is not None else env_str_raw("MT_TASK_STATE_ROOT", "")
        if not state_raw or not Path(state_raw).is_absolute():
            raise ValueError("受调度业务入口缺可信绝对状态根")
        state = Path(state_raw)
        receipt = json.loads((state / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
        if (
            receipt.get("execution_contract_version") != EXECUTION_CONTRACT_VERSION
            or receipt.get("manifest_sha256") != hashlib.sha256(manifest).hexdigest()
            or task_id not in receipt.get("tasks", [])
        ):
            raise ValueError("业务入口调度接管版本、清单摘要或任务绑定失配")
        if receipt.get("registration_state") != "committed":
            raise ValueError("业务入口注册事务尚未提交")
        row = SlotLedger.read_only(state / "data/project_schedule.sqlite", task_id, slot)
        if row is None or row[0] != "running":
            raise ValueError("业务入口没有本轮 running 调用")
        record = json.loads(row[1])
        if (
            not invocation_id
            or record.get("invocation_id") != invocation_id
            or record.get("task_id") != task_id
            or record.get("slot") != slot
            or record.get("registration_id") != receipt.get("registration_id")
        ):
            raise ValueError("业务入口 invocation/task/slot/registration 身份不一致")
        validated = validate_claim_window(spec, slot, now, record)
        if "execution_deadline" not in record:
            return validated
        deadline = record["execution_deadline"]
        if not isinstance(deadline, str):
            raise ValueError("账本执行期限结构非法")
        try:
            parsed_deadline = datetime.fromisoformat(deadline)
        except ValueError as exc:
            raise ValueError("账本执行期限不可解析") from exc
        if parsed_deadline.tzinfo is None:
            raise ValueError("账本执行期限必须带时区")
        if parsed_deadline <= now:
            raise ValueError("账本执行期限已过期")
        if validated.business_cutoff is not None and parsed_deadline > validated.business_cutoff:
            raise ValueError("账本执行期限超过业务截止")
        return replace(validated, execution_deadline=parsed_deadline)
    assert window is not None
    if now >= window.deadline:
        raise ValueError("业务入口已超过原槽最晚启动点")
    return window


def due_slot(spec: Mapping[str, Any], now: datetime) -> str | None:
    """仅匹配当前北京时间分钟；错过的槽位不隐式补跑。"""
    if now.tzinfo is None:
        raise ValueError("调度时刻必须带时区")
    now = now.astimezone(CN_TZ)
    if not spec.get("enabled", True):
        return None
    kind = spec["type"]
    if kind == "once":
        return None  # 人工任务不自动触发。
    if kind == "minute":
        interval = int(spec["interval"])
        if interval < 1 or 1440 % interval:
            raise ValueError("分钟周期必须为一天分钟数的正因数")
        phase = int(spec.get("minute_phase", 0))
        if not 0 <= phase < interval:
            raise ValueError("分钟相位必须小于周期且非负")
        if (now.hour * 60 + now.minute - phase) % interval:
            return None
    else:
        if kind not in {"daily", "weekly", "monthly", "quarterly"}:
            raise ValueError(f"不支持的排程类型: {kind}")
        if kind == "weekly" and not weekly_slot_due(spec, now):
            return None
        if kind in {"monthly", "quarterly"} and str(now.day) not in spec["days"].split(","):
            return None
        if kind == "quarterly" and _MONTHS[now.month - 1] not in spec["months"].split(","):
            return None
        if now.strftime("%H:%M") != spec["at"]:
            return None
    return now.strftime("%Y-%m-%dT%H:%M+08:00")


class SlotLedger(project_schedule_rpc.WindowsRequestLedger, OrphanRequestLedger):
    """提交前持久化槽位声明：重启、并发调度或校时回拨不重发同一槽位。"""

    def __init__(self, path: Path, *, busy_timeout_s: float = 5.0) -> None:
        self.path = path
        # 派发器主循环保持 5s 快速失败；包装入口须给更长等待（见 project_task_runner）。
        self.busy_timeout_s = busy_timeout_s
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schedule_slots ("
                "task TEXT NOT NULL, slot TEXT NOT NULL, status TEXT NOT NULL, detail TEXT NOT NULL, "
                "PRIMARY KEY(task, slot))"
            )
            project_schedule_rpc.create_rpc_table(conn)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=self.busy_timeout_s)
        try:
            conn.execute("PRAGMA synchronous=FULL")
            with conn:
                yield conn
        finally:
            conn.close()

    def claim(self, task: str, slot: str, detail: Mapping[str, Any] | None = None) -> bool:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if not project_schedule_rpc.record_binding_matches(conn, task, detail or {}):
                return False
            payload = json.dumps(detail or {}, ensure_ascii=False, allow_nan=False)
            inserted = conn.execute(
                "INSERT OR IGNORE INTO schedule_slots VALUES (?, ?, 'claimed', ?)",
                (task, slot, payload),
            ).rowcount
            if inserted:
                return True
            existing = conn.execute(_SLOT_LOOKUP_SQL, (task, slot)).fetchone()
            recovery = recovery_detail(existing[1]) if existing is not None else None
            if is_unknown(recovery):
                # 无法证明是普通首次认领，拒绝新 UUID 洗掉可能已授权的恢复记录
                return False
            if recovery is not None and any(
                (detail or {}).get(key) != recovery.get(key) for key in _RECOVERY_BINDING_KEYS
            ):
                return False  # 普通新 UUID 不能洗掉已授权恢复的历史和预算。
            return (
                conn.execute(
                    "UPDATE schedule_slots SET status='claimed', detail=? WHERE task=? AND slot=? "
                    "AND status IN ('waiting','blocked') AND NOT EXISTS ("
                    "SELECT 1 FROM schedule_windows_quarantined_slots q "
                    "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)",
                    (payload, task, slot),
                ).rowcount
                == 1
            )

    def read(self, task: str, slot: str) -> tuple[str, str] | None:
        with self._connect() as conn:
            return conn.execute(_SLOT_LOOKUP_SQL, (task, slot)).fetchone()

    @staticmethod
    def read_only(path: Path, task: str, slot: str) -> tuple[str, str] | None:
        """业务入口只读核验仍有启动权的调用。"""
        return project_schedule_rpc.read_slot_for_start(path, task, slot)

    @staticmethod
    def day_rows_read_only(
        path: Path, tasks: tuple[str, ...], day: date
    ) -> tuple[tuple[str, str, str, str], ...]:
        """同一只读快照中查询指定任务的原始槽账本。"""
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            return tuple(
                conn.execute(
                    "SELECT task,slot,status,detail FROM schedule_slots "
                    "WHERE task IN (SELECT value FROM json_each(?)) AND slot LIKE ? "
                    "ORDER BY task,slot DESC",
                    (
                        json.dumps(tasks, ensure_ascii=False, allow_nan=False),
                        f"{day.isoformat()}T%",
                    ),
                )
            )

    active_claims_read_only = staticmethod(project_schedule_rpc.active_claims_read_only)

    def observe(self, task: str, slot: str, status: str, detail: str) -> bool:
        """等待/阻断不占用提交权；已提交或未知的记录不可被随后扫描覆盖。"""
        with self._connect() as conn:
            existing = conn.execute(_SLOT_LOOKUP_SQL, (task, slot)).fetchone()
            if existing is None:
                return (
                    conn.execute(
                        "INSERT OR IGNORE INTO schedule_slots VALUES (?,?,?,?)",
                        (task, slot, status, detail),
                    ).rowcount
                    == 1
                )
            if existing[0] not in {"waiting", "blocked"}:
                return False
            recovery = recovery_detail(existing[1])
            if is_unknown(recovery):
                # 不可解析的历史可能仍含恢复授权，不得被新观测覆盖
                return False
            if recovery is not None:
                detail = json.dumps(
                    {
                        **recovery,
                        "dispatch_observation": {
                            "status": status,
                            "detail": detail,
                        },
                    },
                    ensure_ascii=False,
                    allow_nan=False,
                )
            elif status == "missed" and existing[0] == "waiting" and existing[1].strip():
                # missed 为终态：保留上一 waiting 原因定位断链，明细保持纯文本不改状态机语义。
                detail = f"{detail}{MISSED_UNREADY_REASON_SEP}{existing[1]}"
            if existing == (status, detail):
                return False
            return (
                conn.execute(
                    "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=? "
                    "AND status=? AND detail=? AND NOT EXISTS ("
                    "SELECT 1 FROM schedule_windows_quarantined_slots q "
                    "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)",
                    (status, detail, task, slot, *existing),
                ).rowcount
                == 1
            )

    def transition(
        self,
        task: str,
        slot: str,
        sources: tuple[str, ...],
        status: str,
        detail: str,
        *,
        expected_detail: str | None = None,
        confirmed_wrapper: Mapping[str, Any] | None = None,
    ) -> bool:
        if status == "completed":
            # fail-closed：无执行证据不得落 completed，也不确认任何 Windows 请求。
            try:
                completed_record = json.loads(detail)
            except (TypeError, ValueError):
                completed_record = {}
            if not isinstance(completed_record, dict):
                return False
            if not completion_evidence(completed_record)[0]:
                return False
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if not project_schedule_rpc.transition_allowed(
                conn, task, slot, status, confirmed_wrapper
            ):
                return False
            changed = (
                conn.execute(
                    "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=? "
                    "AND status IN (SELECT value FROM json_each(?)) AND (? IS NULL OR detail=?)",
                    (
                        status,
                        detail,
                        task,
                        slot,
                        json.dumps(sources, ensure_ascii=False, allow_nan=False),
                        expected_detail,
                        expected_detail,
                    ),
                ).rowcount
                == 1
            )

            if changed and confirmed_wrapper is not None:
                project_schedule_rpc.acknowledge_request(conn, confirmed_wrapper, claimed=True)
            return changed

    def unconfirmed_starts(self) -> list[tuple[str, str, str, str]]:
        with self._connect() as conn:
            return project_schedule_rpc.start_candidates(conn)

    def active_claim(self, task: str, day: date | None = None) -> tuple[str, str, str] | None:
        pattern = f"{day.isoformat()}T%" if day is not None else None
        with self._connect() as conn:
            return project_schedule_rpc.active_slot(conn, task, pattern)

    def overlap_blocker(self, task: str, today: date) -> tuple[str, str, str] | None:
        with self._connect() as conn:
            return project_schedule_ledger.overlap_blocker(conn, task, today)

    def reap_orphaned_running(self, task: str, day: date | None, now: datetime) -> bool:
        with self._connect() as conn:
            return project_schedule_ledger.reap_orphaned_running(conn, task, day, now)

    def latest(self, task: str, day: date) -> tuple[str, str, str] | None:
        with self._connect() as conn:
            return conn.execute(
                "SELECT slot,status,detail FROM schedule_slots WHERE task=? AND slot LIKE ? ORDER BY slot DESC LIMIT 1",
                (task, f"{day.isoformat()}T%"),
            ).fetchone()

    def claim_recovery(
        self,
        task: str,
        slot: str,
        expected_raw: str,
        registration_id: str,
        now: datetime,
        authorized_until: datetime,
        retry_limit: int,
        cooldown_s: float,
    ) -> Mapping[str, Any] | None:
        """同任务当日总额与同槽失败原子核验；历史保留，不复活未知旧所有者。"""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(_SLOT_LOOKUP_SQL, (task, slot)).fetchone()
            if row != ("failed", expected_raw):
                return None
            prior = json.loads(expected_raw)
            if (
                not project_schedule_rpc.record_binding_matches(conn, task, prior)
                or prior.get("registration_id") != registration_id
                or prior.get("task_id") != task
                or prior.get("slot") != slot
                or not prior.get("invocation_id")
                or not failed_attempt_is_drained(prior)
                or datetime.fromisoformat(prior["finished_at"]) > now
            ):
                return None
            if project_schedule_ledger.has_active_slot(conn, task):
                return None
            rows = conn.execute(
                "SELECT detail FROM schedule_slots WHERE task=? AND slot LIKE ?",
                (task, now.date().isoformat() + "T%"),
            ).fetchall()
            authorizations: list[Any] = []
            for (raw,) in rows:
                record = json.loads(raw)
                attempts = [*record.get("previous_attempts", []), record]
                authorizations.extend(
                    attempt["recovery_authorization"]
                    for attempt in attempts
                    if "recovery_authorization" in attempt
                )
            if len(authorizations) >= retry_limit:
                return None
            if (
                authorizations
                and (
                    now
                    - max(datetime.fromisoformat(item["authorized_at"]) for item in authorizations)
                ).total_seconds()
                < cooldown_s
            ):
                return None
            original = prior.get("scheduled_claimed_at", prior["claimed_at"])
            history = [
                *prior.get("previous_attempts", []),
                {key: value for key, value in prior.items() if key != "previous_attempts"},
            ]
            record = {
                "task_id": task,
                "slot": slot,
                "registration_id": registration_id,
                "submission_pending": True,
                "invocation_id": uuid.uuid4().hex,
                "claimed_at": now.isoformat(),
                "scheduled_claimed_at": original,
                "previous_attempts": history,
                "recovery_authorization": {
                    "authorized_at": now.isoformat(),
                    "authorized_until": authorized_until.isoformat(),
                    "retry_count": len(authorizations) + 1,
                    "previous_invocation_id": prior["invocation_id"],
                },
            }
            if "physical_task_name" in prior:
                record["physical_task_name"] = prior["physical_task_name"]
            changed = conn.execute(
                "UPDATE schedule_slots SET status='claimed',detail=? WHERE task=? AND slot=? "
                "AND status='failed' AND detail=? AND NOT EXISTS ("
                "SELECT 1 FROM schedule_windows_quarantined_slots q "
                "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)",
                (json.dumps(record, ensure_ascii=False, allow_nan=False), task, slot, expected_raw),
            ).rowcount
            return record if changed == 1 else None

    def unresolved(self) -> list[dict[str, str]]:
        """仍未取得显式终态的槽位，按槽位倒序取最近 100 条。"""
        with self._connect() as conn:
            return project_schedule_rpc.unresolved_slots(conn)

    def unresolved_split(self, today: date) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
        """未终态槽位按当日活动窗/历史遗留拆分（SCH-V2-04）。

        先取全量再拆分，避免历史行占满 LIMIT 窗口而掩盖当日 unknown；两桶各自
        限 100 条，历史只作披露，不影响当日健康。
        """
        with self._connect() as conn:
            rows = project_schedule_rpc.unresolved_slots(conn, limit=None)
        active, historical = project_schedule_rpc.split_unresolved_slots(rows, today)
        return active[:100], historical[:100]

    def finish(self, task: str, slot: str, status: str, detail: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE schedule_slots SET status=?, detail=? WHERE task=? AND slot=? "
                "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
                "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)",
                (status, detail, task, slot),
            )


#: 单任务台账行损坏/不可解析的局部错误；不得中止同拍其他任务（SCH-N09）。
_LOCAL_LEDGER_FAULTS = (ValueError, KeyError, TypeError)


def dispatch_due(
    tasks: Mapping[str, Mapping[str, Any]],
    now: datetime,
    ledger: SlotLedger,
    launch: Callable[[str], None],
    *,
    readiness: Callable[[str, Mapping[str, Any], date, datetime], DispatchGate] | None = None,
    readiness_throttle: project_schedule_readiness.ReadinessThrottle | None = None,
    execution_proof: Callable[[str, date, Mapping[str, Any]], ExecutionProof] | None = None,
    trading_day: Callable[[date], bool] | None = None,
    clock: Callable[[], datetime] | None = None,
    registration_id: str = "",
    manifest_sha256: str = "",
    windows_task_names: Mapping[str, str] | None = None,
    claim_guard: Callable[[], AbstractContextManager] = nullcontext,
    submission_pause: Callable[[str, Mapping[str, Any]], str | None] | None = None,
) -> dict[str, str]:
    """原窗口内提交一次，未知请求留待核；``submission_pause`` 给标识时只跳过提交阶段。"""
    outcomes = {}
    fresh_clock = clock or (lambda: now)
    submitter = project_schedule_readiness.ClaimSubmitter(
        ledger,
        launch,
        claim_guard,
        registration_id,
        manifest_sha256,
        fresh_clock,
        readiness_throttle,
        readiness,
    )
    if tasks and not any(spec.get("enabled", True) for spec in tasks.values()):
        _LOG.error("派发阻断：所有登记任务均为禁用，本轮不会派发任何槽位；请核对注册收据")
        return {"__control__": ALL_DISABLED_DISPATCH_CONTROL}

    def observe(task: str, slot: str, status: str, detail: str) -> bool:
        try:
            with claim_guard():
                return ledger.observe(task, slot, status, detail)
        except (OSError, SubmissionUnavailable) as exc:
            outcomes["__control__"] = f"waiting: 注册/提交锁不可得，本轮未认领: {exc}"
        return False

    for name, spec in (
        (name, schedule) for name, task in tasks.items() for schedule in task_schedules(task)
    ):
        current = fresh_clock()
        current = current.astimezone(CN_TZ) if current.tzinfo is not None else current
        try:
            window = slot_window(spec, current)
        except (KeyError, TypeError, ValueError) as exc:
            outcomes[name] = f"blocked: 排程合同无效: {exc}"
            continue
        if window is None:
            continue
        slot = window.slot
        physical_name = (windows_task_names or {}).get(name, name)
        try:
            if not ledger.windows_binding_matches(name, physical_name):
                outcomes[name] = "waiting: 本任务物理名称正在恢复或登记不匹配"
                continue
            ledger.reap_orphaned_running(name, None, current)
            existing = ledger.read(name, slot)
            runtime = spec.get("runtime", {})
            component_resume = MARKET_COMPONENT_KEY in runtime
            wrapped = requires_runner(spec)
            binding_required = submitter.requires_binding(runtime, wrapped, component_resume)
            paused = submission_pause(name, spec) if submission_pause is not None else None
            if existing is not None and existing[0] == "claimed" and paused is not None:
                outcomes[name] = f"{PAUSED_OUTCOME_PREFIX}{paused}"
            elif existing is not None and existing[0] == "claimed":
                outcome = submitter.resume(
                    name,
                    slot,
                    existing[1],
                    current,
                    spec,
                    wrapped=wrapped,
                    binding_required=binding_required,
                    validate=partial(validate_claim_window, spec, slot),
                )
                if outcome is not None and not is_unknown(outcome):
                    outcomes[name] = outcome
                continue
            if existing is not None and existing[0] not in {"waiting", "blocked"}:
                continue
            recovery = recovery_detail(existing[1]) if existing is not None else None
            if is_unknown(recovery):
                outcomes[name] = "blocked: 槽位历史不可解析，拒绝按首次认领派发"
                continue
            start_deadline = window.deadline
            if recovery is not None:
                try:
                    if recovery.get("registration_id") != registration_id or recovery.get(
                        "started_at"
                    ):
                        raise ValueError("恢复注册身份失配或本轮已经开始执行")
                    start_deadline = validate_claim_window(
                        spec, slot, current, recovery
                    ).entry_deadline
                except (KeyError, TypeError, ValueError) as exc:
                    observe(name, slot, "missed", f"原恢复授权不可继续: {exc}")
                    outcomes[name] = f"missed: 原恢复授权不可继续: {exc}"
                    continue
            if current >= start_deadline:
                missed_detail, missed_outcome = submitter.missed(paused, existing, name, window)
                if observe(name, slot, "missed", missed_detail):
                    outcomes[name] = missed_outcome
                continue
            if ledger.pending_windows_requests(physical_task_name=physical_name):
                outcomes[name] = "unknown: 本任务名仍有旧 Windows 请求待核"
                continue
            if runtime.get("calendar_policy") == "strict_trading":
                if trading_day is None:
                    if observe(name, slot, "blocked", "缺严格交易日读取方"):
                        outcomes[name] = "blocked: 缺严格交易日读取方"
                    continue
                try:
                    is_session = trading_day(current.date())
                except Exception as exc:
                    observe(name, slot, "blocked", f"严格日历不可得: {exc}")
                    outcomes[name] = f"blocked: 严格日历不可得: {exc}"
                    continue
                if not is_session:
                    observe(name, slot, "skipped", "非交易日")
                    outcomes[name] = "skipped: 非交易日"
                    continue
            retry_of = runtime.get("retry_of")
            primary = None
            takeover: dict[str, str] | None = None
            if retry_of:
                primary = ledger.latest(str(retry_of), current.date())
                takeover = retry_takeover_of(str(retry_of), runtime, primary)
                if (
                    takeover is None
                    and runtime.get("retry_requires_failure") is True
                    and (primary is None or primary[1] in {"waiting", "blocked", "missed"})
                ):
                    reason = "主槽没有已核失败调用，禁止重试冒充首次补跑"
                    if observe(name, slot, "waiting", reason):
                        outcomes[name] = f"waiting: {reason}"
                    continue
                if (
                    not component_resume
                    and primary is not None
                    and primary[1] not in {"waiting", "blocked", "missed"}
                ):
                    try:
                        record = json.loads(primary[2])
                    except (TypeError, ValueError):
                        record = {"record_error": "旧提交记录缺少可核身份"}
                    proof = (
                        execution_proof(str(retry_of), current.date(), record)
                        if execution_proof is not None
                        else ExecutionProof("unknown", "缺同轮执行与产物核验方")
                    )
                    proof = project_schedule_ledger.degraded_retry_proof(runtime, proof)
                    if proof.state == "succeeded":
                        observe(
                            name,
                            slot,
                            "superseded",
                            json.dumps(dict(proof.evidence), ensure_ascii=False, allow_nan=False),
                        )
                        outcomes[name] = "superseded: 主槽同轮产物已验证成功"
                        continue
                    if proof.state != "failed" or runtime.get("retry_kind") != "rerunnable":
                        if observe(name, slot, "waiting", f"主槽待核: {proof.reason}"):
                            outcomes[name] = f"waiting: 主槽待核: {proof.reason}"
                        continue
            if paused is not None:  # 人工暂停只跳过提交阶段，不写 waiting 行
                outcomes[name] = f"{PAUSED_OUTCOME_PREFIX}{paused}"
                continue
            try:
                if not project_schedule_readiness.needs_input_readiness(
                    runtime, wrapped=wrapped, component_resume=component_resume
                ):
                    gate = DispatchGate("ready", "准点动作沿用原业务入口门控")
                elif readiness is None:
                    gate = DispatchGate("blocked", "bounded 补跑缺输入/日期合同执行方")
                elif readiness_throttle is None:
                    gate = readiness(name, spec, current.date(), current)
                else:
                    key = submitter.readiness_key(
                        name, window, start_deadline, physical_name, recovery, primary
                    )
                    checked_gate = readiness_throttle.check(
                        key,
                        fresh_clock(),
                        partial(readiness, name, spec, current.date()),
                    )
                    if checked_gate is None:  # 在途只记 waiting 观测且自吞写入错误（A-03 步骤 2）
                        submitter.note_in_flight(name, slot, existing)
                        continue
                    gate = checked_gate
                if gate.status not in {"ready", "waiting", "blocked"}:
                    raise ValueError("输入读取方返回未知状态")
            except Exception as exc:
                gate = DispatchGate("blocked", f"输入证据不可得: {exc}")
            if gate.status != "ready":
                if observe(name, slot, gate.status, gate.reason):
                    outcomes[name] = f"{gate.status}: {gate.reason}"
                continue
            try:
                with claim_guard():
                    if ledger.read(name, slot) != existing:
                        continue
                    if ledger.pending_windows_requests(physical_task_name=physical_name):
                        continue
                    if retry_of and ledger.latest(str(retry_of), current.date()) != primary:
                        continue
                    held = (
                        source_overlap_blocker(ledger, tasks, str(retry_of or name), current.date())
                        if wrapped and runtime.get("overlap") == "reject"
                        else None
                    )
                    if held is not None:
                        reason = f"同任务或同源重试已有未终态调用（{held[0]}@{held[1]} {held[2]}）"
                        if ledger.observe(name, slot, "waiting", reason):
                            outcomes[name] = f"waiting: {reason}"
                        continue
                    if not gate.observations_current(submitter.versions):
                        continue
                    checked = fresh_clock()
                    checked_cn = checked.astimezone(CN_TZ)
                    if checked_cn.date() == current.date() and checked_cn < window.scheduled:
                        continue  # 本轮回拨到启动点之前，保留槽的下次合法认领机会。
                    if recovery is not None:
                        try:
                            validate_claim_window(spec, slot, checked, recovery)
                        except (KeyError, TypeError, ValueError) as exc:
                            ledger.observe(name, slot, "missed", f"输入核验后原恢复授权失效: {exc}")
                            outcomes[name] = f"missed: 输入核验后原恢复授权失效: {exc}"
                            continue
                    if checked_cn.date() != current.date() or checked_cn >= start_deadline:
                        ledger.observe(name, slot, "missed", UNCLAIMED_MISSED_DETAILS[1])
                        outcomes[name] = "missed: 输入核验返回时已过启动截止"
                        continue
                    if gate.inputs_expired(checked):
                        continue
                    detail = project_schedule_ledger.claim_detail(
                        name,
                        slot,
                        registration_id,
                        checked,
                        gate.evidence,
                        recovery=recovery,
                        physical_name=physical_name,
                        takeover=takeover,
                    )
                    submitter.bind(detail, gate, current.date(), start_deadline)
                    if not ledger.claim(name, slot, detail):
                        continue
            except (OSError, SubmissionUnavailable) as exc:
                outcomes["__control__"] = f"waiting: 注册/提交锁不可得，本轮未认领: {exc}"
                break
            outcomes[name] = submitter.submit(
                name,
                slot,
                detail,
                wrapped=wrapped,
                scheduled=window.scheduled,
                deadline=start_deadline,
                binding_required=binding_required,
            )
        except _LOCAL_LEDGER_FAULTS as exc:
            outcomes[name] = f"blocked: 单任务台账不可读: {exc}"
            continue

    return outcomes
