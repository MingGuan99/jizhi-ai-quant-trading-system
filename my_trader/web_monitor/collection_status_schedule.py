"""信息采集页的排程与调用只读投影。"""

from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Iterator

from my_trader_pkg.common.edition_scope import project_root
from my_trader_pkg.common.project_schedule import (
    SlotLedger,
    due_slot,
    requires_runner,
    slot_window,
    task_schedules,
)
from my_trader_pkg.common.runtime_paths import terminal_state_root
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from scripts.project_scheduler import strict_trading_day
from web_monitor.intel_state import guarded_intel_config
from web_monitor.schedule_registration import (
    Registration,
    display_code,
    identity,
    read_registration,
)

logger = logging.getLogger(__name__)

PREFIX = "mynautilustrader_intel_"
PERIODS = {
    "preopen": "preopen",
    "preauction": "preopen",
    "auction": "preopen",
    "auction_pipeline": "preopen",
    "live": "intraday",
    "gov_watch": "all",
    "afterclose": "afterclose",
    "irm_full": "afterclose",
    "lhb_refresh": "afterclose",
    # 2026-12-03 冰川池审计 B-02：涨停池独立补采（15:50/16:05/16:20 + 17:20 自愈）。
    "zt_pool_refresh": "afterclose",
    # 2026-12-04 B-02 步骤 3：人气榜独立快批（15:50/16:05/16:20）；健康行 run_kind 同名。
    "hot_rank_refresh": "afterclose",
    "intensity": "afterclose",
    "thermometer": "afterclose",
    "market_state": "afterclose",
}
DOWNSTREAM = tuple(PREFIX + key for key in ("intensity", "thermometer", "market_state"))
COLLECTION = tuple(PREFIX + key for key in PERIODS if PREFIX + key not in DOWNSTREAM)
TASKS = (*COLLECTION, *DOWNSTREAM)
ARTIFACTS = {
    "afterclose": ("afterclose_seal", "documents", "events"),
    "intensity": ("theme_intensity",),
    "thermometer": ("thermometer",),
    "market_state": ("market_state",),
}
TERMINAL = {"succeeded", "degraded", "failed", "skipped"}
_STATUS_LABELS = {
    "waiting": "unclaimed",
    "claimed": "claimed",
    "submitted": "submitted",
    "preparing": "preparing",
    "running": "running",
    "completed": "finished",
    "failed": "finished",
    "missed": "missed",
    "blocked": "blocked",
    "skipped": "finished",
}
_RUN_BATCH_RC1 = set(PERIODS) - {"live", "auction", "auction_pipeline"}


def instant(value: Any) -> datetime | None:
    if not isinstance(value, str) or len(value) <= 10:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        logger.debug("采集证据时间戳无效")
    else:
        if parsed.utcoffset() is not None:
            return parsed
    return None


def time_text(value: Any) -> str | None:
    parsed = instant(value)
    return parsed.isoformat() if parsed else None


def calendar_state(day: date) -> str:
    try:
        from my_trader_pkg.market.trading_session import _calendar_bounds_cached

        first, last = _calendar_bounds_cached()
        if first is None or last is None or not first <= day <= last:
            return "unknown"
        return "trading" if strict_trading_day(day) else "non_trading"
    except (OSError, ValueError, sqlite3.Error):
        return "unknown"


def last_trading_day(day: date, state: str) -> date | None:
    """只在可证明的连续日历覆盖内回溯，以免跨过未知日期。"""
    for _ in range(31):
        if state == "trading":
            return day
        if state == "unknown" or day == date.min:
            return None
        day -= timedelta(days=1)
        state = calendar_state(day)
    return None


def planned_slots(spec: dict, day: date) -> dict[str, datetime | None]:
    """展开原合同，保留没有可证提交窗口的候选分钟。"""
    slots: dict[str, datetime | None] = {}
    midnight = datetime.combine(day, time.min, CN_TZ)
    for schedule in task_schedules(spec):
        minutes: Iterator[datetime]
        if schedule["type"] == "minute":
            minutes = (midnight + timedelta(minutes=m) for m in range(1440))
        else:
            at = schedule.get("at")
            minutes = (
                iter((datetime.combine(day, time.fromisoformat(at), CN_TZ),)) if at else iter(())
            )
        for minute in minutes:
            key = due_slot(schedule, minute)
            if key is None:
                continue
            try:
                window = slot_window(schedule, minute)
            except ValueError:
                slots.setdefault(key, None)
            else:
                if window is not None:
                    slots[key] = (
                        window.entry_deadline if requires_runner(schedule) else window.deadline
                    )
                elif not schedule.get("runtime", {}).get("window_start"):
                    slots.setdefault(key, None)
    return slots


def same_heartbeat(heartbeat: dict, task: str, slot: str, invocation: str, day: date) -> bool:
    return (
        heartbeat.get("project_task_id") == task
        and heartbeat.get("project_slot") == slot
        and heartbeat.get("project_invocation_id") == invocation
        and heartbeat.get("date") == day.isoformat()
    )


def _run_state(
    task: str,
    spec: dict,
    raw_status: str | None,
    record: dict,
    paired: bool,
    heartbeat: dict,
    finished: datetime | None,
    started: datetime | None,
    rc: int | None,
) -> tuple[str, str | None]:
    if not paired or record.get("not_started"):
        return "unknown", "execution_unconfirmed"
    if raw_status == "running" and started and not finished:
        return "running", None
    if not started or not finished or started > finished or rc is None:
        return "unknown", "execution_unconfirmed"
    batch = task.removeprefix(PREFIX)
    if (
        raw_status == "completed"
        and rc == 0
        and (heartbeat.get("mode") == "skip" or heartbeat.get("skipped") is True)
    ):
        return "skipped", "business_skip"
    if raw_status == "completed" and rc == 0:
        return "succeeded", None
    if raw_status in {"failed", "missed"}:
        runtime = spec.get("runtime", {})
        if (
            rc == 1
            and runtime.get("entry") == "my_trader_pkg.intel.run_batch"
            and batch in _RUN_BATCH_RC1
            and heartbeat.get("degraded") is True
            and heartbeat.get("blocked") is not True
            and not record.get("execution_error")
        ):
            return "degraded", "business_degraded"
        return "failed", "execution_failed"
    return "unknown", "execution_unconfirmed"


def slot_row(
    task: str,
    slot: str,
    raw: tuple[str, str] | None,
    registration: Registration,
    start_deadline: datetime | None,
    heartbeat: dict,
    day: date,
    now: datetime,
    planned: bool,
    ledger_readable: bool,
) -> dict[str, Any]:
    raw_status = display_code(raw[0]) if raw else None
    try:
        record = json.loads(raw[1]) if raw else {}
    except (TypeError, ValueError):
        record = {}
    if not isinstance(record, dict):
        record = {}
    status, exception = registration.status(task)
    spec = registration.manifest.get(task, {})
    at = instant(slot)
    assert at is not None
    planned_registration = (
        planned and registration.published_at is not None and registration.published_at <= at
    )
    ledger_registration = identity(record.get("registration_id"))
    if not planned_registration and (
        ledger_registration is None or ledger_registration != registration.registration_id
    ):
        status, exception = "unknown", None
    invocation = identity(record.get("invocation_id"))
    bound = (
        ledger_registration is not None
        and invocation is not None
        and record.get("task_id") == task
        and record.get("slot") == slot
    )
    conflict = (
        raw is not None
        and planned_registration
        and ledger_registration is not None
        and ledger_registration != registration.registration_id
    ) or (invocation is not None and not bound)
    started, finished = instant(record.get("started_at")), instant(record.get("finished_at"))
    heartbeat_at = instant(heartbeat.get("ts"))
    matched = (
        bound
        and invocation is not None
        and not conflict
        and started is not None
        and heartbeat_at is not None
        and started <= heartbeat_at
        and (finished is None or heartbeat_at <= finished)
        and same_heartbeat(heartbeat, task, slot, invocation, day)
    )
    rc = record.get("returncode")
    rc = rc if type(rc) is int else None
    due = planned and at <= now
    history_only = not planned and raw is not None
    run_state, reason = _run_state(
        task,
        spec,
        raw_status,
        record,
        bound and not conflict,
        heartbeat if matched else {},
        finished,
        started,
        rc,
    )
    unclaimed = ledger_readable and planned_registration
    if raw is None:
        if not due:
            run_state, reason = "not_due", None
        elif unclaimed:
            run_state, reason = "not_started", None
        else:
            run_state, reason = (
                "unknown",
                "slot_ledger_unavailable" if not ledger_readable else ("registration_unverified"),
            )
    dispatch = (
        _STATUS_LABELS.get(raw_status or "", "unknown")
        if raw
        else ("not_due" if not due else "unclaimed" if unclaimed else "unknown")
    )
    if conflict:
        dispatch = "unknown"
    past_start = due and start_deadline is not None and now >= start_deadline
    past_execution = instant(record.get("execution_deadline")) if bound and not conflict else None
    overdue = run_state == "running" and past_execution is not None and now >= past_execution
    issue = (
        conflict
        or run_state in {"failed", "degraded"}
        or overdue
        or (
            dispatch in {"missed", "blocked"}
            or (past_start and run_state in {"not_started", "unknown"})
            or (due and status in {"disabled", "missing"})
        )
    )
    if conflict:
        reason = "registration_conflict"
    elif exception:
        reason = exception
        if exception == "manifest_disabled" and not raw:
            # D-12 / R12（已由用户采纳）：清单关闭 = 未排程，不是「该跑没跑」的问题行。
            run_state, issue, due = "unscheduled", False, False
    elif overdue:
        reason = "execution_overdue"
    elif past_start and run_state in {"not_started", "unknown"} and (raw or unclaimed):
        reason = "start_unconfirmed"
    elif history_only and reason is None:
        reason = "historical_schedule_unverified"
    return {
        "task_id": task,
        "slot": slot,
        "registration_id": ledger_registration
        or (registration.registration_id if planned_registration else None),
        "invocation_id": invocation,
        "run_id": display_code(heartbeat.get("run_id")) if matched else None,
        "registration_state": status,
        "dispatch_state": dispatch,
        "run_state": run_state,
        "raw_status": raw_status,
        "returncode": rc,
        "started_at": time_text(record.get("started_at")) if bound else None,
        "finished_at": time_text(record.get("finished_at")) if bound else None,
        "deadline": past_execution.isoformat() if past_execution else None,
        "start_deadline": start_deadline.isoformat() if start_deadline else None,
        "dependencies": [
            name
            for name in spec.get("runtime", {}).get("depends_on", [])
            if name in registration.manifest
        ],
        "artifact_ids": list(ARTIFACTS.get(task.removeprefix(PREFIX), ())),
        "reason_code": reason,
        "evidence_ref": "slot_ledger" if raw else ("schedule_manifest" if planned else None),
        "heartbeat_evidence": "invocation"
        if matched
        else ("day" if heartbeat.get("date") == day.isoformat() else None),
        "planned": planned,
        "due": due,
        "issue": issue,
    }


@dataclass
class ScheduleDay:
    registration: Registration
    rows: list[dict[str, Any]]
    calendar_state: str
    plan_complete: bool
    ledger_readable: bool

    @property
    def reason(self) -> str | None:
        if not self.ledger_readable:
            return "slot_ledger_unavailable"
        if not self.plan_complete:
            return "schedule_unverified"
        return None


def schedule_day(day: date, now: datetime, tasks: tuple[str, ...]) -> ScheduleDay:
    try:
        state = terminal_state_root()
    except (OSError, RuntimeError):
        return ScheduleDay(
            Registration({}, {}, {}, None, None, None, None, "state_root_unavailable"),
            [],
            "unknown",
            False,
            False,
        )
    registration = read_registration(project_root(), state)
    calendar = calendar_state(day)
    try:
        ledger = {
            (task, slot): (status, detail)
            for task, slot, status, detail in SlotLedger.day_rows_read_only(
                state / "data/project_schedule.sqlite", tasks, day
            )
            if instant(slot) is not None
        }
        ledger_readable = True
    except (OSError, sqlite3.Error):
        ledger = {}
        ledger_readable = False
    complete = registration.reason is None
    known_registration = complete
    midnight = datetime.combine(day, time.min, CN_TZ)
    historical = day < now.date()
    if historical and (registration.published_at is None or registration.published_at > midnight):
        complete = False
        known_registration = False
    cfg = guarded_intel_config()
    rows = []
    for task in tasks:
        spec = registration.manifest.get(task, {})
        status, _ = registration.status(task)
        strict = spec.get("runtime", {}).get("calendar_policy") == "strict_trading"
        plan: dict[str, datetime | None] = {}
        if spec and status != "excluded":
            if strict and calendar == "unknown":
                complete = False
            elif not strict or calendar == "trading":
                try:
                    plan = planned_slots(spec, day)
                except (KeyError, ValueError, TypeError, OverflowError):
                    complete = False
        if historical and not known_registration:
            plan = {}
        seen = {slot for name, slot in ledger if name == task}
        heartbeat = read_recorded_heartbeat(cfg.data_dir, task.removeprefix(PREFIX)) or {}
        if (
            complete
            and registration.published_at is not None
            and any(
                (at := instant(key)) is not None and at <= now and at < registration.published_at
                for key in plan
            )
        ):
            complete = False
        for key in plan.keys() | seen:
            rows.append(
                slot_row(
                    task,
                    key,
                    ledger.get((task, key)),
                    registration,
                    plan.get(key),
                    heartbeat,
                    day,
                    now,
                    key in plan,
                    ledger_readable,
                )
            )
    rows.sort(key=lambda row: row["task_id"])
    rows.sort(key=lambda row: row["slot"], reverse=True)
    return ScheduleDay(registration, rows, calendar, complete, ledger_readable)
