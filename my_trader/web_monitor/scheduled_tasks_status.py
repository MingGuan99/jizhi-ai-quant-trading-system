"""计划任务页的只读投影：清单、登记收据、物理状态与运行记录四源合成。

本模块只做投影与合成，不持有任何判据的第二份实现：登记读取走
``schedule_registration``，物理可用性走 ``common.windows_task_state``，槽窗口走
``project_schedule``，锁与围栏走 ``diagnose_project_control``。不写账本、收据、清单
或 Windows 任务；台账只以 SQLite 只读方式打开，文件不存在即「运行不可读」。
"""

from __future__ import annotations

import json
import logging
import sqlite3
import sys
import threading
import time as _time
from collections import Counter
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common import catchup_sweep, dispatcher_selfheal
from my_trader_pkg.common.edition_scope import project_root
from my_trader_pkg.common.operator_hold import ActiveHolds, active_holds
from my_trader_pkg.common.project_schedule import SlotLedger, slot_window, task_schedules
from my_trader_pkg.common.project_schedule_control import (
    MUTATING_PHASES,
    SUBMISSION_LOCK_WAIT,
    diagnose_project_control,
)
from my_trader_pkg.common.registration_window import BUSINESS_WINDOWS, business_window_hit
from my_trader_pkg.common.runtime_paths import terminal_state_root
from my_trader_pkg.common.temporary_disable import overdue_temporarily_disabled
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn, parse_iso_cn
from my_trader_pkg.common.windows_task_state import (
    PLATFORM_UNSUPPORTED,
    TaskAvailabilitySnapshot,
    windows_task_availability_snapshot,
)
from web_monitor.collection_status_schedule import calendar_state, planned_slots
from web_monitor.scheduled_tasks_jobs import STRUCTURAL_LEAF_CODES, verify_summary
from web_monitor.schedule_registration import (
    RECEIPT_ABSENT,
    RECEIPT_MISMATCH,
    RECEIPT_PREPARING,
    RECEIPT_STATE_UNREADABLE,
    RECEIPT_UNREADABLE,
    Registration,
    read_registration,
)

logger = logging.getLogger(__name__)

DISPATCHER_TASK = "mynautilustrader_project_scheduler"
SENTINEL_TASK = "mynautilustrader_task_sentinel"
#: 与 ``register_project_scheduler.read_heartbeat`` 同口径：15 秒内算新鲜。
HEARTBEAT_FRESH_S = 15.0
#: 与哨兵、当日补跑同一停摆阈值。
HEARTBEAT_STALL_S = catchup_sweep.HEARTBEAT_MAX_AGE_S
#: 哨兵上次运行超过此时长即判停摆；触发间隔更长时放宽到两个间隔，避免把正常间隔当停摆。
SENTINEL_STALL_S = 180.0
SENTINEL_SELFHEAL_DAILY_LIMIT = dispatcher_selfheal.DAILY_LIMIT
PHYSICAL_CACHE_TTL_S = 15.0
FRESH_MIN_INTERVAL_S = 10.0
MAX_LOOKBACK_DAYS = 7
TODAY_SLOT_PREVIEW = 12
_LEDGER = "data/project_schedule.sqlite"
_HEARTBEAT = "data/project_scheduler.json"

STATE_ORDER = ("broken", "unknown", "paused", "normal", "disabled", "not_applicable")
HEALTH_ORDER = ("abnormal", "running", "completed", "idle", "unreadable")
#: 原因码 → 页面状态；顺序即 SPEC §4.1 的判定优先级。
REASON_STATES: dict[str, str] = {
    "manifest_unreadable": "unknown",
    "registration_unreadable": "unknown",
    "state_unreadable": "unknown",
    "registration_absent": "unknown",
    "edition_excluded": "not_applicable",
    "policy_excluded": "not_applicable",
    "physical_query_failed": "unknown",
    "platform_unsupported": "unknown",
    "manifest_disabled": "disabled",
    "registered_disabled": "disabled",
    "registration_mismatch": "broken",
    "registration_preparing": "broken",
    "registration_missing_task": "broken",
    "leaf_task_missing": "broken",
    "leaf_must_be_disabled": "broken",
    # 第 8 行：最近一次登记体检（W3 后台作业）命中的结构类失败码，原码小写。
    **{code.lower(): "broken" for code in sorted(STRUCTURAL_LEAF_CODES)},
    "contract_invalid": "broken",
    "leaf_temporarily_disabled_overdue": "broken",
    "physically_disabled": "paused",
    # 人工停用登记属后续工作包：原因码先占位，本模块恒不产出。
    "operator_hold": "paused",
    "dispatcher_operator_pause": "paused",
    "dispatcher_paused": "paused",
    "dispatcher_stalled": "paused",
}
_ABNORMAL = frozenset({"failed", "rejected", "unknown", "missed"})
ACTIVE_STATUSES = frozenset({"claimed", "submitted", "preparing", "running"})
PENDING_STATUSES = frozenset({"waiting", "blocked"})
DONE_STATUSES = frozenset({"completed", "superseded"})
_TERMINAL = frozenset({"completed", "failed", "rejected", "missed", "superseded", "skipped"})
_GLOBAL_UNKNOWN = frozenset(
    {"manifest_unreadable", RECEIPT_UNREADABLE, RECEIPT_STATE_UNREADABLE, RECEIPT_ABSENT}
)
BANNERS: dict[str, tuple[str, str]] = {
    "manifest_unreadable": ("error", "任务清单不可读，无法判断任何任务的状态"),
    "state_unreadable": ("error", "状态根不可读：登记收据与运行记录都读不到，全部任务状态未知"),
    "registration_unreadable": ("error", "登记收据不可读或结构无效，全部任务状态未知"),
    "registration_absent": ("warning", "尚未注册计划任务"),
    "registration_mismatch": ("error", "登记与清单不一致，派发已整体停止，须重注册"),
    "registration_preparing": ("error", "注册事务尚未提交，派发已整体停止"),
    "physical_query_failed": ("warning", "Windows 计划任务查询失败，物理状态未知"),
    "platform_unsupported": ("info", "本机无计划任务环境"),
    "operator_hold_unreadable": (
        "error",
        "人工停用登记不可读，派发已停止（按派发器全范围暂停处理）",
    ),
    "dispatcher_paused": ("warning", "派发器登记为停用，受管任务不会被派发"),
    "dispatcher_stalled": ("error", "派发器心跳停更，受管任务当前不会被派发"),
    "sentinel_stalled": ("error", "哨兵停摆，当前无人盯派发器"),
    "ledger_unreadable": ("warning", "槽位台账不可读，运行记录暂不可用"),
    "verify_not_included": ("info", "未含登记结构校验：触发器与包装动作类问题不在本页判定范围"),
    "verify_stale": ("info", "登记体检结果早于当前登记，已不参与判定，请重新体检"),
    "verify_expired": ("info", "登记体检结果已过期（超过 7 天），不参与判定，请重新体检"),
    "verify_failed": ("error", "最近一次登记体检未通过"),
}
COMMANDS = {
    "register": "python scripts\\register_customer_tasks.py",
    "settle_rehearsal": "python scripts\\settle_stale_schedule_requests.py --state-root <状态根>",
    "enable_physical": "Enable-ScheduledTask -TaskName '{physical}'",
    "query_physical": 'schtasks /query /tn "{physical}" /xml',
}


def _state_root() -> Path:
    return terminal_state_root()


def state_root_or_none() -> Path | None:
    """状态根解析不出来时返回 ``None``，由调用方按不可读处理。"""
    state: Path | None = None
    try:
        state = _state_root()
    except (OSError, RuntimeError):
        logger.debug("状态根解析失败，按不可读处理", exc_info=True)
    return state


def _physical_snapshot(names: Iterable[str]) -> TaskAvailabilitySnapshot:
    return windows_task_availability_snapshot(names)


def _sentinel_run_fact(name: str) -> tuple[str, datetime | None] | None:
    """哨兵任务的当前状态与最近启动时刻；读不到返回 ``None``。"""
    if sys.platform != "win32":
        return None
    from scripts.project_scheduler import windows_task_run_facts

    fact = windows_task_run_facts([name]).get(name)
    return None if fact is None else (fact.state, fact.last_run)


def _overdue_disabled(receipt: Mapping[str, Any], now: datetime) -> dict[str, str]:
    """收据中禁用超期的任务；阈值与跨交易日口径只在注册器维护。"""
    return dict(overdue_temporarily_disabled(receipt, now))


def _windows_names(receipt: Mapping[str, Any]) -> dict[str, str]:
    from scripts.project_scheduler import registered_windows_names

    names: dict[str, str] = {}
    try:
        names = dict(registered_windows_names(receipt))
    except (ValueError, TypeError, AttributeError):
        logger.debug("物理任务登记映射无效，按逻辑名查询", exc_info=True)
    return names


def windows_names(receipt: Mapping[str, Any]) -> dict[str, str]:
    """收据的逻辑名→物理名映射。写路径须在持锁重读收据后用它重算物理名。"""
    return _windows_names(receipt)


@dataclass
class _Physical:
    snapshot: TaskAvailabilitySnapshot
    sentinel_fact: tuple[str, datetime | None] | None
    observed_at: datetime
    stamp: float


class _PhysicalCache:
    """物理查询的进程内缓存与单飞：并发请求只触发一次枚举。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entry: tuple[tuple[str, ...], _Physical] | None = None
        self._fresh_at: dict[str, float] = {}

    def allow_fresh(self, user: str) -> bool:
        now = _time.monotonic()
        with self._lock:
            if now - self._fresh_at.get(user, float("-inf")) < FRESH_MIN_INTERVAL_S:
                return False
            self._fresh_at[user] = now
            return True

    def get(self, names: tuple[str, ...], sentinel: str, *, fresh: bool) -> _Physical:
        with self._lock:
            entry = self._entry
            if (
                not fresh
                and entry is not None
                and entry[0] == names
                and _time.monotonic() - entry[1].stamp < PHYSICAL_CACHE_TTL_S
            ):
                return entry[1]
            # 两次系统查询各自要起一个 PowerShell，并行执行以免耗时相加。
            with ThreadPoolExecutor(max_workers=2) as pool:
                pending_snapshot = pool.submit(_physical_snapshot, names)
                pending_fact = pool.submit(_sentinel_run_fact, sentinel)
                try:
                    snapshot = pending_snapshot.result()
                except Exception:
                    logger.warning("计划任务物理查询异常，全部按未知处理", exc_info=True)
                    snapshot = TaskAvailabilitySnapshot(
                        dict.fromkeys(names, "unknown"), "physical_query_failed"
                    )
                try:
                    fact = pending_fact.result()
                except Exception:
                    logger.warning("哨兵运行事实读回异常，按未知处理", exc_info=True)
                    fact = None
            physical = _Physical(snapshot, fact, now_cn(), _time.monotonic())
            self._entry = (names, physical)
            return physical

    def clear(self) -> None:
        with self._lock:
            self._entry = None
            self._fresh_at.clear()


CACHE = _PhysicalCache()


@dataclass
class Sources:
    """一次请求读到的四源快照。"""

    now: datetime
    state: Path | None
    registration: Registration
    physical: _Physical
    names: dict[str, str]
    heartbeat: dict[str, Any] | None
    control: dict[str, Any]
    overdue: dict[str, str]
    global_reasons: list[str] = field(default_factory=list)
    #: 最近一次登记体检结论（``verify_summary``）；从未体检为 ``None``。
    verify: dict[str, Any] | None = None
    #: 人工停用登记（W4a）；读不出时 ``unreadable`` 为真，按派发器全范围暂停处理。
    holds: ActiveHolds = field(default_factory=ActiveHolds)
    _ledger: dict[date, dict[tuple[str, str], tuple[str, str]] | None] = field(default_factory=dict)
    _plans: dict[tuple[str, date], dict[str, datetime | None] | None] = field(default_factory=dict)

    @property
    def manifest(self) -> dict[str, Any]:
        return self.registration.manifest

    @property
    def receipt(self) -> dict[str, Any]:
        return self.registration.receipt or self.registration.observed_receipt

    def physical_name(self, task: str) -> str:
        return self.names.get(task, task)

    def exclusion(self, task: str) -> str | None:
        """任务在本机不适用的原因；收据未通过核验时仍按磁盘上的登记名单判断版本。"""
        spec = self.manifest.get(task) or {}
        if spec.get("dispatch", True) is False:
            # 不由派发器管理的任务不在收据名单与策略白名单的管辖内，只看版本装不装。
            dev_only = spec.get("edition") == "dev" and self.registration.edition == "standard"
            return "edition_excluded" if dev_only else None
        return self.registration.exclusion(task, observed=True)

    def ledger_day(self, day: date) -> dict[tuple[str, str], tuple[str, str]] | None:
        """指定业务日的全部槽位；台账不可读返回 ``None``，绝不建库建表。"""
        if day not in self._ledger:
            rows: dict[tuple[str, str], tuple[str, str]] | None = None
            if self.state is not None and self.manifest:
                try:
                    rows = {
                        (task, slot): (status, detail)
                        for task, slot, status, detail in SlotLedger.day_rows_read_only(
                            self.state / _LEDGER, tuple(self.manifest), day
                        )
                    }
                except (OSError, sqlite3.Error, ValueError):
                    rows = None
            self._ledger[day] = rows
        return self._ledger[day]

    def plan(self, task: str, day: date) -> dict[str, datetime | None] | None:
        """清单在指定业务日为该任务展开的计划槽；合同无效返回 ``None``。"""
        key = (task, day)
        if key not in self._plans:
            spec = self.manifest.get(task) or {}
            plan: dict[str, datetime | None] | None = {}
            strict = spec.get("runtime", {}).get("calendar_policy") == "strict_trading"
            # 不受派发器管理、版本不装或登记禁用的任务没有台账槽，不展开计划。
            tracked = (
                spec.get("enabled", True)
                and spec.get("dispatch", True) is not False
                and self.exclusion(task) is None
                and task not in self.receipt.get("disabled_tasks", ())
            )
            try:
                if tracked and (not strict or calendar_state(day) == "trading"):
                    plan = planned_slots(spec, day)
            except (KeyError, ValueError, TypeError, OverflowError):
                plan = None
            self._plans[key] = plan
        return self._plans[key]

    @property
    def pending_requests(self) -> list[dict[str, Any]] | None:
        ledger = self.control.get("ledger")
        if not isinstance(ledger, dict) or "windows_requests" not in ledger:
            return None
        return [item for item in ledger["windows_requests"] if isinstance(item, dict)]

    @property
    def heartbeat_age_s(self) -> float | None:
        ts = parse_iso_cn(self.heartbeat.get("ts")) if self.heartbeat else None
        return None if ts is None else (self.now - ts).total_seconds()

    @property
    def dispatcher_stalled(self) -> bool:
        age = self.heartbeat_age_s
        return age is None or age > HEARTBEAT_STALL_S


def _read_json(path: Path) -> dict[str, Any] | None:
    value: Any = None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.debug("状态文件不可读，按缺失处理: %s", path.name, exc_info=True)
    return value if isinstance(value, dict) else None


def collect(*, fresh: bool = False, now: datetime | None = None) -> Sources:
    """读四源；任何一源读不到都留痕为不可读，不用默认值补成正常。"""
    global_reasons: list[str] = []
    state = state_root_or_none()
    registration = read_registration(project_root(), state)
    if not registration.manifest:
        global_reasons.append("manifest_unreadable")
    if registration.receipt_problem in _GLOBAL_UNKNOWN:
        global_reasons.append(str(registration.receipt_problem))
    receipt = registration.receipt or registration.observed_receipt
    names = _windows_names(receipt) if receipt else {}
    wanted = tuple(
        dict.fromkeys([DISPATCHER_TASK, *(names.get(task, task) for task in registration.manifest)])
    )
    physical = CACHE.get(wanted, names.get(SENTINEL_TASK, SENTINEL_TASK), fresh=fresh)
    # 物理查询可能耗时数秒：观测时刻取在其后，心跳年龄才不会被查询耗时拉偏。
    now = now or now_cn()
    heartbeat = None if state is None else _read_json(state / _HEARTBEAT)
    control: dict[str, Any] = {"state": "unreadable"}
    if state is not None:
        try:
            control = diagnose_project_control(state)
        except (OSError, ValueError, sqlite3.Error):
            logger.warning("派发器控制面诊断失败，按不可读处理", exc_info=True)
    try:
        overdue = _overdue_disabled(receipt, now) if receipt else {}
    except (ImportError, ValueError, TypeError):
        # 判不出时长时按超期处理：与旧收据缺起始时刻的 fail-closed 口径一致。
        logger.warning("临时禁用时长不可核，按超期处理", exc_info=True)
        listed = receipt.get("temporarily_disabled")
        overdue = dict.fromkeys(listed if isinstance(listed, list) else [], "unknown")
    raw_id = registration.receipt.get("registration_id") if registration.receipt else None
    verify = verify_summary(state, raw_id if isinstance(raw_id, str) else None, now)
    return Sources(
        now=now,
        state=state,
        registration=registration,
        physical=physical,
        names=names,
        heartbeat=heartbeat,
        control=control,
        overdue=overdue,
        global_reasons=global_reasons,
        verify=verify,
        holds=ActiveHolds() if state is None else active_holds(state, now),
    )


# ---------------------------------------------------------------------------
# §4.1 页面状态
# ---------------------------------------------------------------------------


def _contract_invalid(spec: Mapping[str, Any], probe: datetime) -> bool:
    try:
        for schedule in task_schedules(spec):
            slot_window(schedule, probe)
    except (KeyError, TypeError, ValueError):
        return True
    return False


def classify(task: str, sources: Sources) -> tuple[str, list[str]]:
    """按 SPEC §4.1 自上而下判定；返回页面状态与全部命中的原因码（首项为主因）。"""
    if sources.global_reasons:  # 1a / 1b：查不到就是未知
        return "unknown", list(sources.global_reasons)
    registration, receipt = sources.registration, sources.receipt
    spec = registration.manifest.get(task) or {}
    excluded = sources.exclusion(task)
    if excluded is not None:  # 2：不适用，不需要物理查询
        return "not_applicable", [excluded]
    reasons: list[str] = []
    managed = spec.get("dispatch", True) is not False
    physical = sources.physical.snapshot.state(sources.physical_name(task))
    if physical == "unknown":  # 2a
        reasons.append(sources.physical.snapshot.reason or "physical_query_failed")
    manifest_disabled = not spec.get("enabled", True)
    registered_disabled = task in receipt.get("disabled_tasks", ())
    configured_disabled = manifest_disabled or registered_disabled
    if configured_disabled and physical in {"disabled", "missing"}:  # 3
        if manifest_disabled:
            reasons.append("manifest_disabled")
        if registered_disabled:
            reasons.append("registered_disabled")
    if managed and registration.receipt_problem in {RECEIPT_MISMATCH, RECEIPT_PREPARING}:  # 4
        reasons.append(str(registration.receipt_problem))
    registered = task in receipt.get("tasks", ())
    if managed and not configured_disabled and not registered:  # 5
        reasons.append("registration_missing_task")
    if not configured_disabled and physical == "missing" and (registered or not managed):  # 6
        reasons.append("leaf_task_missing")
    if configured_disabled and physical == "enabled":  # 7
        reasons.append("leaf_must_be_disabled")
    # 8：最近一次登记体检点名本任务的结构类失败码；体检早于当前登记时不采信。
    verify = sources.verify
    if (
        verify is not None
        and not verify["stale"]
        and not verify["expired"]
        and verify["failure_task"] == task
        and verify["failure_code"] in STRUCTURAL_LEAF_CODES
    ):
        reasons.append(str(verify["failure_code"]).lower())
    if _contract_invalid(spec, sources.now) or sources.plan(task, sources.now.date()) is None:
        reasons.append("contract_invalid")
    if not configured_disabled and physical == "disabled":  # 9 / 10
        reasons.append(
            "leaf_temporarily_disabled_overdue"
            if task in sources.overdue
            else "physically_disabled"
        )
    if managed and not configured_disabled:
        if task in sources.holds.tasks:  # 11
            reasons.append("operator_hold")
        if sources.holds.submission_pause(spec) is not None:  # 12
            reasons.append("dispatcher_operator_pause")
        if receipt.get("dispatcher_enabled", True) is False:  # 13
            reasons.append("dispatcher_paused")
        if sources.dispatcher_stalled:  # 14
            reasons.append("dispatcher_stalled")
    if not reasons:
        return "normal", []
    return REASON_STATES[reasons[0]], reasons


# ---------------------------------------------------------------------------
# §4.2 运行健康
# ---------------------------------------------------------------------------


def _record(detail: str) -> dict[str, Any]:
    value: Any = None
    try:
        value = json.loads(detail)
    except (TypeError, ValueError):
        logger.debug("台账 detail 不是 JSON，按空记录处理")
    return value if isinstance(value, dict) else {}


def slot_instant(slot: str) -> datetime | None:
    parsed: datetime | None = None
    try:
        parsed = datetime.fromisoformat(slot)
    except (TypeError, ValueError):
        logger.debug("槽位编号不是时间戳: %r", slot)
    return parsed if parsed is not None and parsed.utcoffset() is not None else None


def _slot_entry(slot: str, status: str, detail: str | None) -> dict[str, Any]:
    record = _record(detail) if detail else {}
    return {
        "slot": slot,
        "status": status,
        "claimed_at": record.get("claimed_at")
        if isinstance(record.get("claimed_at"), str)
        else None,
        "finished_at": record.get("finished_at")
        if isinstance(record.get("finished_at"), str)
        else None,
        "detail": detail,
    }


def day_slots(task: str, day: date, sources: Sources) -> tuple[list[dict[str, Any]], bool]:
    """任务在指定业务日的槽位，按时刻升序。

    台账行之外补上清单展开的计划槽：未到点记 ``planned``，已到点而台账无行记 ``no_record``。
    """
    ledger = sources.ledger_day(day)
    rows = {slot: value for (name, slot), value in (ledger or {}).items() if name == task}
    entries = [_slot_entry(slot, status, detail) for slot, (status, detail) in rows.items()]
    for slot in sources.plan(task, day) or {}:
        at = slot_instant(slot)
        if slot not in rows and at is not None:
            entries.append(_slot_entry(slot, "no_record" if at <= sources.now else "planned", None))
    entries.sort(key=lambda item: item["slot"])
    return entries, ledger is not None


def health(entries: list[dict[str, Any]], readable: bool) -> str:
    """今日运行健康四档；台账不可读时单列，不并入任何一档。"""
    if not readable:
        return "unreadable"
    statuses = [item["status"] for item in entries if item["status"] != "planned"]
    if any(status in _ABNORMAL for status in statuses):
        return "abnormal"
    if any(status in ACTIVE_STATUSES or status in PENDING_STATUSES for status in statuses):
        return "running"
    if statuses and all(status in DONE_STATUSES for status in statuses):
        return "completed"
    return "idle"


def next_planned(task: str, sources: Sources) -> str | None:
    """下一个计划槽，只由清单计算；不读 Windows 的「下次运行时间」。"""
    spec = sources.manifest.get(task) or {}
    if not spec.get("enabled", True) or spec.get("type") == "once":
        return None
    horizon = 100 if spec.get("type") == "quarterly" else 40
    for offset in range(horizon):
        day = sources.now.date() + timedelta(days=offset)
        plan = sources.plan(task, day)
        if plan is None:
            return None
        upcoming = sorted(slot for slot in plan if (at := slot_instant(slot)) and at > sources.now)
        if upcoming:
            return upcoming[0]
    return None


def task_row(task: str, sources: Sources) -> dict[str, Any]:
    spec = sources.manifest.get(task) or {}
    state, reasons = classify(task, sources)
    receipt = sources.receipt
    physical_name = sources.physical_name(task)
    physical = sources.physical.snapshot.state(physical_name)
    today = sources.now.date()
    entries, readable = day_slots(task, today, sources)
    counts = Counter(item["status"] for item in entries)
    finished = [item for item in entries if item["status"] in _TERMINAL]
    pending = sources.pending_requests
    since = receipt.get("temporarily_disabled_since")
    disabled_since = since.get(task) if isinstance(since, dict) else None
    runtime = spec.get("runtime", {}) if isinstance(spec.get("runtime", {}), dict) else {}
    receipt_readable = bool(receipt) and not sources.global_reasons
    return {
        "task": task,
        "physical_name": physical_name,
        "batch": spec.get("batch"),
        "type": spec.get("type"),
        "at": spec.get("at"),
        "days": spec.get("days"),
        "interval": spec.get("interval"),
        "edition": spec.get("edition"),
        "group": runtime.get("group"),
        "dispatch": spec.get("dispatch", True) is not False,
        "state": state,
        "reasons": reasons,
        "sources": {
            "manifest": {
                "readable": bool(sources.manifest),
                "enabled": spec.get("enabled", True) if spec else None,
            },
            "registration": {
                "readable": receipt_readable,
                "registered": task in receipt.get("tasks", ()) if receipt_readable else None,
                "disabled": task in receipt.get("disabled_tasks", ()) if receipt_readable else None,
            },
            "physical": {
                "readable": physical != "unknown",
                "state": physical,
                "reason": sources.physical.snapshot.reason if physical == "unknown" else None,
            },
            "runtime": {"readable": readable},
        },
        # 起始时刻只取注册时写入的收据；注册之后才发生的禁用不可核，不猜时长。
        "disabled_since": disabled_since if isinstance(disabled_since, str) else None,
        "today": {
            "readable": readable,
            "health": health(entries, readable),
            "total": len(entries),
            "counts": dict(counts),
            "slots": entries[-TODAY_SLOT_PREVIEW:],
        },
        "last_result": finished[-1] if finished else None,
        "next_planned": next_planned(task, sources),
        "pending_requests": None
        if pending is None
        else sum(1 for item in pending if item.get("task") == task),
    }


def task_names(sources: Sources) -> list[str]:
    """页面上的全部任务；清单读不到时退回收据里登记过的名单。"""
    return list(sources.manifest) or [
        name for name in sources.receipt.get("tasks", ()) if isinstance(name, str)
    ]


def cache_age_s(sources: Sources) -> float:
    return round(max(0.0, _time.monotonic() - sources.physical.stamp), 1)


def task_rows(sources: Sources) -> list[dict[str, Any]]:
    rows = [task_row(task, sources) for task in task_names(sources)]
    rows.sort(key=lambda row: (STATE_ORDER.index(row["state"]), row["at"] or "", row["task"]))
    return rows


# ---------------------------------------------------------------------------
# §4.3 派发器卡与哨兵卡
# ---------------------------------------------------------------------------


def dispatcher_card(sources: Sources) -> dict[str, Any]:
    heartbeat = sources.heartbeat or {}
    receipt = sources.receipt
    age = sources.heartbeat_age_s
    physical = sources.physical.snapshot.state(DISPATCHER_TASK)
    raw_outcomes = heartbeat.get("outcomes")
    outcomes = raw_outcomes if isinstance(raw_outcomes, dict) else {}
    control_line = str(outcomes.get("__control__", ""))
    issues = {
        "physically_disabled": [
            str(name) for name in heartbeat.get("physically_disabled", []) if isinstance(name, str)
        ]
        if isinstance(heartbeat.get("physically_disabled"), list)
        else [],
        "unresolved_n": len(heartbeat.get("unresolved") or []),
        "windows_requests_n": len(heartbeat.get("windows_requests") or []),
        "submitted_stale_n": heartbeat.get("submitted_stale_n")
        if type(heartbeat.get("submitted_stale_n")) is int
        else 0,
    }
    raw_fence = sources.control.get("control")
    fence_phase = raw_fence.get("phase") if isinstance(raw_fence, dict) else None
    identity_ok = (
        bool(sources.registration.receipt)
        and heartbeat.get("registration_id") == receipt.get("registration_id")
        and heartbeat.get("manifest_sha256") == receipt.get("manifest_sha256")
    )
    if sources.global_reasons and age is None:
        state = "unknown"
    elif physical == "missing":
        state = "unregistered"
    elif physical == "unknown":
        # 查不到物理态就是未知，不能凭一份新鲜心跳显示成运行中。
        state = "unknown"
    elif receipt.get("dispatcher_enabled", True) is False or physical == "disabled":
        state = "paused"
    elif sources.registration.receipt_problem in {RECEIPT_MISMATCH, RECEIPT_PREPARING}:
        state = "waiting_registration"
    elif fence_phase in MUTATING_PHASES:
        state = "waiting_lock"
    elif age is None or age > HEARTBEAT_STALL_S:
        state = "stalled"
    elif age > HEARTBEAT_FRESH_S:
        state = "lagging"
    elif control_line.startswith(SUBMISSION_LOCK_WAIT):
        state = "waiting_lock"
    elif heartbeat.get("ok") is True and heartbeat.get("dispatch_ok") is True and identity_ok:
        state = "running"
    else:
        state = "dispatch_abnormal"
    # 人工暂停只停新提交，不豁免心跳检查（2026-11-28 裁决）。先按「不看暂停」算出状态，
    # 只有它本来就是 stalled 时才补 heartbeat_stalled；暂停遮住的 paused / waiting_* 不算停摆。
    heartbeat_stalled = False
    if sources.holds.dispatcher_paused and state not in {"unknown", "unregistered"}:
        heartbeat_stalled = state == "stalled"
        state = "operator_paused"
    return {
        "state": state,
        "task": DISPATCHER_TASK,
        "physical": physical,
        # 人工暂停掩盖了 stalled 状态时用它补回停摆事实；state 本身已是 stalled 时不重复置位。
        "heartbeat_stalled": heartbeat_stalled,
        "heartbeat_readable": sources.heartbeat is not None,
        "heartbeat_age_s": None if age is None else round(age, 1),
        "heartbeat_ts": heartbeat.get("ts") if isinstance(heartbeat.get("ts"), str) else None,
        "pid": heartbeat.get("pid") if type(heartbeat.get("pid")) is int else None,
        "ok": heartbeat.get("ok") if isinstance(heartbeat.get("ok"), bool) else None,
        "dispatch_ok": heartbeat.get("dispatch_ok")
        if isinstance(heartbeat.get("dispatch_ok"), bool)
        else None,
        "dispatcher_enabled": receipt.get("dispatcher_enabled", True) if receipt else None,
        "registration_id": receipt.get("registration_id") if receipt else None,
        "registration_state": receipt.get("registration_state") if receipt else None,
        "enabled_tasks_n": heartbeat.get("enabled_tasks_n"),
        "disabled_tasks_n": heartbeat.get("disabled_tasks_n"),
        "missed_today_n": heartbeat.get("missed_today_n"),
        "issues": issues,
        "control": sources.control,
        "outcomes": outcomes,
        "round_error": heartbeat.get("round_error"),
    }


def sentinel_card(sources: Sources) -> dict[str, Any]:
    physical = sources.physical.snapshot.state(sources.physical_name(SENTINEL_TASK))
    fact = sources.physical.sentinel_fact
    last_run = fact[1] if fact else None
    age = None if last_run is None else (sources.now - last_run).total_seconds()
    spec = sources.manifest.get(SENTINEL_TASK) or {}
    raw_interval = spec.get("interval")
    interval = raw_interval if type(raw_interval) is int else 1
    stall_s = max(SENTINEL_STALL_S, 2 * 60.0 * interval)
    state: str
    if physical in {"disabled", "missing", "unknown"}:
        state = physical
    elif fact is None:
        state = "unknown"
    elif age is not None and age <= stall_s:
        state = "ok"
    else:
        state = "stalled"
    # 拉起记账（哨兵自愈与 Web 拉起共用）：文件缺失即今日未拉起，读不出来才算不可读。
    selfheal: dict[str, Any] = {"readable": False, "limit": SENTINEL_SELFHEAL_DAILY_LIMIT}
    if sources.state is not None:
        ledger = sources.state / dispatcher_selfheal.LEDGER
        if ledger.exists():
            record = _read_json(ledger)
        else:
            # 升级当天新记账文件尚未生成：并入旧哨兵状态文件里的当日计数（只读）。
            record = (
                dispatcher_selfheal.legacy_record(
                    dispatcher_selfheal.legacy_state_file(sources.state), sources.now
                )
                or {}
            )
        if record is not None:
            today = record.get("date") == sources.now.date().isoformat()
            selfheal.update(
                readable=True,
                date=record.get("date") if today else sources.now.date().isoformat(),
                starts=int(record.get("starts") or 0) if today else 0,
                last_start=(record.get("last_start") or None) if today else None,
                last_source=record.get("last_source") if today else None,
            )
    return {
        "state": state,
        "task": SENTINEL_TASK,
        "physical": physical,
        "last_run": None if last_run is None else last_run.astimezone(CN_TZ).isoformat(),
        "last_run_age_s": None if age is None else round(age, 1),
        "stall_after_s": stall_s,
        "selfheal": selfheal,
    }


_VERIFY_PUBLIC = (
    "finished_at",
    "exit_code",
    "ok",
    "stale",
    "expired",
    "failure_code",
    "failure_task",
    "missing",
)


def _banner(code: str) -> dict[str, str]:
    severity, message = BANNERS[code]
    banner = {"code": code, "severity": severity, "message": message}
    if code == "registration_absent":
        banner["command"] = COMMANDS["register"]
    return banner


def registration_window(now: datetime) -> dict[str, Any]:
    """SCH-07 注册业务窗口状态；判据复用 ``registration_window``。"""
    hit = business_window_hit(now)
    local = now.astimezone(CN_TZ)
    next_open = None
    if hit is not None:
        end = next(
            stop
            for start, stop in BUSINESS_WINDOWS
            if start <= local.time().replace(tzinfo=None) < stop
        )
        next_open = datetime.combine(local.date(), end, CN_TZ).isoformat()
    return {
        "in_window": hit is not None,
        "window": None if hit is None else hit.window,
        "calendar_basis": None if hit is None else hit.calendar_basis,
        "next_open_at": next_open,
    }


def overview(sources: Sources, rows: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    rows = task_rows(sources) if rows is None else rows
    dispatcher, sentinel = dispatcher_card(sources), sentinel_card(sources)
    codes = list(sources.global_reasons)
    problem = sources.registration.receipt_problem
    if problem in {RECEIPT_MISMATCH, RECEIPT_PREPARING}:
        codes.append(str(problem))
    physical_reason = sources.physical.snapshot.reason
    if physical_reason is not None:
        codes.append(physical_reason)
    if not sources.global_reasons:
        if sources.holds.unreadable:
            codes.append("operator_hold_unreadable")
        if dispatcher["state"] == "paused":
            codes.append("dispatcher_paused")
        if dispatcher["state"] == "stalled" or dispatcher["heartbeat_stalled"]:
            codes.append("dispatcher_stalled")
        if sources.ledger_day(sources.now.date()) is None:
            codes.append("ledger_unreadable")
    if sentinel["state"] == "stalled":
        codes.append("sentinel_stalled")
    verify = sources.verify
    if verify is None:
        codes.append("verify_not_included")
    elif verify["stale"]:
        codes.append("verify_stale")
    elif verify["expired"]:
        codes.append("verify_expired")
    elif not verify["ok"]:
        codes.append("verify_failed")
    states = Counter(row["state"] for row in rows)
    healths = Counter(row["today"]["health"] for row in rows)
    return {
        "observed_at": sources.now.isoformat(),
        "physical_observed_at": sources.physical.observed_at.isoformat(),
        "cache_age_s": cache_age_s(sources),
        "timezone": "Asia/Shanghai",
        "platform_supported": physical_reason != PLATFORM_UNSUPPORTED,
        "banners": [_banner(code) for code in dict.fromkeys(codes)],
        "dispatcher": dispatcher,
        "sentinel": sentinel,
        "counts": {
            "total": len(rows),
            "state": {name: states.get(name, 0) for name in STATE_ORDER},
            "health": {name: healths.get(name, 0) for name in HEALTH_ORDER},
        },
        # 顶栏角标：损坏 + 未知 + 派发器或哨兵停摆各计 1。
        "attention": states.get("broken", 0)
        + states.get("unknown", 0)
        + int(dispatcher["state"] == "stalled" or dispatcher["heartbeat_stalled"])
        + int(sentinel["state"] == "stalled"),
        "registration_window": registration_window(sources.now),
        "verify_included": verify is not None and not verify["stale"] and not verify["expired"],
        "verify": None if verify is None else {key: verify[key] for key in _VERIFY_PUBLIC},
    }
