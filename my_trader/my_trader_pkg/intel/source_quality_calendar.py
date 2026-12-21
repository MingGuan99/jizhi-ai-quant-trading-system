"""只读推导每日应采来源及其实际槽证据。"""

from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.project_schedule import due_slot, task_schedules
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.market.trading_session import (
    calendar_degraded_for,
    is_trading_day,
    is_trading_day_strict,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from my_trader_pkg.intel.source_spec import SourceSpec

_LOG = logging.getLogger(__name__)

# 这些子路仍由 gov_flash 合并记账；文档可分源，不能替子路伪造调用收据。
_MERGED = frozenset({"sina", "ths_flash", "wscn"})
# 实际采集入口与发布频率不同；同源多批必须各自核对，不能互相代替收据。
_RUN_KINDS = {
    "cninfo": ("preopen", "afterclose"),
    "cctv": ("preopen", "afterclose"),
    "cctv_roll": ("live",),
    "gov_flash": ("preopen", "afterclose", "live"),
    "xinhua_roll": ("preopen", "live"),
    "irm_full": ("irm_full",),
}


@dataclass(frozen=True)
class ExpectedSourceDay:
    day: str
    source: str
    run_kind: str
    task: str
    state: str


def proven_trading_day(day: date) -> bool:
    """只接受权威日历可证明的判定；两种降级方向分歧即不可证。"""
    if calendar_degraded_for(day):
        raise ValueError(f"交易日历不可证: {day}")
    trading = is_trading_day_strict(day)
    if not trading and is_trading_day(day):
        raise ValueError(f"交易日历不可证: {day}")
    return trading


def trading_window(now: datetime, limit: int) -> list[str]:
    """由墙钟生成连续交易日窗口，日历不可证时给出显式阻断。"""
    if limit <= 0:
        return []
    days: list[str] = []
    day = now.date()
    for _ in range(max(31, limit * 4)):
        if proven_trading_day(day):
            days.append(day.isoformat())
        if len(days) >= limit:
            return days
        if day == date.min:
            break
        day -= timedelta(days=1)
    raise ValueError("交易日历不可证: 有限回溯内无法形成交易日窗口")


def _slot_state(
    task: dict[str, Any], day: date, now: datetime, installed_at: datetime | None
) -> str:
    runtime = task.get("runtime", {})
    default_policy = "natural_day" if task["type"] == "minute" else "strict_trading"
    if runtime.get(
        "calendar_policy", default_policy
    ) == "strict_trading" and not is_trading_day_strict(day):
        return "non_trading"
    slots = []
    installation_filtered = False
    for schedule in task_schedules(task):
        slot = datetime.combine(day, time.fromisoformat(schedule.get("at", "00:00")), CN_TZ)
        if schedule["type"] == "minute":
            period = int(schedule["interval"])
            phase = int(schedule.get("minute_phase", 0))
            slot += timedelta(minutes=phase)
            if installed_at and installed_at.date() == day and installed_at > slot:
                installation_filtered = True
                elapsed = installed_at - slot
                interval = timedelta(minutes=period)
                slot += (elapsed // interval + bool(elapsed % interval)) * interval
            # 计划任务全天唤醒，但 live_scan 在信息时段外合法跳过，不产生源收据。
            # 复用入口的时段与采集节拍，安装后也只能从下一真实采集槽起算。
            live = runtime.get("entry") == "my_trader_pkg.intel.live_scan"
            if live:
                from my_trader_pkg.intel.live_scan import should_scan

            while slot.date() == day:
                if due_slot(schedule, slot) and (not live or should_scan(slot)):
                    slots.append(slot)
                    break
                slot += timedelta(minutes=period)
            continue
        if slot.date() == day and due_slot(schedule, slot):
            slots.append(slot)
    if not slots:
        return "before_installation" if installation_filtered else "off_schedule"
    if installed_at:
        slots = [slot for slot in slots if slot >= installed_at]
    if not slots:
        return "before_installation"
    stop = runtime.get("business_cutoff") or runtime.get("window_end")
    end = (
        datetime.combine(day, time.fromisoformat(stop), CN_TZ)
        if stop
        else min(slots)
        + timedelta(seconds=float(runtime.get("timeout_s", 0)) + float(runtime.get("grace_s", 0)))
    )
    return "not_due" if now < end else "due"


def expected_source_days(
    days: list[str],
    now: datetime,
    sources: Mapping[str, SourceSpec],
    manifest: dict[str, Any],
    *,
    edition: str,
    registered: dict[str, Any] | None,
    installed_at: datetime | None,
    gov_sites: frozenset[str],
) -> list[ExpectedSourceDay]:
    """先按日历与发行/登记生成应采键；调用、入库均在随后左联接。"""
    task_by_run = {}
    for name, task in manifest.items():
        if task.get("edition") != "standard" and edition == "standard":
            continue
        runtime = task.get("runtime", {})
        argv = runtime.get("argv", [])
        if runtime.get("entry") == "my_trader_pkg.intel.live_scan":
            task_by_run["live"] = (name, task)
        elif (
            runtime.get("entry") == "my_trader_pkg.intel.run_batch"
            and "--batch" in argv
            and "--backfill-source" not in argv
        ):
            task_by_run[argv[argv.index("--batch") + 1]] = (name, task)

    since = date.fromisoformat(days[-1])
    observations = []
    for offset in range((now.date() - since).days + 1):
        day = since + timedelta(days=offset)
        for sid, spec in sources.items():
            channels = spec.channels
            if not {"intel_events", "theme_support"}.intersection(channels) or sid in _MERGED:
                continue
            # 周/季是发布频率，取数入口仍然由盘后批逐日检查是否有新报告期。
            frequency = "afterclose" if spec.frequency == "weekly" else spec.frequency
            kinds = ("gov_watch",) if sid in gov_sites else _RUN_KINDS.get(sid, (frequency,))
            for kind in kinds:
                selected = task_by_run.get(kind)
                if selected is None:
                    continue
                name, task = selected
                if (
                    spec.status != "active"
                    or not task.get("enabled", True)
                    or not task.get("dispatch", True)
                ):
                    state = "disabled"
                else:
                    state = _slot_state(task, day, now, installed_at)
                    if (
                        state == "due"
                        and registered is not None
                        and (name not in registered or not registered[name].get("enabled", True))
                    ):
                        state = "blocked"
                observations.append(ExpectedSourceDay(day.isoformat(), sid, kind, name, state))
    return observations


def registered_slot_facts(
    ledger: Path,
    task: str,
    day: str,
    rows: tuple[tuple[str, str, str, str], ...],
    heartbeat_path: Path,
) -> tuple[str, str | None]:
    """给出槽事实；只有心跳身份与槽内调用一致时才链接该次收据。"""
    if not ledger.is_file():
        return "槽账本缺失", None
    selected = [(slot, status, detail) for name, slot, status, detail in rows if name == task]
    if not selected:
        return "槽 0 个", None
    evidence = f"槽 {len(selected)} 个 ({', '.join(sorted({x[1] for x in selected}))})"
    try:
        hb = json.loads(heartbeat_path.read_text(encoding="utf-8"))
        if not isinstance(hb, dict):
            return evidence, None
        if hb.get("project_task_id") == task and hb.get("business_day", hb.get("date")) == day:
            for slot, _, detail in selected:
                if hb.get("project_slot") != slot:
                    continue
                fact = json.loads(detail)
                invocation = hb.get("project_invocation_id")
                if (
                    invocation
                    and isinstance(fact, dict)
                    and fact.get("invocation_id") == invocation
                ):
                    return evidence, invocation
    except (OSError, ValueError) as exc:
        _LOG.warning(
            "槽收据关联不可证 task=%s day=%s heartbeat=%s: %s",
            task,
            day,
            heartbeat_path,
            exc,
        )
    return evidence, None


def documents_ingested_by_day(
    conn: sqlite3.Connection, since: date, until: date
) -> dict[tuple[str, str], int]:
    """只按实际北京时间入库计数，发布日不参与联接。"""
    end = until + timedelta(days=1)
    bounds = (since.isoformat(), end.isoformat())
    rows = conn.execute(
        "SELECT date(julianday(ingested_at) + 8.0/24), source_id, COUNT(*) FROM documents "
        "WHERE julianday(ingested_at) + 8.0/24 >= julianday(?) "
        "AND julianday(ingested_at) + 8.0/24 < julianday(?) GROUP BY 1, 2",
        bounds,
    )
    return {(day, source): n for day, source, n in rows}
