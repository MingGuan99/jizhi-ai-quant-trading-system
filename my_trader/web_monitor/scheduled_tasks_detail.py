"""计划任务页的按需投影：单任务详情、历史、「为什么没跑」、时间线、漂移、日志尾与诊断包。

与 ``scheduled_tasks_status`` 同一纪律：只读、只做投影与合成，判据全部取自后者与既有
权威模块；本模块不随列表轮询调用。
"""

from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from collections.abc import Iterable
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common import catchup_sweep
from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn
from web_monitor.scheduled_tasks_status import (
    ACTIVE_STATUSES,
    COMMANDS,
    DONE_STATUSES,
    MAX_LOOKBACK_DAYS,
    PENDING_STATUSES,
    TODAY_SLOT_PREVIEW,
    Sources,
    day_slots,
    dispatcher_card,
    health,
    overview,
    registration_window,
    slot_instant,
    task_row,
    task_rows,
)

ZERO_DISPATCH_GAP = timedelta(minutes=15)
LOG_TAIL_MAX_BYTES = 256 * 1024
LOG_TAIL_MAX_LINES = 500
LOG_FILES = {"dispatcher": "project_scheduler.log", "runner": "project_task_runner.log"}
_UPSTREAM_FAILED = frozenset({"failed", "rejected", "unknown", "missed"})
_PHYSICAL_REASONS = frozenset(
    {
        "physical_query_failed",
        "platform_unsupported",
        "physically_disabled",
        "leaf_temporarily_disabled_overdue",
        "leaf_task_missing",
        "leaf_must_be_disabled",
    }
)
_DISPATCHER_REASONS = frozenset(
    {"dispatcher_paused", "dispatcher_stalled", "dispatcher_operator_pause"}
)
#: 派发器处于这些状态时，受管任务当前不会被派发。
_DISPATCHER_BLOCKING = frozenset(
    {"paused", "stalled", "waiting_registration", "waiting_lock", "unregistered", "unknown"}
)


# ---------------------------------------------------------------------------
# 单任务：详情、历史、为什么没跑
# ---------------------------------------------------------------------------


def history(task: str, sources: Sources, days: int) -> list[dict[str, Any]]:
    result = []
    for offset in range(max(1, min(days, MAX_LOOKBACK_DAYS))):
        day = sources.now.date() - timedelta(days=offset)
        entries, readable = day_slots(task, day, sources)
        result.append(
            {
                "day": day.isoformat(),
                "readable": readable,
                "health": health(entries, readable),
                "counts": dict(Counter(item["status"] for item in entries)),
                "slots": entries[-TODAY_SLOT_PREVIEW * 4 :],
            }
        )
    return result


def _advice(row: dict[str, Any]) -> list[dict[str, str]]:
    physical = row["physical_name"]
    advice: list[dict[str, str]] = []
    reasons = set(row["reasons"])
    if reasons & {"physically_disabled", "leaf_temporarily_disabled_overdue"}:
        advice.append(
            {
                "text": "按物理名启用该任务；重注册会原样延续禁用态，修不好",
                "command": COMMANDS["enable_physical"].format(physical=physical),
            }
        )
    if reasons & {"registration_mismatch", "registration_missing_task", "registration_absent"}:
        advice.append({"text": "在注册业务窗口之外重注册", "command": COMMANDS["register"]})
    if row["pending_requests"]:
        advice.append(
            {
                "text": "存在未消费请求，可能阻塞后续槽位；先演练结清再决定是否执行",
                "command": COMMANDS["settle_rehearsal"],
            }
        )
    advice.append(
        {
            "text": "核对物理任务定义",
            "command": COMMANDS["query_physical"].format(physical=physical),
        }
    )
    return advice


def task_detail(task: str, sources: Sources) -> dict[str, Any]:
    row = task_row(task, sources)
    spec = sources.manifest.get(task) or {}
    receipt = sources.receipt
    recent: list[dict[str, Any]] = []
    for offset in range(MAX_LOOKBACK_DAYS):
        entries, _ = day_slots(task, sources.now.date() - timedelta(days=offset), sources)
        recent.extend(
            reversed([item for item in entries if item["status"] not in {"planned", "no_record"}])
        )
        if len(recent) >= 10:
            break
    runtime = spec.get("runtime", {}) if isinstance(spec.get("runtime", {}), dict) else {}
    pending = sources.pending_requests
    return {
        **row,
        "manifest": {
            "entry": spec.get("entry"),
            "note": spec.get("note"),
            "additional_schedules": spec.get("additional_schedules", []),
            "catchup": runtime.get("catchup", "never"),
            "calendar_policy": runtime.get("calendar_policy"),
            "depends_on": list(runtime.get("depends_on", [])),
        },
        "registration": {
            "registration_id": receipt.get("registration_id") if receipt else None,
            "registration_state": receipt.get("registration_state") if receipt else None,
            "manifest_sha256": receipt.get("manifest_sha256") if receipt else None,
            "installed_manifest_sha256": sources.registration.manifest_sha256,
            "temporarily_disabled": task in (receipt.get("temporarily_disabled") or []),
            "overdue_since": sources.overdue.get(task),
        },
        "recent_slots": recent[:10],
        "requests": None if pending is None else [r for r in pending if r.get("task") == task],
        "advice": _advice(row),
    }


def _step(key: str, title: str, ok: bool | None, code: str, source: str, value: Any) -> dict:
    return {"key": key, "title": title, "ok": ok, "code": code, "source": source, "value": value}


def explain(task: str, sources: Sources) -> dict[str, Any]:
    """「为什么没跑」：固定顺序逐条结论；``ok=None`` 表示在等别人，不算本任务的失败。"""
    row = task_row(task, sources)
    reasons = row["reasons"]
    config = [code for code in reasons if code not in _PHYSICAL_REASONS | _DISPATCHER_REASONS]
    physical_hits = [code for code in reasons if code in _PHYSICAL_REASONS]
    physical = row["sources"]["physical"]["state"]
    settled = row["state"] == "not_applicable" or bool(sources.global_reasons)
    steps = [
        _step(
            "registration",
            "清单与登记",
            not config,
            config[0] if config else "ok",
            "manifest+registration",
            {"state": row["state"], "reasons": config},
        ),
        _step(
            "physical",
            "物理启用",
            None if settled else not physical_hits,
            physical_hits[0] if physical_hits else f"physical_{physical}",
            "windows",
            {"physical_name": row["physical_name"], "state": physical},
        ),
    ]
    card = dispatcher_card(sources)
    dispatcher_ok: bool | None = None
    dispatcher_code = "os_triggered"
    if row["dispatch"]:
        dispatcher_code = "dispatcher_" + card["state"]
        if card["state"] == "running":
            dispatcher_ok = True
        elif card["state"] in _DISPATCHER_BLOCKING:
            dispatcher_ok = False
    steps.append(
        _step(
            "dispatcher",
            "派发器状态",
            dispatcher_ok,
            dispatcher_code,
            "heartbeat",
            {"state": card["state"], "heartbeat_age_s": card["heartbeat_age_s"]},
        )
    )
    manifest = sources.manifest
    deps = catchup_sweep.upstreams(manifest, task, list(manifest)) if task in manifest else ()
    today = sources.now.date()
    upstream: list[dict[str, Any]] = []
    for dep in deps:
        entries, readable = day_slots(dep, today, sources)
        seen = [item for item in entries if item["status"] not in {"planned", "no_record"}]
        status = seen[-1]["status"] if seen else ("unreadable" if not readable else "none")
        upstream.append({"task": dep, "status": status, "slot": seen[-1]["slot"] if seen else None})
    failed_up = [item for item in upstream if item["status"] in _UPSTREAM_FAILED]
    waiting_up = [
        item for item in upstream if item["status"] not in DONE_STATUSES | _UPSTREAM_FAILED
    ]
    entries = [
        item for item in row["today"]["slots"] if item["status"] not in {"planned", "no_record"}
    ]
    latest = entries[-1] if entries else None
    status = latest["status"] if latest else None
    if not row["today"]["readable"]:
        slot_ok: bool | None = None
        slot_code = "ledger_unreadable"
    elif status is None:
        slot_ok, slot_code = None, "no_slot_today"
    elif status in DONE_STATUSES:
        slot_ok, slot_code = True, f"slot_{status}"
    elif status in PENDING_STATUSES:
        # 等输入或等派发：上游有问题时由下一条给出结论，不算到本任务头上。
        slot_ok = None if (failed_up or waiting_up) else False
        slot_code = f"slot_{status}"
    elif status in ACTIVE_STATUSES:
        slot_ok, slot_code = None, f"slot_{status}"
    else:
        slot_ok, slot_code = False, f"slot_{status}"
    steps.append(_step("slot", "今日槽位", slot_ok, slot_code, "ledger", latest))
    steps.append(
        _step(
            "upstream",
            "门控上游",
            None if not upstream else (False if failed_up else (None if waiting_up else True)),
            "no_upstream"
            if not upstream
            else ("upstream_failed" if failed_up else ("upstream_pending" if waiting_up else "ok")),
            "ledger",
            upstream,
        )
    )
    pending = row["pending_requests"]
    steps.append(
        _step(
            "requests",
            "未决请求",
            None if pending is None else pending == 0,
            "requests_unreadable"
            if pending is None
            else ("ok" if pending == 0 else "requests_pending"),
            "ledger",
            {"count": pending, "command": COMMANDS["settle_rehearsal"] if pending else None},
        )
    )
    first = next((step["key"] for step in steps if step["ok"] is False), None)
    return {
        "task": task,
        "observed_at": sources.now.isoformat(),
        "first_failed": first,
        "steps": steps,
    }


# ---------------------------------------------------------------------------
# 时间线、漂移、日志与诊断包
# ---------------------------------------------------------------------------


def _claim_instant(entry: dict[str, Any]) -> datetime | None:
    claimed = parse_iso_cn(entry.get("claimed_at"))
    if claimed is not None:
        return claimed
    # 没有认领时刻的旧记录：已提交过的状态按准点处理，其余视为从未提交。
    if entry["status"] in ACTIVE_STATUSES | {"completed", "failed", "unknown", "superseded"}:
        return slot_instant(entry["slot"])
    return None


def zero_dispatch_gaps(
    entries: Iterable[dict[str, Any]], now: datetime, day: date
) -> list[dict[str, str]]:
    """有到期槽却连续 15 分钟没有任何提交的区间。

    某个槽的计划时刻已过 15 分钟，它没有在这 15 分钟内被认领，且同一时段内没有任何槽
    被认领，则从该槽的计划时刻起记为空窗，直到下一次有槽被认领（或当前时刻、当日结束）。
    物理禁用被跳过的槽与被拒绝的槽不算到期未派发。
    """
    end_of_day = datetime.combine(day + timedelta(days=1), time.min, CN_TZ)
    horizon = min(now, end_of_day)
    claims = sorted(at for entry in entries if (at := _claim_instant(entry)) is not None)
    gaps: list[tuple[datetime, datetime]] = []
    for entry in entries:
        scheduled = slot_instant(entry["slot"])
        if (
            scheduled is None
            or entry["status"] in {"planned", "skipped", "rejected"}
            or scheduled + ZERO_DISPATCH_GAP > horizon
        ):
            continue
        own = _claim_instant(entry)
        if own is not None and own < scheduled + ZERO_DISPATCH_GAP:
            continue
        first = bisect_left(claims, scheduled)
        if first < len(claims) and claims[first] < scheduled + ZERO_DISPATCH_GAP:
            continue
        until = claims[first] if first < len(claims) else horizon
        gaps.append((scheduled, min(until, horizon)))
    merged: list[tuple[datetime, datetime]] = []
    for start, stop in sorted(gaps):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], stop))
        else:
            merged.append((start, stop))
    return [{"start": start.isoformat(), "end": stop.isoformat()} for start, stop in merged]


def timeline(sources: Sources, day: date) -> dict[str, Any]:
    """指定业务日的派发时间线；分钟级任务按小时聚合，避免单日上万个点。"""
    readable = sources.ledger_day(day) is not None
    slots: list[dict[str, Any]] = []
    minute_buckets: list[dict[str, Any]] = []
    every: list[dict[str, Any]] = []
    for task, spec in sources.manifest.items():
        if sources.exclusion(task) is not None:
            continue
        entries, _ = day_slots(task, day, sources)
        every.extend(entries)
        if spec.get("type") == "minute":
            hours: dict[str, Counter[str]] = {}
            for entry in entries:
                hours.setdefault(entry["slot"][11:13], Counter())[entry["status"]] += 1
            minute_buckets.extend(
                {"task": task, "hour": hour, "counts": dict(counts)}
                for hour, counts in sorted(hours.items())
            )
        else:
            slots.extend({"task": task, **entry} for entry in entries)
    slots.sort(key=lambda item: (item["slot"], item["task"]))
    heartbeat_gaps = []
    ts = parse_iso_cn(sources.heartbeat.get("ts")) if sources.heartbeat else None
    if day == sources.now.date() and ts is not None and sources.dispatcher_stalled:
        # 心跳文件只有最新一拍，没有历史：只能给出当前这一段未结束的缺口。
        heartbeat_gaps.append({"start": ts.isoformat(), "end": sources.now.isoformat()})
    return {
        "day": day.isoformat(),
        "observed_at": sources.now.isoformat(),
        "readable": readable,
        "slots": slots,
        "minute_buckets": minute_buckets,
        "heartbeat_gaps": heartbeat_gaps,
        "heartbeat_history_available": False,
        "zero_dispatch_gaps": zero_dispatch_gaps(every, sources.now, day) if readable else [],
        "gap_threshold_minutes": int(ZERO_DISPATCH_GAP.total_seconds() // 60),
    }


def drift(sources: Sources) -> dict[str, Any]:
    """清单与收据的逐任务差异；收据不保存逐任务清单摘要，入口与参数级差异只能给出绑定缺失。"""
    registration, receipt = sources.registration, sources.receipt
    manifest = registration.manifest
    changes: list[dict[str, str]] = []
    # 收据通过核验即与清单同摘要，没有差异；只在未通过核验时逐任务对照。
    if registration.receipt_problem is not None and manifest and receipt:
        registered = [name for name in receipt.get("tasks", ()) if isinstance(name, str)]
        expected = {
            name
            for name, spec in manifest.items()
            if spec.get("dispatch", True) is not False and sources.exclusion(name) is None
        }
        manifest_disabled = {
            name for name, spec in manifest.items() if not spec.get("enabled", True)
        }
        receipt_disabled = set(receipt.get("disabled_tasks", ()))
        raw_actions, raw_wrappers = receipt.get("actions"), receipt.get("wrapper_arguments")
        actions = raw_actions if isinstance(raw_actions, dict) else {}
        wrappers = raw_wrappers if isinstance(raw_wrappers, dict) else {}
        known = set(registered) & set(manifest)
        for change, names in (
            ("added", expected - set(registered)),
            ("removed", set(registered) - set(manifest)),
            ("disabled_in_manifest", (manifest_disabled & known) - receipt_disabled),
            ("enabled_in_manifest", (receipt_disabled & known) - manifest_disabled),
            ("binding_missing", {n for n in known if n not in actions or n not in wrappers}),
        ):
            changes += [{"task": name, "change": change} for name in sorted(names)]
    return {
        "observed_at": sources.now.isoformat(),
        "readable": bool(manifest) and bool(receipt),
        "reason": sources.global_reasons[0] if sources.global_reasons else None,
        "in_sync": registration.receipt_problem is None,
        "manifest_sha256": registration.manifest_sha256,
        "receipt_manifest_sha256": receipt.get("manifest_sha256") if receipt else None,
        "registration_state": receipt.get("registration_state") if receipt else None,
        "changes": changes,
        "entry_level_diff_available": False,
        "registration_window": registration_window(sources.now),
        "command": COMMANDS["register"],
    }


def log_tail(kind: str, *, lines: int, task: str | None, state: Path | None) -> dict[str, Any]:
    """有界日志尾：最多读末尾 256 KB，按 UTF-8 解码并替换坏字节。"""
    lines = max(1, min(lines, LOG_TAIL_MAX_LINES))
    result: dict[str, Any] = {"kind": kind, "readable": False, "lines": [], "truncated": False}
    if state is None:
        return result
    path = state / "logs" / LOG_FILES[kind]
    try:
        with path.open("rb") as handle:
            size = handle.seek(0, 2)
            start = max(0, size - LOG_TAIL_MAX_BYTES)
            handle.seek(start)
            raw = handle.read(LOG_TAIL_MAX_BYTES)
    except OSError:
        return result
    text = raw.decode("utf-8", errors="replace").splitlines()
    if start > 0 and text:
        text = text[1:]  # 从文件中段读起，首行不完整
    if task:
        text = [line for line in text if task in line]
    result.update(
        readable=True,
        size_bytes=size,
        truncated=start > 0 or len(text) > lines,
        lines=text[-lines:],
    )
    return result


_RECEIPT_SUMMARY_KEYS = (
    "registration_id",
    "registration_state",
    "manifest_sha256",
    "execution_contract_version",
    "dispatcher_enabled",
    "tasks",
    "disabled_tasks",
    "temporarily_disabled",
    "temporarily_disabled_since",
    "task_allowlist",
    "windows_task_names",
)


def diagnostics(sources: Sources) -> dict[str, Any]:
    """诊断包：收据只带登记摘要字段，不含运行环境与动作原文。"""
    rows = task_rows(sources)
    receipt = sources.receipt
    return {
        "observed_at": sources.now.isoformat(),
        "overview": overview(sources, rows),
        "tasks": rows,
        "heartbeat": sources.heartbeat,
        "registration": {key: receipt[key] for key in _RECEIPT_SUMMARY_KEYS if key in receipt},
        "control": sources.control,
        "drift": drift(sources),
        "logs": {
            kind: log_tail(kind, lines=200, task=None, state=sources.state) for kind in LOG_FILES
        },
    }
