"""信息采集读模型的产物、来源和分页投影。"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import logging
import math
import re
import sqlite3
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from statistics import median
from typing import Any, Iterator

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.market_state.store import read_state, state_path
from my_trader_pkg.intel.source_registry import SOURCES
from my_trader_pkg.intel.store import IntelStore, read_intensity_day_eligibility
from my_trader_pkg.intel.theme_input_contract import read_theme_publication
from my_trader_pkg.intel.thermometer import read_thermo
from web_monitor.collection_status_schedule import (
    ARTIFACTS,
    COLLECTION,
    DOWNSTREAM,
    PERIODS,
    PREFIX,
    TASKS,
    TERMINAL,
    ScheduleDay,
    instant,
    last_trading_day,
    schedule_day,
    time_text,
)
from web_monitor.intel_state import guarded_intel_config
from web_monitor.schedule_registration import READ_ERRORS, display_code, identity, section

logger = logging.getLogger(__name__)

_REPORTS = {
    "golden_source": "黄金源对账",
    "expected_items": "应采条目清单",
    "calibration": "漏采与时效校准总表",
}
_REPORT_TITLES = {
    "golden_source": "黄金源对账报告",
    "expected_items": "应采条目清单",
    "calibration": "漏采与时效校准报告",
}
_REPORT_COUNTS = (
    (re.compile(r"- 金标准条目: ([0-9]{1,12})"), "金标准条目"),
    (re.compile(r"- 窗内应采条目: ([0-9]{1,12})"), "窗内应采条目"),
    (re.compile(r"- 应采条目: ([0-9]{1,12}) \(窗内; 全表 [0-9]{1,12} 行\)"), "窗内应采条目"),
)
_CALIBRATION_CLASSES = ("漏采", "交叉覆盖", "时间未知", "迟采", "准点")
_REPORT_CLASSES = re.compile(
    r"- 五类互斥: " + " ".join(label + r"=([0-9]{1,12})" for label in _CALIBRATION_CLASSES)
)
_NON_PRODUCTION = {"backfill", "gap"}
_QUERY_PROGRESS_INTERVAL = 1000
_QUERY_PROGRESS_LIMIT = 1000


class InvalidCursor(ValueError):
    """游标与当前查询的日期或筛选不匹配。"""


def page(rows: list[dict], limit: int, cursor: str | None, query: tuple, key) -> dict:
    fingerprint = hashlib.sha256(repr(query).encode()).hexdigest()
    if cursor is not None:
        try:
            decoded = base64.b64decode(cursor, altchars=b"-_", validate=True)
            marker, previous = json.loads(decoded)
            if marker != fingerprint or not isinstance(previous, list):
                raise InvalidCursor
            if not all(isinstance(value, str) for value in previous):
                raise InvalidCursor
            if len(previous) != (2 if query[0] == "slots" else 1):
                raise InvalidCursor
        except (ValueError, TypeError, binascii.Error) as exc:
            raise InvalidCursor from exc
        rows = [row for row in rows if key(row) > tuple(previous)]
    selected = rows[:limit]
    next_cursor = None
    if len(rows) > limit:
        value = json.dumps([fingerprint, key(selected[-1])], separators=(",", ":"), allow_nan=False)
        next_cursor = base64.urlsafe_b64encode(value.encode()).decode()
    return {"rows": selected, "next_cursor": next_cursor}


def _slot_key(row: dict) -> tuple[str, str]:
    # 槽协议为固定 ISO 分钟，反转数字即可在键比较中实现 DESC。
    return row["slot"].translate(str.maketrans("0123456789", "9876543210")), row["task_id"]


def context(day: date | None) -> tuple[date, datetime, dict[str, str]]:
    now = now_cn()
    day = day or now.date()
    return day, now, {"requested_date": day.isoformat(), "observed_at": now.isoformat()}


def slots(
    day: date | None,
    scope: str,
    task_id: str | None,
    slot: str | None,
    facet: str,
    period: str,
    limit: int,
    cursor: str | None,
) -> dict:
    day, now, base = context(day)
    group = COLLECTION if scope == "collection" else DOWNSTREAM
    tasks = (task_id,) if task_id else group
    observation = schedule_day(day, now, tasks)
    artifact_checks: dict[str, list[dict]] = defaultdict(list)
    for artifact in _artifact_rows(day, now, observation, tasks):
        artifact_checks[artifact["task_id"]].append(artifact)
    for row in observation.rows:
        checks = artifact_checks.get(row["task_id"], [])
        row["artifact_checks"] = checks
        if row["due"] and any(check["status"] == "overdue" for check in checks):
            row["issue"] = True
            row["reason_code"] = row["reason_code"] or "artifact_overdue"
    predicates = {
        "all": lambda row: True,
        "due": lambda row: row["due"],
        "terminal": lambda row: row["due"] and row["run_state"] in TERMINAL,
        "unresolved": lambda row: row["due"] and row["run_state"] not in TERMINAL,
        "issues": lambda row: row["issue"],
    }
    rows = [
        row
        for row in observation.rows
        if (slot is None or row["slot"] == slot)
        and (period == "all" or PERIODS[row["task_id"].removeprefix(PREFIX)] == period)
        and predicates[facet](row)
    ]
    single_product = task_id is not None and task_id.removeprefix(PREFIX) in ARTIFACTS
    planned = [row["slot"] for row in observation.rows if row["planned"]]
    scheduled = planned[0] if single_product and len(planned) == 1 else None
    expected_day = day if scheduled else None
    if task_id == PREFIX + "market_state":
        expected_day = last_trading_day(day, observation.calendar_state)
        if observation.calendar_state != "trading":
            scheduled = None
    return {
        **base,
        "state": (
            "ok"
            if observation.reason is None
            else "partial"
            if observation.rows or observation.ledger_readable
            else "unavailable"
        ),
        "reason_code": observation.reason,
        "day_context": {
            "calendar_state": observation.calendar_state,
            "expected_snapshot_date": expected_day.isoformat() if expected_day else None,
            "scheduled_at": scheduled,
        },
        **page(rows, limit, cursor, ("slots", day, scope, task_id, slot, facet, period), _slot_key),
    }


@contextmanager
def _query_budget(store: IntelStore) -> Iterator[None]:
    """限制缺日期索引的观测查询，越界时由 SQLite 整条中断。"""
    # 当前调用独占短命只读连接，后台写方与其他请求有各自连接。
    connection = store._conn
    calls = 0

    def progress() -> int:
        nonlocal calls
        calls += 1
        return int(calls > _QUERY_PROGRESS_LIMIT)

    connection.set_progress_handler(progress, _QUERY_PROGRESS_INTERVAL)
    try:
        yield
    finally:
        connection.set_progress_handler(None, 0)


def _count_supply(store: IntelStore, day: date, artifact: str) -> int:
    if artifact == "documents":
        return store.count_documents(day.isoformat())
    # 事件为可变簇，最近新证据归日只能证明当前可见供给。
    with _query_budget(store):
        return store.query_rows(
            "SELECT COUNT(*) AS n FROM events WHERE last_doc_date=?", (day.isoformat(),)
        )[0]["n"]


def _artifact_fact(
    cfg, artifact: str, day: date
) -> tuple[bool | None, str | None, str | None, int | None, str | None]:
    """返回产物在场事实、日期、时刻、条数和独立生产调用身份。"""
    try:
        if artifact == "afterclose_seal":
            receipt = read_theme_publication(
                cfg.data_dir / "theme-inputs", artifact_type="theme.afterclose", business_day=day
            )
            actual = receipt.get("business_day")
            if actual == day.isoformat():
                return (
                    True,
                    actual,
                    time_text(receipt.get("as_of")),
                    None,
                    identity(receipt.get("producer_run_id")),
                )
        elif artifact == "market_state":
            payload = read_state(cfg, day)
            if payload:
                return True, day.isoformat(), time_text(payload.get("generated_at")), None, None
            if not state_path(cfg, day).exists() and cfg.market_state_dir.is_dir():
                return False, None, None, None, None
        elif artifact == "thermometer":
            payload = read_thermo(cfg, day)
            if payload:
                return True, day.isoformat(), None, None, None
            if (
                cfg.thermo_dir.is_dir()
                and not (cfg.thermo_dir / f"thermo_{day:%Y%m%d}.json").exists()
            ):
                return False, None, None, None, None
        else:
            with closing(IntelStore.open_read_only(cfg.db_path)) as store:
                if artifact == "theme_intensity":
                    expected = day.isoformat()
                    latest = store.query_rows(
                        "SELECT MAX(date) AS date FROM theme_intensity WHERE date<=?", (expected,)
                    )[0]["date"]
                    if latest != expected:
                        return False, latest, None, None, None
                    lineage = store.intensity_lineage(day)
                    eligible, _ = read_intensity_day_eligibility(cfg.db_path, day)
                    if lineage and eligible:
                        actual = store.query_rows(
                            "SELECT MAX(snapshot_at) AS generated_at, COUNT(*) AS n "
                            "FROM theme_intensity WHERE date=?",
                            (expected,),
                        )[0]
                        return True, expected, time_text(actual["generated_at"]), actual["n"], None
                else:
                    n = _count_supply(store, day, artifact)
                    return n > 0, day.isoformat() if n else None, None, n, None
    except FileNotFoundError:
        if artifact == "afterclose_seal" and (cfg.data_dir / "theme-inputs/published").is_dir():
            return False, None, None, None, None
    except (*READ_ERRORS, sqlite3.Error):
        logger.debug("采集产物读取失败：%s %s", artifact, day, exc_info=True)
    return None, None, None, None, None


def _artifact_rows(
    day: date, now: datetime, observation: ScheduleDay, tasks: tuple[str, ...]
) -> list[dict]:
    cfg = guarded_intel_config()
    rows = []
    for batch, artifacts in ARTIFACTS.items():
        task_id = PREFIX + batch
        if task_id not in tasks:
            continue
        planned = [row for row in observation.rows if row["task_id"] == task_id and row["planned"]]
        runtime = observation.registration.manifest.get(task_id, {}).get("runtime", {})
        registration_state, _ = observation.registration.status(task_id)
        # 业务输出截止须有显式声明，提交窗口和执行预算均不代替产物合同。
        cutoff = runtime.get("business_cutoff")
        deadline = instant(f"{day.isoformat()}T{cutoff}+08:00") if cutoff and planned else None
        for artifact in artifacts:
            exists, actual, generated, n, producer = _artifact_fact(cfg, artifact, day)
            product = artifact not in {"documents", "events"}
            product_deadline = deadline if product else None
            if exists is True:
                status = "present"
            elif registration_state == "excluded" or (observation.plan_complete and not planned):
                status = "not_applicable"
            elif planned and all(not row["due"] for row in planned):
                status = "not_due"
            elif exists is False and product and observation.plan_complete and planned:
                if product_deadline is not None:
                    status = "overdue" if now >= product_deadline else "not_due"
                else:
                    status = "missing"
            elif exists is False and n is not None:
                status = "missing"
            else:
                status = "unknown"
            rows.append(
                {
                    "artifact_id": artifact,
                    "task_id": task_id,
                    "expected_date": day.isoformat() if planned else None,
                    "actual_date": actual,
                    "generated_at": generated,
                    "deadline": product_deadline.isoformat() if product_deadline else None,
                    "status": status,
                    "evidence_ref": artifact if exists is not None else None,
                    "evidence_scope": "day" if exists else None,
                    "producer_run_id": producer,
                    "row_count": n,
                }
            )
    return rows


def _report_summary(payload: str, title: str) -> str | None:
    """只读取固定标题及正文开头的公开数字，任何原始正文都不回传。"""
    lines = payload.splitlines()
    if not lines or lines[0] != title:
        return None
    counts: dict[str, str] = {}
    for line in lines[1:10]:
        if line == "- 按源分表:" or line.startswith("|"):
            break
        for pattern, label in _REPORT_COUNTS:
            if match := pattern.fullmatch(line):
                counts.setdefault(label, str(int(match[1])))
        if match := _REPORT_CLASSES.fullmatch(line):
            for label, value in zip(_CALIBRATION_CLASSES, match.groups(), strict=True):
                counts.setdefault(label, str(int(value)))
    return "，".join(f"{label} {count}" for label, count in counts.items()) or None


def _reports(day: date, edition: str | None) -> dict:
    reports_dir = guarded_intel_config().data_dir / "reports"
    rows = []
    for key, name in _REPORTS.items():
        path = reports_dir / f"{key}_{day.isoformat()}.md"
        summary = None
        absent = False
        try:
            with path.open(encoding="utf-8") as stream:
                summary = _report_summary(stream.read(8192), f"# {_REPORT_TITLES[key]} {day}")
        except FileNotFoundError:
            absent = True
        except (OSError, ValueError):
            logger.debug("采集报表读取失败：%s %s", key, day, exc_info=True)
        if summary is not None:
            status = "present"
        elif absent and edition == "standard":
            status, summary = "not_applicable", "本安装未配置该报表"
        else:
            status, summary = "unknown", "当日报表待核"
        rows.append(
            {
                "report_id": key,
                "name": name,
                "business_date": day.isoformat(),
                "status": status,
                "summary": summary,
            }
        )
    if all(row["status"] == "not_applicable" for row in rows):
        return section("not_applicable", rows, "edition_excluded")
    if any(row["status"] == "unknown" for row in rows):
        return section("partial", rows, "report_unconfirmed")
    return section("ok", rows, ref="reports")


def overview(day: date | None) -> dict:
    day, now, base = context(day)
    observation = schedule_day(day, now, (*COLLECTION, *DOWNSTREAM))
    artifacts = _artifact_rows(day, now, observation, (*COLLECTION, *DOWNSTREAM))
    products = [row for row in artifacts if row["artifact_id"] not in {"documents", "events"}]
    overdue = sum(row["status"] == "overdue" for row in products)
    overdue_known = observation.plan_complete and all(
        row["status"] in {"present", "overdue", "not_due", "not_applicable"} for row in products
    )
    due = sum(row["due"] for row in observation.rows if row["task_id"] in COLLECTION)
    terminal = sum(
        row["due"] and row["run_state"] in TERMINAL
        for row in observation.rows
        if row["task_id"] in COLLECTION
    )
    terminal_known = observation.plan_complete and observation.ledger_readable
    counts = {
        "due": due if observation.plan_complete else None,
        "terminal": terminal if terminal_known else None,
        "unresolved": due - terminal if terminal_known else None,
        "overdue_artifacts": overdue if overdue_known else None,
    }
    counts_reason = observation.reason or (
        "artifact_deadline_unconfirmed" if not overdue_known else None
    )
    artifact_unknown = any(row["status"] == "unknown" for row in artifacts)
    return {
        **base,
        "scope": observation.registration.scope(TASKS),
        "counts": section(
            "ok" if counts_reason is None else "partial",
            counts,
            counts_reason,
            "slot_ledger" if observation.ledger_readable else None,
        ),
        "artifacts": section(
            "partial" if artifact_unknown else "ok",
            artifacts,
            "artifact_unconfirmed" if artifact_unknown else None,
        ),
        "reports": _reports(day, observation.registration.edition),
    }


def _lag_by_source(store: IntelStore, day: date) -> dict[str, dict]:
    # 存储合同的入库时刻按上海时区写入。相邻 UTC 日也纳入候选，以核对带偏移旧数据。
    start = (day - timedelta(days=1)).isoformat() if day > date.min else day.isoformat()
    end = (
        (day + timedelta(days=2)).isoformat()
        if day < date.max - timedelta(days=1)
        else "9999-12-31Z"
    )
    with _query_budget(store):
        records = store.query_rows(
            "SELECT source_id, published_at, ingested_at FROM documents "
            "WHERE source_id != '' AND ingested_at >= ? AND ingested_at < ?",
            (start, end),
        )
    durations: dict[str, list[float]] = defaultdict(list)
    invalid: dict[str, int] = defaultdict(int)
    for record in records:
        entered = instant(record["ingested_at"])
        if entered is None:
            if str(record["ingested_at"])[:10] == day.isoformat():
                invalid[record["source_id"]] += 1
            continue
        if entered.astimezone(CN_TZ).date() != day:
            continue
        published = instant(record["published_at"])
        source_id = record["source_id"]
        if published is None or entered < published:
            invalid[source_id] += 1
        else:
            durations[source_id].append((entered - published).total_seconds())
    return {
        key: {
            "sample_count": len(durations[key]) + invalid[key],
            "invalid_time_count": invalid[key],
            "median_seconds": median(durations[key]) if durations[key] else None,
        }
        for key in durations.keys() | invalid.keys()
    }


def _safe_watermark(value: Any) -> str | None:
    if isinstance(value, str) and re.fullmatch(r"[-+T:0-9.Z ]{1,32}", value):
        return value
    return None


def _nonnegative_int(value: Any) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _sqlite_flag(value: Any) -> bool | None:
    return bool(value) if type(value) is int and value in (0, 1) else None


def _attempt(record: dict) -> dict:
    production = (
        record.get("run_kind") not in _NON_PRODUCTION and record.get("note") != "degraded_skip"
    )
    ok = _sqlite_flag(record.get("ok"))
    empty = _sqlite_flag(record.get("silent_empty"))
    reason = None
    if record.get("note") == "degraded_skip":
        reason = "degraded_skip"
    elif empty is True:
        reason = "silent_empty"
    elif ok is False:
        reason = "source_failed"
    latency = record.get("latency_ms")
    return {
        "run_kind": display_code(record.get("run_kind")),
        "ok": ok,
        "silent_empty": empty,
        "n_rows": _nonnegative_int(record.get("n_rows")),
        "latency_ms": latency
        if isinstance(latency, (int, float))
        and not isinstance(latency, bool)
        and math.isfinite(latency)
        and latency >= 0
        else None,
        "watermark": _safe_watermark(record.get("watermark")),
        "observed_at": None,
        "reason_code": reason,
        "production": production,
    }


def _source_tasks(records: list[dict]) -> list[str]:
    """只把已知显示任务与生产健康记录的同名 run_kind 关联。"""
    return sorted(
        {
            PREFIX + row["run_kind"]
            for row in records
            if row["production"] and row["run_kind"] and PREFIX + row["run_kind"] in COLLECTION
        }
    )


def sources(
    day: date | None,
    source_id: str | None,
    category: str | None,
    channel: str | None,
    facet: str,
    limit: int,
    cursor: str | None,
) -> dict:
    day, now, base = context(day)
    attempts: dict[str, list] = defaultdict(list)
    aggregate: dict[str, dict] = {}
    coverage: dict[str, dict] = {}
    statuses: dict[str, str | None] = {}
    lag: dict[str, dict] | None = None
    failed: set[str] = set()
    observations: dict[str, list[dict[str, Any]]] = {}
    try:
        with closing(IntelStore.open_read_only(guarded_intel_config().db_path)) as store:
            readers = {
                "attempts": lambda: store.source_health_for(day),
                "aggregate": lambda: store.source_health_aggregate(day),
                "coverage": lambda: store.coverage_gap_probes_for(day),
                "runtime_status": store.source_statuses,
            }
            for key, reader in readers.items():
                try:
                    observations[key] = reader()
                except sqlite3.Error:
                    failed.add(key)
            try:
                lag = _lag_by_source(store, day)
            except sqlite3.Error:
                failed.add("lag_summary")
    except (OSError, sqlite3.Error):
        observations = {}
        failed.add("source_store")
    for record in observations.get("attempts", []):
        attempts[record["source_id"]].append(_attempt(record))
    for record in observations.get("aggregate", []):
        key = record["source_id"]
        runs = _nonnegative_int(record["runs"])
        ok_runs = _nonnegative_int(record["ok_runs"])
        # SQLite 的 SUM 会接受非布尔值，坏记录不能成为已证成功次数。
        if (
            runs is None
            or (ok_runs is not None and ok_runs > runs)
            or any(row["production"] and row["ok"] is None for row in attempts.get(key, []))
        ):
            ok_runs = None
        aggregate[key] = {"runs": runs, "ok_runs": ok_runs}
    for record in observations.get("coverage", []):
        coverage[record["source_id"]] = {
            "gap_count": _nonnegative_int(record["gap_count"]),
            "observed_at": time_text(record["probed_at"]),
        }
    for record in observations.get("runtime_status", []):
        statuses[record["source_id"]] = display_code(record["status"])
    source_tasks = {key: _source_tasks(records) for key, records in attempts.items()}
    linked_tasks = tuple(sorted({task for tasks in source_tasks.values() for task in tasks}))
    scheduled_tasks: set[str] = set()
    if linked_tasks:
        schedule = schedule_day(day, now, linked_tasks)
        if schedule.plan_complete:
            scheduled_tasks = {row["task_id"] for row in schedule.rows if row["planned"]}
    rows = []
    for key, spec in sorted(SOURCES.items()):
        if (source_id and key != source_id) or (category and category != spec.category):
            continue
        if channel and channel not in spec.channels:
            continue
        records = sorted(attempts.get(key, []), key=lambda row: row["run_kind"] or "")
        probe = coverage.get(key)
        status = statuses.get(key)
        issue = (
            (status == "degraded" and day == now.date())
            or (probe is not None and (probe["gap_count"] or 0) > 0)
            or any(
                row["production"] and (row["ok"] is False or row["silent_empty"] is True)
                for row in records
            )
        )
        if facet == "issues" and not issue:
            continue
        affected = source_tasks.get(key, [])
        retired = spec.status == "retired" and (
            spec.retired_at and spec.retired_at <= day.isoformat()
        )
        unavailable_reason = None
        if retired or (day == now.date() and spec.status == "blocked_on_upstream"):
            unavailable_reason = spec.status
        summary = None
        if lag is not None:
            summary = lag.get(
                key,
                {
                    "sample_count": 0,
                    "invalid_time_count": 0,
                    "median_seconds": None,
                },
            )
        rows.append(
            {
                "source_id": key,
                "name": spec.name,
                "category": spec.category,
                "channels": list(spec.channels),
                "frequency": spec.frequency,
                "backfill": spec.backfill,
                "catalog_status": spec.status,
                "runtime_status": status,
                "runtime_status_scope": "current",
                "expected_today": False
                if unavailable_reason
                else True
                if scheduled_tasks.intersection(affected)
                else None,
                "actual_provider": None,
                "shadow_until": spec.shadow_until or None,
                "primary": spec.primary or None,
                "backup": spec.backup or None,
                "attempts": records,
                "coverage": probe,
                "affected_tasks": affected,
                "lag_summary": summary,
                "production_summary": aggregate.get(key),
                "reason_code": unavailable_reason
                or (
                    "source_facts_unavailable"
                    if "source_store" in failed
                    else "backfill_only"
                    if records and all(row["run_kind"] == "backfill" for row in records)
                    else "not_observed"
                    if not records and "attempts" not in failed
                    else None
                ),
            }
        )
    return {
        **base,
        "state": "partial" if failed else "ok",
        "reason_code": "source_store_unavailable"
        if "source_store" in failed
        else ("source_facts_partial" if failed else None),
        **page(
            rows,
            limit,
            cursor,
            ("sources", day, source_id, category, channel, facet),
            lambda row: (row["source_id"],),
        ),
    }
