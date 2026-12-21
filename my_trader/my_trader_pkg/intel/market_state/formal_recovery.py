"""在已登记的市场状态原调用内补发仍缺少证据的温度维度。"""

from __future__ import annotations

import datetime as dt
import json
import logging
import sqlite3
from collections.abc import Callable, Mapping
from pathlib import Path
from time import sleep
from typing import Any

from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.project_schedule import SlotLedger, validate_invocation_start
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.market_data import MarketInputError
from my_trader_pkg.intel.market_state import formal_versions, store, temperature

logger = logging.getLogger(__name__)
_POLL_SECONDS = 30
_PROGRESS_SECONDS = 60
EVIDENCE_ERRORS = (OSError, ValueError, KeyError, TypeError, sqlite3.Error)


def layer_blocks(snapshot: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    layers = snapshot.get("layers") or {}
    bank = (layers.get("industry") or {}).get("bank")
    return {
        layer: {"status": "blocked", "reason": reason}
        for layer, reason in (
            ("industry", "industry_pit_source_unverified"),
            ("concept", "concept_pit_source_unverified"),
        )
        if (layers.get(layer) or {}).get("status") != "ok"
        or (layer == "industry" and isinstance(bank, Mapping) and bank.get("status") != "ok")
    }


def _ledger() -> Path:
    root = Path(env_str_raw("MT_TASK_STATE_ROOT").strip())
    if not root.is_absolute() or root.resolve() != root:
        raise MarketInputError("温度补发缺可信调度状态根")
    return root / "data" / "project_schedule.sqlite"


def running_authority(day: dt.date, observed: dt.datetime) -> dict[str, Any] | None:
    task = env_str_raw("MT_PROJECT_TASK_ID").strip()
    slot = env_str_raw("MT_PROJECT_SLOT").strip()
    invocation = env_str_raw("MT_PROJECT_INVOCATION_ID").strip()
    if not any((task, slot, invocation)):
        return None
    if task != formal_versions.MARKET_STATE_TASK or not invocation or not slot:
        raise MarketInputError("市场状态缺本批调度身份")
    ledger = _ledger()
    row = SlotLedger.read_only(ledger, task, slot)
    if row is None or row[0] != "running":
        raise MarketInputError("市场状态原调用不在运行")
    record = json.loads(row[1])
    started = formal_versions.instant(record["started_at"])
    if (
        record.get("manual_approval") is not None
        or record.get("recovery_authorization") is not None
        or record.get("invocation_id") != invocation
        or started.astimezone(CN_TZ).date() != day
        or observed.astimezone(CN_TZ).date() != day
        or started > observed
    ):
        raise MarketInputError("市场状态必须由同日原槽调用签发")
    # 启动窗口只用于核对已经发生的真实启动，补发另外核对该调用当前的执行截止。
    window = validate_invocation_start(
        task, slot, started, invocation_id=invocation, state_root=ledger.parent.parent
    )
    if window.execution_deadline is None or observed > window.execution_deadline:
        raise MarketInputError("市场状态原调用的执行授权已结束")
    return {
        "task_id": task,
        "slot": slot,
        "invocation_id": invocation,
        "registration_id": record["registration_id"],
        "started_at": started.isoformat(),
        "execution_deadline": window.execution_deadline.isoformat(),
    }


def _qualified_producer(
    publication: Mapping[str, Any],
    day: dt.date,
    registration: str,
) -> dict[str, Any] | None:
    if not (producer_invocation := publication.get("project_invocation_id")):
        return None
    published = formal_versions.instant(publication["timestamp"])
    ledger = _ledger()
    for task, slot, status, raw in SlotLedger.day_rows_read_only(
        ledger, formal_versions.MARKET_PRODUCERS, day
    ):
        if status not in {"running", "completed", "failed"}:
            continue
        record = json.loads(raw)
        if (
            record.get("task_id") != task
            or record.get("slot") != slot
            or record.get("registration_id") != registration
            or record.get("invocation_id") != producer_invocation
            or record.get("manual_approval") is not None
            or record.get("not_started")
        ):
            continue
        started = formal_versions.instant(record["started_at"])
        deadline = formal_versions.instant(record["execution_deadline"])
        if record.get("finished_at"):
            deadline = min(deadline, formal_versions.instant(record["finished_at"]))
        if started <= published <= deadline and SlotLedger.read_only(ledger, task, slot) == (
            status,
            raw,
        ):
            return {
                "task_id": task,
                "slot": slot,
                "invocation_id": producer_invocation,
                "registration_id": registration,
                "started_at": started.isoformat(),
            }
    return None


def load_recovery_candidate(
    day: dt.date,
    observed: dt.datetime,
    authority: Mapping[str, Any],
    attempted: frozenset[str],
    missing: frozenset[str],
) -> dict[str, Any]:
    return temperature.load_temperature_market_input(
        day,
        observed,
        accept_publication=lambda receipt: _qualified_producer(
            receipt, day, authority["registration_id"]
        ),
        excluded_pack_sha256=attempted,
        load_stock_history="stock" in missing,
    )


def recover_until(
    cfg: Any,
    day: dt.date,
    authority: dict[str, Any],
    clock: Callable[[], dt.datetime],
) -> dict[str, Any]:
    path = store.state_path(cfg, day)
    raw = path.read_bytes()
    first = json.loads(raw)
    blocked = layer_blocks(first)
    if authority != first.get("market_state_invocation"):
        return {"status": "blocked", "reason": "first_invocation_mismatch", "layers": blocked}
    deadline = min(
        dt.datetime.combine(day, formal_versions.RECOVERY_TIME),
        formal_versions.instant(authority["execution_deadline"]),
    )
    attempted: set[str] = set()
    published: set[str] = set()
    wait_reason = "no_scheduled_market_pack_before_recovery_cutoff"
    view = formal_versions.read_formal_view(path.parent, first, raw)
    if view is None or view.base_momentum.get("status") == "unreadable":
        return {"status": "blocked", "reason": "formal_momentum_unverified", "layers": blocked}
    if first_pack := (view.base_momentum.get("source") or {}).get("pack_sha256"):
        attempted.add(first_pack)
    remaining_dimensions = view.missing_dimensions
    last_progress = None
    while (observed := clock()) < deadline:
        if not remaining_dimensions:
            break
        try:
            if running_authority(day, observed) != authority:
                raise MarketInputError("补发授权与首版原调用不符")
        except EVIDENCE_ERRORS as exc:
            return {
                "status": "blocked",
                "reason": "invocation_authority_changed",
                "detail_reason": str(exc),
                "layers": blocked,
            }
        if last_progress is None or (observed - last_progress).total_seconds() >= _PROGRESS_SECONDS:
            try:
                write_heartbeat(
                    "market_state",
                    data_dir=cfg.data_dir,
                    date=day,
                    mode="running",
                    status="running",
                    message="市场状态首版已封存，等待可核的分层补发输入",
                    project_invocation_id=authority["invocation_id"],
                    project_task_id=authority["task_id"],
                    project_slot=authority["slot"],
                    started_at=authority["started_at"],
                    execution_deadline=authority["execution_deadline"],
                    recovery_deadline=deadline.isoformat(),
                    pending_dimensions=sorted(remaining_dimensions),
                )
                last_progress = observed
            except OSError as exc:
                logger.warning("市场状态补发进行中心跳写入失败: %s", exc)
        attempted.update(r["momentum"]["source"]["pack_sha256"] for r in view.dimensions.values())
        try:
            market = load_recovery_candidate(
                day, observed, authority, frozenset(attempted), remaining_dimensions
            )
            if market is not None:
                summary = temperature.publish_momentum_readings(
                    cfg, day, market, observed, clock=clock, dimensions=remaining_dimensions
                )
                with exclusive_file_lock(path.with_suffix(".lock")):
                    if path.read_bytes() != raw:
                        raise MarketInputError("市场状态补发期间首版原件变化")
                    latest = formal_versions.read_formal_view(path.parent, first, raw)
                    if latest is None:
                        raise MarketInputError("市场状态正式首版不可读")
                    checked_at = clock()
                    if checked_at > deadline:
                        wait_reason = "finished_after_recovery_cutoff"
                        break

                    def check_commit() -> None:
                        if running_authority(day, clock()) != authority or clock() > deadline:
                            raise MarketInputError("市场状态补发落位前已离开原调用授权窗口")

                    accepted = formal_versions.append_recovery(
                        path.parent,
                        latest,
                        summary,
                        authority,
                        checked_at,
                        clock=clock,
                        before_commit=check_commit,
                    )
                    published.update(accepted)
                    remaining_dimensions = latest.missing_dimensions - accepted
                    attempted.add(market["source"]["pack_sha256"])
                    if not remaining_dimensions:
                        break
        except EVIDENCE_ERRORS as exc:
            previous_reason = wait_reason
            wait_reason = "finished_after_recovery_cutoff" if clock() > deadline else str(exc)
            if wait_reason != previous_reason:
                logger.info("市场状态 %s 补发仍未取得可核新证据: %s", day, exc)
        remaining = (deadline - clock()).total_seconds()
        if remaining > 0:
            sleep(min(_POLL_SECONDS, remaining))
    return {
        "status": "published"
        if published
        else "complete"
        if not remaining_dimensions
        else "insufficient",
        "published_dimensions": sorted(published),
        "remaining_dimensions": sorted(remaining_dimensions),
        "deadline": deadline.isoformat(),
        "reason": wait_reason if remaining_dimensions else None,
        "layers": blocked,
    }
