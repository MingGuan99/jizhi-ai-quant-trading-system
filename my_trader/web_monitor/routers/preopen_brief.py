"""按交易日只读访问独立的盘前简报归档。"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime
from typing import TYPE_CHECKING, Annotated

from fastapi import APIRouter, HTTPException, Query

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.preopen_brief.calendar import (
    CalendarUnavailable,
    classify_day,
    previous_sessions,
)
from my_trader_pkg.intel.preopen_brief.auction_review import build_auction_review
from my_trader_pkg.intel.preopen_brief.contracts import (
    CUTOFF,
    PUBLICATION_DEADLINE,
    ReasonCode,
    Report,
    report_shell,
)

from ..intel_state import guarded_intel_config

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger(__name__)
router = APIRouter(tags=["intel"])


def read_report(cfg: IntelConfig, day: date) -> Report | None:
    from my_trader_pkg.intel.preopen_brief.storage import read_report as read_archive

    return read_archive(cfg, day)


def _unavailable(day: date, reason: ReasonCode) -> Report:
    return Report.model_validate(
        report_shell(
            day,
            "unavailable",
            cutoff_at=datetime.combine(day, CUTOFF, CN_TZ),
            reason_code=reason,
        )
    )


def _status_for_day(day: date, current: datetime) -> Report:
    cfg = guarded_intel_config()
    try:
        report = read_report(cfg, day)
        if report is not None:
            if report.trading_date != day or report.status not in {"ready", "facts_only"}:
                raise ValueError("终稿状态或日期与路径不一致")
            return report.model_copy(
                update={"auction_review": build_auction_review(cfg, report, current)}
            )
    except (OSError, ValueError) as exc:
        logger.warning("盘前简报归档不可读，业务日=%s，类别=%s", day, type(exc).__name__)
        return _unavailable(day, "storage_error")

    calendar = classify_day(day)
    if calendar == "non_trading":
        return Report.model_validate(report_shell(day, "non_trading_day"))
    if calendar == "unknown":
        return Report.model_validate(report_shell(day, "calendar_unknown"))
    try:
        reference_day = previous_sessions(day, 1)[0]
    except CalendarUnavailable:
        return Report.model_validate(report_shell(day, "calendar_unknown"))
    if day == current.date() and current < datetime.combine(day, PUBLICATION_DEADLINE, CN_TZ):
        return Report.model_validate(
            report_shell(
                day,
                "pending",
                reference_date=reference_day,
                cutoff_at=datetime.combine(day, CUTOFF, CN_TZ),
            )
        )
    from my_trader_pkg.intel.preopen_brief.storage import read_failure_reason

    try:
        failure = read_failure_reason(cfg, day)
    except (OSError, ValueError):
        return _unavailable(day, "storage_error")
    reason: ReasonCode = "deadline_missed"
    if failure == "sources_missing":
        reason = "sources_missing"
    if failure == "storage_error":
        reason = "storage_error"
    return _unavailable(day, reason)


@router.get("/api/intel/preopen-brief", response_model=Report)
async def get_preopen_brief(
    report_date: Annotated[str | None, Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$")] = None,
) -> Report:
    current = now_cn()
    try:
        day = date.fromisoformat(report_date) if report_date is not None else current.date()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="invalid_date") from exc
    if day > current.date():
        raise HTTPException(status_code=422, detail="future_date")
    return await asyncio.to_thread(_status_for_day, day, current)
