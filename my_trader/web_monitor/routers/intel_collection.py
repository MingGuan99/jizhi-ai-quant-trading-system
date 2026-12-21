"""信息采集 GET 接口。同步处理器由 FastAPI 在线程池执行。"""

import re
from datetime import date as Date
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from my_trader_pkg.intel.source_registry import SOURCES
from my_trader_pkg.intel.source_spec import CATEGORIES, CHANNELS
from web_monitor import collection_status
from web_monitor.auth import get_current_user
from web_monitor.collection_status_models import (
    CollectionOverviewOut,
    CollectionSlotsOut,
    CollectionSourcesOut,
)
from web_monitor.collection_status_schedule import COLLECTION, DOWNSTREAM, instant

router = APIRouter(
    prefix="/api/intel/collection", tags=["intel"], dependencies=[Depends(get_current_user)]
)

DateQuery = Annotated[str | None, Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]
Limit = Annotated[int, Query(ge=1, le=200)]
Cursor = Annotated[str | None, Query(min_length=1, max_length=512)]
Identifier = Annotated[str | None, Query(pattern=r"^[A-Za-z0-9_-]{1,96}$")]


def _day(value: str | None) -> Date | None:
    try:
        return Date.fromisoformat(value) if value is not None else None
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="invalid_date") from exc


@router.get("/overview", response_model=CollectionOverviewOut)
def read_overview(date: DateQuery = None) -> dict:
    return collection_status.overview(_day(date))


@router.get("/slots", response_model=CollectionSlotsOut)
def read_slots(
    date: DateQuery = None,
    scope: Literal["collection", "downstream"] = "collection",
    task_id: Identifier = None,
    slot: Annotated[str | None, Query(max_length=24)] = None,
    facet: Literal["all", "due", "terminal", "unresolved", "issues"] = "all",
    period: Literal["all", "preopen", "intraday", "afterclose"] = "all",
    limit: Limit = 50,
    cursor: Cursor = None,
) -> dict:
    day = _day(date)
    if task_id is not None and task_id not in (COLLECTION if scope == "collection" else DOWNSTREAM):
        raise HTTPException(status_code=422, detail="invalid_task")
    if slot is not None and (
        not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}\+08:00", slot)
        or instant(slot) is None
        or slot[:10] != collection_status.context(day)[0].isoformat()
    ):
        raise HTTPException(status_code=422, detail="invalid_slot")
    try:
        return collection_status.slots(day, scope, task_id, slot, facet, period, limit, cursor)
    except collection_status.InvalidCursor as exc:
        raise HTTPException(status_code=422, detail="invalid_cursor") from exc


@router.get("/sources", response_model=CollectionSourcesOut)
def read_sources(
    date: DateQuery = None,
    source_id: Identifier = None,
    category: Annotated[str | None, Query(max_length=16)] = None,
    channel: Identifier = None,
    facet: Literal["all", "issues"] = "all",
    limit: Limit = 50,
    cursor: Cursor = None,
) -> dict:
    if (
        (source_id is not None and source_id not in SOURCES)
        or (category is not None and category not in CATEGORIES)
        or (channel is not None and channel not in CHANNELS)
    ):
        raise HTTPException(status_code=422, detail="invalid_source_filter")
    try:
        return collection_status.sources(
            _day(date), source_id, category, channel, facet, limit, cursor
        )
    except collection_status.InvalidCursor as exc:
        raise HTTPException(status_code=422, detail="invalid_cursor") from exc
