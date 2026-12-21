"""历史股票池比较任务的 HTTP 接口。"""

from __future__ import annotations

import asyncio
import csv
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import date
from functools import lru_cache
from io import StringIO
from pathlib import Path as FilePath
from typing import Annotated, Any, Literal, TypeVar

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Path, Query, Response
from pydantic import Field, StringConstraints

from my_trader_pkg.common.runtime_paths import runtime_data_dirs
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.research.pool_comparison_inputs import (
    Arm,
    Contract,
    PoolComparisonRequest,
    Sha256,
)
from my_trader_pkg.research.pool_comparison_store import Conflict, NotFound, Subject
from my_trader_pkg.research.pool_comparisons import NtStage, PoolComparisonService

from ..auth import User, get_current_user, require_admin
from . import pool_comparison_schemas as schemas

_LOG = logging.getLogger(__name__)
_PREFIX = "/api/research/pool-comparisons"
_PATTERN = r"^[0-9a-f]{32}$"
Id = Annotated[str, Path(pattern=_PATTERN)]
AttemptQuery = Annotated[str | None, Query(pattern=_PATTERN)]
IdempotencyKey = Annotated[
    str, Header(alias="Idempotency-Key", pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$")
]
Authenticated = Annotated[User, Depends(get_current_user)]
Admin = Annotated[User, Depends(require_admin)]
_Result = TypeVar("_Result")


class CreateRequest(PoolComparisonRequest):
    preflight_id: Annotated[str, StringConstraints(pattern=_PATTERN)]
    input_manifest_sha256: Sha256

    def normalized_request(self) -> PoolComparisonRequest:
        return PoolComparisonRequest.model_validate(
            self.model_dump(exclude={"preflight_id", "input_manifest_sha256"})
        )


class RetryRequest(Contract):
    attempt_id: Annotated[str, StringConstraints(pattern=_PATTERN)]


class CandleQuery(Contract):
    arm: Arm
    decision_day: date
    instrument_id: Annotated[str, StringConstraints(pattern=r"^[0-9]{6}\.(SH|SZ|BJ)$")]
    period: Literal["1d"] = "1d"
    fq: Literal["none"] = "none"
    before_ts: Annotated[int, Field(gt=0)] | None = None
    limit: Annotated[int, Field(ge=1, le=5000)] = 480


@lru_cache(maxsize=1)
def _nt_stage() -> NtStage | None:
    from my_trader_pkg.research import pool_backtest

    if not hasattr(pool_backtest, "_add_daily_execution_data"):
        return None
    from my_trader_pkg.research.pool_comparison_nt_worker import run_isolated_nt

    return run_isolated_nt


def get_comparison_service() -> PoolComparisonService:
    dirs = runtime_data_dirs()
    configured = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "").strip()
    market_root = FilePath(configured) if configured else dirs["lakehouse"]
    if not market_root.is_absolute():
        raise ValueError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式指定绝对目录")
    return PoolComparisonService(
        dirs["data"] / "pool_comparisons", nt_stage=_nt_stage(), market_state_dir=market_root
    )


Service = Annotated[PoolComparisonService, Depends(get_comparison_service)]


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    stop = asyncio.Event()

    async def consume() -> None:
        while not stop.is_set():
            try:
                # 服务构造也可能因环境/导入失败；与单轮轮询同样退避重试，
                # 不能让一次启动期异常把后台队列永久停掉。
                service = get_comparison_service()
                if await asyncio.to_thread(service.run_one):
                    continue
            except Exception:
                _LOG.exception("历史股票池队列轮询失败")
            try:
                await asyncio.wait_for(stop.wait(), timeout=2.0)
            except TimeoutError:
                _LOG.debug("历史股票池队列空闲，等待两秒后继续轮询")

    task = asyncio.create_task(consume(), name="pool-comparison-worker")
    try:
        yield
    finally:
        stop.set()
        await task


router = APIRouter(prefix=_PREFIX, tags=["pool_comparisons"], lifespan=_lifespan)


def _subject(user: User) -> Subject:
    if not user.username or user.username in {"anonymous", "api_client"}:
        raise HTTPException(status_code=401, detail="历史比较需要实名会话")
    return Subject(user.username, user.is_admin)


def _invoke(fn: Callable[[], _Result]) -> _Result:
    try:
        return fn()
    except NotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Conflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _linked(item: dict[str, Any]) -> dict[str, Any]:
    path = f"{_PREFIX}/{item['comparison_id']}"
    attempt = item["attempt_id"]
    return {
        **item,
        "links": {
            "self": path,
            "attempt": f"{path}/attempts/{attempt}",
            "days": f"{path}/days?attempt_id={attempt}",
            "backtests": f"{path}/backtests?attempt_id={attempt}",
        },
    }


@router.post(
    "/preflight",
    response_model=schemas.ReadyPreflightOut | schemas.BlockedPreflightOut,
    response_model_exclude_unset=True,
)
def preflight(request: PoolComparisonRequest, svc: Service, user: Admin) -> dict[str, Any]:
    owner = _subject(user)
    return _invoke(lambda: svc.preflight(owner.username, request))


@router.post("", status_code=202, response_model=schemas.LinkedAttemptOut)
def create(
    request: CreateRequest, key: IdempotencyKey, svc: Service, user: Admin
) -> dict[str, Any]:
    owner = _subject(user)
    return _linked(
        _invoke(
            lambda: svc.create(
                owner.username,
                key,
                request.normalized_request(),
                request.preflight_id,
                request.input_manifest_sha256,
            )
        )
    )


@router.get("", response_model=schemas.ComparisonListOut)
def list_comparisons(
    svc: Service,
    user: Authenticated,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    result = svc.list_comparisons(_subject(user), limit, offset)
    return {**result, "items": [_linked(row) for row in result["items"]]}


@router.get("/options", response_model=schemas.OptionsOut)
def options(svc: Service, user: Authenticated) -> dict[str, Any]:
    _subject(user)
    return svc.options()


@router.get("/{comparison_id}", response_model=schemas.ComparisonDetailOut)
def detail(comparison_id: Id, svc: Service, user: Authenticated) -> dict[str, Any]:
    return _linked(_invoke(lambda: svc.detail(_subject(user), comparison_id)))


@router.get("/{comparison_id}/attempts", response_model=schemas.AttemptsOut)
def attempts(comparison_id: Id, svc: Service, user: Authenticated) -> dict[str, Any]:
    return _invoke(lambda: svc.attempts(_subject(user), comparison_id))


@router.get("/{comparison_id}/attempts/{attempt_id}", response_model=schemas.ComparisonDetailOut)
def attempt_detail(
    comparison_id: Id, attempt_id: Id, svc: Service, user: Authenticated
) -> dict[str, Any]:
    return _linked(_invoke(lambda: svc.detail(_subject(user), comparison_id, attempt_id)))


@router.get("/{comparison_id}/attempts/{attempt_id}/candles", response_model=schemas.CandlesOut)
def candles(
    comparison_id: Id,
    attempt_id: Id,
    query: Annotated[CandleQuery, Query()],
    svc: Service,
    user: Authenticated,
    response: Response,
) -> dict[str, Any]:
    data = _invoke(
        lambda: svc.candles(
            _subject(user),
            comparison_id,
            attempt_id,
            query.arm,
            query.decision_day,
            query.instrument_id,
            before_ts=query.before_ts,
            limit=query.limit,
        )
    )
    response.headers["Cache-Control"] = "private, no-store"
    return data


@router.get(
    "/{comparison_id}/days", response_model=schemas.DaysOut, response_model_exclude_unset=True
)
def days(
    comparison_id: Id,
    svc: Service,
    user: Authenticated,
    attempt_id: AttemptQuery = None,
    limit: Annotated[int, Query(ge=1, le=400)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    return _invoke(lambda: svc.days(_subject(user), comparison_id, attempt_id, limit, offset))


def _diff_csv(data: dict[str, Any]) -> Response:
    out = StringIO()
    writer = csv.writer(out)
    writer.writerow(
        ("日期", "证券代码", "旧版入池", "新版入池", "旧版排名", "新版排名", "旧版分数", "新版分数")
    )
    for item in data["items"]:
        old, new = item["baseline"] or {}, item["variant"] or {}
        writer.writerow(
            (
                data["date"],
                item["code"],
                item["baseline_member"],
                item["variant_member"],
                old.get("rank"),
                new.get("rank"),
                old.get("score"),
                new.get("score"),
            )
        )
    return Response(
        content="\ufeff" + out.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="pool-{data["date"]}.csv"'},
    )


@router.get(
    "/{comparison_id}/days/{day}/diff",
    response_model=schemas.DiffOut,
    response_model_exclude_unset=True,
    responses={200: {"content": {"text/csv": {"schema": {"type": "string"}}}}},
)
def diff(
    comparison_id: Id,
    day: date,
    svc: Service,
    user: Authenticated,
    attempt_id: AttemptQuery = None,
    format: Literal["json", "csv"] = "json",
) -> Any:
    result = _invoke(lambda: svc.diff(_subject(user), comparison_id, attempt_id, day))
    return _diff_csv(result) if format == "csv" else result


@router.get(
    "/{comparison_id}/backtests",
    response_model=schemas.BacktestsOut,
    response_model_exclude_unset=True,
)
def backtests(
    comparison_id: Id,
    svc: Service,
    user: Authenticated,
    attempt_id: AttemptQuery = None,
) -> dict[str, Any]:
    return _invoke(lambda: svc.backtests(_subject(user), comparison_id, attempt_id))


@router.post("/{comparison_id}/cancel", response_model=schemas.LinkedAttemptOut)
def cancel(comparison_id: Id, svc: Service, user: Admin) -> dict[str, Any]:
    return _linked(_invoke(lambda: svc.cancel(_subject(user), comparison_id)))


@router.post("/{comparison_id}/retry", status_code=202, response_model=schemas.LinkedAttemptOut)
def retry(
    comparison_id: Id,
    request: RetryRequest,
    key: IdempotencyKey,
    svc: Service,
    user: Admin,
) -> dict[str, Any]:
    return _linked(
        _invoke(lambda: svc.retry(_subject(user), comparison_id, key, request.attempt_id))
    )
