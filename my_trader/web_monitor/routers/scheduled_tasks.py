"""计划任务页的接口。同步处理器由 FastAPI 在线程池执行。

固定路径（``timeline``、``drift``、``logs/...``、``diagnostics``、``jobs/...``、``operations``）
必须声明在 ``/{task}`` 之前，否则会被当作任务名匹配。台账原文、锁与围栏诊断、日志尾、
诊断包、作业输出与操作记录含业务路径与错误原文，对非管理员直接不返回，不靠前端隐藏。

写端点（W3 起）一律 ``require_admin``，成功与失败都写审计；对外错误只给固定码，
原始异常只进日志。后台作业的 argv 由服务端固定，请求体不参与。
"""

from __future__ import annotations

import getpass
import logging
from datetime import date as Date
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from web_monitor import scheduled_tasks_actions as actions
from web_monitor import scheduled_tasks_detail as detail
from web_monitor import scheduled_tasks_jobs as jobs
from web_monitor import scheduled_tasks_operations as operations
from web_monitor import scheduled_tasks_status as status
from web_monitor.audit_log import write_audit_log
from web_monitor.auth import User, get_current_user, require_admin
from web_monitor.public_error import internal_http
from web_monitor.scheduled_tasks_models import (
    JobName,
    ScheduledTaskDiagnosticsOut,
    ScheduledTaskDispatcherStartOut,
    ScheduledTaskReasonIn,
    ScheduledTaskSentinelRunOut,
    ScheduledTaskDriftOut,
    ScheduledTaskExplainOut,
    ScheduledTaskHistoryOut,
    ScheduledTaskJobOut,
    ScheduledTaskJobStartOut,
    ScheduledTaskOperationsOut,
    ScheduledTaskLogTailOut,
    ScheduledTaskOverviewOut,
    ScheduledTaskDetailOut,
    ScheduledTaskListOut,
    ScheduledTaskTimelineOut,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/ops/scheduled-tasks",
    tags=["scheduled-tasks"],
    dependencies=[Depends(get_current_user)],
)

DateQuery = Annotated[str | None, Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]
TaskQuery = Annotated[str | None, Query(pattern=r"^[A-Za-z0-9_.-]{1,96}$")]
#: 含业务路径、错误原文或持锁进程信息的字段；非管理员响应里一律置空。
_ADMIN_ONLY = frozenset({"detail", "outcomes", "round_error", "control", "requests"})


def _for_viewer(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: None if key in _ADMIN_ONLY else _for_viewer(item) for key, item in value.items()
        }
    if isinstance(value, list):
        return [_for_viewer(item) for item in value]
    return value


def _visible(payload: dict[str, Any], user: User) -> dict[str, Any]:
    return payload if user.is_admin else _for_viewer(payload)


def _sources(user: User, fresh: bool = False) -> status.Sources:
    """``fresh`` 绕过物理查询缓存；同一用户 10 秒内只放行一次，其余仍走缓存。"""
    return status.collect(fresh=fresh and status.CACHE.allow_fresh(user.username))


def _known(task: str, sources: status.Sources) -> None:
    if task not in status.task_names(sources):
        raise HTTPException(status_code=404, detail="unknown_task")


@router.get("/overview", response_model=ScheduledTaskOverviewOut)
def read_overview(fresh: bool = False, user: User = Depends(get_current_user)) -> dict[str, Any]:
    return _visible(status.overview(_sources(user, fresh)), user)


@router.get("", response_model=ScheduledTaskListOut)
def read_tasks(fresh: bool = False, user: User = Depends(get_current_user)) -> dict[str, Any]:
    sources = _sources(user, fresh)
    return _visible(
        {
            "observed_at": sources.now.isoformat(),
            "cache_age_s": status.cache_age_s(sources),
            "timezone": "Asia/Shanghai",
            "tasks": status.task_rows(sources),
        },
        user,
    )


@router.get("/timeline", response_model=ScheduledTaskTimelineOut)
def read_timeline(day: DateQuery = None, user: User = Depends(get_current_user)) -> dict[str, Any]:
    sources = _sources(user)
    today = sources.now.date()
    try:
        target = Date.fromisoformat(day) if day is not None else today
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="invalid_date") from exc
    if not 0 <= (today - target).days <= status.MAX_LOOKBACK_DAYS:
        raise HTTPException(status_code=422, detail="day_out_of_range")
    return _visible(detail.timeline(sources, target), user)


@router.get("/drift", response_model=ScheduledTaskDriftOut)
def read_drift(user: User = Depends(get_current_user)) -> dict[str, Any]:
    return detail.drift(_sources(user))


@router.get("/logs/{kind}", response_model=ScheduledTaskLogTailOut)
def read_log_tail(
    kind: Literal["dispatcher", "runner"],
    task: TaskQuery = None,
    lines: Annotated[int, Query(ge=1, le=detail.LOG_TAIL_MAX_LINES)] = 200,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    del user
    return detail.log_tail(kind, lines=lines, task=task, state=status.state_root_or_none())


@router.get("/diagnostics", response_model=ScheduledTaskDiagnosticsOut)
def read_diagnostics(response: Response, user: User = Depends(require_admin)) -> dict[str, Any]:
    """诊断包（附件下载）；含心跳、收据摘要与日志尾，仅管理员。"""
    payload = detail.diagnostics(_sources(user))
    stamp = payload["observed_at"][:19].replace("-", "").replace(":", "")
    response.headers["Content-Disposition"] = (
        f'attachment; filename="scheduled-tasks-diagnostics-{stamp}.json"'
    )
    return payload


def _operator() -> str:
    from my_trader_pkg.env_utils import env_str_raw

    return env_str_raw("MT_MANUAL_APPROVAL_OPERATOR", "").strip() or getpass.getuser()


def audit(
    action: str,
    request: Request,
    user: User,
    *,
    success: bool,
    error: str | None = None,
    **fields: Any,
) -> None:
    """本页写操作的审计行：Web 用户名、本机 operator 与动作字段；失败只记固定码。"""
    write_audit_log(
        action,
        {"user": user.username, "operator": _operator(), **fields},
        success=success,
        error=error,
        source_ip=request.client.host if request.client else "",
    )


def _start_job(job: str, request: Request, user: User) -> dict[str, Any]:
    action = jobs.JOBS[job].audit
    state = status.state_root_or_none()
    if state is None:
        audit(action, request, user, success=False, error="state_unavailable", job=job)
        raise HTTPException(status_code=503, detail="state_unavailable")
    try:
        run_id = jobs.launch(state, job)
    except jobs.JobRunning as exc:
        audit(action, request, user, success=False, error="job_running", job=job)
        raise HTTPException(status_code=409, detail="job_running") from exc
    except (OSError, ValueError) as exc:
        audit(action, request, user, success=False, error="job_launch_failed", job=job)
        raise internal_http(500, "job_launch_failed", exc, logger) from exc
    audit(action, request, user, success=True, job=job, run_id=run_id)
    return {"job": job, "started": True, "run_id": run_id}


@router.post("/jobs/verify-registration", response_model=ScheduledTaskJobStartOut, status_code=202)
def start_verify_registration(
    request: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """后台只读体检登记（L0+）；同一作业在跑时 409。"""
    return _start_job("verify-registration", request, user)


@router.post("/jobs/settle-rehearsal", response_model=ScheduledTaskJobStartOut, status_code=202)
def start_settle_rehearsal(request: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """后台演练结清未决请求（L0+）；argv 永不含 ``--apply``。"""
    return _start_job("settle-rehearsal", request, user)


def _run_action(
    action: str,
    request: Request,
    user: User,
    reason: str,
    target: str,
    run: Any,
) -> dict[str, Any]:
    state = status.state_root_or_none()
    if state is None:
        audit(
            action,
            request,
            user,
            success=False,
            error="state_unavailable",
            reason=reason,
            target=target,
        )
        raise HTTPException(status_code=503, detail="state_unavailable")
    try:
        result = run(state)
    except actions.ActionRefused as exc:
        audit(action, request, user, success=False, error=exc.code, reason=reason, target=target)
        raise HTTPException(status_code=exc.status, detail=exc.code) from exc
    except (OSError, RuntimeError, ValueError) as exc:
        audit(
            action,
            request,
            user,
            success=False,
            error="action_failed",
            reason=reason,
            target=target,
        )
        raise internal_http(500, "action_failed", exc, logger) from exc
    audit(action, request, user, success=True, reason=reason, target=target)
    return result


@router.post("/dispatcher/start", response_model=ScheduledTaskDispatcherStartOut, status_code=202)
def start_dispatcher(
    body: ScheduledTaskReasonIn, request: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """拉起派发器（L1）：仅心跳停摆时可执行，与哨兵共用每日 6 次、冷却 10 分钟。"""
    from my_trader_pkg.common.tz_utils import now_cn

    return _run_action(
        "scheduled_tasks.dispatcher.start",
        request,
        user,
        body.reason,
        status.DISPATCHER_TASK,
        lambda state: actions.start_dispatcher(state, now_cn()),
    )


@router.post("/sentinel/run", response_model=ScheduledTaskSentinelRunOut, status_code=202)
def run_sentinel(
    body: ScheduledTaskReasonIn, request: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """立即巡检一次（L1）：``schtasks /run`` 哨兵任务本身。"""
    return _run_action(
        "scheduled_tasks.sentinel.run",
        request,
        user,
        body.reason,
        status.SENTINEL_TASK,
        actions.run_sentinel,
    )


@router.get("/jobs/{job}", response_model=ScheduledTaskJobOut)
def read_job(job: JobName, user: User = Depends(require_admin)) -> dict[str, Any]:
    del user
    state = status.state_root_or_none()
    if state is None:
        raise HTTPException(status_code=503, detail="state_unavailable")
    return jobs.job_status(state, job)


@router.get("/operations", response_model=ScheduledTaskOperationsOut)
def read_operations(user: User = Depends(require_admin)) -> dict[str, Any]:
    """本页写操作审计与人工结清留痕的最近 50 条；仅管理员。"""
    del user
    return operations.operations(status.state_root_or_none())


@router.get("/{task}", response_model=ScheduledTaskDetailOut)
def read_task(task: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    sources = _sources(user)
    _known(task, sources)
    return _visible(detail.task_detail(task, sources), user)


@router.get("/{task}/explain", response_model=ScheduledTaskExplainOut)
def read_explain(task: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    sources = _sources(user)
    _known(task, sources)
    return _visible(detail.explain(task, sources), user)


@router.get("/{task}/history", response_model=ScheduledTaskHistoryOut)
def read_history(
    task: str,
    days: Annotated[int, Query(ge=1, le=status.MAX_LOOKBACK_DAYS)] = status.MAX_LOOKBACK_DAYS,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    sources = _sources(user)
    _known(task, sources)
    return _visible(
        {
            "task": task,
            "observed_at": sources.now.isoformat(),
            "days": detail.history(task, sources, days),
        },
        user,
    )
