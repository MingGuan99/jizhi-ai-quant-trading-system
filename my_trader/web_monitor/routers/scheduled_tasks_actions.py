"""计划任务页的派发行为写接口（W4b）：暂停/恢复派发、单任务禁用/启用、按清单恢复启用。

设计出处：``docs/计划任务一览与派发器管理页面_SPEC_20261126.md`` §6.2、§6.4、§7.1、§7.5。

纪律：

- 全部写端点 ``require_admin``；登记只经 ``operator_hold`` 的写函数读写，Web 不碰文件。
- 成功与失败（到达处理器的）都写审计，args 带 Web 用户名、本机 operator、原因与目标。
- 对外错误只给稳定错误码与固定文案，不回显原始异常（含登记路径）。
- ``restore-enabled`` 只允许启用方向，Web 不自行提权：权限不足返回 403 与命令文本。
- 本路由须先于 ``scheduled_tasks`` 路由注册：``GET /holds`` 是固定路径，后者的
  ``/{task}`` 会把它当任务名抢先匹配。
"""

from __future__ import annotations

import getpass
import logging
from datetime import datetime, time, timedelta
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from my_trader_pkg.common import operator_hold as holds
from my_trader_pkg.common.project_schedule import SubmissionUnavailable, submission_guard
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.common.windows_task_enable import (
    enable_command_text,
    enable_windows_task,
    restore_refusal,
)
from my_trader_pkg.common.windows_task_state import windows_task_availability
from web_monitor import schedule_registration
from web_monitor import scheduled_tasks_status as status
from web_monitor.audit_log import write_audit_log
from web_monitor.auth import User, get_current_user, require_admin
from web_monitor.scheduled_tasks_action_models import (
    DisableRequest,
    HoldPlacedOut,
    HoldReleasedOut,
    HoldsOut,
    PauseRequest,
    ReleaseRequest,
    RestoreEnabledOut,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/ops/scheduled-tasks",
    tags=["scheduled-tasks"],
    dependencies=[Depends(get_current_user)],
)

HISTORY_LIMIT = 50
#: 实盘登录、会话类任务不提供任何单任务写操作（SPEC §6.4，属 L3）。
LIVE_TASK_MARKER = "XtquantLive"
#: 按清单恢复启用与注册/提交事务串行；短暂等一个派发拍，避免把正常派发当成冲突。
RESTORE_LOCK_WAIT_S = 5.0

_MESSAGES = {
    holds.ERROR_INVALID: "请求参数不合法",
    holds.ERROR_EXPIRY_INVALID: "到期时刻不合法，须带时区且晚于当前时刻",
    holds.ERROR_EXPIRY_TOO_LONG: "到期时刻超过上限",
    holds.ERROR_CONFLICT: "该对象已有有效的人工停用登记，请先恢复/启用，或等其到期",
    holds.ERROR_NOT_FOUND: "当前没有这条有效登记",
    holds.ERROR_UNREADABLE: "人工停用登记不可读，已拒绝写入；须人工核对后修复或删除登记文件",
}
_STATUS = {
    holds.ERROR_INVALID: 422,
    holds.ERROR_EXPIRY_INVALID: 422,
    holds.ERROR_EXPIRY_TOO_LONG: 422,
    holds.ERROR_CONFLICT: 409,
    holds.ERROR_NOT_FOUND: 404,
    holds.ERROR_UNREADABLE: 503,
}


def _fail(http: int, code: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=http, detail={"code": code, "message": message, **extra})


def _detail_code(exc: HTTPException) -> str:
    """从 ``HTTPException.detail`` 取固定错误码；detail 不是对象时给兜底码。

    审计行用 ``success=error is None`` 判成败，兜底码不能是 ``None``，否则失败会被记成成功。
    """
    detail = exc.detail
    if isinstance(detail, dict):
        code = detail.get("code")
        if code is not None:
            return str(code)
    return "http_error"


def _operator() -> str:
    """本机 operator：与当日补跑同一取法（环境变量优先，其次本机用户名）。"""
    from my_trader_pkg.env_utils import env_str_raw

    configured = env_str_raw("MT_MANUAL_APPROVAL_OPERATOR", "").strip()
    if configured:
        return configured
    try:
        return getpass.getuser() or "unknown"
    except (OSError, KeyError, ImportError):
        return "unknown"


def _audit(
    cmd: str, user: User, target: str, reason: str, *, error: str | None = None, **extra: Any
) -> None:
    write_audit_log(
        cmd,
        {
            # 操作记录面板读 args.user；web_user 保留给已合并的 W4b 页面与既有测试。
            "user": user.username,
            "web_user": user.username,
            "operator": _operator(),
            "target": target,
            "reason": reason,
            **extra,
        },
        success=error is None,
        error=error,
    )


def _state_root_or_503() -> Any:
    state = status.state_root_or_none()
    if state is None:
        raise _fail(503, "state_root_unavailable", "状态根不可用，无法读写人工停用登记")
    return state


def _hold_out(hold: holds.Hold) -> dict[str, Any]:
    return hold.to_json()


def _hold_error(exc: holds.OperatorHoldError) -> HTTPException:
    http = _STATUS.get(exc.code, 500)
    message = _MESSAGES.get(exc.code, "人工停用登记操作失败")
    extra: dict[str, Any] = {}
    # 入参类错误的文案不含路径，可原样给出以便操作人修正；其余只给固定文案。
    if isinstance(exc, holds.HoldValidationError):
        message = f"{message}：{exc.message}"
    elif isinstance(exc, holds.HoldRegistryUnreadableError):
        extra["reason"] = "registry_unreadable"
    return _fail(http, exc.code, message, **extra)


def _default_dispatcher_expiry(now: datetime) -> datetime:
    """默认到当日北京时间 24:00（上限 24 小时）。"""
    local = now.astimezone(CN_TZ)
    return datetime.combine(local.date() + timedelta(days=1), time(0, 0), CN_TZ)


def _default_task_expiry(now: datetime) -> datetime:
    """默认到下一个交易日北京时间 24:00；超过 7 天上限时截到上限。"""
    from my_trader_pkg.market.trading_session import next_trading_day

    local = now.astimezone(CN_TZ)
    today = local.date()
    try:
        following = next_trading_day(today)
    except (OSError, ValueError):
        logger.debug("交易日历不可用，默认到期退回次日", exc_info=True)
        following = today + timedelta(days=1)
    expiry = datetime.combine(following + timedelta(days=1), time(0, 0), CN_TZ)
    return min(expiry, local.replace(microsecond=0) + holds.MAX_TASK_HOLD)


def _refuse_live_task(cmd: str, user: User, task: str, reason: str) -> None:
    """实盘登录、会话类任务的任何单任务写操作属 L3（SPEC §6.4）。"""
    if LIVE_TASK_MARKER in task:
        _audit(cmd, user, task, reason, error="live_session_task")
        raise _fail(422, "live_session_task", "实盘登录、会话类任务不提供单任务写操作（属 L3）")


def _place(
    cmd: str,
    user: User,
    body: PauseRequest | DisableRequest,
    *,
    scope: str,
    task: str | None,
    target: str,
) -> dict[str, Any]:
    now = now_cn()
    defaulted = body.expires_at is None
    if body.expires_at is None:
        expires = (
            _default_dispatcher_expiry(now)
            if scope == holds.SCOPE_DISPATCHER
            else _default_task_expiry(now)
        )
    else:
        expires = body.expires_at
    pause_range = body.pause_range if isinstance(body, PauseRequest) else None
    audit_extra = {"expires_at": expires.isoformat(), "pause_range": pause_range}
    try:
        state = _state_root_or_503()
        hold = holds.place_hold(
            state,
            scope=scope,
            reason=body.reason,
            expires_at=expires,
            task=task,
            pause_range=pause_range,
            operator=_operator(),
            web_user=user.username,
            now=now,
        )
    except HTTPException as exc:
        _audit(cmd, user, target, body.reason, error=_detail_code(exc), **audit_extra)
        raise
    except holds.OperatorHoldError as exc:
        _audit(cmd, user, target, body.reason, error=exc.code, **audit_extra)
        raise _hold_error(exc) from exc
    except OSError as exc:
        logger.exception("人工停用登记写入失败")
        _audit(cmd, user, target, body.reason, error="io_error", **audit_extra)
        raise _fail(503, "registry_write_failed", "人工停用登记写入失败") from exc
    _audit(cmd, user, target, body.reason, hold_id=hold.hold_id, **audit_extra)
    return {"hold": _hold_out(hold), "expiry_defaulted": defaulted}


def _release(
    cmd: str,
    user: User,
    body: ReleaseRequest,
    *,
    target: str,
    task: str | None,
    scope: str,
) -> Any:
    try:
        state = _state_root_or_503()
        current = holds.active_holds(state)
        if current.unreadable:
            raise holds.HoldRegistryUnreadableError(holds.ERROR_UNREADABLE, current.error)
        hold = (
            current.dispatcher if scope == holds.SCOPE_DISPATCHER else current.tasks.get(task or "")
        )
        if body.hold_id is not None and (hold is None or hold.hold_id != body.hold_id):
            # 旧提示条 / 旧横幅的「撤销」只作用于它当时看到的那一条登记。登记已被撤销后
            # 又有人建了新的，这里不能悄悄释放新的那一条。
            raise _fail(409, "hold_changed", "这条登记已被撤销或变更，请刷新后重试")
        if hold is None:
            raise holds.HoldNotFoundError(holds.ERROR_NOT_FOUND, target)
        released = holds.release_hold(state, hold.hold_id, released_by=user.username)
    except HTTPException as exc:
        _audit(cmd, user, target, body.reason, error=_detail_code(exc))
        raise
    except holds.OperatorHoldError as exc:
        _audit(cmd, user, target, body.reason, error=exc.code)
        raise _hold_error(exc) from exc
    except OSError as exc:
        logger.exception("人工停用登记撤销失败")
        _audit(cmd, user, target, body.reason, error="io_error")
        raise _fail(503, "registry_write_failed", "人工停用登记写入失败") from exc
    _audit(cmd, user, target, body.reason, hold_id=released.hold_id)
    return {"hold": _hold_out(released)}


def _known_task(cmd: str, user: User, task: str, reason: str) -> status.Sources:
    sources = status.collect()
    if task not in status.task_names(sources):
        _audit(cmd, user, task, reason, error="unknown_task")
        raise HTTPException(status_code=404, detail="unknown_task")
    return sources


@router.get("/holds", response_model=HoldsOut)
def read_holds() -> dict[str, Any]:
    """当前有效登记与最近 50 条历史；登记不可读时如实返回不可读，不假装为空。"""
    now = now_cn()
    state = status.state_root_or_none()
    if state is None:
        return {
            "observed_at": now.isoformat(),
            "readable": False,
            "error": "state_root_unavailable",
            "unreadable_since": None,
            "dispatcher": None,
            "tasks": [],
            "history_readable": False,
            "history": [],
        }
    active = holds.active_holds(state, now)
    history: list[dict[str, Any]] = []
    history_readable = True
    try:
        history = list(reversed(holds.read_history(state, HISTORY_LIMIT)))
    except OSError:
        logger.warning("人工停用登记历史不可读", exc_info=True)
        history_readable = False
    since = active.unreadable_since
    return {
        "observed_at": now.isoformat(),
        "readable": not active.unreadable,
        # 原始错误含登记文件路径，不外露；固定码即可，细节在服务端日志与心跳里。
        "error": "registry_unreadable" if active.unreadable else None,
        "unreadable_since": None if since is None else since.isoformat(),
        "dispatcher": None if active.dispatcher is None else _hold_out(active.dispatcher),
        "tasks": [_hold_out(item) for _, item in sorted(active.tasks.items())],
        "history_readable": history_readable,
        "history": history,
    }


@router.post("/dispatcher/pause", response_model=HoldPlacedOut)
def pause_dispatcher(body: PauseRequest, user: User = Depends(require_admin)) -> dict[str, Any]:
    return _place(
        "scheduled_tasks.dispatcher.pause",
        user,
        body,
        scope=holds.SCOPE_DISPATCHER,
        task=None,
        target="dispatcher",
    )


@router.post("/dispatcher/resume", response_model=HoldReleasedOut)
def resume_dispatcher(body: ReleaseRequest, user: User = Depends(require_admin)) -> Any:
    return _release(
        "scheduled_tasks.dispatcher.resume",
        user,
        body,
        target="dispatcher",
        task=None,
        scope=holds.SCOPE_DISPATCHER,
    )


@router.post("/{task}/disable", response_model=HoldPlacedOut)
def disable_task(
    task: str, body: DisableRequest, user: User = Depends(require_admin)
) -> dict[str, Any]:
    cmd = "scheduled_tasks.task.disable"
    sources = _known_task(cmd, user, task, body.reason)
    _refuse_live_task(cmd, user, task, body.reason)
    if (sources.manifest.get(task) or {}).get("dispatch", True) is False:
        _audit(cmd, user, task, body.reason, error="not_dispatched")
        raise _fail(422, "not_dispatched", "该任务不由派发器管理，人工停用登记对它无效")
    return _place(cmd, user, body, scope=holds.SCOPE_TASK, task=task, target=task)


@router.post("/{task}/enable", response_model=HoldReleasedOut)
def enable_task(task: str, body: ReleaseRequest, user: User = Depends(require_admin)) -> Any:
    cmd = "scheduled_tasks.task.enable"
    _known_task(cmd, user, task, body.reason)
    _refuse_live_task(cmd, user, task, body.reason)
    return _release(cmd, user, body, target=task, task=task, scope=holds.SCOPE_TASK)


@router.post("/{task}/restore-enabled", response_model=RestoreEnabledOut)
def restore_enabled(
    task: str, body: ReleaseRequest, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """清单与收据都要求启用、物理态为 disabled 时，把物理态拉回启用；只有启用方向。

    只认**通过核验**的登记收据，并与注册 / 提交事务串行：登记处于准备中、清单摘要漂移或
    收据不可读时一律拒绝，避免在注册事务改写任务期间改物理 Enabled。
    """
    cmd = "scheduled_tasks.restore_enabled"
    state = _state_root_or_503()
    sources = status.collect(fresh=True)
    if task not in status.task_names(sources):
        _audit(cmd, user, task, body.reason, error="unknown_task")
        raise HTTPException(status_code=404, detail="unknown_task")
    _refuse_live_task(cmd, user, task, body.reason)
    # 物理名只是锁外快照的兜底；持锁重读核验收据后必须用新收据重算，防注册轮换后
    # 启用到旧物理任务（隔离恢复会保留旧任务但置为禁用）。
    ctx = {"physical_name": sources.physical_name(task)}

    def refuse(http: int, code: str, message: str, **extra: Any) -> HTTPException:
        _audit(cmd, user, task, body.reason, error=code, physical_name=ctx["physical_name"])
        return _fail(http, code, message, **extra)

    if sources.global_reasons:
        raise refuse(503, "sources_unreadable", "清单或登记收据不可读，无法判断期望状态")
    before = "unknown"
    outcome = "failed"
    try:
        with submission_guard(state, wait_s=RESTORE_LOCK_WAIT_S):
            # 持锁后重读登记：prepare / 摘要漂移期间不能改物理任务，核验通过的收据才是判据。
            registration = schedule_registration.read_registration(status.project_root(), state)
            if registration.receipt_problem is not None or not registration.receipt:
                raise refuse(503, "registration_unverified", "登记收据未通过核验，不能改物理任务")
            physical_name = status.windows_names(registration.receipt).get(task, task)
            ctx["physical_name"] = physical_name
            # 物理态以执行前的单任务实时查询为准，不信缓存的批量枚举。
            before = windows_task_availability(physical_name)
            code = restore_refusal(
                registration.manifest.get(task) or {}, registration.receipt, task, before
            )
            if code is not None:
                raise refuse(
                    409,
                    code,
                    "清单与收据未同时要求启用"
                    if code == "task_not_expected_enabled"
                    else "物理态不是禁用",
                    physical_state=before,
                )
            outcome = enable_windows_task(physical_name)
    except SubmissionUnavailable as exc:
        logger.warning("按清单恢复启用被注册/提交锁拒绝: %s", exc)
        raise refuse(409, "registration_busy", "注册或提交事务正在进行，请稍后重试") from exc
    status.CACHE.clear()
    if outcome == "access_denied":
        raise refuse(
            403,
            "elevation_required",
            "启用该物理任务需要管理员权限，请在提权终端执行下列命令",
            command=enable_command_text(physical_name),
        )
    if outcome != "enabled_ok":
        raise refuse(502, "enable_failed", "启用物理任务失败", physical_state=before)
    after = windows_task_availability(physical_name)
    if after != "enabled":
        raise refuse(
            502, "enable_not_effective", "启用后重查物理态仍不是启用", physical_state=after
        )
    _audit(cmd, user, task, body.reason, physical_name=physical_name, before=before, after=after)
    return {"task": task, "physical_name": physical_name, "before": "disabled", "after": after}
