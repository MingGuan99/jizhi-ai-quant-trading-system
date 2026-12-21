"""补跑编排器：按依赖序逐个调用人工批复补录通道。

2026-11-23 注册锁残留致盘后链整条 ``missed``。已合入的
:func:`my_trader_pkg.common.manual_approval.approve` 能为单个 ``missed`` / ``rejected`` /
``failed`` 槽补一次带派发血缘的运行；本模块只做**编排**：

1. 只补**完成界限内**的业务日（当日，或下一交易日 09:15 前的上一业务日；
   2026-11-30 / 2026-12-09 用户裁决），只处理固定白名单 :data:`SWEEP_TASKS`
   （盘后链 + 池序列/龙虎榜补采/周五池扫描，共 15 个可重跑任务）；
2. 顺序 = 显式 ``depends_on`` + 行情包隐式边（``market_input.source=publication_receipt``）
   + :data:`ORDER_ONLY` 只排序边 + ``at`` 平局；只有前两类会门控（上游未达成则跳过）；
3. 对每个任务读账本决策：已完成不重跑、派发器仍在管的只等不抢、需要补的才调 ``approve``；
4. **只读账本**，一切写入都经 ``approve``；本模块不新增派发/账本语义，不碰业务批；
5. 独立进程 + 单实例锁，进度写 ``<state>/data/catchup-sweep/<日期>/<run_id>.json`` 与 ``latest.json``。
   程序启动自动补跑由 :mod:`my_trader_pkg.common.auto_catchup` 编排本模块。

CLI::

    python -m my_trader_pkg.common.catchup_sweep --business-day today \\
        --operator <本机用户> --reason <原因> --ticket <工单> \\
        --state-root <状态根> [--tasks a,b] [--dry-run]

退出码：0 全部达成或合理跳过；1 走完但有失败/被拒；2 前置检查拒绝或整轮中止。
"""

from __future__ import annotations

import argparse
import heapq
import json
import os
import time
import tomllib
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Any

from my_trader_pkg.common import manual_approval
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.manual_approval import ERROR_FENCE_UNAVAILABLE, ManualApprovalError
from my_trader_pkg.common.proc_util import pid_alive
from my_trader_pkg.common.project_schedule import (
    SlotLedger,
    SlotWindow,
    requires_runner,
    slot_window,
)
from my_trader_pkg.common.project_schedule_ledger import primary_revival_block
from my_trader_pkg.common.project_schedule_contract import CROSS_DAY_TASKS
from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown

_PREFIX = "mynautilustrader_intel_"
MARKET_SYNC = f"{_PREFIX}market_data_sync"

#: 固定白名单（全部 rerunnable、无 retry_of、单槽）。扩充须用户逐项裁决。
#: 2026-11-24 用户裁决在盘后链 10 项上追加 pool_series、lt_scan、mt_scan，随后追加
#: lhb_refresh、ms_trend；lt_scan、mt_scan、ms_trend 仅周五有槽，其余日子记 not_scheduled_today。
SWEEP_TASKS: tuple[str, ...] = tuple(
    f"{_PREFIX}{name}"
    for name in (
        "market_data_sync",
        "afterclose",
        "universe",
        "thermometer",
        "ms_scan",
        "st_scan",
        "bc_scan",
        "market_state",
        "calib_report",
        "intensity",
        "pool_series",
        "lt_scan",
        "mt_scan",
        "lhb_refresh",
        "ms_trend",
    )
)

#: 只排序、不门控的先后边：键任务必须排在值任务之后，但值任务失败/被拒时键任务**照常运行**。
#: - pool_series 与 ms_scan/st_scan/bc_scan 写同一批池序列，原排程靠错峰避免并发写；清单里它只声明依赖
#:   afterclose、universe，故不能当门控，也不能放任排序早于三个池写入者；
#: - lhb_refresh 是 afterclose 首采失败后的龙虎榜后置补采，清单刻意不挂 afterclose 依赖（挂了会在
#:   afterclose 慢/败时被拖成 missed），所以只能排在 afterclose 之后而不门控；
#: - mt_scan 的必需物料含龙虎榜，排在 lhb_refresh 之后；物料真缺时由 approve 的输入就绪检查如实拒绝；
#: - ms_trend 与 ms_scan 写同一个 ms 池库（趋势引擎 / 看板引擎），串行排在 ms_scan 之后。
ORDER_ONLY: Mapping[str, tuple[str, ...]] = {
    f"{_PREFIX}pool_series": tuple(
        f"{_PREFIX}{name}" for name in ("ms_scan", "st_scan", "bc_scan")
    ),
    f"{_PREFIX}lhb_refresh": (f"{_PREFIX}afterclose",),
    f"{_PREFIX}mt_scan": (f"{_PREFIX}lhb_refresh",),
    f"{_PREFIX}ms_trend": (f"{_PREFIX}ms_scan",),
}

#: 启动自动补跑在「上一业务日」只恢复批复通道跨日白名单内的任务；同日仍用全量白名单。
CROSS_DAY_SWEEP_TASKS: tuple[str, ...] = tuple(
    task for task in SWEEP_TASKS if task in CROSS_DAY_TASKS
)

POLL_S = 15.0
WAIT_MARGIN_S = 900.0
DISPATCHER_GRACE_S = 180.0
FENCE_RETRY = 5
FENCE_RETRY_SLEEP_S = 3.0
HEARTBEAT_MAX_AGE_S = 180.0
#: approve 报 SLOT_ACTIVE（与派发器抢槽落败）时最多回读几轮，之后按被拒记。
_ACTIVE_RACE_RETRY = 3

SWEEP_DIR = ("data", "catchup-sweep")
LOCK_NAME = "catchup_sweep.lock"
_HEARTBEAT = ("data", "project_scheduler.json")
_LEDGER = ("data", "project_schedule.sqlite")

#: completed_by_retry_takeover：主槽被同源重试槽接手且重试已完成（SCH-02），不再复活主槽。
OK_OUTCOMES = frozenset({"completed", "completed_already", "completed_by_retry_takeover"})
_PLAN_OK = frozenset({"plan_approve", "plan_wait", "plan_done"})
#: 退出码 0 允许的结果（合理跳过也算达成）。
_EXIT_OK = (
    OK_OUTCOMES
    | _PLAN_OK
    | {
        "skipped_non_trading_day",
        "not_scheduled_today",
        "skipped_by_dispatcher",
        "submitted_unverified",
    }
)
_ACTIVE_STATUSES = frozenset({"claimed", "submitted", "preparing", "running"})
_REVIVABLE = frozenset({"missed", "rejected", "failed"})
_CALENDAR_ERRORS = (OSError, ValueError, KeyError, TypeError, RuntimeError, ImportError)


class CatchupSweepError(ValueError):
    """前置检查被拒；``code`` 是稳定的机读错误码。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class _StopSweep(Exception):
    """整轮中止信号（超时/派发器停摆/临近 24:00），由主循环转成 stop_reason。"""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail


@dataclass
class _Ctx:
    business_day: date
    operator: str
    reason: str
    ticket: str
    state: Path
    manifest: Mapping[str, Mapping[str, Any]]
    ledger: SlotLedger
    root: Path
    clock: Callable[[], datetime]
    sleep: Callable[[float], None]
    approve_fn: Callable[..., Mapping[str, Any]]
    trading_day: Callable[[date], bool]
    run_id: str


# ---------------------------------------------------------------------------
# 顺序
# ---------------------------------------------------------------------------


def upstreams(
    manifest: Mapping[str, Mapping[str, Any]], task: str, selected: Sequence[str]
) -> tuple[str, ...]:
    """任务在 ``selected`` 内的门控上游：显式 depends_on + 行情包隐式边。"""
    chosen = set(selected)
    runtime = manifest[task].get("runtime", {})
    found = [dep for dep in runtime.get("depends_on", []) if dep in chosen and dep != task]
    market_input = runtime.get("market_input")
    if (
        isinstance(market_input, Mapping)
        and market_input.get("source") == "publication_receipt"
        and MARKET_SYNC in chosen
        and task != MARKET_SYNC
    ):
        found.append(MARKET_SYNC)
    return tuple(dict.fromkeys(found))


def order_edges(task: str, selected: Sequence[str]) -> tuple[str, ...]:
    """任务在 ``selected`` 内的只排序前驱（不门控）。"""
    chosen = set(selected)
    return tuple(dep for dep in ORDER_ONLY.get(task, ()) if dep in chosen and dep != task)


def plan_order(manifest: Mapping[str, Mapping[str, Any]], selected: Sequence[str]) -> list[str]:
    """Kahn 拓扑序（门控边 + 只排序边），就绪集合按 ``(at, task_id)`` 取最小；有环抛 CATCHUP_DEPENDENCY_CYCLE。"""
    tasks = list(dict.fromkeys(selected))
    ups = {
        task: tuple(dict.fromkeys((*upstreams(manifest, task, tasks), *order_edges(task, tasks))))
        for task in tasks
    }
    indegree = {task: len(ups[task]) for task in tasks}
    downstream: dict[str, list[str]] = {task: [] for task in tasks}
    for task, deps in ups.items():
        for dep in deps:
            downstream[dep].append(task)
    heap = [(str(manifest[t].get("at", "99:99")), t) for t in tasks if indegree[t] == 0]
    heapq.heapify(heap)
    order: list[str] = []
    while heap:
        _, task = heapq.heappop(heap)
        order.append(task)
        for nxt in downstream[task]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                heapq.heappush(heap, (str(manifest[nxt].get("at", "99:99")), nxt))
    if len(order) != len(tasks):
        stuck = sorted(set(tasks) - set(order))
        raise CatchupSweepError("CATCHUP_DEPENDENCY_CYCLE", f"依赖成环: {stuck}")
    return order


# ---------------------------------------------------------------------------
# 单实例锁与进度文件
# ---------------------------------------------------------------------------


def _lock_for(state: Path) -> SingleFlightPidLock:
    return SingleFlightPidLock(state.joinpath(*SWEEP_DIR, LOCK_NAME))


def sweep_running(state_root: Path) -> bool:
    """锁被存活进程持有 → True；无锁或确认已死的残留 → False；读不回保守按活。"""
    lock = _lock_for(Path(state_root))
    if not lock.path.exists():
        return False
    owner = lock.owner_token()
    if is_unknown(owner) or not str(owner).isdigit():
        return True
    return pid_alive(int(str(owner)))


def _take_lock(state: Path) -> tuple[SingleFlightPidLock, int]:
    lock = _lock_for(state)
    lock.path.parent.mkdir(parents=True, exist_ok=True)

    def holder_dead() -> bool:
        owner = lock.owner_token()
        return not (is_unknown(owner) or not str(owner).isdigit()) and not pid_alive(
            int(str(owner))
        )

    fd = lock.acquire_blocking(
        wait_s=0,
        poll_s=0,
        holder_dead=holder_dead,
        retry_immediately_after_break=True,
        clock=time.monotonic,
    )
    if fd is None:
        raise CatchupSweepError("CATCHUP_ALREADY_RUNNING", "已有补跑在进行（锁被存活进程持有）")
    return lock, fd


def latest_progress(state_root: Path, business_day: date) -> dict[str, Any] | Unknown | None:
    """读当日 ``latest.json``：None=当日没有进度文件；Unknown=文件在但读不回/结构不符。"""
    path = Path(state_root).joinpath(*SWEEP_DIR, business_day.isoformat(), "latest.json")
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return Unknown(f"latest.json 不可读: {exc}")
    if isinstance(value, dict) and value.get("kind") == "catchup_sweep":
        return value
    return Unknown("latest.json 结构不符")


class _Progress:
    """进度文件：每次结果变化与整轮结束都重写 run 文件与 latest.json。"""

    def __init__(self, ctx: _Ctx, order: Sequence[str], *, persist: bool) -> None:
        self._ctx = ctx
        self._persist = persist
        self._dir = ctx.state.joinpath(*SWEEP_DIR, ctx.business_day.isoformat())
        now = ctx.clock().isoformat()
        self.stop_reason: str | None = None
        self.data: dict[str, Any] = {
            "schema_version": 1,
            "kind": "catchup_sweep",
            "run_id": ctx.run_id,
            "business_day": ctx.business_day.isoformat(),
            "state": "dry_run" if not persist else "running",
            "stop_reason": None,
            "operator": ctx.operator,
            "reason": ctx.reason,
            "ticket": ctx.ticket,
            "pid": os.getpid(),
            "started_at": now,
            "updated_at": now,
            "finished_at": None,
            "order": list(order),
            "tasks": [_blank_task(task) for task in order],
        }

    def rec(self, task: str) -> dict[str, Any]:
        for item in self.data["tasks"]:
            if item["task"] == task:
                return item
        raise KeyError(task)

    def flush(self) -> None:
        self.data["updated_at"] = self._ctx.clock().isoformat()
        self.data["stop_reason"] = self.stop_reason
        if not self._persist:
            return
        atomic_write_json(self._dir / f"{self._ctx.run_id}.json", self.data)
        atomic_write_json(self._dir / "latest.json", self.data)

    def finish(self) -> None:
        if self._persist:
            self.data["state"] = "stopped" if self.stop_reason else "finished"
        self.data["finished_at"] = self._ctx.clock().isoformat()
        self.flush()


def _blank_task(task: str) -> dict[str, Any]:
    return {
        "task": task,
        "slot": None,
        "outcome": "pending",
        "detail": "",
        "approve_code": None,
        "invocation_id": None,
        "started_at": None,
        "finished_at": None,
    }


# ---------------------------------------------------------------------------
# 前置检查
# ---------------------------------------------------------------------------


#: SCH-N23：登记失配等待心跳的处置提示（心跳界不放宽，续办后按同一界核对一次）。
_REGISTRATION_RESUME_HINT = (
    "派发器因登记与已装任务清单失配而暂停派发，请先续办登记"
    "（独立登记入口 scripts/register_project_scheduler.py），"
    f"续办完成后重新运行本补跑，届时按 {HEARTBEAT_MAX_AGE_S:.0f}s 正常心跳界核对一次"
)


def _registration_mismatch(payload: object) -> bool:
    """心跳形如 ``_registration_wait_heartbeat``：已装清单摘要与登记摘要都在且不等。"""
    if not isinstance(payload, dict):
        return False
    registered = payload.get("manifest_sha256")
    installed = payload.get("installed_manifest_sha256")
    return isinstance(registered, str) and isinstance(installed, str) and registered != installed


def _check_heartbeat(state: Path, now: datetime) -> None:
    path = state.joinpath(*_HEARTBEAT)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        stamp = datetime.fromisoformat(str(payload["ts"]))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise CatchupSweepError("CATCHUP_DISPATCHER_NOT_ALIVE", f"派发器心跳不可读: {exc}") from exc
    mismatch = _registration_mismatch(payload)
    if stamp.tzinfo is None or (now - stamp).total_seconds() > HEARTBEAT_MAX_AGE_S:
        hint = f"；{_REGISTRATION_RESUME_HINT}" if mismatch else ""
        raise CatchupSweepError(
            "CATCHUP_DISPATCHER_NOT_ALIVE",
            f"派发器心跳过期或缺时区（ts={stamp.isoformat()}，上限 {HEARTBEAT_MAX_AGE_S:.0f}s）{hint}",
        )
    if mismatch:
        raise CatchupSweepError("CATCHUP_DISPATCHER_NOT_ALIVE", _REGISTRATION_RESUME_HINT)


def _load_manifest(root: Path) -> Mapping[str, Mapping[str, Any]]:
    path = root / "configs/scheduled_tasks.toml"
    try:
        tasks = tomllib.loads(path.read_text(encoding="utf-8"))["tasks"]
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise CatchupSweepError("CATCHUP_MANIFEST_INVALID", f"任务清单不可读: {exc}") from exc
    if not isinstance(tasks, dict):
        raise CatchupSweepError("CATCHUP_MANIFEST_INVALID", "任务清单 tasks 不是表")
    return tasks


def _preflight(
    business_day: date,
    state_root: Path,
    root: Path,
    selected: Sequence[str],
    clock: Callable[[], datetime],
) -> tuple[Path, Mapping[str, Mapping[str, Any]]]:
    now = clock()
    if business_day > now.date():
        raise CatchupSweepError(
            "CATCHUP_BUSINESS_DAY_FUTURE", f"不能补未来业务日（今日 {now.date()}）"
        )
    if business_day != now.date():
        from my_trader_pkg.market.trading_session import next_trading_day

        if next_trading_day(business_day) != now.date():
            raise CatchupSweepError(
                "CATCHUP_BUSINESS_DAY_INVALID",
                f"跨日只服务下一交易日 09:15 前的上一业务日（目标 {business_day}，今日 {now.date()}）",
            )
        try:
            is_session = _strict_trading_day(business_day)
        except ValueError as exc:
            raise CatchupSweepError("CATCHUP_BUSINESS_DAY_INVALID", str(exc)) from exc
        if not is_session:
            raise CatchupSweepError(
                "CATCHUP_BUSINESS_DAY_INVALID", f"跨日目标不是交易日: {business_day}"
            )
    if now >= _catchup_deadline(business_day):
        raise CatchupSweepError(
            "CATCHUP_WINDOW_CLOSED",
            f"业务日 {business_day} 的补跑窗口已于 {_catchup_deadline(business_day).isoformat()} 关闭",
        )
    state = Path(state_root)
    if not state.is_absolute() or not state.is_dir():
        raise CatchupSweepError("CATCHUP_STATE_INVALID", f"状态根必须是已存在的绝对目录: {state}")
    if not state.joinpath(*_LEDGER).is_file():
        raise CatchupSweepError(
            "CATCHUP_LEDGER_MISSING", f"派发账本不存在: {state.joinpath(*_LEDGER)}"
        )
    _check_heartbeat(state, now)
    manifest = _load_manifest(root)
    bad = [task for task in selected if task not in SWEEP_TASKS or task not in manifest]
    if bad or not selected:
        raise CatchupSweepError("CATCHUP_TASK_NOT_ALLOWED", f"任务不在白名单或清单: {bad or '空'}")
    return state, manifest


# ---------------------------------------------------------------------------
# 单任务决策
# ---------------------------------------------------------------------------


def _strict_trading_day(day: date) -> bool:
    """与派发器 ``strict_trading_day`` 同口径：日历降级/越界直接抛错。"""
    from my_trader_pkg.market.trading_session import calendar_degraded_for, is_trading_day_strict

    if calendar_degraded_for(day):
        raise ValueError("严格交易日日历不可得或超出覆盖期")
    return is_trading_day_strict(day)


def _catchup_deadline(day: date) -> datetime:
    """业务日补跑窗口右开上界 = 下一交易日 09:15（唯一算术入口）。"""
    from my_trader_pkg.market.trading_session import carry_over_deadline

    return carry_over_deadline(day)


def _upstream_verdict(deps: Sequence[str], results: Mapping[str, str]) -> tuple[str, str] | None:
    """第 8 行：上游未达成则跳过；全是同一种合理跳过则继承该结果。"""
    bad = {
        dep: results.get(dep, "not_attempted")
        for dep in deps
        if results.get(dep) not in OK_OUTCOMES | _PLAN_OK
    }
    if not bad:
        return None
    detail = "; ".join(f"{dep}={outcome}" for dep, outcome in bad.items())
    kinds = set(bad.values())
    if len(kinds) == 1 and next(iter(kinds)) in {"skipped_non_trading_day", "not_scheduled_today"}:
        return next(iter(kinds)), f"上游同为 {next(iter(kinds))}"
    return "skipped_upstream_not_completed", detail


def _static_decision(
    ctx: _Ctx, task: str, results: Mapping[str, str], selected: Sequence[str]
) -> tuple[SlotWindow | None, str | None, str]:
    """决策表第 1–8 行；outcome 为 None 表示继续进入账本驱动。"""
    spec = ctx.manifest[task]
    if not spec.get("enabled", True):
        return None, "skipped_disabled", ""
    if spec.get("additional_schedules"):
        return None, "unsupported_multi_schedule", ""
    probe = datetime.combine(ctx.business_day, dtime(23, 59, 59), CN_TZ)
    try:
        window = slot_window(spec, probe)
    except (KeyError, TypeError, ValueError) as exc:
        return None, "contract_invalid", str(exc)
    if window is None:
        return None, "not_scheduled_today", ""
    if ctx.clock() < window.scheduled:
        return window, "not_due_yet", f"原槽 {window.scheduled.isoformat()} 尚未到点"
    if spec.get("runtime", {}).get("calendar_policy") == "strict_trading":
        try:
            is_session = ctx.trading_day(ctx.business_day)
        except _CALENDAR_ERRORS as exc:
            return window, "blocked_calendar_unavailable", str(exc)
        if not is_session:
            return window, "skipped_non_trading_day", ""
    verdict = _upstream_verdict(upstreams(ctx.manifest, task, selected), results)
    if verdict is not None:
        return window, verdict[0], verdict[1]
    return window, None, ""


def _classify(status: str | None, spec: Mapping[str, Any]) -> str:
    """把账本状态归成驱动动作（dry-run 与真跑共用）。"""
    if status in {"completed", "superseded"}:
        return "done"
    if status == "skipped":
        return "skipped"
    if status == "unknown":
        return "human"
    if status == "submitted" and not requires_runner(spec):
        return "unverified"
    if status in {"waiting", "blocked"}:
        return "dispatcher"
    if status in _ACTIVE_STATUSES:
        return "active"
    if status in _REVIVABLE or status is None:
        return "revivable"
    return "unexpected"


_TERMINAL_VERDICTS = {
    "skipped": ("skipped_by_dispatcher", "派发器已记为 skipped"),
    "human": ("needs_human_unknown", "槽位为 unknown（未决调用），须人工核终态，禁止重开"),
    "unverified": (
        "submitted_unverified",
        "非 runner 任务提交后账本不会落 completed，无法核实终态",
    ),
}


def _call_approve(ctx: _Ctx, task: str, rec: dict[str, Any]) -> ManualApprovalError | None:
    """调用批复通道；锁不可得有限重试。成功返回 None，被拒则写入结果并返回该异常。"""
    reason = f"{ctx.reason}（一键补跑 run_id={ctx.run_id}）"
    for attempt in range(FENCE_RETRY + 1):
        try:
            result = ctx.approve_fn(
                task,
                ctx.business_day,
                operator=ctx.operator,
                reason=reason,
                ticket=ctx.ticket,
                state_root=ctx.state,
                root=ctx.root,
            )
        except ManualApprovalError as exc:
            if exc.code == ERROR_FENCE_UNAVAILABLE and attempt < FENCE_RETRY:
                ctx.sleep(FENCE_RETRY_SLEEP_S)
                continue
            rec.update(outcome="approve_rejected", approve_code=exc.code, detail=exc.message)
            return exc
        rec["invocation_id"] = result.get("invocation_id")
        return None
    raise AssertionError("unreachable: 末次重试必定返回")


def _check_closing(ctx: _Ctx) -> None:
    deadline = _catchup_deadline(ctx.business_day)
    if ctx.clock() >= deadline:
        raise _StopSweep(
            "window_closing",
            f"业务日 {ctx.business_day} 补跑窗口已于 {deadline.isoformat()} 关闭（已提交的批不杀）",
        )


def _wait(ctx: _Ctx) -> None:
    ctx.sleep(POLL_S)
    _check_closing(ctx)


def _drive_slot(ctx: _Ctx, task: str, window: SlotWindow, rec: dict[str, Any]) -> None:
    """决策表第 9 行：轮询账本直到该槽达成/确认失败，必要时调一次 approve。"""
    spec = ctx.manifest[task]
    runtime = spec.get("runtime", {})
    budget = float(runtime.get("timeout_s", 3600)) + float(runtime.get("grace_s", 0))
    approved = False
    active_since: datetime | None = None
    race_retry = 0
    while True:
        row = ctx.ledger.read(task, window.slot)
        status = row[0] if row else None
        action = _classify(status, spec)
        now = ctx.clock()
        if action == "done":
            rec["outcome"] = "completed" if approved else "completed_already"
            return
        if action in _TERMINAL_VERDICTS:
            rec["outcome"], rec["detail"] = _TERMINAL_VERDICTS[action]
            return
        if action == "unexpected":
            rec.update(outcome="unexpected_status", detail=f"账本状态 {status!r}")
            return
        owned_by_dispatcher = action == "dispatcher" or (
            status is None and not approved and now <= window.deadline + _secs(DISPATCHER_GRACE_S)
        )
        if owned_by_dispatcher:
            if now > window.deadline + _secs(DISPATCHER_GRACE_S):
                raise _StopSweep(
                    "dispatcher_stalled",
                    f"槽 {status} 超过 {window.deadline.isoformat()}+{DISPATCHER_GRACE_S:.0f}s 仍无终态",
                )
            _wait(ctx)
            continue
        if action == "active":
            active_since = active_since or now
            if now > active_since + _secs(budget + WAIT_MARGIN_S):
                raise _StopSweep(
                    "timeout_waiting",
                    f"等待 {task} 超过 {budget + WAIT_MARGIN_S:.0f}s 仍在 {status}",
                )
            _wait(ctx)
            continue
        if approved:
            rec.update(outcome="failed_after_approve", detail=f"批复后账本终态 {status!r}")
            return
        blocked = _revival_blocked(ctx, task)
        if blocked is not None:
            rec["outcome"], rec["detail"] = blocked
            return
        if _call_approve(ctx, task, rec) is not None:
            if (
                rec["approve_code"] == "MANUAL_APPROVAL_SLOT_ACTIVE"
                and race_retry < _ACTIVE_RACE_RETRY
            ):
                race_retry += 1  # 与派发器抢槽落败：回读账本，让其结果说话
                rec.update(outcome="running", approve_code=None, detail="")
                _wait(ctx)
                continue
            return
        approved = True
        active_since = ctx.clock()


def _secs(value: float) -> timedelta:
    return timedelta(seconds=value)


def _plan_outcome(ctx: _Ctx, task: str, window: SlotWindow) -> tuple[str, str]:
    """dry-run：只读一次账本，说明真跑时会采取的动作。"""
    row = ctx.ledger.read(task, window.slot)
    action = _classify(row[0] if row else None, ctx.manifest[task])
    if action == "done":
        return "plan_done", ""
    if action in _TERMINAL_VERDICTS:
        return _TERMINAL_VERDICTS[action]
    if action in {"dispatcher", "active"}:
        return "plan_wait", f"账本状态 {row[0] if row else None}"
    if action == "unexpected":
        return "unexpected_status", f"账本状态 {row[0] if row else None!r}"
    blocked = _revival_blocked(ctx, task)
    if blocked is not None:
        return blocked
    return "plan_approve", f"账本状态 {row[0] if row else None}"


def _revival_blocked(ctx: _Ctx, task: str) -> tuple[str, str] | None:
    """SCH-02：主槽被同源重试槽接手或同源后继在途时不复活主槽，结果写明原因。"""
    block = primary_revival_block(ctx.ledger, task, ctx.manifest, ctx.business_day)
    if block is None:
        return None
    if block.kind == "taken_over" and block.status in {"completed", "superseded"}:
        return "completed_by_retry_takeover", block.reason
    return "skipped_primary_taken_over", block.reason


# ---------------------------------------------------------------------------
# 编排主流程
# ---------------------------------------------------------------------------


def _process_task(
    ctx: _Ctx,
    task: str,
    prog: _Progress,
    results: dict[str, str],
    selected: Sequence[str],
    dry_run: bool,
) -> None:
    rec = prog.rec(task)
    rec["started_at"] = ctx.clock().isoformat()
    rec["outcome"] = "running"
    window, outcome, detail = _static_decision(ctx, task, results, selected)
    if window is not None:
        rec["slot"] = window.slot
    if outcome is not None:
        rec.update(outcome=outcome, detail=detail)
    elif window is not None and dry_run:
        rec["outcome"], rec["detail"] = _plan_outcome(ctx, task, window)
    elif window is not None:
        prog.flush()
        try:
            _drive_slot(ctx, task, window, rec)
        except _StopSweep as stop:
            rec.update(outcome=stop.code, detail=stop.detail)
            prog.stop_reason = stop.code
    rec["finished_at"] = ctx.clock().isoformat()
    results[task] = str(rec["outcome"])


def _run_tasks(ctx: _Ctx, order: Sequence[str], prog: _Progress, dry_run: bool) -> None:
    results: dict[str, str] = {}
    for task in order:
        if prog.stop_reason is None:
            try:
                _check_closing(ctx)
            except _StopSweep as stop:
                prog.stop_reason = stop.code
        if prog.stop_reason is not None:
            rec = prog.rec(task)
            rec.update(outcome="not_attempted", detail=f"整轮已中止: {prog.stop_reason}")
            results[task] = "not_attempted"
        else:
            _process_task(ctx, task, prog, results, order, dry_run)
        prog.flush()


def run_sweep(
    *,
    business_day: date,
    operator: str,
    reason: str,
    ticket: str,
    state_root: Path,
    root: Path | None = None,
    tasks: Sequence[str] | None = None,
    dry_run: bool = False,
    clock: Callable[[], datetime] = now_cn,
    sleep: Callable[[float], None] = time.sleep,
    approve_fn: Callable[..., Mapping[str, Any]] | None = None,
    trading_day: Callable[[date], bool] | None = None,
) -> dict[str, Any]:
    """按依赖序补跑指定业务日的白名单任务，返回与进度文件同结构的报告。"""
    app_root = Path(root) if root is not None else Path(__file__).resolve().parents[2]
    selected = list(tasks) if tasks is not None else list(SWEEP_TASKS)
    state, manifest = _preflight(business_day, Path(state_root), app_root, selected, clock)
    order = plan_order(manifest, selected)
    ctx = _Ctx(
        business_day=business_day,
        operator=operator,
        reason=reason,
        ticket=ticket,
        state=state,
        manifest=manifest,
        ledger=SlotLedger(state.joinpath(*_LEDGER)),
        root=app_root,
        clock=clock,
        sleep=sleep,
        approve_fn=approve_fn or manual_approval.approve,
        trading_day=trading_day or _strict_trading_day,
        run_id=f"{clock():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}",
    )
    if dry_run:
        prog = _Progress(ctx, order, persist=False)
        _run_tasks(ctx, order, prog, True)
        prog.finish()
        return prog.data
    lock, fd = _take_lock(state)
    try:
        prog = _Progress(ctx, order, persist=True)
        prog.flush()
        _run_tasks(ctx, order, prog, False)
        prog.finish()
    finally:
        lock.release(fd)
    return prog.data


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def exit_code(report: Mapping[str, Any]) -> int:
    if report.get("state") == "stopped":
        return 2
    outcomes = {item["outcome"] for item in report.get("tasks", [])}
    return 0 if outcomes <= _EXIT_OK else 1


def _print_json(payload: Mapping[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))


def _parse_day(raw: str) -> date:
    return now_cn().date() if raw == "today" else date.fromisoformat(raw)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument(
        "--business-day", default="today", help="today 或 YYYY-MM-DD（须仍在完成界限内）"
    )
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--ticket", required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--tasks", default=None, help="逗号分隔的白名单子集，缺省全部")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        report = run_sweep(
            business_day=_parse_day(args.business_day),
            operator=args.operator,
            reason=args.reason,
            ticket=args.ticket,
            state_root=args.state_root,
            tasks=[t for t in args.tasks.split(",") if t] if args.tasks else None,
            dry_run=args.dry_run,
        )
    except CatchupSweepError as exc:
        _print_json({"ok": False, "code": exc.code, "message": exc.message})
        return 2
    except ValueError as exc:  # --business-day 格式错误
        _print_json({"ok": False, "code": "CATCHUP_ARGS_INVALID", "message": str(exc)})
        return 2
    _print_json(report)
    return exit_code(report)


if __name__ == "__main__":
    raise SystemExit(main())
