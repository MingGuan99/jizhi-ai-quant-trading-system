"""程序启动自动补跑：等派发器就绪后，对仍打开的业务日执行依赖序补跑。

触发点是终端启动器（``run_xtquant_launcher`` → ``_terminal_bootstrap`` 后台线程），
子进程运行本模块；只调用既有 ``manual_approval.approve`` 通道与 ``catchup_sweep``
编排，不新增派发/账本语义。补跑窗口右开上界 = 业务日的
``carry_over_deadline``（下一交易日 09:15，2026-11-30 用户裁决）：
同日全量补跑白名单，上一业务日只补批复通道跨日白名单（2026-12-09 用户裁决）。

CLI::

    python -m my_trader_pkg.common.auto_catchup --state-root <状态根> [--wait-s 900]

退出码：0 已就绪且所有业务日已补跑/无可补；1 有业务日补跑出错或派发器未就绪。
"""

from __future__ import annotations

import argparse
import getpass
import json
import logging
import time
from collections.abc import Callable, Mapping
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.catchup_sweep import (
    CROSS_DAY_SWEEP_TASKS,
    SWEEP_TASKS,
    CatchupSweepError,
    _catchup_deadline,
    _check_heartbeat,
    _LEDGER,
    _load_manifest,
    run_sweep,
)
from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT, SlotLedger
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.env_utils import env_str_raw

STARTUP_WAIT_S = 900.0
STARTUP_POLL_S = 5.0
AUTO_REASON = "程序启动自动补跑"
AUTO_TICKET_PREFIX = "auto-startup"
_OK_OUTCOMES = frozenset({"no_actionable_slot", "swept", "already_running"})
_LOG = logging.getLogger(__name__)


def cross_day_sweep_tasks() -> tuple[str, ...]:
    """上一业务日只补批复通道跨日白名单内的任务（其余同日才补）。"""
    return CROSS_DAY_SWEEP_TASKS


def cross_day_cycle_day(now: datetime) -> date | None:
    """当前时刻可跨日补录的上一业务日；仅下一交易日 09:15 前成立。"""
    from my_trader_pkg.market.trading_session import next_trading_day, previous_trading_day

    prev = previous_trading_day(now.date())
    if next_trading_day(prev) == now.date() and now < _catchup_deadline(prev):
        return prev
    return None


def startup_business_days(now: datetime) -> tuple[date, ...]:
    """启动自动补跑的业务日候选：先上一业务日（若跨日窗口仍开），再今日。"""
    days: list[date] = []
    prev = cross_day_cycle_day(now)
    if prev is not None:
        days.append(prev)
    if now.date() not in days:
        days.append(now.date())
    return tuple(days)


def has_actionable_slot(
    manifest: Mapping[str, Mapping[str, Any]],
    ledger: SlotLedger,
    business_day: date,
    now: datetime,
    tasks: tuple[str, ...],
) -> bool:
    """该业务日是否还有「已到点且未完成」的候选槽（避免每次启动空跑）。"""
    from my_trader_pkg.common.project_schedule import slot_window

    probe = datetime.combine(business_day, dtime(23, 59, 59), CN_TZ)
    for task in tasks:
        spec = manifest.get(task)
        if spec is None:
            continue
        try:
            window = slot_window(spec, probe)
        except (KeyError, TypeError, ValueError):
            return True
        if window is None or now < window.scheduled:
            continue
        row = ledger.read(task, window.slot)
        status = row[0] if row is not None else None
        if status not in {"completed", "superseded", "skipped"}:
            return True
    return False


def wait_for_dispatcher(
    state: Path,
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    wait_s: float,
) -> bool:
    """等注册收据提交且派发器心跳新鲜；授权仍由原批复通道复核，不在这里猜。"""
    deadline = clock().astimezone(CN_TZ) + timedelta(seconds=wait_s)
    while True:
        now = clock()
        receipt_ok = False
        try:
            receipt = json.loads((state / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
            receipt_ok = receipt.get("registration_state") == "committed"
        except (OSError, ValueError, TypeError):
            receipt_ok = False
        if receipt_ok:
            try:
                _check_heartbeat(state, now)
                return True
            except CatchupSweepError as exc:
                _LOG.debug("派发器心跳未就绪，继续等待: %s", exc)
        if now.astimezone(CN_TZ) >= deadline:
            return False
        sleep(STARTUP_POLL_S)


def default_operator() -> str:
    return env_str_raw("MT_MANUAL_APPROVAL_OPERATOR", "").strip() or getpass.getuser()


def run_auto_catchup(
    *,
    state_root: Path,
    root: Path | None = None,
    operator: str | None = None,
    clock: Callable[[], datetime] = now_cn,
    sleep: Callable[[float], None] = time.sleep,
    approve_fn: Callable[..., Mapping[str, Any]] | None = None,
    trading_day: Callable[[date], bool] | None = None,
    wait_s: float = STARTUP_WAIT_S,
) -> dict[str, Any]:
    """启动自动补跑：等派发器就绪后，对仍打开的当日/上一业务日执行依赖序补跑。"""
    app_root = Path(root) if root is not None else Path(__file__).resolve().parents[2]
    state = Path(state_root)
    report: dict[str, Any] = {
        "schema_version": 1,
        "kind": "catchup_auto_startup",
        "operator": operator or default_operator(),
        "started_at": clock().isoformat(),
        "ready": False,
        "business_days": [],
    }
    if not state.is_absolute() or not state.is_dir():
        report.update(ok=False, code="CATCHUP_STATE_INVALID", message=f"状态根非法: {state}")
        return report
    if not wait_for_dispatcher(state, clock=clock, sleep=sleep, wait_s=wait_s):
        report.update(
            ok=False,
            code="CATCHUP_DISPATCHER_NOT_ALIVE",
            message=f"等待 {wait_s:.0f}s 后派发器心跳/注册仍未就绪",
        )
        return report
    manifest = _load_manifest(app_root)
    ledger = SlotLedger(state.joinpath(*_LEDGER))
    results: list[dict[str, Any]] = []
    now = clock()
    for day in startup_business_days(now):
        tasks = SWEEP_TASKS if day == now.date() else CROSS_DAY_SWEEP_TASKS
        entry: dict[str, Any] = {"business_day": day.isoformat(), "tasks": list(tasks)}
        if not has_actionable_slot(manifest, ledger, day, now, tasks):
            entry.update(outcome="no_actionable_slot")
            results.append(entry)
            continue
        try:
            sweep = run_sweep(
                business_day=day,
                operator=str(report["operator"]),
                reason=AUTO_REASON,
                ticket=f"{AUTO_TICKET_PREFIX}-{clock():%Y%m%dT%H%M%S}",
                state_root=state,
                root=app_root,
                tasks=tasks,
                clock=clock,
                sleep=sleep,
                approve_fn=approve_fn,
                trading_day=trading_day,
            )
        except CatchupSweepError as exc:
            if exc.code == "CATCHUP_ALREADY_RUNNING":
                entry.update(outcome="already_running", code=exc.code, message=exc.message)
            else:
                entry.update(outcome="error", code=exc.code, message=exc.message)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            entry.update(outcome="error", code=type(exc).__name__, message=str(exc))
        else:
            entry.update(outcome="swept", sweep=sweep)
        results.append(entry)
    report.update(
        ok=all(item["outcome"] in _OK_OUTCOMES for item in results),
        ready=True,
        finished_at=clock().isoformat(),
        business_days=results,
    )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=None)
    parser.add_argument("--operator", default=None)
    parser.add_argument("--wait-s", type=float, default=STARTUP_WAIT_S)
    args = parser.parse_args(argv)
    report = run_auto_catchup(
        state_root=args.state_root,
        root=args.root,
        operator=args.operator,
        wait_s=args.wait_s,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
