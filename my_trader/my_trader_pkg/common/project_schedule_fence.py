"""任务名级注册围栏的活动调用读取（含旧日已证实无存活成员的 unknown 自动放行）。

从 ``project_schedule_rpc`` 抽出本函数，避免该模块越过 1000 行档；判据保持单源：

- 活动状态集合取 ``ACTIVE_SLOT_STATUSES``（账本唯一权威）；
- 旧日非终态放行取 ``prior_day_slot_released``（与普通 overlap 共用，禁止在
  注册侧另写一套判据）。放行不改写原记录、不宣称 DRAINED。

2026-11-25 现场：11-24 15:40 行情同步的 unknown 让 11-25 主槽错过；同一批旧记录在
升级重注册时又被「旧包装调用或 Windows 请求尚未终态」整体拒绝，而唯一能结清它的
派发器又因未重注册起不来。本模块只解注册围栏侧的死锁，不替代人工收口。
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import date
from typing import Any

from my_trader_pkg.common.project_schedule_ledger import (
    ACTIVE_SLOT_STATUSES,
    prior_day_slot_released,
    warn_once,
)
from my_trader_pkg.common.unknown import Unknown, is_unknown

_LOG = logging.getLogger(__name__)


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def _names_json(names: list[str]) -> str:
    return json.dumps(sorted(set(names)), ensure_ascii=False, allow_nan=False)


def _report_once(kind: str, task: str, slot: str, message: str, *args: object) -> None:
    """A-10：注册围栏每拍都会重读同一批旧槽，同一 (任务, 槽, 结论) 每进程只报一次。"""
    warn_once(_LOG, ("fence", kind, task, slot), message, *args)


def _skip_released_prior_slot(task: str, slot: str, status: str, detail: str, day: date) -> bool:
    """旧日死槽不再阻断注册；证据不可核或不足时保持阻断（fail-closed）。"""
    from my_trader_pkg.common.proc_util import pid_liveness

    released: bool | Unknown = prior_day_slot_released(slot, status, detail, day, pid_liveness)
    if is_unknown(released):
        _report_once(
            "unknown",
            task,
            slot,
            "注册围栏旧日非终态槽位证据不可核，保持阻断: 任务=%s 槽位=%s 状态=%s 原因=%s",
            task,
            slot,
            status,
            released,
        )
        return False
    if released:
        _report_once(
            "released",
            task,
            slot,
            "旧业务日非终态槽位已不可能再有存活成员，注册围栏不再阻断（原记录保持原状态）:"
            " 任务=%s 槽位=%s 状态=%s",
            task,
            slot,
            status,
        )
    return released


def _execution_ended_unknown(status: str, detail: str) -> bool:
    """unknown 槽是否已是「执行已结束、根进程确已退出、只差人工结清」形态。

    2026-12-02 1.0.76 现场：``runner_orphaned_before_terminal_transition`` 的 unknown
    槽（``finished_at`` 有值、``returncode=124``、``orphaned_runner=true``）在注册锁
    属主**确已死亡**时仍被算作「未终态」，把死属主的锁和唯一能结清它们的结清工具
    一起锁死。这里只放行这一类：执行已结束且记录的根 ``runner_pid`` 判活为 EXITED。

    保守面不变：``claimed``/``submitted``/``preparing``/``running``、缺 ``finished_at``
    的 unknown、``runner_pid`` 缺失/不可核/仍存活一律照旧阻断（fail-closed）。
    """
    if status != "unknown":
        return False
    from my_trader_pkg.common.proc_util import ProcessLiveness, pid_liveness

    record: Any = None
    try:
        record = json.loads(detail)
    except (TypeError, ValueError):
        # 明细不可解析 ⇒ 下面按「不是对象」阻断；不在此把失败折成确定空值（三态口径）。
        record = None
    if not isinstance(record, dict):
        return False
    runner_pid = record.get("runner_pid")
    if type(runner_pid) is not int or runner_pid <= 0:
        return False
    if record.get("orphaned_runner") is not True:
        return False
    if record.get("completion_status") != "unknown" or not record.get("finished_at"):
        return False
    return pid_liveness(runner_pid) is ProcessLiveness.EXITED


def _skip_ended_unknown(
    owner_proven_dead: bool, task: str, slot: str, status: str, detail: str
) -> bool:
    """死属主接管时跳过「执行已结束」的 unknown 槽，并留痕（结清仍属人工）。"""
    if not (owner_proven_dead and _execution_ended_unknown(status, detail)):
        return False
    _LOG.warning(
        "注册锁属主已确证死亡，执行已结束的 unknown 槽不再阻塞接管，须由人工结清: 任务=%s 槽位=%s",
        task,
        slot,
    )
    return True


def active_claims(
    conn: sqlite3.Connection,
    names: list[str],
    registration: bool,
    guard_missing_wrappers: bool,
    *,
    today: date | None = None,
    owner_proven_dead: bool = False,
) -> list[dict[str, Any]]:
    from my_trader_pkg.common.project_schedule_rpc import requests
    from my_trader_pkg.common.tz_utils import now_cn

    business_day = today or now_cn().date()
    columns = ("task", "slot", "status")
    has_quarantine = _has_table(conn, "schedule_windows_quarantined_slots")
    active_query = (
        "SELECT task,slot,status,detail FROM schedule_slots "
        "WHERE task IN (SELECT value FROM json_each(?)) AND status IN (?,?,?,?,?)"
    )
    if has_quarantine:
        active_query += (
            " AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q"
            " WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)"
        )
    active_query += " ORDER BY task,slot"
    result: list[dict[str, Any]] = []
    for task, slot, status, detail in conn.execute(
        active_query, (_names_json(names), *ACTIVE_SLOT_STATUSES)
    ):
        if _skip_ended_unknown(owner_proven_dead, task, slot, status, detail):
            continue
        if registration and _skip_released_prior_slot(task, slot, status, detail, business_day):
            continue
        result.append(dict(zip(columns, (task, slot, status), strict=True)))
    if not registration:
        return result
    result.extend(requests(conn))
    # 收据漏键时补查包装器阶段和 PID；原生历史 submitted 仍以独立 Windows 请求为准。
    claimed_query = (
        "SELECT task,slot,status,detail FROM schedule_slots WHERE (status='claimed' OR "
        "(? AND (status IN ('preparing','running') OR "
        "(status='unknown' AND json_type(CASE WHEN json_valid(detail) THEN detail "
        "ELSE '{}' END, '$.runner_pid')='integer'))))"
    )
    if has_quarantine:
        claimed_query += (
            " AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q"
            " WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)"
        )
    for task, slot, status, detail in conn.execute(claimed_query, (guard_missing_wrappers,)):
        if task in names:
            continue
        if _skip_ended_unknown(owner_proven_dead, task, slot, status, detail):
            continue
        if _skip_released_prior_slot(task, slot, status, detail, business_day):
            continue
        result.append(dict(zip(columns, (task, slot, status), strict=True)))
    return result
