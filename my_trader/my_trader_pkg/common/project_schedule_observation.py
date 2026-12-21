"""派发器对槽位的本进程观测（冰川池审计 A-12 / A-03 步骤 2）；只供诊断，绝不参与放行。

自 ``project_schedule_readiness.ReadinessThrottle`` 外置（宿主已贴 ``python_large_files``
1000 行阈值），``ReadinessThrottle`` 继承本类，既有 ``throttle.note_lock_wait`` /
``note_dispatch_round`` / ``last_observation`` 调用面不变。

三种观测互相区分（A-12）：输入核验在途（起点）、注册/提交锁不可得（最后一次）、派发器
宿主缺席（本进程首轮晚于启动点）。核验在途只说明「未出结论」，任何时候都不代表就绪。
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from my_trader_pkg.common.project_schedule import SlotWindow

_LOG = logging.getLogger(__name__)
_HOST_LATE_TOL_S = 5.0  # 首轮晚于启动点超过该秒数才记「宿主缺席」
IN_FLIGHT_PREFIX = "输入核验在途（已耗时 "
#: 在途耗时按该粒度向下取整（A-03 步骤 2）：满一整分钟才落 waiting 行、跨整分钟才改写，
#: 派发器每秒一拍也不会每拍抢注册/提交锁写诊断行（9 分钟在途只写 9 次）；
#: 窄窗（≤60 秒）槽的在途仍由 missed 明细里的派发器观测（A-12）说明。
IN_FLIGHT_REPORT_S = 60


class SlotObservations:
    """（任务，槽）级观测；跨业务日自动丢弃在途起点。"""

    def __init__(self) -> None:
        self._unsettled_since: dict[tuple[str, str], datetime] = {}
        self._last_checked: dict[tuple[str, str], datetime] = {}
        self._lock_wait: tuple[datetime, str] | None = None
        self._first_seen: datetime | None = None

    def note_lock_wait(self, at: datetime, reason: str) -> None:
        self._lock_wait = (at, reason)

    def note_dispatch_round(self, at: datetime) -> None:  # 首轮只从进入正常派发的一轮起算
        if self._first_seen is None:
            self._first_seen = at

    def note_check(self, task_slot: tuple[str, str], at: datetime, *, in_flight: bool) -> None:
        """记录一次核验查询：真在读则保留最早起点，出结论或未提交即清除。"""
        if in_flight:
            self._unsettled_since.setdefault(task_slot, at)
            self._last_checked[task_slot] = at
        else:
            self._unsettled_since.pop(task_slot, None)
            self._last_checked.pop(task_slot, None)

    def prune_observations(self, at: datetime) -> None:
        for task_slot, since in list(self._unsettled_since.items()):
            if since.date() != at.date():
                del self._unsettled_since[task_slot]
                self._last_checked.pop(task_slot, None)

    def in_flight_waiting(self, task: str, slot: str) -> str | None:
        """A-03 步骤 2：该槽核验在途满 ``IN_FLIGHT_REPORT_S`` 时的 waiting 明细，否则 None。

        耗时按本槽最近一次核验查询时刻计（不另取时钟）；容量不足未提交不算在途。

        按 R4 建议裁决（已由用户采纳）：截止前核验在途要落 waiting 行，missed 明细才可诊断；
        明细只陈述「在途」与已耗时，不陈述任何就绪结论。
        """
        since = self._unsettled_since.get((task, slot))
        at = self._last_checked.get((task, slot))
        if since is None or at is None:
            return None
        waited = int((at - since).total_seconds())  # 同一调用方时钟，时区口径一致
        waited -= waited % IN_FLIGHT_REPORT_S
        return f"{IN_FLIGHT_PREFIX}{waited} 秒）" if waited >= IN_FLIGHT_REPORT_S else None

    def last_observation(self, task: str, window: SlotWindow) -> str | None:
        """本进程对该槽的最后观测；在途核验只说明未出结论，绝不代表就绪。"""
        try:
            seen: list[str] = []
            since = self._unsettled_since.get((task, window.slot))
            if since is not None:
                waited = max(int((window.deadline - since).total_seconds()), 0)
                seen.append(f"输入核验在途未出结论（自 {since:%H:%M:%S} 起，至截止 {waited} 秒）")
            if self._lock_wait is not None and self._lock_wait[0] >= window.scheduled:
                at, reason = self._lock_wait
                seen.append(f"注册/提交锁不可得（最后 {at:%H:%M:%S}: {reason[:120]}）")
            first = self._first_seen
            if first is not None and (first - window.scheduled).total_seconds() > _HOST_LATE_TOL_S:
                late = "晚于启动截止" if first >= window.deadline else "晚于启动点"
                seen.append(f"派发器宿主缺席（本进程首轮 {first:%H:%M:%S}，{late}）")
        except (TypeError, ValueError) as exc:  # 时区混用等：明说观测未知，missed 照常入账
            _LOG.warning("槽位观测拼装失败，按观测未知入账: %s %s", task, window.slot)
            return f"观测未知（拼装失败: {type(exc).__name__}）"
        return "；".join(seen) or None


def observed_detail(existing: tuple[str, str] | None) -> str | None:
    """槽位行上一次观测的明细（恢复记录 JSON 取 ``dispatch_observation``）；无行返回 None。"""
    if existing is None:
        return None
    detail = existing[1]
    if detail.startswith("{"):
        try:
            detail = str((json.loads(detail).get("dispatch_observation") or {}).get("detail", ""))
        except (ValueError, AttributeError):  # 不可解析的历史交给原状态机 fail-closed，不覆盖
            _LOG.debug("槽位恢复记录不可解析，保留原明细不写在途", exc_info=True)
            detail = "恢复记录不可解析"
    return detail


def keeps_prior_conclusion(existing: tuple[str, str] | None) -> bool:
    """该槽已有本轮之前的核验结论（waiting/blocked 业务原因）时不以在途覆盖。

    重验在途期间保留上次业务原因，missed 明细才能同时看到「上次为何未就绪」与派发器
    观测里的「核验在途」；恢复记录（JSON）的上次观测在 ``dispatch_observation``。
    """
    detail = observed_detail(existing)
    return bool(detail) and not str(detail).startswith(IN_FLIGHT_PREFIX)
