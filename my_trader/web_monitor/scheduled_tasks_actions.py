"""计划任务页的 L1 幂等拉起：拉起派发器、立即巡检一次（SPEC §6.2、§6.3）。

两者都只拉起本就会定时运行的任务，Web 不自行提权、不改清单或收据：

- **拉起派发器**：与哨兵自愈共用 ``common.dispatcher_selfheal.guarded_start``（同一围栏、
  同一份每日 6 次 / 冷却 10 分钟计数，记账来源 ``web``）。前置条件为已注册且心跳停摆；
  人工暂停期间同样按心跳判据决定（2026-11-28 用户裁决，与哨兵自愈口径一致）：暂停只停
  新提交，心跳停更时拉起仍是恢复手段，登记不可读也不阻止拉起。
- **立即巡检一次**：``schtasks /run`` 哨兵任务本身（按收据映射到物理名），副作用与定时运行相同。

对外只给固定原因码；原始异常只进日志。
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common import dispatcher_selfheal
from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT
from my_trader_pkg.common.project_schedule_rpc import is_recovery_task_name, windows_task_name_key
from my_trader_pkg.common.unknown import is_unknown

logger = logging.getLogger(__name__)

SENTINEL_TASK = "mynautilustrader_task_sentinel"
SENTINEL_RUN_TIMEOUT_S = 30
_TASK_NAME = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")
_HOLD_READ_ERRORS = (OSError, ValueError, TypeError, RecursionError)


def _on_windows() -> bool:
    return os.name == "nt"


class ActionRefused(Exception):
    """动作被拒绝或失败；``code`` 是对外唯一可见的原因。"""

    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


def _receipt(root: Path) -> dict[str, Any] | None:
    """登记收据；缺失返回 ``None``（未注册），在盘但读不回/非对象抛 503（不可读）。"""
    missing = False
    value: Any = None
    try:
        value = json.loads((root / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
    except FileNotFoundError:
        # 缺失 = 确认未注册（与"登记不可读"分开，后者 503 不得被误报为未注册）。
        logger.debug("登记收据不存在: %s", root / REGISTRATION_RECEIPT)
        missing = True
    except (OSError, ValueError) as exc:
        raise ActionRefused(503, "registration_unreadable") from exc
    if missing:
        return None
    if not isinstance(value, dict):
        raise ActionRefused(503, "registration_unreadable")
    return value


def start_dispatcher(root: Path, now: datetime) -> dict[str, Any]:
    """按 §6.3 拉起派发器；不可拉起时抛 :class:`ActionRefused`。"""
    if _receipt(root) is None:
        raise ActionRefused(409, "dispatcher_unregistered")
    # 人工暂停期间不阻止拉起（2026-11-28 用户裁决）：暂停只停新提交，心跳停更时拉起仍是
    # 恢复手段；登记不可读也不阻止。是否拉起只看心跳与 guarded_start 的围栏。
    from my_trader_pkg.common.operator_hold import active_holds

    try:
        if active_holds(root, now).dispatcher is not None:
            logger.info("派发器处于人工暂停，仍按心跳判据决定是否拉起")
    except _HOLD_READ_ERRORS as exc:
        logger.debug("人工停用登记读取失败，按无登记继续判断拉起: %s", exc)
    age = dispatcher_selfheal.heartbeat_age_s(root, now)
    # 心跳年龄为 Unknown（在盘读不回）时不据此拒绝：拉起的真正闸门是 guarded_start 的
    # 控制器在跑/排队判据与围栏，不会因为读不到心跳而放过已在运行的控制器。
    if not is_unknown(age) and age is not None and age <= dispatcher_selfheal.HEARTBEAT_STALE_S:
        raise ActionRefused(409, "dispatcher_running")
    from my_trader_pkg.common.project_schedule import SubmissionUnavailable

    try:
        outcome = dispatcher_selfheal.guarded_start(
            root, now, source="web", legacy_file=dispatcher_selfheal.legacy_state_file(root)
        )
    except (OSError, SubmissionUnavailable) as exc:
        # 宿主仍在、提交锁被占、注册事务未完成或恢复副作用未排空：拉起解决不了问题。
        logger.warning("Web 拉起派发器被围栏拒绝: %s", exc)
        raise ActionRefused(409, "dispatcher_fenced") from exc
    if outcome.status == "daily_limit":
        raise ActionRefused(409, "selfheal_daily_limit")
    if outcome.status == "cooldown":
        raise ActionRefused(409, "selfheal_cooldown")
    if not outcome.started:
        raise ActionRefused(502, "dispatcher_start_failed")
    return {
        "started": True,
        "starts": outcome.starts,
        "limit": dispatcher_selfheal.DAILY_LIMIT,
        "last_start": outcome.last_start,
    }


def sentinel_physical_name(root: Path) -> str:
    """哨兵的物理任务名；隔离恢复后可能已轮换，按收据映射（F9）。

    只接受哨兵规范名本身或隔离恢复的轮换形态（与 ``WindowsRecoveryMemento.new_task_name`` 同源）；
    收据里被写成派发器名、其他业务任务名或任意字符串都按收据不可信拒绝，不去 ``/run`` 它。
    """
    receipt = _receipt(root) or {}
    names = receipt.get("windows_task_names")
    name = names.get(SENTINEL_TASK) if isinstance(names, dict) else None
    name = name if isinstance(name, str) and name else SENTINEL_TASK
    if not _TASK_NAME.match(name) or not (
        windows_task_name_key(name) == windows_task_name_key(SENTINEL_TASK)
        or is_recovery_task_name(name)
    ):
        raise ActionRefused(503, "registration_unreadable")
    return name


def run_sentinel(root: Path) -> dict[str, Any]:
    """``schtasks /run`` 哨兵任务一次；失败抛 :class:`ActionRefused`。"""
    if not _on_windows():
        raise ActionRefused(409, "platform_unsupported")
    name = sentinel_physical_name(root)
    try:
        completed = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，任务名已白名单
            ["schtasks", "/run", "/tn", name],
            capture_output=True,
            timeout=SENTINEL_RUN_TIMEOUT_S,
            check=False,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.warning("立即巡检拉起失败: %s", exc)
        raise ActionRefused(502, "sentinel_run_failed") from exc
    if completed.returncode != 0:
        logger.warning("schtasks /run 哨兵返回 %s", completed.returncode)
        raise ActionRefused(502, "sentinel_run_failed")
    return {"started": True, "task": name}
