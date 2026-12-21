"""按清单恢复启用物理计划任务：判据与执行的唯一入口（只允许启用方向）。

设计出处：``docs/计划任务一览与派发器管理页面_SPEC_20261126.md`` §6.2「按清单恢复启用」。

适用面只有一种情形：清单与登记收据都要求启用，而物理任务被禁用（常见于
``LEAF_TEMPORARILY_DISABLED_OVERDUE``，重注册修不好，只能按物理名启用）。本模块
**不提供禁用**：执行函数只调用 ``schtasks /change /enable``。启用物理任务在安装态可能
需要管理员权限，权限不足时如实返回 ``access_denied``，调用方只给命令文本，不自行提权。
物理态判据复用 ``windows_task_state``，不另写第二份。
"""

from __future__ import annotations

import logging
import re
import subprocess
import sys
from collections.abc import Mapping
from typing import Any, Literal

from my_trader_pkg.common.windows_task_state import (
    SCHTASKS_QUERY_TIMEOUT_S,
    decode_schtasks_output,
)

_LOG = logging.getLogger(__name__)

EnableOutcome = Literal["enabled_ok", "access_denied", "failed", "platform_unsupported"]

#: 逻辑名与物理名（含 ``mynautilustrader-f03-<sha>`` 轮换名）只含这些字符；
#: 含其它字符的名字不交给 schtasks。
_SAFE_TASK_NAME = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")
_ACCESS_DENIED_MARKERS = ("access is denied", "拒绝访问", "access denied")

REFUSE_NOT_MANAGED = "task_not_expected_enabled"
REFUSE_NOT_DISABLED = "physical_not_disabled"


def restore_refusal(
    spec: Mapping[str, Any], receipt: Mapping[str, Any], task: str, physical: str
) -> str | None:
    """能否「按清单恢复启用」；不能则返回稳定的拒绝码，能则返回 ``None``。

    要求同时成立：清单 ``enabled`` 不为假、收据 ``tasks`` 含该任务且 ``disabled_tasks``
    不含，且物理态恰为 ``disabled``。任何其它物理态（含 ``unknown``）一律拒绝，
    方向因此只会是启用。
    """
    if not spec.get("enabled", True):
        return REFUSE_NOT_MANAGED
    if task in receipt.get("disabled_tasks", ()) or task not in receipt.get("tasks", ()):
        return REFUSE_NOT_MANAGED
    if physical != "disabled":
        return REFUSE_NOT_DISABLED
    return None


def enable_command_text(physical_name: str) -> str:
    """提权终端里的等价命令文本（Web 不自行提权）。"""
    return f"Enable-ScheduledTask -TaskName '{physical_name}'"


def enable_windows_task(physical_name: str) -> EnableOutcome:
    """对物理任务执行启用；只启用，不做任何其它修改。"""
    if sys.platform != "win32":
        return "platform_unsupported"
    if not _SAFE_TASK_NAME.fullmatch(physical_name):
        _LOG.warning("物理任务名含非常规字符，拒绝启用: %r", physical_name)
        return "failed"
    try:
        result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，任务名已白名单校验
            ["schtasks", "/change", "/tn", physical_name, "/enable"],
            capture_output=True,
            check=False,
            timeout=SCHTASKS_QUERY_TIMEOUT_S,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired):
        _LOG.warning("启用物理计划任务失败: %s", physical_name, exc_info=True)
        return "failed"
    if result.returncode == 0:
        return "enabled_ok"
    try:
        text = decode_schtasks_output(result.stderr or result.stdout).lower()
    except Exception:
        text = ""
    if any(marker in text for marker in _ACCESS_DENIED_MARKERS):
        return "access_denied"
    _LOG.warning("启用物理计划任务 rc=%s: %s", result.returncode, physical_name)
    return "failed"
