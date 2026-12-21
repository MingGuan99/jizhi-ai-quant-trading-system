"""Windows 计划任务物理可用性的唯一判据。

以任务定义的 ``Settings.Enabled`` 为唯一启用依据，不解析本地化状态文本（中文
Windows 的「已禁用」与英文 ``Disabled`` 均可）。单任务查询（``schtasks /query /xml``）
与根目录批量枚举（一次 PowerShell）共用同一个 ``Enabled`` 字段解析器，保证两条路径
判据一致。除明确的任务不存在外，一切查询失败都返回 ``unknown``：调用方不得把
「不知道」当成禁用或缺失。

本模块只读：不调用 ``schtasks /run``、``/change``、``/create``、``/delete``。
"""

from __future__ import annotations

import json
import logging
import re
import subprocess
import sys
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Literal

from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key

_LOG = logging.getLogger(__name__)

TaskAvailability = Literal["enabled", "disabled", "missing", "unknown"]

# 只读查询只取任务 XML，正常是亚秒级；超时按「未知」处理。
SCHTASKS_QUERY_TIMEOUT_S = 15.0
# 根目录批量枚举的整体预算；超时则回退逐任务单查，单查也不可得才是 unknown。
TASK_ENUMERATION_TIMEOUT_S = 20.0
# 批量枚举失败后的逐任务补查并发上限：整批仍在一次轮询预算内完成。
FALLBACK_QUERY_WORKERS = 4
PLATFORM_UNSUPPORTED = "platform_unsupported"
PHYSICAL_QUERY_FAILED = "physical_query_failed"

_TASK_XML_ENABLED = re.compile(r"<Enabled>\s*(true|false)\s*</Enabled>", re.IGNORECASE)
#: schtasks 的「任务不存在」错误文本。只认明确缺席；其它查询失败一律 unknown。
_TASK_MISSING_MARKERS = ("cannot find", "does not exist", "找不到", "不存在")
#: 一次取回根目录全部任务的 ``Settings.Enabled``。输出固定包一层对象：空输出即失败，
#: 不会把「什么都没读到」误当成「根目录没有任何任务」。
_ENUMERATE_ROOT_TASKS = (
    "$ErrorActionPreference = 'Stop'; "
    "$tasks = @(Get-ScheduledTask -TaskPath '\\' | ForEach-Object { "
    "[PSCustomObject]@{ Name = [string]$_.TaskName; Enabled = [string]$_.Settings.Enabled } }); "
    "[PSCustomObject]@{ ok = $true; tasks = $tasks } | ConvertTo-Json -Compress -Depth 3"
)


def decode_schtasks_output(raw: bytes) -> str:
    """解码计划任务查询输出：带 BOM 的 XML 走 UTF-16，其余复用系统工具单源解码。"""
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            return raw.decode("utf-16")
        except UnicodeDecodeError:
            _LOG.debug("计划任务 XML 声明与 UTF-16 BOM 不符，退回通用解码", exc_info=True)
    try:
        from scripts.os_tool_output_codec import decode_os_output
    except ImportError:  # 发行树裁剪脚本包时只能保守解码；判不出 missing 即回落 unknown
        _LOG.debug("系统工具解码单源不可用，按 UTF-8 保守解码", exc_info=True)
        return raw.decode("utf-8", errors="replace")

    return decode_os_output(raw)


def availability_from_enabled(value: object) -> TaskAvailability:
    """``Settings.Enabled`` 字段 → 可用性；单任务与批量两条路径的唯一解析器。

    ``None`` 表示任务定义里没有这个字段，按 Windows 默认启用处理，不能凭缺失判禁用；
    ``true`` / ``false``（不分大小写）分别为启用 / 禁用；其余取值一律 ``unknown``。
    """
    if value is None:
        return "enabled"
    if isinstance(value, bool):
        return "enabled" if value else "disabled"
    if isinstance(value, str):
        text = value.strip().lower()
        if text == "true":
            return "enabled"
        if text == "false":
            return "disabled"
    return "unknown"


def windows_task_availability(name: str) -> TaskAvailability:
    """只读核对单个物理计划任务：返回 enabled / disabled / missing / unknown。

    以 ``schtasks /query /xml`` 的 ``<Settings><Enabled>`` 为唯一启用判据。除明确的
    任务不存在外，一切查询失败都返回 ``unknown``；调用方必须保持原有的 fail-closed
    路径，不得把未知当禁用而静默跳过。
    """
    try:
        result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，任务名来自登记收据
            ["schtasks", "/query", "/tn", name, "/xml"],
            capture_output=True,
            check=False,
            timeout=SCHTASKS_QUERY_TIMEOUT_S,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired):
        _LOG.warning("计划任务可用性查询失败，按未知处理: %s", name, exc_info=True)
        return "unknown"
    if result.returncode:
        try:
            error = decode_schtasks_output(result.stderr or result.stdout).lower()
        except Exception:
            error = ""
        if any(marker in error for marker in _TASK_MISSING_MARKERS):
            return "missing"
        _LOG.warning("计划任务可用性查询 rc=%s，按未知处理: %s", result.returncode, name)
        return "unknown"
    try:
        text = decode_schtasks_output(result.stdout)
    except Exception:
        _LOG.warning("计划任务 XML 解码失败，按未知处理: %s", name)
        return "unknown"
    match = _TASK_XML_ENABLED.search(text)
    return availability_from_enabled(None if match is None else match.group(1))


@dataclass(frozen=True)
class TaskAvailabilitySnapshot:
    """一次批量核对的结果；``reason`` 非空表示整批不可判。"""

    states: dict[str, TaskAvailability]
    reason: str | None = None

    def state(self, name: str) -> TaskAvailability:
        return self.states.get(name, "unknown")


def _parse_enumeration(text: str) -> dict[str, TaskAvailability]:
    """批量枚举输出 → 归一化任务名到可用性的映射；结构不符即抛错，由调用方按失败处理。"""
    parsed = json.loads(text)
    if not isinstance(parsed, dict) or parsed.get("ok") is not True:
        raise ValueError("批量枚举输出缺少完成标记")
    items = parsed.get("tasks")
    # 单元素数组经 ConvertTo-Json 可能退化为对象；空数组可能退化为 null。
    if isinstance(items, dict):
        items = [items]
    elif items is None:
        items = []
    if not isinstance(items, list):
        raise ValueError("批量枚举输出结构无效")
    states: dict[str, TaskAvailability] = {}
    for item in items:
        name = item["Name"]
        if not isinstance(name, str) or not name:
            raise ValueError("批量枚举任务名无效")
        # PowerShell 侧已转成字符串；空串表示读不到 Settings，解析为 unknown。
        states[windows_task_name_key(name)] = availability_from_enabled(item["Enabled"])
    return states


def enumerate_root_task_states() -> dict[str, TaskAvailability] | None:
    """一次 PowerShell 取回根目录全部任务的可用性，键为归一化任务名；失败返回 ``None``。"""
    states: dict[str, TaskAvailability] | None = None
    try:
        result = subprocess.run(  # nosec B603 B607 —— powershell 固定系统命令，脚本为常量
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", _ENUMERATE_ROOT_TASKS],
            capture_output=True,
            check=False,
            timeout=TASK_ENUMERATION_TIMEOUT_S,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        if result.returncode:
            _LOG.warning("计划任务批量枚举 rc=%s，全部按未知处理", result.returncode)
        else:
            states = _parse_enumeration(decode_schtasks_output(result.stdout).strip())
    except (OSError, subprocess.TimeoutExpired):
        _LOG.warning("计划任务批量枚举失败，全部按未知处理", exc_info=True)
    except (KeyError, TypeError, ValueError):
        _LOG.warning("计划任务批量枚举输出不可解析，全部按未知处理", exc_info=True)
    return states


def _query_each(names: Iterable[str]) -> dict[str, TaskAvailability]:
    """逐任务并发补查可用性；单个任务仍不可判时保持 ``unknown``，绝不抛错。"""
    wanted = list(names)
    if not wanted:
        return {}
    states: dict[str, TaskAvailability] = {}
    workers = min(FALLBACK_QUERY_WORKERS, len(wanted))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="task-availability") as pool:
        futures = {name: pool.submit(windows_task_availability, name) for name in wanted}
        for name, future in futures.items():
            try:
                states[name] = future.result()
            except Exception:  # 单查异常只降级该任务，不污染整批
                _LOG.warning("计划任务可用性补查异常，按未知处理: %s", name, exc_info=True)
                states[name] = "unknown"
    return states


def windows_task_availability_snapshot(names: Iterable[str]) -> TaskAvailabilitySnapshot:
    """批量核对 ``names``（物理任务名）的可用性，结果以传入的原名为键。

    根目录任务取自一次批量枚举：枚举成功而名单里没有的任务才是 ``missing``。批量
    枚举超时或不可解析时**不再让整批不可判**：改为按任务并发回退 ``schtasks /query
    /xml`` 单查，把枚举失败原因留在 ``reason`` 供调用方留痕；只有单查也失败的任务
    才是 ``unknown``。带目录的任务名不在根目录枚举范围内，逐个走单任务查询。非
    Windows 宿主返回全部 ``unknown`` 与 ``platform_unsupported``，不抛错。

    调用方必须对 ``unknown`` fail-closed：它是「不可判」，既不是禁用，也不能当作
    正常而放行派发。
    """
    wanted = list(dict.fromkeys(names))
    if sys.platform != "win32":
        return TaskAvailabilitySnapshot(dict.fromkeys(wanted, "unknown"), PLATFORM_UNSUPPORTED)
    enumerated = enumerate_root_task_states()
    if enumerated is None:
        return TaskAvailabilitySnapshot(_query_each(wanted), PHYSICAL_QUERY_FAILED)
    root_keys = [key for name in wanted if "\\" not in (key := windows_task_name_key(name))]
    if root_keys and not any(key in enumerated for key in root_keys):
        # 一个都没枚举到：更像是非提权进程看不到提权注册的任务，而不是全部缺失。
        # 逐任务单查能判就判；仍不可得的保持未知，不能批量降成 missing。
        return TaskAvailabilitySnapshot(_query_each(wanted), PHYSICAL_QUERY_FAILED)
    states: dict[str, TaskAvailability] = {}
    for name in wanted:
        key = windows_task_name_key(name)
        if "\\" in key:
            states[name] = windows_task_availability(name)
        else:
            states[name] = enumerated.get(key, "missing")
    return TaskAvailabilitySnapshot(states)
