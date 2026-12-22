"""宿主电源与休眠感知（R10-C-1，2026-09-22 第十轮复核）。

危害
----
客户机（笔记本/办公 PC）在交易时段进入睡眠/休眠后醒来，平台此前对「睡了多久」
零感知（全仓 ``SetThreadExecutionState`` / ``powercfg`` 零命中，仅 asyncio.sleep）。
连带后果：条件单 ``TIME_AT`` 迟到静默触发（``conditional_time_triggers`` 只判
``now >= trigger``）、行情断流窗口无追平（重连只丢回放不补缺口）、调度批任务
错过即跳下一次（``backtest_scheduler`` 无 misfire 补跑）。

两个能力
--------
1. :func:`prevent_system_sleep` —— Windows ``SetThreadExecutionState(
   ES_CONTINUOUS | ES_SYSTEM_REQUIRED)``：阻止系统**空闲睡眠**（显示器仍可正常
   关闭）。引擎启动时调用一次，进程存活期间持续有效；``MT_PREVENT_SYSTEM_SLEEP=0``
   显式关闭（现场排障用）。
2. :class:`SleepWakeDetector` —— ``wall``（``time.time``，休眠期间继续走）与
   **无偏单调钟**（休眠期间不走）的增量差即休眠时长。正常轮询两钟同步推进，
   差≈0；系统睡过一觉后 wall 增量远大于无偏钟增量 ⇒ 判定「刚睡醒」并返回
   估计休眠秒数。

   无偏钟的取法（24h 审计清偿 F-D-01，2026-09-22 —— 修前前提写反了）：
   Windows 上 ``time.monotonic``（GetTickCount64/QPC，依 Python 版本）**计入
   休眠时长**，拿它做差恒≈0、检测永不触发；正确来源是
   ``QueryUnbiasedInterruptTime``（不含 sleep/hibernate，Win7+）。POSIX 上
   ``time.monotonic``（CLOCK_MONOTONIC）本就不含 suspend，即无偏形态。

非 Windows 平台上 :func:`prevent_system_sleep` 为 no-op 且返回 False，
:class:`SleepWakeDetector` 仍可用（供跨平台测试与未来扩展）。

第三个能力（R11 ⚖C-8，2026-09-24 裁决）
---------------------------------------
:func:`pending_reboot_status` —— **只读**探测 Windows 待重启标记
（``PendingFileRenameOperations`` / Windows Update ``RebootRequired`` /
CBS ``RebootPending``）。OS 强制重启与睡眠同级风险：待重启期间系统可能在
未预期时重启，中断行情推送与策略。检测是纯只读、零风险；**非 Windows 或
注册表读取失败一律归为「未知」，不猜、不报**（不得误报成「需要重启」）。
"""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from typing import Any, cast


def _is_windows_platform() -> bool:
    """是否为 Windows（抽 helper，避免 mypy 对 ``sys.platform`` 字面量收窄）。"""

    return sys.platform == "win32"


from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

#: ``SetThreadExecutionState`` 标志（winbase.h）。
_ES_CONTINUOUS = 0x80000000
_ES_SYSTEM_REQUIRED = 0x00000001
_ES_AWAYMODE_REQUIRED = 0x00000040

#: 默认判定阈值：wall 与无偏单调钟增量差超过该秒数即视为系统睡过一觉。
DEFAULT_WAKE_THRESHOLD_SEC = 120.0


def _unbiased_monotonic_sec() -> float | Unknown:
    """无偏单调秒（休眠期间不走）；**能力不可得**返回 ``Unknown``。

    - Windows：``QueryUnbiasedInterruptTime``（100ns 单位，不含 sleep/hibernate，
      Win7+）。注意**不能**用 ``time.monotonic`` —— 它在 Windows 上基于
      GetTickCount64/QPC，**计入**休眠（F-D-01 修前前提即写反在此）。
    - POSIX：``time.monotonic``（CLOCK_MONOTONIC）不含 suspend，即无偏形态。

    exec-20260926 三态收敛：旧实现把「探测不可用」折叠成 ``None``（确定空），
    调用方 ``x is None`` 才降级；迁 ``Unknown`` 后由 ``is_unknown`` 显式分派，
    「能力未知」不再可能被当成「读值为空」继续传播（本模块正是主动降级语义，
    故 ``Unknown`` 与 ``None`` 走同一禁用分支 —— 行为不变）。
    """
    if sys.platform == "win32":
        try:
            import ctypes

            unbiased = ctypes.c_ulonglong()
            if not ctypes.windll.kernel32.QueryUnbiasedInterruptTime(ctypes.byref(unbiased)):
                return Unknown("QueryUnbiasedInterruptTime unavailable")
            return float(unbiased.value) / 1e7
        except Exception:
            return Unknown("unbiased clock probe failed")
    return time.monotonic()


def sleep_prevention_enabled() -> bool:
    """是否启用防睡眠（默认启用；``MT_PREVENT_SYSTEM_SLEEP=0`` 关闭）。"""
    raw = env_str_raw("MT_PREVENT_SYSTEM_SLEEP", "1").strip()
    return raw != "0"


def prevent_system_sleep() -> bool:
    """阻止系统空闲睡眠（Windows）。返回是否真正施加了约束。

    - 非 Windows：no-op，返回 ``False``（平台由系统策略负责）。
    - ``MT_PREVENT_SYSTEM_SLEEP=0``：不施加，返回 ``False``（显式关闭）。
    - 调用失败（极少见，如受限会话）：记 warning，返回 ``False``，**不抛**——
      电源约束是增强项，失败不得阻断引擎启动。
    """
    if not _is_windows_platform():
        return False
    if not sleep_prevention_enabled():
        logger.info("系统睡眠预防已由 MT_PREVENT_SYSTEM_SLEEP=0 显式关闭")
        return False
    try:
        import ctypes

        windll = cast(Any, ctypes).windll
        prev = windll.kernel32.SetThreadExecutionState(_ES_CONTINUOUS | _ES_SYSTEM_REQUIRED)
        # 24h 审计清偿（2026-09-22，F-D-02）：返回值语义 —— 成功返回「先前的线程
        # 执行状态」，**首次调用无先前状态返回 0**；失败也返回 NULL(0)，两者按
        # API 设计不可区分（知名歧义）。把 0 当失败会误报「施加失败」。按成功
        # 处理：约束已生效；真失败（受限会话）由 except 分支兜底。
        logger.info("已阻止系统空闲睡眠（ES_CONTINUOUS | ES_SYSTEM_REQUIRED，prev=%s）", prev)
        return True
    except Exception as e:
        logger.warning("系统睡眠预防调用异常（不阻断启动）: %s", e)
        return False


def allow_system_sleep() -> bool:
    """解除防睡眠约束（``ES_CONTINUOUS`` 单独施加即恢复默认电源行为）。"""
    if not _is_windows_platform():
        return False
    try:
        import ctypes

        windll = cast(Any, ctypes).windll
        windll.kernel32.SetThreadExecutionState(_ES_CONTINUOUS)
        return True
    except Exception:
        return False


class SleepWakeDetector:
    """以 wall/无偏单调钟增量差检测「系统刚睡醒」（R10-C-1；F-D-01 清偿 2026-09-22）。

    无偏钟 = ``_unbiased_monotonic_sec()``（Windows ``QueryUnbiasedInterruptTime``
    / POSIX ``time.monotonic``）—— 休眠期间不走；wall（``time.time``）休眠期间
    继续走，两者增量差即休眠时长。

    用法（周期任务内每轮调用一次 ``poll()``）::

        det = SleepWakeDetector()
        slept = det.poll()
        if slept is not None:
            ...  # 系统曾休眠 slept 秒：告警 + 让上层做全量追平

    参数
    ----
    threshold_sec : float
        wall 与无偏钟增量差的判定阈值（秒）。小于等于 0 表示关闭检测
        （``poll()`` 恒返回 ``None``）。
    wall_clock / sleepless_clock : callable
        测试注入用时钟源（缺省取 ``clock.wall_sec`` / ``_unbiased_monotonic_sec``）。
        无偏钟在 Windows 上不可用时检测自动禁用（构造时 WARNING 一次）。
    """

    def __init__(
        self,
        threshold_sec: float = DEFAULT_WAKE_THRESHOLD_SEC,
        *,
        wall_clock: Callable[[], float] | None = None,
        sleepless_clock: Callable[[], float | Unknown] | None = None,
    ) -> None:
        self._threshold_sec = float(threshold_sec)
        self._wall_clock = wall_clock or clock.wall_sec
        self._sleepless_clock = sleepless_clock or _unbiased_monotonic_sec
        probe = self._sleepless_clock()
        if probe is None or is_unknown(probe):
            logger.warning(
                "SleepWakeDetector: 本平台无偏单调钟不可用，休眠检测禁用（防睡眠约束不受影响）"
            )
            self._disabled = True
            # 用独立变量承载「禁用 ⇒ 基线为 None」，避免给 probe 赋 None 后
            # 与 ``self._last_sleepless: float | None`` 的窄类型冲突。
            sleepless_baseline: float | None = None
        else:
            self._disabled = False
            sleepless_baseline = probe
        self._last_wall = self._wall_clock()
        self._last_sleepless: float | None = sleepless_baseline

    @property
    def threshold_sec(self) -> float:
        return self._threshold_sec

    def reset(
        self,
        *,
        now_wall: float | None = None,
        now_mono: float | None = None,
    ) -> None:
        """重置基准（用于测试或手动吞掉一次已知跳变）。

        ``now_mono`` 参数名保留（历史签名），语义为「无偏单调钟读数」。
        """
        self._last_wall = self._wall_clock() if now_wall is None else float(now_wall)
        if now_mono is not None:
            self._last_sleepless = float(now_mono)
        elif not self._disabled:
            probe = self._sleepless_clock()
            if is_unknown(probe):
                # 能力中途变为不可知 → 与「不可用」同处置：禁用检测（不折叠成数字）
                self._disabled = True
                self._last_sleepless = None
            else:
                self._last_sleepless = probe

    def poll(
        self,
        *,
        now_wall: float | None = None,
        now_mono: float | None = None,
    ) -> float | None:
        """采样一次；检测到系统睡醒则返回估计休眠秒数，否则 ``None``。

        估计值 = ``wall 增量 - 无偏钟增量``（>0 的部分即休眠时长）。
        每次调用都会推进基准，因此同一段休眠只会被判定一次。
        ``now_wall``/``now_mono`` 注入形态供测试与既有调用方使用（见 ``reset``）。
        """
        wall = self._wall_clock() if now_wall is None else float(now_wall)
        sleepless: float | Unknown
        if now_mono is not None:
            sleepless = float(now_mono)
        elif self._disabled:
            # 无偏钟不可用且调用方未注入 ⇒ 检测禁用（推进 wall 基准后恒 None）。
            self._last_wall = wall
            return None
        else:
            sleepless = self._sleepless_clock()
            if sleepless is None or is_unknown(sleepless):
                self._disabled = True
                self._last_wall = wall
                return None
        wall_delta = wall - self._last_wall
        prev_sleepless = self._last_sleepless
        if prev_sleepless is None:
            prev_sleepless = sleepless
        sleepless_delta = sleepless - prev_sleepless
        self._last_wall = wall
        self._last_sleepless = sleepless
        if self._threshold_sec <= 0:
            return None
        slept = wall_delta - sleepless_delta
        if slept > self._threshold_sec:
            return slept
        return None


# ── R11 ⚖C-8：Windows 待重启只读检测（2026-09-24 用户裁决「横幅」）────────────────
#
# 判据（裁决原文点名）：检测注册表 PendingFileRenameOperations / WU 相关键。
# 只读、零风险；命中任一信号即视为「安装/更新挂起的系统改动要重启才生效」。
# **非 Windows 或读取失败一律归「未知」** —— 不得把「读不到」误报成「需要重启」。

#: 待重启三态取值（前端据此决定是否显示横幅）。
REBOOT_STATE_REQUIRED = "required"
REBOOT_STATE_NOT_REQUIRED = "not_required"
REBOOT_STATE_UNKNOWN = "unknown"

#: 会话管理器键 —— 挂起文件重命名（安装器/更新器通用信号）所在位置。
_REG_SESSION_MANAGER = r"SYSTEM\CurrentControlSet\Control\Session Manager"
#: Windows Update 自动更新待重启标记键。
_REG_WU_REBOOT_REQUIRED = (
    r"SOFTWARE\Microsoft\Windows\CurrentVersion\WindowsUpdate\Auto Update\RebootRequired"
)
#: 组件服务（CBS）待重启标记键（MSU/组件安装挂起）。
_REG_CBS_REBOOT_PENDING = (
    r"SOFTWARE\Microsoft\Windows\CurrentVersion\Component Based Servicing\RebootPending"
)


def _winreg() -> Any:
    """加载 Windows 注册表模块（延迟导入；调用方须自行判平台）。

    ``pyproject.toml`` 钉死 ``platform = "linux"``（与生产对齐，见该文件注释）⇒ mypy
    看不到 Windows-only 的 ``winreg`` stub，直接 ``winreg.OpenKey`` 会误报
    ``attr-defined``。统一经 ``Any`` 出口取值，运行时语义与直接 import 完全一致。
    """
    import winreg

    return winreg


def _reg_subkey_exists(root: int, subkey: str) -> bool:
    """只读判断注册表子键是否存在（不存在 ⇒ False；无法读取则异常上抛）。"""
    winreg = _winreg()

    try:
        with winreg.OpenKey(root, subkey, 0, winreg.KEY_READ):
            return True
    except FileNotFoundError:
        return False


_REBOOT_REASON_TEXT = {
    "pending_file_rename": "存在本产品挂起的文件重命名操作（本终端安装/更新未完成）",
    "windows_update": "Windows Update 已标记待重启",
    "component_servicing": "系统组件服务（CBS）已标记待重启",
}

#: 判定 `PendingFileRenameOperations` 条目是否属于**本产品**的路径标记（大小写不敏感）。
#:
#: 现场动因（2026-12-02 1.0.78 安装验收）：该注册表值是**全机共享**的，第三方安装/更新
#: 留下的 178 条记录会让本产品健康位永久 `host.reboot=required`，安装后验收
#: （`verify_installed_terminal.ps1` 的 `api_health`）因此被判 FAIL，UI 也常年挂横幅。
#: 故本产品只对**自己的**挂起重命名判「需重启」；第三方条目降为 detail 计数，
#: 不再拉高本机健康位（它们是否重启由系统/其他软件自己决定，与本终端无关）。
_PRODUCT_RENAME_MARKERS: tuple[str, ...] = (
    "极智AI量化交易终端",
    "迅投 MiniQMT 量化交易终端",  # ≤1.0.75 历史产品名
    "xtquant-trader-desktop",
    "jizhi-ai-quant-public",
    "python313.zip",
    "hx-terminal",
    "mynautilustrader",
)


def _pending_rename_scope(value: object) -> tuple[bool, int]:
    """把 ``PendingFileRenameOperations`` 原始值分类为 ``(本产品是否命中, 第三方条目数)``。

    该值是 MULTI_SZ：每个待处理操作占两项（源路径 + 目标路径，空目标表示删除）。
    这里只做**匹配与计数**，不解释何者会被删/改名；不可读形态按「与本产品无关」处理，
    避免把结构异常误报成「本产品需重启」。
    """
    if not value:
        return False, 0
    items = value if isinstance(value, (list, tuple)) else [value]
    ours = False
    foreign = 0
    for raw in items:
        text = str(raw or "").strip()
        if not text:
            continue
        lowered = text.lower()
        if any(marker.lower() in lowered for marker in _PRODUCT_RENAME_MARKERS):
            ours = True
        else:
            foreign += 1
    return ours, foreign


def _probe_reboot_signals() -> tuple[list[str], int]:
    """只读探测待重启标记，返回 ``(命中信号描述列表, 第三方挂起重命名条目数)``。

    仅 Windows 可调用；**任何读取异常（权限/键损坏）原样上抛**，由调用方归为
    「未知」—— 绝不把读失败当作「需要重启」或「不需要重启」。
    """
    winreg = _winreg()

    hits: list[str] = []
    foreign_renames = 0
    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, _REG_SESSION_MANAGER, 0, winreg.KEY_READ) as key:
        try:
            value, _ = winreg.QueryValueEx(key, "PendingFileRenameOperations")
        except FileNotFoundError:
            value = None
    ours, foreign_renames = _pending_rename_scope(value)
    if ours:
        hits.append(_REBOOT_REASON_TEXT["pending_file_rename"])

    if _reg_subkey_exists(winreg.HKEY_LOCAL_MACHINE, _REG_WU_REBOOT_REQUIRED):
        hits.append(_REBOOT_REASON_TEXT["windows_update"])
    if _reg_subkey_exists(winreg.HKEY_LOCAL_MACHINE, _REG_CBS_REBOOT_PENDING):
        hits.append(_REBOOT_REASON_TEXT["component_servicing"])
    return hits, foreign_renames


def _current_boot_id() -> str | None:
    """读宿主开机纪元。能力缺失时保持未知，不凭当前时间猜测。"""
    try:
        import psutil

        boot_id: str | None = str(int(psutil.boot_time()))
    except (ImportError, OSError, ValueError):
        logger.debug("未能取得宿主开机时刻", exc_info=True)
        boot_id = None
    return boot_id


def pending_reboot_status() -> dict[str, Any]:
    """只读检测宿主是否处于「待重启」状态（R11 ⚖C-8）。

    返回三态字典 ``{"state", "reasons", "detail"}``：

    - ``required``：命中至少一个待重启信号（挂起的系统改动需重启才生效）；
    - ``not_required``：全部信号源可读且均未命中；
    - ``unknown``：**非 Windows** 或**注册表读取失败** —— 不猜、不报，前端据此
      显示「未知」而非「需要重启」（本条最易错处）。

    本函数只读、零副作用，不写任何注册表值。
    """
    if not _is_windows_platform():
        return {
            "state": REBOOT_STATE_UNKNOWN,
            "reasons": [],
            "detail": "非 Windows 平台，不检测待重启标记",
        }
    try:
        hits, foreign_renames = _probe_reboot_signals()
    except Exception as e:  # 权限受限/键损坏等 → 如实归「未知」，不误报
        logger.warning("待重启检测读注册表失败，归为未知（不误报）: %r", e)
        return {
            "state": REBOOT_STATE_UNKNOWN,
            "reasons": [],
            "detail": f"注册表读取失败：{type(e).__name__}",
        }
    codes = [code for code, text in _REBOOT_REASON_TEXT.items() if text in hits]
    detail: str | None = None
    if not hits and foreign_renames:
        # 第三方挂起重命名不抬高本机健康位，但必须可观测（避免「为什么系统提示要重启、
        # 终端却说不需要」无从解释）。
        detail = (
            f"存在 {foreign_renames} 条与本产品无关的挂起重命名（第三方安装/更新），"
            "不影响本终端，是否重启由该系统软件决定"
        )
    return {
        "state": REBOOT_STATE_REQUIRED if hits else REBOOT_STATE_NOT_REQUIRED,
        "reasons": hits,
        "detail": detail,
        "reason_codes": codes,
        "foreign_pending_renames": foreign_renames,
        "boot_id": _current_boot_id(),
    }


def pending_reboot_required() -> bool | None:
    """待重启的三态布尔：``True`` 需重启 / ``False`` 不需要 / ``None`` 未知。"""
    state = pending_reboot_status()["state"]
    if state == REBOOT_STATE_REQUIRED:
        return True
    if state == REBOOT_STATE_NOT_REQUIRED:
        return False
    return None
