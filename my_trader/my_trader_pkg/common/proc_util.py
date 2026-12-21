#!/usr/bin/env python3
"""进程树清理单源 (AR-01③ / CI 与门禁体系 SPEC R10)。

历史: `_kill_tree` 在 daily_master_gate.py / run_gate_watched.py 各有一份,
超时参数 (60 vs 30)、POSIX 信号策略 (直杀 SIGKILL vs 先 SIGTERM 再 SIGKILL)、
taskkill 失败回退 (无 vs Popen.terminate) 各自漂移 —— 修一处坑不传导。
本模块为唯一权威实现, 消费方一律 import。

仅标准库, 跨 Windows + Linux (Windows 用 taskkill /T /F, POSIX 用 killpg;
POSIX-only API 一律 getattr 取, 避免 Windows mypy 报 attr-defined)。

**进程回收唯一权威源**（含内核级归属，2026-09-17 横向专项扩权）：
`kill_tree`（用户态树杀）+ `pid_alive`（判活）+ `create_kill_on_close_job` /
`assign_to_job`（Windows Job Object 内核级归属）+ `run_with_tree_timeout`
（超时即整树回收的 subprocess.run 等价物）。**禁止在别处另建并行实现**。

为什么需要 Job Object：`kill_tree` 走 `taskkill /PID <pid> /T /F`，靠父子链枚举；
Windows 无 reparent 语义 ⇒ **中间父进程一死，孙进程永久追不到**。且
`subprocess.run(timeout=)` 的 Windows 实现只 `TerminateProcess` **直接子进程**
（无树杀）。门禁最内层正是这种形态：uv venv 的 `Scripts\\python.exe` 是
**trampoline 跳板**（真身是它的子进程），超时只杀外壳 ⇒ 真 pytest 变孤儿，
再被自身的 `pytest-timeout`（Windows thread 法）以 `os._exit(1)` 硬退 ⇒
**fixture teardown 整段跳过** ⇒ 引擎子进程永不回收（2026-09-16 事故：单个
`run_hft_engine` 孤儿存活 13h33m / RSS 9.87 GB / 4 个 LISTEN 端口）。
`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的语义是「job 句柄一关（含宿主被
`TerminateProcess` 硬杀、崩溃、`os._exit`），内核立刻杀掉 job 内全部进程」——
**不依赖任何用户态清理代码被执行**，是 Windows 上唯一等价于 POSIX
process group 的机制。
"""

from __future__ import annotations

import logging
import os
import select
import subprocess
import threading
import time
from collections.abc import Callable, Collection, Iterable, Mapping
from enum import Enum
from typing import IO, Any, Protocol, TypedDict, Unpack, cast

from my_trader_pkg.common._proc_job_tracking import OwnedJobWitness
from my_trader_pkg.common._proc_pid_namespace import (
    OwnedNamespaceWitness,
    popen_in_namespace,
    open_host_pidfd,
)
from my_trader_pkg.common._proc_subreaper import popen_under_subreaper as popen_under_subreaper
from my_trader_pkg.common.unknown import Unknown, is_unknown

# 平台判定做模块级常量: 测试 monkeypatch 本名即可走 POSIX 分支,
# 不翻全局 os.name (翻它会拖垮同进程其他 fixture 的路径语义)
_IS_NT = os.name == "nt"


def current_process_id() -> int:
    """收据与进程查询共用 PID 域；Linux namespace 内仍登记 host PID。"""
    if os.name == "posix" and os.path.exists("/proc/self"):
        from my_trader_pkg.common._proc_pid_namespace import host_process_id

        return host_process_id()
    return os.getpid()


class PopenOptions(TypedDict, total=False):
    """Popen 关键字参数边界；保持文本/二进制与平台专属参数的真实类型。"""

    bufsize: int
    executable: str | bytes | os.PathLike[str] | os.PathLike[bytes] | None
    stdin: int | IO[Any] | None
    stdout: int | IO[Any] | None
    stderr: int | IO[Any] | None
    preexec_fn: Callable[[], object] | None
    close_fds: bool
    shell: bool
    cwd: str | bytes | os.PathLike[str] | os.PathLike[bytes] | None
    env: Mapping[str, str] | Mapping[bytes, bytes] | None
    universal_newlines: bool | None
    startupinfo: object | None
    creationflags: int
    restore_signals: bool
    start_new_session: bool
    pass_fds: Collection[int]
    encoding: str | None
    errors: str | None
    text: bool | None
    user: str | int | None
    group: str | int | None
    extra_groups: Iterable[str | int] | None
    umask: int
    pipesize: int
    process_group: int | None


class _OutputPipe(Protocol):
    """有界读取只依赖真实管道的文件描述符，不接受任意对象。"""

    def fileno(self) -> int: ...


class ProcessLiveness(Enum):
    """存活探测三态；未知不授予锁抢占或资源重建许可。"""

    ALIVE = "ALIVE"
    EXITED = "EXITED"
    UNKNOWN = "UNKNOWN"


def kill_tree(
    pid: int | None,
    *,
    timeout: int = 30,
    on_fail: Callable[[], None] | None = None,
    sig: str = "SIGKILL",
    process_group_id: int | None = None,
) -> None:
    """杀整棵子进程树。清理路径语义: **绝不抛**。

    - Windows: ``taskkill /PID <pid> /T /F`` (超时 `timeout` 秒), 失败时若给了
      `on_fail` 则兜底调一次 (如 ``Popen.terminate``)。
    - POSIX: ``os.killpg(os.getpgid(pid), sig)``; `sig` 默认 SIGKILL
      (daily_master_gate 语义), 优雅停可传 "SIGTERM" 由调用方自管等待窗口
      (run_gate_watched 语义: SIGTERM → 3s 轮询退出 → 再 SIGKILL)。
    - ``pid`` 为 None/非正数 = no-op (调用方 Popen 尚未起时防御)。
    - ``process_group_id`` 仅供 POSIX 已用 ``start_new_session=True`` 创建的
      自有组；leader 已退出时仍可回收其子孙。拒绝非正值及调用者所在组。
    """
    if pid is None or pid <= 0:
        return
    if _IS_NT:
        try:
            result = subprocess.run(  # nosec B607 —— taskkill 为 Windows 系统命令, pid 为整型
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                timeout=timeout,
                check=False,
            )
            if result.returncode != 0:
                logging.getLogger(__name__).warning(
                    "taskkill 未确认回收 pid=%s (exit=%s)，执行可用兜底", pid, result.returncode
                )
                _call_fail_hook(on_fail)
        except (OSError, subprocess.TimeoutExpired):
            _call_fail_hook(on_fail)
        return
    _killpg = getattr(os, "killpg", None)
    _getpgid = getattr(os, "getpgid", None)
    if not (_killpg and (_getpgid or process_group_id is not None)):
        _call_fail_hook(on_fail)
        return
    import signal as _sig

    # Windows 的 signal 模块没有 SIGKILL, 默认参数不能直接引用 (取值即炸):
    # 用 getattr 链回退, 保证跨平台本函数可导入可调用
    target = getattr(_sig, sig, None) or getattr(_sig, "SIGKILL", None) or _sig.SIGTERM
    try:
        if process_group_id is None:
            group_id = cast(Callable[[int], int], _getpgid)(pid)
        else:
            getpgrp = getattr(os, "getpgrp", None)
            if (
                type(process_group_id) is not int
                or process_group_id <= 0
                or getpgrp is None
                or process_group_id == getpgrp()
            ):
                _call_fail_hook(on_fail)
                return
            group_id = process_group_id
        _killpg(group_id, target)
    except ProcessLookupError:
        return  # 进程已消失 = 清理目标达成
    except Exception:  # 清理路径绝不抛
        _call_fail_hook(on_fail)


def _call_fail_hook(on_fail: Callable[[], None] | None) -> None:
    if on_fail is None:
        return
    try:
        on_fail()
    except Exception:
        logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
        pass  # nosec B110 —— 兜底钩子同样绝不抛 (清理路径语义)


def pid_liveness(pid: int) -> ProcessLiveness:
    """跨平台进程存活探测(纯查询, 无副作用)。Windows 判活唯一权威实现。

    Windows 上**禁止**用 ``os.kill(pid, 0)`` 判活: signal 0 即 CTRL_C_EVENT,
    落入 GenerateConsoleCtrlEvent 控制台事件分支 —— 对不在调用者控制台/进程组的
    **外来活进程**一律 OSError WinError 87(ERROR_INVALID_PARAMETER), 与「pid
    不存在」同错误码(2026-09-06 06:31 daily.lock 被穿根因, 2026-09-07 考古实证,
    CPython posixmodule 自 3.2 起无 sig==0 探测特判)。本实现对齐 #4714 已合先例
    (local_gate._pid_alive) 并补强: ctypes OpenProcess(SYNCHRONIZE) +
    WaitForSingleObject(0)==WAIT_TIMEOUT(258), 显式 argtypes/restype 防 64 位
    句柄截断。

    OpenProcess 打不开的错误分诊: 87=pid 不存在 → 死(可抢占); 其余(典型
    5=无权打开, 如异账户/SYSTEM 持有者) → **保守按活**不抢占, 时间判据(锁龄)
    仍是兜底 —— 一律按死会把「打不开的活持有者」误判可抢占, 同型事故复发。
    POSIX 分支保留 os.kill(pid, 0) 纯探测语义(kill(2) sig 0 是标准探测);
    PermissionError、其他探测异常均明确返回 UNKNOWN。只有不存在或已收到
    原句柄终止信号才返回 EXITED；pid_alive 将 UNKNOWN 保守按活处理。
    """
    if pid <= 0:
        return ProcessLiveness.EXITED
    if _IS_NT:
        try:
            import ctypes
            from ctypes import wintypes

            # windll/GetLastError 为 Windows-only 属性, 按 proc_util 惯例 getattr 取
            # (避免非 win32 平台桩下 mypy attr-defined; _IS_NT 已分流, None 分支防御)
            _windll = getattr(ctypes, "windll", None)
            _get_last_error = getattr(ctypes, "GetLastError", None)
            if _windll is None or _get_last_error is None:
                return ProcessLiveness.UNKNOWN
            SYNCHRONIZE = 0x00100000
            k32 = _windll.kernel32
            k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            k32.OpenProcess.restype = wintypes.HANDLE
            k32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
            k32.WaitForSingleObject.restype = wintypes.DWORD
            k32.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = k32.OpenProcess(SYNCHRONIZE, False, pid)
            if not handle:
                err = _get_last_error()
                return ProcessLiveness.EXITED if err == 87 else ProcessLiveness.UNKNOWN
            try:
                # WAIT_TIMEOUT(258)=仍在运行; WAIT_OBJECT_0(0)=已终止(句柄信号态)
                state = k32.WaitForSingleObject(handle, 0)
                if state == 0:
                    return ProcessLiveness.EXITED
                if state == 258:
                    return ProcessLiveness.ALIVE
                return ProcessLiveness.UNKNOWN
            finally:
                k32.CloseHandle(handle)
        except Exception:
            return ProcessLiveness.UNKNOWN
    try:
        if hasattr(os, "pidfd_open"):
            descriptor = open_host_pidfd(pid)
            try:
                ready = select.select([descriptor], [], [], 0)[0]
                return ProcessLiveness.EXITED if ready else ProcessLiveness.ALIVE
            finally:
                os.close(descriptor)
        os.kill(pid, 0)
    except ProcessLookupError:
        return ProcessLiveness.EXITED
    except PermissionError:
        return ProcessLiveness.UNKNOWN
    except OSError:
        return ProcessLiveness.UNKNOWN
    return ProcessLiveness.ALIVE


def pid_alive(pid: int) -> bool:
    """布尔存活谓词；无法确认已退出时保守按活，禁止据未知状态抢占。"""
    return pid_liveness(pid) is not ProcessLiveness.EXITED


# ── Windows Job Object：内核级归属（2026-09-17 横向专项轨 ①） ────────────────
#
# 语义复习（Win32）：
#   CreateJobObjectW(NULL, name)            → 建 job（name=None 则匿名）
#   SetInformationJobObject(job,
#       JobObjectExtendedLimitInformation,  → 设 LimitFlags
#       &JOBOBJECT_EXTENDED_LIMIT_INFORMATION, sizeof)
#   AssignProcessToJobObject(job, hproc)    → 把进程塞进 job
#   CloseHandle(job)                        → **触发 KILL_ON_JOB_CLOSE 杀全场**
#
# 关键点：`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000`。job 内任一进程再
# 生子进程，**子进程自动加入同一 job**（除非显式指定 CREATE_BREAKAWAY_FROM_JOB）
# ⇒ 无需逐层枚举父子链，天然覆盖 trampoline → 真身 → 孙 三层。
#
# POSIX 明确不提供 Job，返回 None；Windows 建立或归属失败必须抛异常，
# 不允许将未知归属折叠成可继续执行的用户态降级。

_JOBOBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
_JobObjectExtendedLimitInformation = 9  # JOBOBJECTINFOCLASS 枚举值
_PROCESS_SET_QUOTA = 0x0100
_PROCESS_TERMINATE = 0x0001

#: 最近一次 `create_kill_on_close_job` 的降级原因（None=未降级）。
#: 消费方：门禁收尾留痕 / 单测断言「Windows 上真的用上了 job 而非静默降级」。
job_degraded_reason: str | None = None


def _win_last_error(ctypes_mod: object) -> object:
    """取 Win32 last-error —— ``ctypes.GetLastError`` 是 **Windows-only** 属性。

    本仓 mypy 口径按 pyproject 钉在 ``platform=linux``（与生产对齐，两平台结果一致），
    直读该符号会 attr-defined 报红；POSIX 上该符号也确实不存在。
    故按本文件既有惯例 getattr 取，缺符号时回退占位串，仅供降级原因文案使用。
    """
    _get_last_error = getattr(ctypes_mod, "GetLastError", None)
    return _get_last_error() if _get_last_error is not None else "N/A"


def create_kill_on_close_job(name: str | None = None) -> object | None:
    """创建自有退出连坐 Job；POSIX 返回 None，Windows 失败抛 OSError。"""
    return _configure_owned_job(name)


def _configure_owned_job(
    name: str | None = None, *, _handoff_job: object | None = None
) -> object | None:
    """建退出连坐 Job，Windows 失败抛 OSError，POSIX 返回 None。

    返回的句柄必须由调用方持有到「本次作业真结束」为止 ——
    **句柄一关就杀全场**，这正是我们要的语义，但也意味着不要在作业中途 close。
    典型用法见 `run_with_tree_timeout`（finally 里 close，等价于进程退出）。

    POSIX 分支返回 None 是**正确行为**不是降级：POSIX 用
    `start_new_session=True` + `killpg`，process group 语义本就覆盖整树。
    """
    global job_degraded_reason
    if not _IS_NT:
        return None
    try:
        import ctypes
        from ctypes import wintypes

        # windll 同为 Windows-only 属性 —— 理由见 _win_last_error 的 docstring。
        _windll = getattr(ctypes, "windll", None)
        if _windll is None:
            raise OSError("ctypes.windll 不可用，无法建立 Windows Job")
        k32 = _windll.kernel32

        class _IO_COUNTERS(ctypes.Structure):  # 对齐 Win32 结构名
            _fields_ = [
                ("ReadOperationCount", ctypes.c_ulonglong),
                ("WriteOperationCount", ctypes.c_ulonglong),
                ("OtherOperationCount", ctypes.c_ulonglong),
                ("ReadTransferCount", ctypes.c_ulonglong),
                ("WriteTransferCount", ctypes.c_ulonglong),
                ("OtherTransferCount", ctypes.c_ulonglong),
            ]

        class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", wintypes.LARGE_INTEGER),
                ("PerJobUserTimeLimit", wintypes.LARGE_INTEGER),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.POINTER(ctypes.c_ulong)),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
                ("IoInfo", _IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        k32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
        k32.CreateJobObjectW.restype = wintypes.HANDLE
        k32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            wintypes.LPVOID,
            wintypes.DWORD,
        ]
        k32.SetInformationJobObject.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL

        job = _handoff_job if _handoff_job is not None else k32.CreateJobObjectW(None, name)
        if not job:
            raise OSError(f"CreateJobObject 失败 err={_win_last_error(ctypes)}")
        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = (
            _JOBOBJECT_LIMIT_KILL_ON_JOB_CLOSE if _handoff_job is None else 0
        )
        try:
            if not k32.SetInformationJobObject(
                job,
                _JobObjectExtendedLimitInformation,
                ctypes.byref(info),
                ctypes.sizeof(info),
            ):
                raise OSError(f"SetInformationJobObject 失败 err={_win_last_error(ctypes)}")
        except BaseException:
            if _handoff_job is None:
                k32.CloseHandle(job)
            raise
        job_degraded_reason = None
        return job
    except Exception as exc:
        job_degraded_reason = f"{type(exc).__name__}: {exc}"
        logging.getLogger(__name__).warning(
            "Windows Job 配置失败，拒绝继续: %s", job_degraded_reason
        )
        raise OSError(f"Windows Job 配置失败: {job_degraded_reason}") from exc


def release_job(job: object | None) -> None:
    """成功证据验证后解除本模块创建的 Job 退出连坐；失败保持原归属。"""
    if job is None or _configure_owned_job(_handoff_job=job) is None:
        raise RuntimeError("合法服务移交的 Job 解除失败")


def terminate_job(job: object | None) -> bool:
    """向自有 Job 请求终止；调用成功仍须查询活成员为零。"""
    if job is None or not _IS_NT:
        return False
    import ctypes
    from ctypes import wintypes

    windll = getattr(ctypes, "windll", None)
    if windll is None:
        return False
    k32 = windll.kernel32
    k32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    k32.TerminateJobObject.restype = wintypes.BOOL
    return bool(k32.TerminateJobObject(job, 1))


def assign_to_job(job: object | None, pid: int | None) -> bool:
    """把 pid 塞进 job（子进程会自动继承）。Windows 真实归属失败抛 OSError。

    `job` 为 None（POSIX 或降级）时返回 False —— 调用方据此决定是否还要
    额外做用户态 `kill_tree` 兜底（**POSIX 上不必，Windows 降级时必须**）。
    """
    if job is None or not _IS_NT or pid is None or pid <= 0:
        return False
    try:
        import ctypes
        from ctypes import wintypes

        # windll 为 Windows-only 属性 —— 理由见 _win_last_error 的 docstring。
        _windll = getattr(ctypes, "windll", None)
        if _windll is None:
            raise OSError("Windows Job 归属接口不可用")
        k32 = _windll.kernel32
        k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        k32.AssignProcessToJobObject.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]

        h = k32.OpenProcess(_PROCESS_SET_QUOTA | _PROCESS_TERMINATE, False, pid)
        if not h:
            raise OSError(f"Job 归属目标无法打开 err={_win_last_error(ctypes)}")
        try:
            if not k32.AssignProcessToJobObject(job, h):
                raise OSError(f"AssignProcessToJobObject 失败 err={_win_last_error(ctypes)}")
            return True
        finally:
            k32.CloseHandle(h)
    except Exception as exc:
        raise OSError(f"Windows Job 归属失败: {exc}") from exc


#: 已销毁句柄的哨兵。**必须**用它而不是 `None` 来标记「本对象持有的句柄已失效」
#: —— 见 `close_job` 的「双关句柄」注记（盲审 P0-1）。
_JOB_CLOSED = object()


def close_job(job: object | None, *, on_fail: Callable[[], None] | None = None) -> None:
    """关 job 句柄 ⇒ 触发 `KILL_ON_JOB_CLOSE` 杀光 job 内全部进程。绝不抛。

    ⚠️ 这是**终局动作**：调用后该 job 内所有进程（含日后可能逃逸的孙进程）
    立即被内核终止。作业正常结束前不要调。

    ⚠️⚠️ **幂等是硬要求，但不是靠调用方自觉**（2026-09-17 盲审 P0-1）：

    `CloseHandle` **不会**把 `job` 变量置空，而 Windows 句柄值**立即复用**。
    盲审实测：句柄 `876` 被 `CloseHandle` 释放后，紧接着 `CreateEventW` 拿到的
    就是 `876` —— 此时若有人对旧 `job` 再关一次，关掉的是**一个无辜的内核对象**，
    且只报 `ERROR_INVALID_HANDLE`（或更糟：成功关掉别人的对象）。
    `run_with_tree_timeout` 的超时分支会先关一次、`finally` 再关一次，两次之间有
    `kill_tree` + `communicate(timeout=10)` 一段**会分配句柄**的窗口 ⇒ 风险是实的。

    故本函数用**可变单元格 + 哨兵**把状态钉在调用方身上：
    传入列表 `[handle]` 时，成功关闭后原地写 `_JOB_CLOSED`，重复调用直接返回，
    从根上消灭「关两次」这个类别（而不是在某个调用点补一个 `job = None`）。
    传裸句柄（无人引用可变单元格）时退化为「尽力而为」，调用方自负幂等。
    """
    if job is None or not _IS_NT:
        return
    cell = job if isinstance(job, list) else None
    handle = cell[0] if cell is not None else job
    if handle is None or handle is _JOB_CLOSED:
        return  # 已关过（或本来就没有）
    if cell is None and not isinstance(handle, int):
        return  # 裸句柄而非常规 HANDLE 类型 → 不是有效句柄, 放过
    if cell is not None:
        cell[0] = _JOB_CLOSED  # 先置哨兵再 CloseHandle：即使 CloseHandle 抛也不重复关
    try:
        import ctypes
        from ctypes import wintypes

        # windll 为 Windows-only 属性 —— 理由见 _win_last_error 的 docstring。
        _windll = getattr(ctypes, "windll", None)
        if _windll is None:
            _call_fail_hook(on_fail)
            return
        k32 = _windll.kernel32
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        if not k32.CloseHandle(handle):
            _call_fail_hook(on_fail)
    except Exception:
        _call_fail_hook(on_fail)


def _job_active_processes(job: object) -> int | Unknown:
    """查询 Job 活成员数；失败保留 Unknown，不能当成空 Job 关闭。"""
    if not _IS_NT or job is None or job is _JOB_CLOSED:
        return Unknown("无有效 Windows Job，无法查询成员")
    try:
        from my_trader_pkg.common._proc_job_tracking import job_accounting

        return job_accounting(job)[1]
    except Exception as exc:
        logging.getLogger(__name__).debug("查询 Job 活成员失败", exc_info=True)
        return Unknown(f"查询 Job 活成员失败: {exc}")


def _resume_owned_primary_thread(proc: subprocess.Popen) -> None:
    """只恢复尚未运行的自有进程；线程身份或挂起计数不确定时拒绝放行。"""
    import ctypes
    from ctypes import wintypes

    class ThreadEntry(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ThreadID", wintypes.DWORD),
            ("th32OwnerProcessID", wintypes.DWORD),
            ("tpBasePri", wintypes.LONG),
            ("tpDeltaPri", wintypes.LONG),
            ("dwFlags", wintypes.DWORD),
        ]

    windll = getattr(ctypes, "windll", None)
    if windll is None:
        raise OSError("Windows 原生线程接口不可用")
    k32 = windll.kernel32
    k32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    k32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    for name in ("Thread32First", "Thread32Next"):
        fn = getattr(k32, name)
        # 函数对象跨线程共享；不能把本次局部 Structure 类写进全局 argtypes。
        fn.argtypes = [wintypes.HANDLE, wintypes.LPVOID]
        fn.restype = wintypes.BOOL
    k32.OpenThread.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.OpenThread.restype = wintypes.HANDLE
    k32.GetProcessIdOfThread.argtypes = [wintypes.HANDLE]
    k32.GetProcessIdOfThread.restype = wintypes.DWORD
    k32.ResumeThread.argtypes = [wintypes.HANDLE]
    k32.ResumeThread.restype = wintypes.DWORD
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    snapshot = k32.CreateToolhelp32Snapshot(0x00000004, 0)  # TH32CS_SNAPTHREAD
    if snapshot == ctypes.c_void_p(-1).value:
        raise OSError("自有挂起进程线程快照失败")
    tids = []
    try:
        entry = ThreadEntry()
        entry.dwSize = ctypes.sizeof(entry)
        available = k32.Thread32First(snapshot, ctypes.byref(entry))
        while available:
            if entry.th32OwnerProcessID == proc.pid:
                tids.append(entry.th32ThreadID)
            entry.dwSize = ctypes.sizeof(entry)
            available = k32.Thread32Next(snapshot, ctypes.byref(entry))
    finally:
        k32.CloseHandle(snapshot)
    if proc.poll() is not None or len(tids) != 1:
        raise OSError("自有挂起进程身份/唯一主线程无法确认")
    # THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION。
    thread = k32.OpenThread(0x0002 | 0x0800, False, tids[0])
    if not thread:
        raise OSError("自有挂起主线程无法打开")
    try:
        if proc.poll() is not None or k32.GetProcessIdOfThread(thread) != proc.pid:
            raise OSError("主线程所属进程身份已改变")
        if k32.ResumeThread(thread) != 1:
            raise OSError("主线程挂起计数异常，拒绝继续执行")
    finally:
        k32.CloseHandle(thread)


def popen_in_job(
    argv: list[str],
    job: object,
    *,
    on_created: Callable[[subprocess.Popen], None] | None = None,
    **kwargs: Unpack[PopenOptions],
) -> subprocess.Popen:
    """先暂停创建，再入 Job，再恢复；失败仅回收本次 Popen 句柄所指目标。"""
    if not _IS_NT:
        raise ValueError("popen_in_job 仅用于 Windows Job Object")
    flags = kwargs.get("creationflags", 0)
    if flags & 0x00000004:
        raise ValueError("调用方不能请求保留 CREATE_SUSPENDED")
    kwargs["creationflags"] = flags | 0x00000004
    proc = subprocess.Popen(argv, **kwargs)
    try:
        # 调用方可保留本次出生的原句柄：入 Job 或失败清理再失败时，
        # 空 Job 不能证明尚在 Job 外的挂起根已经退出。
        if on_created is not None:
            on_created(proc)
        if not assign_to_job(job, proc.pid):
            raise RuntimeError("目标进程入 Job 失败，尚未执行目标命令")
        _resume_owned_primary_thread(proc)
        return proc
    except BaseException:
        try:
            proc.kill()
            proc.wait(timeout=5)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
        raise


def run_with_tree_timeout(
    argv: list[str],
    *,
    timeout: float,
    on_timeout_tree_kill: Callable[[], None] | None = None,
    on_started: Callable[[subprocess.Popen], None] | None = None,
    timeout_grace_s: float | None = None,
    kill_on_normal_exit: bool = False,
    tree_evidence: dict[str, object] | None = None,
    validate_result: Callable[[subprocess.CompletedProcess], None] | None = None,
    max_output_bytes: int | None = None,
    cancel_event: threading.Event | None = None,
    capture_output: bool = False,
    **popen_kwargs: Unpack[PopenOptions],
) -> subprocess.CompletedProcess:
    """在自有进程边界内运行命令；超时抛出 TimeoutExpired。

    Windows 先挂起创建目标、加入本次 Job，再恢复执行。Job 创建或归属失败
    拒绝启动业务，不提供环境变量降级。宿主退出时由 kill-on-close 回收后代。
    Linux 的严格有限作业先建立独占 PID namespace，并在目标执行前固定 init
    原 pidfd；内核在 init 退出时终止全部后代，包括另建 session 的后代。

    tree_evidence 启用严格退出证明。所有失败和有限阶段结束都先终止自有树，
    再共用一次清理宽限等待原句柄终止。Windows 还须累计成员全部见证、Job
    活成员为零；Linux 须 namespace init 原 pidfd signaled。无法证实就保持
    UNKNOWN，不能据此授权重试或覆盖数据。独立常驻进程从不加入本次边界。

    kill_on_normal_exit=True 用于有限作业，正常返回也收口后代。Windows 的
    False 允许服务移交：严格模式须 validate_result 在 Job 受控时验收，成功后
    才解除退出连坐。Linux namespace 不支持该移交模式。

    on_started 在已建立归属后回调；首次观测或回调失败仍执行受控回收。
    timeout_grace_s 只控制清理预算，不延长业务执行预算；on_timeout_tree_kill
    供超时留痕。capture_output 显式翻译为两条 PIPE，其他参数遵守 Popen 合同。
    """
    # `subprocess.run` 独有、`Popen` 不认的 kwarg：显式翻译成 Popen 形态。
    # 不翻译的后果是被 Popen 的 TypeError 打脸（比静默更好），但调用方
    # 从 run() 迁移过来时心智是 run() 的 ⇒ 这里补齐，迁移无感。
    if capture_output:
        popen_kwargs.setdefault("stdout", subprocess.PIPE)
        popen_kwargs.setdefault("stderr", subprocess.PIPE)

    if cancel_event is not None and cancel_event.is_set():
        if tree_evidence is not None:
            tree_evidence.update(status="NOT_STARTED", tree_drained=True, ownership="NONE")
        raise subprocess.TimeoutExpired(argv, timeout)
    is_nt = _IS_NT
    if max_output_bytes is not None:
        if (
            tree_evidence is None
            or max_output_bytes <= 0
            or popen_kwargs.get("text")
            or popen_kwargs.get("universal_newlines")
            or popen_kwargs.get("encoding") is not None
            or popen_kwargs.get("errors") is not None
        ):
            raise ValueError("有界输出要求整树执行证据、正容量及二进制模式")
        if any(popen_kwargs.get(key) != subprocess.PIPE for key in ("stdout", "stderr")):
            raise ValueError("有界输出要求同时捕获 stdout/stderr")
        popen_kwargs["bufsize"] = 0
    if tree_evidence is not None:
        tree_evidence.update(status="NOT_STARTED", tree_drained=True, ownership="NONE")
        if not is_nt and not kill_on_normal_exit:
            raise ValueError("Linux namespace 仅支持有限作业，不支持常驻服务移交")
        if not kill_on_normal_exit and validate_result is None:
            raise ValueError("服务移交必须提供受控执行内的结果验收")
    # 句柄放在可变单元格里：`close_job` 关掉后原地写哨兵, 天然幂等。
    # 这样下面「超时分支关一次 + finally 再关一次」不会变成「关两次」（盲审 P0-1）。
    if (
        not is_nt
        and kill_on_normal_exit
        and popen_kwargs.get("start_new_session", True) is not True
    ):
        raise ValueError("POSIX 整树回收要求独立进程组，拒绝 start_new_session=False")
    job_cell: list[object] | None = None
    job = create_kill_on_close_job()
    if job is not None:
        job_cell = [job]
    if is_nt and job is None:
        if tree_evidence is not None:
            tree_evidence["job_degraded_reason"] = job_degraded_reason
        raise RuntimeError("无法建立整树作业的 Job Object 归属，拒绝启动目标命令")
    # POSIX: 独立进程组, 让 killpg 能覆盖整树（与 kill_tree 的 POSIX 分支配对）
    if not is_nt and "start_new_session" not in popen_kwargs:
        popen_kwargs["start_new_session"] = True

    if tree_evidence is not None:
        tree_evidence.update(status="UNKNOWN", tree_drained=False, ownership="JOB_PENDING")
    witness: OwnedJobWitness | OwnedNamespaceWitness | None = None
    try:
        if tree_evidence is not None and is_nt:
            witness = OwnedJobWitness(job)
            if kill_on_normal_exit:
                witness.attach_completion_port()
        if tree_evidence is not None and not is_nt:
            proc, witness = popen_in_namespace(argv, startup_timeout=30.0, **popen_kwargs)
        elif is_nt and job is not None:
            proc = popen_in_job(
                argv,
                job,
                on_created=witness.remember_root if isinstance(witness, OwnedJobWitness) else None,
                **popen_kwargs,
            )
        else:
            proc = subprocess.Popen(argv, **popen_kwargs)
    except BaseException:
        # Popen 尚未返回，Job 没有归属成员；启动失败也必须释放空句柄。
        close_job(job_cell)
        if witness is not None:
            witness.close()
        raise
    assigned = is_nt and job is not None
    if tree_evidence is not None:
        tree_evidence.update(ownership="JOB" if is_nt else "PID_NAMESPACE", root_pid=proc.pid)
        assert witness is not None

    containment_attempted = False
    cleanup_deadline: float | None = None
    readers: list[threading.Thread] = []

    def observe_running_job(deadline: float | None = None) -> None:
        if isinstance(witness, OwnedJobWitness):
            if not containment_attempted:
                witness.observe(deadline=deadline, cancel_event=cancel_event)
        elif witness is not None:
            witness.observe()

    def contain_owned_job() -> None:
        nonlocal containment_attempted, cleanup_deadline
        containment_attempted = True
        # 清理宽限只消费一次；异步终止请求、成员计数均不是终止信号。
        assert tree_evidence is not None and witness is not None
        budget = 5.0 if timeout_grace_s is None else max(0.0, float(timeout_grace_s))
        cleanup_deadline = time.monotonic() + budget
        deadline = cleanup_deadline
        try:
            witness.seal_births()
            if isinstance(witness, OwnedJobWitness):
                # 零宽限只用已有见证即时确认；待补和累计缺口仍会阻止排空。
                if budget > 0:
                    witness.observe(deadline=deadline, before_termination=True)
            else:
                witness.observe()
        except Exception as exc:  # 未封住新生仍终止，但不能声明排空
            if not isinstance(witness, OwnedJobWitness) or witness.error is None:
                witness.error = f"{type(exc).__name__}: {exc}"
        try:
            requested = (
                witness.terminate()
                if isinstance(witness, OwnedNamespaceWitness)
                else terminate_job(job)
            )
            tree_evidence["termination_requested"] = requested
            while True:
                if isinstance(witness, OwnedJobWitness):
                    witness.observe_completion_events(deadline)
                if witness.terminated(tree_evidence) and proc.poll() is not None:
                    tree_evidence.update(status="DRAINED", tree_drained=True)
                    return
                if time.monotonic() >= deadline:
                    return
                time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
        except Exception as exc:  # 失败必须以 UNKNOWN 留痕
            tree_evidence["cleanup_error"] = f"{type(exc).__name__}: {exc}"

    if on_started is not None or witness is not None:
        try:
            observe_running_job()
            if on_started is not None:
                on_started(proc)
        except BaseException:
            if witness is not None:
                contain_owned_job()
                assert tree_evidence is not None
                tree_evidence["root_returncode"] = proc.poll()
                close_job(job_cell)
                witness.close()
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None:
                        stream.close()
                raise
            # 身份留痕失败时不能让未登记的业务进程继续执行。
            close_job(job_cell)
            job_cell = None
            if not is_nt or not assigned:
                kill_tree(proc.pid)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
            raise
    try:
        try:
            if max_output_bytes is None:
                if cancel_event is None and witness is None:
                    stdout, stderr = proc.communicate(timeout=timeout)
                else:
                    deadline = time.monotonic() + timeout
                    while True:
                        observe_running_job(deadline)
                        remaining = deadline - time.monotonic()
                        if (cancel_event is not None and cancel_event.is_set()) or remaining <= 0:
                            raise subprocess.TimeoutExpired(proc.args, timeout)
                        try:
                            stdout, stderr = proc.communicate(timeout=min(0.01, remaining))
                            break
                        except subprocess.TimeoutExpired:
                            # 分片等待只为及时观察取消；真正到期继续走原整树回收。
                            if (
                                cancel_event is not None and cancel_event.is_set()
                            ) or time.monotonic() >= deadline:
                                raise
            else:
                # 每个管道一个读取者；总缓冲严格限额，不向临时盘持续落输出。
                buffers = [bytearray(), bytearray()]
                finished = [threading.Event(), threading.Event()]
                overflow = threading.Event()
                buffer_lock = threading.Lock()
                output_limit = max_output_bytes

                def read_output(index: int, stream: _OutputPipe) -> None:
                    try:
                        while True:
                            chunk = os.read(stream.fileno(), 8192)
                            if not chunk:
                                break
                            with buffer_lock:
                                remaining = output_limit - sum(map(len, buffers))
                                buffers[index].extend(chunk[:remaining])
                                if len(chunk) > remaining:
                                    overflow.set()
                    except OSError:
                        overflow.set()  # 读取失效同样拒绝证据成功
                    finally:
                        finished[index].set()

                for index, stream in enumerate((proc.stdout, proc.stderr)):
                    if stream is None:
                        raise RuntimeError("有界输出缺少要求的子进程管道")
                    reader = threading.Thread(target=read_output, args=(index, stream), daemon=True)
                    readers.append(reader)
                    reader.start()
                deadline = time.monotonic() + timeout
                root_finished = False
                while True:
                    observe_running_job(deadline)
                    if cancel_event is not None and cancel_event.is_set():
                        raise subprocess.TimeoutExpired(proc.args, timeout)
                    if overflow.is_set():
                        raise ValueError("宿主输出超限或读取失败，拒绝继续执行")
                    if proc.poll() is not None and not root_finished:
                        root_finished = True
                        if kill_on_normal_exit:
                            deadline = time.monotonic() + (
                                5.0 if timeout_grace_s is None else max(0.0, timeout_grace_s)
                            )
                            contain_owned_job()
                            if tree_evidence is not None and not tree_evidence["tree_drained"]:
                                raise RuntimeError("有限阶段未确认整树收口")
                    if root_finished and all(event.is_set() for event in finished):
                        break
                    remaining_time = deadline - time.monotonic()
                    if remaining_time <= 0:
                        raise subprocess.TimeoutExpired(proc.args, timeout)
                    overflow.wait(min(0.01, remaining_time))
                if overflow.is_set():
                    raise ValueError("宿主输出超限或读取失败，拒绝继续执行")
                stdout, stderr = bytes(buffers[0]), bytes(buffers[1])
        except subprocess.TimeoutExpired:
            if tree_evidence is not None:
                raise
            # 台阶 1: 内核级 —— 关 job 句柄直接杀全场（含孙进程, 不依赖父子链）
            # close_job 幂等（单元格哨兵）: 这里关掉后 finally 那次是空操作
            close_job(job_cell, on_fail=on_timeout_tree_kill)
            job_cell = None  # 句柄已销毁, 不再交给 finally 二次处理
            # 台阶 2: 用户态兜底 —— 覆盖「job 不可用/归属失败」与「进程逃逸出 job」。
            # Windows 上仅在**归属失败**时才需要（归属成功则台阶 1 已杀全场）；
            # POSIX 无 job 概念（走 process group），恒走本台阶。
            if not is_nt or not assigned:
                kill_tree(proc.pid)
            if on_timeout_tree_kill is not None:
                _call_fail_hook(on_timeout_tree_kill)
            # 回收 pipe，给整树终止和子进程 finally 留出 runtime 合同声明的宽限窗口。
            # 宽限只用于清理，不会延长业务执行预算。
            cleanup_timeout = 10.0 if timeout_grace_s is None else max(0.0, float(timeout_grace_s))
            try:
                stdout, stderr = proc.communicate(timeout=cleanup_timeout)
            except subprocess.TimeoutExpired:  # pragma: no cover - 极端: 句柄被外界持有
                proc.kill()
                stdout, stderr = proc.communicate(timeout=5)
            raise subprocess.TimeoutExpired(
                proc.args, timeout, output=stdout, stderr=stderr
            ) from None
        result = subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)
        if validate_result is not None:
            validate_result(result)
        if tree_evidence is not None:
            if not kill_on_normal_exit:
                release_job(job)
                tree_evidence.update(status="HANDED_OFF", tree_drained=False)
            return result
        if kill_on_normal_exit:
            # 显式要求「正常结束也一个活口不留」的调用方（如门禁整轮）
            close_job(job_cell)
            job_cell = None
            if not is_nt:
                # leader 已被 communicate 回收，使用创建时确定的独立组身份。
                kill_tree(proc.pid, process_group_id=proc.pid)
        return result
    finally:
        if tree_evidence is not None:
            if tree_evidence["status"] != "HANDED_OFF" and not containment_attempted:
                contain_owned_job()
            tree_evidence["root_returncode"] = proc.poll()
            if witness is not None:
                witness.close()
            close_job(job_cell)
            job_cell = None
            for reader in readers:
                if reader.ident is not None:
                    remaining = (
                        0.0
                        if cleanup_deadline is None
                        else max(0.0, cleanup_deadline - time.monotonic())
                    )
                    reader.join(timeout=min(0.2, remaining))
            if max_output_bytes is not None:
                for index, stream in enumerate((proc.stdout, proc.stderr)):
                    if stream is not None and (
                        index >= len(readers) or not readers[index].is_alive()
                    ):
                        stream.close()
        if job_cell is not None:
            active = _job_active_processes(job_cell[0])
            if is_unknown(active):
                logging.getLogger(__name__).warning(
                    "Job 活成员未知，保留句柄拒绝假定排空: %s", active.reason
                )
            elif active == 0:
                close_job(job_cell)
            else:
                logging.getLogger(__name__).debug(
                    "保留 Job 至宿主退出（kill_on_normal_exit=False，活成员=%s）", active
                )
