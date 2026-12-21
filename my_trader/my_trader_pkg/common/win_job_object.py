"""Windows Job Object 原语 —— 单一权威实现（跨 `terminal_guard` / `terminal_job_holder` 共用）。

## 为什么必须只有一份

`my_trader_pkg/common/proc_util.py` 是**长命宿主**杀树用的 Job 权威（`KILL_ON_JOB_CLOSE` 是它的正确
语义）；本模块是**内存硬顶**用途的权威，两者用途不同但都碰同一组 Win32 原语。
2026-10-01 实测确认的语义（三条，全部本机可复现，见 SPEC §3.2「实测记录」）：

1. **对象保活**：最后一个句柄关闭后，Job 对象**仍由成员进程保活**，`PROCESS_MEMORY`
   限额继续生效（`IsProcessInJob(pid, NULL) == 1`）；
2. **名字摘除**：同一次关闭把**名字**一并摘掉 —— 之后任何进程 `OpenJobObjectW`
   按名打开都得到 `err=2`（ERROR_FILE_NOT_FOUND）。「名存实亡」的反面：**名亡实存**；
3. **不可嵌套**：把已在某 Job 中的进程 assign 到另一个（无亲缘的）Job，返回
   `err=50`（ERROR_NOT_SUPPORTED）。

⇒ 推论（本模块的设计约束）：**短命进程自建 Job 是错的** —— 它退出时把名字带走，
下一轮只能新建空 Job 再 assign 已在旧 Job 中的进程 ⇒ 必然 err=50，既拿不到可复核的
限额，又让上层误判「硬顶未落实」。**正确形态 = 一个常驻进程长期持句柄**
（`terminal_job_holder`），使名字不消失、可重开、可复核、可重设。

## 安全约束

**绝不设 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`**：该位语义是「最后一个 Job 句柄关闭
⇒ 内核终止 Job 内全部进程」。本用途的持有者退出（或被重启）是**常态**，带上该位就是
「持有者退场即处决行情进程」（2026-09-30 现场：短命守卫每分钟杀一次健康 miniquote，
30 次运行 / 30 个不同 PID，并连带撕掉 datacenter 共享连接）。
"""

from __future__ import annotations

import ctypes
import logging
import sys
from typing import Any

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger("hx.win_job_object")

#: 内存硬顶 Job 的**唯一**命名（生产与测试共用；测试可用 `job_name` 参数隔离）。
JOB_NAME_DEFAULT = "Global\\mynautilustrader_terminal_guard"

# ── Win32 常量 ────────────────────────────────────────────────────────
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x00000100
#: ⚠ 永久禁用（见模块 docstring「安全约束」）；保留常量仅供钉子比对。
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000

JOB_OBJECT_ASSIGN_PROCESS = 0x0001
JOB_OBJECT_SET_ATTRIBUTES = 0x0002
#: `IsProcessInJob` / `QueryInformationJobObject` 都要求 Job 句柄带 **QUERY** 权
#: （2026-10-01 实测：只申请 0x3 时两者均 err=5 ACCESS_DENIED）。
JOB_OBJECT_QUERY = 0x0004
#: 重开命名 Job 的访问权三件套：查（复核）＋设（重设限额）＋塞（assign），缺一即残。
JOB_HANDLE_ACCESS = JOB_OBJECT_ASSIGN_PROCESS | JOB_OBJECT_SET_ATTRIBUTES | JOB_OBJECT_QUERY

PROCESS_SET_QUOTA = 0x0100
PROCESS_TERMINATE = 0x0001
PROCESS_QUERY_LIMITED_INFORMATION = 0x1000

_HANDLE = ctypes.c_void_p


class _BasicLimit(ctypes.Structure):  # JOBOBJECT_BASIC_LIMIT_INFORMATION
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", ctypes.c_uint32),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", ctypes.c_uint32),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", ctypes.c_uint32),
        ("SchedulingClass", ctypes.c_uint32),
    ]


class _IOCounters(ctypes.Structure):  # IO_COUNTERS
    _fields_ = [
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    ]


class _ExtendedLimit(ctypes.Structure):  # JOBOBJECT_EXTENDED_LIMIT_INFORMATION
    _fields_ = [
        ("BasicLimitInformation", _BasicLimit),
        ("IoInfo", _IOCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


def _last_error() -> int:
    """取 Win32 last-error。

    ``ctypes.get_last_error`` 是 **Windows-only** 符号，而本仓 mypy 按
    ``platform=linux`` 钉死（pyproject），直读会 attr-defined 报红 —— 按
    `my_trader_pkg/common/proc_util.py::_win_last_error` 同款 getattr 惯例取，缺符号回 0。
    """
    getter = getattr(ctypes, "get_last_error", None)
    return int(getter()) if callable(getter) else 0


def supported() -> bool:
    """本平台是否可用（仅 Windows）。"""
    return sys.platform == "win32"


def _kernel32() -> Any | Unknown:
    """惰性装载 kernel32 并声明原型（restype 必须 c_void_p：HANDLE 是指针宽度）。"""
    if not supported():
        return Unknown("非 Windows 平台，Job Object 不可用")
    win_dll = getattr(ctypes, "WinDLL", None)  # Windows-only 符号（mypy platform=linux）
    if win_dll is None:  # Windows-only 符号缺失（异常构建）
        return Unknown("ctypes.WinDLL 不可用（Job Object 需 Windows）")
    try:
        k32 = win_dll("kernel32", use_last_error=True)
    except OSError as exc:  # 仅异常环境（Windows 上 kernel32 恒在）
        return Unknown(f"kernel32 加载失败: {exc}")
    k32.OpenJobObjectW.restype = _HANDLE
    k32.OpenJobObjectW.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_wchar_p]
    k32.CreateJobObjectW.restype = _HANDLE
    k32.CreateJobObjectW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
    k32.SetInformationJobObject.restype = ctypes.c_int
    k32.SetInformationJobObject.argtypes = [
        _HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint32,
    ]
    k32.QueryInformationJobObject.restype = ctypes.c_int
    k32.QueryInformationJobObject.argtypes = [
        _HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_void_p,
    ]
    k32.OpenProcess.restype = _HANDLE
    k32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    k32.AssignProcessToJobObject.restype = ctypes.c_int
    k32.AssignProcessToJobObject.argtypes = [_HANDLE, _HANDLE]
    k32.IsProcessInJob.restype = ctypes.c_int
    k32.IsProcessInJob.argtypes = [_HANDLE, _HANDLE, ctypes.POINTER(ctypes.c_int)]
    k32.CloseHandle.restype = ctypes.c_int
    k32.CloseHandle.argtypes = [_HANDLE]
    return k32


def open_job_with_errno(name: str = JOB_NAME_DEFAULT) -> tuple[int | None, int]:
    """按名打开既有 Job，返回 ``(句柄 | None, errno)``。

    为什么要 errno（2026-10-02 独立审计 P2-1）：调用方需要区分「**不存在**（err=2，
    说明常驻持有者没在跑）」与「存在但打不开（权限等）」—— 后者报成「持有者缺失」是
    把 errno 结论化了。本函数只给事实，判断留给调用方。
    """
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return None, -1
    handle = k32.OpenJobObjectW(JOB_HANDLE_ACCESS, False, name)
    if not handle:
        return None, _last_error()
    return int(handle), 0


def open_job(name: str = JOB_NAME_DEFAULT) -> int | Unknown:
    """按名打开既有 Job；不存在 → ``Unknown``（**不**顺手新建，见模块 docstring）。"""
    handle, err = open_job_with_errno(name)
    if handle is None:
        return Unknown(f"OpenJobObjectW({name!r}) 失败 (err={err})")
    return handle


def create_job(name: str, limit_mb: int) -> int | Unknown:
    """建命名 Job 并设 ``PROCESS_MEMORY`` 限额（**不设** kill 位）；返回**调用方持有**的句柄。

    名字已存在时 `CreateJobObjectW` 返回既有对象的句柄（Win32 语义），故本函数对
    「常驻持有者已在运行」是安全的：不会造出第二个对象。
    """
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    handle = k32.CreateJobObjectW(None, name)
    if not handle:
        return Unknown(f"CreateJobObjectW({name!r}) 失败 (err={_last_error()})")
    handle = int(handle)
    info = _ExtendedLimit()
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY
    info.ProcessMemoryLimit = ctypes.c_size_t(limit_mb * 1024 * 1024)
    ok = k32.SetInformationJobObject(
        _HANDLE(handle),
        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
        ctypes.byref(info),
        ctypes.sizeof(info),
    )
    if not ok:
        err = _last_error()
        close_job(handle)
        return Unknown(f"SetInformationJobObject 失败 (err={err})")
    return handle


def close_job(handle: int | None) -> None:
    """关闭句柄（幂等，绝不抛）。

    注意语义：关掉**最后一个**句柄会让 Job **失去名字**（对象仍由成员保活，限额仍在）。
    持有者退出时即发生这件事 —— 因此**撤销限额的唯一可靠途径是重启行情进程**，
    不是关句柄。
    """
    if not handle:
        return
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return
    try:
        k32.CloseHandle(_HANDLE(handle))
    except Exception:  # 句柄已失效等（关闭失败非致命）
        logger.debug("CloseHandle 失败 (non-fatal)", exc_info=True)


def is_process_in_job(handle: int, pid: int) -> bool | Unknown:
    """``pid`` 是否位于**该** Job 中（进程句柄打不开 → Unknown，fail-closed）。"""
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    hproc = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not hproc:
        return Unknown(f"OpenProcess({pid}) 失败 (err={_last_error()})")
    try:
        out = ctypes.c_int(0)
        ok = k32.IsProcessInJob(_HANDLE(hproc), _HANDLE(handle), ctypes.byref(out))
        if not ok:
            return Unknown(f"IsProcessInJob 失败 (err={_last_error()})")
        return bool(out.value)
    finally:
        k32.CloseHandle(_HANDLE(hproc))


def is_process_in_any_job(pid: int) -> bool | Unknown:
    """``pid`` 是否位于**任意** Job 中（`hJob=NULL` 语义）。

    用于区分「assign 失败是因为进程已在别的 Job（err=50）」与「其它失败」——
    这是把 errno 猜测换成**实测事实**的关键一步。
    """
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    hproc = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not hproc:
        return Unknown(f"OpenProcess({pid}) 失败 (err={_last_error()})")
    try:
        out = ctypes.c_int(0)
        ok = k32.IsProcessInJob(_HANDLE(hproc), None, ctypes.byref(out))
        if not ok:
            return Unknown(f"IsProcessInJob(any) 失败 (err={_last_error()})")
        return bool(out.value)
    finally:
        k32.CloseHandle(_HANDLE(hproc))


def assign_process(handle: int, pid: int) -> bool | Unknown:
    """把 ``pid`` 塞进 Job；失败返回 ``Unknown``（含 errno，**不**做 errno 猜测）。"""
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    hproc = k32.OpenProcess(
        PROCESS_SET_QUOTA | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION, False, pid
    )
    if not hproc:
        return Unknown(f"OpenProcess({pid}) 失败 (err={_last_error()})")
    try:
        if k32.AssignProcessToJobObject(_HANDLE(handle), _HANDLE(hproc)):
            return True
        return Unknown(f"AssignProcessToJobObject 失败 (err={_last_error()})")
    finally:
        k32.CloseHandle(_HANDLE(hproc))


def set_process_memory_limit_mb(handle: int, limit_mb: int) -> bool | Unknown:
    """在**既有** Job 上重设 ``PROCESS_MEMORY`` 限额（配置变更即时生效的通道）。

    常驻持有者的价值之一：句柄一直在，限额就能被重新下发 —— 短命形态下这做不到
    （对象已失去名字，按名够不着）。
    """
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    info = _ExtendedLimit()
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY
    info.ProcessMemoryLimit = ctypes.c_size_t(limit_mb * 1024 * 1024)
    ok = k32.SetInformationJobObject(
        _HANDLE(handle),
        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
        ctypes.byref(info),
        ctypes.sizeof(info),
    )
    if not ok:
        return Unknown(f"SetInformationJobObject 失败 (err={_last_error()})")
    return True


def query_process_memory_limit_mb(handle: int) -> float | None | Unknown:
    """查该 Job 当前生效的 ``ProcessMemoryLimit``（MB）——「限额真的落实了」的实测证据。

    返回**三态**：``float`` = 该值；``None`` = **未设内存硬顶**（0 硬顶，是缺口不是成功）；
    ``Unknown`` = 查不动（fail-closed）。**不用 ``inf`` 表示「无硬顶」**：``inf`` 不是合法
    JSON，一旦流进心跳会让 `atomic_write_json(allow_nan=False)` 抛错 ⇒ 整轮心跳（同时是
    重启台账）**静默不落盘**（2026-10-02 独立审计 P1-1/P1-2 实测）。
    """
    k32 = _kernel32()
    if isinstance(k32, Unknown):
        return k32
    info = _ExtendedLimit()
    ok = k32.QueryInformationJobObject(
        _HANDLE(handle),
        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
        ctypes.byref(info),
        ctypes.sizeof(info),
        None,
    )
    if not ok:
        return Unknown(f"QueryInformationJobObject 失败 (err={_last_error()})")
    if not info.BasicLimitInformation.LimitFlags & JOB_OBJECT_LIMIT_PROCESS_MEMORY:
        return None  # 未设内存位 = 无硬顶（缺口，不是「限额已复核」）
    return float(info.ProcessMemoryLimit) / (1024 * 1024)
