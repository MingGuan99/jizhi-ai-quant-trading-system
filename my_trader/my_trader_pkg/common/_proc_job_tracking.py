"""proc_util 内部的 Job 成员终止见证；不发终止命令，不构成第二回收入口。

TerminateJobObject 仅请求异步终止。成员列表/计数不能代替原进程句柄的终止信号。
保留整个执行期见到的句柄，累计 TotalProcesses 有漏见时永不声明整树已排空。
官方合同：Microsoft Learn 的 TerminateProcess、JOBOBJECT_BASIC_ACCOUNTING_INFORMATION、
JOBOBJECT_BASIC_PROCESS_ID_LIST、IsProcessInJob、DuplicateHandle。
https://learn.microsoft.com/en-us/windows/win32/api/processthreadsapi/nf-processthreadsapi-terminateprocess
https://learn.microsoft.com/en-us/windows/win32/api/winnt/ns-winnt-jobobject_basic_accounting_information
https://learn.microsoft.com/en-us/windows/win32/api/winnt/ns-winnt-jobobject_associate_completion_port
"""

from __future__ import annotations

import ctypes
import subprocess
from ctypes import wintypes
from dataclasses import dataclass
from threading import Event, Lock, Thread
from time import monotonic, sleep
from typing import Any, Protocol, SupportsInt, cast

_INITIAL_CAPACITY = 32
_MAX_MEMBERS = 4096
_MAX_ENUMERATION_ATTEMPTS = 10
_MAX_OBSERVE_SECONDS = 0.02
_ENUMERATION_RETRY_SECONDS = 0.0005
_ERROR_MORE_DATA = 234
_WAIT_TIMEOUT = 258
_JOB_COMPLETION_KEY = 1
_JOB_OBJECT_ASSOCIATE_COMPLETION_PORT_INFORMATION = 7
_JOB_OBJECT_MSG_NEW_PROCESS = 6
_JOB_OBJECT_MSG_EXIT_PROCESS = 7
_JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS = 8
_PROCESS_WITNESS_ACCESS = 0x00100000 | 0x1000  # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
_MEMBER_LIST_HEADER = ctypes.c_uint32 * 2
_PID_LIST_OFFSET = ctypes.sizeof(_MEMBER_LIST_HEADER)


class _WindowsPopenHandle(Protocol):
    """CPython Windows Popen 拥有的原生句柄，不从 PID 重建身份。"""

    _handle: SupportsInt


class _Accounting(ctypes.Structure):
    _fields_ = [
        ("TotalUserTime", ctypes.c_longlong),
        ("TotalKernelTime", ctypes.c_longlong),
        ("ThisPeriodTotalUserTime", ctypes.c_longlong),
        ("ThisPeriodTotalKernelTime", ctypes.c_longlong),
        ("TotalPageFaultCount", wintypes.DWORD),
        ("TotalProcesses", wintypes.DWORD),
        ("ActiveProcesses", wintypes.DWORD),
        ("TotalTerminatedProcesses", wintypes.DWORD),
    ]


class _Limits(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _IoCounters(ctypes.Structure):
    _fields_ = [
        (name, ctypes.c_ulonglong)
        for name in (
            "ReadOperationCount",
            "WriteOperationCount",
            "OtherOperationCount",
            "ReadTransferCount",
            "WriteTransferCount",
            "OtherTransferCount",
        )
    ]


class _ExtendedLimits(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _Limits),
        ("IoInfo", _IoCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class _CompletionPortAssociation(ctypes.Structure):
    _fields_ = [("CompletionKey", wintypes.LPVOID), ("CompletionPort", wintypes.HANDLE)]


def _kernel32() -> Any:
    """独立函数对象固定 ABI，不让并发调用改写 ctypes 的局部 Structure 参数类型。"""
    loader = getattr(ctypes, "WinDLL", None)
    if loader is None:
        raise OSError("Windows 进程同步接口不可用")
    k32 = loader("kernel32", use_last_error=True)
    declarations = {
        "QueryInformationJobObject": (
            [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD, wintypes.LPVOID],
            wintypes.BOOL,
        ),
        "SetInformationJobObject": (
            [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD],
            wintypes.BOOL,
        ),
        "CreateIoCompletionPort": (
            [wintypes.HANDLE, wintypes.HANDLE, ctypes.c_size_t, wintypes.DWORD],
            wintypes.HANDLE,
        ),
        "GetQueuedCompletionStatus": (
            [
                wintypes.HANDLE,
                ctypes.POINTER(wintypes.DWORD),
                ctypes.POINTER(ctypes.c_size_t),
                ctypes.POINTER(wintypes.LPVOID),
                wintypes.DWORD,
            ],
            wintypes.BOOL,
        ),
        "OpenProcess": ([wintypes.DWORD, wintypes.BOOL, wintypes.DWORD], wintypes.HANDLE),
        "IsProcessInJob": ([wintypes.HANDLE, wintypes.HANDLE, wintypes.LPVOID], wintypes.BOOL),
        "WaitForSingleObject": ([wintypes.HANDLE, wintypes.DWORD], wintypes.DWORD),
        "CloseHandle": ([wintypes.HANDLE], wintypes.BOOL),
        "GetCurrentProcess": ([], wintypes.HANDLE),
        "DuplicateHandle": (
            [
                wintypes.HANDLE,
                wintypes.HANDLE,
                wintypes.HANDLE,
                wintypes.LPVOID,
                wintypes.DWORD,
                wintypes.BOOL,
                wintypes.DWORD,
            ],
            wintypes.BOOL,
        ),
    }
    for name, (args, result) in declarations.items():
        function = getattr(k32, name)
        function.argtypes, function.restype = args, result
    return k32


class _JobCompletionPort:
    """尽早保留出生通知指向的句柄，交给监督线程核验归属。"""

    def __init__(self, kernel: Any, job: object) -> None:
        self._kernel = kernel
        self._lock = Lock()
        self._closed = Event()
        self._candidates: dict[int, object] = {}
        self._counts = {"new_process_events": 0, "exit_process_events": 0, "open_process_misses": 0}
        self._error: str | None = None
        self._start_failed = False
        port = kernel.CreateIoCompletionPort(wintypes.HANDLE(-1), None, 0, 1)
        if not port:
            raise OSError("创建 Job 完成端口失败")
        with self._lock:
            try:
                association = _CompletionPortAssociation(_JOB_COMPLETION_KEY, port)
                if not kernel.SetInformationJobObject(
                    job,
                    _JOB_OBJECT_ASSOCIATE_COMPLETION_PORT_INFORMATION,
                    ctypes.byref(association),
                    ctypes.sizeof(association),
                ):
                    raise OSError("关联 Job 完成端口失败")
                Thread(
                    target=self._receive, args=(port,), name="job-completion-port", daemon=True
                ).start()
            except BaseException:
                self._start_failed = True
                kernel.CloseHandle(port)
                raise

    def _receive(self, port: object) -> None:
        # 等启动方完成句柄移交。此后只有接收线程关闭端口，避免等待中出现复用竞态。
        with self._lock:
            if self._start_failed:
                return
        message = wintypes.DWORD()
        key = ctypes.c_size_t()
        payload = wintypes.LPVOID()
        get_last_error = getattr(ctypes, "get_last_error", None)
        try:
            while not self._closed.is_set():
                if not self._kernel.GetQueuedCompletionStatus(
                    port, ctypes.byref(message), ctypes.byref(key), ctypes.byref(payload), 50
                ):
                    error = get_last_error() if get_last_error is not None else None
                    if error == _WAIT_TIMEOUT:
                        continue
                    raise OSError(f"读取 Job 完成端口失败（Win32={error}）")
                if key.value != _JOB_COMPLETION_KEY:
                    raise OSError("Job 完成端口报告未知来源")
                pid = payload.value
                if message.value == _JOB_OBJECT_MSG_NEW_PROCESS:
                    if not pid or pid > 0xFFFFFFFF:
                        raise OSError("Job 完成端口报告无效成员")
                    self._capture(pid)
                elif message.value in (
                    _JOB_OBJECT_MSG_EXIT_PROCESS,
                    _JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS,
                ):
                    # 退出消息可能缺失或重复，只记诊断；绝不用通知或 PID 替代原句柄信号。
                    with self._lock:
                        self._counts["exit_process_events"] += 1
        except Exception as exc:
            with self._lock:
                self._error = f"{type(exc).__name__}: {exc}"
        finally:
            self._kernel.CloseHandle(port)

    def _capture(self, pid: int) -> None:
        handle = self._kernel.OpenProcess(_PROCESS_WITNESS_ACCESS, False, pid)
        with self._lock:
            self._counts["new_process_events"] += 1
            if not handle:
                # 通知可能来晚。未取得的原句柄由累计数对账继续拦截。
                self._counts["open_process_misses"] += 1
                return
            if not self._closed.is_set() and pid not in self._candidates:
                if len(self._candidates) < _MAX_MEMBERS:
                    self._candidates[pid] = handle
                    return
                self._error = "OSError: Job 完成端口候选句柄超过见证容量"
        self._kernel.CloseHandle(handle)

    def take(self, pid: int | None = None) -> tuple[int, object] | None:
        with self._lock:
            if pid is None:
                return self._candidates.popitem() if self._candidates else None
            handle = self._candidates.pop(pid, None)
            return (pid, handle) if handle is not None else None

    def diagnostics(self) -> tuple[dict[str, int], str | None]:
        with self._lock:
            return self._counts.copy(), self._error

    def close(self) -> None:
        self._closed.set()
        with self._lock:
            candidates = tuple(self._candidates.values())
            self._candidates.clear()
        for handle in candidates:
            self._kernel.CloseHandle(handle)


def job_accounting(job: object) -> tuple[int, int]:
    """累计关联数包括已退出者及因限额关联失败者；不能把差额默认当已终止。"""
    info = _Accounting()
    if not _kernel32().QueryInformationJobObject(
        job, 1, ctypes.byref(info), ctypes.sizeof(info), None
    ):
        raise OSError("查询 Job 累计成员失败")
    return int(info.TotalProcesses), int(info.ActiveProcesses)


@dataclass(frozen=True, slots=True)
class _PendingEnumeration:
    capacity: int
    attempts: int
    reason: str


class OwnedJobWitness:
    """持有本次 Job 已确认归属的原句柄；资源上限或见证失败均不可声明排空。"""

    def __init__(self, job: object) -> None:
        self.job = job
        self.kernel = _kernel32()
        self.handles: dict[int, object] = {}
        self.error: str | None = None
        self._completion_port: _JobCompletionPort | None = None
        self._completion_port_start_error: str | None = None
        self._pending: _PendingEnumeration | None = None
        self._member_handles_pending = False
        self._deferred_deadline: float | None = None
        self.enumeration_retries = 0
        self.enumeration_recoveries = 0

    def attach_completion_port(self) -> None:
        """在自有空 Job 上接线，确保根恢复前已开始接收出生消息。"""
        try:
            self._completion_port = _JobCompletionPort(self.kernel, self.job)
        except (OSError, RuntimeError) as exc:
            # 空 Job 中尚无业务进程，附加来源不可用时继续按原成员快照和原句柄验收。
            self._completion_port_start_error = f"{type(exc).__name__}: {exc}"

    def remember_root(self, proc: subprocess.Popen) -> None:
        """根尚处于挂起态；直接复制 Popen 原句柄，禁止按 PID 猜根身份。"""
        try:
            source = int(cast(_WindowsPopenHandle, proc)._handle)
        except (AttributeError, TypeError, ValueError) as exc:
            raise OSError("Popen 原生进程句柄不可用") from exc
        if source <= 0:
            raise OSError("Popen 原生进程句柄无效")
        handle = wintypes.HANDLE()
        current = self.kernel.GetCurrentProcess()
        if not self.kernel.DuplicateHandle(
            current, source, current, ctypes.byref(handle), 0, False, 2
        ):
            raise OSError("复制 Popen 原生进程句柄失败")
        self.handles[proc.pid] = handle.value

    def _remember_member(self, pid: int, handle: object) -> None:
        member = wintypes.BOOL()
        try:
            if not self.kernel.IsProcessInJob(handle, self.job, ctypes.byref(member)) or not member:
                raise OSError("Job 成员原句柄身份无法确认")
            if len(self.handles) >= _MAX_MEMBERS:
                raise OSError("Job 累计成员超过见证容量")
            self.handles[pid] = handle
        finally:
            if pid not in self.handles:
                self.kernel.CloseHandle(handle)

    def observe_completion_events(
        self,
        deadline: float | None,
        *,
        limit: float | None = None,
        cancel_event: Event | None = None,
    ) -> None:
        port = self._completion_port
        if port is None:
            return
        if limit is None:
            limit = monotonic() + _MAX_OBSERVE_SECONDS
        if deadline is not None:
            limit = min(limit, deadline)
        try:
            while monotonic() < limit and (cancel_event is None or not cancel_event.is_set()):
                candidate = port.take()
                if candidate is None:
                    return
                pid, handle = candidate
                if pid in self.handles:
                    self.kernel.CloseHandle(handle)
                    continue
                self._remember_member(pid, handle)
                if deadline is not None and monotonic() >= deadline:
                    raise OSError("Job 完成端口句柄见证到期")
        except Exception as exc:
            if self.error is None:
                self.error = f"{type(exc).__name__}: {exc}"

    def _member_list(
        self,
        limit: float,
        deadline: float | None,
        cancel_event: Event | None,
        *,
        before_termination: bool,
    ) -> ctypes.Array | None:
        set_last_error = getattr(ctypes, "set_last_error", None)
        get_last_error = getattr(ctypes, "get_last_error", None)
        pending = self._pending
        attempts = 0 if pending is None else pending.attempts
        capacity = _INITIAL_CAPACITY if pending is None else pending.capacity
        detail = "尚未读取" if pending is None else pending.reason
        while attempts < _MAX_ENUMERATION_ATTEMPTS:
            now = monotonic()
            cancelled = cancel_event is not None and cancel_event.is_set()
            expired = deadline is not None and now >= deadline
            final_expired = before_termination and now >= limit
            if pending is None and not before_termination:
                # 查询前发现外层取消，交给清理在原期限内补齐句柄。
                if cancelled and not expired:
                    return None
                if expired and not self._member_handles_pending:
                    return None
            if cancelled:
                raise OSError(f"Job 成员观察被取消（已查询 {attempts} 次）")
            if expired or final_expired:
                raise OSError(f"Job 成员枚举到期（已查询 {attempts} 次，{detail}）")
            # 公平切片结束时保留原尝试数及缓冲大小，由下次观察续读。
            if now >= limit:
                return None
            if attempts:
                self.enumeration_retries += 1
            attempts += 1
            buffer = ctypes.create_string_buffer(
                _PID_LIST_OFFSET + ctypes.sizeof(ctypes.c_size_t) * capacity
            )
            if set_last_error is not None:
                set_last_error(0)
            ok = self.kernel.QueryInformationJobObject(
                self.job, 3, buffer, ctypes.sizeof(buffer), None
            )
            error = None if ok or get_last_error is None else get_last_error()
            assigned, count = _MEMBER_LIST_HEADER.from_buffer(buffer)
            if not ok and error != _ERROR_MORE_DATA:
                raise OSError(f"Job 成员枚举原生调用失败（Win32={error}，第 {attempts} 次）")
            if count > capacity:
                raise OSError(f"Job 成员枚举返回计数超出缓冲（第 {attempts} 次）")
            if ok and assigned == count:
                # 原生调用可能跨过硬截止。运行时的公平切片仅限制后续工作。
                elapsed = monotonic()
                if (deadline is not None and elapsed >= deadline) or (
                    before_termination and elapsed >= limit
                ):
                    if (
                        not before_termination
                        and pending is None
                        and not self._member_handles_pending
                        and self._deferred_deadline is None
                    ):
                        # 丢掉这次运行期快照，不使用其中 PID。封口后仍可按清理期限独立观察。
                        return None
                    raise OSError(f"Job 成员枚举到期（已查询 {attempts} 次，{detail}）")
                if pending is not None:
                    self.enumeration_recoveries += 1
                self._pending = None
                return (ctypes.c_size_t * count).from_buffer(buffer, _PID_LIST_OFFSET)
            needs_capacity = not ok or assigned > capacity
            if needs_capacity:
                if capacity >= _MAX_MEMBERS:
                    raise OSError(f"Job 成员枚举超过见证容量（第 {attempts} 次）")
                capacity = min(_MAX_MEMBERS, max(capacity * 2, assigned))
            detail = "缓冲不足" if needs_capacity else "计数暂不一致"
            pending = self._pending = _PendingEnumeration(capacity, attempts, detail)
            if not needs_capacity and attempts < _MAX_ENUMERATION_ATTEMPTS:
                remaining = limit - monotonic()
                if remaining > 0:
                    sleep(min(_ENUMERATION_RETRY_SECONDS, remaining))
        raise OSError(f"Job 成员枚举重询用尽（已查询 {_MAX_ENUMERATION_ATTEMPTS} 次，{detail}）")

    def observe(
        self,
        *,
        deadline: float | None = None,
        cancel_event: Event | None = None,
        before_termination: bool = False,
    ) -> None:
        """只见证完整成员表，在对应截止时间内限制查询及打开句柄的耗时。"""
        now = monotonic()
        limit = now + _MAX_OBSERVE_SECONDS
        if before_termination and deadline is not None:
            # 封口后的补见证最多使用剩余宽限的四分之一，随后立即请求终止。
            limit = min(limit, now + (deadline - now) / 4)
        if self._deferred_deadline is not None:
            # 延续公平切片让出的见证时，清理宽限不能延长原阶段的截止时间。
            deadline = (
                self._deferred_deadline
                if deadline is None
                else min(deadline, self._deferred_deadline)
            )
        if deadline is not None:
            limit = min(limit, deadline)
        hard_limit = limit if before_termination else deadline
        try:
            pids = self._member_list(
                limit, deadline, cancel_event, before_termination=before_termination
            )
            if pids is None:
                if self._pending is not None or self._member_handles_pending:
                    self._deferred_deadline = deadline
                return
            for pid in pids:
                if pid in self.handles:
                    continue
                if cancel_event is not None and cancel_event.is_set():
                    raise OSError("Job 成员句柄见证被取消")
                now = monotonic()
                if hard_limit is not None and now >= hard_limit:
                    raise OSError("Job 成员句柄见证到期")
                if now >= limit:
                    # 公平切片用完，留待下一次重新读表。已取得的原句柄继续保留，
                    # 由累计数拦截已经退出、后续快照不再含有的未见成员。
                    self._member_handles_pending = True
                    self._deferred_deadline = deadline
                    return
                if len(self.handles) >= _MAX_MEMBERS:
                    raise OSError("Job 累计成员超过见证容量")
                port = self._completion_port
                candidate = port.take(pid) if port is not None else None
                handle = (
                    candidate[1]
                    if candidate is not None
                    else self.kernel.OpenProcess(_PROCESS_WITNESS_ACCESS, False, pid)
                )
                if not handle:
                    raise OSError("Job 成员同步句柄无法打开")
                self._remember_member(pid, handle)
                if hard_limit is not None and monotonic() >= hard_limit:
                    raise OSError("Job 成员句柄见证到期")
            self._member_handles_pending = False
            self._deferred_deadline = None
            self.observe_completion_events(hard_limit, limit=limit, cancel_event=cancel_event)
        except Exception as exc:
            self._pending = None
            self._deferred_deadline = None
            if self.error is None:
                self.error = f"{type(exc).__name__}: {exc}"

    def seal_births(self) -> None:
        """限额0拒绝新关联；保留退出连坐等既有限额，累计数仍负责拒绝遗漏。"""
        info = _ExtendedLimits()
        if not self.kernel.QueryInformationJobObject(
            self.job, 9, ctypes.byref(info), ctypes.sizeof(info), None
        ):
            raise OSError("读取 Job 成员准入限额失败")
        info.BasicLimitInformation.LimitFlags |= 0x00000008
        info.BasicLimitInformation.ActiveProcessLimit = 0
        if not self.kernel.SetInformationJobObject(
            self.job, 9, ctypes.byref(info), ctypes.sizeof(info)
        ):
            raise OSError("收窄 Job 成员准入失败")

    def terminated(self, evidence: dict[str, object]) -> bool:
        """先等全部原句柄，再读累计数；总数稳定不等于缺失成员已经终止。"""
        if self._completion_port is not None:
            counts, port_error = self._completion_port.diagnostics()
            evidence["job_completion_port"] = (
                {**counts, "runtime_error": port_error} if port_error is not None else counts
            )
        elif self._completion_port_start_error is not None:
            evidence["job_completion_port"] = {"startup_error": self._completion_port_start_error}
        if self.error is not None:
            evidence["witness_error"] = self.error
        if self._pending is not None:
            evidence["witness_enumeration_pending"] = {
                "reason": self._pending.reason,
                "attempts": self._pending.attempts,
                "next_capacity": self._pending.capacity,
            }
        else:
            evidence.pop("witness_enumeration_pending", None)
        if self._member_handles_pending:
            evidence["witness_member_handles_pending"] = True
        else:
            evidence.pop("witness_member_handles_pending", None)
        if self.enumeration_retries:
            evidence.update(
                witness_enumeration_retries=self.enumeration_retries,
                witness_enumeration_recoveries=self.enumeration_recoveries,
            )
        states = [self.kernel.WaitForSingleObject(handle, 0) for handle in self.handles.values()]
        if any(state not in (0, _WAIT_TIMEOUT) for state in states):
            raise OSError("Job 成员进程同步状态未知")
        total, active = job_accounting(self.job)
        evidence.update(
            active_processes=active,
            total_processes=total,
            witnessed_processes=len(states),
            signaled_processes=states.count(0),
        )
        return (
            self.error is None
            and self._pending is None
            and not self._member_handles_pending
            and total == len(states)
            and active == 0
            and all(state == 0 for state in states)
        )

    def close(self) -> None:
        """仅关自有同步句柄，既不触碰进程也不改变 Job 归属。"""
        if self._completion_port is not None:
            self._completion_port.close()
        for handle in self.handles.values():
            self.kernel.CloseHandle(handle)
        self.handles.clear()
