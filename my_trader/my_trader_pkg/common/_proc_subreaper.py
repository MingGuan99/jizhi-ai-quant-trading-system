"""Linux 宿主 PID 域内的子树守护叶子；公开创建仍由 proc_util 暴露。

独立 subreaper 收养本次目标的孤儿后代。监督者死亡通过原 pidfd 观察；
回收只向经再次确认的直接子进程 pidfd 发信号，不按进程名或裸 PID 扩面。
依据：PR_SET_CHILD_SUBREAPER(2)、pidfd_open(2)、pidfd_send_signal(2)、waitpid(2)。
"""

from __future__ import annotations

import ctypes
import logging
import math
import os
import select
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Unpack

if TYPE_CHECKING:
    from my_trader_pkg.common.proc_util import PopenOptions


def popen_under_subreaper(
    argv: list[str],
    *,
    wall_timeout: float,
    cleanup_timeout: float = 5.0,
    **options: Unpack[PopenOptions],
) -> subprocess.Popen[bytes]:
    """子树先建立独立收养边界再启动；目标继续使用真实宿主 PID。"""
    if sys.platform != "linux" or not hasattr(os, "pidfd_open"):
        raise OSError("宿主 PID 子树守护需要 Linux pidfd/subreaper")
    if not all(math.isfinite(v) and v > 0 for v in (wall_timeout, cleanup_timeout)):
        raise ValueError("子树守护的业务/清理预算必须为有限正数")
    allowed = {
        "cwd",
        "env",
        "stdin",
        "stdout",
        "stderr",
        "bufsize",
        "start_new_session",
        "pass_fds",
        "restore_signals",
    }
    if set(options) - allowed:
        raise ValueError("宿主 PID 守护仅接受环境、目录和标准管道参数")
    parent_fd = os.pidfd_open(os.getpid())
    parent, child = socket.socketpair()
    inherited = tuple(options.get("pass_fds", ()))
    options["pass_fds"] = (*inherited, parent_fd, child.fileno())
    options["start_new_session"] = True
    command = [
        sys.executable,
        "-S",
        "-m",
        __name__,
        str(parent_fd),
        str(child.fileno()),
        str(wall_timeout),
        str(cleanup_timeout),
        ",".join(map(str, inherited)),
        *argv,
    ]
    proc: subprocess.Popen[bytes] | None = None
    try:
        proc = subprocess.Popen(command, **options)
        child.close()
        parent.settimeout(min(5.0, wall_timeout))
        if parent.recv(1) != b"R":
            raise OSError("子树守护未确认 subreaper 就绪，拒绝放行")
        parent.sendall(b"G")
        if parent.recv(1) != b"S":
            raise OSError("子树守护未确认目标创建")
        proc.args = argv
        return proc
    except BaseException:
        if proc is not None:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=cleanup_timeout + 2.0)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
        raise
    finally:
        os.close(parent_fd)
        parent.close()
        child.close()


def _children(deadline: float) -> set[int]:
    """只筛内核 PPid 明确指向当前守护者的孩子，最终排空仍以 ECHILD 为准。"""
    owned = set()
    for entry in Path("/proc").iterdir():
        if time.monotonic() >= deadline:
            raise TimeoutError("子进程归属核验耗尽预算")
        if not entry.name.isdecimal():
            continue
        try:
            fields = (entry / "stat").read_text(errors="replace").rsplit(")", 1)[1].split()
            if int(fields[1]) == os.getpid():
                owned.add(int(entry.name))
        except (OSError, IndexError, ValueError):
            # 枚举与读取之间退出是正常竞争；不可见对象从不进入信号目标。
            logging.getLogger(__name__).debug("进程归属读取不可得，等待下一轮", exc_info=True)
    return owned


def _reap(root: subprocess.Popen[bytes] | None, deadline: float) -> bool:
    """收尸全部自有孩子；ECHILD 才表示收养范围内已完全排空。"""
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return True
        if pid == 0:
            return False
        if root is not None and pid == root.pid:
            root.returncode = os.waitstatus_to_exitcode(status)
        if time.monotonic() >= deadline:
            return False


def _kill_direct_children(deadline: float) -> None:
    for pid in _children(deadline):
        if time.monotonic() >= deadline:
            raise TimeoutError("自有子树终止耗尽预算")
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            logging.getLogger(__name__).debug("子进程已退出，等待下一轮收尸")
            continue
        try:
            # 枚举后先固定原身份，再核仍属自己的孩子，拒绝 PID 复用扩面。
            if pid in _children(deadline):
                try:
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                except ProcessLookupError:
                    logging.getLogger(__name__).debug("自有进程已终止，等待收尸")
                    continue
        finally:
            os.close(fd)


def _drain(root: subprocess.Popen[bytes] | None, budget: float) -> bool:
    deadline = time.monotonic() + budget
    while True:
        if _reap(root, deadline):
            return True
        try:
            _kill_direct_children(deadline)
        except Exception:
            logging.getLogger(__name__).warning("自有子树回收未完成，保留有限重试", exc_info=True)
        if time.monotonic() >= deadline:
            return _reap(root, deadline)
        select.select([], [], [], min(0.01, max(0.0, deadline - time.monotonic())))


def main() -> int:
    parent_fd, control_fd, wall, cleanup, inherited, *argv = sys.argv[1:]
    parent_handle = int(parent_fd)
    cleanup_budget = float(cleanup)
    deadline = time.monotonic() + float(wall)
    root: subprocess.Popen[bytes] | None = None
    stopping = False

    def stop(_number: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(number, stop)
    # 业务预算同时由单调期限和信号标记约束；所有控制等待另有有限超时。
    signal.setitimer(signal.ITIMER_REAL, float(wall))
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl.argtypes = [
            ctypes.c_int,
            ctypes.c_ulong,
            ctypes.c_ulong,
            ctypes.c_ulong,
            ctypes.c_ulong,
        ]
        libc.prctl.restype = ctypes.c_int
        if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
            raise OSError(ctypes.get_errno(), "无法建立子树收养边界")
        if int(os.readlink("/proc/self")) != os.getpid():
            raise OSError("宿主 PID 守护要求 /proc 与当前 PID 域一致")
        _children(deadline)  # 就绪前验证进程归属视图可读，失败时目标尚未启动。
        with socket.socket(fileno=int(control_fd)) as control:
            control.settimeout(min(5.0, float(wall)))
            if select.select([parent_handle], [], [], 0)[0] or stopping:
                raise OSError("监督者已退出，不启动目标")
            control.sendall(b"R")
            if control.recv(1) != b"G":
                raise OSError("监督者没有放行目标")
            if select.select([parent_handle], [], [], 0)[0] or stopping:
                raise OSError("监督者已退出，不启动目标")
            root = subprocess.Popen(
                argv,
                pass_fds=tuple(int(fd) for fd in inherited.split(",") if fd),
                start_new_session=True,
            )
            control.sendall(b"S")
        while not stopping:
            _reap(root, deadline)
            if root.returncode is not None:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0 or select.select([parent_handle], [], [], min(0.05, remaining))[0]:
                stopping = True
        code = root.returncode if root.returncode is not None else 124
    except BaseException as exc:
        print(
            f"子树守护失败，执行自有子树回收: {type(exc).__name__}: {exc}",
            file=sys.stderr,
            flush=True,
        )
        code = 1
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        os.close(parent_handle)
        drained = _drain(root, cleanup_budget)
    if not drained:
        print("子树守护清理预算耗尽，未确认排空", file=sys.stderr, flush=True)
        return 1
    if code < 0:
        # 目标由信号终止时，Popen 仍应看到相同负返回码，不能变成模256的假退出码。
        signal.signal(-code, signal.SIG_DFL)
        signal.raise_signal(-code)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
