"""Linux 有限作业的内核归属叶子；公开执行入口仍为 proc_util。

PID namespace 的 init 退出时，内核终止并等待该 namespace 的全部后代，
包括另建 session 的进程。持有 init 的 pidfd，不能用进程组清零冒充此证明。
依据：pid_namespaces(7)、PR_SET_PDEATHSIG(2)、unshare(1) --kill-child。
"""

from __future__ import annotations

import ctypes
import json
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Unpack

if TYPE_CHECKING:
    from my_trader_pkg.common.proc_util import PopenOptions


def host_process_id() -> int:
    """保留 host /proc，使收据 PID 与 psutil 查询在嵌套 namespace 中同属一个域。"""
    return int(os.readlink("/proc/self"))


def pidfd_host_id(descriptor: int) -> int:
    """从保留的 host procfs 复核原 pidfd，防止同层兄弟 namespace 的 PID 别名。"""
    for line in Path(f"/proc/self/fdinfo/{descriptor}").read_text().splitlines():
        if line.startswith("Pid:"):
            return int(line.split()[1])
    raise OSError("原 pidfd 缺少 host PID 身份")


def visible_process_id(host_pid: int) -> int:
    """把规范 host PID 映射到当前 namespace；不可见目标保持未知，不能判死。"""

    def ids(path: str) -> list[int]:
        for line in Path(path).read_text().splitlines():
            if line.startswith("NSpid:"):
                return [int(v) for v in line.split()[1:]]
        raise OSError("缺少 PID namespace 身份信息")

    own = ids("/proc/self/status")
    try:
        target = ids(f"/proc/{host_pid}/status")
    except FileNotFoundError as exc:
        raise ProcessLookupError(host_pid) from exc
    if len(target) < len(own):
        raise PermissionError("目标不在当前 PID namespace 的可见域")
    return target[len(own) - 1]


def _signaled(fd: int) -> bool:
    return bool(select.select([fd], [], [], 0)[0])


def open_host_pidfd(host_pid: int) -> int:
    """只为规范宿主身份打开原句柄；局部不可见不等于宿主目标已退出。"""
    try:
        descriptor = os.pidfd_open(visible_process_id(host_pid))
    except ProcessLookupError:
        try:
            Path(f"/proc/{host_pid}/status").read_text()
        except FileNotFoundError as exc:
            raise ProcessLookupError(host_pid) from exc
        raise PermissionError("宿主进程仍存在，但当前 namespace 无法打开原句柄") from None
    try:
        if pidfd_host_id(descriptor) != host_pid:
            raise PermissionError("原 pidfd 与规范宿主身份不符")
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


class OwnedNamespaceWitness:
    """握手时固定 namespace init 原 pidfd；init 真退出才是整树收口。"""

    def __init__(self, host_pid: int, namespace: str) -> None:
        actual = os.readlink(f"/proc/{host_pid}/ns/pid")
        if actual != namespace or actual == os.readlink("/proc/self/ns/pid"):
            raise OSError("子进程没有进入独占 PID namespace")
        self.pidfd = open_host_pidfd(host_pid)
        self.namespace_fd = -1
        try:
            self.namespace_fd = os.open(f"/proc/{host_pid}/ns/pid", os.O_RDONLY)
            if os.readlink(f"/proc/{host_pid}/ns/pid") != namespace:
                raise OSError("namespace 原进程身份已改变")
        except BaseException:
            self.close()
            raise
        self.namespace = namespace
        self.host_pid = host_pid
        self.error: str | None = None
        self.requested = False

    def observe(self) -> None:
        """namespace fd 和 init pidfd 已固定；后代由内核自动归属，无 PID 采样窗口。"""
        os.fstat(self.namespace_fd)

    def seal_births(self) -> None:
        """终止 init 进入内核 zap 阶段；结束时新生和逃逸 session 均不可残留。"""
        self._kill_init()

    def _kill_init(self) -> None:
        try:
            signal.pidfd_send_signal(self.pidfd, signal.SIGKILL)
        except ProcessLookupError:
            if not _signaled(self.pidfd):
                raise
        self.requested = True

    def terminate(self) -> bool:
        self._kill_init()
        return self.requested

    def terminated(self, evidence: dict[str, object]) -> bool:
        drained = _signaled(self.pidfd)
        evidence.update(
            namespace=self.namespace,
            namespace_init_host_pid=self.host_pid,
            namespace_init_terminated=drained,
        )
        if self.error is not None:
            evidence["witness_error"] = self.error
        if drained:
            evidence["active_processes"] = 0
        return drained and self.error is None

    def close(self) -> None:
        for name in ("pidfd", "namespace_fd"):
            fd = getattr(self, name)
            if fd >= 0:
                os.close(fd)
                setattr(self, name, -1)


def popen_in_namespace(
    argv: list[str], *, startup_timeout: float, **options: Unpack[PopenOptions]
) -> tuple[subprocess.Popen, OwnedNamespaceWitness]:
    """先建立 namespace、固定原 init 句柄，再允许目标命令执行。"""
    unshare = shutil.which("unshare")
    if sys.platform != "linux" or unshare is None or not hasattr(os, "pidfd_open"):
        raise OSError("严格有限作业需要 Linux PID namespace、unshare 和 pidfd")
    if options.get("shell") or options.get("preexec_fn") is not None:
        raise ValueError("namespace 执行不接受 shell/preexec_fn")
    parent, child = socket.socketpair()
    options["pass_fds"] = (*options.get("pass_fds", ()), child.fileno())
    command = [
        sys.executable,
        "-S",
        "-m",
        __name__,
        "launcher",
        str(os.getpid()),
        unshare,
        "--user",
        "--map-root-user",
        "--pid",
        "--fork",
        "--kill-child=SIGKILL",
        sys.executable,
        "-S",
        "-m",
        __name__,
        "init",
        str(child.fileno()),
        *argv,
    ]
    proc: subprocess.Popen | None = None
    witness: OwnedNamespaceWitness | None = None
    try:
        proc = subprocess.Popen(command, **options)
        child.close()
        parent.settimeout(min(30.0, max(0.001, startup_timeout)))
        raw = bytearray()
        while b"\n" not in raw:
            part = parent.recv(4096)
            if not part or len(raw) + len(part) > 4096:
                raise OSError("namespace 身份握手缺失或超限，目标命令未放行")
            raw.extend(part)
        payload = json.loads(raw)
        witness = OwnedNamespaceWitness(payload["host_pid"], payload["namespace"])
        parent.sendall(b"G")
        proc.args = argv
        return proc, witness
    except BaseException:
        try:
            if witness is not None:
                witness.terminate()
        finally:
            if witness is not None:
                witness.close()
            if proc is not None:
                if proc.poll() is None:
                    proc.kill()
                try:
                    proc.wait(timeout=5)
                finally:
                    for stream in (proc.stdin, proc.stdout, proc.stderr):
                        if stream is not None:
                            stream.close()
        raise
    finally:
        parent.close()
        child.close()


def main() -> None:
    mode, *args = sys.argv[1:]
    if mode == "launcher":
        expected_parent, executable, *command = args
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl.argtypes = [
            ctypes.c_int,
            ctypes.c_ulong,
            ctypes.c_ulong,
            ctypes.c_ulong,
            ctypes.c_ulong,
        ]
        libc.prctl.restype = ctypes.c_int
        if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "无法建立宿主退出连坐")
        if os.getppid() != int(expected_parent):
            raise OSError("监督者已退出，拒绝启动目标")
        os.execv(executable, [executable, *command])  # nosec B606 —— 受控 launcher 原位执行已解析 unshare，无 shell
    elif mode == "init":
        descriptor, executable, *command = args
        if os.getpid() != 1:
            raise OSError("目标未处于 PID namespace init")
        with socket.socket(fileno=int(descriptor)) as control:
            # 父进程默认超时会使传入 fd 非阻塞；重新包装不会清除该内核标志。
            control.setblocking(True)
            payload = {"host_pid": host_process_id(), "namespace": os.readlink("/proc/self/ns/pid")}
            control.sendall(json.dumps(payload, allow_nan=False).encode() + b"\n")
            if control.recv(1) != b"G":
                raise OSError("监督者未确认原生归属，拒绝执行")
        os.execvp(executable, [executable, *command])  # nosec B606 —— 握手确认归属后执行调用方 argv，无 shell 或字符串拼接
    else:
        raise ValueError("未知的 namespace 启动阶段")


if __name__ == "__main__":
    main()
