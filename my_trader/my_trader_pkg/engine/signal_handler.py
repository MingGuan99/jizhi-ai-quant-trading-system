"""Engine 进程信号处理与 PID 管理.

从 run_engine_with_node.py 拆出的模块，负责：
- PID 文件管理（stale 检测、写入、清理）
- 信号处理（SIGINT/SIGTERM 优雅停机）
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from pathlib import Path

import psutil

from my_trader_pkg.common import singleflight
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)


#: 引擎入口命令行标记（身份判据锚点；与 ``stack_watchdog.engine_alive`` /
#: ``process_guard`` 同源 —— 三处都认 ``run_hft_engine``）。
_ENGINE_CMDLINE_MARKERS: tuple[str, ...] = ("run_hft_engine", "run_engine_with_node")


def _looks_like_engine(pid: int) -> bool:
    """命令行身份：**探得到且明显不是本引擎** ⇒ False；探不到 ⇒ True（保守按活）。

    2026-09-28 审计 P3-1：pid 号被无关进程复用后，只比号会把引擎挡在门外
    （``write_engine_pid`` 抛「PID=X 仍存活，拒绝覆盖」⇒ 引擎起不来）。这里只做
    「更少误判存活」，**不放宽**「活引擎被覆盖」：真正的独占权威是
    ``singleflight`` 的引擎所有权 OS 文件锁，本函数只服务于拿到锁之后对陈旧
    pid 文本的判读；探不到命令行（权限不足/进程刚退出/测试替身）一律保守按活。
    """
    try:
        cmdline = psutil.Process(pid).cmdline()
    except Exception as exc:  # 探测面任何异常都按「缺证」保守处理（BLE001 未启用，noqa 属惰性已摘）
        del exc
        return True
    if not cmdline:
        return True  # 空命令行（内核线程 / 受限查询）⇒ 不得据此判死
    text = " ".join(cmdline)
    return any(marker in text for marker in _ENGINE_CMDLINE_MARKERS)


def _pid_is_alive(pid: int) -> bool:
    """跨平台进程存活探测（无副作用）.

    ``os.kill(pid, 0)`` 在 POSIX 上是纯存活探测，但在 Windows 上 ``os.kill``
    会把除 CTRL_C_EVENT / CTRL_BREAK_EVENT 之外的任何信号都当作
    ``TerminateProcess`` 处理——信号 0 会以退出码 0 直接终止目标进程。
    引擎误双开时，旧实现会把正在实盘交易的旧进程静默杀掉。改用
    ``psutil.pid_exists``（psutil 为本项目强制依赖）做纯查询，不产生副作用。

    2026-09-28（审计 P3-1）：号在之后再判**命令行身份**（``_looks_like_engine``）
    —— pid 复用给无关进程时判死，避免「陈旧 PID 文件 + 被复用的号」把引擎永久拒启。
    身份层只作用于**他人** pid：本进程定义上活着（``pid == os.getpid()`` 直接短路），
    否则「我在跑但不是引擎」会被自判死（旧钉子 ``test_current_pid_alive`` 即此语义）。
    """
    if pid == os.getpid():
        return True
    if os.name == "nt":
        if not psutil.pid_exists(pid):
            return False
        return _looks_like_engine(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # 进程存在但无权限探测：按存活处理（保留旧行为：告警多实例）。
        return True
    return _looks_like_engine(pid)


def check_stale_pid(pid_file: Path) -> None:
    try:
        if not pid_file.exists():
            return
        old_pid_str = pid_file.read_text().strip()
        if not old_pid_str:
            return
        old_pid = int(old_pid_str)
        if old_pid == os.getpid():
            return
        if _pid_is_alive(old_pid):
            logger.warning(
                f"PID 文件 {pid_file} 指向 PID={old_pid}（进程仍存活或无权限检测），"
                "继续启动可能意味着多实例运行"
            )
        else:
            logger.warning(f"检测到 stale PID 文件: {pid_file} (PID={old_pid} 已不存在)，将覆盖")
            pid_file.unlink(missing_ok=True)
    except (OSError, ValueError) as e:
        logger.debug(f"PID stale 检测异常: {e}")


def write_pid_file(pid_file: Path) -> None:
    """两次启动检查共享同一生命周期所有权；失败传播到最终启动闸。"""
    singleflight.write_engine_pid(
        pid_file,
        holder_alive=_pid_is_alive,
        reservation_token=env_str_raw(singleflight.ENGINE_START_TOKEN_ENV, ""),
    )


def remove_pid_file(pid_file: Path) -> None:
    """run_hft_engine 的 finally 和 atexit 均仅释放本次所有权。"""
    singleflight.release_engine_pid(pid_file)


def install_signal_handlers(shutdown_event: asyncio.Event) -> None:
    import signal

    def _handler(sig: int, _frame: object) -> None:
        sig_name = signal.Signals(sig).name if hasattr(signal, "Signals") else str(sig)
        logger.info(f"收到信号 {sig_name}，触发优雅停机...")
        with contextlib.suppress(RuntimeError):
            shutdown_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(OSError, ValueError):
            signal.signal(sig, _handler)
