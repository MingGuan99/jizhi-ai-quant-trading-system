"""IPC socket 公共工具（架构收敛: A2 + A10 + C-14）.

统一 ``_enable_tcp_nodelay``、``_runtime_dir``、``default_strategy_socket_path``、
``build_ipc_retry_policy``，消除各 IPC client 中重复的退避构造逻辑.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
import sys
import tempfile

from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.env_utils import env_int, env_str

logger = logging.getLogger(__name__)

_IS_WINDOWS = sys.platform.startswith("win")

DEFAULT_IPC_RECONNECT_BACKOFF: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 15.0)


def build_ipc_retry_policy(
    backoff: tuple[float, ...] | list[float],
    *,
    max_attempts: int = 100,
) -> RetryPolicy:
    """从退避序列构造统一的 RetryPolicy（C-14 收敛）.

    Parameters
    ----------
    backoff
        退避延迟序列，如 ``(1.0, 2.0, 4.0, 8.0, 15.0)``.
        空序列回落到默认值.
    max_attempts
        最大重试次数；IPC 场景默认 100（近似无限重连）.

    Returns
    -------
    RetryPolicy
        统一 jitter / max cap 行为的退避策略.
    """
    if not backoff:
        backoff = list(DEFAULT_IPC_RECONNECT_BACKOFF)
    _base = backoff[0] if backoff else 1.0
    _max_delay = backoff[-1] if backoff else 15.0
    _factor = 2.0
    if len(backoff) >= 2 and backoff[0] > 0:
        _factor = (backoff[-1] / backoff[0]) ** (1.0 / max(len(backoff) - 1, 1))
    return RetryPolicy(
        max_attempts=max_attempts,
        base_delay=_base,
        backoff_factor=_factor,
        max_delay=_max_delay,
        jitter=True,
    )


def _enable_tcp_nodelay(writer: asyncio.StreamWriter) -> None:
    """对接 TCP socket 关 Nagle，UDS 场景静默忽略.

    Why: Windows TCP 回环 + Nagle + DelayedAck → 间歇请求 RTT ~40ms 死锁.
    Engine ↔ Web / Engine ↔ Worker 的命令通道是典型的低频请求场景，必须关闭.
    Nagle 由两端独立决定，单端禁用只解决半边问题.
    """
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    with contextlib.suppress(OSError, AttributeError):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def _runtime_dir() -> str:
    """跨平台的运行时目录，用于放置 Unix Domain Socket 文件.

    Linux: ``$XDG_RUNTIME_DIR`` 或 ``/run/user/<uid>``
    Windows: ``tempfile.gettempdir()``
    """
    if _IS_WINDOWS:
        return tempfile.gettempdir()
    xdg = env_str("XDG_RUNTIME_DIR")
    if xdg:
        return xdg
    try:
        uid = os.getuid()
    except AttributeError:
        return tempfile.gettempdir()
    fallback = f"/run/user/{uid}"
    if os.path.isdir(fallback):
        return fallback

    # SEC-12 fix: 优先使用项目目录 data/runtime/，避免 fallback 到全局可写的 /tmp
    try:
        from pathlib import Path

        _project_runtime = Path(__file__).resolve().parent.parent.parent / "data" / "runtime"
        _project_runtime.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(str(_project_runtime), 0o700)
        if os.access(str(_project_runtime), os.W_OK):
            logger.info(
                "XDG_RUNTIME_DIR not set; /run/user/%d missing. Using project runtime dir: %s",
                uid,
                _project_runtime,
            )
            return str(_project_runtime)
    except Exception:
        logger.debug("socket_utils: 项目 runtime 目录不可用, 退回临时目录: %r", uid, exc_info=True)

    logger.warning(
        "XDG_RUNTIME_DIR not set; /run/user/%d missing; project data/runtime/ unavailable. "
        "Falling back to tempfile.gettempdir() — on shared servers, "
        "ensure XDG_RUNTIME_DIR is configured for socket isolation.",
        uid,
    )
    return tempfile.gettempdir()


def default_strategy_socket_path() -> str:
    """Worker / Server 端共享的默认 strategy socket 路径.

    Linux: ``$XDG_RUNTIME_DIR/hx_strategy.sock`` 或 ``/run/user/<uid>/hx_strategy.sock``
    Windows: ``tcp:127.0.0.1:19880``
    """
    if _IS_WINDOWS:
        try:
            from my_trader_pkg.configs import get_config

            port = str(get_config().get_int("ipc.strategy_port", 19880))
        except ImportError:
            port = str(env_int("MT_IPC_STRATEGY_PORT", 19880))
        return f"tcp:127.0.0.1:{port}"
    return os.path.join(_runtime_dir(), "hx_strategy.sock")


# P2-03 修复 (2026-06-12): _parse_tcp_path 从 strategy_client/strategy_server
# 重复定义中提取到 socket_utils，消除"同语义双实现"。
def parse_tcp_path(path: str) -> tuple[str, int]:
    """Windows 下把 socket_path 解析为 host/port.

    约定：``tcp:127.0.0.1:19880`` 或 ``19880`` 或 ``127.0.0.1:19880``.
    非 TCP 格式（如 Unix socket 文件路径）会抛出 ValueError，
    避免 Windows 盘符 ``C:`` 被误判为 host:port 分隔符.
    """
    path = path.removeprefix("tcp:")
    # 纯 port 形式
    if path.isdigit():
        return "127.0.0.1", int(path)
    # host:port 形式 —— port 部分必须是纯数字（排除 Windows 路径含 ``:`` 的情况）
    if ":" in path:
        host, port_str = path.rsplit(":", 1)
        if port_str.isdigit():
            return host or "127.0.0.1", int(port_str)
    raise ValueError(
        f"Invalid Windows TCP socket spec: {path!r} "
        "(use 'tcp:<host>:<port>' or '<host>:<port>' or '<port>')"
    )
