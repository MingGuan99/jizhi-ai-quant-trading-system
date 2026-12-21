"""trace_id 上下文与日志注入（R-18）

把 IPC 命令上携带的 ``trace_id`` 通过 :class:`contextvars.ContextVar` 贯穿到
该命令异步链路的全部日志、审计、子任务，让一次「下单 → 风控 → 撮合回报 → 持仓更新」
能在 Grafana / 日志聚合里靠同一个 8 位 hex 关联.

接口
----
:func:`set_trace_id` / :func:`get_trace_id` / :func:`use_trace_id` 上下文管理器.

:class:`TraceIdLogFilter` 一旦 ``logging.getLogger().addFilter(...)`` 安装，所有
``LogRecord`` 都会带上 ``trace_id`` 属性.配合下面格式串：

    %(asctime)s [%(levelname)s] [%(trace_id)s] %(name)s: %(message)s

会得到 ``... [INFO] [3f9ab1c2] bridge: 已下单 ...`` 这种行.

asyncio Task 默认会拷贝一份父协程的 contextvar 副本，所以无须手动传播；
唯一例外是 ``loop.run_in_executor`` —— 见 :func:`run_in_executor_with_trace`.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

_logger = logging.getLogger(__name__)

_trace_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("trace_id", default=None)
_DEFAULT_TRACE = "--------"


def get_trace_id() -> str | None:
    return _trace_id_var.get()


def get_trace_id_or(default: str = "") -> str:
    """C-17 修复：统一 trace_id 获取 + fallback.

    消除 client_lifecycle.py / ipc_dispatcher.py 等处的
    ``try: from tracing import get_trace_id; ... except: ...`` 重复模式.
    """
    try:
        tid = _trace_id_var.get()
        return tid if tid is not None else default
    except Exception:
        _logger.debug(
            "get_trace_id_or: ContextVar 获取异常，返回 default=%r", default, exc_info=True
        )
        return default


_trace_counter = 0


def new_trace_id() -> str:
    """C-16 修复：trace_id 生成的唯一权威源.

    旧实现分散在 ``ipc/messages.py:new_trace_id()``，与 ``tracing.py``
    的 ContextVar 传播脱节。统一后，生成和传播在同一模块内管理.

    混入进程内递增计数器，避免 Windows 上 ``time.monotonic_ns()`` 分辨率
    不足导致两次紧邻调用生成相同 ID.
    """
    global _trace_counter
    _trace_counter += 1
    ts = time.monotonic_ns() & 0xFFFFFFFFFFFFFFFF
    seq = _trace_counter & 0xFFFFFFFFFFFFFFFF
    return f"{(ts ^ (seq * 2654435761)) & 0xFFFFFFFFFFFFFFFF:016x}"


_RUN_TRACE_PREFIX = "btr-"


def new_run_trace_id() -> str:
    """回测 run_trace_id 唯一工厂。必须保留 ``btr-`` + 12 hex，勿改走 ``new_trace_id``。"""
    return f"{_RUN_TRACE_PREFIX}{uuid.uuid4().hex[:12]}"


def set_trace_id(trace_id: str | None) -> contextvars.Token:
    """直接覆盖（一般在 IPC 入口、HTTP 中间件用）.返回 token 用于 reset."""
    return _trace_id_var.set(trace_id)


def reset_trace_id(token: contextvars.Token) -> None:
    _trace_id_var.reset(token)


@contextmanager
def use_trace_id(trace_id: str | None) -> Iterator[str | None]:
    """``with use_trace_id(tid):`` —— 退出时自动 reset."""
    token = _trace_id_var.set(trace_id)
    try:
        yield trace_id
    finally:
        _trace_id_var.reset(token)


class TraceIdLogFilter(logging.Filter):
    """给每个 LogRecord 附加 ``record.trace_id``（若未设则填占位）."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.trace_id = _trace_id_var.get() or _DEFAULT_TRACE
        return True


def install_log_filter(logger: logging.Logger | None = None) -> TraceIdLogFilter:
    """对根 logger 注入过滤器.重复安装是幂等的（按类型去重）."""
    target = logger or logging.getLogger()
    for f in target.filters:
        if isinstance(f, TraceIdLogFilter):
            return f
    flt = TraceIdLogFilter()
    target.addFilter(flt)
    # 也注入到所有已存在的 handler，避免 propagate=False 子 logger 漏掉
    for h in target.handlers:
        if not any(isinstance(f, TraceIdLogFilter) for f in h.filters):
            h.addFilter(flt)
    return flt


async def run_in_executor_with_trace(
    loop: asyncio.AbstractEventLoop,
    executor: Any,
    fn: Callable[..., Any],
    /,
    *args: Any,
    **kwargs: Any,
) -> Any:
    """``loop.run_in_executor`` 不会自动拷贝 contextvar，这里手动包一层."""
    tid = get_trace_id()

    def _runner() -> None:
        if tid is None:
            return fn(*args, **kwargs)
        with use_trace_id(tid):
            return fn(*args, **kwargs)

    return await loop.run_in_executor(executor, _runner)


__all__ = [
    "TraceIdLogFilter",
    "get_trace_id",
    "get_trace_id_or",
    "install_log_filter",
    "new_run_trace_id",
    "new_trace_id",
    "reset_trace_id",
    "run_in_executor_with_trace",
    "set_trace_id",
    "use_trace_id",
]
