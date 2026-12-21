"""进程级 CPU 卸载工具 —— 把同步重计算从 asyncio 主循环移到独立线程池.

设计要点
--------
- 单例 ThreadPoolExecutor；max_workers 默认 ``os.cpu_count()``，可通过
  环境变量 ``MT_CPU_EXECUTOR_WORKERS`` 覆盖（合法范围 1..32）
- ``run_cpu_bound(func, *args, **kwargs)`` —— async helper，wrap
  ``loop.run_in_executor``；GIL bound 的 Python 计算放进来不会真并行，
  但能避免阻塞主 loop（步 A 主要诉求）
- ``init_cpu_executor()`` 应在进程启动早期调用一次；
  ``shutdown_cpu_executor()`` 在退出时清理（避免 daemon 线程残留）

不在本模块范围
--------------
- 真正 CPU 并行（应使用 ProcessPoolExecutor 或 native 扩展），需要序列化参数
  且与 NT Cache / threading.Lock 不兼容，故步 A 不做
- 单元线程池（每策略一个）—— 简洁性优先，全局共享一个池
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import logging
import os
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")

_EXECUTOR: ThreadPoolExecutor | None = None
_INIT_LOCK = threading.Lock()


def _resolve_max_workers() -> int:
    from my_trader_pkg.configs import get_config  # C-19 修复：使用 configs 权威源

    n = get_config().get_int("cpu_executor.max_workers", 0)
    if 1 <= n <= 32:
        return n
    return max(2, (os.cpu_count() or 4))


def init_cpu_executor(max_workers: int | None = None) -> ThreadPoolExecutor:
    """初始化进程级 CPU 卸载线程池（幂等）."""
    global _EXECUTOR
    with _INIT_LOCK:
        if _EXECUTOR is not None:
            return _EXECUTOR
        n = max_workers if max_workers and max_workers > 0 else _resolve_max_workers()
        _EXECUTOR = ThreadPoolExecutor(
            max_workers=n,
            thread_name_prefix="hx-cpu",
        )
        logger.info("cpu_executor 已初始化（max_workers=%d）", n)
        atexit.register(shutdown_cpu_executor)
        return _EXECUTOR


def get_cpu_executor() -> ThreadPoolExecutor:
    if _EXECUTOR is None:
        return init_cpu_executor()
    return _EXECUTOR


async def run_cpu_bound(func: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    """把同步 callable 卸载到 cpu_executor，await 结果."""
    loop = asyncio.get_running_loop()
    executor = get_cpu_executor()
    if kwargs:

        def _wrapped() -> T:
            return func(*args, **kwargs)

        return await loop.run_in_executor(executor, _wrapped)
    return await loop.run_in_executor(executor, func, *args)


def shutdown_cpu_executor(wait: bool = True) -> None:
    global _EXECUTOR
    with _INIT_LOCK:
        if _EXECUTOR is None:
            return
        ex = _EXECUTOR
        _EXECUTOR = None
    try:
        ex.shutdown(wait=wait, cancel_futures=not wait)
    except Exception:
        # atexit 路径上 logger 的 stream 可能已被 pytest / interpreter 关闭，
        # 此处不再调 logger（避免 ValueError: I/O operation on closed file）.
        logger.debug("线程池关闭失败，按 atexit 尽力而为继续: wait=%r", wait, exc_info=True)
        pass
    else:
        # 同上：解释器退出阶段 stream 可能已 close
        with contextlib.suppress(ValueError, OSError):
            logger.info("cpu_executor 已关闭")
