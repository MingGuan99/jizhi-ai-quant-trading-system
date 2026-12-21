"""有界线程池 —— 从 ``huaxin/data_client.py`` 提取的通用基础设施.

用 ``queue.Queue(maxsize)`` 限制内部排队深度，
避免 ``ThreadPoolExecutor`` 无界队列在极端行情下耗尽内存.

使用方式::

    from my_trader_pkg.common.bounded_executor import BoundedThreadPoolExecutor

    executor = BoundedThreadPoolExecutor(max_workers=2, max_queue_size=10000)
    executor.submit(my_callback, arg1, arg2)
    executor.shutdown()

.. versionadded:: 2026-05-07
    架构收敛审计 D-05 修复：从 ``huaxin/data_client.py`` 提取到 ``common/`` 层,
    供 ``data_client.py`` 与 ``connection_manager.py`` 统一使用, 消除循环依赖.
"""

from __future__ import annotations

import logging
import queue
import threading
from typing import Any, Callable

logger = logging.getLogger(__name__)


class BoundedThreadPoolExecutor:
    """有界线程池，适用于高并发回调场景，避免无界队列导致内存泄漏.

    用 ``queue.Queue(maxsize=N)`` 限制内部排队深度，防止极端行情或
    高频回调下 ``ThreadPoolExecutor`` 的无界队列耗尽内存.

    使用场景
    --------
    - 行情回调跨线程派发（Rust/PyO3 回调 → Python worker 线程消费）
    - 连接状态变更通知等高频、允许丢弃的事件处理
    - 任何「允许在过载时丢弃」的非关键路径任务

    线程安全
    --------
    - ``submit()`` 与 ``shutdown()`` 通过 ``threading.Lock`` 保护关停状态
    - ``queue.Queue`` 本身线程安全，无需额外同步
    - ``submit()`` 可从任意线程调用

    资源管理
    --------
    - 构造时立即创建 ``max_workers`` 个 daemon 线程并阻塞在 ``_queue.get()``
    - 必须调用 ``shutdown()`` 以发送 None 哨兵终止 worker 并回收线程
    - ``shutdown(wait=True)`` 等待每个 worker 最多 5 秒后强制返回
    - 不调用 ``shutdown()`` 则 worker 线程随进程退出而终止（daemon=True）

    与 ``ThreadPoolExecutor`` 的关键差异
    ------------------------------------
    - ``submit()`` 返回 bool 而不是 Future（热路径上不需要 Future 语义）
    - 队列满时静默丢弃，不抛异常（调用方自行统计丢弃计数）
    - ``shutdown`` 时发送 None 哨兵给每个 worker
    - 不支持 ``Future.result()`` / ``Future.add_done_callback`` 等高级语义
    """

    def __init__(
        self,
        max_workers: int,
        max_queue_size: int,
        thread_name_prefix: str = "",
    ):
        self._queue: queue.Queue = queue.Queue(maxsize=max_queue_size)
        self._shutdown = False
        self._shutdown_lock = threading.Lock()
        self._workers: list[threading.Thread] = []
        self._max_workers = max_workers

        for i in range(max_workers):
            t = threading.Thread(
                target=self._worker,
                name=f"{thread_name_prefix}_{i}" if thread_name_prefix else None,
                daemon=True,
            )
            t.start()
            self._workers.append(t)

    def _worker(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                break
            fn, args, kwargs = item
            try:
                fn(*args, **kwargs)
            except Exception:
                logger.exception("[BoundedThreadPoolExecutor] worker task error")

    def submit(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> bool:
        with self._shutdown_lock:
            if self._shutdown:
                raise RuntimeError("executor is shut down")
        try:
            self._queue.put_nowait((fn, args, kwargs))
            return True
        except queue.Full:
            return False

    def shutdown(self, wait: bool = True) -> None:
        with self._shutdown_lock:
            if self._shutdown:
                return
            self._shutdown = True
        for _ in self._workers:
            try:
                self._queue.put(None, timeout=5.0)
            except queue.Full:
                logger.warning("BoundedThreadPoolExecutor shutdown: 队列满超时，worker 可能泄漏")
        if wait:
            for t in self._workers:
                t.join(timeout=5.0)

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def queue_capacity(self) -> int:
        return self._queue.maxsize

    def approx_queue_size(self) -> int:
        return self._queue.qsize()
