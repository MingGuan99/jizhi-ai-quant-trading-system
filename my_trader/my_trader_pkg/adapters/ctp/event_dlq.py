"""CTP NT 事件死信队列(M1b)— 失败的 ``generate_*`` 事件入队 + 指数退避重试.

``CtpExecutionClient`` 发 NT 执行事件(``generate_order_accepted/filled/...``)若抛异常,
该事件若仅记日志即永久丢失(策略侧无法感知,持仓/资金视图与柜台脱钩)。本模块提供
最小死信队列:失败事件连同 ``retry_fn`` 闭包入队,:func:`nt_events.run_ctp_event_dlq_retry_loop`
周期性按退避重放。

**为何不复用 huaxin ``EventDLQ``**:``adapters.huaxin`` 包 ``__init__`` 在 import 时即
eager import ``.execution`` 等重模块,触发风控配置加载(FatFingerGuard 告警)等副作用;
从 CTP import 任何 huaxin 子模块都会把这些副作用带进 CTP 客户端构造,违背 CTP「不 import
huaxin 子包」隔离原则(见 ``constants.py`` 注释)。authority_sources 未指定 DLQ 权威源,
故此处实现 CTP 私有最小队列(语义同等但刻意精简:无 SQLite 落盘 / 无告警链 / 无算法回灌,
那些是 huaxin 特有)。**纯标准库,不依赖 nautilus / openctp / huaxin。**
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)

# 指数退避台阶(秒):第 n 次重试后等待 _BACKOFF_S[min(n, last)]。
_BACKOFF_S: tuple[float, ...] = (1.0, 5.0, 30.0, 60.0, 300.0)
_DEFAULT_MAX_SIZE = 10000


def _backoff_ns(retry_count: int) -> int:
    idx = min(retry_count, len(_BACKOFF_S) - 1)
    return int(_BACKOFF_S[idx] * 1_000_000_000)


class CtpEventDLQ:
    """线程安全的 CTP NT 事件死信队列(内存,进程内)。

    时间以纳秒注入(``now_ns``),不在内部读时钟 —— 便于单测确定性。
    """

    def __init__(self, max_size: int = _DEFAULT_MAX_SIZE) -> None:
        self._queue: deque[dict[str, Any]] = deque()
        self._lock = threading.Lock()
        self._max_size = max(1, int(max_size))
        self._total_enqueued = 0
        self._total_done = 0
        self._total_dropped = 0

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._queue)

    def enqueue(
        self,
        *,
        event_type: str,
        client_order_id: str,
        payload: dict[str, Any],
        error: str,
        retry_fn: Callable[[], None] | None = None,
        now_ns: int = 0,
    ) -> None:
        """入队一条失败事件;容量溢出时丢弃最旧(并计 dropped)。"""
        entry = {
            "event_type": event_type,
            "client_order_id": client_order_id,
            "payload": payload,
            "error": error,
            "retry_fn": retry_fn,
            "retry_count": 0,
            "next_retry_ns": int(now_ns) + _backoff_ns(0),
        }
        with self._lock:
            self._queue.append(entry)
            self._total_enqueued += 1
            while len(self._queue) > self._max_size:
                self._queue.popleft()
                self._total_dropped += 1
        logger.warning(
            "CTP NT 事件入死信队列:type=%s coid=%s error=%s size=%d",
            event_type,
            client_order_id,
            error,
            self.size,
        )

    def pop_due(self, now_ns: int, max_items: int = 100) -> list[dict[str, Any]]:
        """取出并移除所有 ``next_retry_ns <= now_ns`` 的到期 entry(至多 max_items 条)。"""
        due: list[dict[str, Any]] = []
        with self._lock:
            remaining: deque[dict[str, Any]] = deque()
            while self._queue:
                entry = self._queue.popleft()
                if len(due) < max_items and int(entry.get("next_retry_ns", 0)) <= int(now_ns):
                    due.append(entry)
                else:
                    remaining.append(entry)
            self._queue = remaining
        return due

    def requeue(self, entry: dict[str, Any], now_ns: int = 0) -> None:
        """重试失败 → 退避后重新入队(retry_count += 1)。"""
        entry["retry_count"] = int(entry.get("retry_count", 0)) + 1
        entry["next_retry_ns"] = int(now_ns) + _backoff_ns(entry["retry_count"])
        with self._lock:
            self._queue.append(entry)

    def mark_done(self, entry: dict[str, Any]) -> None:
        """重试成功(entry 已被 pop_due 移除,这里仅计数)。"""
        with self._lock:
            self._total_done += 1

    def mark_dropped(self, entry: dict[str, Any], reason: str) -> None:
        """达上限/无法重试 → 丢弃(entry 已被 pop_due 移除,这里仅计数)。"""
        with self._lock:
            self._total_dropped += 1
        logger.critical(
            "CTP NT 事件从死信队列丢弃:type=%s coid=%s reason=%s",
            entry.get("event_type"),
            entry.get("client_order_id"),
            reason,
        )

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "size": len(self._queue),
                "enqueued": self._total_enqueued,
                "done": self._total_done,
                "dropped": self._total_dropped,
            }


__all__ = ["CtpEventDLQ"]
