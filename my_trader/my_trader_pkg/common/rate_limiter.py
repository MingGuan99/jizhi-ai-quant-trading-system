"""A-12 收敛 (2026-05-09): 滑动窗口限速器公共原语.

历史: 项目内有 4 套独立滑动窗口限速实现 ——
  - 撤单限速 (execution_sender / cancel_phases): 多重约束 (rate / 日计数 / min-interval) + atomic acquire
  - IPC 命令限速 (engine_server): 全局 async lock + 单窗口
  - 条件单创建限速 (conditional_order_handler): 单实例 + 单窗口
  - WS 限速 (web_monitor): 按 user_identity 分桶 + 双窗口边界

各自实现的核心算法相同 (deque/list of timestamps + window cutoff), 差异在外层
domain 逻辑. 本模块只抽核心原语 ``SlidingWindowCounter``, 不替代上层 domain
逻辑 —— 保持各 rate limiter 的特殊语义 (原子 reserve / async / per-key) 仍由
调用方实现, 但底层窗口计数与清理走单一权威实现.

调用姿势::

    from my_trader_pkg.common.rate_limiter import SlidingWindowCounter

    counter = SlidingWindowCounter(window_seconds=10.0, max_count=30)

    # 简单模式: check + record 两步 (调用方自行加锁)
    if counter.would_exceed(now):
        reject()
    else:
        counter.record(now)

    # 原子模式: check + reserve 一步 (内置无锁, 适合调用方已持锁)
    if counter.try_acquire(now):
        do_action()

设计约束:
- 不使用全局锁 / atomic primitive: 限速器是无状态轻类, 由调用方决定锁粒度
- 不依赖 ConfigManager: 让调用方自己读 cfg 后传入 max_count/window, 测试更易构造
- 不持有时间源: 全部 ``now`` 由调用方传入 (复用 client/engine 自己的 monotonic clock)
"""

from __future__ import annotations

import threading
from collections import deque


class SlidingWindowCounter:
    """滑动窗口计数器 —— 4 套限速器共享底层算法.

    Parameters
    ----------
    window_seconds : float
        窗口大小 (秒); ``now - ts > window_seconds`` 的旧时间戳自动清理.
    max_count : int
        窗口内允许的最大事件数; ``len(window) >= max_count`` 即视为超限.

    Attributes
    ----------
    window_seconds, max_count
        构造参数, 可在运行时直接修改 (例如 hot reload 后重置).
    timestamps : Deque[float]
        内部状态; 调用方一般不直接访问, 仅 reserved 给单元测试断言.
    """

    __slots__ = ("_lock", "max_count", "timestamps", "window_seconds")

    def __init__(self, window_seconds: float, max_count: int) -> None:
        self.window_seconds = float(window_seconds)
        self.max_count = int(max_count)
        self.timestamps: deque[float] = deque()
        # BUG-006 修复: try_acquire 的 check + record 须真正原子, 见其 docstring.
        self._lock = threading.Lock()

    def _evict_old(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self.timestamps and self.timestamps[0] < cutoff:
            self.timestamps.popleft()

    def current_count(self, now: float) -> int:
        """先清理过期, 再返回窗口内事件数."""
        self._evict_old(now)
        return len(self.timestamps)

    def would_exceed(self, now: float) -> bool:
        """``True`` 表示再加一条就会超限 (检查不修改状态)."""
        self._evict_old(now)
        return len(self.timestamps) >= self.max_count

    def record(self, now: float) -> None:
        """无条件追加一条时间戳 (清理过期后).

        与 ``would_exceed`` 配套使用时, 调用方需自行保证 check 与 record
        在同一临界区内, 否则会有 TOCTOU race.
        """
        self._evict_old(now)
        self.timestamps.append(now)

    def try_acquire(self, now: float) -> bool:
        """原子 check + record: 未超限则记录并返回 True; 超限则返回 False.

        BUG-006 修复: 内部用 ``threading.Lock`` 保证 check + record 真正原子。
        原 docstring 声称"原子"但实现无锁(由调用方决定是否套外层锁),多线程并发调用时
        多个线程可能同时通过 ``len < max_count`` 检查再各自 append,窗口内超出 ``max_count``。
        改为内部持锁兑现"原子"契约(单线程 / asyncio 场景锁未竞争,开销可忽略)。
        """
        with self._lock:
            self._evict_old(now)
            if len(self.timestamps) >= self.max_count:
                return False
            self.timestamps.append(now)
            return True

    def reset(self) -> None:
        """清空所有时间戳 (运维介入或 hot reload 时使用)."""
        self.timestamps.clear()


__all__ = ["SlidingWindowCounter"]
