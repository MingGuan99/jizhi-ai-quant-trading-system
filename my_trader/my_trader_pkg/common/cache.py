"""通用缓存工具（架构收敛: A14）.

统一 ``execution_shared.py`` 中两个独立的缓存系统
（``_shared_price_cache`` / ``_shared_quantity_cache``）为泛型 ``TtlCache``，
提供一致的 TTL 淘汰 + LRU 容量限制.

P04 重构（2026-05-07）：增强 TtlCache 以支持 `get_or_compute` 原子操作，
消除调用方仍需手写双重检查的模式.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Hashable
from typing import Generic, TypeVar

T = TypeVar("T")


class TtlCache(Generic[T]):
    """带 TTL 和 LRU 容量限制的通用缓存.

    线程安全，基于 OrderedDict + timestamp 实现简单的 TTL 淘汰.
    默认开启 EVICT_N_WORST 策略：容量满时先清过期条目，
    仍溢出则 Evict 最旧的 N 个条目.
    """

    def __init__(self, maxsize: int = 4096, ttl: float = 3600.0) -> None:
        self._store: OrderedDict[Hashable, tuple[T, float]] = OrderedDict()
        self._lock = threading.Lock()
        self._maxsize = maxsize
        self._ttl = ttl

    def get(self, key: Hashable) -> T | None:
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            value, ts = entry
            if now - ts > self._ttl:
                del self._store[key]
                return None
            self._store.move_to_end(key)
            return value

    def set(self, key: Hashable, value: T) -> None:
        now = time.monotonic()
        with self._lock:
            self._store[key] = (value, now)
            self._store.move_to_end(key)
            self._evict(now)

    def get_or_compute(self, key: Hashable, factory: Callable[[], T]) -> T:
        """原子 "获取或计算" 操作 — 消除双重检查样板.

        若 key 命中且未过期，直接返回缓存值；
        否则在锁内调用 factory() 计算新值、写入缓存并返回.

        .. WARNING::
            ``factory`` 在持有 ``self._lock`` 期间执行，因此 **必须是 CPU-only 快速操作**，
            绝不能做网络 I/O、数据库查询、文件读写或任何可能阻塞的调用。
            否则将阻塞同一 ``TtlCache`` 实例上所有其他线程的 ``get`` / ``set`` /
            ``get_or_compute`` 调用，造成全局卡顿。
        """
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is not None:
                value, ts = entry
                if now - ts <= self._ttl:
                    self._store.move_to_end(key)
                    return value
                del self._store[key]
            value = factory()
            self._store[key] = (value, now)
            self._store.move_to_end(key)
            self._evict(now)
            return value

    def remove(self, key: Hashable) -> None:
        with self._lock:
            self._store.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._store)

    @property
    def maxsize(self) -> int:
        return self._maxsize

    @maxsize.setter
    def maxsize(self, value: int) -> None:
        with self._lock:
            self._maxsize = value

    @property
    def ttl(self) -> float:
        return self._ttl

    @ttl.setter
    def ttl(self, value: float) -> None:
        with self._lock:
            self._ttl = value

    def items(self) -> list[tuple[Hashable, T]]:
        """返回所有未过期条目的 (key, value) 快照（线程安全）."""
        now = time.monotonic()
        with self._lock:
            return [(k, v) for k, (v, ts) in self._store.items() if now - ts <= self._ttl]

    def _evict(self, now: float) -> None:
        if len(self._store) <= self._maxsize:
            return
        expired = [k for k, (_, ts) in self._store.items() if now - ts > self._ttl]
        for k in expired:
            del self._store[k]
        while len(self._store) > self._maxsize and self._store:
            self._store.popitem(last=False)


__all__ = ["TtlCache"]
