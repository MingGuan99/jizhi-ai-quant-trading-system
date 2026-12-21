"""线程安全懒加载单例工厂

消除散落在 project_name/config_manager、risk_rule_engine、fat_finger_guard、
net_exposure_guard、compliance_limits、sector_exposure_guard、liquidity_risk_monitor、
engine_position_guard、investment_restrictions 中重复实现的双检锁单例模式。

使用方式::

    from my_trader_pkg.common.singleton import threadsafe_lazy

    get_guard = threadsafe_lazy(lambda: SomeGuard(param=42))
    guard = get_guard()
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import TypeVar

_logger = logging.getLogger(__name__)

T = TypeVar("T")


def threadsafe_lazy(factory: Callable[[], T]) -> Callable[[], T]:
    _instance: T | None = None
    _lock = threading.Lock()

    def get() -> T:
        nonlocal _instance
        if _instance is None:
            with _lock:
                if _instance is None:
                    _instance = factory()
        return _instance

    return get


def threadsafe_lazy_with_shutdown(
    factory: Callable[[], T],
    shutdown: Callable[[T], None] | None = None,
) -> tuple[Callable[[], T], Callable[[], None]]:
    _instance: T | None = None
    _lock = threading.Lock()

    def get() -> T:
        nonlocal _instance
        if _instance is None:
            with _lock:
                if _instance is None:
                    _instance = factory()
        return _instance

    def reset() -> None:
        nonlocal _instance
        with _lock:
            if _instance is not None:
                if shutdown is not None:
                    try:
                        shutdown(_instance)
                    except Exception:
                        _logger.exception("shutdown 回调异常（已忽略，继续清理）")
                _instance = None

    return get, reset


__all__ = ["threadsafe_lazy", "threadsafe_lazy_with_shutdown"]
