"""统一重试策略模块

提供指数退避 + 抖动 (jitter) 的重试策略，供 connection_manager、conditional_orders、
execution 等模块统一使用，消除分散的临时重试实现。

支持同步和异步两套 API::

    from my_trader_pkg.common.retry import RetryPolicy, retry_call, async_retry_call

    policy = RetryPolicy(max_attempts=5, base_delay=1.0, backoff_factor=2.0)

    result = retry_call(risky_func, policy)              # 同步
    result = await async_retry_call(async_func, policy)  # 异步

    @retryable(RetryPolicy(max_attempts=3))
    def fetch_data():
        ...

    @async_retryable(RetryPolicy(max_attempts=3))
    async def fetch_data_async():
        ...
"""

from __future__ import annotations

import asyncio
import functools
import logging
import random
import time
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


@dataclass
class RetryPolicy:
    """指数退避重试策略配置.

    Attributes:
        max_attempts: 最大尝试次数 (含首次调用)
        base_delay:   基础延迟 (秒)
        backoff_factor: 退避因子 (每次乘以此值)
        max_delay:    最大延迟上限 (秒)
        jitter:       是否添加随机抖动 (0-50%)
        min_delay:    延迟下限 (秒)。默认 0 保持既有语义；>0 时在 jitter
                      之后再夹紧，供行情 stale 等「休市防风暴」场景使用。
                      字段放在末尾，避免破坏既有位置参数构造。
    """

    max_attempts: int = 5
    base_delay: float = 1.0
    backoff_factor: float = 2.0
    max_delay: float = 60.0
    jitter: bool = True
    min_delay: float = 0.0

    def delay_for_attempt(self, attempt: int) -> float:
        """计算第 attempt 次重试的延迟（attempt >= 1）.

        R-02 加固：``attempt < 1`` 时 ``factor**(attempt-1)`` 会得到分数
        延迟（甚至 ``factor**(-1) = 1/factor``），违反"指数退避只增不减"
        语义。这里夹紧到 1 并继续计算，调用方传入非法值不再静默退化。
        """
        attempt = max(attempt, 1)
        delay = self.base_delay * (self.backoff_factor ** (attempt - 1))
        delay = min(delay, self.max_delay)
        if self.jitter and delay > 0:
            delay = delay * (0.5 + random.random() * 0.5)
        # min_delay=0 不夹紧：既有负 base_delay / 零延迟用例保持原值。
        if self.min_delay > 0.0:
            delay = max(delay, self.min_delay)
        return delay

    def should_retry(self, attempts_so_far: int) -> bool:
        """判断在已经尝试 ``attempts_so_far`` 次后是否还应当继续重试.

        ``attempts_so_far`` 是"已经做完的尝试次数"——首次调用为 0；
        ``attempts_so_far < max_attempts`` 时返回 True。
        """
        return attempts_so_far < self.max_attempts


DEFAULT_RECONNECT_POLICY = RetryPolicy(
    max_attempts=20,
    base_delay=1.0,
    backoff_factor=1.5,
    max_delay=30.0,
    jitter=True,
)


def retry_call(
    func: Callable[[], T],
    policy: RetryPolicy,
    should_retry: Callable[[Exception], bool] | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
) -> T:
    """使用指定策略重试调用 func.

    Args:
        func: 要重试的可调用对象 (无参数)
        policy: 重试策略
        should_retry: 判断是否应重试给定的异常 (默认对所有异常重试)
        on_retry: 重试回调，接收 (attempt, exception)

    Returns:
        func() 的返回值

    Raises:
        RuntimeError: 超过最大重试次数仍失败
    """
    exc_history: list[Exception] = []
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return func()
        except Exception as exc:
            exc_history.append(exc)
            if should_retry is not None and not should_retry(exc):
                raise
            if attempt >= policy.max_attempts:
                break
            delay = policy.delay_for_attempt(attempt)
            logger.debug(
                "retry attempt %d/%d after %.2fs (error: %s)",
                attempt,
                policy.max_attempts,
                delay,
                exc,
            )
            if on_retry:
                on_retry(attempt, exc)
            time.sleep(delay)

    history_str = "; ".join(f"#{i + 1} {type(e).__name__}: {e}" for i, e in enumerate(exc_history))
    raise RuntimeError(f"retry_call 在 {policy.max_attempts} 次尝试后仍失败: {history_str}")


def retryable(policy: RetryPolicy) -> Callable[..., Any]:
    """装饰器：使函数在抛出异常时自动重试."""

    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return retry_call(lambda: func(*args, **kwargs), policy)

        return wrapper

    return decorator


async def async_retry_call(
    func: Callable[..., Coroutine[Any, Any, T]],
    policy: RetryPolicy,
    *args: Any,
    should_retry: Callable[[Exception], bool] | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
    **kwargs: Any,
) -> T:
    """使用指定策略异步重试调用 func.

    Args:
        func: 返回可等待对象 (coroutine) 的可调用对象
        policy: 重试策略
        *args: 传递给 func 的位置参数
        should_retry: 判断是否应重试给定的异常 (默认对所有异常重试)
        on_retry: 重试回调，接收 (attempt, exception)
        **kwargs: 传递给 func 的关键字参数

    Returns:
        await func() 的返回值

    Raises:
        RuntimeError: 超过最大重试次数仍失败
    """
    exc_history: list[Exception] = []
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return await func(*args, **kwargs)
        except Exception as exc:
            exc_history.append(exc)
            if should_retry is not None and not should_retry(exc):
                raise
            if attempt >= policy.max_attempts:
                break
            delay = policy.delay_for_attempt(attempt)
            logger.debug(
                "retry attempt %d/%d after %.2fs (error: %s)",
                attempt,
                policy.max_attempts,
                delay,
                exc,
            )
            if on_retry:
                on_retry(attempt, exc)
            await asyncio.sleep(delay)

    history_str = "; ".join(f"#{i + 1} {type(e).__name__}: {e}" for i, e in enumerate(exc_history))
    raise RuntimeError(f"async_retry_call 在 {policy.max_attempts} 次尝试后仍失败: {history_str}")


def async_retryable(policy: RetryPolicy) -> Callable[..., Any]:
    """装饰器：使异步函数在抛出异常时自动重试."""

    def decorator(
        func: Callable[..., Coroutine[Any, Any, T]],
    ) -> Callable[..., Coroutine[Any, Any, T]]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await async_retry_call(func, policy, *args, **kwargs)

        return wrapper

    return decorator
