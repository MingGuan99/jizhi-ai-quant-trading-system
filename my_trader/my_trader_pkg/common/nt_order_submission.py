"""rc7 订单对象投递：仅消费已注册 Strategy 的正式提交回调。"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any


async def submit_order_async(submit_order: Callable[[Any], Any], order: Any) -> Any:
    """提交原生 Order，缓存注册与风控由 Strategy 回调负责。

    不接受 ExecutionClient 或消息载荷；装配方须传入已注册 Strategy.submit_order。
    缺少正式入口时拒绝，禁止直接调用适配器私有钩子发单。
    """
    if not callable(submit_order):
        raise RuntimeError("未接线已注册 Strategy 的订单对象提交回调")
    result = submit_order(order)
    if inspect.isawaitable(result):
        return await result
    return result
