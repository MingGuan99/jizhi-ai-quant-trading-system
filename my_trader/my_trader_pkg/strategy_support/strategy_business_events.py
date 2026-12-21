"""自有策略的正式业务事件出口。

生产装配按实例注入同一业务源；这里只转交官方回调原对象，不替换 NT 的方法，
不维护第二份订单状态。策略未 Running 时的遗漏由独立业务源读取公开历史补交。
"""

from __future__ import annotations

from typing import Any


class BusinessEventMixin:
    """把官方策略回调接入共享业务事实源。"""

    def on_order_event(self, event: Any) -> None:
        emit_order_event(self, event)
        callback = getattr(super(), "on_order_event", None)
        if callable(callback):
            callback(event)

    def on_position_event(self, event: Any) -> None:
        emit_position_event(self, event)
        callback = getattr(super(), "on_position_event", None)
        if callable(callback):
            callback(event)


def emit_order_event(strategy: Any, event: Any) -> None:
    """把正式订单回调交给该实例已绑定的业务源。"""
    source = vars(strategy).get("_business_event_source")
    if source is not None:
        source.on_order_event(event)


def emit_position_event(strategy: Any, event: Any) -> None:
    """把正式持仓回调交给同一业务源，保留事件身份及原始数值。"""
    source = vars(strategy).get("_business_event_source")
    if source is not None:
        source.on_position_event(event)
