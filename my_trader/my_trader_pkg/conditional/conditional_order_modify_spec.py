"""条件单修改接口的无状态校验 / 规格归一化 helper（G-5 拆分自 conditional_orders.py）.

``ConditionalOrderManager.modify_simple`` / ``modify_trailing``
在二次锁应用变更前，需对入参做字段级校验与归一化。这些逻辑不读取 manager
实例状态（数量上限由调用方传入），故下沉为独立模块。

Phase 7（NT 迁移）：normalize_bracket_modify_fields 随 modify_bracket 删除；
normalize_simple_modify_fields 的 PRICE 触发价修改分支保留（2026-08-21 恢复：
历史 PRICE 简单单恢复加载 / 存量数据仍走旧引擎 modify_simple 校验，manager
方法体与 docstring 均保留 trigger_price 应用分支，删分支会令其静默"无变更"）。

``conditional_orders.py`` re-export 剩余两个 ``normalize_*`` 名字，manager
方法体与公共 API 零改动。校验函数经 ``_orders_module()`` 延迟导入 consumer
命名空间，使测试 monkeypatch ``conditional_orders._is_positive_finite_number``
等锚点仍生效。行为逐字不变。
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.common.quote_utils import is_non_negative_finite

from my_trader_pkg.conditional.conditional_shared import (
    _SIMPLE_ACTION_LIMIT,
    _SIMPLE_TRIGGER_PRICE_ABOVE,
    _SIMPLE_TRIGGER_PRICE_BELOW,
    _SIMPLE_TRIGGER_TIME_AT,
)

_DANGEROUS_TRIGGER_TIME_CHARS = frozenset("<>\"'&;|`$\\")


def _orders_module() -> Any:
    """延迟导入 consumer 模块, 使 monkeypatch 打在 conditional_orders 仍生效.

    必须走 ``conditional.conditional_orders``（实现权威），不得再经
    ``adapters.huaxin`` stub —— 单通道发行包会整删华鑫目录。
    """
    from my_trader_pkg.conditional import conditional_orders as co

    return co


def normalize_simple_modify_fields(
    kwargs: dict[str, Any],
    *,
    trigger_type: str,
    action: str,
    max_quantity_per_order: int,
) -> tuple[list[str], dict[str, Any]]:
    """校验并归一化 SimpleConditionalOrder 修改字段，返回 (changed, normalized)。"""
    co = _orders_module()
    changed: list[str] = []
    normalized: dict[str, Any] = {}
    # 2026-08-21 恢复（Phase 7 收口）: trigger_price 修改分支随 simple-PRICE 误删，
    # 但 manager.modify_simple 的应用分支与 docstring 均保留 —— 属删除过度，恢复。
    if "trigger_price" in kwargs and trigger_type in (
        _SIMPLE_TRIGGER_PRICE_ABOVE,
        _SIMPLE_TRIGGER_PRICE_BELOW,
    ):
        val = kwargs["trigger_price"]
        if val is not None and not co._is_positive_finite_number(val):
            raise ValueError(f"trigger_price 必须为正有限数: {val!r}")
        normalized["trigger_price"] = float(val) if val is not None else None
        changed.append("trigger_price")
    if "price" in kwargs and action == _SIMPLE_ACTION_LIMIT:
        val = kwargs["price"]
        if val is not None and not co._is_positive_finite_number(val):
            raise ValueError(f"price 必须为正有限数: {val!r}")
        normalized["price"] = float(val) if val is not None else None
        changed.append("price")
    if "quantity" in kwargs:
        val = kwargs["quantity"]
        if not co._is_positive_integer(val):
            raise ValueError(f"quantity 必须为正整数: {val!r}")
        if max_quantity_per_order > 0 and int(val) > max_quantity_per_order:
            raise ValueError(f"quantity 超过上限 {max_quantity_per_order}: {val!r}")
        normalized["quantity"] = int(val)
        changed.append("quantity")
    if "expire_at" in kwargs:
        val = kwargs["expire_at"]
        if val == 0:
            normalized["expire_at"] = None
            changed.append("expire_at(clear)")
        elif val is not None and (not isinstance(val, (int, float)) or val < 0):
            raise ValueError(f"expire_at 必须为非负数: {val!r}")
        elif isinstance(val, (int, float)):
            normalized["expire_at"] = float(val)
            changed.append("expire_at")
    if "trigger_time" in kwargs and trigger_type == _SIMPLE_TRIGGER_TIME_AT:
        val = kwargs["trigger_time"]
        if not isinstance(val, str) or not val:
            raise ValueError(f"trigger_time 必须为非空字符串: {val!r}")
        if len(val) > 64:
            raise ValueError(f"trigger_time 长度超限(>64): {len(val)}")
        if any(c in _DANGEROUS_TRIGGER_TIME_CHARS for c in val):
            raise ValueError("trigger_time 包含非法字符")
        normalized["trigger_time"] = val
        changed.append("trigger_time")
    return changed, normalized


def normalize_trailing_modify_fields(
    kwargs: dict[str, Any],
) -> tuple[list[str], dict[str, Any]]:
    """校验并归一化 TrailingStop 修改字段，返回 (changed, normalized)。"""
    co = _orders_module()
    changed: list[str] = []
    normalized: dict[str, Any] = {}
    if "trail_distance" in kwargs:
        val = kwargs["trail_distance"]
        if not co._is_positive_finite_number(val):
            raise ValueError(f"trail_distance 必须为正有限数: {val!r}")
        normalized["trail_distance"] = float(val)
        changed.append("trail_distance")
    if "trail_pct" in kwargs:
        val = kwargs["trail_pct"]
        if val == 0 or val is None:
            normalized["trail_pct"] = None
            changed.append("trail_pct(clear)")
        elif not is_non_negative_finite(val):
            raise ValueError(f"trail_pct 必须为非负有限数: {val!r}")
        else:
            normalized["trail_pct"] = float(val)
            changed.append("trail_pct")
    if "activation_price" in kwargs:
        val = kwargs["activation_price"]
        if val == 0 or val is None:
            normalized["activation_price"] = None
            changed.append("activation_price(clear)")
        elif not co._is_positive_finite_number(val):
            raise ValueError(f"activation_price 必须为正有限数: {val!r}")
        else:
            normalized["activation_price"] = float(val)
            changed.append("activation_price")
    if "quantity" in kwargs:
        val = kwargs["quantity"]
        if not co._is_positive_integer(val):
            raise ValueError(f"quantity 必须为正整数: {val!r}")
        normalized["quantity"] = int(val)
        changed.append("quantity")
    return changed, normalized
