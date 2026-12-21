"""策略 ID 的公共语法约束。"""

from __future__ import annotations

import re


# NT StrategyId 的上层标识约束：字母开头，后续仅允许字母、数字、下划线和连字符。
STRATEGY_ID_RE = re.compile(r"\A[A-Za-z][A-Za-z0-9_-]{1,63}\Z")


def is_valid_strategy_id(value: object) -> bool:
    """返回值是否符合策略 ID 的公共语法。"""
    return isinstance(value, str) and bool(STRATEGY_ID_RE.match(value))


__all__ = ["STRATEGY_ID_RE", "is_valid_strategy_id"]
