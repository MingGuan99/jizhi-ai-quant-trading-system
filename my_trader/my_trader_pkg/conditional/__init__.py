"""条件单引擎共享层 — 通道无关的 OCO / Bracket / Trailing Stop 实现。"""

from __future__ import annotations

from typing import Any, Callable

# 兼容保留：生产装配不再调用。C1 导入测试仍要求本符号可从本模块导入。
_risk_check_hook: Callable[..., tuple[bool, str]] | None = None


def set_risk_check_hook(hook: Callable[..., tuple[bool, str]]) -> None:
    """兼容保留：生产路径禁止再注册。hook(...) -> (allowed, reason)."""
    global _risk_check_hook
    _risk_check_hook = hook
