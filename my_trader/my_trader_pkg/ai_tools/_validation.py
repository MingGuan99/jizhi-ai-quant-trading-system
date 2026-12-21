"""AI 工具参数数值校验公共层 (A-010, 2026-08-16).

AI 层各写工具在 ``float()`` 转换后普遍只做 ``<= 0`` 类比较 —— NaN/Inf 与任何
比较运算恒为 False, 会穿透校验直达下游 (trading 路径有 order_handler 的
``math.isfinite`` 兜底, conditional 直连 ConditionalOrderManager 的路径无任何
已知拦截). 本模块把"有限数值"校验收敛为单一实现 (权威源唯一), 供
trading / conditional / after_hours / cash_management 共用.
"""

from __future__ import annotations

import math
from typing import Any


def finite_float(
    value: Any,
    *,
    name: str,
    allow_none: bool = True,
) -> tuple[float | None, str | None]:
    """把任意入参解析为**有限** float.

    Parameters
    ----------
    value : Any
        LLM 传来的参数 (可能是 str / int / float / None / "").
    name : str
        参数名, 用于错误信息.
    allow_none : bool
        True 时 None/空串返回 ``(None, None)`` (可选参数缺省);
        False 时 None/空串视为缺失错误.

    Returns
    -------
    (数值, 错误信息): 成功时错误信息为 None; 失败时数值为 None.
    """
    if value is None or value == "":
        if allow_none:
            return None, None
        return None, f"{name} 必填"
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None, f"{name} 必须为数字, got {value!r}"
    if not math.isfinite(v):
        return None, f"{name} 必须为有限数值, got {value!r}"
    return v, None


__all__ = ["finite_float", "int_shares"]


def int_shares(value: Any, *, name: str) -> tuple[int | None, str | None]:
    """把任意入参解析为**整数股数** (A-014 统一口径, 审计轮 AR-02/AR-06).

    拒绝: bool (int 子类, ``int(True)=1`` 会把布尔开关变成 1 股委托)、
    非整数浮点 (``int(100.5)`` 静默截断是资金路径活雷)、NaN/Inf、不可解析值。
    不校验正负 —— ``> 0`` 语义由调用方按各自业务决定。

    Returns
    -------
    (股数, 错误信息): 成功时错误信息为 None; 失败时股数为 None.
    """
    if isinstance(value, bool):
        return None, f"{name} 必须为整数股数, got {value!r}"
    try:
        f = float(value)
    except (TypeError, ValueError, OverflowError):
        # F4（第四批独立审计 2026-09-29）：巨整（10**400）float() 抛
        # OverflowError，旧实现未捕 ⇒ 逃出本 helper（12 个调用点），与
        # 「非法 → 返回错误串」契约分叉。
        return None, f"{name} 必须为数字, got {value!r}"
    if not math.isfinite(f):
        return None, f"{name} 必须为有限数值, got {value!r}"
    if not f.is_integer():
        return None, f"{name} 必须为整数股数, got {value!r}"
    return int(f), None
