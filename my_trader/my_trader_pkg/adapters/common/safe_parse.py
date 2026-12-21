"""数值字段安全解析的唯一权威（P2 收敛，2026-08-23）。

历史背景：
  xtquant 适配器各模块曾各自维护 ``_safe_float`` / ``_safe_int`` /
  ``_as_int`` / ``_as_float`` / ``_safe_price`` / ``_safe_nonneg_float``，
  同一语义却守卫口径不一（bool / NaN / Inf / OverflowError / 负值 /
  falsy 强转），违反 ``authority_sources.md`` 铁律 #1「禁止同语义、双实现」，
  且构成「改一处清洗阈值漏另一处」的脏数据漏过滤漂移风险。

本模块以**参数化单一实现**收口差异，各调用点按原语义显式声明口径，
**行为保留**（合法输入的解析结果与收敛前逐字节等价）：

- ``None`` / 非数值字符串 → ``default``；
- ``reject_bool=True``：把 ``bool`` 视为非法（``int(True)==1`` /
  ``float(True)==1.0`` 会污染 time / volume / price 字段）→ ``default``；
- ``reject_nonfinite=True``（仅 ``safe_float``）：把 NaN / Inf 视为非法 → ``default``；
- ``reject_negative=True``：把负值视为非法（价位 / 累计量字段）→ ``default``；
- 捕获 ``TypeError / ValueError / OverflowError``（``int(float("inf"))``
  抛 ``OverflowError`` 而非 ``ValueError``，漏捕会逃逸到行情/对账热路径）。

注意非有限数（NaN/Inf）的处理口径由调用点决定：行情价位 / 成交量等字段必须
``reject_nonfinite=True``（fail-close）；而 ``fund_query`` 等「先透传、记录级再判脏」
的路径需 ``reject_nonfinite=False``，让 NaN 透传到底层 ``_dirty`` 检查统一拒收整条
记录（见 ``adapters/xtquant/fund_query.py::query_fund_balance`` 的 XT-06 口径）。
"""

from __future__ import annotations

import math
from typing import Any


def safe_float(
    value: Any,
    default: float = 0.0,
    *,
    reject_bool: bool = True,
    reject_negative: bool = False,
    reject_nonfinite: bool = True,
) -> float:
    """把可能是 None / bool / NaN / Inf / 字符串的字段安全转 float，失败回 default.

    Args:
        value: 原始字段值（SDK 行情/资金/订单字段）。
        default: 解析失败时的回退值。
        reject_bool: ``True`` 时把布尔视为非法（``float(True)==1.0`` 污染数值字段）。
        reject_negative: ``True`` 时把负值视为非法（价位 / 累计量字段应开）。
        reject_nonfinite: ``True`` 时把 NaN/Inf 视为非法回退 default；
            ``False`` 时透传非有限数（供记录级脏值检查用）。
    """
    if value is None:
        return default  # pragma: no mutate
    if reject_bool and isinstance(value, bool):
        return default  # pragma: no mutate
    try:
        f = float(value)  # pragma: no mutate
    except (TypeError, ValueError, OverflowError):  # pragma: no mutate
        return default  # pragma: no mutate
    if reject_nonfinite and not math.isfinite(f):
        return default  # pragma: no mutate
    if reject_negative and f < 0:
        return default  # pragma: no mutate
    return f


def safe_int(
    value: Any,
    default: int = 0,
    *,
    reject_bool: bool = True,
    reject_negative: bool = False,
) -> int:
    """把可能是 None / bool / 字符串 / 浮点的字段安全转 int，失败回 default.

    与 :func:`safe_float` 同口径；int 天然无 NaN/Inf，仅需捕获
    ``OverflowError``（``int(float("inf"))`` 抛它而非 ``ValueError``）。
    """
    if value is None:
        return default  # pragma: no mutate
    if reject_bool and isinstance(value, bool):
        return default  # pragma: no mutate
    try:
        i = int(value)  # pragma: no mutate
    except (TypeError, ValueError, OverflowError):  # pragma: no mutate
        return default  # pragma: no mutate
    if reject_negative and i < 0:
        return default  # pragma: no mutate
    return i


__all__ = ["safe_float", "safe_int"]
