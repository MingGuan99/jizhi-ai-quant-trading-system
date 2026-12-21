"""行情数据公共工具函数.

从 ``simple_logger.py`` / ``quote_tick.py`` / ``tick_converter.py`` 等模块
抽取重复实现的行情数据安全转换和格式化工具,消除散落的多份 ``_safe_float()``
与 ``_format_timestamp_ns()`` 实现.

.. versionadded:: 2026-05-07
    架构收敛审计 D-10 修复.
"""

from __future__ import annotations

import math
from typing import Any

from my_trader_pkg.common.tz_utils import cn_localtime as _project_localtime


def safe_float(v: Any) -> float:
    """安全地将值转换为 float,NaN/Inf/None/解析失败均返回 0.0.

    与 ``simple_logger._safe_float`` 和 ``quote_tick._safe_float``
    以及 ``tick_converter`` 内相似逻辑保持一致.
    捕 ``OverflowError``（``float(超大 int)``），与 ``safe_parse.safe_float`` 同洞。
    """
    if v is None:
        return 0.0
    try:
        f = float(v)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if math.isnan(f) or math.isinf(f):
        return 0.0
    return f


def safe_int(v: Any, default: int = 0) -> int:
    """安全地将值转换为 int,None/解析失败返回 default.

    必须捕 ``OverflowError``：``int(float("inf"))`` 不走 ValueError，
    漏捕会打穿 strategy_bridge 的 ts_event / 成交量路径。
    """
    if v is None:
        return default
    try:
        return int(v)
    except (TypeError, ValueError, OverflowError):
        return default


def format_timestamp_ns(ts_ns: int) -> str:
    """将纳秒时间戳格式化为 HH:MM:SS.mmm 字符串.

    若 ts_ns <= 0 则返回 ``"??:??:??.???"``.
    """
    if isinstance(ts_ns, bool) or not isinstance(ts_ns, int) or ts_ns <= 0:
        return "??:??:??.???"
    total_sec = ts_ns // 1_000_000_000
    ms = (ts_ns % 1_000_000_000) // 1_000_000
    try:
        local_time = _project_localtime(total_sec)
    except (OSError, OverflowError, ValueError):
        return "??:??:??.???"
    return f"{local_time.tm_hour:02d}:{local_time.tm_min:02d}:{local_time.tm_sec:02d}.{ms:03d}"


def format_timestamp_sec(ts_sec: float) -> str:
    """将秒级时间戳格式化为 HH:MM:SS.mmm 字符串.

    与 ``format_timestamp_ns`` 语义一致但直接接受秒 (常用于 NT ts_event).
    """
    if (
        isinstance(ts_sec, bool)
        or not isinstance(ts_sec, (int, float))
        or ts_sec <= 0
        or math.isnan(ts_sec)
        or math.isinf(ts_sec)
    ):
        return "??:??:??.???"
    total_sec = int(ts_sec)
    ms = int((ts_sec - total_sec) * 1000)
    try:
        local_time = _project_localtime(total_sec)
    except (OSError, OverflowError, ValueError):
        return "??:??:??.???"
    return f"{local_time.tm_hour:02d}:{local_time.tm_min:02d}:{local_time.tm_sec:02d}.{ms:03d}"


def is_valid_price(price: Any) -> bool:
    """检查是否是有效的正数价格 (非 None,非 NaN,非 Inf,非 ≤0).

    排除 bool：``True`` 经 ``float`` 变 1.0，会被 ``p > 0`` 误判为合法价。
    与 :func:`is_non_negative_finite` 及 ``futures_helpers._sanitize_limit`` 同口径。
    """
    if isinstance(price, bool):
        return False
    if price is None:
        return False
    try:
        p = float(price)
    except (TypeError, ValueError, OverflowError):
        return False
    return p > 0 and math.isfinite(p)


def mid_price(bid: Any, ask: Any) -> float:
    """计算中间价 (bid+ask)/2,任一方无效返回 0.0.

    走 :func:`is_valid_price`，与价检同口径拒 bool / 溢出 / 非有限。
    ``safe_float(True)==1.0`` 被 killer 钉死，但中间价不得把 JSON true 当 1 元。
    """
    if not is_valid_price(bid) or not is_valid_price(ask):
        return 0.0
    return (float(bid) + float(ask)) / 2.0


def is_non_negative_finite(val: Any) -> bool:
    """检查是否是非负有限数值 (非 None,非 NaN,非 Inf, >= 0).

    排除 bool: ``True``/``False`` 虽是 int 子类, 但语义上不是数值,
    与 ``conditional_shared._is_positive_finite_number`` 保持一致.
    """
    if isinstance(val, bool):
        return False
    if val is None:
        return False
    try:
        v = float(val)
    except (TypeError, ValueError, OverflowError):
        return False
    return v >= 0.0 and math.isfinite(v)


__all__ = [
    "format_timestamp_ns",
    "format_timestamp_sec",
    "is_non_negative_finite",
    "is_valid_price",
    "mid_price",
    "safe_float",
    "safe_int",
]
