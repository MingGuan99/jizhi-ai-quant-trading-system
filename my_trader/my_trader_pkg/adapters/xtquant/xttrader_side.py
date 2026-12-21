"""xttrader 柜台方向字段归一（唯一实现）。

为什么需要本模块（2026-12-02）: 两条通道对「买/卖」使用不同字段名 ——
- 官方 xtquant ``XtTrade`` / ``XtOrder``：``order_type`` 为 int，23 买 / 24 卖
  （``docs/xttrader.md``「成交XtTrade」「委托类型」）；
- 大QMT ``bigqmt_rpc``：``TradeDTO`` / ``OrderDTO`` 没有 ``order_type``，只有
  ``side`` 字符串（``"BUY"`` / ``"SELL"``）。

旧实现（``xttrader_reconcile._build_fill_report`` 等）只读 ``order_type``，
大QMT 通道下每笔成交/委托都判不出方向：启动期 NT cache 仍为空，成交方向回退
cache 必 miss，``_build_fill_report`` 逐笔返回 None → ``_generate_fill_reports``
抛「成交记录 N 无法转换」→ NT mass status 整轮失败 → LiveNode 退出。

方向归一必须单点：各调用点自己写一份判断就会再次分叉。本模块只做纯函数，
不依赖 nautilus_trader / SDK 对象，返回 ``"BUY"`` / ``"SELL"`` 字符串。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .xttrader_converter import STOCK_BUY, STOCK_SELL


def normalize_broker_side(value: Any) -> str | None:
    """把柜台方向值归一为 ``"BUY"`` / ``"SELL"``；无法识别（含 None/空串）返回 None。

    字符串大小写不敏感；数值 23/24 同样承认，避免桥接层把常量直传时再次分叉。
    ``bool`` 是 ``int`` 子类，显式排除，防止 ``True == 1`` 式的误判。
    """

    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value == STOCK_BUY:
            return "BUY"
        if value == STOCK_SELL:
            return "SELL"
        return None
    if isinstance(value, str):
        token = value.strip().upper()
        if token in {"BUY", "SELL"}:
            return token
    return None


def resolve_broker_side(obj: Any) -> tuple[str | None, tuple[str, Any] | None]:
    """按 ``side`` → ``order_type`` → ``raw["side"]`` 归一柜台方向。

    返回值 ``(side, invalid)``：
    - ``side`` 为 ``"BUY"`` / ``"SELL"`` / ``None``；
    - ``invalid`` 为 ``(来源名, 原值)``，只在方向最终不可判定时非空，供调用方
      区分「字段真的没下发」与「下发了不认识的值」：前者可跳过并留痕，后者必须
      fail-closed（不认识的方向值不得当“未知”吞掉，更不能伪造方向）。

    优先级固定：第一个**可识别**的来源胜出。``side`` 优先于 ``order_type``
    （大QMT DTO 的权威字段就是 side，wire 同时带两者时以 side 为准）；
    ``order_type`` 保留官方 XtTrade/XtOrder 旧通道；``raw["side"]`` 仅作桥接
    原始载荷兜底。某来源存在但值不可识别时不立即放弃，继续看下一来源，
    避免单个脏字段掩盖权威值。
    """

    sources: list[tuple[str, Any]] = [
        ("side", getattr(obj, "side", None)),
        ("order_type", getattr(obj, "order_type", None)),
    ]
    raw = getattr(obj, "raw", None)
    if isinstance(raw, Mapping):
        sources.append(('raw["side"]', raw.get("side")))

    invalid: tuple[str, Any] | None = None
    for name, value in sources:
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        side = normalize_broker_side(value)
        if side is not None:
            return side, None
        if invalid is None:
            invalid = (name, value)
    return None, invalid


def side_unknown_detail(invalid: tuple[str, Any] | None) -> str:
    """把方向不可判定的原因格式化成日志片段（保留既有 ``未知 order_type=`` 口径）。"""

    if invalid is None:
        return "未知 side/order_type（两来源均缺失）"
    name, value = invalid
    if name == "order_type":
        return f"未知 order_type={value}"
    return f"未知 {name}={value!r}"
