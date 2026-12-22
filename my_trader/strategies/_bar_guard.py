"""Bar 数据有效性守卫 —— 两层防护。

NautilusTrader 1.227 的 ``Actor.handle_bar``(actor.pyx)**先更新注册指标、
后调 ``on_bar``**;且 ``request_bars`` 历史暖机走 ``handle_bar(bar, historical=True)``,
只更新注册指标、完全不进 ``on_bar``。因此:

1. ``is_valid_bar`` —— 在 ``on_bar`` 开头调用,只保护策略决策逻辑,
   **拦不住**经 ``register_indicator_for_bars`` 注册的指标被坏 bar 污染;
2. ``BarGuardedIndicator`` —— 注册侧包装器,坏 bar 在进入内层指标前被丢弃,
   实时与历史暖机两条更新路径都被覆盖。

用法:策略照常持有内层指标引用读值,仅注册处换成包装器(包装器在
``__init__`` 建一次并存为属性,保证重复 ``on_start`` 时幂等重注册)::

    self._atr = AverageTrueRange(14)
    self._atr_guard = BarGuardedIndicator(self._atr)
    ...
    self.register_indicator_for_bars(bar_type, self._atr_guard)

rc7 说明:NT 2.0.0rc7 不再向 Python 暴露 ``nautilus_trader.indicators.Indicator``
公共基类,``super().__init__([...])`` 会直接命中 ``object.__init__`` 抛
``TypeError``。因此本包装器改为**纯 duck-typing**:不继承、不调
``super().__init__``,自持 ``inner`` 并转发 ``name`` / ``handle_bar`` /
``reset`` / ``initialized`` / ``has_inputs``。注册兼容性(fold P2)待
#4/#7 装配切片用 rc7 真机验证。
"""

import math

from nautilus_trader.model import Bar, QuoteTick, TradeTick
from typing import Any


def is_valid_bar(bar: Any) -> bool:
    """检查 bar 的 OHLC 是否为有效数值（非 NaN/Inf/0/负数）"""
    try:
        for field in ("open", "high", "low", "close"):
            val = float(getattr(bar, field, 0))
            if math.isnan(val) or math.isinf(val) or val <= 0:
                return False
        # 额外校验: high >= low
        return not float(bar.high) < float(bar.low)
    except (TypeError, ValueError, AttributeError):
        return False


def rsi_on_threshold_scale(rsi_val: float, threshold: float) -> float:
    """把 NT RSI (0-1) 对齐到阈值量纲.

    NautilusTrader RelativeStrengthIndex.value ∈ [0, 1]; 历史配置用 0-100
    (30/70). 若 threshold > 1 且 rsi 落在 [0, 1], 按百分数量纲比较.
    已是 0-100 的 rsi 或 0-1 的阈值原样返回.
    """
    try:
        r = float(rsi_val)
        t = float(threshold)
    except (TypeError, ValueError):
        return float("nan")
    if t > 1.0 and 0.0 <= r <= 1.0 + 1e-9:
        return r * 100.0
    return r


class BarGuardedIndicator:
    """注册侧指标包装器 —— 无效 bar 在进入内层指标前被丢弃。

    rc7 无 ``Indicator`` 公共基类,本类为**纯 duck-typing** 包装器:
    不继承任何 NT 类型、不调用 ``super().__init__``;自持内层指标并转发
    ``name`` / ``handle_bar`` / ``handle_quote_tick`` / ``handle_trade_tick``
    / ``reset``。``initialized`` / ``has_inputs`` 直读内层指标(供
    ``indicators_initialized()`` 判读;注册兼容性待装配切片真机验证)。
    """

    def __init__(self, inner: Any) -> None:
        # rc7: 禁止 super().__init__([...])（object.__init__ 只接受 self）
        self._inner = inner

    @property
    def inner(self) -> Any:
        return self._inner

    @property
    def name(self) -> str:
        return getattr(self._inner, "name", repr(self._inner))

    @property
    def has_inputs(self) -> bool:
        return bool(getattr(self._inner, "has_inputs", False))

    @property
    def initialized(self) -> bool:
        return bool(getattr(self._inner, "initialized", False))

    def __repr__(self) -> str:
        return f"BarGuardedIndicator({self._inner!r})"

    def handle_bar(self, bar: Bar) -> None:
        if not is_valid_bar(bar):
            return
        self._inner.handle_bar(bar)

    def handle_quote_tick(self, tick: QuoteTick) -> None:
        # tick 路径无 bar 语义可校验,原样转发(本项目仅按 bar 注册本包装器)
        self._inner.handle_quote_tick(tick)

    def handle_trade_tick(self, tick: TradeTick) -> None:
        self._inner.handle_trade_tick(tick)

    def _sync_state(self) -> None:
        """兼容旧调用点:状态改为 property 直读内层,无需镜像。"""

    def reset(self) -> None:
        self._inner.reset()

    def _reset(self) -> None:
        self._inner.reset()


def is_single_price_bar(bar: Any) -> bool:
    """rc7 ``Bar`` 无 ``is_single_price``（1.231 方法已移除）：单价 bar ⇔ 最高价==最低价。

    与 1.231 ``Bar.is_single_price()`` 同语义（无价格区间 ⇒ 无法作为信号输入）。
    """
    return bar.high == bar.low
