"""市场状态识别器 — ADX 计算 + 震荡/趋势分类.

为策略提供统一的市场状态判断，避免各策略各自实现"同语义、双实现"。
所有策略通过本模块的单一入口 ``classify_regime()`` 获取当前状态。

核心算法
--------
- **ADX (Average Directional Index)**: Wilder 的经典趋势强度指标
  - ADX > 25 → 趋势市 (trending)
  - ADX <= 25 → 震荡市 (ranging)
- **DI 方向**: +DI > -DI → 上升趋势，反之下降趋势

用法
----
::

    from market_state import MarketRegime, ADXTracker, classify_regime

    tracker = ADXTracker(period=14)
    for bar in bars:
        regime = tracker.update(bar.high, bar.low, bar.close)
    # 或者单次：regime = classify_regime(adx_value)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class MarketRegime(str, Enum):
    """市场状态枚举."""

    TRENDING_UP = "trending_up"  # 上升趋势 (ADX > 阈值, +DI > -DI)
    TRENDING_DOWN = "trending_down"  # 下降趋势 (ADX > 阈值, +DI < -DI)
    RANGING = "ranging"  # 震荡 (ADX <= 阈值)
    UNKNOWN = "unknown"  # 数据不足


# trending_up 和 trending_down 都算趋势
_TRENDING_REGIMES: frozenset[str] = frozenset({"trending_up", "trending_down"})
_RANGING_REGIMES: frozenset[str] = frozenset({"ranging"})


def is_trending(regime: str | MarketRegime) -> bool:
    """是否为趋势市（含上升/下降）。"""
    # F-18 (2026-10-03 审计): Py3.12 下 str(MarketRegime.X)='MarketRegime.X'
    # 恒不命中值键; 取枚举 value 形态, 纯 str 入参原样判断 (faces._fuse_t 同款)。
    return getattr(regime, "value", regime) in _TRENDING_REGIMES


def is_ranging(regime: str | MarketRegime) -> bool:
    """是否为震荡市。"""
    return getattr(regime, "value", regime) in _RANGING_REGIMES


def classify_regime(
    adx: float,
    plus_di: float = 0.0,
    minus_di: float = 0.0,
    threshold: float = 25.0,
) -> MarketRegime:
    """根据 ADX/DI 值分类市场状态。

    参数
    ----
    adx : float
        ADX 值 (≥ 0)。
    plus_di : float
        +DI 值。仅 adx > threshold 时用于判断方向。
    minus_di : float
        -DI 值。
    threshold : float
        ADX 趋势阈值，默认 25（Wilder 经典值）。

    返回
    ----
    MarketRegime
    """
    if not (adx >= 0):
        return MarketRegime.UNKNOWN
    if adx <= threshold:
        return MarketRegime.RANGING
    if plus_di > minus_di:
        return MarketRegime.TRENDING_UP
    return MarketRegime.TRENDING_DOWN


@dataclass
class ADXTracker:
    """Wilder ADX 在线计算器。

    N-12 (2026-08-22 证伪部分收敛): NT ``DirectionalMovement.update_raw`` 仅
    ``(high, low)``、无 close/True Range, 与 Wilder ADX 输入模型不匹配;
    TR/DM/DI 数学维持自研. 生产喂数仍是 ``update(high, low, close)``.

    每根 bar 调用 ``update(high, low, close)`` 返回当前市场状态。
    生产策略 (``_range_oscillator`` / ``_mean_reversion``) 仍走本方法;
    ``ADXIndicator.handle_bar`` 只是可选 Bar 适配, 当前零生产接线。

    参数
    ----
    period : int
        ADX 平滑周期，默认 14（Wilder 经典值）。
    threshold : float
        趋势判定阈值，默认 25。
    """

    period: int = 14
    threshold: float = 25.0

    # 内部状态
    _bars: list[tuple[float, float, float, float]] = field(
        default_factory=list, init=False, repr=False
    )
    _tr_sum: float = field(default=0.0, init=False, repr=False)
    _plus_dm_sum: float = field(default=0.0, init=False, repr=False)
    _minus_dm_sum: float = field(default=0.0, init=False, repr=False)
    _dx_sum: float = field(default=0.0, init=False, repr=False)
    _adx: float = field(default=0.0, init=False, repr=False)
    _plus_di: float = field(default=0.0, init=False, repr=False)
    _minus_di: float = field(default=0.0, init=False, repr=False)
    _initialized: bool = field(default=False, init=False, repr=False)
    _prev_high: float = field(default=0.0, init=False, repr=False)
    _prev_low: float = field(default=0.0, init=False, repr=False)
    _prev_close: float = field(default=0.0, init=False, repr=False)

    # 用 Wilder 平滑所需的计数器
    _bar_index: int = field(default=0, init=False, repr=False)
    _mult: float = field(default=0.0, init=False, repr=False)

    @property
    def adx(self) -> float:
        return self._adx

    @property
    def plus_di(self) -> float:
        return self._plus_di

    @property
    def minus_di(self) -> float:
        return self._minus_di

    @property
    def initialized(self) -> bool:
        return self._initialized

    @property
    def regime(self) -> MarketRegime:
        return classify_regime(self._adx, self._plus_di, self._minus_di, self.threshold)

    def update(
        self,
        high: float,
        low: float,
        close: float,
    ) -> MarketRegime:
        """喂入一根 bar，返回当前市场状态。"""
        hi, lo = float(high), float(low)
        cl = float(close)

        if self._bar_index == 0:
            self._prev_high = hi
            self._prev_low = lo
            self._prev_close = cl
            self._bar_index = 1
            self._mult = 1.0 / self.period
            return MarketRegime.UNKNOWN

        # True Range
        tr = max(
            hi - lo,
            abs(hi - self._prev_close),
            abs(lo - self._prev_close),
        )
        # Directional Movement
        up_move = hi - self._prev_high
        down_move = self._prev_low - lo
        plus_dm = up_move if (up_move > down_move and up_move > 0) else 0.0
        minus_dm = down_move if (down_move > up_move and down_move > 0) else 0.0

        self._prev_high = hi
        self._prev_low = lo
        self._prev_close = cl

        if self._bar_index <= self.period:
            # 前 period 根 bar 用简单累加
            self._tr_sum += tr
            self._plus_dm_sum += plus_dm
            self._minus_dm_sum += minus_dm
            self._bar_index += 1

            if self._bar_index > self.period:
                # 第一次计算 DI/DX
                avg_tr = self._tr_sum / self.period
                avg_pdm = self._plus_dm_sum / self.period
                avg_mdm = self._minus_dm_sum / self.period
                pdi = (avg_pdm / avg_tr * 100) if avg_tr > 0 else 0.0
                mdi = (avg_mdm / avg_tr * 100) if avg_tr > 0 else 0.0
                denom = pdi + mdi
                dx = (abs(pdi - mdi) / denom * 100) if denom > 0 else 0.0

                self._tr_sum = avg_tr
                self._plus_dm_sum = avg_pdm
                self._minus_dm_sum = avg_mdm
                self._dx_sum = dx
                self._adx = dx
                self._plus_di = pdi
                self._minus_di = mdi
                self._initialized = True
            return MarketRegime.UNKNOWN

        # Wilder 平滑: EMA = prev + (current - prev) / N
        self._tr_sum = self._tr_sum + (tr - self._tr_sum) * self._mult
        self._plus_dm_sum = self._plus_dm_sum + (plus_dm - self._plus_dm_sum) * self._mult
        self._minus_dm_sum = self._minus_dm_sum + (minus_dm - self._minus_dm_sum) * self._mult

        avg_tr = self._tr_sum
        avg_pdm = self._plus_dm_sum
        avg_mdm = self._minus_dm_sum

        pdi = (avg_pdm / avg_tr * 100) if avg_tr > 0 else 0.0
        mdi = (avg_mdm / avg_tr * 100) if avg_tr > 0 else 0.0
        denom = pdi + mdi
        dx = (abs(pdi - mdi) / denom * 100) if denom > 0 else 0.0

        self._dx_sum = self._dx_sum + (dx - self._dx_sum) * self._mult
        self._adx = self._dx_sum
        self._plus_di = pdi
        self._minus_di = mdi

        return self.regime

    def reset(self) -> None:
        self._bars.clear()
        self._tr_sum = 0.0
        self._plus_dm_sum = 0.0
        self._minus_dm_sum = 0.0
        self._dx_sum = 0.0
        self._adx = 0.0
        self._plus_di = 0.0
        self._minus_di = 0.0
        self._initialized = False
        self._prev_high = 0.0
        self._prev_low = 0.0
        self._prev_close = 0.0
        self._bar_index = 0


class ADXIndicator:
    """``ADXTracker`` 的 Bar 适配层, 仿 ``BarGuardedIndicator`` 喂数姿势.

    不继承 NT ``Indicator`` 基类: NT ``DirectionalMovement`` 输入模型不匹配,
    本层只把 ``handle_bar`` 转到已核验的自研 Wilder 实现, 避免双公式.
    """

    def __init__(self, period: int = 14, threshold: float = 25.0) -> None:
        self._tracker = ADXTracker(period=period, threshold=threshold)

    @property
    def tracker(self) -> ADXTracker:
        return self._tracker

    def handle_bar(self, bar: Any) -> MarketRegime:
        return self._tracker.update(bar.high, bar.low, bar.close)

    def reset(self) -> None:
        self._tracker.reset()
