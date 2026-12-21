"""Level2 价差模式识别.

基于逐 tick 的 spread_bps 时序，识别：
  - 价差体制 (normal / narrowing / widening / jump)
  - 价差分位数 (当前价差在历史窗口中的位置)
  - 价差跳跃检测 (MAD-based outlier detection)
  - 价差均值回复信号
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    from my_trader_pkg.level2_processor.engine import MicrostructureSnapshot


@dataclass
class SpreadPatternAnalyzer:
    """价差模式实时识别器."""

    percentile_window: int = 600
    regime_short_window: int = 10
    regime_long_window: int = 30
    jump_mad_multiplier: float = 6.0
    jump_min_spread_bps: float = 5.0

    _spread_hist: deque[float] = field(default_factory=lambda: deque(maxlen=600))
    _spread_full: deque[float] = field(default_factory=deque)

    def __post_init__(self: Any) -> None:
        self._spread_hist = deque(maxlen=self.percentile_window)
        self._spread_full = deque(maxlen=max(self.percentile_window, 600))

    def update(self, snap: MicrostructureSnapshot) -> None:
        spread = snap.spread_bps
        if spread <= 0:
            snap.spread_regime = "no_data"
            return

        self._spread_hist.append(spread)
        self._spread_full.append(spread)

        snap.spread_regime = self._classify_regime(spread)
        snap.spread_percentile = self._compute_percentile(spread)
        snap.spread_jump_detected = self._detect_jump(spread)

    def _classify_regime(self, current: float) -> str:
        if len(self._spread_hist) < self.regime_long_window:
            return "initializing"

        hist = list(self._spread_hist)
        short = hist[-self.regime_short_window :]
        long = hist[-self.regime_long_window :]

        short_mean = sum(short) / len(short)
        long_mean = sum(long) / len(long)
        long_std = float(np.std(long)) if len(long) > 1 else 0.0

        if long_std > 0 and current > long_mean + self.jump_mad_multiplier * long_std / 1.4826:
            return "jump"

        change_ratio = (short_mean - long_mean) / long_mean if long_mean > 0 else 0.0

        if change_ratio > 0.15:
            return "widening"
        elif change_ratio < -0.15:
            return "narrowing"
        return "normal"

    def _compute_percentile(self, current: float) -> float:
        if len(self._spread_hist) < 10:
            return 0.5
        arr = np.array(list(self._spread_hist))
        percentile = float(np.sum(arr <= current)) / float(len(arr))
        return round(percentile, 4)

    def _detect_jump(self, current: float) -> bool:
        if current < self.jump_min_spread_bps:
            return False
        if len(self._spread_hist) < 20:
            return False
        arr = np.array(list(self._spread_hist)[:-1])
        median = float(np.median(arr))
        if median <= 0:
            return False
        mad = float(np.median(np.abs(arr - median)))
        if mad == 0:
            return False
        return (current - median) / (mad * 1.4826) > self.jump_mad_multiplier

    def get_mean_reversion_signal(self) -> float:
        """返回价差均值回复信号 [-1, 1].

        正值 → 价差偏高，预期回归收窄（利于做市）
        负值 → 价差偏低，预期回归扩大
        """
        if len(self._spread_hist) < 30:
            return 0.0
        arr = np.array(list(self._spread_hist))
        mean = float(np.mean(arr))
        std = float(np.std(arr))
        if std == 0:
            return 0.0
        z = (self._spread_hist[-1] - mean) / std
        return round(max(-1.0, min(1.0, -z / 3.0)), 4)
