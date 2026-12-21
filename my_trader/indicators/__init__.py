"""指标模块 — 薄封装 re-export nautilus_trader 官方指标库.

本目录严格遵循 nautilus_whitelist.md 规则：
**禁止自研指标实现**，仅做 nautilus_trader.indicators.* 的 re-export。

用法::

    from indicators import RelativeStrengthIndex
    from indicators import ExponentialMovingAverage
    from indicators import BollingerBands

新增指标：在此文件追加对应 import 即可。
"""

# 1.228 起 indicators 子模块结构重构(average/momentum/volatility/channel 等叶子
# 模块塌缩),官方改为统一从扁平命名空间 `nautilus_trader.indicators` re-export;
# 旧深路径(average.ema / momentum.rsi / channel.donchian …)在 1.228 全部失效。
# MACD/SignalLine 两个旧别名在 1.228 被移除(全仓无消费者),MACD 能力由全名
# MovingAverageConvergenceDivergence 承载。
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.indicators import MovingAverageConvergenceDivergence
from nautilus_trader.indicators import SimpleMovingAverage
from nautilus_trader.indicators import RelativeStrengthIndex
from nautilus_trader.indicators import AverageTrueRange
from nautilus_trader.indicators import BollingerBands
from nautilus_trader.indicators import Swings
from nautilus_trader.indicators import DonchianChannel

__all__ = [
    "ExponentialMovingAverage",
    "MovingAverageConvergenceDivergence",
    "SimpleMovingAverage",
    "RelativeStrengthIndex",
    "AverageTrueRange",
    "BollingerBands",
    "Swings",
    "DonchianChannel",
]
