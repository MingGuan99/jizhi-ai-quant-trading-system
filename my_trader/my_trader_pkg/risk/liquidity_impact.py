"""流动性冲击成本 √模型 (自 liquidity_risk_monitor 抽出)。

抽取背景 (2026-09-29): liquidity_risk_monitor.py 越过 1000 行棘轮上限, 把
impact_bps_sqrt 逐字搬迁到此, 语义零改动; liquidity_risk_monitor 侧保留同名
再导出 (from my_trader_pkg.risk.liquidity_risk_monitor import impact_bps_sqrt 入口不变)。

本函数仍是 √模型的**唯一权威实现** (authority_sources 纪律): 实盘侧
LiquidityRiskMonitor._estimate_impact 与回测侧 strategy_support._backtest_helpers 共用,
禁止另起拷贝。
"""

from __future__ import annotations

import math


def impact_bps_sqrt(participation: float, sigma: float) -> float:
    """Almgren-Chriss 简化 √冲击成本（bps）——模块级纯函数（R5-06, 2026-09-20 提取共享）.

    ``impact_bps = sigma * sqrt(participation) * 10000``

    Parameters
    ----------
    participation : float
        参与率（交易量 / 市场总量，金额或股数口径一致即可）. <= 0 无冲击返 0.0.
    sigma : float
        日波动率（小数）. < 0 防御取绝对值.

    Returns
    -------
    float
        冲击成本（bps，非负）.

    Notes
    -----
    本函数是 √模型的**唯一权威实现**（authority_sources 纪律）：实盘侧
    ``LiquidityRiskMonitor._estimate_impact`` 与回测侧
    ``strategy_support._backtest_helpers`` 共用，禁止另起拷贝。
    """
    if participation <= 0:
        return 0.0
    return abs(sigma) * math.sqrt(participation) * 10000.0
