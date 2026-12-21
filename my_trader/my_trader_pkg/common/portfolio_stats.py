"""组合统计指标唯一权威源 (M6 收敛, NT_REUSE_REDUNDANCY_AUDIT_2026-06-26).

历史散落: ``_backtest_helpers.compute_metrics_manual`` / ``ab_test._compute_sharpe`` /
``run_walk_forward`` / ``risk_analytics.compute_sharpe_ratio`` / ``fof_manager._calc_fof_*`` /
``factor_attribution`` 各自手写 Sharpe / MaxDrawdown / WinRate / ProfitFactor, 且 rf
五档漂移 (0.015/0.02/0.025/0.03/无). 本模块为单一权威源, 委托 NT analysis 实现.
rf 统一走 ``get_risk_free_rate()``
(env ``MT_BACKTEST_RISK_FREE_RATE``, 默认 ``common.constants.DEFAULT_RISK_FREE_RATE``).

NT 复用收敛 (2026-08-21): nautilus_trader 为本项目硬依赖 (引擎/回测/行情全链路),
删除 ``nt_available()`` 回退分支 (原「NT 不可用 → 手写等价公式」兼容层); 退化输入
(NT 返回 NaN/None) 的防御性兜底保留.

NT pyo3 实现说明 (1.230.0+ 实测):
- ``SharpeRatio.calculate_from_returns``: 接受 ``dict[int, float]`` (key=timestamp.value
  纳秒), 内部 rf=0, 按 ``sqrt(252)`` 年化; 退化输入 (全零/<2 元素) 返回 ``nan``.
- ``SortinoRatio``: 同上输入约定, 仅下行波动做分母.
- ``ReturnsVolatility``: 样本标准差 (ddof=1) × sqrt(252) 年化.
- ``MaxDrawdown.calculate_from_returns``: 同上输入约定, 返回负值 (peak-to-trough 比例);
  退化输入返回 ``-0.0`` / ``0.0``.
- ``WinRate.calculate_from_realized_pnls``: 接受 ``list[float]``, 返回 0.0-1.0;
  对 returns 调用返回 None (仅对 realized_pnls 有效).
- ``ProfitFactor.calculate_from_realized_pnls``: pyo3 版**未实现**, 恒返回 ``None``
  (见 ``analyzer.py:599-600`` "Not implemented" 注释); 本模块用标准公式.
"""

from __future__ import annotations

import math
from typing import Any

import pandas as pd
from my_trader_pkg.env_utils import env_float

from my_trader_pkg.common.constants import DEFAULT_RISK_FREE_RATE

# 年化因子: A 股日频 252 交易日 (与 NT SharpeRatio 内置 sqrt(252) 一致).
_ANNUALIZATION_FACTOR = 252


def get_risk_free_rate() -> float:
    """返回统一的无风险利率 (年化).

    优先级: env ``MT_BACKTEST_RISK_FREE_RATE`` > ``common.constants.DEFAULT_RISK_FREE_RATE`` (0.02).
    历史散落值 (0.015/0.02/0.025/0.03) 收敛到本函数; 调用方应优先使用本函数而非各自硬编码.
    """
    return float(env_float("MT_BACKTEST_RISK_FREE_RATE", DEFAULT_RISK_FREE_RATE))


def returns_to_nt_dict(returns: Any) -> dict[int, float]:
    """pd.Series (DatetimeIndex) → NT 期望的 ``dict[int, float]`` (key=timestamp.value 纳秒).

    list / tuple / 非 DatetimeIndex Series (如 RangeIndex) → 合成连续日频纳秒
    timestamp 作 key (NT SharpeRatio/MaxDrawdown 要求 key 为真实纳秒值, 序号 key
    会导致内部计算返回 nan; 合成日频与 NT 内置 sqrt(252) 年化假设一致, 不影响
    Sharpe/MaxDD 数值, 因二者仅依赖收益率序列的相对分布).

    注: calc_sharpe_ratio / calc_max_drawdown 内部会把 list/tuple 先包成
    ``pd.Series(list(...))`` (默认 RangeIndex), 早期实现对此假定 DatetimeIndex
    会触发 ``AttributeError: 'int' object has no attribute 'value'`` (arch-b5,
    2026-07-14 委托 ab_test._compute_sharpe 时暴露); 进一步实测发现即便用序号
    key 也会让 NT 返回 nan (NT 要求真实纳秒 timestamp), 故本函数对非 DatetimeIndex
    输入合成日频纳秒 key.
    """
    if isinstance(returns, dict):
        return {int(k): float(v) for k, v in returns.items()}
    if isinstance(returns, pd.Series) and isinstance(returns.index, pd.DatetimeIndex):
        return {int(ts.value): float(v) for ts, v in returns.items()}
    values = list(returns) if not isinstance(returns, pd.Series) else list(returns.values)
    idx = pd.date_range("2000-01-01", periods=len(values), freq="D")
    return {int(ts.value): float(v) for ts, v in zip(idx, values, strict=True)}


# 历史内部调用名 (calc_* 内使用); 对外统一用 returns_to_nt_dict.
_returns_to_nt_dict = returns_to_nt_dict


def _safe_float(value: Any, default: float = 0.0) -> float:
    """NT 返回值转 float, None/NaN/Inf → default."""
    if value is None:
        return default
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(f) or math.isinf(f):
        return default
    return f


def calc_sharpe_ratio(returns: Any, risk_free_rate: float | None = None) -> float:
    """年化 Sharpe 比率.

    委托 ``nautilus_trader.analysis.SharpeRatio`` (NT 内部 rf=0, 按 ``sqrt(252)`` 年化).
    ``risk_free_rate`` 为年化无风险利率, 非零时从每期收益扣减 ``rf/252`` 后再委托 NT
    (数学等价于历史手写公式 ``(mean*252 - rf) / (std*sqrt(252))``). ``risk_free_rate=None``
    时使用 ``get_risk_free_rate()`` 统一源. NT 返回 NaN → 0.0.

    Parameters
    ----------
    returns : pd.Series | list[float] | dict
        日频收益率序列 (DatetimeIndex 或裸序列).
    risk_free_rate : float | None
        年化无风险利率; None 则用 ``get_risk_free_rate()``.
    """
    rf = get_risk_free_rate() if risk_free_rate is None else float(risk_free_rate)
    series = returns if isinstance(returns, pd.Series) else pd.Series(list(returns))
    if len(series) < 2:
        return 0.0
    from nautilus_trader.analysis import SharpeRatio

    if rf > 0.0:
        adj = series - rf / _ANNUALIZATION_FACTOR
        d = returns_to_nt_dict(adj)
    else:
        d = returns_to_nt_dict(series)
    return _safe_float(SharpeRatio().calculate_from_returns(d))


def calc_sortino_ratio(returns: Any, risk_free_rate: float | None = None) -> float:
    """年化 Sortino 比率 (委托 ``nautilus_trader.analysis.SortinoRatio``).

    NT 内部 rf=0、按 ``sqrt(252)`` 年化; 非零 rf 时先对每期收益扣减 ``rf/252``
    再委托 (与 calc_sharpe_ratio 同模式). NT 返回 NaN → 0.0.
    """
    rf = get_risk_free_rate() if risk_free_rate is None else float(risk_free_rate)
    series = returns if isinstance(returns, pd.Series) else pd.Series(list(returns))
    if len(series) < 2:
        return 0.0
    from nautilus_trader.analysis import SortinoRatio

    if rf > 0.0:
        adj = series - rf / _ANNUALIZATION_FACTOR
        d = returns_to_nt_dict(adj)
    else:
        d = returns_to_nt_dict(series)
    return _safe_float(SortinoRatio().calculate_from_returns(d))


def calc_annualized_volatility(returns: Any) -> float:
    """年化波动率 (委托 ``nautilus_trader.analysis.ReturnsVolatility``).

    NT 实现为样本标准差 (ddof=1) × sqrt(252) 年化, 与历史手写公式一致.
    """
    series = returns if isinstance(returns, pd.Series) else pd.Series(list(returns))
    if len(series) < 2:
        return 0.0
    from nautilus_trader.analysis import ReturnsVolatility

    return _safe_float(ReturnsVolatility().calculate_from_returns(returns_to_nt_dict(series)))


def calc_max_drawdown(returns: Any) -> float:
    """最大回撤 (基于收益率序列).

    委托 ``nautilus_trader.analysis.MaxDrawdown``.
    返回 NT 原值 (通常为**负数**或 0, NT 约定 peak-to-trough 为负); 调用方需正值时取 ``abs()``.
    """
    series = returns if isinstance(returns, pd.Series) else pd.Series(list(returns))
    if len(series) == 0:
        return 0.0
    from nautilus_trader.analysis import MaxDrawdown

    d = returns_to_nt_dict(series)
    return _safe_float(MaxDrawdown().calculate_from_returns(d))


def max_drawdown_from_navs(navs: Any) -> float:
    """从净值水平序列计算最大回撤, 返回 ``[0, +inf)`` 正比例.

    全点 ``>0``: 转日收益后委托 ``calc_max_drawdown`` (NT, 取 abs).
    任一点 ``<=0``: 日收益路径会跳过 ``prev<=0`` 从而把回撤钉在 ~100%;
    改走净值水平 peak-to-trough (peak>0 时 ``(peak-n)/peak``).
    """
    levels = [float(n) for n in navs]
    if len(levels) < 2:
        return 0.0
    if any(n <= 0.0 for n in levels):
        peak = levels[0]
        max_dd = 0.0
        for n in levels:
            if n > peak:
                peak = n
            if peak > 0.0:
                dd = (peak - n) / peak
                if dd > max_dd:
                    max_dd = dd
        return max_dd
    rets = [(cur - prev) / prev for prev, cur in zip(levels, levels[1:], strict=False)]
    return abs(calc_max_drawdown(rets))


def calc_win_rate(realized_pnls: Any) -> float:
    """胜率 (基于已实现盈亏列表).

    委托 ``nautilus_trader.analysis.WinRate`` (返回 0.0-1.0); NT 返回 None/NaN → 标准公式.
    """
    pnls = [float(p) for p in realized_pnls]
    if not pnls:
        return 0.0
    from nautilus_trader.analysis import WinRate

    result = WinRate().calculate_from_realized_pnls(pnls)
    if result is not None:
        f = float(result)
        if not math.isnan(f):
            return f
    # NT 未实现路径 (pyo3 对部分输入返回 None): wins / total
    wins = sum(1 for p in pnls if p > 0)
    return float(wins / len(pnls))


def calc_profit_factor(realized_pnls: Any) -> float:
    """盈亏比 (基于已实现盈亏列表).

    NT ``ProfitFactor.calculate_from_realized_pnls`` 在 pyo3 版**未实现** (恒返回 None,
    见 ``analyzer.py:599-600`` "Not implemented" 注释), 故直接用标准公式
    ``gross_profit / gross_loss``; 无亏损交易返回 ``inf`` (约定), 全无盈利返回 0.0.
    """
    pnls = [float(p) for p in realized_pnls]
    gross_profit = sum(p for p in pnls if p > 0)
    gross_loss = -sum(p for p in pnls if p < 0)
    if gross_loss == 0:
        return float("inf") if gross_profit > 0 else 0.0
    return float(gross_profit / gross_loss)


__all__ = [
    "calc_annualized_volatility",
    "calc_max_drawdown",
    "max_drawdown_from_navs",
    "calc_profit_factor",
    "calc_sharpe_ratio",
    "calc_sortino_ratio",
    "calc_win_rate",
    "get_risk_free_rate",
    "returns_to_nt_dict",
]
