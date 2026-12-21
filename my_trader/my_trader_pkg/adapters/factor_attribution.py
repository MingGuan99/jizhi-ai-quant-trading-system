"""策略绩效因子归因分析模块.

提供:
  - Brinson 归因 (Allocation + Selection + Interaction)
  - Fama-French 三因子/五因子回归
  - PnL 按策略/方向/风格/行业分解
  - 滚动归因（walk-forward attribution）

依赖: pandas, numpy (optional)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class BrinsonResult:
    """Brinson 归因结果."""

    allocation_effect: float = 0.0
    selection_effect: float = 0.0
    interaction_effect: float = 0.0
    total_excess_return: float = 0.0
    details: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class FactorRegressionResult:
    """Fama-French 因子回归结果."""

    alpha: float = 0.0
    beta_market: float = 0.0
    beta_size: float = 0.0
    beta_value: float = 0.0
    beta_profitability: float = 0.0
    beta_investment: float = 0.0
    r_squared: float = 0.0
    adj_r_squared: float = 0.0
    alpha_t_stat: float = 0.0
    residuals: list[float] = field(default_factory=list)


def brinson_attribution(
    portfolio_weights: dict[str, float],
    benchmark_weights: dict[str, float],
    portfolio_returns: dict[str, float],
    benchmark_returns: dict[str, float],
    sectors: dict[str, str] | None = None,
) -> BrinsonResult:
    """Brinson 绩效归因分析.

    参数:
        portfolio_weights: 组合中每个资产的权重 {asset_id: weight}
        benchmark_weights: 基准中每个资产的权重 {asset_id: weight}
        portfolio_returns: 组合中每个资产的收益率 {asset_id: return}
        benchmark_returns: 基准中每个资产的收益率 {asset_id: return}
        sectors: 资产的板块分类 {asset_id: sector_name}（可选，用于按板块汇总）

    返回:
        BrinsonResult 包含 Allocation/Selection/Interaction 效应
    """
    result = BrinsonResult()
    total_benchmark_return = 0.0
    details = []

    all_assets = set(portfolio_weights.keys()) | set(benchmark_weights.keys())
    sector_groups: dict[str, list[str]] = {}
    if sectors:
        for asset in all_assets:
            sec = sectors.get(asset, "Other")
            sector_groups.setdefault(sec, []).append(asset)

    for asset in all_assets:
        pw = portfolio_weights.get(asset, 0)
        bw = benchmark_weights.get(asset, 0)
        pr = portfolio_returns.get(asset, 0)
        br = benchmark_returns.get(asset, 0)

        total_benchmark_return += bw * br

        allocation = (pw - bw) * br
        selection = bw * (pr - br)
        interaction = (pw - bw) * (pr - br)

        result.allocation_effect += allocation
        result.selection_effect += selection
        result.interaction_effect += interaction

        details.append(
            {
                "asset": asset,
                "sector": sectors.get(asset, "") if sectors else "",
                "portfolio_weight": pw,
                "benchmark_weight": bw,
                "portfolio_return": pr,
                "benchmark_return": br,
                "allocation_effect": allocation,
                "selection_effect": selection,
                "interaction_effect": interaction,
                "total_effect": allocation + selection + interaction,
            }
        )

    result.total_excess_return = (
        sum(pw * portfolio_returns.get(a, 0) for a, pw in portfolio_weights.items())
        - total_benchmark_return
    )
    result.details = details

    return result


def pnl_factor_decomposition(
    pnl_by_strategy: dict[str, float],
    pnl_by_symbol: dict[str, float],
    pnl_by_side: dict[str, tuple[float, float]],
) -> dict[str, Any]:
    """PnL 因子分解：按策略/标的/方向归因.

    返回按策略、标的、方向（多/空）分解的盈亏明细.
    """
    total_pnl = sum(pnl_by_strategy.values())

    strategy_contrib = {
        name: {
            "pnl": round(pnl, 2),
            "share_pct": round(pnl / total_pnl * 100, 1) if total_pnl != 0 else 0,
        }
        for name, pnl in sorted(pnl_by_strategy.items(), key=lambda x: -abs(x[1]))
    }

    symbol_contrib = {
        sym: {
            "pnl": round(pnl, 2),
            "share_pct": round(pnl / total_pnl * 100, 1) if total_pnl != 0 else 0,
        }
        for sym, pnl in sorted(pnl_by_symbol.items(), key=lambda x: -abs(x[1]))
    }

    long_pnl = sum(v[0] for v in pnl_by_side.values())
    short_pnl = sum(v[1] for v in pnl_by_side.values())

    return {
        "total_pnl": round(total_pnl, 2),
        "by_strategy": strategy_contrib,
        "by_symbol": symbol_contrib,
        "by_direction": {
            "long_pnl": round(long_pnl, 2),
            "short_pnl": round(short_pnl, 2),
            "long_pct": round(long_pnl / total_pnl * 100, 1) if total_pnl != 0 else 0,
            "short_pct": round(short_pnl / total_pnl * 100, 1) if total_pnl != 0 else 0,
        },
    }


def factor_regression(
    strategy_returns: list[float],
    market_returns: list[float],
    smb_returns: list[float] | None = None,
    hml_returns: list[float] | None = None,
    rmw_returns: list[float] | None = None,
    cma_returns: list[float] | None = None,
    risk_free_rate: float | None = None,
) -> FactorRegressionResult | None:
    """Fama-French 因子回归分析.

    默认做三因子回归 (Market + SMB + HML).
    若提供 rmw / cma 则做五因子回归.

    使用 numpy 的普通最小二乘法 (OLS).

    ``risk_free_rate=None`` 时用 ``common.portfolio_stats.get_risk_free_rate()``
    统一源 (M6 收敛, NT_REUSE_REDUNDANCY_AUDIT_2026-06-26; 历史默认 0.03 已并入统一源).
    """
    try:
        import numpy as np
    except ImportError:
        logger.warning("numpy 未安装，无法进行因子回归.pip install numpy")
        return None

    # M6 收敛: rf 委托统一源 (env MT_BACKTEST_RISK_FREE_RATE > DEFAULT_RISK_FREE_RATE=0.02)
    if risk_free_rate is None:
        from my_trader_pkg.common.portfolio_stats import get_risk_free_rate

        risk_free_rate = get_risk_free_rate()

    n = len(strategy_returns)
    if n < 20:
        logger.warning(f"收益率序列过短 (n={n})，至少需要 20 个观测值")
        return None

    n_data = min(n, len(market_returns))
    rf_daily = risk_free_rate / 252
    excess = np.array(strategy_returns[:n_data]) - rf_daily
    # 关键：Fama–French 的 "Market" 因子是 (R_m − R_f)，必须先扣无风险利率，
    # 否则 alpha 与 beta_market 同时承担 R_f 偏移而被偏估.SMB/HML/RMW/CMA 是
    # 多空 spread 因子，本身已是相对收益，不需要再扣 R_f.
    mkt = np.array(market_returns[:n_data]) - rf_daily

    X_cols = [mkt]
    col_names = ["Market"]

    if smb_returns is not None and len(smb_returns) >= n_data:
        X_cols.append(np.array(smb_returns[:n_data]))
        col_names.append("SMB")

    if hml_returns is not None and len(hml_returns) >= n_data:
        X_cols.append(np.array(hml_returns[:n_data]))
        col_names.append("HML")

    if rmw_returns is not None and len(rmw_returns) >= n_data:
        X_cols.append(np.array(rmw_returns[:n_data]))
        col_names.append("RMW")

    if cma_returns is not None and len(cma_returns) >= n_data:
        X_cols.append(np.array(cma_returns[:n_data]))
        col_names.append("CMA")

    X = np.column_stack(X_cols)
    X = np.column_stack([np.ones(n_data), X])

    try:
        beta = np.linalg.lstsq(X, excess, rcond=None)[0]
        residuals = excess - X @ beta
    except np.linalg.LinAlgError:
        logger.warning("因子回归矩阵奇异")
        return None

    ss_res = np.sum(residuals**2)
    ss_tot = np.sum((excess - np.mean(excess)) ** 2)
    r_squared = 1 - ss_res / ss_tot if ss_tot > 0 else 0
    adj_r_squared = 1 - (1 - r_squared) * (n_data - 1) / (n_data - len(beta))

    # 关键：旧实现 np.linalg.inv 在 X^T X 奇异时直接抛 LinAlgError，因为 try/except
    # 只包到了上面的 lstsq.改用 pinv 在共线/接近奇异时也能给出可解释的近似 SE，
    # 同时把 inv/pinv 调用单独 wrap 一层 try.
    try:
        cov = ss_res / max(1, n_data - len(beta)) * np.linalg.pinv(X.T @ X)
        se = np.sqrt(np.maximum(np.diag(cov), 0.0))
    except np.linalg.LinAlgError:
        logger.warning("因子回归协方差矩阵奇异，t-stat 退化为 0")
        se = np.zeros_like(beta)
    t_stats = beta / se if np.all(se > 0) else np.zeros_like(beta)

    result = FactorRegressionResult(
        alpha=float(beta[0]),
        beta_market=float(beta[1]) if len(beta) > 1 else 0,
        beta_size=float(beta[2]) if len(beta) > 2 else 0,
        beta_value=float(beta[3]) if len(beta) > 3 else 0,
        beta_profitability=float(beta[4]) if len(beta) > 4 else 0,
        beta_investment=float(beta[5]) if len(beta) > 5 else 0,
        r_squared=round(float(r_squared), 4),
        adj_r_squared=round(float(adj_r_squared), 4),
        alpha_t_stat=round(float(t_stats[0]), 4),
    )

    return result


# ----------------------------------------------------------------------
# 高层封装：用 DataLoader 接口拉数据 → 调底层数学函数（R-7 / R-8）
# ----------------------------------------------------------------------


def brinson_attribution_with_loader(
    portfolio_weights: dict[str, float],
    portfolio_returns: dict[str, float],
    benchmark_id: str,
    trade_date: Any,
    loader: Any,
    sectors: dict[str, str] | None = None,
) -> BrinsonResult | None:
    """从 ``BenchmarkDataLoader`` 拉基准数据，再调 :func:`brinson_attribution`.

    无基准数据返回 None.生产环境注入 Tushare/Wind loader，单测注入 Stub.
    """
    snap = loader.snapshot(benchmark_id, trade_date)
    if snap is None:
        return None
    return brinson_attribution(
        portfolio_weights=portfolio_weights,
        benchmark_weights=dict(snap.weights),
        portfolio_returns=portfolio_returns,
        benchmark_returns=dict(snap.returns),
        sectors=sectors,
    )


def fama_french_regression_with_loader(
    portfolio_returns: dict, factor_loader: Any, *, five_factor: bool = False
) -> FactorRegressionResult | None:
    """从 ``FactorDataLoader`` 拉因子时间序列，对齐到 portfolio_returns 的日期，
    再调 :func:`factor_regression`.

    portfolio_returns 形如 ``{date: daily_return}``.

    三因子（默认）使用 ``mkt_rf / smb / hml``；``five_factor=True`` 追加 ``rmw / cma``.
    底层 :func:`factor_regression` 内部会再扣一次年化无风险利率（默认 3%），所以
    这里传入的 portfolio_returns 是**毛**收益（未扣 rf），与 ``market_returns`` 在
    同一基准上对齐.
    """
    if not portfolio_returns:
        return None
    factor_names = ["mkt_rf", "smb", "hml"]
    if five_factor:
        factor_names += ["rmw", "cma"]
    dates = sorted(portfolio_returns.keys())
    series = factor_loader.time_series(factor_names, dates[0], dates[-1])

    aligned = [d for d in dates if all(d in series.get(f, {}) for f in factor_names)]
    if len(aligned) < 20:
        return None

    strategy = [float(portfolio_returns[d]) for d in aligned]
    market = [float(series["mkt_rf"][d]) for d in aligned]
    smb = [float(series["smb"][d]) for d in aligned]
    hml = [float(series["hml"][d]) for d in aligned]
    rmw = [float(series["rmw"][d]) for d in aligned] if five_factor else None
    cma = [float(series["cma"][d]) for d in aligned] if five_factor else None
    return factor_regression(
        strategy_returns=strategy,
        market_returns=market,
        smb_returns=smb,
        hml_returns=hml,
        rmw_returns=rmw,
        cma_returns=cma,
    )
