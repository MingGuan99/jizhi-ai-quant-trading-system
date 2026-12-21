"""因子评估增强模块 —— 衰减分析 / IC_IR / 分层回测 / 相关性 / 冗余分析

与 factor_generator 中的单一 IC 评估互补，提供深度因子质量诊断.
纯 pandas + numpy，零外部依赖.

主要功能
--------
- **衰减分析**: 多 horizon IC 曲线，判断因子半衰期
- **IC_IR**: IC 信息比率 = mean(IC) / std(IC)
- **分层回测**: 按因子值分组，计算各组收益和多空 spread
- **相关性分析**: 因子间截面相关矩阵 / 增量 IC
- **稳定性指标**: IC 正显著比例 / Rank Autocorrelation (换手率代理)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

TRADING_DAYS_PER_YEAR = 252


# ═══════════════════════════════════════════════════════════════════════════
# 1. 多周期 IC 衰减分析
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class DecayResult:
    expression: str
    horizons: list[int]
    ic_by_horizon: dict[int, float]
    rank_ic_by_horizon: dict[int, float]
    ic_ir_by_horizon: dict[int, float]
    ic_positive_ratio: dict[int, float]
    half_life_days: int | None
    decay_curve: dict[str, list[float]]


def compute_decay(
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    expression: str = "",
    *,
    horizons: list[int] | None = None,
) -> DecayResult:
    """多周期 IC 衰减分析.

    Parameters
    ----------
    factor_values : index=datetime, columns=instrument_id, value=因子值
    close_panel : index=datetime, columns=instrument_id (qlib_symbol)
    horizons : 未来窗口列表，默认 [1, 2, 5, 10, 20, 40, 60]
    """
    if horizons is None:
        horizons = [1, 2, 5, 10, 20, 40, 60]

    fv = factor_values.replace([np.inf, -np.inf], np.nan)
    ic_by_horizon: dict[int, float] = {}
    rank_ic_by_horizon: dict[int, float] = {}
    ic_ir_by_horizon: dict[int, float] = {}
    ic_positive_ratio: dict[int, float] = {}
    decay_data: dict[str, list[float]] = {"horizons": [], "ic": [], "rank_ic": [], "ic_ir": []}

    for h in horizons:
        if h >= len(close_panel):
            continue
        # N-029 (2026-08-16): 口径与训练/回测对齐 —— 可执行收益
        # close(T+h+1)/close(T+1)-1 (T+1 买 → T+h+1 卖); 原 T→T+h 与
        # Alpha158 label / portfolio_simulator 差一个交易日锚点.
        forward_returns = close_panel.shift(-(h + 1)) / close_panel.shift(-1) - 1.0
        ic, ic_std, positive_ratio = _compute_ic_summary(fv, forward_returns)
        rank_ic, _rank_ic_std = _compute_rank_ic_stats(fv, forward_returns)

        ic_by_horizon[h] = ic
        rank_ic_by_horizon[h] = rank_ic
        ic_ir_by_horizon[h] = ic / ic_std if ic_std and ic_std > 0 else float("nan")
        ic_positive_ratio[h] = positive_ratio

        decay_data["horizons"].append(float(h))
        decay_data["ic"].append(ic)
        decay_data["rank_ic"].append(rank_ic)
        decay_data["ic_ir"].append(ic / ic_std if ic_std and ic_std > 0 else float("nan"))

    half_life = _estimate_half_life(
        horizons, [ic_by_horizon.get(h, float("nan")) for h in horizons]
    )

    return DecayResult(
        expression=expression,
        horizons=horizons,
        ic_by_horizon=ic_by_horizon,
        rank_ic_by_horizon=rank_ic_by_horizon,
        ic_ir_by_horizon=ic_ir_by_horizon,
        ic_positive_ratio=ic_positive_ratio,
        half_life_days=half_life,
        decay_curve=decay_data,
    )


def _estimate_half_life(horizons: list[int], ics: list[float]) -> int | None:
    valid = [
        (h, abs(ic))
        for h, ic in zip(horizons, ics, strict=False)
        if not np.isnan(ic) and abs(ic) > 0
    ]
    if len(valid) < 2:
        return None
    max_ic = max(v[1] for v in valid)
    half_threshold = max_ic / 2.0
    for h, ic in valid:
        if ic <= half_threshold:
            return h
    return None


def _compute_daily_ics(factor_values: pd.DataFrame, forward_returns: pd.DataFrame) -> list[float]:
    common_idx = factor_values.index.intersection(forward_returns.index)
    ic_list = []
    for dt in common_idx:
        fv = factor_values.loc[dt].dropna()
        fr = forward_returns.loc[dt]
        common_cols = fv.index.intersection(fr.dropna().index)
        if len(common_cols) < 10:
            continue
        corr = fv[common_cols].astype(float).corr(fr[common_cols].astype(float))
        if not np.isnan(corr):
            ic_list.append(corr)
    return ic_list


def _compute_ic_stats(
    factor_values: pd.DataFrame, forward_returns: pd.DataFrame
) -> tuple[float, float]:
    ic_list = _compute_daily_ics(factor_values, forward_returns)
    if not ic_list:
        return float("nan"), float("nan")
    arr = np.array(ic_list)
    return float(np.mean(arr)), float(np.std(arr, ddof=0))


def _compute_rank_ic_stats(
    factor_values: pd.DataFrame, forward_returns: pd.DataFrame
) -> tuple[float, float]:
    common_idx = factor_values.index.intersection(forward_returns.index)
    rc_list = []
    for dt in common_idx:
        fv = factor_values.loc[dt].dropna()
        fr = forward_returns.loc[dt]
        common_cols = fv.index.intersection(fr.dropna().index)
        if len(common_cols) < 10:
            continue
        corr = fv[common_cols].rank().corr(fr[common_cols].rank())
        if not np.isnan(corr):
            rc_list.append(corr)
    if not rc_list:
        return float("nan"), float("nan")
    arr = np.array(rc_list)
    return float(np.mean(arr)), float(np.std(arr, ddof=0))


def _compute_ic_positive_ratio(factor_values: pd.DataFrame, forward_returns: pd.DataFrame) -> float:
    ic_list = _compute_daily_ics(factor_values, forward_returns)
    if not ic_list:
        return float("nan")
    return float(np.mean(np.array(ic_list) > 0))


def _compute_ic_summary(
    factor_values: pd.DataFrame, forward_returns: pd.DataFrame
) -> tuple[float, float, float]:
    """同一日 IC 序列供均值、标准差和正比例复用。"""
    ic_list = _compute_daily_ics(factor_values, forward_returns)
    if not ic_list:
        return float("nan"), float("nan"), float("nan")
    arr = np.array(ic_list)
    return float(np.mean(arr)), float(np.std(arr, ddof=0)), float(np.mean(arr > 0))


# ═══════════════════════════════════════════════════════════════════════════
# 2. 分层回测 (Quantile Analysis)
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class QuantileResult:
    expression: str
    n_quantiles: int
    quantile_returns: dict[int, float]
    long_short_spread: float
    spread_monotonic: bool
    quantile_curve: dict[str, list[float]]
    avg_return_top: float
    avg_return_bottom: float


def compute_quantile_returns(
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    expression: str = "",
    *,
    n_quantiles: int = 10,
    horizon: int = 2,
    top_is_long: bool = True,
) -> QuantileResult:
    """按因子值分组，计算各组未来收益.

    Parameters
    ----------
    factor_values : index=datetime, columns=instrument_id
    close_panel : index=datetime, columns=instrument_id
    n_quantiles : 分组数 (5 或 10)
    horizon : 未来收益窗口 (天)
    top_is_long : True = 最高因子值为 Q1 (多头)；False = 最高为 Q10
    """
    forward_returns = close_panel.shift(-(horizon + 1)) / close_panel.shift(-1) - 1.0
    common_idx = factor_values.index.intersection(forward_returns.index)

    quantile_daily: dict[int, list[float]] = {q: [] for q in range(1, n_quantiles + 1)}

    for dt in common_idx:
        fv = factor_values.loc[dt].dropna()
        fr = forward_returns.loc[dt]
        common_cols = fv.index.intersection(fr.dropna().index)
        if len(common_cols) < n_quantiles * 3:
            continue
        fv_c = fv[common_cols]
        fr_c = fr[common_cols]
        labels = pd.qcut(fv_c, n_quantiles, labels=False, duplicates="drop") + 1
        if top_is_long:
            # RSHA-07: duplicates="drop" 下实际组数 m 可能 < n_quantiles (重复值
            # 因子如 sign ±1), 反转必须按 m —— 用 n 会组标签错位, top_q=1 恒空,
            # spread=NaN 且逐日聚合的是语义漂移的组.
            m = int(labels.max())
            labels = m + 1 - labels
        for q in range(1, n_quantiles + 1):
            mask = labels == q
            if mask.sum() > 0:
                quantile_daily[q].append(float(fr_c[mask].mean()))

    quantile_returns = {}
    quantile_curve_data: dict[str, list[float]] = {
        "quantiles": list(range(1, n_quantiles + 1)),
        "returns": [],
    }
    for q in range(1, n_quantiles + 1):
        vals = quantile_daily[q]
        avg = float(np.mean(vals)) if vals else float("nan")
        quantile_returns[q] = avg
        quantile_curve_data["returns"].append(avg)

    top_q = 1 if top_is_long else n_quantiles
    bottom_q = n_quantiles if top_is_long else 1
    valid_returns = [quantile_returns.get(q, float("nan")) for q in range(1, n_quantiles + 1)]
    valid_returns_clean = [v for v in valid_returns if not np.isnan(v)]
    monotonic = len(valid_returns_clean) >= 3 and (
        all(
            valid_returns_clean[i] >= valid_returns_clean[i + 1]
            for i in range(len(valid_returns_clean) - 1)
        )
        if top_is_long
        else all(
            valid_returns_clean[i] <= valid_returns_clean[i + 1]
            for i in range(len(valid_returns_clean) - 1)
        )
    )

    top_ret = quantile_returns.get(top_q, float("nan"))
    bottom_ret = quantile_returns.get(bottom_q, float("nan"))
    spread = (
        (top_ret - bottom_ret) if not (np.isnan(top_ret) or np.isnan(bottom_ret)) else float("nan")
    )

    return QuantileResult(
        expression=expression,
        n_quantiles=n_quantiles,
        quantile_returns=quantile_returns,
        long_short_spread=spread,
        spread_monotonic=monotonic,
        quantile_curve=quantile_curve_data,
        avg_return_top=top_ret,
        avg_return_bottom=bottom_ret,
    )


# ═══════════════════════════════════════════════════════════════════════════
# 3. 因子稳定性指标
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class StabilityResult:
    expression: str
    ic_ir: float
    ic_mean: float
    ic_std: float
    ic_positive_ratio: float
    rank_autocorr: float
    coverage_ratio: float


def compute_stability(
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    expression: str = "",
    *,
    horizon: int = 2,
    autocorr_lag: int = 1,
) -> StabilityResult:
    """计算因子稳定性综合指标.

    - IC_IR = mean(IC) / std(IC)
    - Rank Autocorr = 前后两期因子排名相关性（换手率代理）
    - Coverage Ratio = 有效因子值覆盖率
    """
    fv = factor_values.replace([np.inf, -np.inf], np.nan)
    forward_returns = close_panel.shift(-(horizon + 1)) / close_panel.shift(-1) - 1.0
    ic_mean, ic_std, ic_pos_ratio = _compute_ic_summary(fv, forward_returns)
    ic_ir = ic_mean / ic_std if ic_std and ic_std > 0 else float("nan")

    rank_autocorr = _compute_rank_autocorr(fv, lag=autocorr_lag)
    coverage = float(fv.notna().sum().sum() / max(1, fv.size))

    return StabilityResult(
        expression=expression,
        ic_ir=ic_ir,
        ic_mean=ic_mean,
        ic_std=ic_std,
        ic_positive_ratio=ic_pos_ratio,
        rank_autocorr=rank_autocorr,
        coverage_ratio=coverage,
    )


def _compute_rank_autocorr(factor_values: pd.DataFrame, lag: int = 1) -> float:
    """计算因子 Rank Autocorrelation: 相邻交易日因子截面排名的平均相关性."""
    fv = factor_values.replace([np.inf, -np.inf], np.nan)
    corrs = []
    dates = sorted(fv.index)
    for i in range(len(dates) - lag):
        t0, t1 = dates[i], dates[i + lag]
        rank0 = fv.loc[t0].rank()
        rank1 = fv.loc[t1].rank()
        common = rank0.dropna().index.intersection(rank1.dropna().index)
        if len(common) < 10:
            continue
        corr = rank0[common].corr(rank1[common])
        if not np.isnan(corr):
            corrs.append(corr)
    if not corrs:
        return float("nan")
    return float(np.mean(corrs))


# ═══════════════════════════════════════════════════════════════════════════
# 4. 因子相关性 / 冗余分析
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class CorrelationResult:
    expressions: list[str]
    correlation_matrix: list[list[float]]
    labels: list[str]
    redundant_groups: list[list[str]]
    pca_explained_variance: list[float]


def compute_factor_correlation(
    factor_panels: dict[str, pd.DataFrame],
    *,
    corr_threshold: float = 0.7,
) -> CorrelationResult:
    """计算多个因子之间的截面平均相关矩阵.

    Parameters
    ----------
    factor_panels : {expression: DataFrame(index=datetime, columns=instrument_id)}
    corr_threshold : 高于此阈值的归为冗余组

    Returns
    -------
    CorrelationResult 含相关矩阵、冗余分组、PCA 解释方差
    """
    expressions = list(factor_panels.keys())
    if len(expressions) < 2:
        return CorrelationResult(
            expressions=expressions,
            correlation_matrix=[[1.0]],
            labels=expressions,
            redundant_groups=[],
            pca_explained_variance=[1.0],
        )

    n = len(expressions)
    corr_mat = np.zeros((n, n))
    labels: list[str] = []

    for i, e1 in enumerate(expressions):
        short_label = e1[:30] + ("..." if len(e1) > 30 else "")
        labels.append(short_label)
        fv1 = factor_panels[e1].replace([np.inf, -np.inf], np.nan)
        for j, e2 in enumerate(expressions):
            if i == j:
                corr_mat[i, j] = 1.0
                continue
            if j < i:
                continue
            fv2 = factor_panels[e2].replace([np.inf, -np.inf], np.nan)
            daily_corrs = []
            common_idx = fv1.index.intersection(fv2.index)
            for dt in common_idx:
                r1 = fv1.loc[dt].dropna()
                r2 = fv2.loc[dt].dropna()
                common = r1.index.intersection(r2.index)
                if len(common) < 10:
                    continue
                corr = r1[common].corr(r2[common])
                if not np.isnan(corr):
                    daily_corrs.append(corr)
            avg_corr = float(np.mean(daily_corrs)) if daily_corrs else float("nan")
            corr_mat[i, j] = avg_corr
            corr_mat[j, i] = avg_corr

    corr_list: list[list[float]] = corr_mat.tolist()

    redundant_groups = _find_redundant_groups(expressions, corr_mat, corr_threshold)

    pca_var = _compute_pca_variance(corr_mat)

    return CorrelationResult(
        expressions=expressions,
        correlation_matrix=corr_list,
        labels=labels,
        redundant_groups=redundant_groups,
        pca_explained_variance=pca_var,
    )


def _find_redundant_groups(
    expressions: list[str], corr_mat: np.ndarray, threshold: float
) -> list[list[str]]:
    n = len(expressions)
    visited = set()
    groups = []
    for i in range(n):
        if i in visited:
            continue
        group = [expressions[i]]
        for j in range(i + 1, n):
            if j in visited:
                continue
            if not np.isnan(corr_mat[i, j]) and corr_mat[i, j] >= threshold:
                group.append(expressions[j])
                visited.add(j)
        if len(group) > 1:
            groups.append(group)
        visited.add(i)
    return groups


def _compute_pca_variance(corr_mat: np.ndarray) -> list[float]:
    try:
        eigvals = np.linalg.eigvalsh(corr_mat)
        eigvals = eigvals[eigvals > 0]
        total = eigvals.sum()
        if total > 0:
            return (eigvals[::-1] / total).tolist()
    except Exception:
        logger.debug("特征值分解失败, 有效秩按空列表返回", exc_info=True)
    return []


# ═══════════════════════════════════════════════════════════════════════════
# 5. 增量 IC 分析
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class IncrementalICResult:
    expression: str
    base_expressions: list[str]
    base_ic: float
    combined_ic: float
    marginal_ic: float


def compute_incremental_ic(
    factor_values: pd.DataFrame,
    base_factors: dict[str, pd.DataFrame],
    close_panel: pd.DataFrame,
    expression: str = "",
    *,
    horizon: int = 2,
) -> IncrementalICResult:
    """计算新因子在已有因子集合之外提供的增量 IC.

    用新因子对已有因子截面回归取残差，残差的 IC 即为增量 IC.
    """
    forward_returns = close_panel.shift(-(horizon + 1)) / close_panel.shift(-1) - 1.0
    fv = factor_values.replace([np.inf, -np.inf], np.nan)

    base_expressions = list(base_factors.keys())
    if not base_factors:
        ic_base, _ = _compute_ic_stats(fv, forward_returns)
        return IncrementalICResult(
            expression=expression,
            base_expressions=base_expressions,
            base_ic=0.0,
            combined_ic=ic_base,
            marginal_ic=ic_base,
        )

    marginal_ics = []
    base_ics = []
    combined_ics = []  # N-040a: 真实组合 IC (回归拟合值 vs 收益), 原为 base_ic 占位
    common_idx = fv.index.intersection(forward_returns.index)

    for dt in common_idx:
        new_fv = fv.loc[dt].dropna()
        fr = forward_returns.loc[dt].dropna()
        all_instruments = set(new_fv.index) & set(fr.index)
        for bf in base_factors.values():
            all_instruments &= set(bf.columns)

        if len(all_instruments) < 20:
            continue

        inst_list = sorted(all_instruments)
        y = pd.Series(new_fv[inst_list].values, index=inst_list)
        X = pd.DataFrame({k: bf.loc[dt, inst_list].values for k, bf in base_factors.items()})
        X = X.dropna(axis=1, how="all").fillna(0.0)

        if X.shape[1] == 0:
            continue

        try:
            beta = np.linalg.lstsq(X.values, y.values, rcond=None)[0]
            residual = y.values - X.values @ beta
        except Exception:
            logger.debug("残差化回归失败跳过该因子", exc_info=True)
            continue

        residual_s = pd.Series(residual, index=inst_list)
        corr_resid = residual_s.corr(fr[inst_list])
        if not np.isnan(corr_resid):
            marginal_ics.append(corr_resid)

        fit_pred = pd.Series(X.values @ beta, index=inst_list)
        corr_comb = fit_pred.corr(fr[inst_list])
        if not np.isnan(corr_comb):
            combined_ics.append(corr_comb)

        corr_raw = y.corr(fr[inst_list])
        if not np.isnan(corr_raw):
            base_ics.append(corr_raw)

    marginal_ic = float(np.mean(marginal_ics)) if marginal_ics else float("nan")
    base_ic = float(np.mean(base_ics)) if base_ics else float("nan")
    combined_ic = float(np.mean(combined_ics)) if combined_ics else float("nan")

    return IncrementalICResult(
        expression=expression,
        base_expressions=base_expressions,
        base_ic=base_ic,
        combined_ic=combined_ic,
        marginal_ic=marginal_ic,
    )


# ═══════════════════════════════════════════════════════════════════════════
# 6. 综合评估
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class FactorDiagnostics:
    expression: str
    decay: DecayResult | None
    quantile: QuantileResult | None
    stability: StabilityResult | None
    score: float
    verdict: str


def diagnose_factor(
    expression: str,
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    horizons: list[int] | None = None,
    n_quantiles: int = 10,
) -> FactorDiagnostics:
    """一站式因子诊断：衰减 + 分层 + 稳定性 → 综合评分 + 评价.

    Parameters
    ----------
    expression : 因子表达式字符串
    factor_values : 因子值面板
    close_panel : close 价格面板
    horizons : 衰减分析的 horizon 列表
    n_quantiles : 分层回测分组数
    """
    fv = factor_values.replace([np.inf, -np.inf], np.nan)

    try:
        decay = compute_decay(fv, close_panel, expression, horizons=horizons)
    except Exception as e:
        logger.warning("衰减分析失败: %s", e)
        decay = None

    try:
        quantile = compute_quantile_returns(fv, close_panel, expression, n_quantiles=n_quantiles)
    except Exception as e:
        logger.warning("分层回测失败: %s", e)
        quantile = None

    try:
        stability = compute_stability(fv, close_panel, expression)
    except Exception as e:
        logger.warning("稳定性分析失败: %s", e)
        stability = None

    score, verdict = _score_factor(decay, quantile, stability)
    return FactorDiagnostics(
        expression=expression,
        decay=decay,
        quantile=quantile,
        stability=stability,
        score=score,
        verdict=verdict,
    )


def _score_factor(
    decay: DecayResult | None,
    quantile: QuantileResult | None,
    stability: StabilityResult | None,
) -> tuple[float, str]:
    score = 0.0
    reasons: list[str] = []

    if stability is not None and not np.isnan(stability.ic_ir):
        if stability.ic_ir >= 1.0:
            score += 3.0
            reasons.append("高 IC_IR")
        elif stability.ic_ir >= 0.5:
            score += 1.5
            reasons.append("中等 IC_IR")
        else:
            score += 0.3
            reasons.append("低 IC_IR")

    if quantile is not None and not np.isnan(quantile.long_short_spread):
        spread_pct = abs(quantile.long_short_spread)
        if spread_pct > 0.005 and quantile.spread_monotonic:
            score += 3.0
            reasons.append("单调 spread")
        elif spread_pct > 0.002:
            score += 1.0
            reasons.append("有 spread 但不单调")
        else:
            score += 0.2
            reasons.append("spread 微弱")

    if decay is not None and decay.half_life_days is not None:
        if decay.half_life_days >= 20:
            score += 2.0
            reasons.append(f"半衰期长 ({decay.half_life_days}d)")
        elif decay.half_life_days >= 5:
            score += 1.0
            reasons.append(f"半衰期中等 ({decay.half_life_days}d)")
        else:
            score += 0.5
            reasons.append("半衰期短")

    if stability is not None and not np.isnan(stability.rank_autocorr):
        if 0.85 <= stability.rank_autocorr <= 0.98:
            score += 1.0
            reasons.append("换手合理")
        elif stability.rank_autocorr < 0.85:
            score += 0.3
            reasons.append("换手偏高")

    if score >= 6:
        verdict = f"优秀 ({', '.join(reasons)})"
    elif score >= 3:
        verdict = f"良好 ({', '.join(reasons)})"
    elif score >= 1:
        verdict = f"一般 ({', '.join(reasons)})"
    else:
        verdict = f"较差 ({', '.join(reasons)})"

    return score, verdict


# ═══════════════════════════════════════════════════════════════════════════
# 导出
# ═══════════════════════════════════════════════════════════════════════════

__all__ = [
    "CorrelationResult",
    "DecayResult",
    "FactorDiagnostics",
    "IncrementalICResult",
    "QuantileResult",
    "StabilityResult",
    "_compute_ic_stats",
    "_compute_rank_autocorr",
    "_compute_rank_ic_stats",
    "compute_decay",
    "compute_factor_correlation",
    "compute_incremental_ic",
    "compute_quantile_returns",
    "compute_stability",
    "diagnose_factor",
]
