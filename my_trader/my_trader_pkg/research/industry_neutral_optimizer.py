"""组合层行业中性化优化器（cvxpy LP）.

数学
----
    maximize    w · score
    subject to  sum(w) = 1
                0 <= w <= w_max
                |sum_i_in_industry(w) - target_industry_weight| <= industry_tol
                                                  for each industry

形式上是 LP（线性目标 + 线性约束），cvxpy + ECOS/OSQP 几毫秒解.

与"信号层 demean"（``signal_publisher.neutralize_by_industry``）的区别
---------------------------------------------------------------------
- 信号层：score 减去行业均值，再按 score 排 top-N 等权
  - 优点：简单、零计算开销
  - 缺点：top-N 仍可能恰好集中在 1-2 个行业（demean 减不掉个股选择倾向）
- 组合层（本模块）：直接约束最终权重的行业暴露
  - 优点：严格保证行业中性，可灵活设 w_max / industry_tol
  - 缺点：每天要解一次 LP（~5 ms），多了一道工程依赖

设计要点
--------
- ``w_max`` 隐含持仓数下限（实际持仓 ≥ 1/w_max）.例如 w_max=1/15 时至少 15 只.
- 未匹配上行业的股票（``_unknown``）也被当作一个 dummy 行业处理，不报错
- ``target_industry_weights`` 默认等权（每行业 1/n_industries）；
  实盘对标沪深 300 时可传成分股的真实行业权重
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class IndustryNeutralResult:
    weights: pd.Series  # index = qlib_symbol, value = weight (剔除 ≈ 0 的)
    n_holdings: int  # 实际持仓数（weight > min_weight_keep）
    industry_exposure: pd.Series  # index = industry, value = weight 总和
    objective_value: float  # 解出的 w·score
    solve_status: str  # cvxpy 求解状态


def solve_industry_neutral_weights(
    scores: pd.Series,
    industry_map: dict[str, str],
    *,
    w_max: float = 1.0 / 15,
    industry_tol: float = 0.10,
    target_industry_weights: dict[str, float] | None = None,
    min_weight_keep: float = 1e-4,
    long_only: bool = True,
    solver: str | None = None,
) -> IndustryNeutralResult:
    """LP：解行业中性的权重向量.

    Parameters
    ----------
    scores : index = qlib_symbol，value = 预测分数（越大越看多）
    industry_map : ``{qlib_symbol: industry_name}``；缺失股票打 ``_unknown``
    w_max : 单只权重上限（隐含持仓数下限 ≈ 1/w_max）
    industry_tol : 行业总权重偏离目标的最大绝对值（默认 10%）
    target_industry_weights : ``{industry: target_weight}``，None = 等权（每行业 1/n）
    min_weight_keep : 解后 weight < 此值视为 0（剔除噪声）
    long_only : True 只允许 w >= 0；False 允许做空（A 股一般 long-only）
    solver : cvxpy 求解器（None = 自动选）；可选 ``ECOS_BB`` / ``OSQP`` / ``CLARABEL``

    Returns
    -------
    IndustryNeutralResult.``weights`` 已 normalize 到 sum=1.
    """
    try:
        import cvxpy as cp
    except ImportError as e:
        raise RuntimeError("cvxpy 未安装；请 `uv sync`") from e

    if scores.empty:
        raise ValueError("scores 为空")

    # 按 qlib_symbol 排序，确保索引对齐
    scores = scores.dropna().sort_index()
    symbols = scores.index.tolist()
    n = len(symbols)

    # 行业向量：每只股票一个行业
    industries = [industry_map.get(s, "_unknown") for s in symbols]
    unique_industries = sorted(set(industries))
    n_ind = len(unique_industries)

    # 默认目标：每行业 1/n_ind
    if target_industry_weights is None:
        target = {ind: 1.0 / n_ind for ind in unique_industries}
    else:
        # 缺失的行业 target=0；归一化到 sum=1
        total = sum(target_industry_weights.get(i, 0.0) for i in unique_industries)
        if total <= 0:
            raise ValueError("target_industry_weights 全为 0")
        target = {i: target_industry_weights.get(i, 0.0) / total for i in unique_industries}

    # 构 stock × industry 0/1 关联矩阵
    M: np.ndarray = np.zeros((n, n_ind), dtype=np.float64)
    for i, ind in enumerate(industries):
        j = unique_industries.index(ind)
        M[i, j] = 1.0

    # cvxpy 变量
    w = cp.Variable(n)
    constraints = [cp.sum(w) == 1]
    if long_only:
        constraints.append(w >= 0)
        constraints.append(w <= w_max)
    else:
        constraints.append(w >= -w_max)
        constraints.append(w <= w_max)

    # 行业约束：M.T @ w (n_ind,) 在 [target - tol, target + tol] 内
    industry_w = M.T @ w  # (n_ind,) cvxpy expr
    target_vec = np.array([target[i] for i in unique_industries])
    constraints.append(industry_w >= target_vec - industry_tol)
    constraints.append(industry_w <= target_vec + industry_tol)

    objective = cp.Maximize(scores.values @ w)
    problem = cp.Problem(objective, constraints)
    problem.solve(solver=solver) if solver else problem.solve()

    if problem.status not in ("optimal", "optimal_inaccurate"):
        # 约束太紧；放松 industry_tol 重试一次
        logger.warning(
            "cvxpy 解 status=%s，自动放松 industry_tol 至 %.2f 重试",
            problem.status,
            industry_tol * 2,
        )
        constraints[-2] = industry_w >= target_vec - industry_tol * 2
        constraints[-1] = industry_w <= target_vec + industry_tol * 2
        problem = cp.Problem(objective, constraints)
        problem.solve(solver=solver) if solver else problem.solve()
        if problem.status not in ("optimal", "optimal_inaccurate"):
            raise RuntimeError(f"cvxpy 求解失败 status={problem.status}")

    weights = pd.Series(np.asarray(w.value).ravel(), index=symbols)
    weights = weights.where(weights >= min_weight_keep, 0.0)
    s = weights.sum()
    if s <= 0:
        raise RuntimeError("LP 解出全 0 权重")
    weights = weights / s  # 重新归一化（剔除小权重后）
    weights = weights[weights > 0].sort_values(ascending=False)

    # 行业暴露
    ind_exposure = pd.Series(
        {
            ind: float(
                weights.reindex(
                    [s for s, i in zip(symbols, industries, strict=False) if i == ind],
                    fill_value=0.0,
                ).sum()
            )
            for ind in unique_industries
        }
    )

    return IndustryNeutralResult(
        weights=weights,
        n_holdings=int((weights > 0).sum()),
        industry_exposure=ind_exposure,
        objective_value=float(problem.value) if problem.value is not None else float("nan"),
        solve_status=str(problem.status),
    )


__all__ = ["IndustryNeutralResult", "solve_industry_neutral_weights"]
