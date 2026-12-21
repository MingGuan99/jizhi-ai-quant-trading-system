"""实时风险分析模块

提供投资组合级别的风险度量：
  - VaR (Value at Risk): 在给定置信水平下，投资组合在指定时间范围内的最大可能损失
  - CVaR (Conditional VaR / Expected Shortfall): 超过 VaR 阈值时的平均损失
  - 最大回撤 (Maximum Drawdown)
  - 夏普比率 (Sharpe Ratio)
  - Beta 系数

计算方法：
  - 历史模拟法 (Historical Simulation)
  - 参数法 (Variance-Covariance)
  - 蒙特卡洛模拟 (Monte Carlo)

使用方式:
  from risk_analytics import RiskAnalytics
  analytics = RiskAnalytics()
  var = analytics.compute_var(returns, confidence=0.95, method='historical')
  cvar = analytics.compute_cvar(returns, confidence=0.95)

设计原则
--------
- **NT 复用优先（2026-08-21 收敛）**：Sharpe/Sortino/年化波动继续委托
  ``common.portfolio_stats``；历史法 VaR/CVaR 使用稳定的纯 Python 经验统计，避免
  依赖 rc7 已移除的 ``nautilus_pyo3``；参数法/蒙特卡洛
  VaR、组合风险（集中度/相关性聚合）、带峰值谷值索引的最大回撤为 NT 缺失能力，保留自研。
- **纯函数优先**：所有计算方法为无副作用的纯函数，便于测试和组合
- **防御式编程**：对空输入、NaN、Inf 做安全降级，返回 0 或 NaN 而非抛异常
- **Linux 兼容**：无 Windows 专有 API，可在华鑫共享服务器上运行
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------


def _safe_array(data: list[float]) -> list[float]:
    """过滤 NaN/Inf，返回安全浮点列表."""
    return [x for x in data if math.isfinite(x)]


def _mean(data: list[float]) -> float:
    if not data:
        return 0.0
    return sum(data) / len(data)


def _std(data: list[float], ddof: int = 1) -> float:
    """样本标准差（ddof=1 为无偏估计）."""
    n = len(data)
    if n < 2:
        return 0.0
    m = _mean(data)
    variance = sum((x - m) ** 2 for x in data) / (n - ddof)
    return math.sqrt(max(0.0, variance))


# ---------------------------------------------------------------------------
# 核心类
# ---------------------------------------------------------------------------


@dataclass
class PortfolioPosition:
    """持仓信息，用于组合风险计算."""

    instrument_id: str
    quantity: float
    market_value: float
    weight: float = 0.0  # 由 compute_portfolio_risk 自动计算
    # BUG-R1 修复：多空方向。LONG/BUY_LONG 为多头，SHORT/SELL_SHORT 为空头。
    # 压测 PnL 计算时空头需反转 shock 方向（市场跌时空头盈利）。
    side: str = "LONG"


@dataclass
class RiskReport:
    """风险报告数据结构."""

    var_historical: float = 0.0
    var_parametric: float = 0.0
    var_monte_carlo: float = 0.0
    cvar: float = 0.0
    max_drawdown: float = 0.0
    max_drawdown_duration: int = 0  # 回撤持续期数
    sharpe_ratio: float = 0.0
    sortino_ratio: float = 0.0
    beta: float = 0.0
    annualized_volatility: float = 0.0
    # 组合级 VaR/CVaR: None = 暂不可用 (缺各标的历史波动率, 无法换算为真实风险值)
    portfolio_var: float | None = None
    portfolio_cvar: float | None = None
    position_count: int = 0
    total_exposure: float = 0.0
    concentration_top1: float = 0.0
    concentration_top5: float = 0.0
    warnings: list[str] = field(default_factory=list)


class RiskAnalytics:
    """实时风险分析引擎.

    所有计算方法均为无状态纯函数，实例仅用于方法命名空间组织.
    线程安全：无共享可变状态.
    """

    # 年化交易日数（A 股约 242 天，取 252 为国际惯例）
    TRADING_DAYS_PER_YEAR = 252

    # 蒙特卡洛默认参数
    # C1-03 收敛 (2026-05-09): 类常量保留为 fallback, 真实运行时走
    # ConfigManager (risk.var.mc_default_simulations / time_horizon_days).
    MC_DEFAULT_SIMULATIONS = 10_000
    MC_DEFAULT_TIME_HORIZON = 1  # 1 天

    @classmethod
    def _get_mc_default_simulations(cls) -> int:
        try:
            from my_trader_pkg.configs import get_config

            return get_config().get_int(
                "risk.var.mc_default_simulations",
                cls.MC_DEFAULT_SIMULATIONS,
            )
        except Exception:
            return cls.MC_DEFAULT_SIMULATIONS

    @classmethod
    def _get_mc_default_time_horizon(cls) -> int:
        try:
            from my_trader_pkg.configs import get_config

            return get_config().get_int(
                "risk.var.mc_default_time_horizon_days",
                cls.MC_DEFAULT_TIME_HORIZON,
            )
        except Exception:
            return cls.MC_DEFAULT_TIME_HORIZON

    # -----------------------------------------------------------------------
    # VaR 计算
    # -----------------------------------------------------------------------

    def compute_var(
        self,
        returns: list[float],
        confidence: float = 0.95,
        method: str = "historical",
        seed: int | None = None,
    ) -> float:
        """计算 Value at Risk.

        Parameters
        ----------
        returns : list[float]
            收益率序列（小数形式，如 0.01 = 1%）
        confidence : float
            置信水平，默认 0.95
        method : str
            计算方法：'historical' / 'parametric' / 'monte_carlo'
        seed : int | None
            蒙特卡洛法随机种子；None 表示不固定（与历史行为一致）

        Returns
        -------
        float
            VaR 值（正数，表示可能的最大损失比例；正漂移样本无尾部损失时
            clamp 到 0，不返回负值）
        """
        safe = _safe_array(returns)
        if len(safe) < 2:
            return 0.0

        if not (0.0 < confidence < 1.0):
            logger.warning(f"VaR 置信度 {confidence} 超出 (0,1) 范围，使用 0.95")
            confidence = 0.95

        if method == "historical":
            result = self._var_historical(safe, confidence)
        elif method == "parametric":
            result = self._var_parametric(safe, confidence)
        elif method == "monte_carlo":
            result = self._var_monte_carlo(safe, confidence, seed=seed)
        else:
            logger.warning(f"未知 VaR 方法 '{method}'，使用历史模拟法")
            result = self._var_historical(safe, confidence)

        if result < 0.0:
            # 第八轮 G2 转交修复: 正漂移样本下历史/参数/蒙特卡洛均可能得负值
            # （收益分位点为正 → 无尾部损失），违背 docstring「正数 = 最大损失
            # 比例」契约；clamp 到 0 并告警。
            logger.warning(
                f"compute_var({method}) 得负值 {result:.6f}（样本无尾部损失），clamp 到 0"
            )
            return 0.0
        return result

    def _var_historical(self, returns: list[float], confidence: float) -> float:
        """历史模拟法 VaR：直接对损失序列取经验分位数。

        rc7 wheel 不再提供 ``nautilus_pyo3``；经验分位数是稳定、可复现的
        历史模拟定义，不依赖 NT 私有扩展模块。
        """
        losses: np.ndarray = np.asarray([-value for value in returns], dtype=float)
        return float(np.percentile(losses, confidence * 100.0))

    def _var_parametric(self, returns: list[float], confidence: float) -> float:
        """参数法 VaR：假设正态分布，mu - z * sigma.

        NT 无参数法 (仅历史模拟法), 保留自研 (NT 缺失能力).
        """
        arr = np.array(returns)
        mu = float(np.mean(arr))
        sigma = float(np.std(arr, ddof=1))
        if sigma <= 0:
            return 0.0
        # scipy.stats.norm.ppf 的近似：标准正态分位数近似公式
        z = self._norm_ppf(confidence)
        return -(mu - z * sigma)

    def _var_monte_carlo(
        self,
        returns: list[float],
        confidence: float,
        n_sims: int | None = None,
        time_horizon: int | None = None,
        seed: int | None = None,
    ) -> float:
        """蒙特卡洛模拟 VaR.

        基于历史收益率的均值和标准差，生成随机路径，
        取模拟分布的分位点作为 VaR. NT 无蒙特卡洛法, 保留自研 (NT 缺失能力).
        """
        # C1-03 收敛 (2026-05-09): 默认走 ConfigManager.
        n_sims = n_sims or self._get_mc_default_simulations()
        time_horizon = time_horizon or self._get_mc_default_time_horizon()

        mu = _mean(returns)
        sigma = _std(returns)

        if sigma <= 0:
            return 0.0

        # 第八轮 G2 转交修复: 可选 seed 使结果可复现（审计/回测需要）;
        # None 走 default_rng 随机种子, 与历史行为一致.
        rng = np.random.default_rng(seed)
        simulated = rng.normal(
            loc=mu * time_horizon,
            scale=sigma * math.sqrt(time_horizon),
            size=n_sims,
        )
        return float(-np.percentile(simulated, (1 - confidence) * 100))

    # -----------------------------------------------------------------------
    # CVaR 计算
    # -----------------------------------------------------------------------

    def compute_cvar(
        self,
        returns: list[float],
        confidence: float = 0.95,
    ) -> float:
        """计算 Conditional VaR (Expected Shortfall).

        超过 VaR 阈值的尾部损失的平均值.

        Parameters
        ----------
        returns : list[float]
            收益率序列
        confidence : float
            置信水平

        Returns
        -------
        float
            CVaR 值（正数，表示尾部平均损失比例）
        """
        safe = _safe_array(returns)
        if len(safe) < 2:
            return 0.0

        if not (0.0 < confidence < 1.0):
            confidence = 0.95

        losses: np.ndarray = np.asarray([-value for value in safe], dtype=float)
        threshold = float(np.percentile(losses, confidence * 100.0))
        tail = losses[losses >= threshold]
        result = float(np.mean(tail)) if tail.size else threshold
        if result < 0.0:
            logger.warning(f"compute_cvar 得负值 {result:.6f}（样本无尾部损失），clamp 到 0")
            return 0.0
        return result

    # -----------------------------------------------------------------------
    # 最大回撤
    # -----------------------------------------------------------------------

    def compute_max_drawdown(
        self,
        equity_curve: list[float],
    ) -> tuple[float, int, int]:
        """计算最大回撤.

        保留自研 (NT 缺失能力, 2026-08-21 核实): NT MaxDrawdown 仅对收益率序列
        返回回撤比例, 无法给出峰值/谷值索引; 本契约需要索引以派生回撤持续期
        (RiskReport.max_drawdown_duration)。

        Parameters
        ----------
        equity_curve : list[float]
            权益曲线（绝对值序列）

        Returns
        -------
        tuple[float, int, int]
            (最大回撤比例, 峰值索引, 谷值索引)
            回撤比例为正数（如 0.15 表示最大回撤 15%）
        """
        safe = _safe_array(equity_curve)
        if len(safe) < 2:
            return 0.0, 0, 0

        peak = safe[0]
        peak_idx = 0
        max_dd = 0.0
        max_dd_peak_idx = 0
        max_dd_trough_idx = 0

        for i, val in enumerate(safe):
            if val > peak:
                peak = val
                peak_idx = i
            if peak > 0:
                # 第八轮 G2 修复: 混合正负曲线下 val 为负时 dd>1（如 1.5 的
                # 150% 回撤）越出 [0,1] 契约；clamp 到 1.0（亏穿本金记满回撤）。
                dd = min(1.0, max(0.0, (peak - val) / peak))
                if dd > max_dd:
                    max_dd = dd
                    max_dd_peak_idx = peak_idx
                    max_dd_trough_idx = i
            elif peak < 0:
                # 全非正权益曲线：以 |peak| 为基的相对回撤（负基数语义，
                # 值域不受 [0,1] 约束），不再静默报 0。
                dd = max(0.0, (peak - val) / abs(peak))
                if dd > max_dd:
                    max_dd = dd
                    max_dd_peak_idx = peak_idx
                    max_dd_trough_idx = i

        return max_dd, max_dd_peak_idx, max_dd_trough_idx

    # -----------------------------------------------------------------------
    # 夏普比率
    # -----------------------------------------------------------------------

    def compute_sharpe_ratio(
        self,
        returns: list[float],
        risk_free_rate: float | None = None,
    ) -> float:
        """计算年化夏普比率.

        委托 ``common.portfolio_stats.calc_sharpe_ratio`` (NT 权威源 + 统一 rf,
        M6 收敛; 2026-08-21 删除手写公式). 维持本类历史契约: 样本 <2 或零波动
        返回 NaN (portfolio_stats 此时返回 0.0).
        """
        safe = _safe_array(returns)
        if len(safe) < 2 or max(safe) == min(safe):
            return float("nan")
        from my_trader_pkg.common.portfolio_stats import calc_sharpe_ratio

        return calc_sharpe_ratio(safe, risk_free_rate)

    # -----------------------------------------------------------------------
    # Sortino 比率
    # -----------------------------------------------------------------------

    def compute_sortino_ratio(
        self,
        returns: list[float],
        risk_free_rate: float | None = None,
    ) -> float:
        """计算年化 Sortino 比率.

        委托 ``common.portfolio_stats.calc_sortino_ratio`` (NT SortinoRatio,
        仅下行波动做分母; 2026-08-21 删除手写公式). 维持本类历史契约: 样本 <2、
        下行样本 <2 或下行波动为零返回 NaN.
        """
        safe = _safe_array(returns)
        if len(safe) < 2:
            return float("nan")

        # rf 契约: 与历史实现一致, 用统一 rf 源判定下行样本
        from my_trader_pkg.common.portfolio_stats import calc_sortino_ratio, get_risk_free_rate

        rf = get_risk_free_rate() if risk_free_rate is None else risk_free_rate
        downside = [r for r in safe if r < rf / self.TRADING_DAYS_PER_YEAR]
        if len(downside) < 2 or _std(downside) <= 0:
            return float("nan")

        return calc_sortino_ratio(safe, risk_free_rate)

    # -----------------------------------------------------------------------
    # Beta 系数
    # -----------------------------------------------------------------------

    def compute_beta(
        self,
        returns: list[float],
        market_returns: list[float],
    ) -> float:
        """计算 Beta 系数.

        NT 1.231 ``BetaRatio.calculate_from_returns_with_benchmark(returns,
        benchmark)`` **存在** (pyi:10787-10790, 入参 ``dict[int, float]``).
        真实纳秒 key (``common.portfolio_stats.returns_to_nt_dict``) 下可算出
        有限 beta; ``nan`` 只出现在序号 key 或 benchmark 时间戳不对齐
        (与 ``returns_to_nt_dict`` 已记录的同一陷阱).
        保留自研: ``_safe_array`` 退化输入与 ``n<2`` 返回 nan 的约定.
        旧述「API 不接受基准序列」已过时，按当前锁定版本的官方 API 语义执行。
        """
        safe_r = _safe_array(returns)
        safe_m = _safe_array(market_returns)
        n = min(len(safe_r), len(safe_m))
        if n < 2:
            return float("nan")
        if len(safe_r) != len(safe_m):
            # 第八轮 G2 转交修复: 长度不一致此前静默截断, 慢错无痕;
            # 保留截断契约（调用方不保证对齐），至少留下告警。
            logger.warning(
                f"compute_beta 双序列长度不一致 ({len(safe_r)} vs {len(safe_m)})，"
                "按较短序列截断对齐"
            )

        r = safe_r[:n]
        m = safe_m[:n]

        arr_r = np.array(r)
        arr_m = np.array(m)
        cov_matrix = np.cov(arr_r, arr_m, ddof=1)
        cov_rm = float(cov_matrix[0, 1])
        var_m = float(cov_matrix[1, 1])

        if var_m <= 0:
            return float("nan")

        return cov_rm / var_m

    # -----------------------------------------------------------------------
    # 投资组合风险
    # -----------------------------------------------------------------------

    def compute_portfolio_risk(
        self,
        positions: list[PortfolioPosition],
        correlations: dict[tuple[str, str], float] | None = None,
    ) -> dict[str, Any]:
        """计算投资组合级别风险指标.

        Parameters
        ----------
        positions : list[PortfolioPosition]
            持仓列表
        correlations : dict[tuple[str, str], float] | None
            标的间相关系数矩阵，键为 (id1, id2)，值为相关系数.
            若为 None，假设所有标的间相关系数为 0（保守估计）.

        Returns
        -------
        dict[str, Any]
            组合风险指标：
            - total_exposure: 总敞口
            - weights: 各标的权重
            - portfolio_variance: 组合方差
            - portfolio_volatility: 组合波动率
            - concentration_top1: 最大持仓占比
            - concentration_top5: 前 5 持仓占比
            - position_count: 持仓数量
        """
        if not positions:
            return {
                "total_exposure": 0.0,
                "weights": {},
                "portfolio_variance": 0.0,
                "portfolio_volatility": 0.0,
                "concentration_top1": 0.0,
                "concentration_top5": 0.0,
                "position_count": 0,
            }

        total_exposure = sum(abs(p.market_value) for p in positions)
        if total_exposure <= 0:
            return {
                "total_exposure": 0.0,
                "weights": {},
                "portfolio_variance": 0.0,
                "portfolio_volatility": 0.0,
                "concentration_top1": 0.0,
                "concentration_top5": 0.0,
                "position_count": len(positions),
            }

        # 计算权重
        weights: dict[str, float] = {}
        for p in positions:
            p.weight = abs(p.market_value) / total_exposure
            weights[p.instrument_id] = p.weight

        # 集中度
        sorted_weights = sorted(weights.values(), reverse=True)
        concentration_top1 = sorted_weights[0] if sorted_weights else 0.0
        concentration_top5 = (
            sum(sorted_weights[:5]) if len(sorted_weights) >= 5 else sum(sorted_weights)
        )

        # 组合方差（考虑相关性）
        # sigma_p^2 = sum_i sum_j w_i * w_j * sigma_i * sigma_j * rho_ij
        # 简化：假设各标的波动率相等（sigma=1），仅用权重和相关系数
        # 实际使用时，应传入各标的的波动率
        portfolio_variance = 0.0
        corr = correlations or {}

        id_list = [p.instrument_id for p in positions]
        w_list = [weights[i] for i in id_list]

        for i, id_i in enumerate(id_list):
            for j, id_j in enumerate(id_list):
                if i == j:
                    portfolio_variance += w_list[i] ** 2
                else:
                    rho = corr.get((id_i, id_j), corr.get((id_j, id_i), 0.0))
                    rho = max(-1.0, min(1.0, rho))
                    portfolio_variance += w_list[i] * w_list[j] * rho

        portfolio_volatility = math.sqrt(max(0.0, portfolio_variance))

        return {
            "total_exposure": total_exposure,
            "weights": weights,
            "portfolio_variance": portfolio_variance,
            "portfolio_volatility": portfolio_volatility,
            "concentration_top1": concentration_top1,
            "concentration_top5": concentration_top5,
            "position_count": len(positions),
        }

    # -----------------------------------------------------------------------
    # 年化波动率
    # -----------------------------------------------------------------------

    def compute_annualized_volatility(
        self,
        returns: list[float],
    ) -> float:
        """计算年化波动率.

        委托 ``common.portfolio_stats.calc_annualized_volatility`` (NT
        ReturnsVolatility, 样本标准差 × sqrt(252); 2026-08-21 删除手写公式).
        """
        safe = _safe_array(returns)
        if len(safe) < 2:
            return 0.0
        from my_trader_pkg.common.portfolio_stats import calc_annualized_volatility

        return calc_annualized_volatility(safe)

    # -----------------------------------------------------------------------
    # 完整风险报告
    # -----------------------------------------------------------------------

    def generate_risk_report(
        self,
        positions: list[PortfolioPosition] | None = None,
        returns: list[float] | None = None,
        market_returns: list[float] | None = None,
        equity_curve: list[float] | None = None,
        confidence: float = 0.95,
        correlations: dict[tuple[str, str], float] | None = None,
        volatilities: dict[str, float] | None = None,
    ) -> RiskReport:
        """生成完整风险报告.

        Parameters
        ----------
        positions : list[PortfolioPosition] | None
            持仓列表
        returns : list[float] | None
            日收益率序列
        market_returns : list[float] | None
            基准市场收益率序列
        equity_curve : list[float] | None
            权益曲线
        confidence : float
            VaR/CVaR 置信水平
        correlations : dict[tuple[str, str], float] | None
            标的间相关系数
        volatilities : dict[str, float] | None
            R5-10（2026-09-20）各标的日波动率（小数，如 0.02）。提供时组合层
            换算真实 VaR/CVaR（参数法：σ_p = √(w'Σw)，VaR = z_α·σ_p·敞口，
            CVaR = σ_p·φ(z_α)/(1-α)·敞口）；缺失的标的按 σ=0 处理并 warning；
            不提供时保持「诚实 None」（不拿 σ=1 结构聚合冒充 VaR）。

        Returns
        -------
        RiskReport
            完整风险报告
        """
        report = RiskReport()
        warnings: list[str] = []

        # 收益率相关指标
        if returns and len(_safe_array(returns)) >= 2:
            safe = _safe_array(returns)
            report.var_historical = self.compute_var(safe, confidence, "historical")
            report.var_parametric = self.compute_var(safe, confidence, "parametric")
            report.var_monte_carlo = self.compute_var(safe, confidence, "monte_carlo")
            report.cvar = self.compute_cvar(safe, confidence)
            report.sharpe_ratio = self.compute_sharpe_ratio(safe)
            report.sortino_ratio = self.compute_sortino_ratio(safe)
            report.annualized_volatility = self.compute_annualized_volatility(safe)

            if len(safe) < 30:
                warnings.append(f"收益率样本不足（{len(safe)} < 30），VaR 估计可能不可靠")
        else:
            warnings.append("无有效收益率数据，跳过 VaR/CVaR/Sharpe 计算")

        # Beta
        if returns and market_returns:
            safe_r = _safe_array(returns)
            safe_m = _safe_array(market_returns)
            if min(len(safe_r), len(safe_m)) >= 2:
                report.beta = self.compute_beta(safe_r, safe_m)
            else:
                warnings.append("收益率/市场收益率样本不足，跳过 Beta 计算")
        elif returns and not market_returns:
            warnings.append("未提供市场收益率，跳过 Beta 计算")

        # 最大回撤
        if equity_curve and len(_safe_array(equity_curve)) >= 2:
            safe_eq = _safe_array(equity_curve)
            dd, peak_idx, trough_idx = self.compute_max_drawdown(safe_eq)
            report.max_drawdown = dd
            report.max_drawdown_duration = trough_idx - peak_idx
        else:
            warnings.append("无有效权益曲线，跳过最大回撤计算")

        # 组合风险
        if positions:
            port_risk = self.compute_portfolio_risk(positions, correlations)
            report.position_count = port_risk["position_count"]
            report.total_exposure = port_risk["total_exposure"]
            report.concentration_top1 = port_risk["concentration_top1"]
            report.concentration_top5 = port_risk["concentration_top5"]
            # R5-10 (2026-09-20): 波动率输入齐备 → 参数法真实 VaR/CVaR；
            # 未提供 → 保持诚实 None（原语义：σ=1 结构聚合不冒充 VaR）。
            if volatilities:
                weights = port_risk["weights"]
                missing = [i for i in weights if i not in volatilities]
                if missing:
                    warnings.append(f"波动率缺失标的按 σ=0 处理: {missing}")
                corr = correlations or {}
                var_p = 0.0
                ids = list(weights.keys())
                for i in ids:
                    for j in ids:
                        rho = (
                            1.0
                            if i == j
                            else max(-1.0, min(1.0, corr.get((i, j), corr.get((j, i), 0.0))))
                        )
                        var_p += (
                            weights[i]
                            * weights[j]
                            * volatilities.get(i, 0.0)
                            * volatilities.get(j, 0.0)
                            * rho
                        )
                sigma_p = math.sqrt(max(var_p, 0.0))
                z = self._norm_ppf(confidence)
                # 参数法 CVaR（正态假设）：CVaR = σ_p · φ(z)/(1-α) · 敞口
                phi_z = math.exp(-0.5 * z * z) / math.sqrt(2.0 * math.pi)
                report.portfolio_var = z * sigma_p * report.total_exposure
                report.portfolio_cvar = sigma_p * phi_z / (1.0 - confidence) * report.total_exposure
            else:
                report.portfolio_var = None
                report.portfolio_cvar = None
                warnings.append(
                    "组合 VaR/CVaR 暂不可用: 需各标的历史波动率输入, "
                    "当前仅有权重+相关性 (σ=1 假设), 无法换算为真实 VaR/CVaR"
                )

            # 集中度预警
            if report.concentration_top1 > 0.3:
                warnings.append(f"单一持仓集中度过高: {report.concentration_top1:.1%}")
            if report.concentration_top5 > 0.7:
                warnings.append(f"前 5 持仓集中度过高: {report.concentration_top5:.1%}")
        else:
            warnings.append("无持仓数据，跳过组合风险计算")

        report.warnings = warnings
        return report

    # -----------------------------------------------------------------------
    # 标准正态分位数近似（Abromowitz and Stegun）
    # -----------------------------------------------------------------------

    @staticmethod
    def _norm_ppf(p: float) -> float:
        """标准正态分布分位数近似（精度 ~1e-4）.

        避免依赖 scipy.stats.norm.ppf.
        仅需 0 < p < 1.
        """
        if p <= 0 or p >= 1:
            return 0.0
        if p == 0.5:
            return 0.0

        # Rational approximation (Abramowitz and Stegun 26.2.23)
        t = math.sqrt(-2.0 * math.log(p)) if p < 0.5 else math.sqrt(-2.0 * math.log(1.0 - p))

        c0 = 2.515517
        c1 = 0.802853
        c2 = 0.010328
        d1 = 1.432788
        d2 = 0.189269
        d3 = 0.001308

        result = t - (c0 + c1 * t + c2 * t * t) / (1.0 + d1 * t + d2 * t * t + d3 * t * t * t)

        if p < 0.5:
            return -result
        return result


# ---------------------------------------------------------------------------
# 便捷函数（模块级别）
# ---------------------------------------------------------------------------

_analytics = RiskAnalytics()


def compute_var(
    returns: list[float],
    confidence: float = 0.95,
    method: str = "historical",
    seed: int | None = None,
) -> float:
    """模块级便捷函数：计算 VaR."""
    return _analytics.compute_var(returns, confidence, method, seed)


def compute_cvar(
    returns: list[float],
    confidence: float = 0.95,
) -> float:
    """模块级便捷函数：计算 CVaR."""
    return _analytics.compute_cvar(returns, confidence)


def compute_max_drawdown(equity_curve: list[float]) -> tuple[float, int, int]:
    """模块级便捷函数：计算最大回撤."""
    return _analytics.compute_max_drawdown(equity_curve)


def compute_sharpe_ratio(
    returns: list[float],
    risk_free_rate: float | None = None,
) -> float:
    """模块级便捷函数：计算夏普比率."""
    return _analytics.compute_sharpe_ratio(returns, risk_free_rate)


def compute_beta(
    returns: list[float],
    market_returns: list[float],
) -> float:
    """模块级便捷函数：计算 Beta 系数."""
    return _analytics.compute_beta(returns, market_returns)


def generate_risk_report(
    positions: list[PortfolioPosition] | None = None,
    returns: list[float] | None = None,
    market_returns: list[float] | None = None,
    equity_curve: list[float] | None = None,
    confidence: float = 0.95,
    correlations: dict[tuple[str, str], float] | None = None,
) -> RiskReport:
    """模块级便捷函数：生成风险报告."""
    return _analytics.generate_risk_report(
        positions, returns, market_returns, equity_curve, confidence, correlations
    )


__all__ = [
    "PortfolioPosition",
    "RiskAnalytics",
    "RiskReport",
    "compute_beta",
    "compute_cvar",
    "compute_max_drawdown",
    "compute_sharpe_ratio",
    "compute_var",
    "generate_risk_report",
]
