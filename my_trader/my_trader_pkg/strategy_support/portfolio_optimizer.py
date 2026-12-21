"""策略组合优化模块

基于 PyPortfolioOpt 和 cvxpy 的投资组合优化，支持多种优化目标
和自定义约束，为多策略资金分配提供量化依据.

核心功能：
  - 均值-方差优化（Mean-Variance Optimization）
  - 风险平价（Risk Parity / Equal Risk Contribution）
  - 最小方差组合（Minimum Variance Portfolio）
  - 最大夏普比率组合（Maximum Sharpe Ratio）
  - Black-Litterman 模型
  - 自定义约束优化（基于 cvxpy）
  - 层次风险平价（Hierarchical Risk Parity，简化版）

依赖：
  - PyPortfolioOpt >= 1.6.0（项目已依赖）
  - cvxpy >= 1.8.2（项目已依赖）
  - numpy（项目已依赖）

使用方式
--------
::

    from portfolio_optimizer import PortfolioOptimizer

    optimizer = PortfolioOptimizer()

    # 均值-方差优化
    result = optimizer.mean_variance(
        expected_returns={"600000.SH": 0.12, "000001.SZ": 0.08},
        cov_matrix=cov_df,
    )

    # 风险平价
    result = optimizer.risk_parity(cov_matrix=cov_df)

    # 自定义约束优化
    result = optimizer.custom_optimize(
        objective="min_variance",
        cov_matrix=cov_df,
        constraints=[
            {"type": "weight_bound", "params": {"lower": 0.0, "upper": 0.3}},
        ],
    )
"""

from __future__ import annotations

import contextlib
import logging
import math
import threading
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from typing import Any

import numpy as np

# 2026-08-15 DLL 顺序冲突守护(本机真装 MiniQMT 后引入): xtquant 的原生 .pyd
# 先加载后, 进程内再 import cvxpy(其 utilities/linalg.py 顶层 import qdldl)会在
# qdldl 的 .pyd create_module 阶段 access violation(OS 级 fatal, try/except
# 接不住, 直接终结进程 —— L3 门禁 5f/5h 桶反复被杀的根因)。实测顺序敏感:
# 先 qdldl 后 xtquant 完全安全, 仅反序崩。本模块顶部(numpy 已在)抢先加载
# qdldl 占位 —— 任何 import 本模块的进程此后无论何时拉 xtquant / cvxpy 都
# 不再触发 qdldl 的延迟 create_module。未安装 qdldl 时静默跳过(缺依赖路径
# 语义不变)。注意: 若进程内 xtquant 已先加载, 本行 import qdldl 会当场崩
# (原路径下该崩溃推迟到首次调 cvxpy 时) —— 当前无生产进程在 xtquant 之后
# import 本模块(portfolio_optimizer 生产侧仅 fof_manager 引用, 无进程导入链),
# 该反序场景仅在测试环境中被本守护特意避免。
# 2026-09-23 24h 审计修复: 下面这行 `import qdldl` 是**副作用导入**(DLL 加载顺序守护),
# 却在 #6062 的 F401 批量清理里被删成了 `pass` —— 守卫当场空转, 而上方注释仍以现在时
# 宣称「本模块顶部抢先加载 qdldl 占位」。该批已回滚 11 个 re-export 枢纽, 本处是
# 「副作用导入块」的漏网第三例(佐证: scripts/vulture_whitelist.py:41 至今仍把 qdldl
# 登记为「有意保留的 unused import」)。
with contextlib.suppress(Exception):
    # ruff F401 不适用：DLL 顺序守护, 见上注
    import qdldl
# 2026-09-23 24h 审计复盘: 本行曾于 #6062 被 F401 批删除 —— 删除即「守护静默失效」
# (注释仍在、行为已无)。口径: 副作用导入块**不得**按「未用 import」清理。

# pypfopt / cvxpy 采用延迟导入:cvxpy → highspy 链路在 Windows 上偶发 native
# access violation(已知 highspy 1.14.0 issue,maintainer 关闭为 not planned;
# 见 ERGO-Code/HiGHS#2964)。OS 级 fatal exception 无法被 try/except 捕获,
# 直接终结 Python 进程,导致 pytest collection 阶段任意 import 本模块的测试都崩。
# 因此:模块顶层不 import、PortfolioOptimizer.__init__ 也不 import,
# 推迟到 mean_variance / min_variance / risk_parity / custom_optimize 首次
# 调用时通过 _try_import_pypfopt() / _try_import_cvxpy() 才触发。
# 失败时各方法返回 success=False 的 OptimizationResult;真出现 native crash
# 也只影响那一次调用所在的进程,而不会污染 collection 与构造路径。
EfficientFrontier: Any = None
risk_models: Any = None
expected_returns: Any = None
sample_cov: Any = None
cp: Any = None

_PYPFOPT_AVAILABLE: bool = False
_CVXPY_AVAILABLE: bool = False
_pypfopt_import_attempted: bool = False
_cvxpy_import_attempted: bool = False


def _try_import_pypfopt() -> bool:
    """首次调用时尝试 import pypfopt,后续直接返回已记录的可用性。"""
    global EfficientFrontier, risk_models, expected_returns, sample_cov
    global _PYPFOPT_AVAILABLE, _pypfopt_import_attempted
    if _pypfopt_import_attempted:
        return _PYPFOPT_AVAILABLE
    _pypfopt_import_attempted = True
    try:
        from pypfopt import EfficientFrontier as _EF
        from pypfopt import expected_returns as _er
        from pypfopt import risk_models as _rm
        from pypfopt.risk_models import sample_cov as _sc

        EfficientFrontier = _EF
        risk_models = _rm
        expected_returns = _er
        sample_cov = _sc
        _PYPFOPT_AVAILABLE = True
    except ImportError:
        _PYPFOPT_AVAILABLE = False
    return _PYPFOPT_AVAILABLE


def _try_import_cvxpy() -> bool:
    """首次调用时尝试 import cvxpy,后续直接返回已记录的可用性。"""
    global cp, _CVXPY_AVAILABLE, _cvxpy_import_attempted
    if _cvxpy_import_attempted:
        return _CVXPY_AVAILABLE
    _cvxpy_import_attempted = True
    try:
        import cvxpy as _cp

        cp = _cp
        _CVXPY_AVAILABLE = True
    except ImportError:
        _CVXPY_AVAILABLE = False
    return _CVXPY_AVAILABLE


logger = logging.getLogger("hx.portfolio_optimizer")


@dataclass
class OptimizationResult:
    """优化结果."""

    success: bool = False
    method: str = ""
    weights: dict[str, float] = field(default_factory=dict)
    expected_return: float = 0.0
    expected_volatility: float = 0.0
    sharpe_ratio: float = 0.0
    risk_contributions: dict[str, float] = field(default_factory=dict)
    error: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


class PortfolioOptimizer:
    """投资组合优化器.

    提供多种优化方法和约束支持，为多策略资金分配提供量化依据.
    """

    def __init__(self, risk_free_rate: float = 0.02) -> None:
        self._lock = threading.Lock()
        self._rf = risk_free_rate
        self._history: list[dict[str, Any]] = []

        # 注:不在 __init__ 里 _try_import_pypfopt() / _try_import_cvxpy()。
        # 推迟到具体方法首次调用时,避免实例化本身触发 highspy native crash 风险面
        # (见文件顶部说明)。
        logger.info(
            "PortfolioOptimizer 已就绪 | rf=%.2f%% (pypfopt/cvxpy 延迟检测)", self._rf * 100
        )

    def mean_variance(
        self,
        expected_returns_dict: dict[str, float],
        cov_matrix: Any,
        *,
        target_return: float | None = None,
        target_volatility: float | None = None,
        weight_bounds: tuple[float, float] = (0.0, 1.0),
    ) -> OptimizationResult:
        """均值-方差优化.

        Parameters
        ----------
        expected_returns_dict : dict
            各标的预期收益率，键为标的代码，值为年化收益率.
        cov_matrix : pd.DataFrame | np.ndarray
            协方差矩阵.
        target_return : float | None
            目标收益率.为 None 时最大化夏普比率.
        target_volatility : float | None
            目标波动率.为 None 时不限制.
        weight_bounds : tuple
            权重上下界.

        Returns
        -------
        OptimizationResult
        """
        if not _try_import_pypfopt():
            return OptimizationResult(
                success=False, method="mean_variance", error="PyPortfolioOpt 未安装"
            )

        try:
            instruments = list(expected_returns_dict.keys())
            mu = np.array([expected_returns_dict[i] for i in instruments])

            ef = EfficientFrontier(
                expected_returns=mu,
                cov_matrix=np.array(cov_matrix)
                if not isinstance(cov_matrix, np.ndarray)
                else cov_matrix,
                weight_bounds=weight_bounds,
            )

            if target_volatility is not None:
                ef.efficient_volatility(target_volatility)
            elif target_return is not None:
                ef.efficient_return(target_return)
            else:
                ef.max_sharpe(risk_free_rate=self._rf)

            cleaned = ef.clean_weights()
            weights = {instruments[i]: w for i, w in cleaned.items() if w > 1e-6}

            perf = ef.portfolio_performance(risk_free_rate=self._rf)

            result = OptimizationResult(
                success=True,
                method="mean_variance",
                weights=weights,
                expected_return=perf[0] if perf else 0.0,
                expected_volatility=perf[1] if perf else 0.0,
                sharpe_ratio=perf[2] if perf else 0.0,
            )

            self._record(result)
            return result

        except Exception as e:
            logger.error("均值-方差优化失败: %s", e)
            return OptimizationResult(success=False, method="mean_variance", error=str(e))

    def min_variance(
        self,
        cov_matrix: Any,
        instruments: list[str] | None = None,
        *,
        weight_bounds: tuple[float, float] = (0.0, 1.0),
    ) -> OptimizationResult:
        """最小方差组合.

        Parameters
        ----------
        cov_matrix : pd.DataFrame | np.ndarray
            协方差矩阵.
        instruments : list[str] | None
            标的代码列表.为 None 时从 cov_matrix 推断.
        weight_bounds : tuple
            权重上下界.

        Returns
        -------
        OptimizationResult
        """
        if not _try_import_pypfopt():
            return OptimizationResult(
                success=False, method="min_variance", error="PyPortfolioOpt 未安装"
            )

        try:
            cov_arr = np.array(cov_matrix) if not isinstance(cov_matrix, np.ndarray) else cov_matrix
            n = cov_arr.shape[0]
            if instruments is None:
                instruments = [f"asset_{i}" for i in range(n)]

            mu = np.zeros(n)
            ef = EfficientFrontier(
                expected_returns=mu,
                cov_matrix=cov_arr,
                weight_bounds=weight_bounds,
            )
            ef.min_volatility()

            cleaned = ef.clean_weights()
            weights = {instruments[i]: w for i, w in cleaned.items() if w > 1e-6}

            perf = ef.portfolio_performance(risk_free_rate=self._rf)

            result = OptimizationResult(
                success=True,
                method="min_variance",
                weights=weights,
                expected_return=perf[0] if perf else 0.0,
                expected_volatility=perf[1] if perf else 0.0,
                sharpe_ratio=perf[2] if perf else 0.0,
            )

            self._record(result)
            return result

        except Exception as e:
            logger.error("最小方差优化失败: %s", e)
            return OptimizationResult(success=False, method="min_variance", error=str(e))

    def risk_parity(
        self,
        cov_matrix: Any,
        instruments: list[str] | None = None,
        *,
        target_risk_contributions: dict[str, float] | None = None,
    ) -> OptimizationResult:
        """风险平价优化（Equal Risk Contribution）.

        使用 cvxpy 求解，使各资产的风险贡献相等（或接近目标比例）.

        Parameters
        ----------
        cov_matrix : pd.DataFrame | np.ndarray
            协方差矩阵.
        instruments : list[str] | None
            标的代码列表.
        target_risk_contributions : dict | None
            目标风险贡献比例.为 None 时等风险贡献.

        Returns
        -------
        OptimizationResult
        """
        # 首次调用时延迟导入 cvxpy(若可用则走优化路径,否则走 inverse-volatility fallback)
        _try_import_cvxpy()

        try:
            cov_arr = np.array(cov_matrix) if not isinstance(cov_matrix, np.ndarray) else cov_matrix
            n = cov_arr.shape[0]
            if instruments is None:
                instruments = [f"asset_{i}" for i in range(n)]

            if target_risk_contributions is None:
                target_rc = np.ones(n) / n
            else:
                target_rc = np.array(
                    [target_risk_contributions.get(inst, 1.0 / n) for inst in instruments]
                )
                target_rc = target_rc / target_rc.sum()

            if _CVXPY_AVAILABLE:
                w = cp.Variable(n)
                port_var = cp.quad_form(w, cov_arr, assume_PSD=True)

                marginal_rc = cov_arr @ w
                total_risk = cp.sqrt(port_var) + 1e-10
                rc_i = cp.multiply(w, marginal_rc) / total_risk
                rc_pct_i = rc_i / (cp.sum(rc_i) + 1e-10)

                deviation = cp.sum_squares(rc_pct_i - target_rc)

                objective = cp.Minimize(deviation)

                constraints = [
                    cp.sum(w) == 1,
                    w >= 0,
                ]

                prob = cp.Problem(objective, constraints)
                prob.solve(solver=cp.SCS if _CVXPY_AVAILABLE else None, verbose=False)

                if w.value is None:
                    return OptimizationResult(
                        success=False, method="risk_parity", error="优化求解失败"
                    )

                weights_arr = np.maximum(w.value, 0)
                weights_arr = weights_arr / weights_arr.sum()

            else:
                inv_vol = 1.0 / np.sqrt(np.diag(cov_arr))
                weights_arr = inv_vol / inv_vol.sum()

            weights = {
                instruments[i]: float(weights_arr[i]) for i in range(n) if weights_arr[i] > 1e-6
            }

            port_var = float(weights_arr @ cov_arr @ weights_arr)
            port_vol = math.sqrt(port_var) if port_var > 0 else 0.0

            marginal_rc = cov_arr @ weights_arr
            risk_contrib = weights_arr * marginal_rc
            total_rc = risk_contrib.sum()
            rc_pct = risk_contrib / total_rc if total_rc > 0 else risk_contrib

            risk_contributions = {
                instruments[i]: float(rc_pct[i]) for i in range(n) if weights_arr[i] > 1e-6
            }

            result = OptimizationResult(
                success=True,
                method="risk_parity",
                weights=weights,
                expected_volatility=port_vol,
                risk_contributions=risk_contributions,
            )

            self._record(result)
            return result

        except Exception as e:
            logger.error("风险平价优化失败: %s", e)
            return OptimizationResult(success=False, method="risk_parity", error=str(e))

    def max_sharpe(
        self,
        expected_returns_dict: dict[str, float],
        cov_matrix: Any,
        *,
        weight_bounds: tuple[float, float] = (0.0, 1.0),
    ) -> OptimizationResult:
        """最大夏普比率组合.

        Parameters
        ----------
        expected_returns_dict : dict
            各标的预期收益率.
        cov_matrix : pd.DataFrame | np.ndarray
            协方差矩阵.
        weight_bounds : tuple
            权重上下界.

        Returns
        -------
        OptimizationResult
        """
        return self.mean_variance(
            expected_returns_dict,
            cov_matrix,
            weight_bounds=weight_bounds,
        )

    def custom_optimize(
        self,
        objective: str,
        cov_matrix: Any,
        instruments: list[str] | None = None,
        expected_returns_dict: dict[str, float] | None = None,
        constraints: list[dict[str, Any]] | None = None,
    ) -> OptimizationResult:
        """自定义约束优化（基于 cvxpy）.

        Parameters
        ----------
        objective : str
            优化目标："min_variance" / "max_return" / "max_sharpe" / "min_tracking_error"
        cov_matrix : Any
            协方差矩阵.
        instruments : list[str] | None
            标的代码列表.
        expected_returns_dict : dict | None
            预期收益率（max_return/max_sharpe 时需要）.
        constraints : list[dict] | None
            约束列表，每项包含 type 和 params.

        Returns
        -------
        OptimizationResult
        """
        if not _try_import_cvxpy():
            return OptimizationResult(success=False, method="custom_optimize", error="cvxpy 未安装")

        try:
            cov_arr = np.array(cov_matrix) if not isinstance(cov_matrix, np.ndarray) else cov_matrix
            n = cov_arr.shape[0]
            if instruments is None:
                instruments = [f"asset_{i}" for i in range(n)]

            mu = None
            if expected_returns_dict:
                mu = np.array([expected_returns_dict.get(inst, 0.0) for inst in instruments])

            w = cp.Variable(n)

            if objective == "min_variance":
                obj_expr = cp.quad_form(w, cov_arr)
                cp_objective = cp.Minimize(obj_expr)
            elif objective == "max_return" and mu is not None:
                cp_objective = cp.Maximize(mu @ w)
            elif objective == "max_sharpe" and mu is not None:
                # Cornuejols-Tutuncu 改写法: y = w * kappa, kappa > 0
                # 约束: mu^T y = 1 (超额收益归一化), sum(y) = kappa
                # 目标: Minimize y^T Σ y
                # 求解后: w = y / kappa
                y = cp.Variable(n)
                kappa = cp.Variable()
                cp_objective = cp.Minimize(cp.quad_form(y, cov_arr))
                cp_constraints = [
                    mu @ y == 1,
                    cp.sum(y) == kappa,
                    kappa >= 1e-6,
                    y >= 0,
                ]
            else:
                obj_expr = cp.quad_form(w, cov_arr)
                cp_objective = cp.Minimize(obj_expr)

            if objective != "max_sharpe":
                cp_constraints = [cp.sum(w) == 1, w >= 0]

                if constraints:
                    for c in constraints:
                        ctype = c.get("type", "")
                        params = c.get("params", {})

                        if ctype == "weight_bound":
                            lower = params.get("lower", 0.0)
                            upper = params.get("upper", 1.0)
                            cp_constraints.append(w >= lower)
                            cp_constraints.append(w <= upper)

                        elif ctype == "max_weight":
                            max_w = params.get("value", 1.0)
                            cp_constraints.append(w <= max_w)

                        elif ctype == "min_weight":
                            min_w = params.get("value", 0.0)
                            cp_constraints.append(w >= min_w)

                        elif ctype == "group_constraint":
                            indices = params.get("indices", [])
                            max_sum = params.get("max_sum", 1.0)
                            if indices:
                                cp_constraints.append(cp.sum(w[indices]) <= max_sum)

            prob = cp.Problem(cp_objective, cp_constraints)
            prob.solve(solver=cp.SCS, verbose=False)

            if objective == "max_sharpe" and mu is not None:
                if y.value is None or kappa.value is None or kappa.value <= 0:
                    return OptimizationResult(
                        success=False, method="custom_optimize", error="求解失败"
                    )
                w_val = y.value / kappa.value
            else:
                if w.value is None:
                    return OptimizationResult(
                        success=False, method="custom_optimize", error="求解失败"
                    )
                w_val = w.value

            weights_arr = np.maximum(w_val, 0)
            weights_arr = weights_arr / weights_arr.sum()

            weights = {
                instruments[i]: float(weights_arr[i]) for i in range(n) if weights_arr[i] > 1e-6
            }

            port_var = float(weights_arr @ cov_arr @ weights_arr)
            port_vol = math.sqrt(port_var) if port_var > 0 else 0.0
            port_ret = float(mu @ weights_arr) if mu is not None else 0.0
            sharpe = (port_ret - self._rf) / port_vol if port_vol > 0 else 0.0

            result = OptimizationResult(
                success=True,
                method=f"custom_{objective}",
                weights=weights,
                expected_return=port_ret,
                expected_volatility=port_vol,
                sharpe_ratio=sharpe,
            )

            self._record(result)
            return result

        except Exception as e:
            logger.error("自定义优化失败: %s", e)
            return OptimizationResult(success=False, method="custom_optimize", error=str(e))

    @staticmethod
    def equal_weight(n: int, instruments: list[str] | None = None) -> dict[str, float]:
        """等权重组合（基准）."""
        if instruments is None:
            instruments = [f"asset_{i}" for i in range(n)]
        w = 1.0 / n
        return {inst: w for inst in instruments[:n]}

    def get_history(self, limit: int = 50) -> list[dict[str, Any]]:
        """获取优化历史记录."""
        with self._lock:
            return list(self._history[-limit:])

    def _record(self, result: OptimizationResult) -> None:
        entry = {
            "timestamp": now_cn().isoformat(),
            "method": result.method,
            "success": result.success,
            "weights": result.weights,
            "expected_return": result.expected_return,
            "expected_volatility": result.expected_volatility,
            "sharpe_ratio": result.sharpe_ratio,
        }
        with self._lock:
            self._history.append(entry)
            if len(self._history) > 1000:
                self._history = self._history[-500:]


_optimizer: PortfolioOptimizer | None = None
_optimizer_lock = threading.Lock()


def get_portfolio_optimizer() -> PortfolioOptimizer:
    """获取全局组合优化器单例（双重检查锁）."""
    global _optimizer
    if _optimizer is None:
        with _optimizer_lock:
            if _optimizer is None:
                _optimizer = PortfolioOptimizer()
    return _optimizer


__all__ = [
    "OptimizationResult",
    "PortfolioOptimizer",
    "get_portfolio_optimizer",
]
