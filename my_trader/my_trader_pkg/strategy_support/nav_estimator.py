"""实时 NAV 估算核心

NAV（Net Asset Value，基金净值）=（总资产 - 总负债）/ 总份额

在量化交易语境下：
  - **总资产** = 现金余额 + Σ (持仓数量 × 公允价值)
  - **总负债** = 应付费用（佣金/印花税/过户费暂估）+ 融资利息
  - **总份额** = 基金/账户的初始本金（支持分红/申赎调整）

核心流程
--------
1. 输入：账户现金余额、持仓列表（标的+数量）、行情快照、估值引擎
2. 估值：对每项持仓调用 ``ValuationEngine.evaluate()`` 获取公允价值
3. 汇总：TotalAssets = Cash + Σ (PositionQty × FairValue)
4. 扣减：估算交易费用、融资成本
5. 输出：``NAVSnapshot``（净值 + 衍生指标）

历史追踪
--------
``NAVEstimator`` 维护最近 N 个快照的环形缓冲区，计算：
  - 日内收益率
  - 日内最大回撤
  - 净值波动率（年化）

环境变量
--------
- ``MT_NAV_TOTAL_UNITS`` : 总份额（默认 1_000_000）
- ``MT_NAV_HISTORY_SIZE`` : 历史快照保留数量（默认 8640 = 2s 间隔 4 小时）
- ``MT_NAV_UPDATE_INTERVAL`` : 更新间隔（秒，默认 2.0）
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.clock import clock

# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: nav.*).
# M6 收敛 (B5, 2026-07-14): rf 源委托 common.portfolio_stats.get_risk_free_rate
# (env MT_BACKTEST_RISK_FREE_RATE > DEFAULT_RISK_FREE_RATE=0.02 统一源).
from my_trader_pkg.common.portfolio_stats import get_risk_free_rate
from my_trader_pkg.risk.valuation_model import (
    ValuationEngine,
    ValuationResult,
    get_valuation_engine,
)

from my_trader_pkg.configs import get_config as _get_config

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PositionHolding:
    symbol: str
    net_qty: int
    avg_cost: float = 0.0


@dataclass
class NAVSnapshot:
    """单次 NAV 估算结果."""

    timestamp: float = field(default_factory=time.time)
    nav_total: float = 0.0
    nav_per_unit: float = 0.0
    total_assets: float = 0.0
    total_liabilities: float = 0.0
    total_units: float = 1_000_000.0
    cash_balance: float = 0.0
    positions_market_value: float = 0.0
    estimated_fees: float = 0.0
    valuation_method_counts: dict[str, int] = field(default_factory=dict)
    position_details: list[dict[str, Any]] = field(default_factory=list)

    @property
    def daily_return(self) -> float | None:
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "nav_total": round(self.nav_total, 2),
            "nav_per_unit": round(self.nav_per_unit, 6),
            "total_assets": round(self.total_assets, 2),
            "total_liabilities": round(self.total_liabilities, 2),
            "total_units": self.total_units,
            "cash_balance": round(self.cash_balance, 2),
            "positions_market_value": round(self.positions_market_value, 2),
            "estimated_fees": round(self.estimated_fees, 2),
            "valuation_method_counts": self.valuation_method_counts,
            "position_details": self.position_details,
        }


@dataclass
class NAVDerivedMetrics:
    """从 NAV 历史计算出的衍生指标."""

    nav_per_unit: float = 0.0
    nav_total: float = 0.0
    daily_return_pct: float = 0.0
    intraday_return_pct: float = 0.0
    intraday_high: float = 0.0
    intraday_low: float = float("inf")
    intraday_drawdown_pct: float = 0.0
    annualized_volatility: float = 0.0
    sharpe_ratio: float = 0.0
    positions_count: int = 0
    valuation_method_summary: dict[str, int] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "nav_per_unit": round(self.nav_per_unit, 6),
            "nav_total": round(self.nav_total, 2),
            "daily_return_pct": round(self.daily_return_pct, 4),
            "intraday_return_pct": round(self.intraday_return_pct, 4),
            "intraday_high": round(self.intraday_high, 6),
            "intraday_low": round(self.intraday_low, 6),
            "intraday_drawdown_pct": round(self.intraday_drawdown_pct, 4),
            "annualized_volatility": round(self.annualized_volatility, 4),
            "sharpe_ratio": round(self.sharpe_ratio, 4),
            "positions_count": self.positions_count,
            "valuation_method_summary": self.valuation_method_summary,
        }


class NAVEstimator:
    """实时 NAV 估算器.

    线程安全：所有状态通过 ``_lock`` 保护.提供两种模式：
    1. **直接模式**：调用 ``compute_snapshot()`` 返回 ``NAVSnapshot``
    2. **Actor 模式**：NAVActor 周期性调用 ``update()``，内部维护历史

    Parameters
    ----------
    total_units : float
        基金/账户总份额（初始本金）.
    valuation_engine : ValuationEngine | None
        估值引擎实例，默认使用全局单例.
    history_size : int
        历史快照保留数量.
    """

    def __init__(
        self,
        total_units: float | None = None,
        valuation_engine: ValuationEngine | None = None,
        history_size: int | None = None,
    ) -> None:
        _cfg = _get_config()
        self._total_units = (
            total_units
            if total_units is not None
            else _cfg.get_float("nav.total_units", 1_000_000.0)
        )
        self._valuation_engine = valuation_engine or get_valuation_engine()
        self._history_size = history_size or _cfg.get_int("nav.history_size", 8640)

        self._lock = threading.Lock()

        self._history: deque[NAVSnapshot] = deque(maxlen=self._history_size)
        self._nav_high: float = 0.0
        self._nav_low: float = float("inf")
        self._opening_nav: float | None = None

        self._prev_nav: float | None = None
        self._daily_return_sum: float = 0.0
        self._daily_return_count: int = 0

        self._last_snapshot: NAVSnapshot | None = None

        logger.info(
            "NAVEstimator 已就绪 | units=%.0f history=%d valuation_methods=%d",
            self._total_units,
            self._history_size,
            self._valuation_engine.method_count,
        )

    @property
    def total_units(self) -> float:
        return self._total_units

    @total_units.setter
    def total_units(self, value: float) -> None:
        if value <= 0:
            raise ValueError(f"total_units 必须 > 0，收到 {value}")
        self._total_units = value
        logger.info("NAVEstimator total_units 更新为 %.0f", value)

    @property
    def last_snapshot(self) -> NAVSnapshot | None:
        return self._last_snapshot

    def compute_snapshot(
        self,
        cash_balance: float,
        positions: list[PositionHolding],
        quotes: dict[str, float],
        fundamental_map: dict[str, dict[str, Any]] | None = None,
        estimated_fees: float = 0.0,
        liabilities: float = 0.0,
    ) -> NAVSnapshot:
        """执行一次完整的 NAV 估算.

        Parameters
        ----------
        cash_balance : float
            账户现金余额（CNY）.
        positions : list[PositionHolding]
            当前持仓列表.
        quotes : dict[str, float]
            最新行情快照 (symbol → latest_price).
        fundamental_map : dict | None
            基本面数据映射 (symbol → {pe, eps, pb, bvps, ...}).
        estimated_fees : float
            预估未结费用（未清算佣金/印花税/过户费）.
        liabilities : float
            其他负债（融资利息等）.

        Returns
        -------
        NAVSnapshot
        """
        valuation_method_counts: dict[str, int] = {}
        position_market_value = 0.0
        position_details: list[dict[str, Any]] = []

        fundamental_map = fundamental_map or {}

        for pos in positions:
            fundamental = fundamental_map.get(pos.symbol)
            valuation: ValuationResult | None = self._valuation_engine.evaluate(
                pos.symbol, quotes, fundamental
            )

            if valuation is None:
                fallback_price = quotes.get(pos.symbol, 0.0)
                # D-007: `<= 0` 漏 NaN(nan <= 0 恒为 False),NaN 行情会被当作有效
                # fallback_price → mv = nan 污染 position_market_value / NAV。
                # `not (fallback_price > 0)` 把 <=0 与 NaN 一并回退到 avg_cost。
                if not (fallback_price > 0):
                    fallback_price = pos.avg_cost
                mv = fallback_price * pos.net_qty
                method = "fallback_avg_cost" if fallback_price == pos.avg_cost else "fallback_quote"
                valuation_method_counts[method] = valuation_method_counts.get(method, 0) + 1
            else:
                mv = valuation.fair_value * pos.net_qty
                method = valuation.method.value
                valuation_method_counts[method] = valuation_method_counts.get(method, 0) + 1

            position_market_value += mv

            if pos.net_qty != 0:
                position_details.append(
                    {
                        "symbol": pos.symbol,
                        "net_qty": pos.net_qty,
                        "avg_cost": round(pos.avg_cost, 4),
                        "fair_value": round(
                            valuation.fair_value
                            if valuation
                            else (quotes.get(pos.symbol, pos.avg_cost)),
                            4,
                        ),
                        "market_value": round(mv, 2),
                        "method": method,
                        "weight_pct": 0.0,
                    }
                )

        total_assets = cash_balance + position_market_value
        total_liabilities = estimated_fees + liabilities
        nav_total = total_assets - total_liabilities
        # P0-02 修复：total_units=0 时 nav_per_unit 不再静默设为 0.0，
        # 改为 0.0 但输出 WARNING + 跳过日内统计更新，避免策略层用 0.0 做分母导致除零。
        # 注意：不能用 None（NAVDerivedMetrics 等下游多处算术运算未处理 None）。
        if self._total_units > 0:
            nav_per_unit = nav_total / self._total_units
        else:
            logger.warning(
                "NAV 计算: total_units=%s <= 0，nav_per_unit 设为 0.0（基金初始化阶段？）",
                self._total_units,
            )
            nav_per_unit = 0.0

        total_mv = position_market_value
        for pd_item in position_details:
            if total_mv > 0:
                pd_item["weight_pct"] = round(pd_item["market_value"] / total_mv * 100, 2)

        snapshot = NAVSnapshot(
            timestamp=clock.wall_sec(),
            nav_total=nav_total,
            nav_per_unit=nav_per_unit,
            total_assets=total_assets,
            total_liabilities=total_liabilities,
            total_units=self._total_units,
            cash_balance=cash_balance,
            positions_market_value=position_market_value,
            estimated_fees=estimated_fees,
            valuation_method_counts=valuation_method_counts,
            position_details=position_details,
        )

        with self._lock:
            self._history.append(snapshot)
            self._last_snapshot = snapshot

            # P0-02 followup: 当 total_units 异常（≤0）时 nav_per_unit 被设为 0.0，
            # 此时应跳过日内统计更新，避免污染 nav_high/nav_low/opening_nav 等指标。
            # 注意：使用 self._total_units > 0 而非 nav_per_unit > 0，
            # 因为 nav_per_unit 可能为负值（合法场景），不应阻止日内统计更新。
            if self._total_units > 0:
                if self._opening_nav is None:
                    self._opening_nav = nav_per_unit
                    self._nav_high = nav_per_unit
                    self._nav_low = nav_per_unit
                self._nav_high = max(self._nav_high, nav_per_unit)
                self._nav_low = min(self._nav_low, nav_per_unit)

        return snapshot

    def get_derived_metrics(self) -> NAVDerivedMetrics:
        """从历史快照计算衍生指标."""
        with self._lock:
            if not self._history:
                return NAVDerivedMetrics()
            latest = self._history[-1]
            history_list = list(self._history)
            _opening_nav = self._opening_nav
            _nav_high = self._nav_high
            _nav_low = self._nav_low
        metrics = NAVDerivedMetrics(
            nav_per_unit=latest.nav_per_unit,
            nav_total=latest.nav_total,
            intraday_high=_nav_high,
            intraday_low=_nav_low if _nav_low != float("inf") else latest.nav_per_unit,
            positions_count=len(latest.position_details),
            valuation_method_summary=dict(latest.valuation_method_counts),
            timestamp=latest.timestamp,
        )

        if _opening_nav is not None and _opening_nav > 0:
            metrics.intraday_return_pct = (latest.nav_per_unit - _opening_nav) / _opening_nav * 100

        if _nav_high > 0:
            metrics.intraday_drawdown_pct = (_nav_high - latest.nav_per_unit) / _nav_high * 100

        if len(history_list) >= 2 and _opening_nav is not None and _opening_nav > 0:
            returns: list[float] = []
            for i in range(1, len(history_list)):
                prev = history_list[i - 1].nav_per_unit
                curr = history_list[i].nav_per_unit
                if prev > 0:
                    returns.append((curr - prev) / prev)
            trading_minutes_per_day = 240
            interval_seconds = _get_config().get_float("nav.update_interval", 2.0)
            # BUG-SS-20260915 (P3): 配置为 0 (非法/禁用口径) 时 240*60/0 抛
            # ZeroDivisionError → NAV 发布整体失败 (IPC + DB 双断). 非正间隔
            # 跳过年化波动率/夏普推导 (年化口径无意义), 其余指标照常返回.
            if interval_seconds <= 0:
                return metrics
            periods_per_day = trading_minutes_per_day * 60 / interval_seconds
            trading_days_per_year = 252
            if returns:
                n = len(returns)
                mean_ret = sum(returns) / n
                if n > 1:
                    var = sum((r - mean_ret) ** 2 for r in returns) / (n - 1)
                    metrics.annualized_volatility = math.sqrt(
                        var * periods_per_day * trading_days_per_year
                    )
                # M6 收敛 (B5, 2026-07-14): rf 源委托 common.portfolio_stats.get_risk_free_rate
                # (env MT_BACKTEST_RISK_FREE_RATE > DEFAULT_RISK_FREE_RATE=0.02 统一源, 与
                # _backtest_helpers/risk_analytics/fof_manager 一致). 原 _get_config().get_float
                # ("backtest.risk_free_rate", ...) 因该键未在 ConfigSchema 注册, 实际永远返回
                # DEFAULT_RISK_FREE_RATE=0.02; 改用 get_risk_free_rate() 在默认环境数值等价
                # (均 0.02), 且让 env 覆盖生效.
                # 注: 本处 Sharpe 为高频 (2 秒/周期) 年化 (因子 sqrt(periods_per_day*252)),
                # 与 portfolio_stats.calc_sharpe_ratio 日频 sqrt(252) 语义不匹配, 强行委托
                # 会引入 ~84.85 倍偏差, 故 Sharpe 公式保留手写, 仅 rf 源委托.
                rf_annual = get_risk_free_rate()
                # P2-20260521-01 FIX: 旧实现 sharpe = excess(单周期) /
                # (annualized_vol / sqrt(N)) = excess(单周期)/σ_p = 单周期夏普,
                # 比年化夏普约小 sqrt(periods_per_day * 252) ≈ 1347 倍 (默认
                # interval_seconds=2 时 N=1_814_400). 同结构体的
                # annualized_volatility 是年化值, 量纲与单周期夏普不一致 ——
                # sharpe_ratio 字段约定也是年化值. 改为「年化超额 / 年化波动率」
                # 数值上等价于 (单周期夏普) * sqrt(N), 给出真正的年化夏普.
                if metrics.annualized_volatility > 0:
                    annualized_excess = (
                        mean_ret * periods_per_day * trading_days_per_year - rf_annual
                    )
                    metrics.sharpe_ratio = annualized_excess / metrics.annualized_volatility

        return metrics

    def set_opening_nav(self, nav_per_unit: float) -> None:
        with self._lock:
            self._opening_nav = nav_per_unit
            self._nav_high = nav_per_unit
            self._nav_low = nav_per_unit
        logger.info("NAVEstimator 开盘净值设置为 %.6f", nav_per_unit)

    def reset_intraday(self) -> None:
        with self._lock:
            self._nav_high = 0.0
            self._nav_low = float("inf")
            self._opening_nav = None
        logger.info("NAVEstimator 日内统计已重置")

    def get_history(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            history_list = list(self._history)
        if limit > 0:
            history_list = history_list[-limit:]
        return [s.to_dict() for s in history_list]

    def get_summary(self) -> dict[str, Any]:
        metrics = self.get_derived_metrics()
        with self._lock:
            latest = self._last_snapshot
        return {
            "nav_per_unit": metrics.nav_per_unit,
            "nav_total": metrics.nav_total,
            "total_units": self._total_units,
            "intraday_return_pct": metrics.intraday_return_pct,
            "intraday_drawdown_pct": metrics.intraday_drawdown_pct,
            "intraday_high": metrics.intraday_high,
            "intraday_low": metrics.intraday_low,
            "annualized_volatility": metrics.annualized_volatility,
            "sharpe_ratio": metrics.sharpe_ratio,
            "positions_count": metrics.positions_count,
            "valuation_method_summary": metrics.valuation_method_summary,
            "last_update": latest.timestamp if latest else clock.wall_sec(),
            "history_count": len(self._history),
        }


_global_estimator: NAVEstimator | None = None
_estimator_lock = threading.Lock()


def get_nav_estimator() -> NAVEstimator:
    global _global_estimator
    if _global_estimator is None:
        with _estimator_lock:
            if _global_estimator is None:
                _global_estimator = NAVEstimator()
    return _global_estimator


__all__ = [
    "NAVDerivedMetrics",
    "NAVEstimator",
    "NAVSnapshot",
    "PositionHolding",
    "get_nav_estimator",
]
