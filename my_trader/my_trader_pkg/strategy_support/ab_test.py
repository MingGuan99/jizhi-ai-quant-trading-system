"""策略 A/B 测试框架

在同一标的上同时运行策略的 A/B 两个变体，对比关键指标（PnL、夏普、胜率、最大回撤），
通过统计学检验判断变体间差异是否显著.

核心能力
--------
1. **并行回测** — 两个变体在完全相同的数据上独立运行
2. **指标对比** — 总收益、夏普比率、最大回撤、胜率、盈亏比
3. **统计检验** — Welch's t-test 对比日收益分布
4. **可视化报告** — JSON/CSV 输出 + 前端对比视图

使用方式
--------
编程接口::

    from ab_test import ABTestRunner, StrategyVariant

    runner = ABTestRunner(
        variant_a=StrategyVariant("ema_10_20", MyEMACross, config_a),
        variant_b=StrategyVariant("ema_5_15", MyEMACross, config_b),
        instrument_id="600000.SH",
        period_days=90,
    )
    result = runner.run()
    print(result.summary())

脚本调用::

    python scripts/ab_test.py --strategy my_ema_cross \
        --param-a fast_ema_period=10 --param-a slow_ema_period=20 \
        --param-b fast_ema_period=5 --param-b slow_ema_period=15 \
        --symbol 600000.SH --days 90
"""

from __future__ import annotations

import logging
import math
import statistics
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, NamedTuple

from my_trader_pkg.common.portfolio_stats import calc_sharpe_ratio
from my_trader_pkg.common.tz_utils import CN_TZ
from nautilus_trader.common import LogLevel

logger = logging.getLogger(__name__)


class DailyReturn(NamedTuple):
    """单日收益率（百分比）."""

    date: str
    return_pct: float
    equity: float


@dataclass
class StrategyVariant:
    """策略变体定义."""

    name: str
    strategy_cls: Any
    config: Any
    params: dict[str, Any] = field(default_factory=dict)


@dataclass
class BacktestMetrics:
    """回测指标集合."""

    total_return_pct: float = 0.0
    annualized_return_pct: float = 0.0
    sharpe_ratio: float = 0.0
    max_drawdown_pct: float = 0.0
    win_rate: float = 0.0
    profit_factor: float = 0.0
    avg_trade_return_pct: float = 0.0
    total_trades: int = 0
    daily_returns: list[DailyReturn] = field(default_factory=list)
    execution_provenance: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "total_return_pct": round(self.total_return_pct, 2),
            "annualized_return_pct": round(self.annualized_return_pct, 2),
            "sharpe_ratio": round(self.sharpe_ratio, 3),
            "max_drawdown_pct": round(self.max_drawdown_pct, 2),
            "win_rate": round(self.win_rate, 2),
            "profit_factor": round(self.profit_factor, 3),
            "avg_trade_return_pct": round(self.avg_trade_return_pct, 4),
            "total_trades": self.total_trades,
        }
        if self.execution_provenance is not None:
            payload["execution_provenance"] = self.execution_provenance
        return payload


@dataclass
class ABTestResult:
    """A/B 测试结果."""

    variant_a_name: str
    variant_b_name: str
    metrics_a: BacktestMetrics
    metrics_b: BacktestMetrics
    p_value: float = 1.0
    significant: bool = False
    winner: str = ""
    recommendation: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant_a": {"name": self.variant_a_name, **self.metrics_a.to_dict()},
            "variant_b": {"name": self.variant_b_name, **self.metrics_b.to_dict()},
            "statistical_test": {
                "p_value": round(self.p_value, 4),
                "significant": self.significant,
                "method": "Welch's t-test (daily returns)",
            },
            "winner": self.winner,
            "recommendation": self.recommendation,
        }

    def summary(self) -> str:
        lines = [
            "=" * 60,
            f"A/B 测试结果: {self.variant_a_name} vs {self.variant_b_name}",
            "=" * 60,
            "",
            f"{'指标':<20} {'A: ' + self.variant_a_name:<22} {'B: ' + self.variant_b_name:<22} {'差异':<12}",
            "-" * 76,
        ]
        for key, label in [
            ("total_return_pct", "总收益率 (%)"),
            ("annualized_return_pct", "年化收益率 (%)"),
            ("sharpe_ratio", "夏普比率"),
            ("max_drawdown_pct", "最大回撤 (%)"),
            ("win_rate", "胜率 (%)"),
            ("profit_factor", "盈亏比"),
            ("total_trades", "总交易笔数"),
        ]:
            a_val = getattr(self.metrics_a, key)
            b_val = getattr(self.metrics_b, key)
            if isinstance(a_val, float):
                diff = b_val - a_val
                sign = "+" if diff >= 0 else ""
                lines.append(f"{label:<20} {a_val:<22} {b_val:<22} {sign}{diff:.2f}")
            else:
                lines.append(f"{label:<20} {a_val:<22} {b_val:<22} {b_val - a_val:>12}")
        lines.extend(
            [
                "-" * 76,
                "",
                f"Welch's t-test p-value: {self.p_value:.4f}",
                f"统计显著 (p < 0.05): {'✅ 是' if self.significant else '❌ 否'}",
                f"优胜者: {self.winner}",
                f"建议: {self.recommendation}",
                "",
                "=" * 60,
            ]
        )
        return "\n".join(lines)


class ABTestRunner:
    """策略 A/B 测试执行器.

    在同一段历史数据上并行回测两个策略变体，生成对比结果.

    Usage
    -----
    >>> from strategies.my_ema_cross import MyEMACross, MyEMACrossConfig
    >>> from nautilus_trader.model import InstrumentId
    >>>
    >>> config_a = MyEMACrossConfig(
    ...     instrument_id=InstrumentId.from_str("600000.SH"),
    ...     bar_type=BarType.from_str("600000.SH-1-MINUTE-LAST-EXTERNAL"),
    ...     trade_size=Decimal("100"),
    ...     fast_ema_period=10,
    ...     slow_ema_period=20,
    ... )
    >>> config_b = MyEMACrossConfig(
    ...     instrument_id=InstrumentId.from_str("600000.SH"),
    ...     bar_type=BarType.from_str("600000.SH-1-MINUTE-LAST-EXTERNAL"),
    ...     trade_size=Decimal("100"),
    ...     fast_ema_period=5,
    ...     slow_ema_period=15,
    ... )
    >>>
    >>> runner = ABTestRunner(
    ...     variant_a=StrategyVariant("EMA(10,20)", MyEMACross, config_a),
    ...     variant_b=StrategyVariant("EMA(5,15)", MyEMACross, config_b),
    ...     instrument_id="600000.SH",
    ...     period_days=90,
    ... )
    >>> result = runner.run()
    >>> print(result.summary())
    """

    def __init__(
        self,
        variant_a: StrategyVariant,
        variant_b: StrategyVariant,
        *,
        instrument_id: str,
        period_days: int = 90,
        initial_capital: float = 1_000_000.0,
        data_source: str | None = None,
    ) -> None:
        self._variant_a = variant_a
        self._variant_b = variant_b
        self._instrument_id = instrument_id
        self._period_days = period_days
        self._initial_capital = initial_capital
        self._data_source = data_source

    def run(self) -> ABTestResult:
        """执行 A/B 测试."""
        logger.info(
            "启动 A/B 测试: %s vs %s (标的=%s, 天数=%d)",
            self._variant_a.name,
            self._variant_b.name,
            self._instrument_id,
            self._period_days,
        )

        metrics_a = self._run_single_backtest(self._variant_a)
        metrics_b = self._run_single_backtest(self._variant_b)

        p_value, significant, winner = self._statistical_test(
            metrics_a.daily_returns,
            metrics_b.daily_returns,
            self._variant_a.name,
            self._variant_b.name,
        )

        rec = self._generate_recommendation(
            metrics_a,
            metrics_b,
            significant,
            winner,
        )

        return ABTestResult(
            variant_a_name=self._variant_a.name,
            variant_b_name=self._variant_b.name,
            metrics_a=metrics_a,
            metrics_b=metrics_b,
            p_value=p_value,
            significant=significant,
            winner=winner,
            recommendation=rec,
        )

    def _run_single_backtest(self, variant: StrategyVariant) -> BacktestMetrics:
        """运行单个变体的回测."""
        try:
            from my_trader_pkg.strategy_support._backtest_helpers import (
                generate_bars,
                make_instrument,
            )
            from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine
            from nautilus_trader.config import LoggerConfig as LoggingConfig
            from nautilus_trader.model import Currency

            CNY = Currency.from_str("CNY")
            from nautilus_trader.model import AccountType, OmsType
            from nautilus_trader.model import Money
            from nautilus_trader.execution import FixedFeeModel
            from my_trader_pkg.engine.business_event_delivery import DeliveryIncomplete
        except ImportError as e:
            logger.error("NautilusTrader 不可用: %s", e)
            return BacktestMetrics()

        engine = None
        business_source = None
        try:
            engine, engine_provenance = create_nt_backtest_engine(
                logging=LoggingConfig(stdout_level=LogLevel.from_str("WARNING")),
            )
            from my_trader_pkg.engine.business_event_source import install_business_event_source

            business_source = install_business_event_source(engine, path=":memory:")
            instrument = make_instrument(self._instrument_id)

            engine.add_venue(
                venue=instrument.id.venue,
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                base_currency=CNY,
                starting_balances=[Money(self._initial_capital, CNY)],
                fee_model=FixedFeeModel(commission=Money(0, CNY)),
            )
            engine.add_instrument(instrument)

            today = datetime.now(UTC)
            start_dt = today.replace(hour=0, minute=0, second=0, microsecond=0)
            start_ts = int(start_dt.timestamp() * 1e9)

            bars = generate_bars(instrument, start_ts, self._period_days)
            business_source.observe_bars({bar.bar_type for bar in bars})
            engine.add_data(bars)

            strategy = variant.strategy_cls(config=variant.config)
            engine.add_strategy(business_source.bind_strategy(strategy))

            engine.run()
            business_source.drain()
            business_source.close()

            metrics = _extract_metrics(engine, strategy)
            metrics.execution_provenance = engine_provenance
            return metrics

        except DeliveryIncomplete:
            # 未排空的事实不能被默认零业绩伪装成一次成功回测。
            raise
        except Exception as e:
            logger.error("变体 %s 回测失败: %s", variant.name, e)
            return BacktestMetrics()
        finally:
            if business_source is not None:
                try:
                    business_source.close()
                except Exception:
                    logger.exception("变体 %s 业务事件源未排空，不能报告恢复成功", variant.name)
            if engine is not None:
                engine.dispose()

    def _statistical_test(
        self,
        returns_a: list[DailyReturn],
        returns_b: list[DailyReturn],
        name_a: str,
        name_b: str,
    ) -> tuple[float, bool, str]:
        """Welch's t-test 对比两组日收益率.

        Returns
        -------
        (p_value, is_significant, winner_name)
        """
        if len(returns_a) < 5 or len(returns_b) < 5:
            return 1.0, False, ""

        vals_a = [r.return_pct for r in returns_a]
        vals_b = [r.return_pct for r in returns_b]

        mean_a = statistics.mean(vals_a)
        mean_b = statistics.mean(vals_b)
        var_a = statistics.variance(vals_a) if len(vals_a) > 1 else 0.0
        var_b = statistics.variance(vals_b) if len(vals_b) > 1 else 0.0

        n_a = len(vals_a)
        n_b = len(vals_b)

        se = math.sqrt(var_a / n_a + var_b / n_b)
        if se < 1e-10:
            return 1.0, False, ""

        t_stat = (mean_a - mean_b) / se

        # 简化 Welch-Satterthwaite 自由度
        df_num = (var_a / n_a + var_b / n_b) ** 2
        df_den = (var_a / n_a) ** 2 / (n_a - 1) + (var_b / n_b) ** 2 / (n_b - 1)
        df = df_num / df_den if df_den > 0 else n_a + n_b - 2

        p_value = 2 * (1 - _t_cdf(abs(t_stat), df))
        significant = p_value < 0.05
        winner = name_a if mean_a > mean_b else (name_b if mean_b > mean_a else "平局")

        return p_value, significant, winner

    def _generate_recommendation(
        self,
        a: BacktestMetrics,
        b: BacktestMetrics,
        significant: bool,
        winner: str,
    ) -> str:
        if winner == "平局":
            return "两个变体表现无显著差异，建议扩大样本量或延长测试周期"
        if significant:
            return f"{winner} 优于对手（p < 0.05），建议采用 {winner}"
        return f"{winner} 表现略优但统计不显著（p >= 0.05），建议继续观察或增加样本量"


def _extract_metrics(engine: Any, strategy: Any) -> BacktestMetrics:
    """从 BacktestEngine 提取指标.

    BUG-SS-20260915 (P2): 旧实现调 ``trader.generate_account_report(account_id)``
    —— NT 1.231 该 API 签名为 (venue, account_id) 且返回 DataFrame, 单参调用
    TypeError / ``account.balance`` AttributeError 均被外层 except 吞掉 → 恒返回
    全零 metrics → A/B 对比恒「无显著差异」静默失效。改走
    ``_backtest_helpers.collect_results`` (与 run_walk_forward 同款 NT 复用收敛),
    权益曲线按 CN_TZ 交易日聚合为日频收益序列.
    """
    try:
        from my_trader_pkg.strategy_support._backtest_helpers import collect_results

        res = collect_results(engine, strategy)
        curve = res.get("equity_curve") or []
        trades = res.get("trades") or []
        total_trades = int(
            len(trades)
            or getattr(strategy, "total_trades", 0)
            or len(getattr(strategy, "closed_trades", []))
        )
        if not curve:
            logger.warning(
                "AB 指标提取: collect_results 无权益曲线 (NT 1.231 无逐日收益序列源), "
                "sharpe/年化按样本不足降级"
            )
            return BacktestMetrics(total_trades=total_trades)

        initial = float(curve[0]["value"])
        final = float(curve[-1]["value"])
        total_return = (final - initial) / initial * 100 if initial > 0 else 0.0

        daily_returns = _daily_returns_from_curve(curve)
        sharpe = _compute_sharpe(daily_returns)
        max_dd = _compute_max_drawdown(daily_returns)
        win_rate, profit_factor, avg_return = _compute_trade_stats(strategy)
        ann_return = (
            total_return / len(daily_returns) * 252 if len(daily_returns) > 1 else total_return
        )

        return BacktestMetrics(
            total_return_pct=total_return,
            annualized_return_pct=ann_return,
            sharpe_ratio=sharpe,
            max_drawdown_pct=max_dd,
            win_rate=win_rate,
            profit_factor=profit_factor,
            avg_trade_return_pct=avg_return,
            total_trades=total_trades,
            daily_returns=daily_returns,
        )
    except Exception as e:
        logger.warning("指标提取失败: %s", e)
        return BacktestMetrics()


def _daily_returns_from_curve(curve: list[dict[str, Any]]) -> list[DailyReturn]:
    """collect_results 权益曲线 (毫秒时间点流) → CN_TZ 交易日聚合日收益序列.

    同一交易日多点取当日末值；相邻交易日按 ``(curr-prev)/prev*100`` 产出
    百分数日收益 (与 _compute_daily_returns 的口径一致).
    """
    by_day: dict[str, float] = {}
    for p in curve:
        ts_ms = p.get("time")
        val = p.get("value")
        if ts_ms is None or val is None:
            continue
        try:
            day = datetime.fromtimestamp(float(ts_ms) / 1000.0, CN_TZ).strftime("%Y-%m-%d")
            by_day[day] = float(val)
        except (TypeError, ValueError, OverflowError):
            logger.debug("AB 日收益聚合: 非法曲线点跳过 time=%r value=%r", ts_ms, val)
            continue
    days = sorted(by_day)
    out: list[DailyReturn] = []
    for i in range(1, len(days)):
        prev = by_day[days[i - 1]]
        curr = by_day[days[i]]
        if prev > 0:
            out.append(
                DailyReturn(date=days[i], return_pct=(curr - prev) / prev * 100, equity=curr)
            )
    return out


def _compute_daily_returns(
    equity_curve: list[tuple[int, float]],
) -> list[DailyReturn]:
    returns: list[DailyReturn] = []
    prev_equity = None
    for ts_ns, equity in equity_curve:
        if prev_equity and prev_equity > 0:
            day_str = datetime.fromtimestamp(ts_ns / 1e9, UTC).strftime("%Y-%m-%d")
            ret = (equity - prev_equity) / prev_equity * 100
            returns.append(DailyReturn(date=day_str, return_pct=ret, equity=equity))
        prev_equity = equity
    return returns


def _compute_sharpe(daily_returns: list[DailyReturn]) -> float:
    # M6 收敛 (B5, 2026-07-14): Sharpe 委托 common.portfolio_stats.calc_sharpe_ratio
    # (NT 权威源, ddof=1, 与原 statistics.stdev 语义一致). 原手写无 rf 扣减,
    # 传 risk_free_rate=0.0 保持数值等价. len<2→0.0 与 std==0→0.0 边界由
    # calc_sharpe_ratio 内置 (原 std<1e-10→0.0 收敛到 std==0→0.0, 仅在 std
    # 极小时差异, 实际不触发).
    vals = [r.return_pct for r in daily_returns]
    return calc_sharpe_ratio(vals, risk_free_rate=0.0)


def _compute_max_drawdown(daily_returns: list[DailyReturn]) -> float:
    # N-08: 净值水平委托 portfolio_stats.max_drawdown_from_navs (全正走 NT 日收益;
    # 穿零走水平 peak-to-trough, 避免 prev<=0 跳过导致低估). 对外百分点 (×100).
    if not daily_returns:
        return 0.0
    from my_trader_pkg.common.portfolio_stats import max_drawdown_from_navs

    return max_drawdown_from_navs([float(dr.equity) for dr in daily_returns]) * 100.0


def _compute_trade_stats(strategy: Any) -> tuple[float, float, float]:
    """从策略提取交易统计."""
    if hasattr(strategy, "analysis") and strategy.analysis:
        try:
            stats = strategy.analysis
            win_rate = float(getattr(stats, "win_rate", 0) or 0)
            profit_factor = float(getattr(stats, "profit_factor", 0) or 0)
            avg_return = float(getattr(stats, "avg_return", 0) or 0)
            return win_rate, profit_factor, avg_return
        except Exception:
            logger.debug("ab_test: 交易统计提取失败按 0 兜底: %r", type(strategy), exc_info=True)
    return 0.0, 0.0, 0.0


def _t_cdf(t: float, df: float) -> float:
    """Student's t-distribution CDF（简化实现）."""
    if df <= 0:
        return 0.5
    x = df / (df + t * t)
    return 1 - 0.5 * _beta_inc(df / 2, 0.5, x)


def _beta_inc(a: float, b: float, x: float) -> float:
    """不完全 Beta 函数（数值积分近似）."""
    if x <= 0:
        return 0.0
    if x >= 1:
        return 1.0
    try:
        from math import gamma

        n = 1000
        dx = x / n
        result = 0.0
        for i in range(n):
            t_val = (i + 0.5) * dx
            result += t_val ** (a - 1) * (1 - t_val) ** (b - 1) * dx
        return result / (gamma(a) * gamma(b) / gamma(a + b))
    except Exception:
        return 0.5
