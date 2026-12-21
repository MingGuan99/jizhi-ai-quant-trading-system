"""FOF/MOM 管理模块（基金中的基金 / 管理人的管理人）

**状态：未激活（2026-09-08 R8 G4/G5 尾项裁决保留；2026-09-20 R5-07 裁决②追认）** ——
R5-07 裁决②（发行边界正式化）：当前主发行形态为 **单账户单策略** Windows
MiniQMT/xtquant 终端，FOF 组合层（多策略同账户资金配额仲裁/组合回测）明确
**不在发行边界内**；本模块标注 dormant，禁止「半激活」状态继续演进
（engine_assembly 不调 ``set_fof_manager``；IPC 契约面活着，
``SpecialHandler`` FOF 命令注册在案，未接线时 None 守卫诚实报「未接线」；
测试厚实（killers/branches）护住不腐烂）。**激活条件 = 另立 SPEC 且真实消费面
出现**（策略库进入多策略组合期），届时 ``engine_assembly`` 一行接线即活，
勿因「看似未用」删除；多策略同账户部署在该 SPEC 落地前视为未支持形态。

提供多策略资金分配、绩效追踪、风险预算和再平衡能力，
是"策略之上的策略"——管理一个由多个子策略组成的投资组合.

核心功能
--------
- **策略注册与管理** : 配置子策略的分配比例、风控限额、基准
- **资本分配引擎** : 基于目标权重和实际净值计算各策略调配资金
- **绩效追踪** : 每日/累计 PnL、Sharpe、最大回撤、Calmar、MAR 等
- **风险预算** : 各策略独立的最大亏损/最大回撤/最大仓位限制
- **再平衡** : 阈值触发 / 定期 / 手动三种模式
- **水位线管理** : 高水位标记用于绩效报酬计算
- **申购赎回** : FOF 层面资金流入流出处理
- **聚合报表** : FOF 整体绩效、风险、归因一览
- **权重优化** : 基于 ``PortfolioOptimizer`` 自动求解最优策略权重
  （均值-方差 / 风险平价 / 最小方差 / 最大夏普比率）

架构集成
--------
- ``portfolio_optimizer.py`` → 权重优化输入
- ~~``multi_account_executor.py`` → 跨账户资金调配~~（2026-09-08 随 R8
  尾项裁决退役删除；集成此前也仅为 docstring 宣称、代码零引用）
- ~~``strategy_attribution.py`` → 各策略归因汇总~~（2026-09-22 随 ED-C15
  裁决退役删除；集成此前也仅为 docstring 宣称、代码零引用）
- ``persistence.py`` → FOF 快照持久化

用法示例::

    from fof_manager import FofManager, StrategyAllocation

    fof = FofManager(
        fof_id="fof_alpha_v1",
        total_capital=10_000_000.0,
        strategies=[
            StrategyAllocation(
                strategy_id="ema_cross",
                name="EMA 金叉策略",
                target_weight=0.25,
                max_daily_loss=50_000.0,
                max_drawdown_pct=0.15,
                benchmark="hs300",
            ),
            StrategyAllocation(
                strategy_id="mean_reversion",
                name="均值回归策略",
                target_weight=0.35,
                max_daily_loss=30_000.0,
                max_drawdown_pct=0.10,
                benchmark="hs300",
            ),
        ],
        rebalance_threshold_pct=0.05,
        publish_cb=ipc_bridge.publish,
    )

    fof.update_performance("ema_cross", daily_pnl=1500.0, nav=2_550_000.0)
    decision = fof.check_rebalance()
    if decision.should_rebalance:
        for instr in decision.instructions:
            print(f"  {instr.strategy_id}: {instr.action} {instr.amount:.2f}")

    # 权重优化工作流
    opt_result = fof.optimize_weights(method="max_sharpe", lookback_days=60)
    if opt_result.success:
        fof.apply_optimized_weights(opt_result)
        decision = fof.check_rebalance()
        fof.execute_rebalance(decision)
"""

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
from my_trader_pkg.common.clock import clock
from .portfolio_optimizer import OptimizationResult, PortfolioOptimizer
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("hx.fof")


# ═══════════════════════════════════════════════════════════════════
# 数据模型
# ═══════════════════════════════════════════════════════════════════


@dataclass
class StrategyAllocation:
    """子策略分配配置."""

    strategy_id: str
    name: str = ""
    target_weight: float = 0.0
    min_weight: float = 0.0
    max_weight: float = 1.0
    max_daily_loss: float = 0.0
    max_drawdown_pct: float = 0.20
    max_leverage: float = 1.0
    benchmark: str = "hs300"
    enabled: bool = True
    tags: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class StrategyPerformance:
    """子策略运行时绩效数据."""

    strategy_id: str
    nav: float = 0.0
    daily_pnl: float = 0.0
    cumulative_pnl: float = 0.0
    cumulative_return: float = 0.0
    daily_return: float = 0.0
    annualized_return: float = 0.0
    annualized_volatility: float = 0.0
    sharpe_ratio: float = 0.0
    max_drawdown: float = 0.0
    max_drawdown_duration_days: int = 0
    calmar_ratio: float = 0.0
    mar_ratio: float = 0.0
    win_rate: float = 0.0
    profit_factor: float = 0.0
    sortino_ratio: float = 0.0
    total_trades: int = 0
    high_watermark: float = 0.0
    peak_nav: float = 0.0
    start_date: str = ""
    trading_days: int = 0
    last_updated: str = ""


@dataclass
class FofCapitalFlow:
    """FOF 层面资金流记录."""

    flow_id: str = ""
    flow_type: str = ""
    amount: float = 0.0
    timestamp: str = ""
    strategy_id: str = ""
    note: str = ""


@dataclass
class RebalanceInstruction:
    """单条再平衡指令."""

    strategy_id: str
    action: str = ""
    current_weight: float = 0.0
    target_weight: float = 0.0
    amount: float = 0.0
    note: str = ""


@dataclass
class RebalanceDecision:
    """再平衡决策结果."""

    should_rebalance: bool = False
    trigger_reason: str = ""
    fof_nav: float = 0.0
    instructions: list[RebalanceInstruction] = field(default_factory=list)
    timestamp: str = ""


@dataclass
class FofDailySnapshot:
    """FOF 日频快照."""

    fof_id: str
    date: str = ""
    total_nav: float = 0.0
    total_capital: float = 0.0
    daily_pnl: float = 0.0
    cumulative_pnl: float = 0.0
    daily_return: float = 0.0
    cumulative_return: float = 0.0
    annualized_return: float = 0.0
    annualized_volatility: float = 0.0
    sharpe_ratio: float = 0.0
    max_drawdown: float = 0.0
    calmar_ratio: float = 0.0
    strategy_navs: dict[str, float] = field(default_factory=dict)
    strategy_weights: dict[str, float] = field(default_factory=dict)
    strategy_daily_pnls: dict[str, float] = field(default_factory=dict)


@dataclass
class FofReport:
    """FOF 聚合报表."""

    fof_id: str
    report_date: str
    inception_date: str
    total_capital: float
    total_nav: float
    cumulative_return: float
    annualized_return: float
    annualized_volatility: float
    sharpe_ratio: float
    max_drawdown: float
    calmar_ratio: float
    sortino_ratio: float
    strategy_count: int
    active_strategies: int
    strategies: list[dict[str, Any]] = field(default_factory=list)
    capital_flows: list[dict[str, Any]] = field(default_factory=list)
    risk_budget_usage: dict[str, float] = field(default_factory=dict)
    concentration: dict[str, float] = field(default_factory=dict)


# ═══════════════════════════════════════════════════════════════════
# FOF/MOM 管理器
# ═══════════════════════════════════════════════════════════════════


class FofManager:
    """FOF/MOM 管理器.

    线程安全：所有状态读写受 ``_lock`` 保护.

    Parameters
    ----------
    fof_id : str
        FOF 唯一标识.
    total_capital : float
        FOF 总资本（初始投入 + 净申购赎回）.
    strategies : list[StrategyAllocation]
        子策略分配配置列表.
    rebalance_threshold_pct : float
        再平衡触发阈值（权重偏差百分比），默认 5%.
    rebalance_mode : str
        再平衡模式：``"threshold"``（阈值触发）/ ``"calendar"``（定时）/
        ``"manual"``（手动）.
    risk_free_rate : float
        无风险利率（用于 Sharpe/Sortino 计算），默认 2%.
    publish_cb : Callable | None
        实时数据发布回调（用于 IPC/Web 推送）.
    """

    # ── 类型桩 ──
    _positions: dict[str, Any]
    _nav: float
    _cash: float
    _allocations: dict[str, float]
    _performance: dict[str, Any]
    _config: Any
    _db: Any

    def __init__(
        self,
        fof_id: str,
        total_capital: float = 0.0,
        strategies: list[StrategyAllocation] | None = None,
        *,
        rebalance_threshold_pct: float = 0.05,
        rebalance_mode: str = "threshold",
        risk_free_rate: float | None = None,
        publish_cb: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._fof_id = fof_id
        self._total_capital = total_capital
        self._initial_capital = total_capital
        self._rebalance_threshold = rebalance_threshold_pct
        self._rebalance_mode = rebalance_mode
        # M6 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): rf 委托统一源
        # (env MT_BACKTEST_RISK_FREE_RATE > DEFAULT_RISK_FREE_RATE=0.02; 历史默认 0.02).
        if risk_free_rate is None:
            from my_trader_pkg.common.portfolio_stats import get_risk_free_rate

            risk_free_rate = get_risk_free_rate()
        self._risk_free_rate = risk_free_rate
        self._publish = publish_cb

        self._strategies: dict[str, StrategyAllocation] = {}
        self._performance: dict[str, StrategyPerformance] = {}
        self._capital_flows: list[FofCapitalFlow] = []
        self._daily_snapshots: list[FofDailySnapshot] = []
        self._flow_counter: int = 0
        # P2-20260522-07 FIX: 成立至今交易日计数器, 不被裁剪. `_daily_snapshots` 是
        # 滚动 252 窗口 (1079-1080 行硬上限, 用于波动率/最大回撤的统计样本);
        # 但年化收益的分母必须是 cum_return 实际对应的真实已历经天数, 否则运行
        # 超 252 个交易日后 (1+cum_return)^(252/252)-1 = cum_return, 年化步骤被
        # 完全抵消, annualized_return 退化为多年累计收益. per-strategy 已用
        # perf.trading_days (455 行每日 += 1, 不封顶) 走正确路径.
        self._total_trading_days: int = 0

        self._inception_date = datetime.now(CN_TZ).strftime("%Y-%m-%d")
        self._optimizer = PortfolioOptimizer(risk_free_rate=risk_free_rate)

        for s in strategies or []:
            self._strategies[s.strategy_id] = s
            self._performance[s.strategy_id] = StrategyPerformance(
                strategy_id=s.strategy_id,
                nav=s.target_weight * total_capital if total_capital > 0 else 0.0,
                high_watermark=s.target_weight * total_capital if total_capital > 0 else 0.0,
                peak_nav=s.target_weight * total_capital if total_capital > 0 else 0.0,
                start_date=self._inception_date,
            )

        self._validate_weights()

        logger.info(
            "FofManager 已就绪 | fof_id=%s capital=%.2f strategies=%d "
            "rebalance=%s threshold=%.1f%% rf=%.2f%%",
            self._fof_id,
            self._total_capital,
            len(self._strategies),
            self._rebalance_mode,
            self._rebalance_threshold * 100,
            self._risk_free_rate * 100,
        )

    @property
    def fof_id(self) -> str:
        return self._fof_id

    @property
    def total_nav(self) -> float:
        with self._lock:
            return sum(p.nav for p in self._performance.values())

    @property
    def total_capital(self) -> float:
        with self._lock:
            return self._total_capital

    # ── 策略注册管理 ──────────────────────────────────────────────

    def add_strategy(self, allocation: StrategyAllocation) -> bool:
        """注册新子策略."""
        with self._lock:
            if allocation.strategy_id in self._strategies:
                logger.warning(f"策略 {allocation.strategy_id} 已存在，使用 update_strategy")
                return False

            self._strategies[allocation.strategy_id] = allocation
            self._performance[allocation.strategy_id] = StrategyPerformance(
                strategy_id=allocation.strategy_id,
                nav=allocation.target_weight * self._total_capital
                if self._total_capital > 0
                else 0.0,
                high_watermark=allocation.target_weight * self._total_capital
                if self._total_capital > 0
                else 0.0,
                peak_nav=allocation.target_weight * self._total_capital
                if self._total_capital > 0
                else 0.0,
                start_date=datetime.now(CN_TZ).strftime("%Y-%m-%d"),
            )
            self._validate_weights()
            logger.info(
                f"策略已注册: {allocation.strategy_id} weight={allocation.target_weight:.2%}"
            )
            return True

    def remove_strategy(self, strategy_id: str) -> bool:
        """移除子策略."""
        with self._lock:
            if strategy_id not in self._strategies:
                return False
            del self._strategies[strategy_id]
            del self._performance[strategy_id]
            self._validate_weights()
            logger.info(f"策略已移除: {strategy_id}")
            return True

    def update_strategy(self, strategy_id: str, **kwargs: Any) -> bool:
        """更新子策略配置."""
        with self._lock:
            alloc = self._strategies.get(strategy_id)
            if alloc is None:
                logger.warning(f"策略 {strategy_id} 不存在")
                return False

            unknown = [k for k in kwargs if not hasattr(alloc, k)]
            if unknown:
                logger.warning("update_strategy: 未知字段忽略: %s", unknown)
            for k, v in kwargs.items():
                if not hasattr(alloc, k):
                    continue
                # SB8-F3: target_weight 类型守卫 —— IPC 把 JSON 反序列化的字符串
                # 透传("0.3")会毒化 _validate_weights 的 sum()(TypeError)并令
                # 后续每次再平衡崩溃; 非数值诚实拒绝。
                if k == "target_weight" and isinstance(v, str):
                    logger.error("update_strategy: target_weight 收到非数值 %r, 拒绝更新", v)
                    continue
                setattr(alloc, k, v)

            if "target_weight" in kwargs:
                self._validate_weights()

            logger.info(f"策略已更新: {strategy_id}")
            return True

    def enable_strategy(self, strategy_id: str) -> bool:
        return self.update_strategy(strategy_id, enabled=True)

    def disable_strategy(self, strategy_id: str) -> bool:
        return self.update_strategy(strategy_id, enabled=False)

    def get_strategy(self, strategy_id: str) -> StrategyAllocation | None:
        with self._lock:
            return self._strategies.get(strategy_id)

    def list_strategies(self) -> list[StrategyAllocation]:
        with self._lock:
            return list(self._strategies.values())

    # ── 绩效追踪 ──────────────────────────────────────────────────

    def update_performance(
        self,
        strategy_id: str,
        *,
        daily_pnl: float = 0.0,
        nav: float | None = None,
        daily_return: float | None = None,
        total_trades: int | None = None,
    ) -> StrategyPerformance | None:
        """更新子策略绩效数据.

        每次调用代表一个交易日结束，更新累计指标.
        """
        with self._lock:
            perf = self._performance.get(strategy_id)
            if perf is None:
                logger.warning(f"策略 {strategy_id} 绩效记录不存在")
                return None

            perf.daily_pnl = daily_pnl
            if hasattr(perf, "_capital_flow_today"):
                perf._capital_flow_today = 0.0
            perf.cumulative_pnl += daily_pnl
            perf.total_trades = (
                (perf.total_trades + (total_trades or 0)) if total_trades else perf.total_trades
            )

            if nav is not None:
                perf.nav = nav
            else:
                perf.nav += daily_pnl

            if daily_return is not None:
                perf.daily_return = daily_return
            elif perf.nav - daily_pnl > 0:
                capital_flow_today = getattr(perf, "_capital_flow_today", 0.0)
                nav_before_flow = perf.nav - daily_pnl - capital_flow_today
                if nav_before_flow > 0:
                    perf.daily_return = daily_pnl / nav_before_flow
                else:
                    # SB8-F1: 分母 <=0 时不得除零 —— 旧实现 nav==daily_pnl 时
                    # ZeroDivisionError 且 trading_days 不自增(更新半途崩溃)。
                    denom = perf.nav - daily_pnl
                    if denom > 0:
                        perf.daily_return = daily_pnl / denom
                    else:
                        logger.warning(
                            "update_performance: 收益率分母<=0 (nav=%.4f pnl=%.4f), "
                            "daily_return 置 0",
                            perf.nav,
                            daily_pnl,
                        )
                        perf.daily_return = 0.0

            base_nav = (
                self._initial_capital * self._strategies[strategy_id].target_weight
                if self._strategies[strategy_id].target_weight > 0 and self._initial_capital > 0
                else 0
            )
            total_capital_flow = getattr(perf, "_cumulative_capital_flow", 0.0)
            adjusted_base = base_nav + total_capital_flow
            perf.cumulative_return = (perf.nav / adjusted_base - 1.0) if adjusted_base > 0 else 0.0

            perf.peak_nav = max(perf.peak_nav, perf.nav)

            perf.max_drawdown = self._calc_drawdown(perf)

            perf.trading_days += 1
            perf.last_updated = datetime.now(CN_TZ).isoformat()

            self._recalc_derived_metrics(perf)

            logger.debug(
                "绩效更新: %s daily_pnl=%.2f nav=%.2f cum_ret=%.4f dd=%.4f",
                strategy_id,
                daily_pnl,
                perf.nav,
                perf.cumulative_return,
                perf.max_drawdown,
            )

            self._maybe_publish()
            return perf

    def get_performance(self, strategy_id: str) -> StrategyPerformance | None:
        with self._lock:
            return self._performance.get(strategy_id)

    def get_all_performance(self) -> dict[str, StrategyPerformance]:
        with self._lock:
            return dict(self._performance)

    # ── 水位线管理 ────────────────────────────────────────────────

    def get_high_watermark(self, strategy_id: str) -> float:
        with self._lock:
            perf = self._performance.get(strategy_id)
            return perf.high_watermark if perf else 0.0

    def calc_performance_fee(
        self,
        strategy_id: str,
        fee_rate: float = 0.20,
    ) -> float:
        """计算绩效报酬（基于高水位法）.

        fee = max(0, (nav - high_watermark) * fee_rate)
        """
        with self._lock:
            perf = self._performance.get(strategy_id)
            if perf is None or perf.nav <= perf.high_watermark:
                return 0.0
            return (perf.nav - perf.high_watermark) * fee_rate

    def reset_high_watermark(self, strategy_id: str) -> None:
        """将高水位标记为当前净值（用于绩效报酬结算后）."""
        with self._lock:
            perf = self._performance.get(strategy_id)
            if perf:
                perf.high_watermark = perf.nav
                logger.info(f"高水位重置: {strategy_id} → {perf.nav:.2f}")

    # ── 资本流动 ──────────────────────────────────────────────────

    def record_capital_flow(
        self,
        amount: float,
        flow_type: str = "subscription",
        *,
        strategy_id: str = "",
        note: str = "",
    ) -> FofCapitalFlow:
        """记录 FOF 层面的资本流动（申购/赎回）.

        amount > 0 : 申购（资本流入）
        amount < 0 : 赎回（资本流出）
        """
        with self._lock:
            self._flow_counter += 1
            flow = FofCapitalFlow(
                flow_id=f"{self._fof_id}_flow_{self._flow_counter:06d}",
                flow_type=flow_type,
                amount=amount,
                timestamp=datetime.now(CN_TZ).isoformat(),
                strategy_id=strategy_id,
                note=note,
            )
            self._capital_flows.append(flow)
            self._total_capital += amount

            if strategy_id and strategy_id in self._performance:
                perf = self._performance[strategy_id]
                if not hasattr(perf, "_cumulative_capital_flow"):
                    perf._cumulative_capital_flow = 0.0
                if not hasattr(perf, "_capital_flow_today"):
                    perf._capital_flow_today = 0.0
                perf._cumulative_capital_flow += amount
                perf._capital_flow_today += amount
            elif not strategy_id:
                # SB8-F2: 按 items() 配对(旧实现 values().index(perf) 依赖
                # dataclass 字段相等 —— 全零绩效时多策略都命中第一个权重,
                # 资金流长期错配)。
                for sid, perf in self._performance.items():
                    if not hasattr(perf, "_cumulative_capital_flow"):
                        perf._cumulative_capital_flow = 0.0
                    if not hasattr(perf, "_capital_flow_today"):
                        perf._capital_flow_today = 0.0
                    weight = self._strategies.get(sid)
                    if weight:
                        perf._cumulative_capital_flow += amount * weight.target_weight
                        perf._capital_flow_today += amount * weight.target_weight

            if len(self._capital_flows) > 1000:
                self._capital_flows = self._capital_flows[-500:]

            logger.info(
                "资本流动: type=%s amount=%.2f total_capital=%.2f",
                flow_type,
                amount,
                self._total_capital,
            )
            return flow

    def get_capital_flows(self, limit: int = 50) -> list[FofCapitalFlow]:
        with self._lock:
            return list(self._capital_flows[-limit:])

    # ── 再平衡 ────────────────────────────────────────────────────

    def check_rebalance(
        self,
        *,
        force: bool = False,
    ) -> RebalanceDecision:
        """检查是否需要再平衡并生成指令.

        再平衡触发条件（threshold 模式）：
        - 任一策略实际权重偏离目标权重超过 ``rebalance_threshold_pct``
        - 策略启用状态变更
        - ``force=True`` 强制执行
        """
        with self._lock:
            fof_nav = self.total_nav
            if fof_nav <= 0:
                return RebalanceDecision(
                    should_rebalance=False,
                    trigger_reason="FOF 净值为 0",
                    fof_nav=fof_nav,
                    timestamp=datetime.now(CN_TZ).isoformat(),
                )

            instructions: list[RebalanceInstruction] = []
            trigger_reason = ""
            max_deviation = 0.0

            for sid, alloc in self._strategies.items():
                perf = self._performance.get(sid)
                if perf is None:
                    continue

                current_weight = perf.nav / fof_nav if fof_nav > 0 else 0.0
                target_weight = alloc.target_weight if alloc.enabled else 0.0
                deviation = abs(current_weight - target_weight)

                max_deviation = max(max_deviation, deviation)

                if deviation > self._rebalance_threshold or (
                    not alloc.enabled and current_weight > 0.001
                ):
                    action = ""
                    amount = 0.0
                    if alloc.enabled:
                        if current_weight < target_weight:
                            action = "ADD_CAPITAL"
                            amount = (target_weight - current_weight) * fof_nav
                        elif current_weight > target_weight:
                            action = "REDUCE_CAPITAL"
                            amount = (current_weight - target_weight) * fof_nav
                    else:
                        action = "WITHDRAW_ALL"
                        amount = perf.nav

                    if action:
                        instructions.append(
                            RebalanceInstruction(
                                strategy_id=sid,
                                action=action,
                                current_weight=round(current_weight, 4),
                                target_weight=round(target_weight, 4),
                                amount=round(amount, 2),
                                note=f"偏离 {deviation:.2%}",
                            )
                        )

            should_rebalance = bool(instructions)
            deviations: dict[str, float] = {}
            weights: dict[str, float] = {}
            target_weights: dict[str, float] = {}
            for sid, alloc in self._strategies.items():
                perf = self._performance.get(sid)
                if perf is None:
                    continue
                current_weight = perf.nav / fof_nav if fof_nav > 0 else 0.0
                target_weight = alloc.target_weight if alloc.enabled else 0.0
                deviations[sid] = abs(current_weight - target_weight)
                weights[sid] = current_weight
                target_weights[sid] = target_weight

        if force:
            should_rebalance = True
            trigger_reason = "手动强制"
            if not instructions:
                for sid, deviation in deviations.items():
                    cw = weights.get(sid, 0)
                    tw = target_weights.get(sid, cw)
                    action = ""
                    amount = 0.0
                    if cw > tw:
                        action = "REDUCE_CAPITAL"
                        amount = (cw - tw) * fof_nav
                    elif cw < tw:
                        action = "ADD_CAPITAL"
                        amount = (tw - cw) * fof_nav
                    if action:
                        instructions.append(
                            RebalanceInstruction(
                                strategy_id=sid,
                                action=action,
                                current_weight=round(cw, 4),
                                target_weight=round(tw, 4),
                                amount=round(amount, 2),
                                note=f"偏离 {deviation:.2%}",
                            )
                        )
        elif self._rebalance_mode == "calendar":
            trigger_reason = "定时再平衡"
        elif instructions:
            trigger_reason = f"阈值触发（最大偏离 {max_deviation:.2%}）"
        else:
            trigger_reason = "无需再平衡"

        decision = RebalanceDecision(
            should_rebalance=should_rebalance,
            trigger_reason=trigger_reason,
            fof_nav=round(fof_nav, 2),
            instructions=instructions,
            timestamp=datetime.now(CN_TZ).isoformat(),
        )

        logger.info(
            "再平衡检查: should=%s reason=%s nav=%.2f instructions=%d",
            should_rebalance,
            trigger_reason,
            fof_nav,
            len(instructions),
        )
        return decision

    def execute_rebalance(self, decision: RebalanceDecision) -> bool:
        """执行再平衡决策.

        更新各策略的资金分配，重置净值基准.
        """
        if not decision.should_rebalance:
            return False

        with self._lock:
            for instr in decision.instructions:
                alloc = self._strategies.get(instr.strategy_id)
                perf = self._performance.get(instr.strategy_id)
                if alloc is None or perf is None:
                    continue

                if instr.action == "ADD_CAPITAL":
                    perf.nav += instr.amount
                    logger.info(
                        "再平衡执行: %s +%.2f nav=%.2f",
                        instr.strategy_id,
                        instr.amount,
                        perf.nav,
                    )
                elif instr.action in ("REDUCE_CAPITAL", "WITHDRAW_ALL"):
                    perf.nav -= min(instr.amount, perf.nav)
                    logger.info(
                        "再平衡执行: %s -%.2f nav=%.2f",
                        instr.strategy_id,
                        instr.amount,
                        perf.nav,
                    )

                perf.peak_nav = max(perf.peak_nav, perf.nav)

            self._maybe_publish()
            return True

    # ── 风险预算 ──────────────────────────────────────────────────

    def check_risk_limits(self) -> dict[str, Any]:
        """检查所有策略的风险限额状态."""
        with self._lock:
            violations: list[dict[str, Any]] = []
            warnings: list[dict[str, Any]] = []

            for sid, alloc in self._strategies.items():
                perf = self._performance.get(sid)
                if perf is None or not alloc.enabled:
                    continue

                checks: dict[str, Any] = {"strategy_id": sid, "name": alloc.name}

                if alloc.max_daily_loss > 0 and perf.daily_pnl < -alloc.max_daily_loss:
                    violations.append(
                        {
                            **checks,
                            "rule": "max_daily_loss",
                            "limit": alloc.max_daily_loss,
                            "actual": perf.daily_pnl,
                        }
                    )

                if alloc.max_drawdown_pct > 0 and perf.max_drawdown > alloc.max_drawdown_pct:
                    violations.append(
                        {
                            **checks,
                            "rule": "max_drawdown",
                            "limit": f"{alloc.max_drawdown_pct:.2%}",
                            "actual": f"{perf.max_drawdown:.4f}",
                        }
                    )

                drawdown_warn = alloc.max_drawdown_pct * 0.8
                if (
                    alloc.max_drawdown_pct > 0
                    and drawdown_warn <= perf.max_drawdown < alloc.max_drawdown_pct
                ):
                    warnings.append(
                        {
                            **checks,
                            "rule": "max_drawdown_warning",
                            "limit": f"{alloc.max_drawdown_pct:.2%}",
                            "actual": f"{perf.max_drawdown:.4f}",
                        }
                    )

            return {
                "fof_id": self._fof_id,
                "timestamp": datetime.now(CN_TZ).isoformat(),
                "violations": violations,
                "warnings": warnings,
                "total_violations": len(violations),
                "total_warnings": len(warnings),
                "is_safe": len(violations) == 0,
            }

    def get_risk_budget_usage(self) -> dict[str, float]:
        """获取各策略的风险预算使用率."""
        with self._lock:
            usage: dict[str, float] = {}
            for sid, alloc in self._strategies.items():
                perf = self._performance.get(sid)
                if perf is None or not alloc.enabled:
                    continue
                if alloc.max_drawdown_pct > 0:
                    usage[sid] = min(1.0, perf.max_drawdown / alloc.max_drawdown_pct)
                else:
                    usage[sid] = 0.0
            return usage

    # ── 权重优化 ──────────────────────────────────────────────────

    def optimize_weights(
        self,
        method: str = "max_sharpe",
        *,
        lookback_days: int = 60,
        target_return: float | None = None,
        target_volatility: float | None = None,
        custom_constraints: list[dict[str, Any]] | None = None,
    ) -> OptimizationResult:
        """基于历史数据自动计算最优策略权重.

        从 FOF 日频快照中提取各策略的日收益率序列，计算预期收益
        和协方差矩阵，然后调用 ``PortfolioOptimizer`` 求解最优权重.

        Parameters
        ----------
        method : str
            优化方法：``"max_sharpe"`` / ``"min_variance"`` /
            ``"risk_parity"`` / ``"mean_variance"`` / ``"custom"``.
        lookback_days : int
            回溯天数，用于计算协方差矩阵.默认 60 个交易日.
        target_return : float | None
            目标收益率（仅 ``mean_variance`` 模式使用）.
        target_volatility : float | None
            目标波动率（仅 ``mean_variance`` 模式使用）.
        custom_constraints : list[dict] | None
            自定义约束列表（仅 ``"custom"`` 模式使用）.

        Returns
        -------
        OptimizationResult
        """
        with self._lock:
            enabled = {sid: a for sid, a in self._strategies.items() if a.enabled}
            if len(enabled) < 2:
                return OptimizationResult(
                    success=False,
                    method=method,
                    error="至少需要 2 个启用的策略才能进行组合优化",
                )

            returns_matrix, instruments = self._extract_strategy_returns(
                lookback_days=lookback_days
            )

            if returns_matrix is None or len(instruments) < 2:
                return OptimizationResult(
                    success=False,
                    method=method,
                    error="历史数据不足，无法计算协方差矩阵",
                )

            expected_returns_dict: dict[str, float] = {}
            for sid in instruments:
                perf = self._performance.get(sid)
                expected_returns_dict[sid] = perf.annualized_return if perf is not None else 0.0

            cov_matrix = np.cov(returns_matrix, rowvar=False)
            cov_matrix = np.nan_to_num(cov_matrix, nan=0.0, posinf=0.0, neginf=0.0)

            weight_bounds = self._build_weight_bounds(instruments)

            if method == "min_variance":
                result = self._optimizer.min_variance(
                    cov_matrix=cov_matrix,
                    instruments=instruments,
                    weight_bounds=weight_bounds,
                )
            elif method == "risk_parity":
                result = self._optimizer.risk_parity(
                    cov_matrix=cov_matrix,
                    instruments=instruments,
                )
            elif method == "mean_variance":
                result = self._optimizer.mean_variance(
                    expected_returns_dict=expected_returns_dict,
                    cov_matrix=cov_matrix,
                    target_return=target_return,
                    target_volatility=target_volatility,
                    weight_bounds=weight_bounds,
                )
            elif method == "custom":
                merged_constraints = self._build_per_asset_constraints(instruments)
                if custom_constraints:
                    merged_constraints.extend(custom_constraints)
                result = self._optimizer.custom_optimize(
                    objective="min_variance",
                    cov_matrix=cov_matrix,
                    instruments=instruments,
                    expected_returns_dict=expected_returns_dict,
                    constraints=merged_constraints,
                )
            else:
                result = self._optimizer.max_sharpe(
                    expected_returns_dict=expected_returns_dict,
                    cov_matrix=cov_matrix,
                    weight_bounds=weight_bounds,
                )

            if result.success:
                logger.info(
                    "权重优化完成: method=%s strategies=%d ret=%.4f vol=%.4f sharpe=%.4f",
                    method,
                    len(result.weights),
                    result.expected_return,
                    result.expected_volatility,
                    result.sharpe_ratio,
                )
            else:
                logger.warning("权重优化失败: method=%s error=%s", method, result.error)

            return result

    def apply_optimized_weights(self, result: OptimizationResult) -> bool:
        """将优化结果应用到各策略的目标权重.

        调用后，再平衡检查将基于新的目标权重执行.

        Parameters
        ----------
        result : OptimizationResult
            ``optimize_weights()`` 返回的优化结果.

        Returns
        -------
        bool
            是否成功应用.
        """
        if not result.success:
            logger.warning("优化结果无效，无法应用")
            return False

        with self._lock:
            for sid, alloc in self._strategies.items():
                if sid in result.weights:
                    alloc.target_weight = round(result.weights[sid], 6)
                elif alloc.enabled:
                    alloc.target_weight = 0.0

            self._validate_weights()
            logger.info(
                "优化权重已应用: strategies=%d",
                len(result.weights),
            )
            return True

    def _extract_strategy_returns(
        self, lookback_days: int = 60
    ) -> tuple[np.ndarray | None, list[str]]:
        """从历史日频快照中提取各策略的日收益率矩阵.

        Returns
        -------
        tuple
            ``(returns_matrix, instruments)``，
            ``returns_matrix`` 形状为 ``(T, N)``，
            T 为交易日数，N 为策略数.
        """
        enabled_ids = [sid for sid, a in self._strategies.items() if a.enabled]
        if not enabled_ids:
            return None, []

        usable = self._daily_snapshots[-lookback_days:]
        if len(usable) < 2:
            return None, enabled_ids

        instruments = [
            sid for sid in enabled_ids if all(snap.strategy_navs.get(sid, 0) > 0 for snap in usable)
        ]
        if len(instruments) < 2:
            return None, instruments

        T = len(usable) - 1
        N = len(instruments)
        returns = np.zeros((T, N))

        for t in range(T):
            prev = usable[t]
            curr = usable[t + 1]
            for j, sid in enumerate(instruments):
                prev_nav = prev.strategy_navs.get(sid, 0)
                curr_nav = curr.strategy_navs.get(sid, 0)
                if prev_nav > 0:
                    returns[t, j] = (curr_nav - prev_nav) / prev_nav

        return returns, instruments

    def _build_weight_bounds(self, instruments: list[str]) -> tuple[float, float]:
        """从策略配置构建统一的权重上下界."""
        lower = 0.0
        upper = 1.0
        for sid in instruments:
            alloc = self._strategies.get(sid)
            if alloc:
                lower = max(lower, alloc.min_weight)
                upper = min(upper, alloc.max_weight)
        return (max(0.0, lower), min(1.0, upper))

    def _build_per_asset_constraints(self, instruments: list[str]) -> list[dict[str, Any]]:
        """从策略配置生成自定义约束（用于 custom_optimize 模式）.

        注意：当前 custom_optimize 的 weight_bound 作用于全体权重，
        因此只取最严格的 public bounds；per-asset 精确约束留待后续增强.
        """
        lower, upper = self._build_weight_bounds(instruments)
        return [
            {
                "type": "weight_bound",
                "params": {"lower": lower, "upper": upper},
            }
        ]

    # ── 日频快照 ──────────────────────────────────────────────────

    def take_snapshot(self) -> FofDailySnapshot:
        """创建当日 FOF 快照."""
        with self._lock:
            fof_nav = self.total_nav
            daily_pnl = sum(p.daily_pnl for p in self._performance.values())
            cumulative_pnl = sum(p.cumulative_pnl for p in self._performance.values())

            prev_nav = fof_nav - daily_pnl
            daily_return = daily_pnl / prev_nav if prev_nav > 0 else 0.0
            cum_return = (
                (fof_nav / self._initial_capital - 1.0) if self._initial_capital > 0 else 0.0
            )

            strategy_navs = {sid: p.nav for sid, p in self._performance.items()}
            strategy_weights = (
                {sid: p.nav / fof_nav for sid, p in self._performance.items()}
                if fof_nav > 0
                else {}
            )
            strategy_pnls = {sid: p.daily_pnl for sid, p in self._performance.items()}

            ann_return, ann_vol, sharpe, max_dd, calmar = self._calc_fof_aggregate()

            snap = FofDailySnapshot(
                fof_id=self._fof_id,
                date=datetime.now(CN_TZ).strftime("%Y-%m-%d"),
                total_nav=round(fof_nav, 2),
                total_capital=round(self._total_capital, 2),
                daily_pnl=round(daily_pnl, 2),
                cumulative_pnl=round(cumulative_pnl, 2),
                daily_return=round(daily_return, 6),
                cumulative_return=round(cum_return, 6),
                annualized_return=round(ann_return, 6),
                annualized_volatility=round(ann_vol, 6),
                sharpe_ratio=round(sharpe, 4),
                max_drawdown=round(max_dd, 6),
                calmar_ratio=round(calmar, 4),
                strategy_navs=strategy_navs,
                strategy_weights=strategy_weights,
                strategy_daily_pnls=strategy_pnls,
            )

            self._daily_snapshots.append(snap)
            if len(self._daily_snapshots) > 252:
                self._daily_snapshots = self._daily_snapshots[-252:]
            # P2-20260522-07: 不被裁剪的交易日计数器, 用作年化分母 (见
            # _calc_fof_aggregate / _calc_fof_sortino).
            self._total_trading_days += 1

            self._persist_snapshot(snap)
            self._maybe_publish()
            return snap

    def get_snapshots(self, limit: int = 60) -> list[FofDailySnapshot]:
        with self._lock:
            return list(self._daily_snapshots[-limit:])

    # ── 聚合报表 ──────────────────────────────────────────────────

    def generate_report(self) -> FofReport:
        """生成 FOF 聚合报表."""
        with self._lock:
            fof_nav = self.total_nav
            cum_return = (
                (fof_nav / self._initial_capital - 1.0) if self._initial_capital > 0 else 0.0
            )
            ann_return, ann_vol, sharpe, max_dd, calmar = self._calc_fof_aggregate()

            active = [a for a in self._strategies.values() if a.enabled]
            strategy_details: list[dict[str, Any]] = []
            for sid, alloc in self._strategies.items():
                perf = self._performance.get(sid)
                if perf is None:
                    continue
                actual_weight = perf.nav / fof_nav if fof_nav > 0 else 0.0
                strategy_details.append(
                    {
                        "strategy_id": sid,
                        "name": alloc.name,
                        "enabled": alloc.enabled,
                        "target_weight": round(alloc.target_weight, 4),
                        "actual_weight": round(actual_weight, 4),
                        "nav": round(perf.nav, 2),
                        "daily_pnl": round(perf.daily_pnl, 2),
                        "cumulative_pnl": round(perf.cumulative_pnl, 2),
                        "cumulative_return": round(perf.cumulative_return, 6),
                        "daily_return": round(perf.daily_return, 6),
                        "annualized_return": round(perf.annualized_return, 6),
                        "sharpe_ratio": round(perf.sharpe_ratio, 4),
                        "max_drawdown": round(perf.max_drawdown, 6),
                        "calmar_ratio": round(perf.calmar_ratio, 4),
                        "sortino_ratio": round(perf.sortino_ratio, 4),
                        "win_rate": round(perf.win_rate, 4),
                        "profit_factor": round(perf.profit_factor, 4),
                        "high_watermark": round(perf.high_watermark, 2),
                        "trading_days": perf.trading_days,
                        "benchmark": alloc.benchmark,
                    }
                )

            risk_usage = self.get_risk_budget_usage()
            conc = self._calc_concentration(fof_nav)

            return FofReport(
                fof_id=self._fof_id,
                report_date=datetime.now(CN_TZ).strftime("%Y-%m-%d %H:%M:%S"),
                inception_date=self._inception_date,
                total_capital=round(self._total_capital, 2),
                total_nav=round(fof_nav, 2),
                cumulative_return=round(cum_return, 6),
                annualized_return=round(ann_return, 6),
                annualized_volatility=round(ann_vol, 6),
                sharpe_ratio=round(sharpe, 4),
                max_drawdown=round(max_dd, 6),
                calmar_ratio=round(calmar, 4),
                sortino_ratio=self._calc_fof_sortino(),
                strategy_count=len(self._strategies),
                active_strategies=len(active),
                strategies=strategy_details,
                capital_flows=[
                    {
                        "flow_id": f.flow_id,
                        "type": f.flow_type,
                        "amount": f.amount,
                        "timestamp": f.timestamp,
                        "note": f.note,
                    }
                    for f in self._capital_flows[-20:]
                ],
                risk_budget_usage=risk_usage,
                concentration=conc,
            )

    def to_dict(self) -> dict[str, Any]:
        report = self.generate_report()
        return {
            "fof_id": report.fof_id,
            "report_date": report.report_date,
            "inception_date": report.inception_date,
            "total_capital": report.total_capital,
            "total_nav": report.total_nav,
            "cumulative_return": report.cumulative_return,
            "annualized_return": report.annualized_return,
            "annualized_volatility": report.annualized_volatility,
            "sharpe_ratio": report.sharpe_ratio,
            "max_drawdown": report.max_drawdown,
            "calmar_ratio": report.calmar_ratio,
            "sortino_ratio": report.sortino_ratio,
            "strategy_count": report.strategy_count,
            "active_strategies": report.active_strategies,
            "strategies": report.strategies,
            "capital_flows": report.capital_flows,
            "risk_budget_usage": report.risk_budget_usage,
            "concentration": report.concentration,
        }

    # ── 内部方法 ──────────────────────────────────────────────────

    def _validate_weights(self) -> None:
        total = sum(a.target_weight for a in self._strategies.values() if a.enabled)
        if total > 0 and abs(total - 1.0) > 0.01:
            logger.warning(
                "目标权重合计 %.4f 偏离 1.0（偏差 %.2f%%），请检查配置",
                total,
                abs(total - 1.0) * 100,
            )

    def _recalc_derived_metrics(self, perf: StrategyPerformance) -> None:
        if perf.trading_days < 2:
            return

        days = perf.trading_days
        cum_return = perf.cumulative_return

        perf.annualized_return = (
            (1.0 + cum_return) ** (252.0 / days) - 1.0
            if days > 0 and cum_return > -1.0
            else cum_return
        )

        if perf.max_drawdown > 0:
            perf.calmar_ratio = perf.annualized_return / perf.max_drawdown
            perf.mar_ratio = cum_return / perf.max_drawdown if days > 0 else 0.0

    def _calc_drawdown(self, perf: StrategyPerformance) -> float:
        if perf.peak_nav <= 0:
            return 0.0
        dd = (perf.peak_nav - perf.nav) / perf.peak_nav
        return max(perf.max_drawdown, dd)

    def _calc_fof_aggregate(self) -> tuple[float, float, float, float, float]:
        """计算 FOF 聚合指标：(ann_return, ann_vol, sharpe, max_dd, calmar)."""
        if not self._daily_snapshots:
            return 0.0, 0.0, 0.0, 0.0, 0.0

        fof_nav = self.total_nav
        cum_return = (fof_nav / self._initial_capital - 1.0) if self._initial_capital > 0 else 0.0
        # P2-20260522-07 FIX: 用 _total_trading_days (不裁剪) 而非
        # len(self._daily_snapshots) (封顶 252) 作年化分母. 旧实现运行 >252 天后
        # days 恒为 252, ann_return 退化为 cum_return (年化失效, 把多年累计当年化).
        # _total_trading_days 在每次 take_snapshot 中 +=1 (与 per-strategy
        # perf.trading_days 同样不封顶), 始终等于 cum_return 实际对应的真实天数.
        days = max(self._total_trading_days, len(self._daily_snapshots))

        ann_return = (
            (1.0 + cum_return) ** (252.0 / days) - 1.0
            if days > 0 and cum_return > -1.0
            else cum_return
        )

        returns = [s.daily_return for s in self._daily_snapshots]
        if len(returns) >= 5:
            from my_trader_pkg.common.portfolio_stats import calc_annualized_volatility

            ann_vol = calc_annualized_volatility(returns)
            sharpe = (ann_return - self._risk_free_rate) / ann_vol if ann_vol > 0 else 0.0
        else:
            ann_vol = 0.0
            sharpe = 0.0

        # 回撤按净值水平委托 max_drawdown_from_navs (全正走 NT; 穿零走水平回撤).
        # 年化收益公式保留 (_total_trading_days 不封顶, P2-20260522-07).
        from my_trader_pkg.common.portfolio_stats import max_drawdown_from_navs

        navs = [s.total_nav for s in self._daily_snapshots]
        max_dd = max_drawdown_from_navs(navs) if len(navs) >= 2 else 0.0

        calmar = ann_return / max_dd if max_dd > 0 else 0.0
        return ann_return, ann_vol, sharpe, max_dd, calmar

    def _calc_fof_sortino(self) -> float:
        # N-07: 保留 FOF 自研公式 (下行方差 / len(returns), 非 NT Sortino 默认口径),
        # 避免静默改排名. 见 SPEC P1-A.
        snaps = self._daily_snapshots
        if len(snaps) < 5:
            return 0.0
        fof_nav = self.total_nav
        cum_return = (fof_nav / self._initial_capital - 1.0) if self._initial_capital > 0 else 0.0
        # P2-20260522-07 FIX: 同 _calc_fof_aggregate, 用 _total_trading_days 而非
        # 封顶 252 的 len(snaps) 作年化分母.
        days = max(self._total_trading_days, len(snaps), 1)
        ann_return = (1.0 + cum_return) ** (252.0 / days) - 1.0 if cum_return > -1.0 else cum_return
        returns = [s.daily_return for s in snaps]
        neg_returns = [r for r in returns if r < 0]
        if not neg_returns:
            return float("inf") if ann_return > 0 else 0.0
        downside_var = sum(r**2 for r in neg_returns) / len(returns)
        downside_std = math.sqrt(downside_var * 252)
        return (ann_return - self._risk_free_rate) / downside_std if downside_std > 0 else 0.0

    def _calc_concentration(self, fof_nav: float) -> dict[str, float]:
        conc: dict[str, float] = {}
        if fof_nav <= 0:
            return conc
        for sid, alloc in self._strategies.items():
            perf = self._performance.get(sid)
            if perf and alloc.enabled:
                conc[sid] = perf.nav / fof_nav
        return conc

    def _persist_snapshot(self, snap: FofDailySnapshot) -> None:
        try:
            from my_trader_pkg.engine.persistence import FofSnapshotRepo  # type: ignore[attr-defined]

            record = {
                "snapshot_at_ms": int(clock.wall_sec() * 1000),
                "fof_id": snap.fof_id,
                "trade_date": snap.date,
                "total_nav": snap.total_nav,
                "total_capital": snap.total_capital,
                "daily_pnl": snap.daily_pnl,
                "cumulative_pnl": snap.cumulative_pnl,
                "daily_return": snap.daily_return,
                "cumulative_return": snap.cumulative_return,
                "annualized_return": snap.annualized_return,
                "annualized_volatility": snap.annualized_volatility,
                "sharpe_ratio": snap.sharpe_ratio,
                "max_drawdown": snap.max_drawdown,
                "calmar_ratio": snap.calmar_ratio,
                "strategy_navs": snap.strategy_navs,
                "strategy_weights": snap.strategy_weights,
            }
            FofSnapshotRepo.upsert(record)
        except Exception as e:
            logger.debug(f"FOF 快照持久化失败: {e}")

    def _maybe_publish(self) -> None:
        if self._publish:
            try:
                self._publish(self.to_dict())
            except Exception as e:
                logger.warning(f"FOF publish 失败: {e}")

    def _reset_capital(self, new_capital: float) -> None:
        with self._lock:
            self._total_capital = new_capital
            self._initial_capital = new_capital
            for perf in self._performance.values():
                perf.nav = 0.0
                perf.high_watermark = 0.0
                perf.peak_nav = 0.0
                perf.cumulative_pnl = 0.0
                perf.cumulative_return = 0.0
                perf.max_drawdown = 0.0
                perf.trading_days = 0
            self._capital_flows.clear()
            self._daily_snapshots.clear()
            self._total_trading_days = 0
            logger.info("FOF 资本已重置: %.2f", new_capital)


# 延迟构造默认单例:模块顶层若直接 `manager = FofManager(...)`,
# 会在 `import fof_manager` 时立即触发 PortfolioOptimizer.__init__,
# 进而 import pypfopt → cvxpy → highspy(已知 1.14.0 在 Windows 上偶发
# native access violation,见 portfolio_optimizer.py 顶部注释)。
# 改为 PEP 562 module-level __getattr__,只在首次访问 `manager` 时构造。
_default_manager: FofManager | None = None

# PEP 562 动态属性：仅作静态类型声明，运行时不绑定，首次访问由 __getattr__ 懒构造。
manager: Any


def __getattr__(name: str) -> Any:
    """Module-level lazy attribute,目前只用于延迟构造 ``manager`` 默认单例。"""
    global _default_manager
    if name == "manager":
        if _default_manager is None:
            _default_manager = FofManager(fof_id="default")
        return _default_manager
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "FofCapitalFlow",
    "FofDailySnapshot",
    "FofManager",
    "FofReport",
    "RebalanceDecision",
    "RebalanceInstruction",
    "StrategyAllocation",
    "StrategyPerformance",
    "manager",  # 由 module-level __getattr__ 提供(PEP 562)
]
