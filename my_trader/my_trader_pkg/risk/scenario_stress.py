"""情景压力测试模块

对投资组合应用极端市场情景，模拟不同 stress 下的 P&L 损失，
补齐 risk_analytics 的"概率分布尾部估计"之外的"具体情景重放"维度.

支持的情景类型
----------------
- **历史情景重放** (Historical Scenarios): 复用 A 股历史极端日的 shock 模板
  （2008 金融危机 / 2015 股灾 / 2016 熔断 / 2020 春节疫情 / 2024 微盘股危机）
- **假设性情景** (Hypothetical Scenarios): 参数化 shock —— 指数下跌、
  波动率倍数、相关系数齐升、流动性折价
- **自定义情景** (Custom Scenarios): 用户传入 instrument_id -> shock_pct 映射

shock 传导优先级（从高到低）
----------------------------
1. ``MarketShock.instrument_shocks[instrument_id]`` —— 个股级 override
2. ``MarketShock.sector_shocks[sector]`` —— 行业级（需要 metadata）
3. ``MarketShock.index_shock_pct * beta`` —— 指数级（需要 metadata.beta；缺失默认 1.0）
4. 流动性折价：根据 ``liquidity_spread_multiplier`` 叠加（双向损失）

设计原则
--------
- **复用 risk_analytics.PortfolioPosition** 数据结构，避免双重维护
- **stdlib only**：本模块的所有计算都是标量运算，不引入 numpy
- **纯函数 + dataclass**：无副作用，输出可序列化（asdict → JSON）
- **不修改输入**：所有 shock 应用都返回新对象，原 ``positions`` 不变
- **保守化**：shock 数值默认偏保守（不允许跌至 -100% 以下）
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum

from .risk_analytics import PortfolioPosition

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 枚举与基础数据结构
# ---------------------------------------------------------------------------


class ScenarioType(str, Enum):
    HISTORICAL = "historical"
    HYPOTHETICAL = "hypothetical"
    CUSTOM = "custom"


@dataclass
class MarketShock:
    """市场冲击参数.

    一个 shock 对应一个完整的市场情景.所有字段默认值都是"无冲击"，
    便于按需组合（只填写想要的维度）.
    """

    name: str = ""
    description: str = ""
    scenario_type: ScenarioType = ScenarioType.HYPOTHETICAL

    # 大盘 shock：指数变动比例，如 -0.10 表示指数 -10%
    index_shock_pct: float = 0.0

    # 波动率倍数：用于二阶 VaR 重估（本模块不直接用，但保留用于下游 mark-to-VaR）
    volatility_multiplier: float = 1.0

    # 相关系数齐升幅度（0~1，加到原相关系数上）—— 拥挤交易场景
    correlation_uplift: float = 0.0

    # 买卖价差倍数 —— 用于流动性折价的 mark-to-market 估算
    liquidity_spread_multiplier: float = 1.0

    # 行业级 shock：sector -> shock_pct
    sector_shocks: dict[str, float] = field(default_factory=dict)

    # 个股级 shock：instrument_id -> shock_pct (最高优先级)
    instrument_shocks: dict[str, float] = field(default_factory=dict)


@dataclass
class InstrumentMetadata:
    """个股元数据，用于 shock 传导.

    若调用方未提供 metadata，所有持仓按 beta=1.0、无行业归属处理.
    """

    instrument_id: str
    beta: float = 1.0
    sector: str = ""
    is_small_cap: bool = False
    avg_spread_bps: float = 10.0  # 基准买卖价差（基点）


# ---------------------------------------------------------------------------
# 历史情景库
# ---------------------------------------------------------------------------
# shock 数值参考真实历史日的指数收益率；波动率/相关性/流动性参数为定性估计，
# 用作"压测下限"参考.如需精确复现，调用方应传入自定义 instrument_shocks.
# ---------------------------------------------------------------------------


HISTORICAL_SCENARIOS: dict[str, MarketShock] = {
    "global_financial_crisis_2008_10_27": MarketShock(
        name="global_financial_crisis_2008_10_27",
        description="2008-10-27 全球金融危机最低点：上证至 1664 点，单日 -6.3%",
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.063,
        volatility_multiplier=4.5,
        correlation_uplift=0.6,
        liquidity_spread_multiplier=3.5,
    ),
    "stock_crash_2015_06_15": MarketShock(
        name="stock_crash_2015_06_15",
        # 第八轮 C1b 校数: 史实（新华社 2015-06-15）= 上证 -2.00%（5062.99）、
        # 创业板指 -5.22%（3696.03）。旧值描述/数值/史实三重矛盾
        # （描述 -2.0%/-7% vs index -0.07 vs sector -0.10）全错, 已按史实修正。
        description="2015-06-15 股灾首日：上证 -2.00%，创业板指 -5.22%（杠杆资金踩踏）",
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.02,
        volatility_multiplier=3.0,
        correlation_uplift=0.3,
        liquidity_spread_multiplier=2.5,
        sector_shocks={"growth_enterprise": -0.0522},
    ),
    "circuit_breaker_2016_01_04": MarketShock(
        name="circuit_breaker_2016_01_04",
        description="2016-01-04 首次熔断：沪深 300 -7.0%，提前 1.5 小时收盘",
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.07,
        volatility_multiplier=4.0,
        correlation_uplift=0.4,
        liquidity_spread_multiplier=3.0,
    ),
    "circuit_breaker_2016_01_07": MarketShock(
        name="circuit_breaker_2016_01_07",
        description="2016-01-07 二次熔断：开盘 30 分钟即触发 -7%，全天交易仅 15 分钟",
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.07,
        volatility_multiplier=5.0,
        correlation_uplift=0.5,
        liquidity_spread_multiplier=4.0,
    ),
    "spring_festival_2020_02_03": MarketShock(
        name="spring_festival_2020_02_03",
        description="2020-02-03 春节后疫情开盘：沪深 -7.7%，3000+ 个股跌停",
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.077,
        volatility_multiplier=3.5,
        correlation_uplift=0.45,
        liquidity_spread_multiplier=2.5,
    ),
    "small_cap_crisis_2024_02_05": MarketShock(
        name="small_cap_crisis_2024_02_05",
        # 第八轮 C1b 一致性扫描: 旧描述「中证 2000 -8.5%」与史实 -9.49% 不符,
        # 且遗漏万得微盘 -13.7% 与沪深 300 当日 +0.65% 的分化事实; 指数/桶
        # 数值本身是**有意压测下限**（非史实复制, 测试钉 small_cap < -15%）,
        # 维持不动, 仅把描述与注释如实化。
        description=(
            "2024-02-05 微盘股流动性危机：万得微盘 -13.7%、中证 2000 -9.49%、"
            "沪深 300 +0.65%（DMA 去杠杆 + 雪球敲入连锁，大小盘极端分化）"
        ),
        scenario_type=ScenarioType.HISTORICAL,
        index_shock_pct=-0.05,  # 压测下限口径: 沪深 300 当日实为 +0.65%, 分化日大盘方向无压力代表性, 保守取 -5%
        volatility_multiplier=4.0,
        correlation_uplift=0.5,
        liquidity_spread_multiplier=5.0,
        sector_shocks={
            "small_cap": -0.20
        },  # 压测下限口径: 微盘桶按 ≥-20% 建模（史实万得微盘 -13.7%）
    ),
}


# ---------------------------------------------------------------------------
# 压测结果数据结构
# ---------------------------------------------------------------------------


@dataclass
class PositionStressResult:
    """单个持仓的压测结果.

    UC-AUDIT-07: ``pnl_pct``/``shock_applied_pct`` 为**小数 [0,1]**（如 0.05 表示
    5%），字段名 ``_pct`` 系历史命名；与回测链 ``*_pct``（0-100 百分数,
    ``_backtest_helpers.py`` win_rate_pct 先例）是**两套口径**，消费方勿混。
    """

    instrument_id: str
    market_value_before: float
    market_value_after: float
    pnl: float
    pnl_pct: float
    shock_applied_pct: float


@dataclass
class ScenarioResult:
    """单个情景的压测结果."""

    scenario_name: str
    scenario_description: str
    total_exposure_before: float
    total_exposure_after: float
    total_pnl: float
    total_pnl_pct: float  # 小数 [0,1] (UC-AUDIT-07, 同 PositionStressResult 口径)
    worst_position: PositionStressResult | None = None
    best_position: PositionStressResult | None = None
    position_results: list[PositionStressResult] = field(default_factory=list)
    breach_threshold: bool = False  # 总组合 P&L% 是否击穿用户阈值


@dataclass
class StressTestReport:
    """多情景汇总压测报告."""

    scenario_results: list[ScenarioResult] = field(default_factory=list)
    worst_scenario: ScenarioResult | None = None
    best_scenario: ScenarioResult | None = None
    avg_pnl_pct: float = 0.0
    breach_count: int = 0
    warnings: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# 核心引擎
# ---------------------------------------------------------------------------


class ScenarioStressTester:
    """情景压力测试引擎.

    无状态纯函数集合，实例仅用于命名空间组织.线程安全.
    """

    # 总组合 P&L% 低于此阈值视为"击穿"
    DEFAULT_BREACH_THRESHOLD = -0.10

    # 每倍 spread 增量带来的额外折价（保守估计：5bps / 倍）
    LIQUIDITY_DRAG_PER_MULTIPLIER = 0.0005

    # 个股最大可能下跌幅度（避免 shock 叠加导致 < -100%）
    MAX_DOWNSIDE = -0.99

    def apply_shock_to_position(
        self,
        position: PortfolioPosition,
        shock: MarketShock,
        metadata: InstrumentMetadata | None = None,
    ) -> PositionStressResult:
        """对单个持仓应用 shock，返回压测结果（不修改输入）."""
        instrument_id = position.instrument_id
        # 第八轮 G2 修复: 符号约定为非负持仓规模；负值会让空头 PnL 反转、
        # NaN/Inf 让总分母变 NaN 产生假灾情/假通过——入口 fail-loud 拒绝。
        # 零仓位 (quantity=0) 是合法业务场景, pnl 恒 0, 不拒。
        mv = position.market_value
        if mv is None or mv != mv or mv in (float("inf"), float("-inf")) or mv < 0:
            raise ValueError(
                f"market_value 必须为正有限数值 (符号约定: 恒正持仓规模), "
                f"收到 {instrument_id}: {mv!r}"
            )

        # 按优先级解析 shock_pct
        if instrument_id in shock.instrument_shocks:
            shock_pct = shock.instrument_shocks[instrument_id]
        elif metadata and metadata.sector and metadata.sector in shock.sector_shocks:
            shock_pct = shock.sector_shocks[metadata.sector]
        elif metadata and metadata.is_small_cap and "small_cap" in shock.sector_shocks:
            # 微盘股标记触发 small_cap 通用桶
            shock_pct = shock.sector_shocks["small_cap"]
        else:
            beta = metadata.beta if metadata else 1.0
            shock_pct = shock.index_shock_pct * beta

        # 流动性折价：spread 越宽、个股越不流动，折价越大；取负值代表单向损失
        # M-10 修复：原实现 `shock_pct - abs(liquidity_drag)` 后再 clamp 的写法
        # 表达不清晰；改为 liquidity_drag 自身为负（折价），先扣折价再 clamp.
        liquidity_drag = (
            -(shock.liquidity_spread_multiplier - 1.0) * self.LIQUIDITY_DRAG_PER_MULTIPLIER
        )
        if metadata:
            liquidity_drag *= max(1.0, metadata.avg_spread_bps / 10.0)

        # 流动性折价是单向损失（不论 shock 方向，平仓都吃亏）；先扣折价再 clamp
        total_shock = max(self.MAX_DOWNSIDE, shock_pct + liquidity_drag)

        # BUG-R1 修复：空头（SHORT/SELL_SHORT）反转 shock 方向 —— 市场跌时空头盈利。
        # 仅反转行情 shock 部分（shock_pct），流动性折价仍是单向损失不反转。
        is_short = position.side.upper() in ("SHORT", "SELL_SHORT")
        # INFO-02 修复 (2026-07-16): clamp 顺序边界说明 (不改逻辑).
        # 多头: total_shock = max(-0.99, shock_pct + drag) —— 仅 clamp 下行, 上行不封顶.
        # 空头: max(-0.99, -shock_pct + drag) —— 同样仅 clamp 下行 (即市场大涨致空头亏损
        # 上限 -99%), 而空头盈利侧 (-shock_pct 为大正数, 市场暴跌) 无上界 clamp.
        # 极端 combo 下: 若 shock_pct < -0.99 + |drag| (市场跌幅 >99%), 空头 effective_shock
        # 可 > +0.99 (盈利超 99%). 但 A 股个股单日涨跌停 ±10%/±20%/±30% (可转债),
        # shock_pct 不可能达 -0.99, 故 +99% 盈利分支实际不可达, 无需补上界 clamp.
        # 若未来支持无涨跌停市场 (如加密/外汇), 需在此补 max(..., MAX_UPSIDE) 双侧 clamp.
        effective_shock = (
            max(self.MAX_DOWNSIDE, -shock_pct + liquidity_drag) if is_short else total_shock
        )

        market_value_after = position.market_value * (1.0 + effective_shock)
        pnl = market_value_after - position.market_value

        return PositionStressResult(
            instrument_id=instrument_id,
            market_value_before=position.market_value,
            market_value_after=market_value_after,
            pnl=pnl,
            pnl_pct=effective_shock,
            shock_applied_pct=effective_shock,
        )

    def run_scenario(
        self,
        positions: list[PortfolioPosition],
        shock: MarketShock,
        metadata: dict[str, InstrumentMetadata] | None = None,
        breach_threshold: float | None = None,
    ) -> ScenarioResult:
        """对组合应用单个情景."""
        if not positions:
            return ScenarioResult(
                scenario_name=shock.name,
                scenario_description=shock.description,
                total_exposure_before=0.0,
                total_exposure_after=0.0,
                total_pnl=0.0,
                total_pnl_pct=0.0,
            )

        metadata = metadata or {}
        position_results: list[PositionStressResult] = []
        total_before = 0.0
        total_after = 0.0

        for pos in positions:
            md = metadata.get(pos.instrument_id)
            res = self.apply_shock_to_position(pos, shock, md)
            position_results.append(res)
            total_before += pos.market_value
            total_after += res.market_value_after

        total_pnl = total_after - total_before
        total_pnl_pct = total_pnl / total_before if total_before > 0 else 0.0

        # L-07 修复：worst/best 改用 pnl_pct（百分比）排序，避免被持仓规模
        # （market_value）干扰；原 r.pnl 是绝对金额，大仓位小额亏损会盖过小仓位大额亏损.
        worst = min(position_results, key=lambda r: r.pnl_pct) if position_results else None
        best = max(position_results, key=lambda r: r.pnl_pct) if position_results else None

        threshold = (
            breach_threshold if breach_threshold is not None else self.DEFAULT_BREACH_THRESHOLD
        )
        breach = total_pnl_pct < threshold

        return ScenarioResult(
            scenario_name=shock.name,
            scenario_description=shock.description,
            total_exposure_before=total_before,
            total_exposure_after=total_after,
            total_pnl=total_pnl,
            total_pnl_pct=total_pnl_pct,
            worst_position=worst,
            best_position=best,
            position_results=position_results,
            breach_threshold=breach,
        )

    def run_all_historical(
        self,
        positions: list[PortfolioPosition],
        metadata: dict[str, InstrumentMetadata] | None = None,
        breach_threshold: float | None = None,
    ) -> StressTestReport:
        """运行所有内置历史情景."""
        results = [
            self.run_scenario(positions, shock, metadata, breach_threshold)
            for shock in HISTORICAL_SCENARIOS.values()
        ]
        return self._build_report(results)

    def run_scenarios(
        self,
        positions: list[PortfolioPosition],
        shocks: list[MarketShock],
        metadata: dict[str, InstrumentMetadata] | None = None,
        breach_threshold: float | None = None,
    ) -> StressTestReport:
        """运行任意情景列表."""
        results = [
            self.run_scenario(positions, shock, metadata, breach_threshold) for shock in shocks
        ]
        return self._build_report(results)

    def _build_report(self, results: list[ScenarioResult]) -> StressTestReport:
        """从情景结果列表构建汇总报告."""
        if not results:
            return StressTestReport(warnings=["无情景可运行"])

        worst = min(results, key=lambda r: r.total_pnl_pct)
        best = max(results, key=lambda r: r.total_pnl_pct)
        avg_pct = sum(r.total_pnl_pct for r in results) / len(results)
        breach_count = sum(1 for r in results if r.breach_threshold)

        warnings: list[str] = []
        if breach_count > 0:
            warnings.append(f"共 {breach_count}/{len(results)} 个情景击穿损失阈值")
        if worst.total_pnl_pct < -0.20:
            warnings.append(
                f"最坏情景 {worst.scenario_name} 损失 {worst.total_pnl_pct:.1%}，超过 -20%"
            )

        return StressTestReport(
            scenario_results=results,
            worst_scenario=worst,
            best_scenario=best,
            avg_pnl_pct=avg_pct,
            breach_count=breach_count,
            warnings=warnings,
        )


# ---------------------------------------------------------------------------
# 模块级便捷函数
# ---------------------------------------------------------------------------


_tester = ScenarioStressTester()


def run_scenario(
    positions: list[PortfolioPosition],
    shock: MarketShock,
    metadata: dict[str, InstrumentMetadata] | None = None,
    breach_threshold: float | None = None,
) -> ScenarioResult:
    """便捷函数：运行单个情景."""
    return _tester.run_scenario(positions, shock, metadata, breach_threshold)


def run_all_historical(
    positions: list[PortfolioPosition],
    metadata: dict[str, InstrumentMetadata] | None = None,
    breach_threshold: float | None = None,
) -> StressTestReport:
    """便捷函数：运行所有内置历史情景."""
    return _tester.run_all_historical(positions, metadata, breach_threshold)


def make_hypothetical_shock(
    name: str,
    *,
    index_shock_pct: float = 0.0,
    volatility_multiplier: float = 1.0,
    correlation_uplift: float = 0.0,
    liquidity_spread_multiplier: float = 1.0,
    sector_shocks: dict[str, float] | None = None,
    instrument_shocks: dict[str, float] | None = None,
    description: str = "",
) -> MarketShock:
    """便捷函数：构造假设性情景."""
    return MarketShock(
        name=name,
        description=description or f"假设性情景：指数 {index_shock_pct:+.1%}",
        scenario_type=ScenarioType.HYPOTHETICAL,
        index_shock_pct=index_shock_pct,
        volatility_multiplier=volatility_multiplier,
        correlation_uplift=correlation_uplift,
        liquidity_spread_multiplier=liquidity_spread_multiplier,
        sector_shocks=sector_shocks or {},
        instrument_shocks=instrument_shocks or {},
    )


__all__ = [
    "HISTORICAL_SCENARIOS",
    "InstrumentMetadata",
    "MarketShock",
    "PositionStressResult",
    "ScenarioResult",
    "ScenarioStressTester",
    "ScenarioType",
    "StressTestReport",
    "make_hypothetical_shock",
    "run_all_historical",
    "run_scenario",
]
