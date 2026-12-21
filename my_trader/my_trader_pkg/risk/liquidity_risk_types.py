"""流动性风险监视器 —— 类型/结果/内部状态定义 (2026-09-13 自 ``liquidity_risk_monitor`` 拆出).

拆出动机 = **质量棘轮 ``python_large_files`` 零豁免**: 宿主拆分前正好 1000 行, 而棘轮
ceiling 当时已顶线 (73 = 73, 零余量) —— 宿主任何 +1 行都会让 master 当场 FAIL。本模块
只搬**数据/结果/状态容器**(无业务逻辑、无 IO), 口径与语义一字不改。

公共 API 不迁移: 宿主 ``liquidity_risk_monitor`` 对本模块做**兼容再导出**, 既有
``from my_trader_pkg.risk.liquidity_risk_monitor import LiquidityRiskMetrics`` 等导入路径
全部续用 (同一类对象, 非双实现; F401 已全局豁免, 与 ``ms.catalyst`` 再导出同口径)。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.guard_result import GuardResult


@dataclass
class LiquidityRiskMetrics:
    """单标的流动性指标."""

    instrument_id: str = ""
    amihud_ratio: float = 0.0
    avg_daily_volume: float = 0.0
    avg_daily_turnover: float = 0.0
    spread_bps: float = 0.0
    bid_ask_spread: float = 0.0
    mid_price: float = 0.0
    last_volume: float = 0.0
    sample_count: int = 0
    updated_at: str = ""


@dataclass
class LiquidityCheckResult:
    """流动性检查结果."""

    allowed: bool = True
    violations: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    metrics: LiquidityRiskMetrics | None = None
    estimated_impact_bps: float = 0.0

    def to_guard_result(self, guard_name: str = "LiquidityRisk") -> GuardResult:
        if self.allowed:
            return GuardResult.allow(
                guard_name=guard_name,
                details={
                    "estimated_impact_bps": self.estimated_impact_bps,
                    "metrics": self.metrics,
                },
            )
        reason = "; ".join(self.violations) if self.violations else "流动性风险超标"
        return GuardResult.deny(
            reason,
            guard_name=guard_name,
            details={
                "violations": self.violations,
                "warnings": self.warnings,
                "estimated_impact_bps": self.estimated_impact_bps,
            },
        )


@dataclass
class LiquidationStressResult:
    """平仓压力测试结果."""

    instrument_id: str = ""
    position_value: float = 0.0
    days_to_liquidate: int = 0
    estimated_impact_bps: float = 0.0
    estimated_cost: float = 0.0
    feasible: bool = True


@dataclass
class LiquiditySnapshot:
    """流动性风险快照."""

    snapshot_at: str = ""
    total_instruments: int = 0
    low_liquidity_count: int = 0
    high_spread_count: int = 0
    lcr: float = 0.0
    details: dict[str, dict[str, Any]] = field(default_factory=dict)


class _InstrumentLiquidityState:
    """单标的流动性内部状态."""

    __slots__ = (
        "ask_prices",
        "bid_prices",
        "daily_turnovers",
        "daily_volumes",
        "day_key",
        "day_turnover",
        "day_volume",
        "free_float",
        "instrument_id",
        "last_price",
        "last_update_ts",
        "last_volume",
        "mid_prices",
        "returns",
        "spreads",
        "turnovers",
        "volumes",
    )

    def __init__(self, instrument_id: str, window: int = 20) -> None:
        self.instrument_id = instrument_id
        self.returns: deque[float] = deque(maxlen=window)
        self.volumes: deque[float] = deque(maxlen=window)
        self.turnovers: deque[float] = deque(maxlen=window)
        self.spreads: deque[float] = deque(maxlen=window)
        self.mid_prices: deque[float] = deque(maxlen=window)
        self.bid_prices: deque[float] = deque(maxlen=5)
        self.ask_prices: deque[float] = deque(maxlen=5)
        self.last_price: float = 0.0
        self.last_volume: float = 0.0
        self.free_float: float = 0.0
        # G2 语义修复: 交易日桶 —— 增量按日累加, 完整日进 daily_* 取真日均。
        self.day_key: str | None = None
        self.day_volume: float = 0.0
        self.day_turnover: float = 0.0
        self.daily_volumes: deque[float] = deque(maxlen=window)
        self.daily_turnovers: deque[float] = deque(maxlen=window)
        # 最近真实喂数时刻(墙钟秒): updated_at/陈旧闸唯一事实源。
        self.last_update_ts: float = 0.0

    def rollover_day(self, today_key: str) -> None:
        # 日切: 归档已完结交易日桶并重置当日累计。
        if self.day_key is None:
            self.day_key = today_key
            return
        if self.day_key != today_key:
            if self.day_volume > 0:
                self.daily_volumes.append(self.day_volume)
                self.daily_turnovers.append(self.day_turnover)
            self.day_key = today_key
            self.day_volume = 0.0
            self.day_turnover = 0.0


__all__ = [
    "LiquidationStressResult",
    "LiquidityCheckResult",
    "LiquidityRiskMetrics",
    "LiquiditySnapshot",
    "_InstrumentLiquidityState",
]
