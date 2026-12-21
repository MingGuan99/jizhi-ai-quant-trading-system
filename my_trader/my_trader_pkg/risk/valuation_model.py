"""估值模型框架 —— 实时 NAV 估算的估值层

为投资组合中每项持仓提供"公允价值"估算，支持多种估值方法：

  - **Mark-to-Market**：从实时行情（QuoteTick）获取最新价格，适用于流动性好的标的
  - **PE 相对估值**：行业平均 PE × 每股收益 → 公允价值
  - **PB 相对估值**：行业平均 PB × 每股净资产 → 公允价值
  - **Book Value**：直接从资产负债表取净资产（适用于停牌/非流通持仓的下限估值）

架构
----
每个估值方法实现 :class:`ValuationMethod` 接口，注册到 :class:`ValuationEngine`.
估算器调用 ``engine.evaluate(symbol, quotes, fundamental)`` 返回
:class:`ValuationResult`.

可扩展性
--------
未来可新增：
  - DCF（现金流折现）
  - DDM（股利折现）
  - 期权定价（Black-Scholes / Binomial）
  - 债券定价（YTM / Duration）

（R8 G2 沉积岩清理 2026-09-06：死配置 ``MT_VALUATION_DEFAULT`` /
``get_default_method()`` 生产零消费已删 —— 估值方法选择由
``create_default_valuation_engine()`` 装配顺序决定。）
"""

from __future__ import annotations

import logging
import math
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)


class ValuationMethod(Enum):
    MARK_TO_MARKET = "mark_to_market"
    PE = "pe"
    PB = "pb"
    BOOK_VALUE = "book_value"
    DCF = "dcf"
    DDM = "ddm"


@dataclass
class ValuationResult:
    symbol: str
    fair_value: float
    method: ValuationMethod
    confidence: float = 1.0
    timestamp: float = field(default_factory=clock.wall_sec)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "fair_value": round(self.fair_value, 4),
            "method": self.method.value,
            "confidence": round(self.confidence, 4),
            "timestamp": self.timestamp,
            "metadata": self.metadata,
        }


class BaseValuation(ABC):
    @abstractmethod
    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None: ...


class MarkToMarketValuation(BaseValuation):
    """市价估值：直接从行情取最新成交价.

    置信度 = 1.0（流动性好时）.若行情缺失返回 None.
    """

    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None:
        if quotes is None:
            return None
        price = quotes.get(symbol)
        # D-007: `price <= 0` 漏 NaN(float('nan') <= 0 恒为 False),NaN 会落入
        # fair_value 污染估值;`not (price > 0)` 同时拒绝 <=0、负值与 NaN。
        if price is None or not (price > 0):
            return None
        return ValuationResult(
            symbol=symbol,
            fair_value=price,
            method=ValuationMethod.MARK_TO_MARKET,
            confidence=1.0,
        )


class PEValuation(BaseValuation):
    """PE 相对估值：公允价值 = 行业平均 PE × 每股收益.

    依赖 akshare 基本面数据的 pe 和 industry_pe 字段.
    若缺少任一输入返回 None，并回退到 Mark-to-Market.
    """

    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None:
        if fundamental is None:
            return None
        pe = fundamental.get("pe")
        eps = fundamental.get("eps")
        # 第八轮 G2 修复: NaN 经 `x <= 0` 比较穿透（nan<=0 恒 False），
        # 灌入 NaN 公允价值 → NAV=NaN；not (x>0) 同构拒 NaN/Inf/非正。
        if (
            pe is None
            or eps is None
            or not (pe > 0)
            or not math.isfinite(pe)
            or not (eps >= 0)
            or not math.isfinite(eps)
        ):
            return None
        fair_value = float(pe) * float(eps)
        if not (fair_value > 0):
            return None
        return ValuationResult(
            symbol=symbol,
            fair_value=round(fair_value, 4),
            method=ValuationMethod.PE,
            confidence=0.6,
            metadata={"pe": pe, "eps": eps},
        )


class PBValuation(BaseValuation):
    """PB 相对估值：公允价值 = 行业平均 PB × 每股净资产.

    依赖 akshare 基本面数据的 pb 和 bvps 字段.
    """

    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None:
        if fundamental is None:
            return None
        pb = fundamental.get("pb")
        bvps = fundamental.get("bvps")
        # 第八轮 G2 修复: 同 PE 的 NaN 穿透，not (x>0) 拒 NaN/Inf/非正。
        if (
            pb is None
            or bvps is None
            or not (pb > 0)
            or not math.isfinite(pb)
            or not (bvps > 0)
            or not math.isfinite(bvps)
        ):
            return None
        fair_value = float(pb) * float(bvps)
        if not (fair_value > 0):
            return None
        return ValuationResult(
            symbol=symbol,
            fair_value=round(fair_value, 4),
            method=ValuationMethod.PB,
            confidence=0.5,
            metadata={"pb": pb, "bvps": bvps},
        )


class BookValueValuation(BaseValuation):
    """净资产估值：公允价值 = 每股净资产（直接从资产负债表）.

    适用于停牌/非流通持仓的下限估值.
    """

    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None:
        if fundamental is None:
            return None
        bvps = fundamental.get("bvps")
        # 第八轮 G2 修复: 同 PE/PB，NaN 经 bvps<=0 比较穿透。
        if bvps is None or not (bvps > 0) or not math.isfinite(bvps):
            return None
        return ValuationResult(
            symbol=symbol,
            fair_value=float(bvps),
            method=ValuationMethod.BOOK_VALUE,
            confidence=0.3,
            metadata={"bvps": bvps},
        )


class ValuationEngine:
    """估值引擎：管理估值方法链，按优先级回退.

    使用方式
    --------
    ::

        engine = ValuationEngine()
        engine.register(MarkToMarketValuation(), priority=0)
        engine.register(PEValuation(), priority=1)
        engine.register(PBValuation(), priority=2)
        engine.register(BookValueValuation(), priority=3)

        result = engine.evaluate("600000.SH", quotes, fundamental)
    """

    def __init__(self) -> None:
        self._methods: list[tuple[int, BaseValuation]] = []

    def register(self, method: BaseValuation, priority: int = 100) -> None:
        self._methods.append((priority, method))
        self._methods.sort(key=lambda x: x[0])
        method_name = type(method).__name__
        logger.info("ValuationEngine 注册估值方法: %s (priority=%d)", method_name, priority)

    def evaluate(
        self,
        symbol: str,
        quotes: dict[str, float] | None = None,
        fundamental: dict[str, Any] | None = None,
    ) -> ValuationResult | None:
        """按优先级依次尝试估值方法，返回第一个成功的结果."""
        for _, method in self._methods:
            try:
                result = method.evaluate(symbol, quotes, fundamental)
                if result is not None:
                    return result
            except Exception as e:
                logger.warning("估值方法 %s 对 %s 失败: %s", type(method).__name__, symbol, e)
        return None

    def batch_evaluate(
        self,
        symbols: list[str],
        quotes: dict[str, float] | None = None,
        fundamental_map: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, ValuationResult]:
        results: dict[str, ValuationResult] = {}
        for symbol in symbols:
            fundamental = (fundamental_map or {}).get(symbol)
            result = self.evaluate(symbol, quotes, fundamental)
            if result is not None:
                results[symbol] = result
        return results

    @property
    def method_count(self) -> int:
        return len(self._methods)


def create_default_valuation_engine() -> ValuationEngine:
    engine = ValuationEngine()
    engine.register(MarkToMarketValuation(), priority=0)
    engine.register(PEValuation(), priority=1)
    engine.register(PBValuation(), priority=2)
    engine.register(BookValueValuation(), priority=3)
    return engine


_default_engine: ValuationEngine | None = None
_default_engine_lock = threading.Lock()


def get_valuation_engine() -> ValuationEngine:
    global _default_engine
    if _default_engine is not None:
        return _default_engine
    with _default_engine_lock:
        if _default_engine is None:
            _default_engine = create_default_valuation_engine()
        return _default_engine


__all__ = [
    "BaseValuation",
    "BookValueValuation",
    "MarkToMarketValuation",
    "PBValuation",
    "PEValuation",
    "ValuationEngine",
    "ValuationMethod",
    "ValuationResult",
    "create_default_valuation_engine",
    "get_valuation_engine",
]
