"""Benchmark / Factor 数据加载器抽象（R-7 / R-8）

为 Brinson 归因（需基准权重 + 收益）和 Fama-French 回归（需因子时间序列）
预埋统一接口，让上层 ``factor_attribution`` 既能跑生产数据，也能跑单测假数据，
而不必感知底层是 Tushare / Wind / 本地 Parquet 还是内存桩.

设计要点
--------
1. 接口分离：Benchmark vs Factor，因为后者并不仅服务于归因（如风险敞口、
   组合优化）；强行合并会让两侧都背着对方的多余职责.
2. ``StubBenchmarkLoader`` / ``StubFactorLoader`` 提供 in-memory 假数据，
   单测/演示无需任何外部依赖即可跑通整条链路.
3. 真实数据接入时，新增 ``TushareBenchmarkLoader`` 等子类即可，
   现有归因函数无需改动.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from my_trader_pkg.common.tz_utils import _CN_TZ

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BenchmarkSnapshot:
    """某交易日的基准截面：成分权重 + 当日收益."""

    trade_date: date
    benchmark_id: str  # 例：CSI300 / CSI500 / SSE50
    weights: Mapping[str, float]  # {instrument_id: weight}, 总和 ≈ 1
    returns: Mapping[str, float]  # {instrument_id: daily_return}


class BenchmarkDataLoader(ABC):
    """Brinson 归因所需的基准数据来源抽象.

    实现需保证 ``snapshot()`` 是幂等且可重入的（缓存 OK）.
    """

    @abstractmethod
    def snapshot(self, benchmark_id: str, trade_date: date) -> BenchmarkSnapshot | None:
        """返回某基准在某交易日的成分 + 收益.无数据时返回 None."""

    @abstractmethod
    def list_constituents(self, benchmark_id: str, trade_date: date) -> list[str]:
        """仅成分代码列表（轻查询，无 weights / returns 开销）."""


class FactorDataLoader(ABC):
    """Fama-French / 自定义因子时间序列来源抽象.

    返回值约定：``{factor_name: {trade_date: factor_value}}``，
    factor_name 至少包含 ``mkt_rf``、``smb``、``hml``；五因子另外含 ``rmw``、``cma``.
    """

    @abstractmethod
    def time_series(
        self,
        factor_names: list[str],
        start: date,
        end: date,
    ) -> dict[str, dict[date, float]]:
        """加载若干因子的日频时间序列."""

    @abstractmethod
    def risk_free_rate(self, start: date, end: date) -> dict[date, float]:
        """无风险利率（日频，年化口径已转日频小数）."""


# ----------------------------------------------------------------------
# Stub 实现 —— 单元测试 / 演示用
# ----------------------------------------------------------------------


class StubBenchmarkLoader(BenchmarkDataLoader):
    """内存假数据：构造时直接传 dict."""

    def __init__(self, data: dict[tuple[str, date], BenchmarkSnapshot] | None = None) -> None:
        self._data: dict[tuple[str, date], BenchmarkSnapshot] = data or {}

    def add(self, snap: BenchmarkSnapshot) -> None:
        self._data[(snap.benchmark_id, snap.trade_date)] = snap

    def snapshot(self, benchmark_id: str, trade_date: date) -> BenchmarkSnapshot | None:
        return self._data.get((benchmark_id, trade_date))

    def list_constituents(self, benchmark_id: str, trade_date: date) -> list[str]:
        snap = self.snapshot(benchmark_id, trade_date)
        return list(snap.weights.keys()) if snap else []


class StubFactorLoader(FactorDataLoader):
    """内存假因子：构造时直接传 ``{factor: {date: value}}``."""

    def __init__(
        self,
        factors: dict[str, dict[date, float]] | None = None,
        rf: dict[date, float] | None = None,
    ) -> None:
        self._factors: dict[str, dict[date, float]] = factors or {}
        self._rf: dict[date, float] = rf or {}

    def time_series(
        self,
        factor_names: list[str],
        start: date,
        end: date,
    ) -> dict[str, dict[date, float]]:
        out: dict[str, dict[date, float]] = {}
        for name in factor_names:
            series = self._factors.get(name, {})
            out[name] = {d: v for d, v in series.items() if start <= d <= end}
        return out

    def risk_free_rate(self, start: date, end: date) -> dict[date, float]:
        return {d: v for d, v in self._rf.items() if start <= d <= end}


# ----------------------------------------------------------------------
# 生产实现 —— xtdata 本地日线源（R5-05, 2026-09-20）
# ----------------------------------------------------------------------


class XtdataBenchmarkLoader(BenchmarkDataLoader):
    """以 xtquant 本地日线为基准收益源的生产 loader（R5-05）.

    - 成分表：``research/dump_csi300.py`` 的 akshare 通道（实例级缓存，
      幂等可重入）；暂支持 ``CSI300``/``CSI500``（成分通道复用同一 fetch，
      未覆盖的 benchmark_id 返回 None 并 warning）.
    - 日收益：逐成分调 ``get_kline_bars_via_xtdata(sym, "1d", ..., fill_data=False)`` 取
      ``trade_date`` 当根与前一根 close；当根日期不匹配（停牌/未更新）剔除并记 warning.
      **``fill_data=False`` 是显式口径（2026-09-30）**：``get_kline_bars_via_xtdata`` 的
      ``fill_data`` 默认 ``True``（xtdata 原生缺省，K 线画图口径），其 docstring 已写明
      「**回测消费方必须传 False**」（XA-G5-04 / ED-D03）。本类是研究/归因取数口，属该消费面，
      故不依赖缺省值 —— 一旦该请求发生填充（**批量多标的调用已实证**：批次并集日历会把
      陈旧码尾部补成平价 bar，见 ``intel/lt/factors.py`` 与
      ``tests/test_intel_data_linkage.py``），上面那条「日期不匹配即剔除」的守卫就会被绕过，
      停牌成分被静默算成 **0% 收益**并入基准截面。
      ⚠️ **单标的请求是否也会被填充，仓库内证据尚未定案**（见
      ``docs/行情取数fill_data口径复核与立项建议_20260930.md`` §6 E-1）：本处显式传
      ``False`` 是**保守口径**，不依赖该争议结论，也不改变任何现有数值（默认值恰好是 True
      时才产生影响）。
    - 权重：等权 1/N（真实自由流通权重表另立任务）.
    - 失败语义：任一成分取数失败剔除；全部落空返回 None（接口契约）.
    """

    _INDEX_BY_BENCHMARK: dict[str, str] = {
        "CSI300": "000300.SH",
        "CSI500": "000905.SH",
    }

    def __init__(self, *, constituents_fetcher: Callable[[], Iterable[str]] | None = None) -> None:
        # constituents_fetcher: 可注入测试替身（生产默认 None → 惰性用 akshare 通道）
        self._fetcher: Callable[[], Iterable[str]] | None = constituents_fetcher
        self._constituents_cache: dict[str, list[str]] = {}

    # ── 成分 ─────────────────────────────────────────────────────
    def _constituents(self, benchmark_id: str) -> list[str]:
        if benchmark_id in self._constituents_cache:
            return self._constituents_cache[benchmark_id]
        if benchmark_id not in self._INDEX_BY_BENCHMARK:
            logger.warning("XtdataBenchmarkLoader: 不支持的 benchmark_id=%s", benchmark_id)
            return []
        fetcher = self._fetcher
        if fetcher is None:
            from my_trader_pkg.research.dump_csi300 import fetch_csi300_constituents

            fetcher = fetch_csi300_constituents
        # L160-163 已处理 fetcher is None 分支（赋默认 fetcher），此处必非 None；
        # 显式 assert 帮助 mypy 收窄类型，替代原类型忽略注释。
        assert fetcher is not None
        try:
            symbols = list(fetcher())
        except Exception as e:
            logger.warning("XtdataBenchmarkLoader: 成分拉取失败(%s): %s", benchmark_id, e)
            return []
        self._constituents_cache[benchmark_id] = symbols
        return symbols

    # ── 接口 ─────────────────────────────────────────────────────
    def list_constituents(self, benchmark_id: str, trade_date: date) -> list[str]:
        return list(self._constituents(benchmark_id))

    def snapshot(self, benchmark_id: str, trade_date: date) -> BenchmarkSnapshot | None:
        from my_trader_pkg.adapters.xtquant.xtdata_history import get_kline_bars_via_xtdata

        symbols = self._constituents(benchmark_id)
        if not symbols:
            return None
        prev_day = (trade_date - timedelta(days=10)).isoformat()
        day_str = trade_date.isoformat()
        weights: dict[str, float] = {}
        returns: dict[str, float] = {}
        for sym in symbols:
            bars = get_kline_bars_via_xtdata(
                sym,
                "1d",
                start_date=prev_day,
                end_date=day_str,
                limit=15,
                fill_data=False,  # 停牌不得被填充成「平价假 bar」⇒ 0% 假收益
            )
            if len(bars) < 2:
                continue
            last, prev = bars[-1], bars[-2]
            # 当根日期必须等于 trade_date（停牌/数据未更新则剔除）
            bar_day = datetime.fromtimestamp(last["t"] / 1000, tz=_CN_TZ).date()
            if bar_day != trade_date:
                continue
            pc, c = float(prev["c"]), float(last["c"])
            if pc <= 0:
                continue
            returns[sym] = c / pc - 1.0
        if not returns:
            return None
        n = len(returns)
        weights = {s: 1.0 / n for s in returns}
        return BenchmarkSnapshot(
            trade_date=trade_date, benchmark_id=benchmark_id, weights=weights, returns=returns
        )


class MktRfFactorLoader(FactorDataLoader):
    """市场因子时间序列生产 loader（R5-05）.

    先只供 ``mkt_rf``（基准指数日收益 − rf）；``smb``/``hml``/``rmw``/``cma``
    数据通道未建，诚实返回空 dict（消费方 fama_french_regression_with_loader
    对不足样本自动返 None，fail-visible）。

    ``fill_data=False``（2026-09-30，与 ``XtdataBenchmarkLoader`` 同口径）：本类是研究/归因
    消费面，按 ``get_kline_bars_via_xtdata`` docstring 的「回测消费方必须传 False」显式取
    未填充柱，不依赖缺省值 —— 若该请求发生填充（批量调用已实证），指数缺口被补成平价 bar
    会凭空产生一个 **0% 收益交易日**，压低 ``mkt_rf`` 的波动率与回归样本口径。
    （单标的请求的填充语义尚未定案，同 ``XtdataBenchmarkLoader`` 的说明。）
    """

    def __init__(
        self,
        *,
        index_symbol: str = "000300.SH",
        rf_annual: float = 0.02,
        trading_days_per_year: int = 252,
    ) -> None:
        self._index = index_symbol
        self._rf_daily = rf_annual / trading_days_per_year

    def _index_daily_returns(self, start: date, end: date) -> dict[date, float]:
        from my_trader_pkg.adapters.xtquant.xtdata_history import get_kline_bars_via_xtdata

        bars = get_kline_bars_via_xtdata(
            self._index,
            "1d",
            start_date=(start - timedelta(days=10)).isoformat(),
            end_date=end.isoformat(),
            limit=400,
            fill_data=False,  # 假平价 bar 会凭空造出 0% 收益交易日
        )
        out: dict[date, float] = {}
        for prev, cur in zip(bars[:-1], bars[1:], strict=True):
            pc, c = float(prev["c"]), float(cur["c"])
            if pc <= 0:
                continue
            d = datetime.fromtimestamp(cur["t"] / 1000, tz=_CN_TZ).date()
            if start <= d <= end:
                out[d] = c / pc - 1.0
        return out

    def time_series(
        self,
        factor_names: list[str],
        start: date,
        end: date,
    ) -> dict[str, dict[date, float]]:
        out: dict[str, dict[date, float]] = {}
        need_mkt = "mkt_rf" in factor_names
        idx_ret = self._index_daily_returns(start, end) if need_mkt else {}
        for name in factor_names:
            if name == "mkt_rf":
                out[name] = {d: r - self._rf_daily for d, r in idx_ret.items()}
            else:
                # 诚实空：smb/hml/rmw/cma 通道未建
                out[name] = {}
        return out

    def risk_free_rate(self, start: date, end: date) -> dict[date, float]:
        return {d: self._rf_daily for d in self._index_daily_returns(start, end)}


__all__ = [
    "BenchmarkDataLoader",
    "BenchmarkSnapshot",
    "FactorDataLoader",
    "MktRfFactorLoader",
    "StubBenchmarkLoader",
    "StubFactorLoader",
    "XtdataBenchmarkLoader",
]
