"""池 × NT 分段回测 runner (股票池 × NT 回测整合 SPEC 20260825 §9).

周频分段 (seg_days=5 交易日), 段内注册该段池成员并集 (≤ cap 分层截断),
NT BacktestEngine 按下一交易日开盘行情撮合, 四组对照:
  a_pool_gated    MultiFactorStrategy 消费池过滤后的信号 overlay (策略零改动)
  b_no_gate       MultiFactorStrategy 消费原始信号 (无池对照)
  c_pool_baseline PoolBaselineStrategy 每日持有池内全部成员 (池本身 beta, 等名义权重)
  d_track_b       PoolAwareSignalStrategy 策略内池闸 (轨 B, 与组 a 同结果自校验;
                机械比对见报告 attribution.self_check_a_vs_d)

口径 (SPEC §7.1/§9.3): T 日盘后池 (pool_series.trade_date=T) 约束 T+1 交易;
决策在 T 日收盘, 委托在 T+1 开盘行情到达后交由 NT 撮合 (= next_open,
与 cohort.fwd_returns 的 T+1 开盘基同源)。D2 裁决默认 next_open; 交易费
默认万 5 双边 (commission_bps=5), 无滑点。段间默认不结转 (独立核算,
每段末 mark-to-market 计最终权益)。

数据统一 (§11): 行情经 intel.universe.load_daily_bars 走 xtdata 1d,
不再依赖 Qlib (Qlib 保留在信号生成域)。

用法:
  python -m my_trader_pkg.research.pool_backtest --model-id alpha158_lgbm_v1 \\
      --start 2026-08-17 --end 2026-08-21
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import json
import logging
import math
import shutil
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any

import pandas as pd

from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.market.trading_session import next_trading_day, previous_trading_day
from my_trader_pkg.market.xtdata_bar_dates import normalize_daily_trade_dates
from nautilus_trader.common import LogLevel
from nautilus_trader.model import InstrumentId, Money, QuoteTick
from nautilus_trader.trading import Strategy

logger = logging.getLogger(__name__)

# 分层截断优先级 (SPEC §9.2 权威顺序): deployed > d1 > high > horizon > mid >
# primary; auction_watch/universe 为代码扩展层, 分列 primary 之后
# (auction_watch=竞价观察域低于消息面中枢池; universe=可投域兜底最低),
# 未知名 (中文池 tag 等) 最低。2026-08-28 与 SPEC 对齐: auction_watch 原误排在
# mid/primary 之前, 截断日保留集合与 SPEC 方向相反 (用户裁决修复)。
_LAYER_PRIORITY: dict[str, int] = {
    "deployed": 0,
    "d1": 1,
    "high": 2,
    "horizon_long": 3,
    "horizon_mid": 4,
    "horizon_short": 5,
    "mid": 6,
    "primary": 7,
    "auction_watch": 8,
    "universe": 9,
}

_GROUPS = ("a_pool_gated", "b_no_gate", "c_pool_baseline", "d_track_b")

# D1 近似信号源 (SPEC §10.3, 2026-08-25 用户裁决接受): 历史竞价快照不可回补,
# D1 类信号以池序列交易域层成员等权构造, T+1 开盘价近似竞价成交。
_D1_SIGNAL_LAYERS = ("d1", "auction_watch")

# G5 校准闭环机械触发阈值 (SPEC §10.4): 池增量 (A−B) 已实现口径 ≤ −0.5% ×
# 起始资金 → calibration_watch.triggered=true; 与 cohort kill_ratio 连续 2 周
# 告警同时出现时构成池参数复核入口 (复核动作人工裁决, 代码只打标不自动改参)。
_CALIBRATION_WATCH_EFFECT_PCT = 0.005


def layer_priority(layer: str) -> int:
    return _LAYER_PRIORITY.get(str(layer), 10)


def generate_pool_segments(trade_dates: list[_dt.date], seg_days: int = 5) -> list[list[_dt.date]]:
    """池序列交易日 → 周频连续段 (SPEC §9.1).

    段长 = seg_days; 尾段不足不凑整 (保持剩余语义)。walk_forward_core 的
    窗口是 IS/OOS 训练语义, 不适用池分段 —— 此处只做交易日等长切块
    (SPEC 变更日志 v1.1 记录该偏离)。
    """
    if seg_days < 1:
        raise ValueError("seg_days 必须 ≥ 1")
    dates = sorted(trade_dates)
    return [dates[i : i + seg_days] for i in range(0, len(dates), seg_days)]


def union_members(
    series_store: Any, dates: list[_dt.date], *, cap: int = 500
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """段内合格池成员并集: 按 code 去重保留最高优先层, 排序后截断 (SPEC §9.2).

    返回 (rows, meta): rows 每行 {code, layer}; meta 含 total_codes/kept/
    truncated/dropped_codes；原始覆盖和按日排除原因另行记录。
    """
    best: dict[str, dict[str, Any]] = {}
    raw_codes: set[str] = set()
    raw_pool_n_by_day: dict[str, int] = {}
    excluded_pool_days: dict[str, dict[str, Any]] = {}
    for d in dates:
        day = d.isoformat()
        rows = series_store.members(d)
        raw_codes.update(str(row["code"]) for row in rows if row.get("code"))
        day_meta = _pool_day_meta(series_store, d)
        raw_pool_n_by_day[day] = day_meta["pool_n"]
        if day_meta["pool_missing"] or day_meta["degraded"]:
            excluded_pool_days[day] = {
                "reason": "degraded_pool" if day_meta["degraded"] else "missing_pool",
                "pool_n": day_meta["pool_n"],
                "sources": day_meta["sources"],
            }
            continue
        for r in rows:
            code = str(r.get("code") or "")
            if not code:
                continue
            layer = str(r.get("layer") or "unknown")
            if code not in best or layer_priority(layer) < layer_priority(best[code]["layer"]):
                best[code] = {"code": code, "layer": layer}
    ordered = sorted(best.values(), key=lambda r: (layer_priority(r["layer"]), r["code"]))
    kept, dropped = ordered[:cap], ordered[cap:]
    meta = {
        "total_codes": len(ordered),
        "kept": len(kept),
        "truncated": len(dropped),
        "dropped_codes": [r["code"] for r in dropped],
        "raw_total_codes": len(raw_codes),
        "raw_pool_n_by_day": raw_pool_n_by_day,
        "excluded_pool_days": excluded_pool_days,
        "priority_version": "spec-9.2-20260828",
    }
    return kept, meta


def _xt_symbol_of(code: str) -> str | None:
    """6 位代码 → xtdata 符号 (600000.SH); 无法路由 (北交所等) 返回 None."""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    return route_plain_to_xt_symbol(code)


def load_segment_bars(
    xtdata: Any,
    codes: list[str],
    start: _dt.date,
    end: _dt.date,
) -> tuple[dict[str, pd.DataFrame], list[str]]:
    """段行情 (SPEC §11 数据统一): {xt_symbol: df}; 返回 (bars, data_missing_codes)."""
    from my_trader_pkg.intel.universe import load_daily_bars

    syms: list[str] = []
    code_by_sym: dict[str, str] = {}
    for c in codes:
        sym = _xt_symbol_of(c)
        if sym:
            syms.append(sym)
            code_by_sym[sym] = c
    # fill_data=False（消费面显式声明，2026-10-02 B3）：回测以「期望日无 bar = 停牌/数据
    # 到头」为判据（紧邻的 `missing` 即由此得出），填充柱会把缺码伪装成有行情。
    raw_bars = load_daily_bars(xtdata, syms, start, end, fill_data=False)
    bars = {symbol: _normalize_research_bars(symbol, frame) for symbol, frame in raw_bars.items()}
    missing = sorted({code_by_sym[s] for s in syms if s not in bars})
    return bars, missing


def _normalize_research_bars(symbol: str, frame: pd.DataFrame) -> pd.DataFrame:
    """SDK 原始标签按 UTC 毫秒校正；研究调用方可传入已归一的日期索引。"""
    if (
        "time" not in frame
        and isinstance(frame.index, pd.DatetimeIndex)
        and frame.index.equals(frame.index.normalize())
    ):
        return frame
    days = normalize_daily_trade_dates(frame, context=f"pool_backtest[{symbol}]")
    return frame.set_axis(pd.DatetimeIndex(days, name=frame.index.name))


# ────────────────────────────────────────────────────────────────────────────
# 池等名义基线策略 (组 c) + 轨 B 策略内闸 (组 d) + D1 近似信号源
# ────────────────────────────────────────────────────────────────────────────
def _cn_date_of(ts_ns: int) -> str:
    """行情时间戳 → 北京业务日期 YYYY-MM-DD。"""
    return pd.Timestamp(ts_ns, unit="ns", tz=CN_TZ).date().isoformat()


@dataclass(frozen=True, slots=True)
class _OpeningIntent:
    decision_ts_ns: int
    expected_open_day: str
    side: str
    quantity: float | None
    submit: Callable[[QuoteTick], None]


class _NextOpenStrategy(Strategy):
    """收盘决策暂存委托，只在目标交易日收到该标的开盘行情时向 NT 提交。"""

    def __init__(self, config: Any, *, opening_orders: _OpeningOrders) -> None:
        super().__init__(config)
        self._opening_orders = opening_orders
        self._pending_open: dict[InstrumentId, _OpeningIntent] = {}

    def _stage_for_open(
        self,
        instrument_id: InstrumentId,
        submit: Callable[[QuoteTick], None],
        *,
        side: str,
        quantity: float | None = None,
    ) -> None:
        ts_ns = self.clock.timestamp_ns()
        day = _dt.date.fromisoformat(_cn_date_of(ts_ns))
        opening_day = next_trading_day(day).isoformat()
        if self._opening_orders.last_open_day and opening_day > self._opening_orders.last_open_day:
            return  # 段尾取价专用窗口不产生本段之外的委托
        previous = self._pending_open.get(instrument_id)
        if previous is not None and previous.expected_open_day < opening_day:
            self._opening_orders.record_missing(instrument_id, previous)
        self._pending_open[instrument_id] = _OpeningIntent(
            ts_ns, opening_day, side, quantity, submit
        )

    def submit_order(
        self, order: Any, position_id: Any = None, client_id: Any = None, params: Any = None
    ) -> None:
        submit = partial(super().submit_order, order, position_id, client_id, params)

        def at_open(quote: QuoteTick) -> None:
            if not order.is_buy or self._opening_orders.can_buy(self, order, quote):
                submit()

        self._stage_for_open(
            order.instrument_id,
            at_open,
            side="BUY" if order.is_buy else "SELL",
            quantity=float(order.quantity.as_decimal()),
        )

    def on_quote(self, quote: QuoteTick) -> None:
        pending = self._pending_open.get(quote.instrument_id)
        day = _cn_date_of(quote.ts_event)
        if pending is None or day < pending.expected_open_day:
            return
        del self._pending_open[quote.instrument_id]
        if day == pending.expected_open_day:
            pending.submit(quote)
        else:
            self._opening_orders.record_missing(quote.instrument_id, pending)

    def on_stop(self) -> None:
        for instrument_id, pending in self._pending_open.items():
            self._opening_orders.record_missing(instrument_id, pending)
        self._pending_open.clear()
        super().on_stop()


class _OpeningOrders:
    """在研究 NT 风险旁路下，校验开盘委托能否由标的账户承担。"""

    def __init__(self, commission_rate: float, *, last_open_day: _dt.date | None = None) -> None:
        self.commission_rate = (
            Decimal(str(commission_rate))
            if math.isfinite(commission_rate) and commission_rate > 0
            else Decimal(0)
        )
        self.last_open_day = last_open_day.isoformat() if last_open_day is not None else None
        self.skipped: list[dict[str, Any]] = []

    def record_missing(self, instrument_id: InstrumentId, pending: _OpeningIntent) -> None:
        self.skipped.append(
            {
                "reason": "missing_next_open",
                "instrument_id": str(instrument_id),
                "side": pending.side,
                "quantity": pending.quantity,
                "decision_ts_ns": pending.decision_ts_ns,
                "expected_open_day": pending.expected_open_day,
            }
        )

    def can_buy(self, strategy: Any, order: Any, quote: QuoteTick) -> bool:
        inst = strategy.cache.instrument(order.instrument_id)
        account = strategy.portfolio.account(order.instrument_id.venue)
        balance = account.balance_free() if account is not None else None
        available = balance.as_decimal() if balance is not None else Decimal(0)
        notional = order.quantity.as_decimal() * quote.ask_price.as_decimal()
        # 费用模型在实际成交后才能读取订单的流动性方向。预检按其相同的费率和
        # NT Money 舍入估算本笔市价委托；真实费用仍由引擎扣记。
        commission = Money(notional * self.commission_rate, inst.quote_currency).as_decimal()
        if balance is not None and notional + commission <= available:
            return True
        self.skipped.append(
            {
                "reason": "insufficient_opening_cash",
                "instrument_id": str(order.instrument_id),
                "decision_ts_ns": order.ts_init,
                "opening_ts_ns": quote.ts_event,
                "quantity": float(order.quantity.as_decimal()),
                "available_cash": float(available),
                "required_cash": float(notional + commission),
            }
        )
        return False


def _equity_cny(self_strategy: Any, closes_row: dict[str, float]) -> float:
    """策略账户权益 (现金 + 持仓市值, T-1 收盘 mark). 模块级助手供两组策略共用."""
    total = 0.0
    seen_venues: set[str] = set()
    for bt in self_strategy.config.bar_types:
        venue = str(bt.instrument_id.venue)
        if venue in seen_venues:
            continue
        seen_venues.add(venue)
        account = self_strategy.portfolio.account(bt.instrument_id.venue)
        if account is None:
            continue
        for _cur, money in (account.balances_total() or {}).items():
            total += float(money.as_double())
    seen_inst: set[str] = set()
    for bt in self_strategy.config.bar_types:
        inst_id = bt.instrument_id
        if str(inst_id) in seen_inst:
            # 按 instrument 去重: 同标的注册多 bar type (如 1d+1m) 时,
            # 持仓市值不得按 bar type 重复计入 (等名义 sizing 翻倍)
            continue
        seen_inst.add(str(inst_id))
        qty = int(self_strategy.portfolio.net_position(inst_id))
        px = closes_row.get(str(inst_id), 0.0)
        total += qty * px
    return total


def _venue_cash(self_strategy: Any, inst_id: Any) -> float:
    """标的所在 venue 的账户现金 (NT 多 venue 分仓, 跨 venue 不可挪用)."""
    account = self_strategy.portfolio.account(inst_id.venue)
    if account is None:
        return 0.0
    return sum(float(m.as_double()) for m in (account.balances_total() or {}).values())


def _target_qty_equal_notional(
    equity: float, n_targets: int, price: float, lot_size: int, *, cash_cap: float = 0.0
) -> int:
    """等名义目标手数: equity/n_targets 名义 → 按 lot 向下取整 (不足 1 手=0).

    cash_cap > 0 时以 cash_cap 为可负担上限 —— **调用方已含 ×0.98 折扣**
    (``affordable = _venue_cash(...) * 0.98 - pending``, 2026-08-25 实测教训);
    多 venue 分仓下账户级权益不可跨 venue 挪用, 等名义目标可能超出单 venue
    现金 (拒单), 取二者较小者。RSHC-03 (anchor-wave3): 旧实现在函数内再折
    一次 ×0.98 → 实际生效上限 = venue_cash×0.9604, 与设计口径差约 2%.
    """
    if n_targets <= 0 or price <= 0 or equity <= 0:
        return 0
    notional = equity / n_targets
    if cash_cap > 0:
        notional = min(notional, cash_cap)
    lots = int((notional // price) // lot_size)
    return lots * lot_size


def make_pool_baseline(*, opening_orders: _OpeningOrders | None = None) -> tuple[type, type]:
    """构造 (PoolBaselineConfig, PoolBaselineStrategy) (惰性避免顶层 NT import).

    G3 校准 (2026-08-25 用户裁决): 等名义权重 —— 每成员目标名义 = 账户权益 /
    当日成员数, 手数按 lot 向下取整; 权益与定价用 closes 面板的 T-1 收盘
    (严格 PIT, 不依赖 bar 到达顺序)。池外/池缺失日全部平仓。
    """

    from nautilus_trader.config import StrategyConfig
    from nautilus_trader.model import Bar, BarType
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId

    opening_policy = opening_orders if opening_orders is not None else _OpeningOrders(0.0005)

    @dataclass(frozen=True)
    class PoolBaselineConfig(StrategyConfig):
        bar_types: tuple[BarType, ...] = ()
        member_sets: dict[str, tuple[str, ...]] = field(default_factory=dict)
        closes: dict[str, dict[str, float]] = field(
            default_factory=dict
        )  # {date: {instrument_id: T 日收盘}}
        trade_size: int = 100  # 兜底手数 (closes 缺价时退化为等数量首建)
        cash_buffer: float = 0.95

    class PoolBaselineStrategy(_NextOpenStrategy):
        def on_order_event(self, event: Any) -> None:
            from my_trader_pkg.strategy_support.strategy_business_events import emit_order_event

            emit_order_event(self, event)

        def on_position_event(self, event: Any) -> None:
            from my_trader_pkg.strategy_support.strategy_business_events import emit_position_event

            emit_position_event(self, event)

        def __init__(self, config: PoolBaselineConfig) -> None:
            super().__init__(config, opening_orders=opening_policy)
            self._last_day: str | None = None
            # 同一决策日内已提交未成交名义 (按 venue 记账): 等名义按 T-1 收盘
            # 定价、次日开盘成交, 跳空日多单同时成交会超扣现金 → NT
            # AccountBalanceNegative 熔断整个引擎 (2026-08-25 真数据实证);
            # sizing 须对「当日已提交部分」记账, 只下现金装得下的单。
            self._pending_notional: dict[str, float] = {}

        def on_start(self) -> None:
            assert self.config is not None  # runner 显式注入 Config, NT 契约恒非 None
            for bt in self.config.bar_types:
                self.subscribe_bars(bt)
                self.subscribe_quotes(bt.instrument_id)

        def _rebalance(self, day: str) -> None:
            assert self.config is not None  # runner 显式注入 Config, NT 契约恒非 None
            self._pending_notional = {}
            target = set(self.config.member_sets.get(day) or ())
            known_day = day in self.config.member_sets
            # 权益/定价基期: 面板内严格早于决策日的最近收盘 (T-1, PIT);
            # 段首日自动落到前一交易日定价窗，无则退化为当日。
            earlier = [d for d in self.config.closes if d < day]
            pricing_day = max(earlier) if earlier else day
            closes_row = self.config.closes.get(pricing_day, {})
            equity = _equity_cny(self, closes_row) * float(self.config.cash_buffer)
            n_members = len(target)
            for bt in self.config.bar_types:
                inst_id: InstrumentId = bt.instrument_id
                inst = self.cache.instrument(inst_id)
                assert inst is not None  # bar_type 标的已在 cache (NT 引擎装配契约)
                # NT 1.231 net_position 返回 Decimal; quantity 恒正 (方向由 OrderSide 表达)
                qty = int(self.portfolio.net_position(inst_id))
                px = closes_row.get(str(inst_id), 0.0)
                if not known_day or str(inst_id) not in target:
                    want = 0
                elif px > 0:
                    affordable = _venue_cash(self, inst_id) * 0.98 - self._pending_notional.get(
                        str(inst_id.venue), 0.0
                    )
                    want = _target_qty_equal_notional(
                        equity,
                        n_members,
                        px,
                        int(inst.lot_size),
                        cash_cap=max(affordable, 0.0),
                    )
                else:
                    want = self.config.trade_size  # 无 T-1 价 (段首日) 兜底等数量
                diff = want - qty
                if diff > 0:
                    self.submit_order(
                        self.order_factory.market(
                            instrument_id=inst_id,
                            order_side=OrderSide.BUY,
                            quantity=inst.make_qty(Decimal(diff)),
                        )
                    )
                    self._pending_notional[str(inst_id.venue)] = (
                        self._pending_notional.get(str(inst_id.venue), 0.0) + diff * px
                    )
                elif diff < 0:
                    self.submit_order(
                        self.order_factory.market(
                            instrument_id=inst_id,
                            order_side=OrderSide.SELL,
                            quantity=inst.make_qty(Decimal(-diff)),
                        )
                    )

        def on_bar(self, bar: Bar) -> None:
            day = _cn_date_of(bar.ts_event)
            if day == self._last_day:
                return
            self._last_day = day
            self._rebalance(day)

    return PoolBaselineConfig, PoolBaselineStrategy


# ── 轨 B: 策略内池闸 (SPEC §9.4, 2026-08-25 用户裁决开工) ──
def make_pool_aware_signal(
    *, series_store: Any, opening_orders: _OpeningOrders
) -> tuple[type, type]:
    """构造 (PoolAwareSignalConfig, PoolAwareSignalStrategy) —— 轨 B 语义.

    策略自带选股 (读信号 parquet 取 top_n 截面) + **策略内部**用注入的当日
    池成员自查过滤 (内闸), 与轨 A (runner 外部 overlay 预过滤, 策略零改动)
    互为对照 —— 同信号同池同撮合下两组成交标的应一致 (自校验)。
    两轨不得混入同一策略实例 (SPEC §9.4)。
    """
    from nautilus_trader.config import StrategyConfig
    from nautilus_trader.model import Bar, BarType
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId

    @dataclass(frozen=True)
    class PoolAwareSignalConfig(StrategyConfig):
        instrument_ids: tuple[str, ...] = ()
        bar_types: tuple[BarType, ...] = ()
        closes: dict[str, dict[str, float]] = field(default_factory=dict)
        signal_root: str = ""
        model_id: str = ""
        top_n: int = 30
        cash_buffer: float = 0.95

    class PoolAwareSignalStrategy(_NextOpenStrategy):
        def on_order_event(self, event: Any) -> None:
            from my_trader_pkg.strategy_support.strategy_business_events import emit_order_event

            emit_order_event(self, event)

        def on_position_event(self, event: Any) -> None:
            from my_trader_pkg.strategy_support.strategy_business_events import emit_position_event

            emit_position_event(self, event)

        def __init__(self, config: PoolAwareSignalConfig) -> None:
            super().__init__(config, opening_orders=opening_orders)
            self._last_day: str | None = None
            self._pending_notional: dict[str, float] = {}  # 同基线: 跳空超扣熔断防护

        def on_start(self) -> None:
            assert self.config is not None  # runner 显式注入 Config, NT 契约恒非 None
            for bt in self.config.bar_types:
                self.subscribe_bars(bt)
                self.subscribe_quotes(bt.instrument_id)

        def _signal_top_ids(self, day: str) -> set[str]:
            assert self.config is not None  # runner 显式注入 Config, NT 契约恒非 None
            from my_trader_pkg.intel.pool_gate import filter_signals
            from strategies._factor_utils import TopNSelector

            path = Path(self.config.signal_root) / self.config.model_id / f"{day}.parquet"
            if not path.exists():
                return set()
            df = pd.read_parquet(path)
            if df.empty or "instrument_id" not in df.columns:
                return set()
            eligible = filter_signals(day, df, series_store).df_in
            return TopNSelector(int(self.config.top_n)).select(eligible)

        def on_bar(self, bar: Bar) -> None:
            day = _cn_date_of(bar.ts_event)
            if day == self._last_day:
                return
            self._last_day = day
            assert self.config is not None  # runner 显式注入 Config, NT 契约恒非 None
            self._pending_notional = {}
            targets = self._signal_top_ids(day)
            earlier = [d for d in self.config.closes if d < day]
            closes_row = self.config.closes.get(max(earlier) if earlier else day, {})
            equity = _equity_cny(self, closes_row) * float(self.config.cash_buffer)
            n = len(targets)
            for inst_str in self.config.instrument_ids:
                inst_id = InstrumentId.from_str(inst_str)
                inst = self.cache.instrument(inst_id)
                assert inst is not None  # instrument_ids 标的已在 cache (NT 引擎装配契约)
                qty = int(self.portfolio.net_position(inst_id))
                px = closes_row.get(inst_str, 0.0)
                if inst_str in targets and px > 0:
                    affordable = _venue_cash(self, inst_id) * 0.98 - self._pending_notional.get(
                        str(inst_id.venue), 0.0
                    )
                    want = _target_qty_equal_notional(
                        equity, n, px, int(inst.lot_size), cash_cap=max(affordable, 0.0)
                    )
                else:
                    want = 0
                diff = want - qty
                if diff > 0:
                    self.submit_order(
                        self.order_factory.market(
                            instrument_id=inst_id,
                            order_side=OrderSide.BUY,
                            quantity=inst.make_qty(Decimal(diff)),
                        )
                    )
                    self._pending_notional[str(inst_id.venue)] = (
                        self._pending_notional.get(str(inst_id.venue), 0.0) + diff * px
                    )
                elif diff < 0:
                    self.submit_order(
                        self.order_factory.market(
                            instrument_id=inst_id,
                            order_side=OrderSide.SELL,
                            quantity=inst.make_qty(Decimal(-diff)),
                        )
                    )

    return PoolAwareSignalConfig, PoolAwareSignalStrategy


# ── D1 近似信号源 (SPEC §10.3, 2026-08-25 用户裁决接受开盘价近似) ──
def _pool_day_meta(series_store: Any, day: _dt.date) -> dict[str, Any]:
    """复用池闸的日期与来源判定，供不从信号截面起步的组读取。"""
    from my_trader_pkg.intel.pool_gate import filter_signals

    return filter_signals(day, pd.DataFrame(columns=["instrument_id"]), series_store).meta


def signals_from_pool_series(
    series_store: Any,
    dates: list[_dt.date],
    *,
    layers: tuple[str, ...] = _D1_SIGNAL_LAYERS,
) -> dict[_dt.date, pd.DataFrame]:
    """池序列交易域层 → 等权信号截面 (D1 近似口径).

    历史竞价快照不可回补, D1 类信号以 T 日池 d1/auction_watch 层成员等权
    (score=1.0, rank 按代码序) 构造; 成交以 T+1 开盘近似竞价价, 全链标注
    fill="next_open_approx_d1", 且禁止用该口径反向校准竞价阈值 (SPEC §10.3)。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    out: dict[_dt.date, pd.DataFrame] = {}
    for d in dates:
        meta = _pool_day_meta(series_store, d)
        codes = (
            [] if meta["degraded"] else sorted(series_store.member_codes(d, layers=list(layers)))
        )
        # parquet 契约: instrument_id 须带市场后缀 (600000.SH) —— 裸码经
        # code_resolver 路由 (2026-08-25 实测: 裸码使 MultiFactorStrategy
        # 白名单匹配永假, b 组零成交)
        ids = [s for s in (route_plain_to_xt_symbol(c) for c in codes) if s]
        out[d] = pd.DataFrame(
            {
                "instrument_id": ids,
                "score": [1.0] * len(ids),
                "rank": list(range(1, len(ids) + 1)),
            }
        )
    return out


def materialize_signals(
    signals: dict[_dt.date, pd.DataFrame], *, model_id: str, root: Path
) -> Path:
    """信号截面物化为 parquet 目录 (data/alpha 契约: <root>/<model>/<date>.parquet)."""
    model_dir = root / model_id
    model_dir.mkdir(parents=True, exist_ok=True)
    for d, df in signals.items():
        df.to_parquet(model_dir / f"{d.isoformat()}.parquet")
    return root


# ── NT 引擎分段执行 ──
def _bars_from_df(instrument_id: Any, bar_type: Any, df: pd.DataFrame) -> list[Any]:
    """xtdata 1d df → NT Bar 列表 (close 标签, BUG-XTC-401 方案二口径)."""
    from nautilus_trader.model import Bar
    from nautilus_trader.model import Price, Quantity

    bars: list[Any] = []
    for ts, row in df.iterrows():
        if not hasattr(ts, "date"):  # xtdata 1d 索引可能为字符串 (universe.py 同口径)
            ts = _dt.datetime.fromisoformat(str(ts))
        # 上游索引已归一为交易日。先在北京时间构造收盘时刻，再取 epoch 纳秒。
        ts_ns = int(pd.Timestamp(_dt.datetime.combine(ts.date(), _dt.time(15), CN_TZ)).value)
        bars.append(
            Bar(
                bar_type=bar_type,
                open=Price.from_str(f"{row['open']:.2f}"),
                high=Price.from_str(f"{row['high']:.2f}"),
                low=Price.from_str(f"{row['low']:.2f}"),
                close=Price.from_str(f"{row['close']:.2f}"),
                volume=Quantity.from_int(int(row["volume"])),
                ts_event=ts_ns,
                ts_init=ts_ns,
            )
        )
    return bars


def _add_daily_execution_data(
    engine: Any, instrument_id: Any, bar_type: Any, df: pd.DataFrame
) -> int:
    """向 NT 喂真实日线和来自当日 open 的无滑点开盘行情。"""
    from nautilus_trader.model import Quantity

    bars = _bars_from_df(instrument_id, bar_type, df)
    if not bars:
        return 0
    # 日线没有可观察开盘深度，无滑点场景以足够的合成盘口表示同价买卖，
    # 不用当日成交总量估计开盘可成交量。
    size = Quantity.from_int(2_147_483_647)
    quotes = []
    for bar in bars:
        if bar.volume.as_decimal() == 0:
            continue
        day = _dt.date.fromisoformat(_cn_date_of(bar.ts_event))
        ts_ns = int(pd.Timestamp(_dt.datetime.combine(day, _dt.time(9, 30), CN_TZ)).value)
        quotes.append(QuoteTick(instrument_id, bar.open, bar.open, size, size, ts_ns, ts_ns))
    engine.add_data(bars)
    if quotes:
        engine.add_data(quotes)
    return len(bars)


def _write_overlay(
    series_store: Any,
    segment_dates: list[_dt.date],
    *,
    signal_root: str | Path,
    model_id: str,
    overlay_root: Path,
) -> dict[str, Any]:
    """组 a overlay: 每日信号按当日池过滤后写 overlay 目录 (策略零改动).

    返回 {pool_n_by_day, pool_missing_days, degraded_days, sources_by_day, wrote_days}。
    降级日 (载体层 / 可投域重建失败, F-14) 与池缺失日同为**空 overlay** (全拦),
    但分开登记 —— 报告须按 SPEC 20260825 §7.2 逐日列示口径构成。
    """
    from my_trader_pkg.intel.pool_gate import filter_signals

    src_dir = Path(signal_root) / model_id
    dst_dir = overlay_root / model_id
    dst_dir.mkdir(parents=True, exist_ok=True)
    pool_n_by_day: dict[str, int] = {}
    eligible_pool_n_by_day: dict[str, int] = {}
    pool_missing_days: list[str] = []
    degraded_days: list[str] = []
    sources_by_day: dict[str, list[str]] = {}
    wrote = 0
    for d in segment_dates:
        src = src_dir / f"{d.isoformat()}.parquet"
        df = pd.read_parquet(src) if src.exists() else pd.DataFrame(columns=["instrument_id"])
        gate = filter_signals(d, df, series_store)
        pool_n_by_day[d.isoformat()] = gate.meta["pool_n"]
        eligible_pool_n_by_day[d.isoformat()] = (
            0 if gate.meta["pool_missing"] or gate.meta["degraded"] else gate.meta["pool_n"]
        )
        sources_by_day[d.isoformat()] = list(gate.meta["sources"])
        if gate.meta["pool_missing"]:
            pool_missing_days.append(d.isoformat())
        if gate.meta["degraded"]:
            degraded_days.append(d.isoformat())
        gate.df_in.to_parquet(dst_dir / f"{d.isoformat()}.parquet")
        wrote += 1
    return {
        "pool_n_by_day": pool_n_by_day,
        "eligible_pool_n_by_day": eligible_pool_n_by_day,
        "pool_missing_days": pool_missing_days,
        "degraded_days": degraded_days,
        "sources_by_day": sources_by_day,
        "wrote_days": wrote,
    }


def _run_segment(
    *,
    group: str,
    bars_by_sym: dict[str, pd.DataFrame],
    closes: dict[str, dict[str, float]],
    starting_cash: float,
    commission_bps: float,
    cash_buffer: float,
    top_n: int,
    trade_size: int,
    model_id: str,
    signal_root: str | Path,
    series_store: Any,
    segment_dates: list[_dt.date],
    run_id: str | None = None,
    parent_run_id: str | None = None,
) -> dict[str, Any]:
    """单段单组 NT 引擎执行.

    组 a/b 走 MultiFactorStrategy (a 用 overlay 预过滤, b 原始信号),
    组 c 走等名义池基线, 组 d 走轨 B 策略内闸 (PoolAwareSignalStrategy)。
    closes = {date: {instrument_id: 收盘}} 定价面板 (T-1 收盘, PIT)。
    """
    from nautilus_trader.config import LoggerConfig as LoggingConfig
    from nautilus_trader.model import TraderId

    from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine

    from my_trader_pkg.research.nt_backtest_contract import (
        build_research_risk_engine_config,
        research_backtest_fields,
    )

    from my_trader_pkg.strategy_support._backtest_helpers import (
        add_venues_and_instruments,
        collect_results,
        make_bar_type,
        make_instrument,
    )

    engine, engine_provenance = create_nt_backtest_engine(
        trader_id=TraderId(f"POOL-BT-{group[:1].upper()}-{segment_dates[0]:%Y%m%d}"),
        logging=LoggingConfig(stdout_level=LogLevel.from_str("WARNING")),
        risk_engine=build_research_risk_engine_config(),
    )
    from my_trader_pkg.engine.business_event_source import install_business_event_source

    business_source = None
    overlay_root: Path | None = None
    seg_signal_root: Path | None = None
    try:
        business_source = install_business_event_source(engine, path=":memory:")
        commission_rate = commission_bps / 10000.0
        opening_orders = _OpeningOrders(
            commission_rate, last_open_day=next_trading_day(segment_dates[-1])
        )
        instruments = [make_instrument(sym) for sym in sorted(bars_by_sym)]
        id_of_sym = {
            sym: inst.id for sym, inst in zip(sorted(bars_by_sym), instruments, strict=True)
        }
        n_venues = len({str(i.venue) for i in instruments}) or 1
        per_venue = {
            str(v): {"starting_balance": starting_cash / n_venues}
            for v in {i.venue for i in instruments}
        }
        add_venues_and_instruments(
            engine,
            instruments,
            starting_balance=starting_cash / n_venues,
            per_venue_configs=per_venue,
            commission_rate=commission_rate,
            bar_execution=True,
        )
        bar_types = {sym: make_bar_type(inst_id, "1d") for sym, inst_id in id_of_sym.items()}
        business_source.observe_bars(bar_types.values())

        for sym in sorted(bars_by_sym):
            _add_daily_execution_data(engine, id_of_sym[sym], bar_types[sym], bars_by_sym[sym])

        # 段内信号副本 (供 b/d 组): 数据窗含段末下一交易日, 原始 signal_root
        # 带这些日期的信号文件, b 组会在清算窗继续开仓独享敞口污染
        # pool_effect —— 复制仅段内日期, 四组段末后行为一致
        # (a=overlay 无段末日 / c·d=member_sets 无段末日)。
        seg_signal_root = None
        if group != "a_pool_gated":
            seg_signal_root = Path(tempfile.mkdtemp(prefix="pool_signals_seg_"))
            _seg_src = Path(signal_root) / model_id
            _seg_dst = seg_signal_root / model_id
            _seg_dst.mkdir(parents=True, exist_ok=True)
            for d in segment_dates:
                _src = _seg_src / f"{d.isoformat()}.parquet"
                if _src.exists():
                    shutil.copy2(_src, _seg_dst / _src.name)

        pool_meta_by_day: dict[str, dict[str, Any]] = {}
        if group in ("c_pool_baseline", "d_track_b"):
            pool_meta_by_day = {
                d.isoformat(): _pool_day_meta(series_store, d) for d in segment_dates
            }
            if group == "c_pool_baseline":
                id_of_code = {inst.id.symbol.value: str(inst.id) for inst in instruments}
                member_sets = {}
                for day in segment_dates:
                    meta = pool_meta_by_day[day.isoformat()]
                    codes = [] if meta["degraded"] else sorted(series_store.member_codes(day))
                    member_sets[day.isoformat()] = tuple(
                        id_of_code[c] for c in codes if c in id_of_code
                    )
                cfg_cls, strategy_cls = make_pool_baseline(opening_orders=opening_orders)
                engine.add_strategy(
                    strategy=business_source.bind_strategy(
                        strategy_cls(
                            config=cfg_cls(
                                bar_types=tuple(bar_types.values()),
                                member_sets=member_sets,
                                closes=closes,
                                trade_size=trade_size,
                                cash_buffer=cash_buffer,
                            )
                        )
                    )
                )
            else:
                cfg_cls, strategy_cls = make_pool_aware_signal(
                    series_store=series_store, opening_orders=opening_orders
                )
                engine.add_strategy(
                    strategy=business_source.bind_strategy(
                        strategy_cls(
                            config=cfg_cls(
                                instrument_ids=tuple(str(i.id) for i in instruments),
                                bar_types=tuple(bar_types.values()),
                                closes=closes,
                                signal_root=str(seg_signal_root),
                                model_id=model_id,
                                top_n=top_n,
                                cash_buffer=cash_buffer,
                            )
                        )
                    )
                )
            overlay: dict[str, Any] = {}
        else:
            from strategies.multi_factor import MultiFactorConfig, MultiFactorStrategy

            class NextOpenMultiFactorStrategy(_NextOpenStrategy, MultiFactorStrategy):
                def __init__(self, config: MultiFactorConfig) -> None:
                    super().__init__(config, opening_orders=opening_orders)

                def on_start(self) -> None:
                    super().on_start()
                    self.subscribe_quotes(self._cfg.instrument_id)

                def close_all_positions(
                    self, instrument_id: InstrumentId, *args: Any, **kwargs: Any
                ) -> None:
                    close = partial(super().close_all_positions, instrument_id, *args, **kwargs)
                    self._stage_for_open(instrument_id, lambda _quote: close(), side="CLOSE")

            if group == "a_pool_gated":
                overlay_root = Path(tempfile.mkdtemp(prefix="pool_overlay_"))
                overlay = _write_overlay(
                    series_store,
                    segment_dates,
                    signal_root=signal_root,
                    model_id=model_id,
                    overlay_root=overlay_root,
                )
                signal_root_used = str(overlay_root)
            else:
                overlay = {}
                signal_root_used = str(seg_signal_root)
            for inst in instruments:
                engine.add_strategy(
                    strategy=business_source.bind_strategy(
                        NextOpenMultiFactorStrategy(
                            config=MultiFactorConfig(
                                instrument_id=inst.id,
                                bar_type=bar_types[str(inst.id)],
                                trade_size=Decimal(trade_size),
                                model_id=model_id,
                                signal_root=signal_root_used,
                                top_n=top_n,
                                fallback_to_flat=True,
                                cash_buffer=cash_buffer,
                            )
                        )
                    )
                )

        engine.run()
        business_source.drain()
        business_source.close()
        results = collect_results(engine)
        positions = list(engine.cache.positions())
        realized = sum(
            float(p.realized_pnl.as_double()) if p.is_closed and p.realized_pnl is not None else 0.0
            for p in positions
        )
        curve = results.get("equity_curve") or []
        out: dict[str, Any] = {
            "group": group,
            "n_instruments": len(instruments),
            "n_orders": engine.cache.orders_total_count(),
            "n_positions_total": engine.cache.positions_total_count(),
            "realized_pnl": round(realized, 2),
            "final_equity": round(float(curve[-1].get("value", 0.0)), 2) if curve else 0.0,
            "equity_curve": curve,
            "traded_symbols": sorted(
                {str(t.get("symbol")) for t in results.get("trades", []) if t.get("symbol")}
            ),
            "trades": results.get("trades", []),
            "order_events": results.get("order_events", []),
            "opening_order_skips": opening_orders.skipped,
            "metrics": results.get("metrics", {}),
        }
        if group in ("a_pool_gated", "c_pool_baseline", "d_track_b"):
            if group == "a_pool_gated":
                out["pool_n_by_day"] = overlay.get("pool_n_by_day", {})
                out["eligible_pool_n_by_day"] = overlay.get("eligible_pool_n_by_day", {})
                out["pool_missing_days"] = overlay.get("pool_missing_days", [])
                out["pool_degraded_days"] = overlay.get("degraded_days", [])
            else:
                # 原始成员数是池覆盖分母，准入数另列；行情缺口由段报告披露。
                out["pool_n_by_day"] = {
                    day: meta["pool_n"] for day, meta in pool_meta_by_day.items()
                }
                out["eligible_pool_n_by_day"] = {
                    day: 0 if meta["pool_missing"] or meta["degraded"] else meta["pool_n"]
                    for day, meta in pool_meta_by_day.items()
                }
                out["pool_missing_days"] = [
                    day for day, meta in pool_meta_by_day.items() if meta["pool_missing"]
                ]
                out["pool_degraded_days"] = [
                    day for day, meta in pool_meta_by_day.items() if meta["degraded"]
                ]
        from my_trader_pkg.adapters.backtest_reproducibility import research_input_row
        from my_trader_pkg.research.nt_backtest_contract import attach_research_manifest
        from my_trader_pkg.common import uuid_hex

        return attach_research_manifest(
            out,
            {
                "run_id": run_id or uuid_hex(),
                "parent_run_id": parent_run_id,
                "strategy_id": group,
                "_execution_provenance": engine_provenance,
            },
            inputs=[
                research_input_row("loaded:bars", bars_by_sym, schema="research.ohlcv.v1"),
                research_input_row(
                    "loaded:pool_members",
                    {d.isoformat(): series_store.member_codes(d) for d in segment_dates},
                    schema="pool.members.v1",
                ),
                {
                    "locator": str(signal_root),
                    "schema": "signals.parquet.v1",
                    "content_sha256": None,
                    "reason": "strategy_signal_reader_does_not_export_loaded_bytes",
                },
            ]
            if group != "c_pool_baseline"
            else [
                research_input_row("loaded:bars", bars_by_sym, schema="research.ohlcv.v1"),
                research_input_row(
                    "loaded:pool_members",
                    {d.isoformat(): series_store.member_codes(d) for d in segment_dates},
                    schema="pool.members.v1",
                ),
            ],
            effective_config={
                "starting_cash": starting_cash,
                "commission_bps": commission_bps,
                "cash_buffer": cash_buffer,
                "top_n": top_n,
                "trade_size": trade_size,
                "risk_engine_bypass": True,
                "fill_price": "next_open",
                "model_id": model_id,
            },
        )
    finally:
        if business_source is not None:
            try:
                business_source.close()
            except Exception:
                logger.exception("回测业务事件源未完成排空，关闭资源但不报告恢复成功")
        with contextlib.suppress(Exception):
            engine.dispose()
        if overlay_root is not None:
            shutil.rmtree(overlay_root, ignore_errors=True)
        if seg_signal_root is not None:
            shutil.rmtree(seg_signal_root, ignore_errors=True)


# ────────────────────────────────────────────────────────────────────────────
# 编排 + 报告
# ────────────────────────────────────────────────────────────────────────────
@dataclass
class PoolBacktestResult:
    config: dict[str, Any] = field(default_factory=dict)
    pool_series: dict[str, Any] = field(default_factory=dict)
    segments: list[dict[str, Any]] = field(default_factory=list)
    groups: dict[str, dict[str, Any]] = field(default_factory=dict)
    attribution: dict[str, Any] = field(default_factory=dict)
    job_manifest: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_manifest": self.job_manifest,
            **{
                k: v
                for k, v in self.config.items()
                if k
                in {
                    "engine_kind",
                    "valuation_kind",
                    "nt_engine_run",
                    "risk_engine_bypass",
                    "research_only",
                    "diagnostic_only",
                    "tradable_nav_available",
                    "promotion_allowed",
                    "promotion_requires",
                }
            },
            "config": self.config,
            "pool_series": self.pool_series,
            "segments": self.segments,
            "groups": self.groups,
            "attribution": self.attribution,
        }


def _build_closes_panel(bars_by_sym: dict[str, pd.DataFrame]) -> dict[str, dict[str, float]]:
    """行情面板 → {date: {instrument_id: 收盘}} (等名义定价用, T-1 收盘 PIT)."""
    closes: dict[str, dict[str, float]] = {}
    for sym, df in bars_by_sym.items():
        for ts, row in df.iterrows():
            if not hasattr(ts, "date"):
                ts = _dt.datetime.fromisoformat(str(ts))
            closes.setdefault(str(ts.date()), {})[sym] = float(row["close"])
    return closes


def _quality_check_segment_bars(
    bars_by_sym: dict[str, pd.DataFrame],
    *,
    store_root: str | Path | None = None,
    platform_run_id: str | None = None,
    quality_receipt_id: str | None = None,
    bridge: str | dict[str, Any] | None = None,
    runtime_context: Any = None,
) -> dict[str, Any]:
    """在回测撮合前校验并登记行情段质量。

    质量产物绑定到实际加载的 OHLCV 行，而不是池成员列表；这样数据源返回空集、
    非有限值、乱序/重复日期或 OHLC 关系异常时，会在第一组策略启动前阻断。
    QualityRunStore 只保留 source/import evidence；未显式提供 provider 时维持
    evidence-only 校验，显式携带 ``runtime_context``（或 bridge 身份参数）时才走
    ``platform_run_id`` / ``quality_receipt_id`` / ``record_quality_manifest_pair``
    严格桥，并在登记失败时 fail-closed。
    """
    from my_trader_pkg.market.data_quality import (
        DataQualityMonitor,
        QualityRunStore,
        build_quality_manifest_bridge,
        quality_evidence_ref,
        quality_consumption_gate,
    )
    from my_trader_pkg.research.runtime_context import CoreLedgerRuntimeContext

    # 显式请求 bridge 时必须有真实 provider；否则保留 master 的 evidence-only 段质量校验。
    strict_bridge = runtime_context is not None or any(
        value is not None for value in (platform_run_id, quality_receipt_id, bridge)
    )
    context: dict[str, Any] = {}
    supplied: Any = bridge
    if strict_bridge:
        if not isinstance(runtime_context, CoreLedgerRuntimeContext):
            raise RuntimeError(
                "QUALITY_CORE_LEDGER_PROVIDER_REQUIRED:"
                "evidence-only result cannot authorize backtest"
            )
        try:
            runtime_context.validate_running()
        except Exception as exc:
            raise RuntimeError(f"QUALITY_BRIDGE_BLOCKED:{exc}") from exc
        recorder = getattr(
            getattr(runtime_context, "ledger", None), "record_quality_manifest_pair", None
        )
        if not callable(recorder):
            raise RuntimeError("QUALITY_BRIDGE_UNAVAILABLE:record_quality_manifest_pair")
        context = {
            "platform_run_id": runtime_context.platform_run_id,
            "quality_receipt_id": runtime_context.quality_receipt_id,
            "bridge": runtime_context.bridge,
        }
        if (
            not isinstance(context["platform_run_id"], str)
            or not context["platform_run_id"].strip()
        ):
            raise RuntimeError("PLATFORM_RUN_ID_REQUIRED")
        if (
            not isinstance(context["quality_receipt_id"], str)
            or not context["quality_receipt_id"].strip()
        ):
            raise RuntimeError("QUALITY_RECEIPT_ID_REQUIRED")
        if context["quality_receipt_id"] == context["platform_run_id"]:
            raise RuntimeError("QUALITY_BRIDGE_RECEIPT_MISMATCH")
        supplied = bridge if bridge is not None else context["bridge"]
        supplied_bridge = supplied.get("bridge") if isinstance(supplied, dict) else supplied
        if supplied_bridge != "record_quality_manifest_pair":
            raise RuntimeError(
                "QUALITY_BRIDGE_REQUIRED:bridge must be record_quality_manifest_pair"
            )
        if isinstance(supplied, dict):
            if (
                supplied.get("platform_run_id") not in (None, "")
                and supplied["platform_run_id"] != context["platform_run_id"]
            ):
                raise RuntimeError("QUALITY_BRIDGE_PLATFORM_RUN_MISMATCH")
            if (
                supplied.get("quality_receipt_id") not in (None, "")
                and supplied["quality_receipt_id"] != context["quality_receipt_id"]
            ):
                raise RuntimeError("QUALITY_BRIDGE_RECEIPT_MISMATCH")
        if platform_run_id not in (None, "") and platform_run_id != context["platform_run_id"]:
            raise RuntimeError("QUALITY_BRIDGE_PLATFORM_RUN_MISMATCH")
        if (
            quality_receipt_id not in (None, "")
            and quality_receipt_id != context["quality_receipt_id"]
        ):
            raise RuntimeError("QUALITY_BRIDGE_RECEIPT_MISMATCH")

    records: list[dict[str, Any]] = []
    errors: list[str] = []
    for symbol, frame in sorted(bars_by_sym.items()):
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            errors.append(f"{symbol}: empty")
            continue
        required = {"open", "high", "low", "close", "volume"}
        missing = required - set(frame.columns)
        if missing:
            errors.append(f"{symbol}: missing={sorted(missing)}")
            continue
        if not frame.index.is_monotonic_increasing:
            errors.append(f"{symbol}: index_not_monotonic")
        if frame.index.has_duplicates:
            errors.append(f"{symbol}: duplicate_index")
        for ts, row in frame.iterrows():
            rec: dict[str, Any] = {"instrument_id": symbol, "timestamp": str(ts)}
            for column in ("open", "high", "low", "close", "volume"):
                value = row[column]
                try:
                    rec[column] = float(value)
                except (TypeError, ValueError, OverflowError):
                    rec[column] = None
                else:
                    # 非有限值 (NaN / ±inf) 与「不可解析」同形态落 None (2026-09-16 增量审计 F6):
                    # float("nan") 会原样保留 NaN, 而下游 QualityRunStore.data_hash 用
                    # json.dumps(..., allow_nan=False), 对 NaN 必抛 ValueError —— 该异常发生在
                    # quality_consumption_gate / publish **之前**, 于是既有两条后果同时发生：
                    # ① 上层拿到的是无关的 ValueError 而非设计好的
                    #    RuntimeError("QUALITY_BLOCKED:…;run_id=…"), 按 RuntimeError 分流的调用方走错分支;
                    # ② 该段不发布任何质量产物 (publish 未执行), 恰恰是坏数据最需要留证的场景。
                    # 归 None 后仍由下方 not pd.notna(v) 记 non_positive_ohlc 错 → 正常走 QUALITY_BLOCKED。
                    if not math.isfinite(rec[column]):
                        rec[column] = None
            records.append(rec)
            vals = [rec[f] for f in ("open", "high", "low", "close")]
            if any(v is None or not pd.notna(v) or v <= 0 for v in vals):
                errors.append(f"{symbol}:{ts}: non_positive_ohlc")
            elif (
                rec["high"] < max(rec["open"], rec["close"])
                or rec["low"] > min(rec["open"], rec["close"])
                or rec["low"] > rec["high"]
            ):
                errors.append(f"{symbol}:{ts}: invalid_ohlc_relation")
            if rec["volume"] is None or not pd.notna(rec["volume"]) or rec["volume"] < 0:
                errors.append(f"{symbol}:{ts}: invalid_volume")
    if not records:
        errors.append("segment_has_no_rows")

    quality_df = pd.DataFrame(
        [
            {
                "instrument_id": r["instrument_id"],
                "last_price": r["close"],
                "bid_price": r["close"],
                "ask_price": r["close"],
                "volume": r["volume"],
            }
            for r in records
        ]
    )
    result = DataQualityMonitor().validate_quotes(quality_df)
    if errors:
        result.errors.extend(errors)
        result.failed_checks += len(errors)
        result.total_checks += len(errors)
        result.passed = False
        result.quality_score = 100.0 * result.passed_checks / result.total_checks
    dataset_hash = QualityRunStore.data_hash(records)
    gate = quality_consumption_gate(result)
    quality_store = QualityRunStore(store_root)
    run = quality_store.publish(result, dataset_hash=dataset_hash)
    if gate[0] is not True:
        raise RuntimeError(f"QUALITY_BLOCKED:{gate[1]};run_id={run['run_id']}")
    if not strict_bridge:
        return {
            "run_id": run["run_id"],
            "dataset_hash": dataset_hash,
            "status": run["status"],
            "rows": len(records),
            "symbols": len(bars_by_sym),
            "quality_score": result.quality_score,
        }
    evidence_ref = quality_evidence_ref(run)
    try:
        bridge_payload = build_quality_manifest_bridge(
            evidence_ref,
            platform_run_id=context["platform_run_id"],
            quality_receipt_id=context["quality_receipt_id"],
        )
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"QUALITY_BRIDGE_REQUIRED:{exc};evidence_id={evidence_ref['quality_evidence_id']}"
        ) from exc
    if isinstance(supplied, dict) and any(
        supplied.get(key) != bridge_payload.get(key)
        for key in ("quality_evidence_id", "platform_run_id", "quality_receipt_id")
        if key in supplied
    ):
        raise RuntimeError("QUALITY_BRIDGE_MISMATCH")
    if platform_run_id not in (None, "") and platform_run_id != bridge_payload["platform_run_id"]:
        raise RuntimeError("QUALITY_BRIDGE_PLATFORM_RUN_MISMATCH")
    if (
        quality_receipt_id not in (None, "")
        and quality_receipt_id != bridge_payload["quality_receipt_id"]
    ):
        raise RuntimeError("QUALITY_BRIDGE_RECEIPT_MISMATCH")
    manifest_id = f"manifest-{bridge_payload['quality_receipt_id']}"
    manifest = {
        "dataset_id": "pool_backtest:segment",
        "dataset_version": bridge_payload["quality_evidence_id"],
        "content_hash": dataset_hash,
        "quality_state": "valid",
        "evidence_only": evidence_ref,
    }
    checks = {
        "quality_store": {
            "status": run["status"],
            "quality_score": result.quality_score,
            "evidence_id": evidence_ref["quality_evidence_id"],
        }
    }
    try:
        recorded_receipt, recorded_manifest = runtime_context.record_quality_manifest_pair(
            manifest=manifest,
            checks=checks,
            report_ref=str(QualityRunStore(store_root).root / f"{run['run_id']}.json"),
            manifest_id=manifest_id,
            metadata={"bridge": bridge_payload["bridge"], "evidence_only": True},
            quality_evidence_ref=evidence_ref,
        )
    except Exception as exc:
        with contextlib.suppress(OSError):
            (quality_store.root / f"{run['run_id']}.json").unlink()
        raise RuntimeError(f"QUALITY_BRIDGE_BLOCKED:{exc}") from exc
    if recorded_receipt != bridge_payload["quality_receipt_id"]:
        with contextlib.suppress(OSError):
            (quality_store.root / f"{run['run_id']}.json").unlink()
        raise RuntimeError("QUALITY_BRIDGE_RECEIPT_MISMATCH")
    return {
        "run_id": run["run_id"],
        "quality_evidence_ref": evidence_ref,
        "quality_evidence_id": evidence_ref["quality_evidence_id"],
        "platform_run_id": bridge_payload["platform_run_id"],
        "quality_receipt_id": bridge_payload["quality_receipt_id"],
        "bridge": bridge_payload["bridge"],
        "manifest_id": recorded_manifest,
        "dataset_hash": dataset_hash,
        "status": run["status"],
        "rows": len(records),
        "symbols": len(bars_by_sym),
        "quality_score": result.quality_score,
    }


def run_pool_backtest(
    *,
    signal_root: str | Path,
    model_id: str,
    series_db: str | Path,
    start: str,
    end: str,
    seg_days: int = 5,
    cap: int = 500,
    top_n: int = 30,
    starting_cash: float = RESEARCH_BACKTEST_INITIAL_CASH,
    commission_bps: float = 5.0,
    cash_buffer: float = 0.95,
    trade_size: int = 100,
    groups: tuple[str, ...] = _GROUPS,
    signal_source: str = "parquet",
    xtdata: Any = None,
    quality_store_root: str | Path | None = None,
    platform_run_id: str | None = None,
    quality_receipt_id: str | None = None,
    quality_bridge: str | dict[str, Any] | None = None,
    runtime_context: Any = None,
) -> PoolBacktestResult:
    """池 × NT 分段回测编排 (SPEC §9/§10). 返回四组对照报告结构.

    signal_source: "parquet" = data/alpha 信号目录; "pool_d1" = 池序列 d1/
    auction_watch 层等权信号 (D1 近似口径, fill=next_open_approx_d1, 禁止
    用该口径反向校准竞价阈值 —— SPEC §10.3 用户裁决)。
    """
    if signal_source not in ("parquet", "pool_d1"):
        raise ValueError(f"未知 signal_source: {signal_source!r}")

    from my_trader_pkg.intel.pool_series import PoolSeriesStore
    from my_trader_pkg.research.nt_backtest_contract import research_backtest_fields

    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    store = PoolSeriesStore(series_db)
    signals_tmpdir: Path | None = None
    try:
        trade_dates = store.dates(
            start=_dt.date.fromisoformat(start), end=_dt.date.fromisoformat(end)
        )
        if not trade_dates:
            raise ValueError(f"池序列在 {start}~{end} 无交易日")
        if signal_source == "pool_d1":
            # D1 近似口径: 物化池序列交易域层等权信号 → 统一走 parquet 消费链
            signals_tmpdir = Path(tempfile.mkdtemp(prefix="pool_d1_signals_"))
            generated = materialize_signals(
                signals_from_pool_series(store, trade_dates),
                model_id=model_id,
                root=signals_tmpdir,
            )
            signal_root_used: str | Path = generated
        else:
            signal_root_used = signal_root
        from my_trader_pkg.common import uuid_hex
        from my_trader_pkg.adapters.backtest_reproducibility import (
            build_job_manifest,
            research_input_row,
        )

        parent_run_id = uuid_hex()
        segments = generate_pool_segments(trade_dates, seg_days=seg_days)
        result = PoolBacktestResult(
            config={
                **research_backtest_fields(),
                "model_id": model_id,
                "start": start,
                "end": end,
                "seg_days": seg_days,
                "cap": cap,
                "top_n": top_n,
                "starting_cash": starting_cash,
                "commission_bps": commission_bps,
                "cash_buffer": cash_buffer,
                "trade_size": trade_size,
                "groups": list(groups),
                "signal_source": signal_source,
                "fill": (
                    "next_open_approx_d1 (D1 竞价近似, SPEC §10.3 用户裁决; 禁反向校准竞价阈值)"
                    if signal_source == "pool_d1"
                    else "next_open (NT opening quote execution)"
                ),
            },
            pool_series=store.summary(),
        )
        for idx, seg in enumerate(segments):
            seg_dict: dict[str, Any] = {
                "segment_idx": idx,
                "dates": [d.isoformat() for d in seg],
                "groups": {},
            }
            union, union_meta = union_members(store, seg, cap=cap)
            logger.info(
                "段 %d (%s~%s): 并集 %d 只 (截断 %d)",
                idx,
                seg[0],
                seg[-1],
                union_meta["kept"],
                union_meta["truncated"],
            )
            seg_dict["union"] = union_meta
            if not union:
                reason = (
                    "pool_capacity_excludes_all_members"
                    if union_meta["total_codes"]
                    else "no_eligible_pool_members"
                )
                seg_dict.update(
                    status="skipped",
                    skip_reason=reason,
                    data_quality={"status": "not_run", "reason": reason},
                )
                result.segments.append(seg_dict)
                continue
            # 段首借上一交易日收盘定价，段末决策需下一交易日开盘撮合。
            bars, missing = load_segment_bars(
                xtdata,
                [r["code"] for r in union],
                previous_trading_day(seg[0]),
                next_trading_day(seg[-1]),
            )
            closes = _build_closes_panel(bars)
            seg_dict["data_missing_codes"] = missing
            seg_dict["data_quality"] = _quality_check_segment_bars(
                bars,
                store_root=quality_store_root,
                platform_run_id=platform_run_id,
                quality_receipt_id=quality_receipt_id,
                bridge=quality_bridge,
                runtime_context=runtime_context,
            )
            for g in groups:
                seg_dict["groups"][g] = _run_segment(
                    group=g,
                    run_id=uuid_hex(),
                    parent_run_id=parent_run_id,
                    bars_by_sym=bars,
                    closes=closes,
                    starting_cash=starting_cash,
                    commission_bps=commission_bps,
                    cash_buffer=cash_buffer,
                    top_n=top_n,
                    trade_size=trade_size,
                    model_id=model_id,
                    signal_root=signal_root_used,
                    series_store=store,
                    segment_dates=seg,
                )
            seg_dict["status"] = "completed"
            result.segments.append(seg_dict)

        # 聚合 + 归因 (SPEC §10.1: A−B = 池增量, A−C = 策略超额; 已实现口径)
        executed_segments = [s for s in result.segments if s["groups"]]
        result.config["nt_engine_run"] = bool(executed_segments)
        agg: dict[str, dict[str, Any]] = {}
        for g in groups if executed_segments else ():
            realized = [s["groups"][g]["realized_pnl"] for s in executed_segments]
            equity = [s["groups"][g]["final_equity"] for s in executed_segments]
            agg[g] = {
                "realized_pnl_total": round(sum(realized), 2),
                "final_equity_last": round(equity[-1], 2),
                "n_segments": len(executed_segments),
                "n_segments_skipped": len(result.segments) - len(executed_segments),
                "avg_n_orders": round(
                    sum(s["groups"][g]["n_orders"] for s in executed_segments)
                    / len(executed_segments),
                    1,
                ),
                "total_return_realized": round(sum(realized) / starting_cash, 6),
            }
        result.groups = agg
        if "a_pool_gated" in agg and "b_no_gate" in agg:
            result.attribution["pool_effect_a_minus_b"] = round(
                agg["a_pool_gated"]["realized_pnl_total"] - agg["b_no_gate"]["realized_pnl_total"],
                2,
            )
        if "a_pool_gated" in agg and "c_pool_baseline" in agg:
            result.attribution["strategy_excess_a_minus_c"] = round(
                agg["a_pool_gated"]["realized_pnl_total"]
                - agg["c_pool_baseline"]["realized_pnl_total"],
                2,
            )
        # 轨 B 自校验 (2026-08-28 审计落地): a(数据层 overlay 池闸) 与
        # d(策略内池闸) 本应同结果 —— 池闸逻辑任一侧漂移时唯一机械对照点。
        if "a_pool_gated" in agg and "d_track_b" in agg:
            result.attribution["self_check_a_vs_d"] = _self_check_a_vs_d(agg, executed_segments)
        # G5 校准闭环 (SPEC §10.4, 2026-08-25 用户裁决开工): 机械打标 ——
        # 池增量已实现口径 ≤ −0.5% × 起始资金 → calibration_watch.triggered;
        # layer_validate 周五联动读取, 与 cohort kill_ratio 连续 2 周告警
        # 同时出现时构成池参数复核入口 (复核动作人工裁决, 不自动改参)。
        effect = result.attribution.get("pool_effect_a_minus_b")
        threshold = -_CALIBRATION_WATCH_EFFECT_PCT * starting_cash
        result.attribution["calibration_watch"] = {
            "effect": effect,
            "effect_threshold": round(threshold, 2),
            "triggered": effect is not None and effect <= threshold,
            "note": "触发即复核信号; 与 cohort kill_ratio 连续告警互证 (SPEC §11.3)",
        }
        result.job_manifest = build_job_manifest(
            {"run_id": parent_run_id, "strategy_id": model_id},
            engine="nt",
            semantic_mode="nt_research_diagnostic",
            research_input=[
                research_input_row(
                    "loaded:segments",
                    [s["groups"] for s in result.segments],
                    schema="research.segment_results.v1",
                )
            ],
            research_effective_config=result.config,
            evidence_status="unverified",
        )
        return result
    finally:
        store.close()
        if signals_tmpdir is not None:
            shutil.rmtree(signals_tmpdir, ignore_errors=True)


def _self_check_a_vs_d(
    agg: dict[str, dict[str, Any]], segments: list[dict[str, Any]]
) -> dict[str, Any]:
    """轨 B 自校验: a(overlay 池闸) 与 d(策略内池闸) 本应同结果.

    match 条件 = 已实现盈亏差在容差内 且 逐段成交标的并集相等;
    浮点比较在聚合值 (已 round 到分) 上做, 容差 0.01 元只吸收逐 bar
    撮合尾差. match=False 时 only_a/only_d 给出诊断集合差.
    """
    a_sel, d_sel = agg["a_pool_gated"], agg["d_track_b"]
    delta = round(a_sel["realized_pnl_total"] - d_sel["realized_pnl_total"], 2)
    a_traded: set[str] = set()
    d_traded: set[str] = set()
    for s_ in segments:
        a_traded |= set(s_["groups"]["a_pool_gated"].get("traded_symbols") or [])
        d_traded |= set(s_["groups"]["d_track_b"].get("traded_symbols") or [])
    return {
        "match": abs(delta) < 0.01 and a_traded == d_traded,
        "a_realized": a_sel["realized_pnl_total"],
        "d_realized": d_sel["realized_pnl_total"],
        "delta": delta,
        "a_traded_n": len(a_traded),
        "d_traded_n": len(d_traded),
        "only_a": sorted(a_traded - d_traded),
        "only_d": sorted(d_traded - a_traded),
        "note": "轨 B 自校验: a(overlay 池闸) 与 d(策略内池闸) 结果须一致",
    }


def _jsonable(obj: Any) -> Any:
    """递归清洗 NaN/inf → None.

    NT metrics 在零成交组常含 NaN/inf (Sharpe=NaN 等), json.dumps(allow_nan=False)
    会 ValueError —— 发生在全部分段跑完之后等于整跑报废; 清洗后 None 序列化安全,
    消费方 (校准闭环) 已按 None/缺失口径处理.
    """
    if isinstance(obj, float) and (obj != obj or obj in (float("inf"), float("-inf"))):
        return None
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonable(v) for v in obj]
    return obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="池 × NT 分段回测 (SPEC 20260825)")
    parser.add_argument("--signal-root", default="data/alpha")
    parser.add_argument("--model-id", required=True)
    parser.add_argument(
        "--series-db",
        type=Path,
        default=Path("data/intel_replay/pool_series.sqlite"),
    )
    parser.add_argument("--start", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="YYYY-MM-DD")
    parser.add_argument("--seg-days", type=int, default=5)
    parser.add_argument("--cap", type=int, default=500)
    parser.add_argument("--top-n", type=int, default=30)
    parser.add_argument("--starting-cash", type=float, default=RESEARCH_BACKTEST_INITIAL_CASH)
    parser.add_argument("--commission-bps", type=float, default=5.0)
    parser.add_argument("--cash-buffer", type=float, default=0.95)
    parser.add_argument("--trade-size", type=int, default=100)
    parser.add_argument(
        "--groups",
        default=",".join(_GROUPS),
        help=f"逗号分隔, 可选 {','.join(_GROUPS)}",
    )
    parser.add_argument(
        "--signal-source",
        default="parquet",
        choices=("parquet", "pool_d1"),
        help="parquet = data/alpha 信号目录 (默认); pool_d1 = 池序列 d1/auction_watch "
        "层等权信号 (D1 近似口径, 竞价以开盘价近似)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("data/intel_replay/pool_backtest"),
        help="报告输出目录",
    )
    args = parser.parse_args(argv)

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    groups = tuple(g for g in args.groups.split(",") if g in _GROUPS)
    if not groups:
        print(f"[FAIL] 无合法 --groups (可选 {','.join(_GROUPS)})")
        return 2
    result = run_pool_backtest(
        signal_root=args.signal_root,
        model_id=args.model_id,
        series_db=args.series_db,
        start=args.start,
        end=args.end,
        seg_days=args.seg_days,
        cap=args.cap,
        top_n=args.top_n,
        starting_cash=args.starting_cash,
        commission_bps=args.commission_bps,
        cash_buffer=args.cash_buffer,
        trade_size=args.trade_size,
        groups=groups,
        signal_source=args.signal_source,
    )
    sc = result.attribution.get("self_check_a_vs_d") or {}
    if sc.get("match") is False:
        print(
            "⚠ 轨 B 自校验失败: a(overlay) 与 d(策略内) 结果不一致 "
            f"(delta={sc.get('delta')}, only_a={sc.get('only_a')}, only_d={sc.get('only_d')})"
        )
    args.out.mkdir(parents=True, exist_ok=True)
    report_path = args.out / f"pool_backtest_{args.model_id}_{args.start}_{args.end}.json"
    report_path.write_text(
        json.dumps(
            _jsonable(result.to_dict()), ensure_ascii=False, indent=2, default=str, allow_nan=False
        ),
        encoding="utf-8",
    )
    latest = args.out / "latest.json"
    latest.write_text(
        json.dumps(
            _jsonable(result.to_dict()), ensure_ascii=False, indent=2, default=str, allow_nan=False
        ),
        encoding="utf-8",
    )
    print(
        json.dumps(
            _jsonable(result.groups), ensure_ascii=False, indent=2, default=str, allow_nan=False
        )
    )
    print(
        json.dumps(
            _jsonable(result.attribution),
            ensure_ascii=False,
            indent=2,
            default=str,
            allow_nan=False,
        )
    )
    print(f"\n报告: {report_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
