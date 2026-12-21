"""bc 泳道 K 线视图与派生量 (纯函数共用基座, 无 IO)。

bc 的因子/形态/退出纯函数统一消费 ``Bar`` 序列（SPEC §6.8「纯函数无 IO」）。
本模块只做两件事：① 把 st 泳道权威序列 ``board_series.BoardRow`` 或 xtdata 原始
bar（属性/映射两种读法）收敛成 ``Bar``；② 提供实体/影线/均线/分位等派生量的
**单一口径实现**，避免各模块各写一份「上影线怎么算」。

判定一律不在此模块（在 factors/patterns/exits）：本模块保持无状态可重算，
故 PIT 回放与日批共用同一份算法。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from numbers import Real
from typing import Any, Iterable, Literal, Sequence

from numpy import bool_ as numpy_bool

from my_trader_pkg.intel.board_liquidity import limit_down_open, one_side_limit_open
from my_trader_pkg.intel.mid_pool_gate import as_bool_strict
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

_EPS = 1e-9
BoardCountStatus = Literal["observed", "missing", "invalid"]


@dataclass(frozen=True)
class Bar:
    """单根日线（币种无关，价格/量额均已归一为 float）。"""

    biz_date: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float | None = None
    is_limit_up: bool = False
    is_limit_down: bool = False
    board_count: int = 0
    board_count_status: BoardCountStatus = "observed"
    pre_close: float | None = None
    limit_pct: float | None = None

    @property
    def valid(self) -> bool:
        """价格四要素有限且为正，才算可算样本（缺失不参与判定）。"""
        vals = (self.open, self.high, self.low, self.close)
        return all(math.isfinite(v) and v > 0 for v in vals)

    @property
    def one_word(self) -> bool:
        """一字涨停（收盘涨停且开=高=低=收），对应「买不到」的判定。"""
        return (
            self.is_limit_up
            and self.valid
            and (
                abs(self.open - self.high) < _EPS
                and abs(self.open - self.low) < _EPS
                and abs(self.open - self.close) < _EPS
            )
        )

    @property
    def body(self) -> float:
        return abs(self.close - self.open)

    @property
    def upper_shadow(self) -> float:
        return max(self.high - max(self.open, self.close), 0.0)

    @property
    def lower_shadow(self) -> float:
        return max(min(self.open, self.close) - self.low, 0.0)

    @property
    def is_bullish(self) -> bool:
        return self.close > self.open

    @property
    def pct_change(self) -> float | None:
        """日内涨幅（相对开盘），非可算样本 → None。"""
        if not self.valid:
            return None
        return self.close / self.open - 1.0


def _get(obj: Any, name: str, default: Any = None) -> Any:
    """属性优先、映射兜底读取（BoardRow / dict / xtdata 行三态通用）。"""
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _to_float(value: Any) -> float:
    try:
        out = float(value)
    except (OverflowError, TypeError, ValueError):
        return float("nan")
    return out if math.isfinite(out) else float("nan")


def _board_count(value: Any) -> tuple[int, BoardCountStatus]:
    if value is None:
        return 0, "missing"
    number = _to_float(value)
    if isinstance(value, (bool, numpy_bool)) or not number.is_integer() or number < 0:
        return 0, "invalid"
    return int(number), "observed"


def _limit_flag(value: Any) -> bool:
    if isinstance(value, numpy_bool):
        return bool(value)
    if isinstance(value, Real):
        return value == 1
    return as_bool_strict(value, default=False)


def as_bar(row: Any) -> Bar:
    """任意 bar 行 → ``Bar``；板数的整数投影和观测状态分别保留。

    ``volume`` 缺失/非法一律落 NaN，**不用 0.0 冒充**（0 是「真实零成交」的合法读数，
    与「未观测」不可混同——零值守卫，2026-12-02 审计 P3-15）。消费侧按缺失处理：
    均量窗口含非有限值 → ``ma`` 返回 ``None``（不可判），不把缺读数当 0 拉低均值。
    """
    if isinstance(row, Bar):
        return row
    amount = _to_float(_get(row, "amount"))
    pre_close = _to_float(_get(row, "pre_close"))
    limit_pct = _to_float(_get(row, "limit_pct"))
    board_count, board_count_status = _board_count(_get(row, "board_count"))
    return Bar(
        biz_date=str(_get(row, "biz_date", _get(row, "date", "")) or ""),
        open=_to_float(_get(row, "open")),
        high=_to_float(_get(row, "high")),
        low=_to_float(_get(row, "low")),
        close=_to_float(_get(row, "close")),
        volume=_to_float(_get(row, "volume")),
        amount=amount if math.isfinite(amount) else None,
        is_limit_up=_limit_flag(_get(row, "is_limit_up")),
        is_limit_down=_limit_flag(_get(row, "is_limit_down")),
        board_count=board_count,
        board_count_status=board_count_status,
        pre_close=pre_close if math.isfinite(pre_close) else None,
        limit_pct=limit_pct if math.isfinite(limit_pct) else None,
    )


def as_bars(rows: Iterable[Any]) -> list[Bar]:
    """批量转换并按业务日升序（回放/形态判定的输入契约）。"""
    bars = [as_bar(r) for r in rows]
    return sorted(bars, key=lambda b: b.biz_date.replace("-", ""))


def shadow_ratio(bar: Bar, side: str) -> float | None:
    """影体比（上/下影 ÷ 实体）；实体为 0（一字/平开平收）→ None（不可判，不编造）。"""
    if not bar.valid:
        return None
    body = bar.body
    if body < _EPS:
        return None
    shadow = bar.upper_shadow if side == "upper" else bar.lower_shadow
    return shadow / body


def ma(bars: Sequence[Bar], days: int, *, field: str = "close") -> float | None:
    """最近 ``days`` 根的有效均值；样本不足或全非有限 → None（不截断凑数）。"""
    if days <= 0 or len(bars) < days:
        return None
    window = bars[-days:]
    vals = [getattr(b, field, float("nan")) for b in window]
    vals = [float(v) for v in vals if isinstance(v, (int, float)) and math.isfinite(float(v))]
    if len(vals) != days:
        return None
    return sum(vals) / days


def pct_rank(value: float | None, universe: Sequence[float]) -> float | None:
    """分位（0~1，含并列取平均秩）；值非法/样本 < 2 → None。"""
    if value is None or not math.isfinite(value):
        return None
    vals = [float(v) for v in universe if isinstance(v, (int, float)) and math.isfinite(float(v))]
    if len(vals) < 2:
        return None
    below = sum(1 for v in vals if v < value)
    equal = sum(1 for v in vals if v == value)
    return (below + equal / 2.0) / len(vals)


def _sessions_adjacent(previous: str, current: str) -> bool:
    previous_day: date | None
    current_day: date | None
    try:
        previous_day, current_day = date.fromisoformat(previous), date.fromisoformat(current)
    except ValueError:
        previous_day = current_day = None
    return (
        previous_day is not None
        and current_day is not None
        and previous_day < current_day
        and is_trading_day_strict(current_day)
        and previous_trading_day(current_day) == previous_day
    )


def count_reversals(bars: Sequence[Bar], days: int) -> int:
    """近 ``days`` 日反包/天地板次数（机械口径，§6.1 反包因子）。

    反包 = 前一日收阴（或跌停）而当日涨停；天地板/地天板 = 当日最高价涨停且
    最低价跌停（同日均触及）。窗口边界用**窗口外的前一根**判「前一日收阴」
    （事件发生日才是计数对象，缺失前一根则不可判、不计），不跨缺口拼接。
    """
    if days <= 0:
        return 0
    start = max(0, len(bars) - days)
    hits = 0
    for i in range(start, len(bars)):
        bar = bars[i]
        if not bar.valid:
            continue
        if (
            bar.pre_close is not None
            and bar.limit_pct is not None
            and one_side_limit_open(bar.high, bar.pre_close, bar.limit_pct)
            and limit_down_open(bar.low, bar.pre_close, bar.limit_pct)
        ):
            hits += 1
            continue
        if not bar.is_limit_up or i == 0:
            continue
        prev = bars[i - 1]
        if (
            prev.valid
            and (prev.is_limit_down or prev.close <= prev.open)
            and _sessions_adjacent(prev.biz_date, bar.biz_date)
        ):
            hits += 1
    return hits


def spike_freq(bars: Sequence[Bar], days: int, *, threshold: float = 0.07) -> int:
    """近 ``days`` 日「急拉急跌」次数（日内振幅 ≥ threshold，§6.1 大成交量因子）。"""
    window = list(bars[-days:]) if days > 0 else []
    hits = 0
    for bar in window:
        if not bar.valid or bar.open <= 0:
            continue
        amp = (bar.high - bar.low) / bar.open
        if math.isfinite(amp) and amp >= threshold:
            hits += 1
    return hits


__all__ = [
    "Bar",
    "as_bar",
    "as_bars",
    "count_reversals",
    "ma",
    "pct_rank",
    "shadow_ratio",
    "spike_freq",
]
