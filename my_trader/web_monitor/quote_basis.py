"""可投性行情帧口径 —— 股票池成分表的行情新鲜度判定（2026-12-08 拆出）。

旧口径按「距现在 4 小时」一刀切：收盘 4 小时后（19:00 起）当日最后一帧被判过期，
股票池可投性整列退化成「未知」。新口径按**帧所属交易日**判定：

  - 当日帧、盘中 4 小时内 → ``intraday``；
  - 收盘后当日最后一帧 / 上一交易日帧 → ``close``（前端标注「收盘口径」）；
  - 跨日旧帧（停牌、上周残留）、同日盘中过期帧 → ``None``（不可用）；
  - 无时间戳 → ``unknown``（沿用旧口径：不因缺时间判过期）。

交易日按 ``market.trading_session`` 日历判定并缓存（整池逐行判定不重复查历）。
"""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Any

#: 盘中帧有效期：同一交易日内 4 小时内的帧按盘中口径；收盘后当日最后一帧按收盘口径。
_QUOTE_INTRADAY_NS = 4 * 60 * 60 * 1_000_000_000
#: 交易所连续竞价开盘时刻（之后当日才应有盘中帧）。
_MARKET_DATA_START = time(9, 15)
#: 收盘帧判据：当日 14:45 之后仍有更新，才算「收盘最后一帧」；
#: 更早停更（如 10:00 临时停牌）不得按收盘口径判可投。
_CLOSE_TICK_AFTER = time(14, 45)


def quote_timestamp_ns(quote: Any) -> int:
    raw = getattr(quote, "timestamp_ns", 0) if quote is not None else 0
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return 0
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        return 0
    return int(value)


@lru_cache(maxsize=8)
def _expected_data_day_cached(today: date, after_open: bool) -> date:
    """按（自然日, 是否已过开盘）缓存：日历日内不变，整池逐行判定不重复查历。"""
    from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

    try:
        if is_trading_day(today) and after_open:
            return today
        return previous_trading_day(today)
    except Exception:
        # 交易日历不可用时退化为自然日，不把整列判成未知。
        return today


def expected_data_day(now: datetime) -> date:
    """当前应当已有行情的交易日：未开盘、非交易日取上一交易日。"""
    return _expected_data_day_cached(now.date(), now.time() >= _MARKET_DATA_START)


def quote_basis(quote: Any, *, now: datetime | None = None) -> str | None:
    """行情帧口径：intraday / close / unknown；None = 不可用（跨日旧帧 / 停更帧）。"""
    ts_ns = quote_timestamp_ns(quote)
    if ts_ns <= 0:
        # 没有时间戳的帧沿用旧口径：不因缺时间判过期。
        return "unknown"
    from my_trader_pkg.common.tz_utils import CN_TZ

    # 行情时间戳是物理时钟（xtdata tick.time），旧实现也按物理时钟判过期；
    # 测试冻结 now_cn 时不改写行情新鲜度语义。
    current = now or datetime.now(CN_TZ)
    timestamp = datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=CN_TZ)
    quote_day = timestamp.date()
    if quote_day != expected_data_day(current):
        return None
    if quote_day == current.date() and current - timestamp <= timedelta(
        seconds=_QUOTE_INTRADAY_NS / 1_000_000_000
    ):
        return "intraday"
    # 收盘口径只认「临近收盘仍有更新」的帧：盘中临时停牌股的最后帧停在停牌时刻，
    # 若按 close 放行会被判成可投（2026-12-08 独立审计 F1）。
    if timestamp.time() >= _CLOSE_TICK_AFTER:
        return "close"
    return None


__all__ = ["expected_data_day", "quote_basis", "quote_timestamp_ns"]
