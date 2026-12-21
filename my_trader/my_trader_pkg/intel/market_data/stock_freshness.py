"""以实际日线末柱判断个股是否可用于当日决策。"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from functools import cache
from typing import Any

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.market.trading_session import forced_non_trading_days, is_trading_day_strict
from my_trader_pkg.market.xshg_calendar import get_xshg_calendar


def _verified_bar_day(meta: Mapping[str, Any]) -> dt.date | Unknown:
    closes = meta.get("closes") or ()
    dates = meta.get("bar_dates") or ()
    last = meta.get("last_date")
    if not dates or len(dates) != len(closes) or dates[-1] != last or not isinstance(last, str):
        return Unknown("price_bar_day_unverified" if closes else "price_bar_missing")
    try:
        return dt.date.fromisoformat(last)
    except ValueError:
        return Unknown("price_bar_day_unverified")


def current_stock_price_evidence(
    codes: Sequence[str],
    meta: Mapping[str, Mapping[str, Any]],
    *,
    decision_day: dt.date,
    source: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    """逐股记录同日资格；数据源缺证据时保留未知年龄及明确的原因。"""
    source_identity = dict(source)
    known_decision_day = is_trading_day_strict(decision_day)

    @cache
    def age_for(last: dt.date) -> int | Unknown:
        if not is_trading_day_strict(last):
            return Unknown("bar_trading_day_unverified")
        try:
            closed = forced_non_trading_days()
            days = get_xshg_calendar().sessions_in_range(last + dt.timedelta(days=1), decision_day)
            return sum(day.date() not in closed for day in days)
        except (AttributeError, ImportError, TypeError, ValueError):
            return Unknown("trading_calendar_unavailable")

    evidence = {}
    for code in codes:
        price = meta.get(code) or {}
        last = _verified_bar_day(price)
        age: int | Unknown | None = None
        reason: str | None
        if not known_decision_day:
            reason = "decision_trading_day_unverified"
        elif isinstance(last, Unknown):
            reason = last.reason
        elif last > decision_day:
            reason = "future_price_bar"
        elif last < decision_day:
            reason = "stale_price_bar"
            age = age_for(last)
        else:
            reason = None
            age = 0
        evidence[code] = {
            "decision_day": decision_day.isoformat(),
            "last_bar_day": last.isoformat() if isinstance(last, dt.date) else None,
            "age_trading_days": age if isinstance(age, int) else None,
            "allowed_age_trading_days": 0,
            "source": source_identity,
            "missing_reason": reason,
        }
    return evidence
