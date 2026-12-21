"""简报使用与交易日期闸相同的日历，并显式保留未知状态。"""

from datetime import date, timedelta
from typing import Any, Literal

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.market.trading_session import forced_non_trading_days
from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

DayStatus = Literal["trading", "non_trading", "unknown"]


class CalendarUnavailable(ValueError):
    """无法从权威日历确认所需范围。"""


def _status(day: date, calendar: Any) -> DayStatus:
    if day in forced_non_trading_days():
        return "non_trading"
    if is_unknown(calendar):
        return "unknown"
    try:
        if not calendar.first_session.date() <= day <= calendar.last_session.date():
            return "unknown"
        return "trading" if calendar.is_session(day.isoformat()) else "non_trading"
    except (AttributeError, TypeError, ValueError, RuntimeError, OSError):
        return "unknown"


def _calendar() -> Any:
    try:
        return get_xshg_calendar()
    except (ImportError, AttributeError, TypeError, ValueError, RuntimeError, OSError) as exc:
        return Unknown(f"交易日历不可用: {type(exc).__name__}")


def classify_day(day: date) -> DayStatus:
    """确认交易、休市或日历未知。"""
    return _status(day, _calendar())


def _adjacent_sessions(day: date, count: int, increment: int) -> list[date]:
    if count <= 0:
        raise ValueError("交易日样本数必须为正")
    calendar = _calendar()
    sessions: list[date] = []
    candidate = day
    for _ in range(max(45, count * 4)):
        candidate += timedelta(days=increment)
        status = _status(candidate, calendar)
        if status == "unknown":
            break
        if status == "trading":
            sessions.append(candidate)
        if len(sessions) == count:
            return sorted(sessions)
    raise CalendarUnavailable("无法确认窗口内全部交易日")


def previous_sessions(day: date, count: int) -> list[date]:
    """返回不含 day 的前 count 个交易日，按时间升序。"""
    return _adjacent_sessions(day, count, -1)


def next_sessions(day: date, count: int) -> list[date]:
    """返回不含 day 的后 count 个交易日，按时间升序。"""
    return _adjacent_sessions(day, count, 1)
