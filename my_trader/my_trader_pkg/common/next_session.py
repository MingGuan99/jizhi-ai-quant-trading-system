"""次一交易日会话窗口：股票池跨零点生产的业务日与截止时刻唯一权威（SCH-N28-h）.

用户裁决（2026-11-27 23:11，台账 r137）：股票池真正使用的时间是下一交易日 09:25 集合竞价
撮合完成至 09:30 开盘。业务日 D 的盘后链只要在 D 之后第一个交易日 09:15 前生成即为正常
生产；盘前消费者须在同日 09:25 前落最终版。派发窗口、批入口历史日期闸与进程内跨零点
判定都只调用本模块，不各写一套；可投域标签换算另由 ``intel.universe_label`` 负责，
它可以依赖本模块，反之不可。

本模块为纯函数、无 IO。交易日历经 ``trading_day`` 注入，缺省延迟导入
``market.trading_session.is_trading_day_strict``（不可判定即判非交易日）；在有限天数内
找不到交易日即抛 :class:`CalendarUnknown`，调用方不得把它当成「无窗口」静默跳过。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from enum import StrEnum

from my_trader_pkg.common.tz_utils import CN_TZ

#: 盘后批的会话起点：业务日 D 收盘后。
AFTERCLOSE_START = time(15, 0)
#: 盘后链补跑截止：D 之后第一个交易日 09:15（排他）。
SESSION_OPEN_CUTOFF = time(9, 15)
#: 盘前消费者最终版截止：同一交易日 09:25（排他）。
CONSUMER_DEADLINE = time(9, 25)
#: 向前或向后搜索交易日的上限；真实日历不存在这么长的连续休市。
MAX_CALENDAR_SPAN_DAYS = 15

TradingDay = Callable[[date], bool]


class Phase(StrEnum):
    """批所处的会话阶段：盘后生产或盘前消费。"""

    AFTERCLOSE = "afterclose"
    PREOPEN = "preopen"


class CalendarUnknown(RuntimeError):
    """严格交易日历无法确认所需交易日；调用方须失败闭合。"""


@dataclass(frozen=True)
class SessionWindow:
    """业务日 D 的会话窗口，全部为北京时间。"""

    business_day: date
    start: datetime
    cutoff: datetime
    consumer_deadline: datetime


def _strict_reader(trading_day: TradingDay | None) -> TradingDay:
    if trading_day is not None:
        return trading_day
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    return is_trading_day_strict


def _require_aware(now: datetime) -> datetime:
    if now.tzinfo is None:
        raise ValueError("会话判定时刻必须带时区")
    return now.astimezone(CN_TZ)


def next_trading_day_strict(
    day: date, *, trading_day: TradingDay | None = None, max_days: int = MAX_CALENDAR_SPAN_DAYS
) -> date:
    """返回 ``day`` 之后（不含）的首个严格交易日；日历不可核时抛 :class:`CalendarUnknown`。"""
    reader = _strict_reader(trading_day)
    candidate = day
    for _ in range(max_days):
        candidate += timedelta(days=1)
        if reader(candidate):
            return candidate
    raise CalendarUnknown(f"{day:%Y-%m-%d} 之后 {max_days} 天内未确认交易日")


def previous_trading_day_strict(
    day: date, *, trading_day: TradingDay | None = None, max_days: int = MAX_CALENDAR_SPAN_DAYS
) -> date:
    """返回 ``day`` 之前（不含）的最近严格交易日；日历不可核时抛 :class:`CalendarUnknown`。"""
    reader = _strict_reader(trading_day)
    candidate = day
    for _ in range(max_days):
        candidate -= timedelta(days=1)
        if reader(candidate):
            return candidate
    raise CalendarUnknown(f"{day:%Y-%m-%d} 之前 {max_days} 天内未确认交易日")


def last_trading_day_of_week(day: date, *, trading_day: TradingDay | None = None) -> date | None:
    """返回 ``day`` 所在自然周（周一至周日）的最后一个严格交易日。

    周任务在声明日恰逢法定休市时，用本函数定位同周最后可用交易日（LM-N10）。
    只依赖严格交易日历：整周都不可确认时返回 ``None``，调用方不得据此猜测触发日。
    """
    reader = _strict_reader(trading_day)
    monday = day - timedelta(days=day.weekday())
    for offset in range(6, -1, -1):
        candidate = monday + timedelta(days=offset)
        if reader(candidate):
            return candidate
    return None


_WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
#: 周任务声明日休市时退到同周最后可确认交易日的显式声明值（LM-N10）。
WEEKLY_FALLBACK_LAST_TRADING_DAY = "last_trading_day"


def weekly_effective_day(
    declared_days: str, day: date, *, trading_day: TradingDay | None = None
) -> date | None:
    """周任务在 ``day`` 所属周的应触发日（LM-N10）。

    仅在任务显式声明 ``weekly_fallback = "last_trading_day"`` 时使用：声明日
    可确认是交易日 → 只在声明日触发；否则只在同周最后可确认交易日触发；
    整周无可确认交易日 → ``None``。普通周与固定声明日等价，不会提前触发。
    """
    tokens = [token for token in declared_days.split(",") if token]
    if len(tokens) != 1 or tokens[0] not in _WEEKDAYS:
        raise ValueError("weekly_fallback 只支持单一合法声明日")
    reader = _strict_reader(trading_day)
    monday = day - timedelta(days=day.weekday())
    declared = monday + timedelta(days=_WEEKDAYS.index(tokens[0]))
    if reader(declared):
        return declared
    return last_trading_day_of_week(day, trading_day=reader)


def weekly_fallback_due(
    declared_days: str, day: date, *, trading_day: TradingDay | None = None
) -> bool:
    """``weekly_effective_day`` 的布尔形态：``day`` 是否就是本周应触发日。"""
    return weekly_effective_day(declared_days, day, trading_day=trading_day) == day


def weekly_slot_due(spec: Mapping[str, object], now: datetime) -> bool:
    """周任务 ``spec`` 在 ``now`` 这一分钟是否应触发（LM-N10）。

    未声明 ``weekly_fallback``：按固定声明日与 ``at`` 时刻判；声明
    ``last_trading_day``：声明日可确认是交易日仍只在声明日触发，休市则退到同周
    最后可确认交易日。时刻先判再问日历，避免每分钟重复查询。未知回退值抛
    ``ValueError``。
    """
    fallback = spec.get("weekly_fallback")
    if fallback not in {None, WEEKLY_FALLBACK_LAST_TRADING_DAY}:
        raise ValueError(f"未知 weekly_fallback: {fallback}")
    if now.strftime("%H:%M") != spec["at"]:
        return False
    days = str(spec["days"])
    if fallback is None:
        return _WEEKDAYS[now.weekday()] in days.split(",")
    return weekly_fallback_due(days, now.date())


def session_window(
    business_day: date,
    *,
    start: datetime | None = None,
    trading_day: TradingDay | None = None,
) -> SessionWindow:
    """业务日 D 的会话窗口：起点缺省为 D 日 15:00，可由调用方传入槽位时刻。

    ``cutoff`` 为 D 之后首个交易日 09:15，``consumer_deadline`` 为同日 09:25。
    D 本身须为严格交易日，否则抛 :class:`CalendarUnknown`。
    """
    reader = _strict_reader(trading_day)
    if not reader(business_day):
        raise CalendarUnknown(f"业务日 {business_day:%Y-%m-%d} 不是可确认的交易日")
    opening = (
        start if start is not None else datetime.combine(business_day, AFTERCLOSE_START, CN_TZ)
    )
    opening = _require_aware(opening)
    if opening.date() != business_day:
        raise ValueError("会话起点须落在业务日当天")
    session = next_trading_day_strict(business_day, trading_day=reader)
    return SessionWindow(
        business_day=business_day,
        start=opening,
        cutoff=datetime.combine(session, SESSION_OPEN_CUTOFF, CN_TZ),
        consumer_deadline=datetime.combine(session, CONSUMER_DEADLINE, CN_TZ),
    )


def consumer_deadline(closed_day: date, *, trading_day: TradingDay | None = None) -> datetime:
    """收盘日 D 的盘前消费者最终版截止：D 之后首个交易日 09:25。

    入参是**收盘日** D（``AFTERCLOSE`` 的判定结果）；手里是盘前所服务的交易日 T
    （``PREOPEN`` 的判定结果）时改用 :func:`preopen_deadline`，两者不可混用。
    """
    return session_window(closed_day, trading_day=trading_day).consumer_deadline


def preopen_deadline(session_day: date, *, trading_day: TradingDay | None = None) -> datetime:
    """盘前所服务交易日 T 的最终版截止：T 当日 09:25；T 须为严格交易日。"""
    reader = _strict_reader(trading_day)
    if not reader(session_day):
        raise CalendarUnknown(f"服务日 {session_day:%Y-%m-%d} 不是可确认的交易日")
    return datetime.combine(session_day, CONSUMER_DEADLINE, CN_TZ)


def resolve_business_day(
    now: datetime, *, phase: Phase | str = Phase.AFTERCLOSE, trading_day: TradingDay | None = None
) -> date | None:
    """判定 ``now`` 所属的会话业务日；不在任何会话窗口内返回 None。

    - ``AFTERCLOSE``：``now`` 落在 ``[D 15:00, D 之后首个交易日 09:15)`` 时返回收盘日 D；
      交易日 09:15–15:00 的盘中时段与窗口外一律返回 None。
    - ``PREOPEN``：返回 ``now`` 所服务的下一场交易日 T，条件是
      ``T 的上一交易日 15:00 <= now < T 09:25``；否则返回 None。T 的截止用
      :func:`preopen_deadline`，不要再喂给 :func:`consumer_deadline`。
    业务日判定只看 ``now`` 与日历，不看槽位；槽位起点交给 ``session_window(start=)``。
    ``phase`` 接受字符串（如配置中的 ``"preopen"``），未知取值抛 ValueError。
    日历不可核时抛 :class:`CalendarUnknown`，不返回猜测值。
    """
    phase = Phase(phase)
    current = _require_aware(now)
    reader = _strict_reader(trading_day)
    today = current.date()
    if reader(today) and current.time() >= AFTERCLOSE_START:
        closed = today
    else:
        closed = previous_trading_day_strict(today, trading_day=reader)
    # closed 的取法保证 window.start <= current 恒成立，只需判上界。
    window = session_window(closed, trading_day=reader)
    if phase is Phase.AFTERCLOSE:
        return closed if current < window.cutoff else None
    return window.consumer_deadline.date() if current < window.consumer_deadline else None
