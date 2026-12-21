"""A 股交易时段判定 helper（统一时段语义，避免散落多文件）.

时段定义（Asia/Shanghai）：

  ┌──────────────┬────────────────┬──────────────────────────┐
  │ phase        │ 时间段          │ 说明                      │
  ├──────────────┼────────────────┼──────────────────────────┤
  │ pre_open     │ < 09:15        │ 盘前（不接单）            │
  │ open_call    │ 09:15-09:25    │ 开盘集合竞价（可下/可撤）  │
  │ open_freeze  │ 09:20-09:25    │ 集合竞价不可撤单冻结段    │
  │ open_match   │ 09:25-09:30    │ 集合竞价撮合（不接单/不撤）│
  │ continuous   │ 09:30-11:30    │ 上午连续竞价              │
  │ lunch        │ 11:30-13:00    │ 午间休市                  │
  │ continuous2  │ 13:00-14:57    │ 下午连续竞价              │
  │ close_call   │ 14:57-15:00    │ 收盘集合竞价（可下/可撤）  │
  │ after_hours  │ 15:05-15:30    │ 盘后固定价格交易（科创/创业）│
  │ closed       │ 其他            │ 闭市                      │
  └──────────────┴────────────────┴──────────────────────────┘

可转债特殊规则：
  - 深市上市首日有效竞价范围 ±30%（非正常 ±20%）
  - 盘中临停：涨跌 ±20% 停牌 30 分钟，±30% 停牌至 14:57
  - T+0 交易（当日买入当日可卖出）

用法：
    from trading_session import current_phase, is_continuous_session, can_cancel_now

    if not is_continuous_session():
        return  # 不在连续竞价时段，跳过策略信号
    if not can_cancel_now():
        logger.warning("当前不可撤单（集合竞价冻结期）")
"""

from __future__ import annotations

import enum
import logging
from datetime import date, datetime, timedelta
from datetime import time as dt_time

from my_trader_pkg.common.tz_utils import CN_TZ as _CN_TZ
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("hx.trading_session")


class SessionPhase(str, enum.Enum):
    PRE_OPEN = "pre_open"  # < 09:15
    OPEN_CALL = "open_call"  # 09:15-09:25 集合竞价（可下可撤）
    OPEN_FREEZE = "open_freeze"  # 09:20-09:25 集合竞价不可撤单
    OPEN_MATCH = "open_match"  # 09:25-09:30 集合竞价撮合
    CONTINUOUS = "continuous"  # 09:30-11:30
    LUNCH = "lunch"  # 11:30-13:00
    CONTINUOUS2 = "continuous2"  # 13:00-14:57
    CLOSE_CALL = "close_call"  # 14:57-15:00
    AFTER_HOURS = "after_hours"  # 15:05-15:30 (科创/创业盘后)
    CLOSED = "closed"


# 关键时刻
_T_PRE_OPEN_END = dt_time(9, 15)
_T_OPEN_CALL_START = dt_time(9, 15)
_T_OPEN_FREEZE_START = dt_time(9, 20)
_T_OPEN_FREEZE_END = dt_time(9, 25)
_T_OPEN_MATCH_END = dt_time(9, 30)
_T_LUNCH_START = dt_time(11, 30)
_T_LUNCH_END = dt_time(13, 0)
_T_CLOSE_CALL_START = dt_time(14, 57)
_T_CLOSE_END = dt_time(15, 0)
_T_AFTER_HOURS_START = dt_time(15, 5)
_T_AFTER_HOURS_END = dt_time(15, 30)


def current_phase(now: datetime | None = None) -> SessionPhase:
    """返回当前交易时段."""
    n = now or now_cn()
    t = n.time()

    if t < _T_PRE_OPEN_END:
        return SessionPhase.PRE_OPEN
    if _T_OPEN_FREEZE_START <= t < _T_OPEN_FREEZE_END:
        return SessionPhase.OPEN_FREEZE
    if _T_OPEN_CALL_START <= t < _T_OPEN_FREEZE_START:
        return SessionPhase.OPEN_CALL
    if _T_OPEN_FREEZE_END <= t < _T_OPEN_MATCH_END:
        return SessionPhase.OPEN_MATCH
    if _T_OPEN_MATCH_END <= t < _T_LUNCH_START:
        return SessionPhase.CONTINUOUS
    if _T_LUNCH_START <= t < _T_LUNCH_END:
        return SessionPhase.LUNCH
    if _T_LUNCH_END <= t < _T_CLOSE_CALL_START:
        return SessionPhase.CONTINUOUS2
    if _T_CLOSE_CALL_START <= t < _T_CLOSE_END:
        return SessionPhase.CLOSE_CALL
    if _T_AFTER_HOURS_START <= t < _T_AFTER_HOURS_END:
        return SessionPhase.AFTER_HOURS
    return SessionPhase.CLOSED


def is_continuous_session(now: datetime | None = None) -> bool:
    """是否在连续竞价时段（09:30-11:30 / 13:00-14:57）.

    策略信号通常应仅在此时段下发，避免集合竞价时段触发"看似挂着但其实
    撮合规则不同"的单.
    """
    p = current_phase(now)
    return p in (SessionPhase.CONTINUOUS, SessionPhase.CONTINUOUS2)


# 「应有关注告警」的交易时段窗口（2026-09-18 由 AlertNotifier._TRADING_SESSIONS
# 上移为本单源）。两端各留缓冲：开盘集合竞价前 15 分钟起、收盘后 5 分钟止 ——
# 覆盖「柜台本应已登录却报异常」的窗口，同时排除收盘后/凌晨（柜台未登录属预期）。
ALERT_SESSION_WINDOWS: tuple[tuple[dt_time, dt_time], ...] = (
    (dt_time(9, 15), dt_time(11, 35)),
    (dt_time(12, 55), dt_time(15, 5)),
)


#: 交易所临时休市强制名单（R10-A-7，2026-09-22 第十轮复核）。
#: 逗号分隔 ``YYYYMMDD`` / ``YYYY-MM-DD``；命中即当日按非交易日处理。
FORCE_NON_TRADING_ENV = "MT_FORCE_NON_TRADING_DAY"


def _parse_env_dates(raw: str, env_name: str) -> set[date]:
    """解析逗号分隔 ``YYYYMMDD`` / ``YYYY-MM-DD`` 环境变量为日期集合（非法项告警忽略）.

    ``MT_FORCE_NON_TRADING_DAY``（R10-A-7）与 ``MT_FALLBACK_HOLIDAYS``（ED-C21）
    共用同一解析语义 —— 同语义不双实现（authority_sources 纪律）。

    严格形态（2026-09-23 24h 审计）：去横线后必须**恰 8 位数字**，否则按非法项告警忽略
    —— 只认文档承诺的 ``YYYYMMDD`` / ``YYYY-MM-DD``；``2026-1-15`` 这类单位数月份
    不再被「修正式」猜解（见下方行内注）。
    """
    days: set[date] = set()
    for token in raw.split(","):
        t = token.strip().replace("-", "")
        if not t:
            continue
        # 2026-09-23 24h 审计：**先验形态再切片**。修前直接 t[0:4]/t[4:6]/t[6:8]，
        # 而 Python 切片越界**不报错**（短串只取到更短的片段）⇒ 手输 ``2026-1-15``
        # 去横线得 7 字符 ``2026115``，被静默解析成 ``date(2026, 11, 5)`` —— 在**另一个
        # 合法日期**上生效且**零告警**（docstring 承诺的「非法项告警忽略」只拦更短的
        # token）。后果：真正的交易日被强制判休市（全天关闸），或预期休市日照常开盘，
        # 且事后无日志可查 —— 对一个「今天别跑」的安全开关而言是最坏的失效形态。
        if len(t) != 8 or not t.isdigit():
            logger.warning(
                "%s 存在非法日期项 %r（应为 YYYYMMDD 或 YYYY-MM-DD），已忽略",
                env_name,
                token.strip(),
            )
            continue
        try:
            days.add(date(int(t[0:4]), int(t[4:6]), int(t[6:8])))
        except ValueError:
            logger.warning(
                "%s 存在非法日期项 %r（应为 YYYYMMDD 或 YYYY-MM-DD），已忽略",
                env_name,
                token.strip(),
            )
    return days


def forced_non_trading_days() -> frozenset[date]:
    """解析 ``MT_FORCE_NON_TRADING_DAY`` 为日期集合（非法项记 warning 后忽略）。

    背景：交易日权威 = exchange_calendars XSHG，只含**库发布时已知**的计划节假日；
    交易所临时公告休市（如 2020 年春节延长类）在库升级前 ``is_trading_day`` 恒 True
    ⇒ 引擎照常开盘、下单只能靠券商拒单兜底，全天刷拒单与重连日志。

    本开关给运营一个「今天别跑」的确定性入口：命中即 ``is_trading_day`` /
    ``is_trading_day_strict`` 均判非交易日（连带 ``is_alert_hours`` 静默、
    批次任务按非交易日自律），且与日历判定**同源生效**，无需改代码或升库。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw(FORCE_NON_TRADING_ENV, "").strip()
    if not raw:
        return frozenset()
    return frozenset(_parse_env_dates(raw, FORCE_NON_TRADING_ENV))


#: 覆盖期外兜底节假日表（ED-C21 / TS-2 本体，2026-09-22）。
#: 逗号分隔 ``YYYYMMDD`` / ``YYYY-MM-DD``；**仅在查询越出 XSHG 覆盖期时**参与
#: 近似判定（命中 → 非交易日），覆盖期内不生效（权威仍为库日历）。
#: 背景：exchange_calendars 4.13.2（2026-03-10 发布，截稿最新版）XSHG
#: ``last_session = 2026-12-31``；国务院 2027 年放假安排尚未发布 → 无法内置
#: 权威 2027 节假日（禁止猜造）。安排公布后由运营填入本表，作为升库前的
#: **降级近似**（不是延期）：哨兵 ``calendar-coverage`` 硬期限不因此解除。
FALLBACK_HOLIDAYS_ENV = "MT_FALLBACK_HOLIDAYS"


def fallback_holidays() -> frozenset[date]:
    """解析 ``MT_FALLBACK_HOLIDAYS`` 为越界兜底节假日集合（见常量 docstring）."""
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw(FALLBACK_HOLIDAYS_ENV, "").strip()
    if not raw:
        return frozenset()
    return frozenset(_parse_env_dates(raw, FALLBACK_HOLIDAYS_ENV))


def is_forced_non_trading_day(now: datetime | None = None) -> bool:
    """当日是否被 ``MT_FORCE_NON_TRADING_DAY`` 强制判为非交易日。"""
    return (now or now_cn()).date() in forced_non_trading_days()


def is_alert_hours(now: datetime | None = None) -> bool:
    """是否处于「应有关注告警」的交易时段（交易日 + 09:15-11:35 / 12:55-15:05）.

    口径与 ``AlertNotifier._is_trading_hours()`` 同源（2026-09-18 上移为单源，
    后者改为委托本函数），避免「同语义双实现」（authority_sources 纪律）。

    与 :func:`is_trading_day` 的**关键区别**：后者只判「当天是否交易日」，
    对一天中任何时刻都返回 True。把它当作「现在该不该告警」用是错的 ——
    2026-09-18 实证：``is_trading_day(09-17 20:15) == True`` 且
    ``is_trading_day(09-18 00:29) == True``，使 xtquant 柜台账户在收盘后/凌晨
    未登录（**预期行为**）被判异常，累计 529 条 critical 误报。

    用途：
      - ``AlertNotifier._is_trading_hours()`` —— 告警静默判定；
      - ``xttrader_callback.on_account_status`` —— 账户状态异常是否值得告警。
    """
    if not is_trading_day(now):
        return False
    t = (now or now_cn()).time()
    return any(start <= t <= end for start, end in ALERT_SESSION_WINDOWS)


def is_call_auction(now: datetime | None = None) -> bool:
    """是否在集合竞价时段（开盘 09:15-09:30 / 收盘 14:57-15:00）."""
    p = current_phase(now)
    return p in (
        SessionPhase.OPEN_CALL,
        SessionPhase.OPEN_FREEZE,
        SessionPhase.OPEN_MATCH,
        SessionPhase.CLOSE_CALL,
    )


def can_cancel_now(now: datetime | None = None) -> bool:
    """是否可撤单.

    A 股规则：开盘集合竞价 09:20-09:25 冻结段（``OPEN_FREEZE``）不可撤单；
    09:25-09:30 集合竞价撮合段（``OPEN_MATCH``）同样不接单/不撤单
    （与本文件头部时段表 "不接单/不撤" 一致；旧实现漏排 OPEN_MATCH 与该表
    自相矛盾，audit/GLM-5.1-20260614 P2 #15 收敛）.其余时段行情系统通常允许
    撤单（柜台具体规则可能更严，建议结合 err=104/308 等回报判断）.
    """
    # 债-25 (2026-09-14): 沪深收盘集合竞价 14:57-15:00 只接申报不受理撤单,
    # 旧实现漏排 CLOSE_CALL → 本地放行必被柜台拒(撤单卡死)。与头部时段表同步。
    return current_phase(now) not in (
        SessionPhase.OPEN_FREEZE,
        SessionPhase.OPEN_MATCH,
        SessionPhase.CLOSE_CALL,
    )


def can_submit_now(now: datetime | None = None) -> bool:
    """是否可下单.

    可下单时段：开盘集合竞价 + 连续竞价 + 收盘集合竞价 + 盘后固定价格.
    撮合期（09:25-09:30）和闭市/午休时段不可下单.
    """
    p = current_phase(now)
    return p in (
        SessionPhase.OPEN_CALL,
        SessionPhase.OPEN_FREEZE,  # 集合竞价仍可下单（只是不可撤）
        SessionPhase.CONTINUOUS,
        SessionPhase.CONTINUOUS2,
        SessionPhase.CLOSE_CALL,
        SessionPhase.AFTER_HOURS,
    )


_XSHG_CALENDAR = None  # exchange_calendars XSHG 日历缓存(惰性, 进程级)
_STRICT_DEGRADE_WARNED = False  # strict 降级告警去重 (审计 P3-5: 故障窗口须可观测又防刷屏)
_OUT_OF_RANGE_WARNED_ON: date | None = None  # 日历越界告警按墙钟日限流键 (债-09b)
_NAV_OUT_OF_RANGE_WARNED_ON: date | None = None  # 导航越界告警限流键 (债-09c, 与上者分键)


def _calendar_bounds(cal: object) -> tuple[date | None, date | None]:
    """日历覆盖范围 (first/last session); 非真实日期形态 → (None, None) 不判越界.

    isinstance 白名单是刻意的: MagicMock 替身/第三方日历的边界属性任意
    (hasattr 恒真、比较恒 truthy, 会误判越界短路 is_session), 只有真实
    date/datetime 才参与边界判定 —— 替身无边界时行为与历史「is_session
    异常降级」路径完全一致 (不引入新降级面)。
    """

    def _as_date(v: object) -> date | None:
        if isinstance(v, datetime):
            return v.date()
        if isinstance(v, date):
            return v
        return None

    try:
        return (
            _as_date(getattr(cal, "first_session", None)),
            _as_date(getattr(cal, "last_session", None)),
        )
    except Exception:  # pragma: no cover - 边界属性读取异常按未越界走主路径
        return (None, None)


def _warn_calendar_out_of_range(d: date, first: date | None, last: date | None) -> None:
    """债-09b (2026-09-14): 日历越界 = 确定性过期 (XSHG last_session 随库版本钉死,
    实测 2026-12-31), 必须与「库不可用」的瞬时故障区分 —— 越界静默即定时炸弹
    (2027-01-01 起 is_trading_day 恒 True 日期闸全失效 / strict 恒 False 条件单全拒)。

    本函数只补可见性: ERROR 告警按墙钟日限流 (进程内防刷屏, 每日首查必响);
    返回值方向由调用方维持既有降级裁决 (is_trading_day→True 券商兜底,
    strict→False fail-closed), 升级 exchange_calendars 并重启进程才恢复判定。
    """
    global _OUT_OF_RANGE_WARNED_ON
    key = now_cn().date()
    # 同日只响一次: 全局变量在左会触发 SIM300(Yoda 条件, 大写名被当常量)
    if key == _OUT_OF_RANGE_WARNED_ON:
        return
    _OUT_OF_RANGE_WARNED_ON = key
    logger.error(
        "交易日历越界: 查询 %s 超出 XSHG 覆盖范围 (%s ~ %s) —— 日历库已过期, "
        "请升级 exchange_calendars 并重启进程; 越界期 is_trading_day 按降级近似裁决"
        "(周末/MT_FALLBACK_HOLIDAYS 兜底节假日表命中→False, 其余工作日→True 放行由券商兜底)、"
        "is_trading_day_strict 仍 fail-closed 拒触发。",
        d,
        first or "?",
        last or "?",
    )


def _calendar_bounds_cached() -> tuple[date | None, date | None]:
    """XSHG 日历覆盖范围 (first, last)；日历不可用 → (None, None) 不判越界.

    与 :func:`is_trading_day` 共用同一个进程级日历缓存 ``_XSHG_CALENDAR``，
    不引入第二份日历对象（权威源唯一）。
    """
    global _XSHG_CALENDAR
    try:
        if _XSHG_CALENDAR is None:
            from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

            _XSHG_CALENDAR = get_xshg_calendar()
        return _calendar_bounds(_XSHG_CALENDAR)
    except Exception:  # pragma: no cover - 日历不可用视为无边界
        return (None, None)


def _warn_navigation_out_of_range(d: date, first: date | None, last: date | None) -> None:
    """债-09c (2026-09-17): 导航函数越界告警 —— 与日期闸越界告警**分键**.

    ``next_trading_day`` / ``previous_trading_day`` / ``add_trading_days`` 的降级
    语义与 ``is_trading_day`` **不同**：日期闸降级是「放行/拒绝」，导航降级是
    **「给出一个可能不是交易日的日期」** —— 越界期 ``is_trading_day`` 恒 True，
    工作日序列被整体当成交易日序列返回，法定节假日（如 2027-01-01 元旦）会被当作
    "下一交易日"（实测复现：``next_trading_day(2026-12-31) → 2027-01-01``）。

    债-09b 的告警键 ``_OUT_OF_RANGE_WARNED_ON`` 表达的是「日期闸降级」，按墙钟日
    限流后会被首个越界查询吃掉，导航调用方无从区分自己拿到的是"确认的交易日"还是
    "工作日近似"。故本函数**独立限流、独立措辞**，明确点名导航结果不可信。

    仅补可见性，**不改变返回值方向**（仍按工作日近似返回，与 docstring 声明的降级
    契约一致，盘前链等调用方零回归）：真正的解法是在 ``last_session`` 到期前升级
    ``exchange_calendars`` 并重启进程 —— 门禁项 ``calendar-coverage`` 已机械盯防。
    """
    global _NAV_OUT_OF_RANGE_WARNED_ON
    key = now_cn().date()
    if key == _NAV_OUT_OF_RANGE_WARNED_ON:
        return
    _NAV_OUT_OF_RANGE_WARNED_ON = key
    logger.warning(
        "交易日导航越界: 返回 %s 超出 XSHG 覆盖范围 (%s ~ %s) —— 日历库已过期, "
        "该结果按**工作日**近似给出, 可能包含法定节假日(越界期 is_trading_day 恒 True "
        "使日期闸判定失效)。请升级 exchange_calendars 并重启进程; 需要强保证的调用方"
        "须显式叠加 is_trading_day_strict 或等待日历升级。",
        d,
        first or "?",
        last or "?",
    )


def _nav_result(d: date) -> date:
    """导航结果收口：越出日历覆盖期时补专门告警，然后原样返回.

    三个导航函数（及 ``add_trading_days``）的**所有**返回点统一经此收口 ——
    避免逐个 return 处重复插入越界判定而漏改一处（漏改即静默，正是本次缺陷形态）。
    """
    first, last = _calendar_bounds_cached()
    if (last is not None and d > last) or (first is not None and d < first):
        _warn_navigation_out_of_range(d, first, last)
    return d


def _as_datetime_or_none(now: datetime | date | None) -> datetime:
    """交易日判定入口的入参归一化（24h 审计清偿，2026-09-22）。

    ``engine_assembly._is_trading_day_for_eod_dump`` 传入 ``date`` 对象，而
    ``is_trading_day`` 主体按 ``n.date()`` 取日期 —— date 无 ``.date()``，
    AttributeError 落进 ``except Exception`` 降级分支：宽松版恒 True、严格版恒
    False，**闸门静默失效**（死闸判据：入参域不含被判定形态）。此处统一把
    ``date`` 归一为当日 00:00 的 naive datetime —— 下游只用日期部分，时区无关。
    """
    if now is None:
        return now_cn()
    if isinstance(now, datetime):
        return now
    # 只转换**真 date 实例**（date 且非 datetime）；鸭子对象（测试替身/自定义钟，
    # 带 .date() 的 MagicMock —— 债-09 #4557 的既有形态）原样透传，不破坏既有契约。
    if isinstance(now, date) and not isinstance(now, datetime):
        # 返回值**刻意保持 naive**：下游只取 .date()，挂时区反而引入 CN/本地钟双口径
        # 假差异。构造路径按 CN 时区给出 00:00 再显式剥离 tzinfo —— 结果与
        # `datetime(y, m, d)` 逐字段相同（naive、当日 00:00），但**不再需要**行内
        # DTZ001 豁免注释：带 tzinfo 的构造是 DTZ 系列认可的非 naive 路径，而 stripping
        # 只是取值变换。原行内注释会被棘轮 `python_noqa`（per_file=locked）记成债务，
        # 而 DTZ001 在生产域是**启用**规则、光删注释又会红 —— 故治因：把构造本身改成合规形态。
        # ⚠ 本注释刻意不写出「井号+noqa+冒号+码」的字面形态（ruff 会当指令解析、棘轮会照数）。
        return datetime(now.year, now.month, now.day, tzinfo=_CN_TZ).replace(tzinfo=None)
    return now


def _approx_trading_day_out_of_range(d: date) -> bool:
    """越界兜底近似（ED-C21 / TS-2 本体，2026-09-22）.

    债-09b 的越界分支为「恒 True 放行」（只补可见性）；本函数把越界判定细化为：

    - 周末（weekday>=5）→ ``False``：不依赖日历即可确定性判定，恒 True 会让
      日期闸放行确定性的非交易日；
    - 命中 ``MT_FALLBACK_HOLIDAYS`` 兜底节假日表 → ``False``：运营维护的越界期
      法定节假日（国务院 2027 排班公布后填入）；
    - 其余工作日 → ``True``：维持 fail-open 方向不变（券商拒单兜底）。

    边界与纪律：
    - 覆盖期内**不走**本函数（权威仍为库日历，调休补交易日由库正确判定）；
    - 越界期调休补交易的周末无法表达（2027 排班未发布，禁止猜造节假日数据）；
    - 本兜底是**降级近似不是延期**：哨兵 ``calendar-coverage`` 的红区判定只认
      库 ``last_session``，不因本表存在而解除（升库 + 重启进程才是正解）；
    - ``is_trading_day_strict`` **不走**本函数：未覆盖日期不可强保证，维持
      fail-closed（False）—— 债-09b 既有裁决，兜底只细化 fail-open 闸。
    """
    if d.weekday() >= 5:
        return False
    return d not in fallback_holidays()


def calendar_degraded_for(d: date | datetime | None = None) -> bool:
    """``d``（缺省今天）是否越出 XSHG 日历覆盖期 —— 显式降级标记（ED-C21）.

    债-09b/09c 的越界可见性是**日志**（ERROR/WARNING 按墙钟日限流，首个越界
    查询之后即静默）；本函数把「是否处于降级近似态」变成**可查询的标记**，
    需要强保证的调用方（展示层打标 / 诊断 / 测试断言）不必解析日志。

    边界不可解析（库缺失/替身无真实日期边界）→ ``False``（无法判定即不打标，
    与 ``_calendar_bounds`` 的「非真实日期形态不判越界」口径一致）。
    """
    if isinstance(d, datetime):
        d = d.date()
    elif d is None:
        d = now_cn().date()
    first, last = _calendar_bounds_cached()
    if first is None or last is None:
        return False
    return d < first or d > last


def is_trading_day(now: datetime | date | None = None) -> bool:
    """今天(或给定时刻所在日)是否 A 股交易日(含调休补交易日).

    入参接受 ``datetime`` 或 ``date``（按当日 00:00 归一，见 ``_as_datetime_or_none``
    —— 2026-09-22 前传 ``date`` 会落进降级分支恒 True）。

    用 exchange_calendars XSHG 日历(pyproject 声明依赖)判定: 调休补交易的周六
    ``is_session=True``, 周末/法定节假日(含调休延长段)``is_session=False`` ——
    比"仅 weekday<5"正确(后者会误判调休补交易的周末为非交易日)。

    ``current_phase``/``can_submit_now`` 仅按 time-of-day 判定(周六 10:00 仍返
    continuous), 不看日期; 本函数作为【日期闸】供 validate_trading_session 叠加,
    堵"非交易日即时下单 fail-open"(只靠券商兜底)。

    降级: exchange_calendars 不可用(未安装/异常)→ 返回 ``True``(无法判定则不阻断,
    保持与历史"仅 time-of-day"行为一致, 绝不比现状更 fail-open)。
    越界(查询超出日历覆盖范围, 债-09b): 同样走显式分支 + ERROR 告警 —— 确定性过期
    (升库即恢复)与瞬时故障必须可区分; ED-C21(2026-09-22)起越界返回值细化:
    周末/``MT_FALLBACK_HOLIDAYS`` 兜底节假日表命中 → ``False``, 其余工作日 →
    ``True``(fail-open 方向不变)。
    """
    n = _as_datetime_or_none(now)
    # R10-A-7：临时休市强制名单优先于日历（日历只含计划节假日）
    if is_forced_non_trading_day(n):
        logger.info(
            "is_trading_day: %s 命中 %s（临时休市开关），判非交易日",
            n.date(),
            FORCE_NON_TRADING_ENV,
        )
        return False
    global _XSHG_CALENDAR
    try:
        if _XSHG_CALENDAR is None:
            from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

            _XSHG_CALENDAR = get_xshg_calendar()
        _first, _last = _calendar_bounds(_XSHG_CALENDAR)
        if (_first is not None and n.date() < _first) or (_last is not None and n.date() > _last):
            _warn_calendar_out_of_range(n.date(), _first, _last)
            return _approx_trading_day_out_of_range(n.date())
        import pandas as _pd

        return bool(_XSHG_CALENDAR.is_session(_pd.Timestamp(n.date())))
    except Exception:
        logger.debug("is_trading_day: 交易日历不可用, 降级为不阻断", exc_info=True)
        return True


def is_trading_day_strict(now: datetime | date | None = None) -> bool:
    """严格版交易日判定(降级 fail-closed).

    入参归一化与 :func:`is_trading_day` 同（``date`` 按当日 00:00 处理）。

    与 :func:`is_trading_day` 共享 exchange_calendars XSHG 主路径, 节假日列表与调休补交易
    判定完全一致; 唯一区别在降级:

    - :func:`is_trading_day` 降级返回 ``True`` (fail-open, 适用于"即时下单日期闸",
      无法判定则不阻断让券商兜底);
    - ``is_trading_day_strict`` 降级返回 ``False`` (fail-closed, 适用于"实盘下单严格闸门"
      如盘后固定价格交易/条件单触发等"宁可错杀不可漏放"场景, 无法判定则拒触发).
      越界期**同样维持 False**（ED-C21, 2026-09-22 裁决）：``is_trading_day`` 的
      越界兜底近似（周末/``MT_FALLBACK_HOLIDAYS``）只细化 fail-open 闸，strict
      对未覆盖日期不做任何近似 —— 不可强保证即拒绝。

    L11 INTERNAL-DUP 收敛 (2026-07-14): ``after_hours_trading.AfterHoursTradingManager.is_trading_day``
    原直接调 ``exchange_calendars.xc.get_calendar("XSHG").is_session()`` 并自带 weekday/配置文件/
    硬编码节假日多级降级(fail-closed), 现统一委托本权威源; 主路径语义完全等价, 降级从多级简化为
    单一 fail-closed (``False``), 与原"宁可错杀"方向一致但更保守.
    """
    n = _as_datetime_or_none(now)
    # R10-A-7：临时休市强制名单优先（strict 版同样认该开关，否则条件单仍会触发）
    if is_forced_non_trading_day(n):
        logger.info(
            "is_trading_day_strict: %s 命中 %s（临时休市开关），判非交易日",
            n.date(),
            FORCE_NON_TRADING_ENV,
        )
        return False
    global _XSHG_CALENDAR
    try:
        if _XSHG_CALENDAR is None:
            from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

            _XSHG_CALENDAR = get_xshg_calendar()
        _first, _last = _calendar_bounds(_XSHG_CALENDAR)
        if (_first is not None and n.date() < _first) or (_last is not None and n.date() > _last):
            _warn_calendar_out_of_range(n.date(), _first, _last)
            return False
        import pandas as _pd

        return bool(_XSHG_CALENDAR.is_session(_pd.Timestamp(n.date())))
    except Exception:
        global _STRICT_DEGRADE_WARNED
        if not _STRICT_DEGRADE_WARNED:
            # 审计 P3-5 (2026-08-29): strict 降级 = 拒触发实盘条件单, 日历故障
            # 窗口必须有可观测告警; 进程内仅告警一次, 防日历持久故障时刷屏
            logger.warning(
                "is_trading_day_strict: 交易日历不可用, 降级为 fail-closed 拒触发（本进程仅告警一次）",
                exc_info=True,
            )
            _STRICT_DEGRADE_WARNED = True
        else:
            logger.debug(
                "is_trading_day_strict: 交易日历不可用, 降级为 fail-closed 拒触发",
                exc_info=True,
            )
        return False


def next_trading_day(start: date, *, max_days: int = 15) -> date:
    """返回 ``start`` 之后（不含）最近的 A 股交易日.

    主路径：先确定性跳过周末（不依赖外部库），再对每个工作日候选经
    :func:`is_trading_day` 问 XSHG 交易日历剔除法定节假日（含调休延长段）；
    日历不可用时 ``is_trading_day`` fail-open，按工作日近似返回 —— 与历史
    weekday 兜底行为一致，绝不抛出（盘前链等调用方零回归）。``max_days``
    内全部未命中时返回最后一个工作日候选（``max_days``≥2 时必为工作日；
    真实日历下 15 天连续非交易日不存在，仅防御性兜底）。

    越界期（ED-C21, 2026-09-22）：候选经 ``is_trading_day`` 的越界兜底近似裁决
    —— 会避开 ``MT_FALLBACK_HOLIDAYS`` 命中日（如元旦 2027-01-01），结果仍可能
    非"确认的交易日"（``_nav_result`` 打 WARNING 标记），强保证调用方须叠加
    ``is_trading_day_strict``。

    债-09 收敛（2026-08-29）：原「周末跳过的下一交易日近似」散落于
    ``intel/universe.py`` / ``execution/overnight_orders.py`` /
    ``intel/pools_ui.py`` 等多处，统一委托本函数。
    """
    d = start
    candidate = start
    for _ in range(max_days):
        d += timedelta(days=1)
        if d.weekday() >= 5:
            continue
        candidate = d
        try:
            if is_trading_day(datetime(d.year, d.month, d.day, 12, 0, tzinfo=_CN_TZ)):
                return _nav_result(d)
        except Exception:
            # 日历查询异常与 fail-open 同向: 按工作日近似返回该候选 (绝不抛出,
            # 与历史 pools_ui「日历不可用按工作日计」降级契约一致)
            logger.debug("next_trading_day: 交易日历查询异常, 按工作日近似返回", exc_info=True)
            return _nav_result(d)
    return _nav_result(candidate)


def carry_over_deadline(business_day: date) -> datetime:
    """同一交易日产物的正常完成界限 = 下一交易日 09:15（2026-11-30 用户裁决）.

    业务日 D 的池产物只要在 ``next_trading_day(D)`` 的 09:15 前完成落盘并通过既有
    质量与消费校验，就按正常产出验收，不标补派/迟到；超过该时点才按补救处理。
    本函数是这一口径的唯一算术入口，调度、人工批复与批入口共用。
    """
    return datetime.combine(next_trading_day(business_day), dt_time(9, 15), _CN_TZ)


def add_trading_days(start: date, n: int) -> date:
    """``start`` 之后第 ``n`` 个交易日 (单步委托 :func:`next_trading_day`).

    权威家收敛 (st 审计 B07, 2026-09-12): ``intel/lt/cli.py`` 曾自带一份同语义实现,
    ``intel/st/exits.py`` 因此跨泳道 import 他泳道 CLI (B-B01-1 依赖方向异味)。
    本函数为该口径的共享家, lt 侧改为别名 import 保持旧路径可用。
    """
    d = start
    for _ in range(n):
        d = next_trading_day(d, max_days=20)
    return d


def previous_trading_day(start: date, *, max_days: int = 15) -> date:
    """返回 ``start`` 之前（不含）最近的 A 股交易日（:func:`next_trading_day` 的镜像）."""
    d = start
    candidate = start
    for _ in range(max_days):
        d -= timedelta(days=1)
        if d.weekday() >= 5:
            continue
        candidate = d
        try:
            if is_trading_day(datetime(d.year, d.month, d.day, 12, 0, tzinfo=_CN_TZ)):
                return _nav_result(d)
        except Exception:
            logger.debug("previous_trading_day: 交易日历查询异常, 按工作日近似返回", exc_info=True)
            return _nav_result(d)
    return _nav_result(candidate)


__all__ = [
    "SessionPhase",
    "calendar_degraded_for",
    "can_cancel_now",
    "can_submit_now",
    "cb_effective_price_range",
    "cb_intraday_halt_info",
    "cb_is_listing_day",
    "current_phase",
    "fallback_holidays",
    "is_call_auction",
    "is_continuous_session",
    "is_convertible_bond",
    "is_trading_day",
    "is_trading_day_strict",
    "next_trading_day",
    "previous_trading_day",
]


def is_convertible_bond(instrument_id: str) -> bool:
    """判断是否为可转债（基于证券代码前两位）.

    上海：110xxx-119xxx (沪市可转债)
    深圳：120xxx-129xxx (深市可转债)
    创业板：13xxxx (创业板可转债)

    系统中"是否可转债"判定的**唯一权威源**.``backtest_cb_rules`` 等模块
    通过本函数判定，避免硬编码代码段重复.若未来 CB 代码段扩充（新增前缀），
    仅需修改本函数.
    """
    code = str(instrument_id).split(".")[0]
    return code[:2] in ("11", "12", "13")


_CB_LISTING_DAY_CACHE: dict[str, tuple[datetime, bool]] = {}
# J-2 (audit 2026-08-15): 查询失败的负缓存短 TTL —— akshare 瞬时故障时不把
# 「非上市首日」钉死一整天, TTL 过期自动重试。成功判定仍入主缓存、有效至次日。
_CB_LISTING_DAY_FAIL_CACHE: dict[str, datetime] = {}
_CB_LISTING_DAY_FAIL_CACHE_TTL_SECONDS = 300.0


def cb_is_listing_day(instrument_id: str) -> bool:
    """判断是否为可转债上市首日.

    基于 akshare 数据判断.成功判定的结果缓存至次日;查询失败走短 TTL 负缓存
    (``_CB_LISTING_DAY_FAIL_CACHE``), 到期自动重试 —— 上市首日当天的瞬时
    查询故障不再把首日 ±30% 带宽错误降级为 ±20% 一整天 (J-2, 2026-08-15).

    Returns
    -------
    bool
        True 表示今日为该可转债上市首日.
    """
    today = datetime.now(_CN_TZ).date()
    cached = _CB_LISTING_DAY_CACHE.get(instrument_id)
    if cached is not None and cached[0].date() == today:
        return cached[1]

    failed_at = _CB_LISTING_DAY_FAIL_CACHE.get(instrument_id)
    if failed_at is not None and failed_at.date() == today:
        elapsed = (datetime.now(_CN_TZ) - failed_at).total_seconds()
        if elapsed < _CB_LISTING_DAY_FAIL_CACHE_TTL_SECONDS:
            return False

    try:
        import akshare as ak

        instrument_id_str = str(instrument_id)
        code = instrument_id_str.split(".")[0]
        df = ak.bond_cb_jsl()
        # 列名漂移修复 (2026-10-15, SB5-9 同根): akshare bond_cb_jsl() 的代码列名
        # 随数据源版本变化 (bond_code / cb_code / 代码 ...)。旧实现
        # ``df.get("bond_code")`` 列缺失时返回 None, ``None == code`` 得 Python
        # bool False, 随后 ``False.any()`` 抛 AttributeError 被宽 except 吞掉 →
        # 静默返回 False(仅 debug 日志) → 上市首日 ±30% 带宽被错误降级为 ±20% 一整天。
        # 改为显式列判定, 缺列时按候选列解析并对未命中告警, 不再静默。
        mask = df["bond_code"] == code if "bond_code" in df.columns else None
        if mask is None or not mask.any():
            alt_col = next((c for c in df.columns if "cb_code" in c or "代码" in c), None)
            if alt_col is not None:
                mask = df[alt_col] == code
        if mask is not None and mask.any():
            row = df[mask].iloc[0]
            list_date_str = str(
                row.get("list_dt") or row.get("上市时间") or row.get("list_date") or ""
            )
            if list_date_str:
                list_date = (
                    datetime.strptime(list_date_str[:10], "%Y-%m-%d").replace(tzinfo=_CN_TZ).date()
                )
                result = list_date == today
                _CB_LISTING_DAY_CACHE[instrument_id] = (datetime.now(_CN_TZ), result)
                return result
        else:
            logger.warning(
                "可转债上市首日查询未匹配到代码 %s (akshare columns=%s)", code, list(df.columns)
            )
    except Exception as e:
        logger.debug("可转债上市首日查询失败: instrument=%s error=%s", instrument_id, e)

    _CB_LISTING_DAY_FAIL_CACHE[instrument_id] = datetime.now(_CN_TZ)
    return False


def cb_effective_price_range(
    instrument_id: str,
    reference_price: float,
    now: datetime | None = None,
) -> tuple[float, float, float]:
    """返回可转债有效委托价格范围（下限, 上限, 涨幅上限百分比）.

    沪深规则：
    - 正常交易日：±20%
    - 深市上市首日：±30%
    - 科创板转债上市首日：±30%
    - 尾盘复牌集合竞价区间根据当时情况动态（此处返回保守的 ±20%）

    Parameters
    ----------
    instrument_id : str
        可转债代码.
    reference_price : float
        开盘参考价（前收盘价）.
    now : datetime | None
        当前时间.

    Returns
    -------
    (lower_limit, upper_limit, cap_pct)
        lower_limit: 有效委托价格下限
        upper_limit: 有效委托价格上限
        cap_pct: 涨幅上限百分比（用于价格保护计算）
    """
    is_listing = cb_is_listing_day(instrument_id)
    cap_pct = 0.30 if is_listing else 0.20
    lower = reference_price * (1.0 - cap_pct)
    upper = reference_price * (1.0 + cap_pct)
    return (round(lower, 3), round(upper, 3), cap_pct)


def cb_intraday_halt_info(
    instrument_id: str,
    last_price: float,
    prev_close: float,
    upper_limit: float,
    lower_limit: float,
) -> str:
    """判断可转债是否处于/即将进入盘中临停状态.

    临停规则（沪深统一）：
    - 涨跌至 ±20%：临停 30 分钟
    - 涨跌至 ±30%：临停至 14:57
    - 临停期间可撤单，不可下单（具体以交易所公告为准）

    Returns
    -------
    str
        "normal" - 正常交易
        "halt_30min" - 触发 ±20% 临停（30分钟）
        "halt_to_close" - 触发 ±30% 临停（至 14:57）
    """
    ref = prev_close if prev_close > 0 else (upper_limit + lower_limit) / 2.0
    if ref <= 0:
        return "normal"

    change_pct_abs = abs((last_price - ref) / ref)
    if change_pct_abs >= 0.30:
        return "halt_to_close"
    if change_pct_abs >= 0.20:
        return "halt_30min"
    return "normal"


# ── A 股交易时段（布尔 + 状态名）──────────────────────────────────────────
# 2026-09-24 单源化：本函数原在 `adapters/xtquant/xtdata_client.py` 与
# `ai_tools/tools/market_data.py` **各有一份**（R3-D3 时为消除跨层依赖而下沉为
# 适配器本地工具，但保留了两份）。两份**边界与 state 字符串逐字相同**，
# 已核常量一致（09:30–11:30 / 13:00–15:00；集合竞价 09:15–09:30；收盘后至 15:30）。
# 现下沉到本模块（两处**本已**都从 `my_trader_pkg.market.trading_session` 取
# `is_trading_day`）⇒ 既消除重复，又不引入任何跨层依赖。
# 语义与 state 名**逐字保留**（消费方依赖 `morning_session` 等字面量）。
_A_SHARE_MORNING_OPEN_SEC = 9 * 3600 + 30 * 60
_A_SHARE_MORNING_CLOSE_SEC = 11 * 3600 + 30 * 60
_A_SHARE_AUCTION_OPEN_SEC = 9 * 3600 + 15 * 60
_A_SHARE_AUCTION_CLOSE_SEC = 9 * 3600 + 30 * 60
_A_SHARE_AFTERNOON_OPEN_SEC = 13 * 3600
_A_SHARE_AFTERNOON_CLOSE_SEC = 15 * 3600
_A_SHARE_POST_CLOSE_SEC = 15 * 3600 + 30 * 60


def is_a_share_trading_session(now: datetime) -> tuple[bool, str]:
    """A 股交易时段启发式判断: 周末非交易; 09:30–11:30 / 13:00–15:00.

    交易日判定接入 XSHG 日历（含节假日/调休补班）；日历不可用 fail-open 按工作日近似。
    调用方应配合实际行情时间戳使用。

    Returns
    -------
    tuple[bool, str]
        ``(是否连续竞价时段, 状态名)``；状态名取值：
        ``morning_session`` / ``afternoon_session`` / ``pre_open_auction`` /
        ``post_close_settle`` / ``closed`` / ``weekend``。
    """
    if not is_trading_day(now):  # 周末/法定节假日
        return False, "weekend"
    now_seconds = now.hour * 3600 + now.minute * 60 + now.second
    is_morning_open = _A_SHARE_MORNING_OPEN_SEC <= now_seconds <= _A_SHARE_MORNING_CLOSE_SEC
    is_afternoon_open = _A_SHARE_AFTERNOON_OPEN_SEC <= now_seconds <= _A_SHARE_AFTERNOON_CLOSE_SEC
    if is_morning_open:
        return True, "morning_session"
    if is_afternoon_open:
        return True, "afternoon_session"
    if _A_SHARE_AUCTION_OPEN_SEC <= now_seconds < _A_SHARE_AUCTION_CLOSE_SEC:
        return False, "pre_open_auction"
    if _A_SHARE_AFTERNOON_CLOSE_SEC < now_seconds <= _A_SHARE_POST_CLOSE_SEC:
        return False, "post_close_settle"
    return False, "closed"
