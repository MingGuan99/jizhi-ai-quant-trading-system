"""历史业务日的只读取数视图（xtdata 兼容面），供既有构造器直接复用（2026-11-19）。

本模块只做「把一次 xtdata 捕获映射成既有构造器认识的形状」，不重算任何业务口径：

- 日期一律由 ``time`` 毫秒在 ``CN_TZ`` 归一（``read_daily_frames`` 的唯一口径），
  不读 SDK 索引标签 —— 宿主时区在 UTC 以西时标签会整体前移一天；
- ``codes`` 是**官方全量范围**：某个代码没有真实 bar 仍留在覆盖率分母里，
  不得因为「取不到帧」把范围悄悄缩小成已返回的那批；
- 空面（无清单 / 无日历 / 无任何日线）一律抛 ``HistoricalDayPackError``，由入口层
  fail-closed 拒封，不返回空壳让下游当「该日无行情」。
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.lakehouse.daily_history import VALUES, normalize

from .daily_aux_inputs import (
    DOMAIN_SAMPLE_SIZE,
    INSTRUMENT_DETAIL_DOMAIN_RULE,
    parse_expire_date,
    parse_open_date,
)
from .historical_day_errors import (
    ERR_CALENDAR_INSUFFICIENT,
    ERR_CALENDAR_MISSING,
    ERR_CAPTURE_EMPTY,
    ERR_DAILY_WINDOW_INVALID,
    ERR_SCOPE_EMPTY,
    HistoricalDayPackError,
)

#: 官方日历**最小**回看自然日数（须覆盖 index_daily 的 274 交易日窗口）。
CALENDAR_LOOKBACK_DAYS = 560
#: A 股最早真实交易日（上交所 1990-12-19）；再早的日子不请求、不伪造。
CALENDAR_HISTORY_FLOOR = dt.date(1990, 12, 19)
#: 日历窗口理由：回看到全部标的 ``OpenDate`` 最小值（历史日包默认口径）。
CALENDAR_REASON_LISTING = "covers_earliest_instrument_open_date"
#: 上市日早于 A 股真实历史起点的占位值 (如 19700101) 最多隔离几只仍可封包；
#: 超限说明元信息整体异常，仍失败闭合 (UP-N11，2026-11-27 301661.SZ 现场)。
OPEN_DATE_ANOMALY_MAX = 10
#: 日历窗口理由：没有可用 ``OpenDate`` 时退回覆盖指数窗口的最小回看。
CALENDAR_REASON_MINIMUM = "minimum_lookback_for_index_window"
#: 动量因子所需的最少交易日数（250 日 RPS / 12-1）。
MOMENTUM_REQUIRED_TRADING_DAYS = 250
#: 日线回看**最小**自然日数：250 交易日动量在长假/停牌下需 >350 自然日，留到 400。
DAILY_MIN_LOOKBACK_DAYS = 400
#: 日线捕获默认回看自然日数：1700 ≈ 1128 交易日，覆盖 250 交易日动量 + lt_core 的
#: 726 根 PE 3 年分位门槛与 1100 根回撤峰窗口（ARC-02c，2026-11-30）。
#: **只用于历史回补腿**：历史日包由人工/研究入口按需封存（非每日盘后批），加深
#: 成本（stock_daily 约 330→1128 根/票，外推 ~1.1GB/日、序列化 ~2min/日）只发生在
#: 回补时；盘后日批不在此路径，仍封 22 根/票 + ``deep_window_ref`` 引用全深快照。
#: 旧值 500（≈330 交易日）会被 ARC-02b 的短窗闸正确拒绝，历史 lt_core 不可达。
DAILY_LOOKBACK_DAYS = 1700
#: 日线窗口理由：支撑 lt/mt/ms 历史重建的长周期动量与资金流因子。
DAILY_REASON_LONG_HORIZON = "covers_long_horizon_momentum_and_flow_factors"

#: 成员域裁剪规则常量实家在 :mod:`daily_aux_inputs`（成员面组装的唯一实现），
#: 这里只导入复用并继续从本模块导出，避免两份口径漂移。2026-11-19 现场：明细
#: 捕获原按「当日全市场清单」取域，只要有一只次新股（``OpenDate > 业务日``）就让
#: 整份 instrument_detail 被 ``ValueError`` 判 BLOCKED，历史日包明细恒缺席。
#: 捕获清单/收据里样例上限 ``DOMAIN_SAMPLE_SIZE`` 实家在 :mod:`daily_aux_inputs`，
#: 这里只导入复用（排除清单与域不一致样例共用；完整计数另记）。


def validate_daily_lookback_days(value: Any) -> int:
    """日线回看自然日数必须是正整数；非法值 fail-closed，不静默落回浅窗口。"""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise HistoricalDayPackError(
            ERR_DAILY_WINDOW_INVALID,
            f"日线回看自然日数必须为正整数，收到 {value!r}（禁止静默降级成浅窗口）",
            details={"daily_lookback_days": repr(value)},
        )
    return value


def parse_day_text(text: str) -> dt.date | None:
    """``YYYYMMDD`` / ``YYYY-MM-DD`` → date；空串返回 None（窗口缺省语义）。"""
    raw = str(text or "").strip()
    compact = raw.replace("-", "")
    if len(compact) != 8 or not compact.isdigit():
        return None
    parsed: dt.date | None = None
    try:
        parsed = dt.date(int(compact[:4]), int(compact[4:6]), int(compact[6:]))
    except ValueError:
        # 非法窗口文本按「未给边界」处理；非法日期不猜、不回落成今天。
        parsed = None
    return parsed


def trim_membership(
    details: Mapping[str, Any], codes: Sequence[str], day: dt.date
) -> tuple[list[str], list[dict[str, str]], list[dict[str, str]], dict[str, int]]:
    """按业务日裁剪标的域，返回 ``(域内代码, 次新股排除清单, 退市排除清单, 计数)``。

    **排除条件（与明细投影同一份域规则）**：

    1. ``OpenDate`` 可解析且晚于业务日 ⇒ 业务日尚未上市，排除并计数；
    2. ``ExpireDate`` 可判定且早于业务日 ⇒ 业务日已退市，排除并计数；
       哨兵（``99999999``）/伪日期（``10011011`` 等）按「退市日未知」处理，不排除。

    ``OpenDate`` 缺失（空串/None）或非法（解析不出日期）一律**保留在域内**，交给
    既有消费合同处置：缺失沿用 ``metadata_missing=["OpenDate"]`` 的未知上市日合同，
    非法仍由 ``build_daily_aux_inputs`` fail-closed 抛错。裁剪规则不得把坏元信息
    洗成「未上市」而静默放行，也不得因本修法放宽任何既有拒绝。

    被排除的标的**不是静默丢弃**：两份清单与计数写进 ``capture.json``/收据/包 scope
    的 ``excluded_new_listing_*`` / ``excluded_delisted_*``，可逐日审计复算。
    """
    domain: list[str] = []
    excluded_new: list[dict[str, str]] = []
    excluded_delisted: list[dict[str, str]] = []
    delist_known = 0
    for symbol in codes:
        info = details.get(symbol) or {}
        try:
            opened = parse_open_date(symbol, info.get("OpenDate"))
        except ValueError:
            # 非法元信息留在域内，由既有明细投影继续 fail-closed 拒绝；裁剪不接管
            # 拒绝，也不把它洗成「未上市」而排除。
            domain.append(symbol)
            continue
        if opened is not None and opened > day:
            excluded_new.append({"symbol": symbol, "open_date": opened.isoformat()})
            continue
        expired = parse_expire_date(symbol, info.get("ExpireDate"))
        if expired is not None:
            delist_known += 1
            if expired < day:
                excluded_delisted.append({"symbol": symbol, "expire_date": expired.isoformat()})
                continue
        domain.append(symbol)
    return domain, excluded_new, excluded_delisted, {"delist_date_known_n": delist_known}


def split_new_listings(
    details: Mapping[str, Any], codes: Sequence[str], day: dt.date
) -> tuple[list[str], list[dict[str, str]]]:
    """兼容薄包装：只返回 ``(域内代码, 次新股清单)``（退市清单见 :func:`trim_membership`）。"""
    domain, excluded_new, _excluded_delisted, _counts = trim_membership(details, codes, day)
    return domain, excluded_new


def cn_days_from_ms(values: Any) -> list[str]:
    """毫秒时间戳序列 → 中国交易日 ``YYYYMMDD``（升序去重）。"""
    import pandas as pd

    if not values:
        return []
    stamps = pd.to_datetime(list(values), unit="ms", utc=True, errors="coerce")
    if bool(stamps.isna().any()):
        raise ValueError("交易日历含非法毫秒时间戳")
    days = stamps.tz_convert(CN_TZ).strftime("%Y%m%d")
    return sorted({str(day) for day in days})


class CapturedMarketDay:
    """本次捕获的原件只读视图（xtdata 兼容面）。

    形状与既有消费点一致：``get_market_data_ex`` 返回以业务日 ``DatetimeIndex``
    为索引、只含被请求列的帧；``get_instrument_detail`` 返回原始明细 dict。
    """

    def __init__(
        self,
        *,
        business_day: dt.date,
        codes: Sequence[str],
        frames: Mapping[str, Any],
        details: Mapping[str, Any],
        calendars: Mapping[str, Any],
        evidence: dict[str, Any],
        official_codes: Sequence[str] | None = None,
        excluded_new_listings: Sequence[Mapping[str, str]] = (),
        excluded_delisted: Sequence[Mapping[str, str]] = (),
        delist_date_known_n: int = 0,
    ) -> None:
        self.business_day = business_day
        self.today = business_day
        # ``codes`` = 按业务日裁剪后的**当日应有成员**（覆盖率分母）；
        # ``official_codes`` = 今日官方名册（含业务日之后上市的标的，只作对照）。
        self.codes = [str(symbol) for symbol in codes]
        self.official_codes = (
            [str(symbol) for symbol in official_codes]
            if official_codes is not None
            else list(self.codes)
        )
        self.official_universe_n = len(self.official_codes)
        self.excluded_new_listings = [dict(item) for item in excluded_new_listings]
        self.excluded_delisted = [dict(item) for item in excluded_delisted]
        self.delist_date_known_n = int(delist_date_known_n)
        self.frames = dict(frames)
        self.details = {symbol: dict(value) for symbol, value in details.items()}
        self.calendars = {market: dict(value) for market, value in calendars.items()}
        self.evidence = evidence

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        if sector != "沪深A股":
            raise ValueError("历史日包只声明沪深A股清单")
        return list(self.codes)

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        return dict(self.details.get(str(symbol)) or {})

    def get_trading_dates(
        self, market: str, start_time: str = "", end_time: str = "", count: int = -1
    ) -> list[int]:
        calendar = self.calendars.get(market)
        if not isinstance(calendar, dict) or not isinstance(calendar.get("dates"), list):
            raise ValueError(f"历史日包未声明 {market} 官方日历")
        if type(count) is not int or count < -1:
            raise ValueError("交易日 count 非法")
        days = [str(value) for value in calendar["dates"]]
        lower, upper = parse_day_text(start_time), parse_day_text(end_time)
        if lower is not None:
            days = [day for day in days if dt.date.fromisoformat(day) >= lower]
        if upper is not None:
            days = [day for day in days if dt.date.fromisoformat(day) <= upper]
        if count > 0:
            days = days[-count:]
        return [
            int(
                dt.datetime.combine(dt.date.fromisoformat(day), dt.time())
                .replace(tzinfo=CN_TZ)
                .timestamp()
                * 1000
            )
            for day in days
        ]

    def get_market_data_ex(
        self,
        field_list: list[str] | None = None,
        stock_list: list[str] | None = None,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, Any]:
        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise ValueError("历史日包只提供不复权、无填充的真实日线")
        if type(count) is not int or count < -1:
            raise ValueError("历史日包日线 count 非法")
        fields = list(field_list or VALUES)
        unknown = set(fields) - set(VALUES)
        if unknown:
            raise ValueError(f"历史日包日线字段非法: {sorted(unknown)}")
        lower, upper = parse_day_text(start_time), parse_day_text(end_time)
        upper = upper or self.business_day
        if upper > self.business_day:
            raise ValueError("历史日包日线请求越过业务日")
        if lower is not None and lower > upper:
            raise ValueError("历史日包日线窗口冲突")
        output: dict[str, Any] = {}
        for symbol in stock_list or []:
            frame = self.frames.get(str(symbol))
            if frame is None or len(frame) == 0:
                continue
            keys = [value.date() for value in frame.index]
            mask = [(lower is None or key >= lower) and key <= upper for key in keys]
            selected = frame.loc[mask, [field for field in fields if field in frame.columns]]
            if count > 0:
                selected = selected.tail(count)
            output[str(symbol)] = selected.copy()
        return output


def normalize_frames(raw: Mapping[str, Any]) -> dict[str, Any]:
    """``read_daily_frames`` 的紧凑字符串索引 → ``DatetimeIndex``（构造器要求）。"""
    import pandas as pd

    frames: dict[str, Any] = {}
    for symbol, frame in raw.items():
        if frame is None or len(frame) == 0:
            continue
        data = frame.copy()
        data.index = pd.to_datetime([str(value) for value in data.index], format="%Y%m%d")
        frames[str(symbol)] = data.sort_index()
    return frames


def _listing_bounds(
    details: Mapping[str, Any], codes: Sequence[str], day: dt.date
) -> tuple[dt.date | None, int, int]:
    """全部标的 ``OpenDate`` 最小值 + 不可解析数 + 早于日历下界数。

    ``OpenDate`` 是 SDK 官方合约元信息（与 ``UniversePackAdapter`` 消费的同字段），
    这里只做**窗口边界**推导，不参与任何可投域判定。晚于目标业务日的 OpenDate
    （未上市/坏元信息）不参与下界推导；日历下界统一夹到 A 股真实历史起点。
    """
    earliest: dt.date | None = None
    unknown = 0
    before_floor = 0
    for symbol in codes:
        raw = str((details.get(symbol) or {}).get("OpenDate") or "").strip()
        parsed = parse_day_text(raw)
        if parsed is None:
            unknown += 1
            continue
        if parsed > day:
            continue
        if parsed < CALENDAR_HISTORY_FLOOR:
            parsed = CALENDAR_HISTORY_FLOOR
            before_floor += 1
        if earliest is None or parsed < earliest:
            earliest = parsed
    return earliest, unknown, before_floor


def official_calendars(
    xtdata: Any, day: dt.date, *, start: dt.date | None = None
) -> tuple[dict[str, Any], dt.date]:
    """SDK 交易日历 → 包内官方日历（SH/SZ）；目标日必须是当日末根交易。

    回看起点默认 560 自然日（覆盖指数 274 交易日窗口）；历史日包显式给
    ``start``（全部标的 ``OpenDate`` 最小值）时按该起点取，绝不截断到默认窗口 ——
    早于窗口起点的 IPO 会因上市日历缺起点被判 ``detail_missing``。
    返回 ``(calendars, requested_start)``，实际首日由 ``capture_market_day``
    与请求起点对账后写进收据。
    """
    requested = max(
        start or (day - dt.timedelta(days=CALENDAR_LOOKBACK_DAYS)), CALENDAR_HISTORY_FLOOR
    )
    start_text = requested.strftime("%Y%m%d")
    end = day.strftime("%Y%m%d")
    calendars: dict[str, Any] = {}
    for exchange in ("SH", "SZ"):
        days = cn_days_from_ms(
            xtdata.get_trading_dates(exchange, start_time=start_text, end_time=end)
        )
        if not days or days[-1] != end:
            raise HistoricalDayPackError(
                ERR_CALENDAR_MISSING,
                f"{exchange} 官方交易日历不以目标业务日 {end} 收束，无法封存历史日包",
                details={"market": exchange, "last": days[-1] if days else "", "expected": end},
            )
        calendars[exchange] = {"dates": days}
    return calendars, requested


def _calendar_listing_gaps(
    details: Mapping[str, Any],
    codes: Sequence[str],
    calendars: Mapping[str, Any],
    day: dt.date,
) -> tuple[list[str], int]:
    """日历未覆盖其 ``OpenDate`` 的标的（按市场首日判）+ 无法解析上市日的数量。

    上市日早于 ``CALENDAR_HISTORY_FLOOR`` (A 股首个真实交易日) 的值不可能是真实上市日，
    属元信息占位 (UP-N11)：任何官方日历都覆盖不了它，不算日历缺口，由
    :func:`_open_date_anomalies` 单独隔离披露。晚于该下界却仍早于日历首日才是窗口缺口。
    """
    first_days = {
        market: dt.date.fromisoformat(value["dates"][0])
        for market, value in calendars.items()
        if value.get("dates")
    }
    gaps: list[str] = []
    unknown = 0
    for symbol in codes:
        raw = str((details.get(symbol) or {}).get("OpenDate") or "").strip()
        parsed = parse_day_text(raw)
        if parsed is None:
            unknown += 1
            continue
        if parsed > day:
            continue
        market = symbol.rsplit(".", 1)[-1].upper()
        if parsed < CALENDAR_HISTORY_FLOOR:
            continue
        if market in first_days and parsed < first_days[market]:
            gaps.append(symbol)
    return gaps, unknown


def _open_date_anomalies(
    details: Mapping[str, Any], codes: Sequence[str], day: dt.date
) -> list[dict[str, str]]:
    """``OpenDate`` 可解析却早于 A 股真实历史起点的标的（占位值），保留原始值留证。"""
    found: list[dict[str, str]] = []
    for symbol in codes:
        raw = str((details.get(symbol) or {}).get("OpenDate") or "").strip()
        parsed = parse_day_text(raw)
        if parsed is not None and parsed <= day and parsed < CALENDAR_HISTORY_FLOOR:
            found.append({"code": symbol, "open_date_raw": raw})
    return found


def _calendar_trading_days(
    calendars: Mapping[str, Any], lower: dt.date, upper: dt.date
) -> list[dt.date]:
    """官方日历（SH/SZ 并集）落在 ``[lower, upper]`` 的真实交易日，升序去重。"""
    days: set[dt.date] = set()
    for value in calendars.values():
        for day_text in value.get("dates") or ():
            parsed = dt.date.fromisoformat(str(day_text))
            if lower <= parsed <= upper:
                days.add(parsed)
    return sorted(days)


def _depth_covered_count(
    frames: Mapping[str, Any],
    domain: set[str],
    trading_days: Mapping[str, set[dt.date]],
    day: dt.date,
) -> int:
    """有限批复用封包校验；异常才拆分，重复日期整体排除。"""
    import pandas as pd

    candidates: list[Any] = []
    for symbol in domain:
        frame = frames.get(symbol)
        if frame is None or len(frame) < MOMENTUM_REQUIRED_TRADING_DAYS:
            continue
        if not set(VALUES).issubset(frame.columns):
            continue
        market = symbol.rsplit(".", 1)[-1]
        dates = frame.index.date
        eligible = pd.Index(dates).isin(trading_days.get(market, set())) & ~frame.index.duplicated(
            keep=False
        )
        data = frame.loc[eligible, VALUES].dropna()
        prices = data[["low", "open", "high", "close"]].apply(pd.to_numeric, errors="coerce")
        valid_ohlc = (
            (prices.low <= prices.open)
            & (prices.open <= prices.high)
            & (prices.low <= prices.close)
            & (prices.close <= prices.high)
        )
        data = data.loc[valid_ohlc]
        if len(data) < MOMENTUM_REQUIRED_TRADING_DAYS:
            continue
        data = data.copy()
        data["stock_code"] = symbol
        data["business_date"] = data.index.strftime("%Y%m%d")
        candidates.append(data)

    def valid_row_count(rows: Any) -> int:
        if rows.empty:
            return 0
        try:
            normalize(rows, symbols=set(rows["stock_code"]), cutoff=day)
        except (ValueError, TypeError, OverflowError):
            if len(rows) == 1:
                return 0
            middle = len(rows) // 2
            return valid_row_count(rows.iloc[:middle]) + valid_row_count(rows.iloc[middle:])
        return len(rows)

    def valid_counts(rows: Any) -> dict[str, int]:
        if rows.empty:
            return {}
        try:
            normalize(rows, symbols=set(rows["stock_code"]), cutoff=day)
        except (ValueError, TypeError, OverflowError):
            symbols = rows["stock_code"].unique()
            if len(symbols) > 1:
                midpoint = len(symbols) // 2
                left = rows["stock_code"].isin(symbols[:midpoint])
                return valid_counts(rows.loc[left]) | valid_counts(rows.loc[~left])
            if len(rows) <= MOMENTUM_REQUIRED_TRADING_DAYS:
                # 日期已去重；任何一行无效便不可能满足最小深度。
                return {}
            return {str(symbols[0]): valid_row_count(rows)}
        return rows.groupby("stock_code", sort=False).size().to_dict()

    counts: dict[str, int] = {}
    for start in range(0, len(candidates), 50):
        batch = pd.concat(candidates[start : start + 50])
        counts.update(valid_counts(batch))
    return sum(count >= MOMENTUM_REQUIRED_TRADING_DAYS for count in counts.values())


def _daily_window(
    frames: Mapping[str, Any],
    calendars: Mapping[str, Any],
    day: dt.date,
    *,
    requested_start: dt.date,
    lookback_days: int,
    domain_codes: Sequence[str],
) -> dict[str, Any]:
    """实际可得日线窗口 + 动量深度对账（请求窗口被 xtdata 深度截断时记 ``shortfall``）。

    ``shortfall`` 的判据是**请求窗口的首个真实交易日早于实际最早 bar**：只有这种
    「请求比可取深度更早」才算输入深度不足，不能因为请求起点落在周末就误报。
    """
    requested_days = _calendar_trading_days(calendars, requested_start, day)
    first_bars = [frame.index[0].date() for frame in frames.values() if len(frame)]
    actual_start = min(first_bars) if first_bars else requested_start
    actual_days = _calendar_trading_days(calendars, actual_start, day)
    symbol_days = [len(frame) for frame in frames.values() if len(frame)]
    max_symbol_days = max(symbol_days) if symbol_days else 0
    depth_n = sum(1 for value in symbol_days if value >= MOMENTUM_REQUIRED_TRADING_DAYS)
    sufficient = len(actual_days) >= MOMENTUM_REQUIRED_TRADING_DAYS and (
        max_symbol_days >= MOMENTUM_REQUIRED_TRADING_DAYS
    )
    # 新覆盖口径只计请求窗口内官方交易日，重复 bar 不能冒充深度。
    domain = set(domain_codes)
    trading_days = {
        market: set(_calendar_trading_days({market: calendar}, requested_start, day))
        for market, calendar in calendars.items()
        if market in {"SH", "SZ"}
    }
    covered = _depth_covered_count(frames, domain, trading_days, day)
    requested_first = requested_days[0] if requested_days else requested_start
    shortfall: dict[str, Any] | None = None
    if actual_start > requested_first:
        shortfall = {
            "kind": "daily_history_depth",
            "requested_start": requested_start.isoformat(),
            "actual_start": actual_start.isoformat(),
            "requested_lookback_days": lookback_days,
            "actual_lookback_days": (day - actual_start).days,
            "missing_lookback_days": (actual_start - requested_start).days,
            "requested_calendar_days": len(requested_days),
            "available_calendar_days": len(actual_days),
            "lookback_actual": len(actual_days),
            "required_trading_days": MOMENTUM_REQUIRED_TRADING_DAYS,
            "max_symbol_trading_days": max_symbol_days,
            "sufficient_for_momentum": sufficient,
            "degraded_rule": "按实际可得数据降级并留痕，不整日拒绝",
            "source": "min(frame.index[0].date()) over captured symbols",
        }
    return {
        "start": actual_start.isoformat(),
        "end": day.strftime("%Y%m%d"),
        "requested_start": requested_start.isoformat(),
        "reason": DAILY_REASON_LONG_HORIZON,
        "lookback_days": (day - actual_start).days,
        "requested_lookback_days": lookback_days,
        "actual_lookback_days": (day - actual_start).days,
        # ``lookback_actual`` = 实际可得的**交易日**数（动量窗口的真正口径）；
        # ``requested_calendar_days`` 是请求窗口内的交易日数。两者不等即降级，
        # 降级只留痕（lookback_degraded / shortfall），不因窗口不足整日拒封。
        "lookback_actual": len(actual_days),
        "lookback_actual_trading_days": len(actual_days),
        "lookback_actual_calendar_days": (day - actual_start).days,
        "lookback_requested_trading_days": len(requested_days),
        "lookback_degraded": bool(shortfall),
        "lookback_degraded_reason": shortfall["kind"] if shortfall else None,
        "minimum_lookback_days": DAILY_MIN_LOOKBACK_DAYS,
        "below_minimum_lookback": lookback_days < DAILY_MIN_LOOKBACK_DAYS,
        "calendar_days": len(actual_days),
        "requested_calendar_days": len(requested_days),
        "required_trading_days": MOMENTUM_REQUIRED_TRADING_DAYS,
        "symbols_total_n": len(frames),
        "symbols_with_required_depth_n": depth_n,
        "depth_coverage_domain_n": len(domain),
        "depth_coverage_sufficient_n": covered,
        "depth_coverage_ratio": covered / len(domain) if domain else None,
        "max_symbol_trading_days": max_symbol_days,
        "sufficient_for_momentum": sufficient,
        "source": "min(frame.index[0].date()) over captured symbols",
        "shortfall": shortfall,
    }


def capture_market_day(
    xtdata: Any,
    day: dt.date,
    *,
    run_id: str,
    observed_at: dt.datetime,
    lookback_days: int = DAILY_LOOKBACK_DAYS,
) -> tuple[CapturedMarketDay, dict[str, Any]]:
    """按业务日一次性只读捕获全市场日线/明细/日历；空面一律 fail-closed。

    日历窗口按**全部标的 ``OpenDate`` 最小值**推导（不是固定 375/560 自然日）：
    早于窗口起点的 IPO 在消费端会被判 ``detail_missing``（2026-11-19 现场
    5102/5224），因此封包侧必须先把官方日历铺到上市日，再交给可投域筛选。
    实际窗口、请求起点与理由写进 ``capture_meta["calendar_window"]``，随
    ``capture.json``/收据/包 scope 一起固化。

    日线窗口默认回看 :data:`DAILY_LOOKBACK_DAYS` 自然日（1700，≈1128 交易日），
    覆盖 250 交易日动量与 lt_core 的 726 根 PE 3 年分位 / 1100 根峰窗口；
    ``lookback_days`` 可显式覆盖。实际可得
    窗口/请求窗口/动量深度写进 ``capture_meta["daily_window"]``；请求窗口早于
    xtdata 可取深度时另记 ``capture_meta["shortfall"]``，不静默降级。
    """
    lookback_days = validate_daily_lookback_days(lookback_days)
    raw_codes = xtdata.get_stock_list_in_sector("沪深A股") or []
    codes = [str(item).strip() for item in raw_codes if str(item).strip()]
    if not codes or len(set(codes)) != len(codes):
        raise HistoricalDayPackError(
            ERR_SCOPE_EMPTY,
            "SDK 沪深A股清单为空或重复，无法确定历史日全市场范围",
            details={"symbols_n": len(codes)},
        )
    # 明细先取：日历深度由上市日下界决定；不能等日历取完再回头补（那会先截断窗口）。
    details: dict[str, Any] = {}
    for symbol in codes:
        try:
            details[symbol] = dict(xtdata.get_instrument_detail(symbol) or {})
        except (TypeError, ValueError, KeyError):
            # 单只明细失败只留缺口（涨停档位按 10% 档，与既有 load_names 同口径）。
            details[symbol] = {}
    # 业务日裁剪：只有 OpenDate <= 业务日的标的才纳入 stock_daily / sector_members /
    # instrument_detail 的统一域。晚于业务日的次新股若留在域内，会让
    # ``build_daily_aux_inputs`` 整份拒收（2026-11-19 现场 688805.SH / 601091.SH）。
    domain_codes, excluded_new_listings, excluded_delisted, trim_counts = trim_membership(
        details, codes, day
    )
    if not domain_codes:
        raise HistoricalDayPackError(
            ERR_SCOPE_EMPTY,
            f"{day.isoformat()} 按业务日裁剪后没有任何已上市标的，拒绝封空包",
            details={
                "business_day": day.isoformat(),
                "official_symbols_n": len(codes),
                "excluded_new_listing_n": len(excluded_new_listings),
                "excluded_delisted_n": len(excluded_delisted),
            },
        )
    earliest_open, open_unknown_n, before_floor_n = _listing_bounds(details, domain_codes, day)
    calendars, requested_start = official_calendars(
        xtdata,
        day,
        start=earliest_open,
    )
    gaps, calendar_unknown_n = _calendar_listing_gaps(details, domain_codes, calendars, day)
    open_date_anomalies = _open_date_anomalies(details, domain_codes, day)
    if len(open_date_anomalies) > OPEN_DATE_ANOMALY_MAX:
        raise HistoricalDayPackError(
            ERR_CALENDAR_INSUFFICIENT,
            f"{len(open_date_anomalies)} 只标的上市日早于 {CALENDAR_HISTORY_FLOOR.isoformat()}，"
            "超过隔离上限，元信息整体异常，拒绝封包",
            details={
                "business_day": day.isoformat(),
                "open_date_anomaly_n": len(open_date_anomalies),
                "open_date_anomaly_max": OPEN_DATE_ANOMALY_MAX,
                "open_date_anomaly_sample": open_date_anomalies[:10],
            },
        )
    if gaps:
        raise HistoricalDayPackError(
            ERR_CALENDAR_INSUFFICIENT,
            f"官方日历未覆盖 {len(gaps)} 只标的的上市日，拒绝封出会被判 detail_missing 的历史包",
            details={
                "business_day": day.isoformat(),
                "requested_start": requested_start.isoformat(),
                "calendar_start": {
                    market: value["dates"][0] for market, value in calendars.items()
                },
                "earliest_open_date": earliest_open.isoformat() if earliest_open else None,
                "gap_symbols_n": len(gaps),
                "gap_symbols_sample": sorted(gaps)[:10],
                "open_date_unknown_n": calendar_unknown_n,
            },
        )
    requested_daily_start = day - dt.timedelta(days=lookback_days)
    start = requested_daily_start.strftime("%Y%m%d")
    raw_frames = read_daily_frames(
        xtdata,
        list(VALUES),
        domain_codes,
        period="1d",
        start_time=start,
        end_time=day.strftime("%Y%m%d"),
        count=-1,
        dividend_type="none",
        fill_data=False,
    )
    frames = normalize_frames(raw_frames)
    if not frames:
        raise HistoricalDayPackError(
            ERR_CAPTURE_EMPTY,
            f"xtdata 未返回 {day.isoformat()} 的任何真实日线，拒绝封空包",
            details={"symbols_n": len(domain_codes), "start": start},
        )
    evidence: dict[str, Any] = {
        "snapshot_id": run_id,
        "source_observed_at": observed_at.isoformat(),
        "source_cutoff": day.isoformat(),
        "producer_run_id": run_id,
        "metadata_captured_at": observed_at.isoformat(),
        "membership": "UNKNOWN",
        "input_sha256": "0" * 64,
    }
    view = CapturedMarketDay(
        business_day=day,
        codes=domain_codes,
        frames=frames,
        details=details,
        calendars=calendars,
        evidence=evidence,
        official_codes=codes,
        excluded_new_listings=excluded_new_listings,
        excluded_delisted=excluded_delisted,
        delist_date_known_n=trim_counts["delist_date_known_n"],
    )
    calendar_start = min(
        (dt.date.fromisoformat(value["dates"][0]) for value in calendars.values()),
        default=requested_start,
    )
    calendar_window = {
        "start": calendar_start.isoformat(),
        "end": day.strftime("%Y%m%d"),
        "requested_start": requested_start.isoformat(),
        "reason": CALENDAR_REASON_LISTING if earliest_open else CALENDAR_REASON_MINIMUM,
        "lookback_days": (day - calendar_start).days,
        "minimum_lookback_days": CALENDAR_LOOKBACK_DAYS,
        "earliest_open_date": earliest_open.isoformat() if earliest_open else None,
        "earliest_open_date_source": "instrument_detail.OpenDate",
        "open_date_unknown_n": open_unknown_n,
        "open_date_before_floor_n": before_floor_n,
        # 占位上市日单票隔离 (UP-N11)：仍留在域内，下游按 detail_missing 排除该票，
        # 这里保留代码与原始值；不补成默认上市日。
        "open_date_anomalies": open_date_anomalies,
        "calendar_days": {market: len(value["dates"]) for market, value in calendars.items()},
    }
    daily_window = _daily_window(
        frames,
        calendars,
        day,
        requested_start=requested_daily_start,
        lookback_days=lookback_days,
        domain_codes=domain_codes,
    )
    shortfall = daily_window["shortfall"]
    capture_meta = {
        "window": {
            # ``start`` 保持历史语义 = **请求**起点；实际可得起点见 ``actual_start``
            # 与 ``daily_window.start``（2026-11-19 扩窗留痕，不覆盖旧字段语义）。
            "start": start,
            "end": day.strftime("%Y%m%d"),
            "requested_start": start,
            "actual_start": daily_window["start"],
            "lookback_days": lookback_days,
            "reason": DAILY_REASON_LONG_HORIZON,
        },
        "daily_window": daily_window,
        "shortfall": shortfall,
        "calendar_window": calendar_window,
        "codes_expected_n": len(codes),
        "codes_in_domain_n": len(domain_codes),
        "codes_captured_n": len(frames),
        "details_n": sum(1 for value in details.values() if value),
        # 业务日裁剪留痕：被排除的次新股/已退市标的计数 + 样例（完整清单可能上百只，
        # 只封样例；计数与规则足以让审计复算，具体 OpenDate/ExpireDate 可从明细原件
        # 追溯）。**不是静默丢弃**：计数与今日名册数一起写进 capture.json/收据/包 scope。
        "instrument_detail_domain_rule": INSTRUMENT_DETAIL_DOMAIN_RULE,
        "official_universe_n": len(codes),
        "membership_expected_n": len(domain_codes),
        "excluded_new_listing_n": len(excluded_new_listings),
        "excluded_new_listing_sample": excluded_new_listings[:DOMAIN_SAMPLE_SIZE],
        "excluded_delisted_n": len(excluded_delisted),
        "excluded_delisted_sample": excluded_delisted[:DOMAIN_SAMPLE_SIZE],
        "delist_date_known_n": trim_counts["delist_date_known_n"],
        "calendar_days": calendar_window["calendar_days"],
    }
    return view, capture_meta


__all__ = [
    "CALENDAR_HISTORY_FLOOR",
    "CALENDAR_LOOKBACK_DAYS",
    "CALENDAR_REASON_LISTING",
    "CALENDAR_REASON_MINIMUM",
    "DAILY_LOOKBACK_DAYS",
    "DAILY_MIN_LOOKBACK_DAYS",
    "DAILY_REASON_LONG_HORIZON",
    "DOMAIN_SAMPLE_SIZE",
    "INSTRUMENT_DETAIL_DOMAIN_RULE",
    "MOMENTUM_REQUIRED_TRADING_DAYS",
    "CapturedMarketDay",
    "capture_market_day",
    "cn_days_from_ms",
    "normalize_frames",
    "official_calendars",
    "parse_day_text",
    "split_new_listings",
    "trim_membership",
    "validate_daily_lookback_days",
]
