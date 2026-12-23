"""打板泳道当日板位表（SPEC 20261218 §2、§5.1、§5.2、§7.2 ``lu_ladder``；纯函数，无 IO）.

输入是共享层 ``board_series_common.build_board_series`` 产出的逐日 ``BoardRow``（停牌日已剔除），
板位高度一律经 ``board_series_common.board_height``（口径对照表 12），一字板经
``is_one_word_bar``（口径对照表 13），涨停价经 ``momentum_entry`` 档位权威；本模块不另写回溯。

产出每只当日涨停股一行：板位、子型、板块分组、形态、量能、位置读数与 ``height_zone``（首板）、
此前 20 日涨停次数、新股标记，以及 §5.1 硬闸的准入结论与原因码。封板分时、涨停原因由调用方
按「有则填、无则空」附上，本模块不伪造。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.intel.board_series_common import (
    BoardRow,
    board_height,
    is_one_word_bar,
)
from my_trader_pkg.intel.lu.height import (
    ZONE_MID,
    HeightThresholds,
    adjusted_closes,
    height_readings,
)

#: 新股上市后无涨跌幅限制的交易日数（沪深主板、创业板、科创板均为前 5 日）
IPO_NO_LIMIT_DAYS = 5
SUBTYPE_CONSECUTIVE = "consecutive"
SUBTYPE_GAPPED = "gapped"
BOARD_MAIN = "main"
BOARD_20CM = "20cm"
SHAPE_ONE_WORD = "one_word"
SHAPE_T = "t_shape"
SHAPE_SOLID = "solid"
SHAPE_UNKNOWN = "unknown"  # 开、高、低缺失：不猜形态
DECISION_ADMITTED = "admitted"
DECISION_REJECTED = "rejected"

#: §5.1 硬闸原因码（受控枚举，写 pool_admission_log 与 lu_ladder.reject_reasons）
REASON_ST = "risk_warning"
REASON_BSE = "bse_excluded"
REASON_IPO = "ipo_lt_min_days"
REASON_REGULATORY = "regulatory"
#: 后缀为快照可交易性原因（P1 只接 detail_missing / universe_missing；黑名单闸未接，后续工单）
REASON_TRADABILITY = "tradability"


@dataclass(frozen=True)
class UniverseRules:
    """§5.1 纳入范围（configs/lu_params.toml ``[universe]``）。"""

    ipo_min_trading_days: int = 7
    ipo_recent_max_trading_days: int = 30
    exclude_bse: bool = True
    exclude_st: bool = True


def board_class(limit_pct: float) -> str:
    """板块分组：20cm（创业板、科创板）单独分组，其余记主板。"""
    return BOARD_20CM if limit_pct >= 0.19 else BOARD_MAIN


def bar_shape(open_: float | None, high: float | None, low: float | None, row: BoardRow) -> str:
    """信号日形态：一字 / T 字（开盘即在涨停价）/ 实体；开、高、低缺失记未知。"""
    from my_trader_pkg.intel.momentum_entry import limit_price

    if open_ is None or high is None or low is None:
        return SHAPE_UNKNOWN
    if is_one_word_bar(open_, high, low, row.close, is_limit_up=row.is_limit_up):
        return SHAPE_ONE_WORD
    limit = limit_price(row.pre_close, row.limit_pct)
    return SHAPE_T if open_ >= limit - 0.005 else SHAPE_SOLID


def trading_days_since_listing(
    listing_day: _dt.date | None, calendar: list[_dt.date]
) -> int | None:
    """信号日（``calendar[-1]``）是上市后的第几个交易日（上市首日记第 1 日）.

    上市日早于日历窗口起点时返回 None（远超新股闸，按老股处理）；未知上市日同样返回 None。
    """
    if listing_day is None or not calendar or listing_day < calendar[0]:
        return None
    return sum(1 for day in calendar if day >= listing_day)


def _vol_ratio(rows: list[BoardRow], index: int) -> float | None:
    today = rows[index].amount
    prev = [r.amount for r in rows[max(0, index - 5) : index] if r.amount is not None]
    if today is None or not prev:
        return None
    mean = sum(prev) / len(prev)
    return today / mean if mean > 0 else None


def build_ladder_row(
    *,
    code: str,
    name: str,
    rows: list[BoardRow],
    calendar: list[_dt.date],
    listing_day: _dt.date | None,
    thresholds: HeightThresholds,
    open_: float | None = None,
    low: float | None = None,
) -> dict[str, Any] | None:
    """``calendar`` 末日为信号日 T；T 无 bar 或未涨停返回 None。

    ``calendar`` 是覆盖位置读数窗口的交易日历（升序、含 T），``rows`` 为该股逐日 bar。
    ``open_``/``low`` 为 T 日开盘、最低价（``BoardRow`` 不带这两列，由调用方从同一日线帧取）。
    """
    if not rows or not calendar:
        return None
    biz = calendar[-1]
    dates = [_dt.date.fromisoformat(r.biz_date) for r in rows]
    if dates[-1] != biz or not rows[-1].is_limit_up:
        return None
    index = len(rows) - 1
    hits = [r.is_limit_up for r in rows]
    # 上市后前 5 个交易日无涨跌幅限制，共享层按常规档位会把大涨误判为涨停：置为未涨停
    if listing_day is not None and listing_day >= calendar[0]:
        no_limit = set(sorted(d for d in calendar if d >= listing_day)[:IPO_NO_LIMIT_DAYS])
        hits = [hit and d not in no_limit for d, hit in zip(dates, hits, strict=True)]
        if not hits[index]:
            return None
    height = board_height(hits, dates, index)
    if height is None:
        return None
    today = rows[index]
    adj = adjusted_closes(
        calendar, {d: (r.close, r.pre_close) for d, r in zip(dates, rows, strict=True)}, listing_day
    )
    readings = height_readings(adj, len(calendar) - 1, thresholds)
    # SPEC §5.9：二板、三板随行的是「首板启动时」的分区（首板日的 T−1 读数），当日读数已含
    # 本轮涨幅会系统性上移；首板日不在日历内（日历过短）记不可算，按中位、不判高位
    start_day = dates[index - height.span_days + 1]
    if height.boards == 1:
        zone = readings.zone
    elif start_day in calendar:
        zone = height_readings(adj, calendar.index(start_day), thresholds).zone
    else:
        zone = ZONE_MID
    window = set(calendar[-21:-1])
    zt_prior = sum(1 for d, hit in zip(dates, hits, strict=True) if d in window and hit)
    ipo_days = trading_days_since_listing(listing_day, calendar)
    return {
        "biz_date": biz.isoformat(),
        "code": code,
        "name": name,
        "board_tier": height.tier,
        "boards": height.boards,
        "span_days": height.span_days,
        "has_gap": height.has_gap,
        "subtype": SUBTYPE_GAPPED if height.has_gap else SUBTYPE_CONSECUTIVE,
        "board_class": board_class(today.limit_pct),
        "limit_pct": today.limit_pct,
        "shape": bar_shape(open_, today.high, low, today),
        "open": open_,
        "high": today.high,
        "low": low,
        "close": today.close,
        "pre_close": today.pre_close,
        "amount": today.amount,
        "vol_ratio": _vol_ratio(rows, index),
        "runup5": readings.runup5,
        "runup20": readings.runup20,
        "runup60": readings.runup60,
        "dd60": readings.dd60,
        "dd120": readings.dd120,
        # 位置分区对每只都算（二板、三板只作分组标注，SPEC §5.9 末条）；读数列为当日 T−1 口径
        "height_zone": zone,
        "height_zone_today": readings.zone,
        "board_start": start_day.isoformat(),
        "height_flags": list(readings.flags),
        "height_reasons": list(readings.zone_reasons),
        # 此前 20 日涨停次数，不含本轮（研究口径 zt_cnt20 − (M − 1)）
        "zt20_prior": max(zt_prior - (height.boards - 1), 0),
        "listing_day": listing_day.isoformat() if listing_day else None,
        "ipo_days": ipo_days,
    }


def gate_reasons(
    row: dict[str, Any],
    *,
    exchange: str,
    is_st: bool,
    tradability_reasons: tuple[str, ...],
    regulatory_hit: bool,
    rules: UniverseRules,
) -> list[str]:
    """§5.1 硬闸：返回剔除原因码（空列表 = 准入）；同时回写 ``ipo_recent`` 标记。"""
    reasons: list[str] = []
    if rules.exclude_bse and exchange.upper() == "BJ":
        reasons.append(REASON_BSE)
    if rules.exclude_st and is_st:
        reasons.append(REASON_ST)
    ipo_days = row.get("ipo_days")
    if isinstance(ipo_days, int) and ipo_days < rules.ipo_min_trading_days:
        reasons.append(REASON_IPO)
    row["ipo_recent"] = bool(
        isinstance(ipo_days, int)
        and rules.ipo_min_trading_days <= ipo_days <= rules.ipo_recent_max_trading_days
    )
    if regulatory_hit:
        reasons.append(REASON_REGULATORY)
    reasons.extend(f"{REASON_TRADABILITY}:{r}" for r in tradability_reasons)
    return reasons


__all__ = [
    "BOARD_20CM",
    "BOARD_MAIN",
    "DECISION_ADMITTED",
    "DECISION_REJECTED",
    "REASON_BSE",
    "REASON_IPO",
    "REASON_REGULATORY",
    "REASON_ST",
    "REASON_TRADABILITY",
    "SHAPE_ONE_WORD",
    "SHAPE_SOLID",
    "SHAPE_T",
    "SHAPE_UNKNOWN",
    "SUBTYPE_CONSECUTIVE",
    "SUBTYPE_GAPPED",
    "UniverseRules",
    "bar_shape",
    "board_class",
    "build_ladder_row",
    "gate_reasons",
    "trading_days_since_listing",
]
