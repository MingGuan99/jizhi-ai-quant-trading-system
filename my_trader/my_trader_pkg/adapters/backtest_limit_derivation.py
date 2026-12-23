"""回测业务守卫逐日涨跌停价派生（EXEC-02 正式修复，2026-12-18）.

背景：``BacktestBusinessGuard`` 的涨跌停封板拒单只认显式 ``instrument_limits``，
Web/CLI 主路径从不提供 → 封板拒单恒 graceful 放行（结果页「涨跌停封板拒单未生效」告警）。
首轮修复（#12051）用已加载 bar 的上一根收盘派生板价，被独立复核 A 以四类可达误价驳回：

1. ``fill_price_mode=next_open`` 平移后 bar.close 已是次日开盘价，前收与比较价均错日；
2. 历史 ST 用当期名称快照定档；
3. ``adjust_mode=none`` 除权除息日「上一根收盘」≠ 交易所基准价；
4. ``listing_date=None`` 仍派生（上市初期无涨跌幅限制）。

本模块逐条处置：

- **前收来源**：xtdata 日线交易所 ``preClose``（除权除息日即除权参考价，2026-12-18
  真机实测 600519.SH 2025-06-26 = 1435.86-27.6=1408.26），不再用已加载 bar 推前收（解 3）。
- **价格空间同源**：守卫拿已加载 bar 的 close 比板价，只有 bar 与交易所板价同处
  「当日不复权真实成交价」才派生：数据来源 ``real``（xtquant 真实行情）+ ``bar`` +
  ``adjust_mode=none`` + ``fill_price_mode=close``；收盘口径下复权 / 文件 / 合成 / tick
  一律不派生并写明原因（解 1）。next_open 不派生板价，改走下文「次日开盘口径」逐日判定。
- **K 线周期**：守卫按 bar 时间戳取当日板价，仅日线与日内（分钟/小时）K 线成立；
  周线/月线标签日 ≠ 收盘价所属交易日（独立复核 F-1：xtdata ``1mon`` 在美东主机把
  月初 1 日单切一根并标成上月末，真机复现误拒），一律不派生。
- **历史 ST**：无 PIT 权威数据（MiniQMT ``get_his_st_data`` 实测返回空，
  ``specialtreatment`` / ``stoppricedata`` 需投研版）。一律按非 ST **宽带**定档
  （主板 2026-07-06 前 ±10%、创业板 2020-08-24 前 ±10%）：宽带板价的绝对偏离 ≥ 真实
  板价，只会对当时 ST（±5%）的封板漏拦，绝不误拒正常单；派生了上述时段交易日的标的
  一律提示漏拦风险，不依赖当期名称（已摘帽的票历史上同样可能是 ST）（解 2）。
- **上市初期**：上市日未知（含早于 1990-12 的占位垃圾值）不派生；已知时按日线行
  计数跳过无常规涨跌幅的上市初期交易日（解 4）：注册制（科创板、创业板 2020-08-24 起、
  主板 2023-04-10 起上市）首 5 日无涨跌幅；旧规主板/创业板与北交所只有首日特殊，
  次日起按常规涨跌幅派生（独立复核 B F-1：603601.SH 上市第 2-5 日一字板曾被整段
  跳过漏拦）。1996-12-16 涨跌幅制度实施前的交易日不派生。跳过的有 bar 交易日计入
  ``no_limit_rule_days`` 并提示。
- **板价自校验**：某日真实不复权最高价 > 涨停价或最低价 < 跌停价，说明当日板价不成立
  （退市整理首日等无涨跌幅日或规则未覆盖），该日不派生；此类与缺前收的交易日计入
  ``unverified_days`` 并告警。
- **品种范围**：仅沪深北 A 股股票（``is_a_share_stock``）；基金/转债存在未建模分档
  （深市 159 混合档、转债 2022-08 前无涨跌幅），不派生。

**次日开盘口径**（AUD-20261218-pool-replay-backtest-audit K-03，裁决 D-4/D-5）：
``fill_price_mode=next_open`` 时数据层把交易日 D 那根 K 线平移成「下一根的开盘价」，成交
实际发生在 D 的下一交易日 T。此时不派生 ``daily_limits``（bar 价已平移、可能已复权，不能
拿来比板价），改为按**不复权**取数依据直接判定，结果写进 ``daily_blocks``（键仍是平移后
K 线的标签日 D，守卫按 bar 时间戳取用）：

- T 的板价用 T 的交易所 ``preClose``（与收盘口径同一套上市初期/自校验/宽带 ST 规则）；
- T 不复权开盘价 == T 涨停价 → 买单拒（开盘不涨停、盘中开板的照常成交，不看全天
  一字或收盘涨停）；开盘价 == 跌停价 → 卖单拒；
- T 停牌（``suspendFlag==1``）或该标的 T 日无 K 线 → 买卖都拒；复牌日（-1）按正常日；
- T 无法判定（上市初期、缺前收、自校验失败、缺开盘价）→ 不拒，照常计入提示；
- T 由本次已加载真实日线的交易日并集确定，不依赖交易日历；仅日线（周/月/分钟线不判定）；
- 已加载的最后一根 K 线没有下一根、未被平移，不判定。

**前提**（独立复核 A R-3 / B F-5）：板价表按「已加载数据集」的周期与时间戳派生，守卫按
喂入 bar 的 ``ts_event`` 取当日板价，只对与已加载数据同周期的外部 bar 成立。策略若订阅
NT 内部聚合的日线（时间戳可能落到次日），会拿前一日收盘比次日板价；当前注册策略
无此用法（内部聚合仅日内周期，同日不受影响），新增此类策略须先在装配层收窄。

派生缺失的日期守卫按既有 graceful 语义放行；整只标的无法派生时由装配层把原因上浮
``data_warnings``（大白话、不含标的代码，前端展示约束）。
"""

from __future__ import annotations

import bisect
import calendar
import datetime as _dt
import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.adapters.common.a_share_market_rules import (
    CHINEXT_REFORM,
    MAIN_BOARD_ST_REFORM,
    classify_board,
    compute_price_limits,
    is_a_share_stock,
    split_code_exchange,
)
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)

# 新股上市首 N 个交易日无常规涨跌幅：注册制 5 日；旧规主板/创业板（首日 44%）
# 与北交所（首日不设限，次日起 ±30%）仅首日特殊。
_LISTING_NO_LIMIT_DAYS = 5
_LISTING_FIRST_DAY_ONLY = 1
# 注册制首批上市日：主板 2023-04-10、创业板 2020-08-24（=CHINEXT_REFORM）。
_MAIN_BOARD_REGISTRATION_LISTING = "2023-04-10"
# 沪深涨跌幅限制制度 1996-12-16 起实施，此前无涨跌停。
_LIMIT_REGIME_START = "1996-12-16"
# 上市日早于首个回测日超过该自然日数时，首个回测日必已过上市首 5 个交易日
# （40 自然日即便含春节长假也 ≥ 20 个交易日），无需回溯上市日计数。
_LISTING_LOOKBACK_DAYS = 40
# 板价自校验容差：价格两位小数，1e-6 只吸收浮点噪声。
_PRICE_EPS = 1e-6
# 沪市 1990-12-19 开市；更早的 OpenDate（如真机 301639.SZ 的 19700101）是占位垃圾值。
_EARLIEST_LISTING = "1990-12-01"
# 守卫按 bar 时间戳取当日板价：只有一根 bar 只含一个交易日时才成立。周线/月线
# 标签日 ≠ 收盘价所属交易日（xtdata 1mon 在美东主机会把月初 1 日单切一根并标成
# 上月末，复核 F-1 真机复现 002358.SZ/605016.SH 误拒），一律不派生。
_INTRADAY_OR_DAILY = {"MINUTE", "HOUR", "SECOND", "DAY"}

# 主板/创业板 ST 降档（±5%）可能生效的时段上界（之后 ST 与非 ST 同档）。
_ST_TIER_UNTIL = {
    "MAIN": MAIN_BOARD_ST_REFORM.isoformat(),
    "CHINEXT": CHINEXT_REFORM.isoformat(),
}

BasisFetcher = Callable[[str, str, str], list[dict[str, Any]]]
DetailResolver = Callable[[str], Mapping[str, Any] | None]


@dataclass
class LimitDerivation:
    """派生结果：按日板价、无法派生的标的及原因、历史 ST 漏拦提示、无法核实的交易日。"""

    daily_limits: dict[str, dict[str, tuple[float, float]]] = field(default_factory=dict)
    uncovered: dict[str, str] = field(default_factory=dict)
    # 派生了「ST 降档可能生效」时段交易日的标的（主板 2026-07-06 前 / 创业板
    # 2020-08-24 前）：无 PIT ST，按非 ST 宽带判定，当时若为 ST 其封板会漏拦。
    st_caveat: list[str] = field(default_factory=list)
    # instrument_id -> 有 bar 却因板价无法核实而未派生的交易日数（缺前收/高低价、
    # 自校验失败）；上市初期与停牌属规则内无板价，不计入。
    unverified_days: dict[str, int] = field(default_factory=dict)
    # instrument_id -> 有 bar 却属规则内无常规涨跌幅而未派生的交易日数（上市初期、
    # 1996-12-16 前）；不做封板拒单，结果页提示。
    no_limit_rule_days: dict[str, int] = field(default_factory=dict)
    # 次日开盘口径：instrument_id -> {平移后 K 线标签日 D: 拒单原因码}（见模块头）。
    daily_blocks: dict[str, dict[str, str]] = field(default_factory=dict)


def _xt_code(instrument_id: str) -> str | None:
    """NT/xt 代码 → xt 代码（走 a_share_market_rules 后缀权威表）；无交易所后缀返回 None。"""
    code, exchange = split_code_exchange(instrument_id)
    if not exchange:
        return None
    return f"{code}.{exchange}"


def _record_days(records: Iterable[Any]) -> list[str]:
    """已加载 bar 的 ts_event（纳秒）→ 升序去重 CN 交易日 YYYY-MM-DD。"""
    days: set[str] = set()
    for rec in records:
        try:
            ts = int(getattr(rec, "ts_event", 0) or 0)
        except (TypeError, ValueError):
            logger.debug("回测守卫跳过时间戳无法解析的 bar: %r", getattr(rec, "ts_event", None))
            continue
        if ts > 0:
            days.add(_dt.datetime.fromtimestamp(ts / 1e9, tz=CN_TZ).strftime("%Y-%m-%d"))
    return sorted(days)


def _parse_open_date(raw: Any) -> str | None:
    """``OpenDate``（YYYYMMDD）→ YYYY-MM-DD；缺失/非法返回 None。"""
    text = str(raw or "").strip().split(" ")[0].replace("-", "")
    if len(text) != 8 or not text.isdigit():
        return None
    year, month, day = int(text[:4]), int(text[4:6]), int(text[6:8])
    # 不靠 date() 抛异常判非法日期：显式校验月/日范围（9999 等哨兵年同样拦下）
    if not (1 <= month <= 12 and 1 <= day <= calendar.monthrange(year or 1, month)[1]):
        return None
    parsed = f"{year:04d}-{month:02d}-{day:02d}"
    if not (_EARLIEST_LISTING <= parsed <= "2999-12-31"):
        return None
    return parsed


def _bar_spec(records: Any) -> tuple[str, int]:
    """首根 K 线的周期（聚合名大写、步长）；读不到时名为空串。"""
    first = next(iter(records or ()), None)
    spec = getattr(getattr(first, "bar_type", None), "spec", None)
    agg = getattr(spec, "aggregation", None)
    return str(getattr(agg, "name", agg or "")).upper(), int(getattr(spec, "step", 1) or 1)


def _is_daily(records: Any) -> bool:
    return _bar_spec(records) == ("DAY", 1)


def _bar_granularity_reason(records: Any) -> str | None:
    """K 线周期须为日线或日内（分钟/小时）；周线/月线或周期不明返回原因。"""
    name, step = _bar_spec(records)
    if name in _INTRADAY_OR_DAILY and not (name == "DAY" and step != 1):
        return None
    label = f"{step}-{name}" if name else "未知"
    return f"K 线周期为 {label}，一根 K 线跨多个交易日，无法按当日板价判定（仅日线/分钟线派生）"


def _default_resolve_detail(xt_code: str) -> Mapping[str, Any] | None:
    from my_trader_pkg.adapters.xtquant import xtdata_available

    if not xtdata_available():
        return None
    from xtquant import xtdata

    from my_trader_pkg.market.instrument_provider import (
        _DETAIL_RPC_TIMEOUT,
        _get_instrument_detail_bounded,
    )

    # 有界 RPC（复核 B F-4）：SDK 半死时不逐标的拖住回测；超时判该标的未覆盖。
    detail = _get_instrument_detail_bounded(xtdata, xt_code)
    if detail is _DETAIL_RPC_TIMEOUT:
        raise TimeoutError("get_instrument_detail 超时")
    return detail if isinstance(detail, Mapping) else None


def _listing_skip_days(xt_code: str, listing_date: str) -> int:
    """上市日起无常规涨跌幅的交易日数：注册制 5 日，旧规主板/创业板与北交所仅首日。"""
    board = classify_board(xt_code)
    if board == "BJ":
        return _LISTING_FIRST_DAY_ONLY
    if board == "MAIN" and listing_date < _MAIN_BOARD_REGISTRATION_LISTING:
        return _LISTING_FIRST_DAY_ONLY
    if board == "CHINEXT" and listing_date < CHINEXT_REFORM.isoformat():
        return _LISTING_FIRST_DAY_ONLY
    return _LISTING_NO_LIMIT_DAYS


def _default_fetch_basis(xt_code: str, start_date: str, end_date: str) -> list[dict[str, Any]]:
    from my_trader_pkg.adapters.xtquant.xtdata_history import get_daily_limit_basis_via_xtdata

    return get_daily_limit_basis_via_xtdata(xt_code, start_date=start_date, end_date=end_date)


def _space_mismatch_reason(
    dataset: Mapping[str, Any] | None, *, adjust_mode: str, fill_price_mode: str
) -> str | None:
    """bar 价格空间与交易所不复权板价不同源时给出原因；同源返回 None。"""
    if dataset is None:
        return "无已加载行情数据"
    if dataset.get("data_type") != "bar":
        return "非 K 线数据（守卫封板判据只读 K 线）"
    origin = str(dataset.get("origin") or "unknown")
    if origin != "real":
        return f"行情来源为 {origin}，非 xtquant 真实行情，价格与交易所板价不同源"
    if fill_price_mode == "next_open":
        # 次日开盘口径按不复权取数依据判定，与 bar 是否复权无关；只认日线（模块头）。
        reason = _bar_granularity_reason(dataset.get("records"))
        if reason is None and not _is_daily(dataset.get("records")):
            reason = "成交口径为 next_open 时只按日线判定开盘封板与停牌（分钟线不判定）"
        return reason
    if adjust_mode != "none":
        return f"复权口径为 {adjust_mode}，K 线价格与交易所不复权板价不在同一价格空间"
    if fill_price_mode != "close":
        return f"成交口径为 {fill_price_mode}，自动派生只按当日收盘成交口径核对板价"
    return _bar_granularity_reason(dataset.get("records"))


def _derive_one(
    xt_code: str,
    record_days: list[str],
    listing_date: str,
    fetch_basis: BasisFetcher,
) -> tuple[dict[str, tuple[float, float]], int, int, list[dict[str, Any]]]:
    """单标的逐日板价派生.

    返回 ``({day: (upper, lower)}, 板价无法核实的交易日数, 规则内无常规涨跌幅的交易日数,
    取数依据行)``。
    """
    first_day, last_day = record_days[0], record_days[-1]
    fetch_start = first_day
    lookback_floor = (
        _dt.date.fromisoformat(first_day) - _dt.timedelta(days=_LISTING_LOOKBACK_DAYS)
    ).isoformat()
    track_listing_rank = listing_date > lookback_floor
    if track_listing_rank:
        fetch_start = min(first_day, listing_date)
    rows = fetch_basis(xt_code, fetch_start, last_day)

    wanted = set(record_days)
    skip_ranks = _listing_skip_days(xt_code, listing_date)
    out: dict[str, tuple[float, float]] = {}
    unverified = 0
    no_limit_rule = 0
    rank = 0  # 上市日（含）起的交易日序号；行缺失只会让序号偏小 → 多跳过，安全侧
    for row in rows:
        day = str(row.get("day") or "")
        if not day:
            continue
        listing_rank = rank
        if day >= listing_date:
            rank += 1
        if day not in wanted:
            continue
        if day < listing_date:
            continue  # 上市前不应有行情，数据异常时不派生
        if (track_listing_rank and listing_rank < skip_ranks) or day < _LIMIT_REGIME_START:
            no_limit_rule += 1
            continue
        if row.get("suspended"):
            continue
        pre_close = row.get("pre_close")
        high, low = row.get("high"), row.get("low")
        if pre_close is None or high is None or low is None:
            unverified += 1
            continue
        upper, lower = compute_price_limits(
            xt_code,
            round(float(pre_close), 3),  # 吸收 xtdata 浮点噪声（如 1420.0000000000002）
            is_st=False,  # 宽带：无 PIT ST 权威，见模块头「历史 ST」
            as_of=_dt.date.fromisoformat(day),
        )
        if upper is None or lower is None:
            unverified += 1
            continue
        if float(high) > upper + _PRICE_EPS or float(low) < lower - _PRICE_EPS:
            unverified += 1
            continue  # 板价自校验失败：当日真实成交越出板价，板价不成立
        out[day] = (upper, lower)
    seen = {str(r.get("day") or "") for r in rows}
    unverified += len(wanted - seen)  # 有 bar 却无日线依据行
    return out, unverified, no_limit_rule, rows


def _derive_next_open(
    xt_code: str,
    record_days: list[str],
    market_days: list[str],
    listing_date: str,
    fetch_basis: BasisFetcher,
) -> tuple[dict[str, str], dict[str, tuple[float, float]], int, int]:
    """次日开盘口径：标签日 D → 成交日 T 的开盘封板/停牌判定（见模块头「次日开盘口径」）.

    返回 ``({D: 原因码}, {T: (upper, lower)}, 无法核实交易日数, 规则内无常规涨跌幅交易日数)``。
    """
    # 原因码随守卫定义；在此导入，本模块导入不依赖守卫模块（测试替身替换守卫模块时不连坏）。
    from my_trader_pkg.adapters.backtest_business_guard import (
        REJECT_LIMIT_DOWN_AT_OPEN,
        REJECT_LIMIT_UP_AT_OPEN,
        REJECT_SUSPENDED,
    )

    successor = dict(zip(record_days, record_days[1:], strict=False))
    if not successor:
        return {}, {}, 0, 0
    trade_day: dict[str, str] = {}
    for label, nxt in successor.items():
        idx = bisect.bisect_right(market_days, label)
        # market_days 含本标的全部 K 线日，故 T ≤ 下一根 K 线日。
        trade_day[label] = min(market_days[idx], nxt) if idx < len(market_days) else nxt
    needed = sorted(set(trade_day.values()))
    limits, unverified, no_limit_rule, rows = _derive_one(
        xt_code, needed, listing_date, fetch_basis
    )
    by_day = {str(r.get("day") or ""): r for r in rows}
    # 无日线行的 T 属停牌（下方记停牌拒单），不算「板价无法核实」。
    unverified -= sum(1 for day in needed if day not in by_day)
    blocks: dict[str, str] = {}
    for label, day in sorted(trade_day.items()):
        row = by_day.get(day)
        if row is None or row.get("suspended") or day != successor[label]:
            blocks[label] = REJECT_SUSPENDED
            continue
        band = limits.get(day)
        if band is None:
            continue  # 上市初期 / 板价无法核实：不判定
        open_px = row.get("open")
        if open_px is None:
            unverified += 1
            continue
        upper, lower = band
        if float(open_px) >= upper - _PRICE_EPS:
            blocks[label] = REJECT_LIMIT_UP_AT_OPEN
        elif float(open_px) <= lower + _PRICE_EPS:
            blocks[label] = REJECT_LIMIT_DOWN_AT_OPEN
    return blocks, limits, unverified, no_limit_rule


def _derive_instrument(
    iid: str,
    dataset: Mapping[str, Any] | None,
    result: LimitDerivation,
    *,
    adjust_mode: str,
    fill_price_mode: str,
    fetch: BasisFetcher,
    resolve: DetailResolver,
    market_days: list[str],
) -> None:
    """单标的派生并把结果/原因写入 ``result``；取数类异常就地判未覆盖。"""
    xt_code = _xt_code(iid)
    if xt_code is None or not is_a_share_stock(xt_code):
        result.uncovered[iid] = "非沪深北 A 股股票（基金/转债等板价分档未纳入自动派生）"
        return
    reason = _space_mismatch_reason(
        dataset, adjust_mode=adjust_mode, fill_price_mode=fill_price_mode
    )
    if reason is not None or dataset is None:
        result.uncovered[iid] = reason or "无已加载行情数据"
        return
    record_days = _record_days(dataset.get("records") or ())
    if not record_days:
        result.uncovered[iid] = "已加载行情无有效时间戳"
        return
    if fill_price_mode == "next_open" and len(record_days) < 2:
        result.uncovered[iid] = "成交口径为 next_open，只有 1 根 K 线，没有平移后的成交日可判定"
        return
    try:
        detail = resolve(xt_code) or {}
    except Exception as exc:  # 元数据读取失败只影响本标的
        logger.warning("回测守卫证券元数据读取失败 instrument=%s", iid, exc_info=True)
        result.uncovered[iid] = f"证券元数据读取失败（{type(exc).__name__}）"
        return
    listing_date = _parse_open_date(detail.get("OpenDate"))
    if listing_date is None:
        result.uncovered[iid] = "上市日期未知，无法排除上市初期无涨跌幅交易日"
        return
    blocks: dict[str, str] = {}
    try:
        if fill_price_mode == "next_open":
            blocks, limits, unverified, no_limit_rule = _derive_next_open(
                xt_code, record_days, market_days, listing_date, fetch
            )
        else:
            limits, unverified, no_limit_rule, _rows = _derive_one(
                xt_code, record_days, listing_date, fetch
            )
    except Exception as exc:  # 取数失败只影响本标的，绝不猜价
        logger.warning("回测守卫交易所前收取数失败 instrument=%s", iid, exc_info=True)
        result.uncovered[iid] = f"交易所前收取数失败（{type(exc).__name__}）"
        return
    if not limits and not blocks:
        result.uncovered[iid] = "回测区间内无可派生交易日（上市初期/停牌/板价无法核实）"
        return
    if fill_price_mode == "next_open":
        # 板价键是成交日 T，bar 已平移，不交给守卫按 bar 价比对；只交逐日判定结果。
        result.daily_blocks[iid] = blocks
    else:
        result.daily_limits[iid] = limits
    if unverified:
        result.unverified_days[iid] = unverified
    if no_limit_rule:
        result.no_limit_rule_days[iid] = no_limit_rule
    # 历史 ST 漏拦提示不依赖当期名称（已摘帽的票历史上同样可能是 ST）：
    # 只要派生了「ST 降档可能生效」时段的交易日就提示。
    st_until = _ST_TIER_UNTIL.get(classify_board(xt_code))
    if st_until is not None and limits and min(limits) < st_until:
        result.st_caveat.append(iid)


def derive_guard_daily_limits(
    datasets: Iterable[Mapping[str, Any]],
    *,
    instrument_ids: Iterable[str],
    explicit_iids: Iterable[str] = (),
    adjust_mode: str,
    fill_price_mode: str,
    fetch_basis: BasisFetcher | None = None,
    resolve_detail: DetailResolver | None = None,
) -> LimitDerivation:
    """为未显式提供 ``instrument_limits`` 的标的按交易所前收派生逐日涨跌停价
    （次日开盘口径改为逐日开盘封板/停牌判定，写入 ``daily_blocks``）.

    Args:
        datasets: 装配层 ``loaded_datasets`` 形状
            ``{"instrument_id", "data_type", "origin", "records"}``。
        instrument_ids: 本次回测全部标的。
        explicit_iids: 已显式提供静态 limits 的标的（不派生，显式优先）。
        adjust_mode / fill_price_mode: 本次回测口径（见模块头「价格空间同源」）。
        fetch_basis / resolve_detail: 取数注入点（测试替身）；默认走 xtdata。

    任何异常只影响该标的（判未覆盖并记原因），不抛出、不阻断回测。
    """
    fetch = fetch_basis or _default_fetch_basis
    resolve = resolve_detail or _default_resolve_detail
    explicit = {str(i) for i in explicit_iids}
    by_iid: dict[str, Mapping[str, Any]] = {}
    for ds in datasets:
        by_iid.setdefault(str(ds.get("instrument_id")), ds)

    # 次日开盘口径的成交日 T 取自真实日线交易日并集（合成/文件数据可能含非交易日，不计入）。
    market_days = sorted(
        {
            day
            for ds in by_iid.values()
            if ds.get("origin") == "real" and ds.get("data_type") == "bar"
            for day in _record_days(ds.get("records") or ())
        }
        if fill_price_mode == "next_open"
        else ()
    )
    result = LimitDerivation()
    for iid in sorted({str(i) for i in instrument_ids} - explicit):
        try:
            _derive_instrument(
                iid,
                by_iid.get(iid),
                result,
                adjust_mode=adjust_mode,
                fill_price_mode=fill_price_mode,
                fetch=fetch,
                resolve=resolve,
                market_days=market_days,
            )
        except Exception as exc:  # 总兜底（复核 B F-4）：派生绝不让回测失败
            logger.warning("回测守卫板价派生异常 instrument=%s", iid, exc_info=True)
            result.daily_limits.pop(iid, None)
            result.daily_blocks.pop(iid, None)
            result.uncovered[iid] = f"板价派生过程异常（{type(exc).__name__}）"
    return result


def guard_limit_warnings(derivation: LimitDerivation) -> list[str]:
    """派生结果 → 结果页 data_warnings（大白话、不含标的代码；原因去重）."""
    msgs: list[str] = []
    if derivation.uncovered:
        reasons = list(dict.fromkeys(derivation.uncovered.values()))
        msgs.append(
            "业务回测守卫已启用，但涨跌停封板拒单未生效："
            f"{len(derivation.uncovered)} 个标的无法按交易所前收自动派生逐日涨跌停价"
            f"（{'；'.join(reasons[:4])}）。如需该保护可显式提供 instrument_limits；"
            "T+1/在途卖单规则按原开关生效。"
        )
    if derivation.unverified_days:
        msgs.append(
            f"涨跌停封板拒单部分未生效：{len(derivation.unverified_days)} 个标的共 "
            f"{sum(derivation.unverified_days.values())} 个交易日板价无法核实"
            "（缺交易所前收或当日成交越出算出的板价），这些交易日不做封板拒单。"
        )
    if derivation.no_limit_rule_days:
        msgs.append(
            f"提示：{len(derivation.no_limit_rule_days)} 个标的共 "
            f"{sum(derivation.no_limit_rule_days.values())} 个交易日属新股上市初期"
            "（无涨跌幅或首日特殊涨跌幅）或 1996-12-16 涨跌幅制度实施前，这些交易日不做封板拒单。"
        )
    if derivation.st_caveat:
        msgs.append(
            f"提示：{len(derivation.st_caveat)} 个标的缺历史 ST 时点数据，主板 2026-07-06 前、"
            "创业板 2020-08-24 前一律按非 ST 涨跌幅判定封板；若当时为 ST（±5%），"
            "其封板可能漏拦（不会误拒）。"
        )
    return msgs


__all__ = ["LimitDerivation", "derive_guard_daily_limits", "guard_limit_warnings"]
