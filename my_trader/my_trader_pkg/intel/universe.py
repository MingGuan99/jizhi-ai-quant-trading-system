"""intel 可投域日频快照批 (股票池建设方案 SPEC 20260824 §7.1).

afterclose 主批之后运行 (调度 16:10), 由 T-1 收盘后数据计算 T 日可投域:
全市场清单 + 1d 行情 (20 日成交额/停牌/上市时长) + instrument 元信息
(名称 ST/退市/上市日), 机械规则判定 in_investable 与 excluded_reasons,
落 universe_snapshots (biz_date=归属交易日, snapshot_at=PIT 审计).
缓冲规则 (SPEC §7.4): 已在域内的标的仅当 adv_20d 连续 N 个快照日低于
出阈值才退出 (对标中证缓冲公式, 防临界标的日进日出).

确定性: 纯机械无 LLM; 幂等可重跑 (同 biz_date INSERT OR REPLACE 覆盖).

**历史日重建 (SPEC 20260824 §11.5「任意历史日重建可投域」)**: ``today`` 传历史
业务日即按该日 PIT 重建 (``--batch universe --date YYYYMMDD``) —— 行情窗口
[cutoff-400天, cutoff] 只取 ≤cutoff 的 bar, biz_date = cutoff 的下一交易日,
落库口径与当期批一致 → 历史日的 ``universe_rows(biz_date)`` 直接可用 (mt/lt
回测消费; 缓冲前序走 ``universe_dates(before=...)`` 的 PIT 语义)。PIT 近似边界
见 ``run_universe`` 的 ``pit_approximations`` 标注 (名称/ST 取当前值 + 已退市
标的缺失; 「当时未上市」由行情窗口无 bar 自动剔除, 非近似)。

用法: python -m my_trader_pkg.intel.run_batch --batch universe [--date YYYYMMDD]
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.tradability import _name_is_banned
from my_trader_pkg.intel.universe_label import (
    afterclose_universe_label,
    snapshot_cutoff,
)
from my_trader_pkg.market.trading_session import (
    calendar_degraded_for,
    is_trading_day_strict,
    next_trading_day,
    previous_trading_day,
)

logger = logging.getLogger("intel.universe")

_LOOKBACK_DAYS = 400  # 行情回看窗口 (覆盖停牌 250 工作日 + 20 日成交额 + 缓冲)
_SECTOR = "沪深A股"
_ADV_WINDOW = 20  # 流动性均值取 cutoff 及以前末 20 个官方交易日
# UP-N01：对齐窗内无任何有效成交额、只有更早旧成交额 → 当前流动性未知 (覆盖不足)。
REASON_LIQUIDITY_UNOBSERVED = "liquidity_unobserved"


class UniverseBackfillDetailMissing(ValueError):
    """历史回补包缺 ``instrument_detail`` 时的可诊断拒绝码。

    2026-11-19 现场：``seal_universe_backfill`` 只封了
    ``stock_daily/calendar/sector_members``，``UniversePackAdapter`` 退回
    ``get_instrument_detail()`` 取不到 → 全部 ``listing_days=0`` →
    ``detail_missing`` 全排除、``investable_n=0``，但批仍 ``rc=0``。
    本异常在写库前抛出，保证「不写全排除假快照 + 可诊断错误码」。
    """

    code = "UNIVERSE_BACKFILL_DETAIL_MISSING"

    def __init__(self, message: str, *, stats: dict[str, Any]) -> None:
        super().__init__(f"{self.code}: {message}")
        self.stats = stats


REASON_DETAIL_MISSING = "detail_missing"

#: 取数异常类排除原因。只有这些原因构成的全排除才算「取数故障」，不是业务结论。
_DATA_INPUT_ANOMALY_REASONS = frozenset({REASON_DETAIL_MISSING, REASON_LIQUIDITY_UNOBSERVED})


def _next_business_day_quality(
    rows: list[dict[str, Any]], prior_investable_n: int, *, prior_snapshot_present: bool = True
) -> dict[str, Any]:
    """次日可投域发布前质量判定（UP-N02 / UP-3）。

    D 有快照而 D+1 全市场可投为 0 时，只凭「快照存在」会把取数异常发布成新的有效空。
    判据用**全部行排除原因的并集**：并集非空且落在取数异常集合
    （``detail_missing`` / ``liquidity_unobserved``）内即属取数异常——混合坏因、单一
    坏因都拒绝发布，不再要求「100% 同一坏因」；其余全排除形态（停牌/流动性/新股/ST
    等业务规则）保留为可披露的有效空，由调用方写 ``valid_empty``。

    A1-01 补：并集判据对「同一行叠加多原因」失效 —— ``detail_missing`` 必与业务原因
    共存，全市场 instrument_detail 取数失败时并集必然越出异常集合。故另立
    「100% 行缺 detail」为取数异常（与 ``_backfill_detail_gate`` 同口径）。

    ``prior_snapshot_present`` 为 False 表示当日（D）快照缺失：无从证明「没有收缩」，
    不得按无收缩处理，全排除时仍按收缩口径披露（UP-3）。
    """
    total = len(rows)
    investable_n = sum(1 for row in rows if row.get("in_investable"))
    detail_missing = sum(
        1 for row in rows if REASON_DETAIL_MISSING in (row.get("excluded_reasons") or [])
    )
    liquidity_unobserved = sum(
        1 for row in rows if REASON_LIQUIDITY_UNOBSERVED in (row.get("excluded_reasons") or [])
    )
    excluded_reasons: set[str] = set()
    for row in rows:
        if not row.get("in_investable"):
            excluded_reasons.update(str(reason) for reason in (row.get("excluded_reasons") or []))
    invalid = bool(
        total
        and investable_n == 0
        and excluded_reasons
        and (
            excluded_reasons <= _DATA_INPUT_ANOMALY_REASONS
            # A1-01：``collect_market_snapshot`` 对同一行会同时打多个排除原因 —— 取不到
            # instrument_detail 的行必带 ``detail_missing``，另按数据面叠加
            # ``st``/``suspended``/``illiquid``/``new_listing``。真实市场恒有停牌股与
            # 低流动性股，故 ``get_instrument_detail`` 全量失败时全市场并集必然越出
            # 取数异常集合，上面的「并集 ⊆ 异常集」判据恒不成立 ⇒ 取数故障被写成
            # investable_n=0 的有效空且 ok=True（下游 st/ms/bc 全线 rc=2，根因不可从
            # 心跳归因）。100% detail 缺失即取数异常，与历史侧
            # ``_backfill_detail_gate`` 的 fail-closed 口径对齐。
            or detail_missing == total
        )
    )
    shrink = bool(
        total and investable_n == 0 and (prior_investable_n > 0 or not prior_snapshot_present)
    )
    return {
        "total": total,
        "investable_n": investable_n,
        "prior_investable_n": prior_investable_n,
        "prior_snapshot_present": prior_snapshot_present,
        "detail_missing_n": detail_missing,
        "liquidity_unobserved_n": liquidity_unobserved,
        "excluded_reasons": sorted(excluded_reasons),
        "next_day_shrink": shrink,
        "invalid_input": invalid,
        "valid_empty": bool(shrink and not invalid),
    }


def _backfill_detail_gate(rows: list[dict[str, Any]], *, floor: float) -> dict[str, Any]:
    """历史回补落库前的 fail-closed 闸；不满足即抛错误码，不写任何行。"""
    total = len(rows)
    detail_missing_n = sum(
        1 for row in rows if "detail_missing" in (row.get("excluded_reasons") or [])
    )
    investable_n = sum(1 for row in rows if row.get("in_investable"))
    detail_coverage = (total - detail_missing_n) / total if total else 0.0
    stats = {
        "total": total,
        "investable_n": investable_n,
        "detail_missing_n": detail_missing_n,
        "detail_missing_ratio": (detail_missing_n / total) if total else 1.0,
        "detail_coverage": detail_coverage,
        "detail_coverage_floor": floor,
    }
    if total and detail_missing_n == total:
        raise UniverseBackfillDetailMissing(
            f"instrument_detail 缺失 {detail_missing_n}/{total} (100%)，"
            "拒绝写出全排除历史回补快照；请用目标业务日自己的官方快照重封包",
            stats=stats,
        )
    if investable_n == 0:
        raise UniverseBackfillDetailMissing(
            f"可投域 {total} 行全部被排除 (investable_n=0)，拒绝写出历史回补快照",
            stats=stats,
        )
    if detail_coverage < floor:
        raise UniverseBackfillDetailMissing(
            f"instrument_detail 覆盖率 {detail_coverage:.4f} 低于阈值 {floor:.4f}"
            f" (缺失 {detail_missing_n}/{total})，拒绝写出历史回补快照",
            stats=stats,
        )
    return stats


def _trailing_missing(market_days: list[_dt.date], have: set[_dt.date]) -> int:
    """截至最后一个市场日的尾部连续缺失天数 (停牌口径)."""
    n = 0
    for d in reversed(market_days):
        if d in have:
            break
        n += 1
    return n


def _as_bar_date(ts: Any) -> _dt.date:
    """行情 index 时间戳 → 日历日 (PIT 过滤共用)."""
    return ts.date() if hasattr(ts, "date") else _dt.datetime.fromisoformat(str(ts)).date()


def _listing_calendar(xtdata: Any, venue: str, cutoff: _dt.date) -> list[_dt.date]:
    """同源官方毫秒日历；价格样本不能替代上市年龄的交易日历。"""
    try:
        raw = xtdata.get_trading_dates(
            venue, start_time="", end_time=cutoff.strftime("%Y%m%d"), count=-1
        )
        if not isinstance(raw, list) or not raw:
            raise ValueError("官方交易日列表为空")
        days = sorted(
            {_dt.datetime.fromtimestamp(float(value) / 1000, CN_TZ).date() for value in raw}
        )
        last_day = cutoff if is_trading_day_strict(cutoff) else previous_trading_day(cutoff)
        if last_day not in days or days[-1] > cutoff:
            raise ValueError("官方交易日历未覆盖截止日或包含未来日期")
    except (AttributeError, OSError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{venue} 官方上市日历不可验证: {exc}") from exc
    return days


def collect_market_snapshot(
    xtdata: Any,
    cutoff: _dt.date,
    *,
    sector: str = _SECTOR,
    listing_days_min: int = 60,
    adv_min: float = 0.5,
    suspension_max: int = 50,
) -> list[dict[str, Any]]:
    """全市场机械快照: 返回 [{code,name,venue,listing_date,is_st,listing_days,
    adv_20d,suspension_days,in_investable,excluded_reasons}] (adv 单位亿元).

    adv_20d = cutoff 及以前末 20 个官方交易日内有效成交额的均值 (停牌日不计入,
    不编成 0); 该窗内无任何有效成交、只剩更早旧成交额时 adv_20d=None 并记
    ``liquidity_unobserved`` (UP-N01: 当前流动性未知, 不按旧额放行, 不进缓冲).
    整窗都没有有效成交额（含行情缺成交额列）同样记 ``liquidity_unobserved``，
    不记成 ``illiquid``——观测不到不等于流动性不足（UP-5）。

    cutoff = 数据截止日 (PIT: 只允许用 ≤cutoff 的数据; 快照归属日为 cutoff
    的下一交易日). in_investable 不含缓冲判定 (缓冲在 run_universe 侧结合
    历史行计算).
    """
    try:
        codes = list(xtdata.get_stock_list_in_sector(sector) or [])
    except Exception as e:
        logger.warning("可投域板块清单失败, 返回空快照: %r", e)
        return []
    if not codes:
        return []
    start = (cutoff - _dt.timedelta(days=_LOOKBACK_DAYS)).strftime("%Y%m%d")
    end = cutoff.strftime("%Y%m%d")
    try:
        # fill_data=False: xtdata 原生默认 True 会把停牌/缺口向后填成 0 量平价假 bar
        # (日期正是请求日、无任何标识) → have_days/停牌剔除/adv_20d 的「该日无 bar ⇒ 缺失」判据整面失效。
        bars = (
            xtdata.get_market_data_ex(
                [], codes, period="1d", start_time=start, end_time=end, fill_data=False
            )
            or {}
        )
    except Exception as e:
        logger.warning("可投域 1d 行情拉取失败, 返回空快照: %r", e)
        return []
    observed_days: set[_dt.date] = set()
    for df in bars.values():
        if df is None or len(df) == 0:
            continue
        for ts in df.index:
            d = _as_bar_date(ts)
            if d <= cutoff:
                observed_days.add(d)
    if not observed_days:
        logger.warning("可投域 1d 行情为空, 返回空快照")
        return []

    # 全局来源校验不能依赖某一票 IPO 恰好可解析；否则全缺 IPO 会绕过坏日历。
    listing_calendars = {
        venue: _listing_calendar(xtdata, venue, cutoff)
        for venue in sorted({str(symbol).split(".")[-1].upper() for symbol in codes})
    }
    # UP-04 (20261124 审计)：停牌按官方交易日计，市场日不由价格样本反推；观测窗
    # 起点取实际行情最早日 (生产包只装最近 22 个交易日, xtdata 直读为 400 自然日)。
    window_start = min(observed_days)
    window_days = {
        venue: [day for day in calendar if window_start <= day <= cutoff]
        for venue, calendar in listing_calendars.items()
    }
    observed_window = sorted(observed_days)
    rows: list[dict[str, Any]] = []
    for sym in codes:
        plain = str(sym).split(".")[0]
        venue = str(sym).split(".")[-1].upper() if "." in str(sym) else ""
        name = ""
        listing_date = ""
        detail_missing = False
        try:
            det = xtdata.get_instrument_detail(sym) or {}
        except Exception:
            det = {}
        name = str(det.get("InstrumentName") or "").strip()
        listing_date = str(det.get("OpenDate") or "").strip()
        if not name or not listing_date:
            detail_missing = True

        df = bars.get(sym)
        market_days = window_days.get(str(sym).split(".")[-1].upper()) or observed_window
        adv: float | None = None
        suspension_days = 0
        listing_days: int | None = None
        have_days: set[_dt.date] = set()
        liquidity_unobserved = False
        if df is not None and len(df):
            amounts: dict[_dt.date, float] = {}
            has_amount = "amount" in df.columns
            if not has_amount:
                logger.debug(
                    "可投域缺成交额列, 该票按无 ADV: code=%s columns=%s",
                    plain,
                    list(df.columns),
                )
            amt_col = df["amount"] if has_amount else None
            for i, ts in enumerate(df.index):
                d = _as_bar_date(ts)
                if d > cutoff:
                    continue
                have_days.add(d)
                if amt_col is None:
                    continue
                a = amt_col.iloc[i]
                if a is None:
                    continue
                try:
                    val = float(a)
                except (TypeError, ValueError):
                    logger.debug("可投域跳过脏成交额 bar: code=%s amount=%r", plain, a)
                    continue
                if math.isfinite(val):
                    amounts[d] = val
            # UP-N01：分母按官方交易日历的末 20 个交易日对齐，不取「最近 20 根 bar」——
            # 后者在停牌后会把停牌前的旧成交额当成当前流动性。窗内停牌日不计入均值，
            # 也不编造成 0；窗内一笔有效成交都没有而只有更早旧额时记覆盖不足。
            recent = [amounts[day] for day in market_days[-_ADV_WINDOW:] if day in amounts]
            if recent:
                adv = round(sum(recent) / len(recent) / 1e8, 6)  # 元 → 亿元 (U1 落库元纪律)
            elif amounts:
                liquidity_unobserved = True
            suspension_days = _trailing_missing(market_days, have_days)
        else:
            suspension_days = len(market_days)  # 无任何 bar → 视为长期停牌/退市

        if listing_date and len(listing_date) == 8 and listing_date.isdigit():
            try:
                ld = _dt.datetime.strptime(listing_date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            except ValueError:
                detail_missing = True
            else:
                calendar = listing_calendars[venue]
                if ld < calendar[0]:
                    detail_missing = True
                    logger.warning("%s 官方上市日历覆盖不足: IPO=%s, 起点=%s", sym, ld, calendar[0])
                else:
                    listing_days = sum(1 for day in calendar if ld <= day <= cutoff)
        else:
            detail_missing = True

        is_st = _name_is_banned(name)

        reasons: list[str] = []
        if detail_missing:
            reasons.append("detail_missing")
        if is_st:
            reasons.append("st")
        if listing_days is not None and listing_days < listing_days_min:
            reasons.append("new_listing")
        # 整个观测窗都没有 bar：真实停牌只知「不少于窗长」(左删失)。窗长短于阈值时
        # (生产包 22 < 50) 只看天数永远判不出停牌，缓冲又会把它永久留在域内，
        # 故整窗无 bar 一律按停牌剔除；suspension_days 仍如实记窗长，不编造。
        if suspension_days >= suspension_max or not have_days:
            reasons.append("suspended")
        if liquidity_unobserved or adv is None:
            # 无有效成交额（含整窗缺成交额列）不是「流动性不足」的业务结论：观测不到
            # 就是未知，记 liquidity_unobserved，供发布侧与缓冲侧按取数异常处理（UP-5）。
            reasons.append(REASON_LIQUIDITY_UNOBSERVED)
        elif adv < adv_min:
            reasons.append("illiquid")
        in_investable = 0 if reasons else 1
        rows.append(
            {
                "code": plain,
                "name": name,
                "venue": venue,
                "listing_date": listing_date,
                "market": "",
                "is_st": is_st,
                "listing_days": listing_days,
                "adv_20d": adv,
                "suspension_days": suspension_days,
                "in_investable": in_investable,
                "excluded_reasons": reasons,
            }
        )
    return rows


def _apply_buffer(
    rows: list[dict[str, Any]],
    prev_by_code: dict[str, list[tuple[bool, float | None]]],
    *,
    adv_min: float,
    adv_out: float,
    buffer_days: int,
) -> int:
    """缓冲规则: 已在域内 (prev in_investable=1) 且仅因流动性跌破进阈值者,
    除非连续 buffer_days 个快照日 adv 全部低于出阈值, 否则保留在域.
    整窗无 bar 的代码已带 ``suspended`` 原因, 不属「仅因流动性」, 不进缓冲 (UP-04).
    ``adv_20d`` 缺失表示流动性未知（不是「仍可观测」）：按**连续缺测天数**计入缓冲，
    达 ``buffer_days`` 即不再保留，避免 adv=None 的在域股被无限期留在域内（UP-5）。
    返回 buffer 保留条数."""
    kept = 0
    for r in rows:
        prev = prev_by_code.get(r["code"], [])
        was_in = bool(prev and prev[-1][0])
        if not was_in:
            continue
        reasons = r["excluded_reasons"]
        if reasons and reasons != ["illiquid"]:
            continue
        adv = r["adv_20d"]
        if adv is not None and adv >= adv_min:
            continue
        if adv is None:
            missing_days = 1
            for _in, value in reversed(prev):
                if value is not None:
                    break
                missing_days += 1
            if missing_days < buffer_days:
                r["in_investable"] = 1
                r["excluded_reasons"] = []
                kept += 1
            continue
        hist = [a for _in, a in prev if a is not None]
        take = max(buffer_days - 1, 0)
        hist = (hist[-take:] if take else []) + [adv]
        if len(hist) < buffer_days or any(a >= adv_out for a in hist):
            r["in_investable"] = 1
            r["excluded_reasons"] = []
            kept += 1
    return kept


def _pack_business_day(pack: Any) -> _dt.date | None:
    """取输入包声明的业务日；包未带该字段时返回 None（不猜包身份）。

    包身份是 PIT 取数的第一约束：调用方传什么日期都不能越过包自己的业务日。
    """
    payload = getattr(pack, "payload", pack)
    if not isinstance(payload, Mapping):
        return None
    raw = payload.get("business_day")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, _dt.datetime):
        return raw.date()
    if isinstance(raw, _dt.date):
        return raw
    text = str(raw).strip()
    try:
        if len(text) == 8 and text.isdigit():
            return _dt.date(int(text[:4]), int(text[4:6]), int(text[6:]))
        return _dt.date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError(f"universe pack business_day 非法: {raw!r}") from exc


def market_snapshot_loader_from_pack(
    pack: Any,
    today: _dt.date,
    *,
    listing_days_min: int = 60,
    adv_min: float = 0.5,
    suspension_max: int = 50,
) -> list[dict[str, Any]]:
    """只适配行情形状，复用现有可投域机械筛选与完整落库合同。

    输入包自带 ``business_day`` 时以包身份为准并只按更早的一侧裁剪：请求日晚于
    包业务日时不得读入包内未来 bar；请求日早于包业务日时按请求日裁剪，保持 PIT。
    日期矛盾不是静默通过，而是显式告警后按 ``min(请求日, 包业务日)`` 取数。
    """

    from my_trader_pkg.intel.universe_pack_adapter import UniversePackAdapter

    cutoff = today
    pack_day = _pack_business_day(pack)
    if pack_day is not None and pack_day != today:
        cutoff = min(today, pack_day)
        logger.warning(
            "可投域输入包业务日 %s 与请求日 %s 不一致，按 PIT 裁剪到 %s",
            pack_day.isoformat(),
            today.isoformat(),
            cutoff.isoformat(),
        )
    return collect_market_snapshot(
        UniversePackAdapter(pack),
        cutoff,
        listing_days_min=listing_days_min,
        adv_min=adv_min,
        suspension_max=suspension_max,
    )


def _recovery_blocked(message: str) -> dict[str, Any]:
    """缺口恢复失败: 与其它阻断返回同形, 保留旧结论、不写任何快照。"""
    return {
        "batch": "universe",
        "ok": False,
        "blocked": True,
        "preserve_previous": True,
        "executable_set": [],
        "message": message,
    }


def run_universe(
    cfg: IntelConfig,
    *,
    today: _dt.date | None = None,
    xtdata: Any = None,
    store: Any = None,
    market_input_pack: Any = None,
    market_snapshot_loader: Any = None,
    require_market_input_pack: bool = False,
    historical_rebuild: bool = False,
    recovery_biz_date: _dt.date | None = None,
    generated_rows: dict[str, Any] | None = None,
    expected_start_day: _dt.date | None = None,
) -> dict[str, Any]:
    """端到端: 拉快照 → 缓冲 → 落盘 → 心跳. 返回统计 dict.

    正常路径只写 next_trading_day(today)。recovery_biz_date 是**显式**缺口
    恢复入口 (2026-11-16 实证: D 批漏跑后 D+1 快照没有任何生成者): 只补该日
    缺失快照, 源数据日固定为其上一交易日, 已存在则拒绝覆盖, 且不写常规心跳
    (避免冒充「运行日 universe 已跑」), 不影响正常批的 PIT 语义。命令行入口见
    scripts/recover_universe_day.py (按 --biz-date 构造固定日线输入后调用本参数)。
    """
    if generated_rows is not None:
        generated_rows.clear()
    payload = getattr(market_input_pack, "payload", market_input_pack)
    is_backfill = isinstance(payload, dict) and payload.get("purpose") == "backfill"
    if recovery_biz_date is not None and historical_rebuild:
        return _recovery_blocked("缺口恢复入口与历史回补互斥: 历史日重建请走 backfill pack")
    if historical_rebuild:
        if not is_backfill or today is None or today >= _cn_cutoff():
            raise ValueError("历史可投域只接受显式历史日和 backfill pack")
        # 直接业务调用也不能跳过来源验证；正式 CLI 另校验真实质量原件。
        from my_trader_pkg.intel.market_data import MarketInputPack

        MarketInputPack.from_dict(payload, verify_references=True).validate_for_batch(
            "universe", verify_references=True, historical_date=today
        )
    elif is_backfill:
        return {
            "batch": "universe",
            "ok": False,
            "blocked": True,
            "message": "backfill pack 只允许显式历史回补入口",
            "stats": {},
        }
    if require_market_input_pack and market_input_pack is None:
        return {
            "batch": "universe",
            "ok": False,
            "degraded": True,
            "blocked": True,
            "preserve_previous": True,
            "executable_set": [],
            "message": "缺少 MarketInputPack，保留旧结论不覆盖",
        }
    if require_market_input_pack and not callable(market_snapshot_loader):
        return {
            "batch": "universe",
            "ok": False,
            "degraded": True,
            "blocked": True,
            "preserve_previous": True,
            "executable_set": [],
            "message": "MarketInputPack 未提供显式 universe adapter，保留旧结论不覆盖",
        }
    if xtdata is None and not require_market_input_pack:
        return {
            "batch": "universe",
            "ok": False,
            "degraded": True,
            "status": "BLOCKED",
            "rc": 2,
            "blocked": True,
            "preserve_previous": True,
            "executable_set": [],
            "message": "缺少显式 MiniQMT 行情 adapter，保留旧结论",
            "stats": {"blocked": True, "preserve_previous": True, "executable_set": []},
        }
    run_day = _cn_cutoff()
    if expected_start_day is not None and run_day != expected_start_day:
        return {
            "batch": "universe",
            "ok": False,
            "degraded": False,
            "message": "可投域批次启动期间跨日，保留旧结论",
            "stats": {"blocked": True, "preserve_previous": True, "executable_set": []},
        }
    recovery = recovery_biz_date is not None
    if recovery_biz_date is not None:
        # 缺口恢复 (2026-11-16 实证): D 批漏跑 ⇒ D+1 快照永无生成者, D+1 再跑
        # 只写 D+2。显式目标日只补缺口: 源数据日固定为该目标的上一交易日, 与
        # 正常批 (D 批写 next_trading_day(D)) 的 PIT 口径一致; 只在显式调用时
        # 生效, 正常路径分支完全不变。
        if recovery_biz_date > run_day:
            return _recovery_blocked(
                f"可投域缺口恢复拒绝未来目标: {recovery_biz_date} > 运行日 {run_day}"
            )
        if not is_trading_day_strict(recovery_biz_date):
            return _recovery_blocked(f"可投域缺口恢复目标不是确认交易日: {recovery_biz_date}")
        source_day = snapshot_cutoff(recovery_biz_date)
        if today is not None and today != source_day:
            return _recovery_blocked(
                f"可投域缺口恢复的源数据日必须为 {source_day} "
                f"(目标 {recovery_biz_date} 的上一交易日)"
            )
        today = source_day
        biz_date = recovery_biz_date
    else:
        today = today or run_day
        # 标签口径唯一家 universe_label: 盘后产物标签 = next_trading_day(批业务日)。
        biz_date = afterclose_universe_label(today)
    confirmed = is_trading_day_strict(biz_date)
    calendar_metadata = {
        "calendar_confirmed": confirmed,
        "calendar_degradation_reasons": (
            []
            if confirmed
            else [
                "calendar_out_of_range"
                if calendar_degraded_for(biz_date)
                else "calendar_unconfirmed"
            ]
        ),
    }
    cfg.ensure_dirs()
    from my_trader_pkg.intel.store import IntelStore

    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        if recovery and st.universe_snapshot_exists(biz_date):
            return _recovery_blocked(
                f"可投域缺口恢复目标 {biz_date} 已有快照, 拒绝覆盖 (恢复入口只补缺口)"
            )
        if require_market_input_pack:
            rows = list(market_snapshot_loader(market_input_pack, today) or [])
        else:
            rows = collect_market_snapshot(
                xtdata,
                today,
                listing_days_min=cfg.universe_listing_days_min,
                adv_min=cfg.universe_adv_20d_min,
                suspension_max=cfg.universe_suspension_days_max,
            )
        if not rows:
            return {
                "batch": "universe",
                "ok": False,
                "blocked": True,
                "preserve_previous": True,
                "executable_set": [],
                "message": "行情拉取失败 (空快照)",
            }
        # 历史回补 fail-closed 闸 (2026-11-19 M-2)：缺 instrument_detail 时
        # 全量 detail_missing 会把快照写成 5224 行 / 可投 0 的假产物且 rc=0。
        # 在缓冲与落库之前拒绝，错误码随收据外露；生产当期批不受影响。
        backfill_detail_gate: dict[str, Any] | None = None
        if historical_rebuild:
            backfill_detail_gate = _backfill_detail_gate(
                rows, floor=cfg.universe_detail_coverage_floor
            )
        # 缓冲历史: 取 biz_date 之前最近 N 个快照日的行, 组 {code: [(in_investable, adv)]}
        # before=biz_date 是 PIT 语义 (§11.5 历史重建): 默认口径取全表最新 N 个日期,
        # 对历史 biz_date 会整段落空 → 缓冲静默失效 (2026-09-12 修复)。
        prev_by_code: dict[str, list[tuple[bool, float | None]]] = {}
        for d in st.universe_dates(limit=cfg.universe_buffer_days + 1, before=biz_date):
            for r in st.universe_rows(d):
                prev_by_code.setdefault(r["code"], []).append(
                    (bool(r.get("in_investable")), r.get("adv_20d"))
                )
        buffer_kept = _apply_buffer(
            rows,
            prev_by_code,
            adv_min=cfg.universe_adv_20d_min,
            adv_out=cfg.universe_adv_20d_out,
            buffer_days=cfg.universe_buffer_days,
        )
        # PIT 近似披露以行情包自报为准：``historical_day`` 包比本模块回补包多声明
        # ``instrument_detail_current_snapshot``，消费端已在
        # ``validate_backfill_contract`` 校验「已知 + 必需」子集，这里不得再写死
        # 两项而漏报当期快照近似（明细参与 ST/上市天数判定，属可投域 PIT 结论）。
        if historical_rebuild:
            from my_trader_pkg.intel.market_data.universe_backfill import (
                pit_approximation_disclosure,
            )

            pit_approximations = list(pit_approximation_disclosure(payload)["consumed"])
        else:
            pit_approximations = ["name_st_current_approximation", "delisted_absent"]
        backfill_metadata = (
            {
                "run_kind": "backfill",
                "execution_blocked": True,
                "promotion_eligible": False,
                "target_cutoff": today.isoformat(),
                "pack_id": payload.get("pack_id"),
                "pit_approximations": pit_approximations,
            }
            if historical_rebuild
            else None
        )
        # 恢复的持久留痕: 与回补共用同一 metadata 键位, 但 run_kind 明确区分,
        # 且 promotion_eligible=True —— 缺口补的是当期缺失快照, 不是执行阻断包。
        recovery_metadata = (
            {
                "run_kind": "gap_recovery",
                "execution_blocked": False,
                "promotion_eligible": True,
                "target_biz_date": biz_date.isoformat(),
                "source_day": today.isoformat(),
                "daily_market_input": getattr(xtdata, "evidence", None),
                "pit_approximations": ["name_st_current_approximation", "delisted_absent"],
            }
            if recovery
            else None
        )
        prior_investable_n = 0
        # D 日快照缺失时「前一份可投数」无从证明：不得把它当成「无收缩」（UP-3）。
        prior_snapshot_present = True
        if not historical_rebuild and not recovery:
            prior_snapshot_present = st.universe_snapshot_exists(today)
            if prior_snapshot_present:
                try:
                    prior_investable_n = int(
                        st.universe_summary(
                            today, detail_coverage_floor=cfg.universe_detail_coverage_floor
                        ).get("investable_n")
                        or 0
                    )
                except (OSError, TypeError, ValueError):
                    prior_investable_n = 0
                    prior_snapshot_present = False
        next_day_quality = _next_business_day_quality(
            rows, prior_investable_n, prior_snapshot_present=prior_snapshot_present
        )
        if next_day_quality["invalid_input"]:
            return {
                "batch": "universe",
                "ok": False,
                "degraded": True,
                "blocked": True,
                "preserve_previous": True,
                "executable_set": [],
                "message": (
                    f"次日可投域异常收缩且取数证据不完整（detail_missing="
                    f"{next_day_quality['detail_missing_n']}/{len(rows)}, "
                    f"liquidity_unobserved={next_day_quality['liquidity_unobserved_n']}/{len(rows)}），"
                    "拒绝发布新的有效空，保留旧结论"
                ),
                "stats": {"quality": next_day_quality, "preserve_previous": True},
            }
        if historical_rebuild:
            # 修复后的重跑必须能覆盖同业务日既有回补快照（否则坏产物永占
            # 该日）；store 侧只放行 run_kind=backfill 的同类行，生产行照旧拒绝。
            st.upsert_universe(
                biz_date,
                rows,
                calendar_metadata=calendar_metadata,
                missing_only=True,
                backfill_metadata=backfill_metadata,
                replace_backfill=True,
            )
        elif recovery:
            try:
                st.upsert_universe(
                    biz_date,
                    rows,
                    calendar_metadata=calendar_metadata,
                    missing_only=True,
                    backfill_metadata=recovery_metadata,
                )
            except ValueError as exc:
                # missing_only 在事务内复核存在性; 并发写入时同样只补缺口。
                return _recovery_blocked(f"可投域缺口恢复写入被拒绝: {exc}")
        else:
            st.upsert_universe(biz_date, rows, calendar_metadata=calendar_metadata)
        if generated_rows is not None:
            # 只传递刚成功写入的本轮参数，不从既有快照反推生成成功。
            generated_rows.update(business_day=biz_date, rows=[dict(row) for row in rows])
        summary = st.universe_summary(
            biz_date, detail_coverage_floor=cfg.universe_detail_coverage_floor
        )
        # 历史日重建标注 (SPEC §11.5「任意历史日重建可投域」): biz_date 不晚于
        # 当日 = 重建既有日 (当期批的 biz_date = 次日, 恒在未来)。PIT 近似边界
        # 诚实披露 (不冒充完备 PIT): ① 名称/ST 取当前 instrument 元信息 —— 历史
        # 名称不可得, 当期 ST 已摘帽者漏拦、后 ST 者误拦; ② 已退市标的不在当前
        # 板块清单 (幸存者偏差残留)。「当时未上市」由行情窗口无 bar 自动剔除
        # (listing_days=0 → new_listing 闸), 非近似。
        # 按启动时的日期判定；当期批结束跨午夜也要记录 D 快照的缺档。
        pit_rebuild = biz_date <= run_day
        # F-19 (20261003 审计) / pool_contract.md §6 P-20260925-8 硬约束第 1 条:
        # 「生成次日产物」的当期批, 成功判据必须包含「上游语义日产物已存在」——
        # ok 不能只反映 D+1 快照写成功。当日语义日 D (= today, 由 D-1 盘后批
        # 生成) 无快照 = D-1 批断链, D 日池扫描 (st/ms/bc) 将全线 fail-closed
        # 而顶层零告警 (2026-09-23 事故: 实测 D 为 0 行、D+1 有 5224 行仍
        # ok=True)。历史重建 (pit_rebuild=True) 豁免: 重建历史日无「当日下游
        # 消费」语义, 该判据只对当期批接线。
        daily_snapshot_missing = bool(not pit_rebuild and not st.universe_snapshot_exists(today))
        if daily_snapshot_missing:
            logger.warning(
                "当日语义日 %s 的可投域快照缺失 (D-1 批断链): D 日池扫描将全线"
                " fail-closed, 本批判失败 (P-20260925-8 硬约束第 1 条)",
                today,
            )
        stats: dict[str, Any] = {
            "biz_date": biz_date.isoformat(),
            "cutoff": today.isoformat(),
            "total": summary.get("total", len(rows)),
            "investable_n": summary.get("investable_n", 0),
            "excluded": summary.get("excluded", {}),
            "coverage": summary.get("coverage"),
            "degraded": bool(summary.get("degraded")),
            "metadata_degraded": summary["metadata_degraded"],
            "calendar_confirmed": summary["calendar_confirmed"],
            "calendar_degraded": summary["calendar_degraded"],
            "calendar_degradation_reasons": summary["calendar_degradation_reasons"],
            "buffer_kept": buffer_kept,
            "pit_rebuild": pit_rebuild,
            "pit_approximations": (pit_approximations if pit_rebuild else []),
            "daily_snapshot_missing": daily_snapshot_missing,
            "next_day_quality": next_day_quality,
        }
        if recovery:
            # 正常批的 stats/心跳形状保持原样, 恢复信息只在本入口出现。
            stats["recovery"] = {
                "target_biz_date": biz_date.isoformat(),
                "source_day": today.isoformat(),
            }
        if backfill_detail_gate is not None:
            stats["backfill_detail_gate"] = backfill_detail_gate
        # date = 运行日 (watchdog 日更 date 校验口径), 与 stats.biz_date
        # (归属交易日) 分离 —— 混用会跨日误报「当日未运行」
        if historical_rebuild:
            stats.update(backfill_metadata or {})
        elif recovery:
            # 恢复不是正常当期批: 写常规心跳会冒充「运行日 universe 已运行」,
            # 故只保留快照 metadata + stats + 日志留痕。
            logger.warning(
                "可投域缺口恢复: 目标 %s (源数据日 %s), 不写常规心跳",
                biz_date,
                today,
            )
        else:
            write_heartbeat("universe", data_dir=cfg.data_dir, date=today, **stats)
        logger.info(
            "可投域快照: %s (总 %d / 可投 %d / 缓冲保留 %d%s)",
            biz_date,
            stats["total"],
            stats["investable_n"],
            buffer_kept,
            ", 历史重建 PIT 近似" if pit_rebuild and not recovery else "",
        )
        return {
            "batch": "universe",
            # A1-01：数据异常导致的「假空」已由上方 invalid_input 闸 fail-closed；
            # 纯业务原因的全排除是文档化「有效空」，仍按 ok 披露，不在此扩大拒绝面。
            "ok": not daily_snapshot_missing,
            "degraded": stats["degraded"],
            "metadata_degraded": stats["metadata_degraded"],
            "calendar_confirmed": stats["calendar_confirmed"],
            "calendar_degraded": stats["calendar_degraded"],
            "calendar_degradation_reasons": stats["calendar_degradation_reasons"],
            "message": (
                f"可投域快照缺口恢复落盘 (目标 {biz_date.isoformat()}, "
                f"源数据日 {today.isoformat()}, 仅补缺口不覆盖)"
                if recovery
                else (
                    f"可投域快照落盘 (历史重建 {biz_date.isoformat()}, "
                    "PIT 近似: 名称/ST 当前值 + 已退市缺失)"
                    if pit_rebuild
                    else (
                        f"可投域快照落盘, 但当日语义日 {today.isoformat()} 快照缺失"
                        " (D-1 批断链, D 日下游将 fail-closed)"
                        if daily_snapshot_missing
                        else "可投域快照落盘"
                    )
                )
            ),
            "stats": stats,
        }
    finally:
        if own_store:
            st.close()


def load_daily_bars(
    xtdata: Any,
    symbols: list[str],
    start: _dt.date,
    end: _dt.date,
    fill_data: bool = False,
) -> dict[str, Any]:
    """批量 1d 行情供给 (池 × NT 回测整合 SPEC 20260825 §11 数据统一).

    返回 {xt_symbol: DataFrame}; 拉取失败返回空 dict (fail-visible 由调用方
    标注口径)。symbols 须带交易市场后缀 (``600000.SH``, 与 get_market_data_ex
    契约一致); collect_market_snapshot 的快照口径与本函数共享同一拉取语义,
    本函数只供行情不产快照行。

    **默认 ``fill_data=False``**（2026-10-02 B3 翻转；原为 ``True`` 沿用 xtquant
    默认）。翻转理由（口径复核 §4 D-2）：本函数是**池 × NT 回测的统一行情供给**，
    消费面（``research/pool_backtest`` / ``research/portfolio_simulator`` /
    ``research/bc_nt_backtest`` / ``intel/lt/cli``）**全部**是「期望日无 bar = 停牌
    /数据到头」语义；默认 ``True`` 会让「调用方忘了声明」静默吃到**合成平价 bar**
    (close=最后真实收盘, volume=0; 2026-09-12 实证 000300.SH 合成尾 12 根) ⇒
    停牌成员照常成交、覆盖率/新鲜度闸被拉到「全码都有当日 bar」。
    确需填充的探测面请**显式**传 ``fill_data=True``，并在调用点写明理由
    （机械闸同样只认显式声明：``scripts/check_fill_data_explicit.py``）。
    """
    if not symbols:
        return {}
    try:
        # 显式转发口径形参 (在调用点写出 fill_data —— 填充柱日期=请求日, 会击穿
        # 消费方「该日无 bar ⇒ 停牌」判据)。
        kwargs: dict[str, Any] = {
            "period": "1d",
            "start_time": start.strftime("%Y%m%d"),
            "end_time": end.strftime("%Y%m%d"),
        }
        bars = xtdata.get_market_data_ex([], list(symbols), **kwargs, fill_data=fill_data) or {}
    except Exception as e:
        logger.warning("1d 行情拉取失败 (start=%s end=%s): %r", start, end, e)
        return {}
    return {str(k): v for k, v in bars.items() if v is not None and len(v)}


def _cn_cutoff() -> _dt.date:
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


__all__ = [
    "collect_market_snapshot",
    "load_daily_bars",
    "market_snapshot_loader_from_pack",
    "next_trading_day",
    "run_universe",
]
