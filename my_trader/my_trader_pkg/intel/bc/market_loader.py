"""bc 行情装载器 —— bc_scan 日批的默认取数 (SPEC 20260912 §5.4 数据面)。

与 ``st.market_loader`` 同构，但窗口更长：bc 的选股层要用 **250 日新高**（副属性
"新高"）、**60 日跌幅分位**（副属性 "超跌"）、**6/12/20 日线**（形态层）与
**连板序列**（辨识度高度因子），故取 ``_LOOKBACK_TD`` 个交易日（默认 260）。

数据面口径（与 P0 基率 ``bc.baserate`` 一致）：
- 1d 由 xtdata ``get_market_data_ex`` 只读批量取（禁手解析 .DAT）；裸码经
  ``route_plain_to_xt_symbol`` 带后缀；
- 涨停/连板判定复用 ``st.board_series``（其内部接 ``momentum_entry`` 涨停价权威），
  本模块**不另写判定**；
- 指数日线（长下影/不破低/缩量底部信号输入）双候选诚实探测，不可得则空列表 +
  批侧留痕（底部信号不可判，不 fail-closed）。

**字段面（2026-09-13 深检修复）**：st 权威序列 ``BoardRow`` 只带
``close/pre_close/amount/high`` —— **没有 open/low/volume**，而 bc 的 ``Bar.valid``
要求 OHLC 全有限 → 直接映射会让全部 bar 恒判不可算（实机后果：``closes_today`` 恒空 →
覆盖率硬线恒破 → 日批**永远降级、零产出**）。故本模块在权威序列之外**独立补取**
``open/low/volume`` 三列（同窗口同后缀码、``dividend_type="none"``）并按 (code, date)
合并；补不到的日期**不伪造**（bar 保持不可算，批侧以 ``bars_unusable_n`` 留痕）。

流通市值用**当期** ``FloatVolume`` × 当日收盘（历史股本未还原的近似，已知局限，
与 P0 报告 §5-2 同款声明）；``get_instrument_detail`` 必须传**带后缀**符号
（裸码返回 None —— 2026-09-13 深检实证）。每股公积金（``_fetch_jgjj``）走
``get_financial_data(PershareIndex)`` 的 ``s_fa_surpluscapitalps``，**按公告日
（``m_anntime``）做 PIT 闸**（见 ``jgjj_asof`` —— ``end_time`` 只过滤报告期，
照抄末行会吃到未公告财报）；取不到按缺读数处理（加分项不伪造）。
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import logging
import math
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Any

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.fetch import INDEX_CANDIDATES as _INDEX_CANDIDATES
from my_trader_pkg.intel.market_data_sync import feed_day_stats
from my_trader_pkg.market.trading_session import previous_trading_day

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.bc.market_loader")

#: 取数窗口（交易日）：250 日新高 + 60 日跌幅 + 形态均线 + 连板序列的并集
_LOOKBACK_TD = 260
#: 权威序列缺列（BoardRow 无这三列）→ 独立补取；补不到不伪造
_EXTRA_FIELDS = ("open", "low", "volume")
_EXTRA_BATCH = 500
#: 财务面（每股公积金）——`PershareIndex.s_fa_surpluscapitalps`，送转预期加分的唯一输入
_FIN_TABLE = "PershareIndex"
_FIN_JGJJ_FIELD = "s_fa_surpluscapitalps"
_EPS = 1e-9


@dataclasses.dataclass
class _JgjjReadEvidence:
    successful_calls: int = 0
    failed_calls: int = 0
    zero_codes: set[str] = dataclasses.field(default_factory=set)
    invalid_codes: set[str] = dataclasses.field(default_factory=set)


def _fetch_extra(
    xtdata: Any,
    syms: list[str],
    start: _dt.date,
    end: _dt.date,
    *,
    read_evidence: dict[str, Any] | None = None,
) -> dict[str, dict[str, tuple[float, float, float]]]:
    """补取 ``open/low/volume``（``BoardRow`` 结构性缺列）→ {code: {iso_date: (o, l, v)}}。

    分片批量；单批失败**留痕后跳过**（不伪装成功、不伪造值）；非有限值一律丢弃，
    由 ``Bar.valid`` 兜底判不可算。
    """
    out: dict[str, dict[str, tuple[float, float, float]]] = {}
    successful_calls = failed_calls = 0
    if read_evidence is not None:
        read_evidence.clear()
        read_evidence.update(status="not_requested", successful_calls=0, failed_calls=0)
    for i in range(0, len(syms), _EXTRA_BATCH):
        batch = syms[i : i + _EXTRA_BATCH]
        try:
            part = read_daily_frames(
                xtdata,
                list(_EXTRA_FIELDS),
                batch,
                period="1d",
                start_time=start.strftime("%Y%m%d"),
                end_time=end.strftime("%Y%m%d"),
                dividend_type="none",
                fill_data=False,
            )
        except Exception as e:  # 单批异常不静默（silent_swallow 零容忍）
            failed_calls += 1
            logger.warning("补取 open/low/volume 失败 batch=%d: %r", i, e)
            continue
        successful_calls += 1  # 正常空返回不等于读取故障。
        for sym, frame in (part or {}).items():
            if frame is None or len(frame) == 0:
                continue
            code = str(sym).split(".")[0]
            per_day: dict[str, tuple[float, float, float]] = {}
            for day in frame.index:
                raw = str(day)
                iso = f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}" if len(raw) == 8 else raw
                vals = tuple(_as_float(frame.loc[day, f]) for f in _EXTRA_FIELDS)
                if any(v is None for v in vals):
                    continue  # 缺任一列 → 不给该日补值（不伪造）
                open_v, low_v, volume_v = vals
                assert open_v is not None and low_v is not None and volume_v is not None
                if open_v <= 0 or low_v <= 0 or volume_v < 0:
                    continue
                per_day[iso] = (open_v, low_v, volume_v)
            if per_day:
                out[code] = per_day
    if read_evidence is not None and syms:
        read_evidence.update(
            status=(
                "all_failed"
                if failed_calls and not successful_calls
                else "partial_failure"
                if failed_calls
                else "read_succeeded"
            ),
            successful_calls=successful_calls,
            failed_calls=failed_calls,
        )
    return out


def jgjj_pit_rows(
    xtdata: Any,
    syms: list[str],
    start: str,
    end: str,
    *,
    read: _JgjjReadEvidence | None = None,
) -> dict[str, list[tuple[str, str, float]]]:
    """每股公积金**逐报告期原始行** → ``{裸码: [(报告期, 公告日, 值), ...]}``。

    ``get_financial_data(PershareIndex)`` 除 ``s_fa_surpluscapitalps``（元/股）外还带
    两个时点列 ``m_timetag``（报告期）/ ``m_anntime``（公告日），**必须两列都留**：
    ``end_time`` 只按 ``m_timetag`` 过滤、**不按 ``m_anntime``** —— 实测
    ``end_time=20260701`` 仍返回报告期 ``20260630``（公告日 ``20260825``）的行，
    照抄「取末行」会吃到**当时尚未公告**的财报（前视）。缺列/取数失败**留痕跳过**，
    常规及基率回放保留逐期有限正值。历史取证按截止选定最新可见报告，只有其正值才加分。
    基率回放同调本函数（禁第二实现）。
    """
    out: dict[str, list[tuple[str, str, float]]] = {}
    historical_bool_types: tuple[type, ...] = ()
    if read is not None:
        from numpy import bool_

        historical_bool_types = (bool, bool_)
    for i in range(0, len(syms), _EXTRA_BATCH):
        batch = syms[i : i + _EXTRA_BATCH]
        try:
            data = xtdata.get_financial_data(
                batch, table_list=[_FIN_TABLE], start_time=start, end_time=end
            )
        except Exception as e:  # 留痕非静默
            if read is not None:
                read.failed_calls += 1
            logger.warning("财务取数失败 batch=%d: %r", i, e)
            continue
        if read is not None:
            if not isinstance(data, dict):
                read.failed_calls += 1
                logger.warning("财务取数返回格式错误 batch=%d: %s", i, type(data).__name__)
                continue
            read.successful_calls += 1
        for sym, tables in (data or {}).items():
            code = str(sym).split(".", 1)[0]
            frame = (tables or {}).get(_FIN_TABLE) if isinstance(tables, dict) else None
            if frame is None:
                if read is not None and tables is not None and not isinstance(tables, dict):
                    read.invalid_codes.add(code)
                continue
            if not hasattr(frame, "columns"):
                if read is not None:
                    read.invalid_codes.add(code)
                continue
            if len(frame) == 0:
                continue
            if not {_FIN_JGJJ_FIELD, "m_timetag", "m_anntime"}.issubset(frame.columns):
                if read is not None:
                    read.invalid_codes.add(code)
                logger.debug("财务面缺时点列, 跳过 %s", sym)
                continue
            records = zip(
                frame["m_timetag"].tolist(),
                frame["m_anntime"].tolist(),
                frame[_FIN_JGJJ_FIELD].tolist(),
                strict=False,
            )
            if read is not None:
                row = _select_historical_jgjj(records, end, code, read, historical_bool_types)
                if row is not None:
                    out[code] = [row]
                continue
            rows: list[tuple[str, str, float]] = []
            for timetag, anntime, raw in records:
                val = _as_float(raw)
                if val is not None and val > 0:
                    rows.append((str(timetag), str(anntime), val))
            if rows:
                out[code] = rows
    return out


def _valid_announcement_date(announcement: str) -> bool:
    return len(announcement) == 8 and announcement.isdigit()


def _is_calendar_date(value: str) -> bool:
    if not _valid_announcement_date(value):
        return False
    try:
        _dt.date.fromisoformat(value)
    except ValueError:
        valid = False
    else:
        valid = True
    return valid


def _select_historical_jgjj(
    records: Iterable[tuple[Any, Any, Any]],
    cutoff: str,
    code: str,
    read: _JgjjReadEvidence,
    boolean_types: tuple[type, ...],
) -> tuple[str, str, float] | None:
    """先验证期次和可见性，再按（报告期，公告日）确定参与历史加分的一期。"""
    selected: tuple[str, str] | None = None
    value: float | None = None
    invalid_dates = False
    for timetag, anntime, raw in records:
        announcement = str(anntime)
        if not _is_calendar_date(announcement):
            invalid_dates = True
            continue
        if announcement > cutoff:
            continue
        period = str(timetag)
        if not _is_calendar_date(period) or period > announcement:
            invalid_dates = True
            continue
        rank = (period, announcement)
        if selected is not None and rank < selected:
            continue
        parsed = None if isinstance(raw, boolean_types) else _as_float(raw)
        amount = parsed if parsed is not None and parsed >= 0 else None
        if selected == rank and amount != value:
            value = None
        else:
            selected, value = rank, amount
    if selected is None:
        if invalid_dates:
            read.invalid_codes.add(code)
    elif value is None:
        read.invalid_codes.add(code)
    elif value == 0:
        read.zero_codes.add(code)
    else:
        return selected[0], selected[1], value
    return None


def jgjj_asof(rows: Sequence[tuple[str, str, float]], biz_date: _dt.date) -> float | None:
    """PIT 口径每股公积金：**公告日 ≤ biz_date** 的报告中「报告期最新」的那条读数。

    公告日晚于 ``biz_date`` 的行一律不可见（当时还拿不到）；窗口内无任何已公告行 →
    None（调用方按「读数不可得」处理，不估算补位）。
    """
    iso = biz_date.strftime("%Y%m%d")
    best: tuple[str, str, float] | None = None
    for timetag, anntime, value in rows:
        if not _valid_announcement_date(anntime) or anntime > iso:
            continue
        if best is None or (timetag, anntime) > (best[0], best[1]):
            best = (timetag, anntime, value)
    return best[2] if best is not None else None


def _fetch_jgjj(
    xtdata: Any,
    syms: list[str],
    biz_date: _dt.date,
    *,
    read_evidence: dict[str, Any] | None = None,
) -> dict[str, float]:
    """每股公积金（送转预期加分的 jgjj 腿，§6.2/§5.4「xtquant_market 财务底座」）。

    PIT 口径见 ``jgjj_asof``（**公告日闸**）；批量调用（实测 200 码 1.4s → 全市场
    约 40s，日批可承受）；未公告/非有限/取不到 → 不入字典（加分项按缺读数处理，
    **不伪造**）。取数原语与基率回放共用 ``jgjj_pit_rows``（禁第二实现）。
    """
    start = (biz_date - _dt.timedelta(days=400)).strftime("%Y%m%d")
    read = _JgjjReadEvidence() if read_evidence is not None else None
    rows_by_code = jgjj_pit_rows(xtdata, syms, start, biz_date.strftime("%Y%m%d"), read=read)
    out: dict[str, float] = {}
    for code, rows in rows_by_code.items():
        val = jgjj_asof(rows, biz_date)
        if val is not None:
            out[code] = val
    if read_evidence is not None and read is not None:
        codes = {sym.split(".", 1)[0] for sym in syms}
        zero_only = (read.zero_codes & codes) - out.keys()
        covered = (out.keys() & codes) | zero_only
        invalid = (read.invalid_codes & codes) - covered
        if not syms:
            state = "not_requested"
        elif read.failed_calls:
            state = "partial_failure" if read.successful_calls else "all_failed"
        elif invalid:
            state = "partial_failure" if covered else "invalid_response"
        elif not covered:
            state = "empty"
        else:
            state = "ok" if covered == codes else "partial_coverage"
        read_evidence.update(
            state=state,
            symbols_n=len(codes),
            covered_n=len(covered),
            zero_covered_n=len(zero_only),
            invalid_symbols_n=len(invalid),
            successful_calls=read.successful_calls,
            failed_calls=read.failed_calls,
        )
    return out


def _as_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def lookback_start(biz_date: _dt.date) -> _dt.date:
    """bc 取数窗口起点：业务日前第 ``_LOOKBACK_TD`` 个交易日（交易日历换算，唯一实现）。

    文件输入装载器（``pool_file_inputs``）按同一起点裁剪日线（C-11），与本模块逐日
    读取的窗口逐位一致，故不改变 bc 任何读数。
    """
    start = biz_date
    for _ in range(_LOOKBACK_TD):
        start = previous_trading_day(start)
    return start


def _default_market_loader(
    cfg: Any, codes: list[str], biz_date: _dt.date, *, xtdata: Any = None, jgjj_loader: Any = None
) -> dict[str, Any]:
    """默认行情装载器（批内实跑；测试注入 fake 覆盖）。

    返回键：``bars_by_code`` / ``closes_today`` / ``closes_prev`` /
    ``limit_up_codes_1d`` / ``limit_down_codes`` / ``boards_today`` /
    ``boards_prev`` / ``last_bar_day`` / ``feed_day`` / ``index_ret`` /
    ``index_bars`` / ``float_mv_by_code``（**市值**，元）/ ``float_shares_by_code``
    （**股本**，股；作顶换手记录用，两者语义不同不可混用）/ ``list_days_ago``
    / ``amounts_today`` / ``ret60_by_code`` / ``timings``（C-11 分段计时秒数，只留痕）。
    """
    if xtdata is None:
        from xtquant import xtdata as sdk_xtdata

        xtdata = sdk_xtdata

    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.st import board_series as stb

    syms: list[str] = []
    sym_by_code: dict[str, str] = {}
    for code in codes:
        try:
            sym = route_plain_to_xt_symbol(code)
        except Exception as e:  # 留痕非静默（silent_swallow 零容忍）
            logger.debug("代码后缀路由失败, 跳过 %s: %r", code, e)
            continue
        if sym:
            syms.append(sym)
            sym_by_code[str(code)] = str(sym)
    # C-11 分段计时：只留痕各段耗时（秒），不参与任何判定。
    timings: dict[str, float] = {}
    mark = time.perf_counter()

    def _lap(name: str) -> None:
        nonlocal mark
        now = time.perf_counter()
        timings[name] = round(now - mark, 3)
        mark = now

    start = lookback_start(biz_date)
    daily_read_evidence: dict[str, Any] = {}
    rows_by_code, last_bar_day = stb.build_board_series(
        xtdata,
        syms,
        biz_date,
        lookback_days=(biz_date - start).days,
        read_evidence=daily_read_evidence,
    )
    _lap("loader_board_series_s")
    # 权威序列缺 open/low/volume 三列 → 独立补取并按 (code, 日) 合并
    extra_read_evidence: dict[str, Any] = {}
    extra_by_code = _fetch_extra(xtdata, syms, start, biz_date, read_evidence=extra_read_evidence)
    _lap("loader_extra_fields_s")
    bars_unusable_n = 0
    iso = biz_date.isoformat()
    prev_iso = previous_trading_day(biz_date).isoformat()
    closes_today: dict[str, float] = {}
    closes_prev: dict[str, float] = {}
    limit_up_codes_1d: set[str] = set()
    limit_down_codes: set[str] = set()
    boards_today: dict[str, int] = {}
    boards_prev: dict[str, int] = {}
    amounts_today: dict[str, float] = {}
    ret60_by_code: dict[str, float] = {}
    bars_by_code: dict[str, list[bcbars.Bar]] = {}
    float_mv_by_code: dict[str, float] = {}
    float_shares_by_code: dict[str, float] = {}
    list_days_ago: dict[str, int] = {}
    for code, rows in rows_by_code.items():
        extra = extra_by_code.get(code) or {}
        bars = []
        for r in rows:
            bar = bcbars.as_bar(r)
            merged = extra.get(bar.biz_date)
            if merged is not None:
                bar = dataclasses.replace(bar, open=merged[0], low=merged[1], volume=merged[2])
            if not bar.valid:
                bars_unusable_n += 1
            bars.append(bar)
        if not bars:
            continue
        bars_by_code[code] = bars
        today_bar = next((b for b in reversed(bars) if b.biz_date == iso), None)
        prev_bar = next((b for b in reversed(bars) if b.biz_date == prev_iso), None)
        if today_bar is not None and today_bar.valid:
            closes_today[code] = today_bar.close
            boards_today[code] = today_bar.board_count
            if today_bar.amount is not None and math.isfinite(today_bar.amount):
                amounts_today[code] = float(today_bar.amount)
            if today_bar.is_limit_up:
                limit_up_codes_1d.add(code)
            if today_bar.is_limit_down:
                limit_down_codes.add(code)
        if prev_bar is not None and prev_bar.valid:
            closes_prev[code] = prev_bar.close
            boards_prev[code] = prev_bar.board_count
        window = [b for b in bars if b.valid][-61:]
        if len(window) == 61 and window[0].close > 0:
            ret60_by_code[code] = window[-1].close / window[0].close - 1.0
        # 流通市值（当期股本近似历史，已知局限）
        # 必须用**带后缀**符号：裸码 get_instrument_detail 返回 None（深检实证），
        # 会让 FloatVolume/OpenDate 恒空 → 流通市值恒空 → 作顶闸与作顶校准恒不可用
        try:
            det = xtdata.get_instrument_detail(sym_by_code.get(code) or code) or {}
        except Exception as e:
            logger.debug("instrument detail 失败 %s: %r", code, e)
            det = {}
        float_shares = _as_float(det.get("FloatVolume"))
        close_now = closes_today.get(code)
        if float_shares and float_shares > 0:
            float_shares_by_code[code] = float_shares
            if close_now and close_now > 0:
                float_mv_by_code[code] = float_shares * close_now
        open_date = str(det.get("OpenDate") or "")
        if len(open_date) == 8 and open_date.isdigit():
            try:
                listed = _dt.date(int(open_date[:4]), int(open_date[4:6]), int(open_date[6:8]))
                list_days_ago[code] = max(0, (biz_date - listed).days)
            except ValueError:
                # 上市日字段损坏 → 不记 list_days_ago（次新项按「不可得」置 0 并留痕）
                logger.debug("OpenDate 非法, 跳过次新天数 %s: %r", code, open_date)
    # 新鲜度判据走数据面**唯一权威** `market_data_sync.feed_day_stats`（规则
    # pool_write_retract_guard §2.6：禁极值代理/内联众数第二实现 —— st/market_loader
    # 已于 2026-09-12 把同款内联删除，bc 不得成为新的第二实现）。
    # ``feed_cov_n`` / ``feed_total_n`` 一并回传，供批侧对「部分陈旧」可见。
    day_counts = Counter(
        hist[-1].biz_date.replace("-", "") for hist in bars_by_code.values() if hist
    )
    feed_day, feed_cov_n, feed_total_n = feed_day_stats(day_counts, biz_date.strftime("%Y%m%d"))
    _lap("loader_assemble_s")
    index_ret, index_bars, index_note = _load_index(xtdata, biz_date)
    _lap("loader_index_s")
    jgjj_by_code = (
        jgjj_loader(syms) if jgjj_loader is not None else _fetch_jgjj(xtdata, syms, biz_date)
    )
    _lap("loader_jgjj_s")
    return {
        "timings": timings,
        "bars_by_code": bars_by_code,
        "daily_read_evidence": daily_read_evidence,
        "extra_read_evidence": extra_read_evidence,
        "closes_today": closes_today,
        "closes_prev": closes_prev,
        "limit_up_codes_1d": limit_up_codes_1d,
        "limit_down_codes": limit_down_codes,
        "boards_today": boards_today,
        "boards_prev": boards_prev,
        "amounts_today": amounts_today,
        "ret60_by_code": ret60_by_code,
        "float_mv_by_code": float_mv_by_code,
        "float_shares_by_code": float_shares_by_code,
        "sym_by_code": sym_by_code,
        "bars_unusable_n": bars_unusable_n,
        "jgjj_by_code": jgjj_by_code,
        "list_days_ago": list_days_ago,
        "last_bar_day": last_bar_day,
        "feed_day": feed_day,
        "feed_cov_n": feed_cov_n,
        "feed_total_n": feed_total_n,
        "index_note": index_note,
        "index_ret": index_ret,
        "index_bars": index_bars,
    }


def _load_index(xtdata: Any, biz_date: _dt.date) -> tuple[float | None, list[bcbars.Bar], str]:
    """上证指数日线（底部信号输入）+ 当日日收益；双候选探测。

    返回 ``(当日收益, 指数 bar 序列, 陈旧标记)``：皆不可得 → ``(None, [], "index_missing")``。
    **陈旧闸（2026-09-13 深检补）**：末根 != 业务日 → 收益置 None 且标记
    ``index_stale(<末根>)`` —— 底部信号直接用陈旧 bar 出分是纵深缺口
    （对照 #5228 已在 mt 大盘闸 / lt factors 落的同类闸）。
    指数陈旧只影响「底部信号叠加分」与 §6.4 交叉验证读数，**不 fail-closed**
    （环境读数非安全闸）。
    """
    start = biz_date - _dt.timedelta(days=90)
    for idx_code in _INDEX_CANDIDATES:
        try:
            raw = read_daily_frames(
                xtdata,
                ["open", "high", "low", "close", "volume"],
                [idx_code],
                period="1d",
                start_time=start.strftime("%Y%m%d"),
                end_time=biz_date.strftime("%Y%m%d"),
                fill_data=False,
            )
        except Exception as e:
            logger.debug("指数 1d 候选 %s 获取失败: %r", idx_code, e)
            continue
        frame = (raw or {}).get(idx_code)
        if frame is None or len(frame) < 2:
            continue
        bars: list[bcbars.Bar] = []
        for day in sorted(str(x) for x in frame.index):
            row = {
                "biz_date": f"{day[:4]}-{day[4:6]}-{day[6:8]}" if len(day) == 8 else day,
                "open": float(frame.loc[day, "open"]),
                "high": float(frame.loc[day, "high"]),
                "low": float(frame.loc[day, "low"]),
                "close": float(frame.loc[day, "close"]),
                "volume": float(frame.loc[day, "volume"]),
            }
            bars.append(bcbars.as_bar(row))
        index_ret: float | None = None
        fresh = bars[-1].biz_date == biz_date.isoformat() if bars else False
        if fresh and len(bars) >= 2 and bars[-2].close > 0 and bars[-1].valid:
            index_ret = bars[-1].close / bars[-2].close - 1.0
        note = "" if fresh else f"index_stale({bars[-1].biz_date if bars else '无'})"
        return index_ret, bars, note
    return None, [], "index_missing"


__all__ = ["_default_market_loader", "_LOOKBACK_TD", "lookback_start"]
