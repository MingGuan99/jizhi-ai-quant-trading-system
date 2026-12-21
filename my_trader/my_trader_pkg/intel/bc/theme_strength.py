"""D4 题材强度的机械读数（只用统一行情包 ≤ 业务日数据）。

研究模型此前只能看到行业标签，看不到「是否主线/板块内前排」，于是对候选统一给
``theme=insufficient``。本模块用统一行情包的 ``limit_pool``（当日事件含 ``industry``）
与 ``stock_daily``（OHLC/preClose）机械推导行业强度，作为研究层的只读证据：

- ``industry_limit_up_n``：该行业当日涨停家数；
- ``industry_rank``：按当日涨停家数在「当日有涨停的行业」中降序排名（并列共享名次）；
- ``industry_median_pct``：该行业已知成员当日涨跌幅中位数；
- ``industry_front_seat``：候选是否属于该行业当日涨停中「连板数 ≥ 最高连板」的那一档；
- ``industry_alive`` / ``industry_alive_days``：近 N 个交易日是否连续有涨停。

纪律：只算事实，不判断涨跌；缺失一律 ``None`` 并记 ``missing``，**不得置 0**；
行业未知 → 全部字段 ``None`` + ``missing=['industry_unknown']``；只读 ``biz_date``
（含）之前的数据（PIT）。

行业口径（2026-12-03 用户裁决 R1）：只用申万一级一个口径，来源是行情包封包时取到的
全市场映射（数据集 ``industry_sw1``）；``limit_pool`` 事件行的 ``industry`` 由同一份映射
填写，涨停池文档（东财二级）的行业不再采用。行情包的 ``sector_members`` 只声明「沪深A股」
集合、不含行业分类（``pool_file_inputs.OPTIONAL_FILE_DIMENSIONS`` 已登记）。
成员口径（重要）：``industry_median_pct`` 的成员 = 行情包可得窗口内该行业出现过涨停的
股票 ∪ 研究候选自身（``industry_member_scope`` 显式标注），**不是**全行业宽度，不得当作
行业涨跌幅中枢。

涨停判定复用 ``board_series_common.is_limit_up_bar``（momentum_entry 涨停价权威），
不另写第二实现；D-2 无涨停池事件时，只用已知成员的 ``stock_daily`` 做**正例证明**
（证明不到即 ``None``，不把「证明不到」写成「没有涨停」）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from collections import defaultdict
from pathlib import Path
from typing import Any, Mapping, Sequence

from my_trader_pkg.common.stats import median_sorted
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.board_series_common import is_limit_up_bar
from my_trader_pkg.intel.momentum_entry import limit_down_price, limit_pct_for
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.bc.theme_strength")

#: 逐候选输出的受控指标键（研究层只读）
THEME_STRENGTH_FIELDS: tuple[str, ...] = (
    "industry_limit_up_n",
    "industry_rank",
    "industry_median_pct",
    "industry_front_seat",
    "industry_alive",
    "industry_alive_days",
)
WINDOW_DAYS = 3
_SWITCH_FILE = "market-input-pack-switch.json"
_PACK_SOURCE = "market_input_pack.limit_pool+stock_daily"
#: 行情包读取失败可枚举（MarketInputError 是 ValueError 子类）
_READ_FAILURES: tuple[type[BaseException], ...] = (
    OSError,
    TypeError,
    ValueError,
    KeyError,
    ImportError,
)


def trading_window(biz_date: _dt.date, window_days: int = WINDOW_DAYS) -> list[_dt.date]:
    """``[D-(n-1), ..., D]`` 的交易日序列（升序）。"""
    days = [biz_date]
    for _ in range(max(0, window_days - 1)):
        days.append(previous_trading_day(days[-1]))
    return list(reversed(days))


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) else None


def _board(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _median(values: Sequence[float]) -> float | None:
    # 算法体收敛 common/stats.median_sorted（RD-607, 2026-09-22；2026-12-01 补漏：
    # 本模块新增时又抄回了一份算法体，被冗余钉抓出）。本函数只保留 D4 题材强度侧
    # 边界契约：自过滤非有限值 + 原始输入（调用方不预排序），空集 → None。
    return median_sorted(sorted(v for v in values if math.isfinite(v)))


def _industry(row: Mapping[str, Any], industry_by_code: Mapping[str, str]) -> str:
    return str(row.get("industry") or "").strip() or industry_by_code.get(
        str(row.get("code") or ""), ""
    )


def events_by_day(
    limit_rows: Sequence[Mapping[str, Any]], *, biz_date: _dt.date
) -> dict[str, list[dict[str, Any]]]:
    """``limit_pool`` 行 → ``{iso_day: [event, ...]}``（只保留 ≤ D 的事件）。"""
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    limit_iso = biz_date.isoformat()
    for row in limit_rows:
        if not isinstance(row, Mapping) or row.get("record_type") != "event":
            continue
        day = str(row.get("biz_date") or "")
        if not day or day > limit_iso:
            continue
        out[day].append(dict(row))
    return dict(out)


def bars_by_code_day(
    daily_rows: Sequence[Mapping[str, Any]], *, days: Sequence[_dt.date]
) -> dict[str, dict[str, tuple[float, float]]]:
    """``stock_daily`` 行 → ``{code: {iso_day: (close, pre_close)}}``（只留窗口内有效价）。"""
    wanted = {day.isoformat() for day in days}
    out: dict[str, dict[str, tuple[float, float]]] = defaultdict(dict)
    for row in daily_rows:
        if not isinstance(row, Mapping):
            continue
        raw_day = str(row.get("date") or "")
        if len(raw_day) != 8 or not raw_day.isdigit():
            continue
        iso = f"{raw_day[:4]}-{raw_day[4:6]}-{raw_day[6:]}"
        if iso not in wanted:
            continue
        symbol = str(row.get("symbol") or "")
        code = symbol.split(".", 1)[0]
        close = _num(row.get("close"))
        pre_close = _num(row.get("preClose"))
        if not code or close is None or pre_close is None or close <= 0 or pre_close <= 0:
            continue
        out[code][iso] = (close, pre_close)
    return dict(out)


def _pct(pair: tuple[float, float] | None) -> float | None:
    if pair is None:
        return None
    close, pre_close = pair
    if not (math.isfinite(close) and math.isfinite(pre_close) and pre_close > 0):
        return None
    return close / pre_close - 1.0


def _proven_limit_up(
    code: str, day: _dt.date, bars_by_code: Mapping[str, Mapping[str, tuple[float, float]]]
) -> bool:
    pair = bars_by_code.get(code, {}).get(day.isoformat())
    if pair is None:
        return False
    return is_limit_up_bar(pair[0], pair[1], code, as_of=day)


def _alive(
    industry: str,
    days: Sequence[_dt.date],
    events: Mapping[str, Sequence[Mapping[str, Any]]],
    members: Sequence[str],
    bars_by_code: Mapping[str, Mapping[str, tuple[float, float]]],
    industry_by_code: Mapping[str, str],
) -> tuple[bool | None, int | None]:
    """近 N 日连续涨停：``(alive, alive_days)``；证明不到 → ``(None, None)``。"""
    alive_days = 0
    for day in reversed(days):
        iso = day.isoformat()
        if iso in events:
            positive = any(_industry(row, industry_by_code) == industry for row in events[iso])
        else:
            positive = any(_proven_limit_up(code, day, bars_by_code) for code in members)
            if not positive:
                # 无事件日 + 已知成员也无正例：无法证明「没有涨停」，不写成 0。
                return None, None
        if not positive:
            return False, alive_days
        alive_days += 1
    return (alive_days == len(days)), alive_days


def compute_theme_strength(
    *,
    biz_date: _dt.date,
    codes: Sequence[str],
    industry_by_code: Mapping[str, str],
    limit_events: Sequence[Mapping[str, Any]],
    bars_by_code: Mapping[str, Mapping[str, tuple[float, float]]],
    window_days: int = WINDOW_DAYS,
) -> dict[str, Any]:
    """逐候选行业强度读数；``limit_events`` 是 ``limit_pool`` 原始行。"""
    days = trading_window(biz_date, window_days)
    events = events_by_day(limit_events, biz_date=biz_date)
    today_iso = biz_date.isoformat()
    today_available = today_iso in events

    members: dict[str, set[str]] = defaultdict(set)
    for rows in events.values():
        for row in rows:
            ind = _industry(row, industry_by_code)
            code = str(row.get("code") or "")
            if ind and code:
                members[ind].add(code)
    for code, ind in industry_by_code.items():
        if ind:
            members[ind].add(code)

    today_by_industry: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in events.get(today_iso, []):
        ind = _industry(row, industry_by_code)
        if ind:
            today_by_industry[ind].append(row)
    counts = {ind: len(rows) for ind, rows in today_by_industry.items()}
    ranks = {ind: 1 + sum(1 for other in counts.values() if other > counts[ind]) for ind in counts}

    industry_stats: dict[str, dict[str, Any]] = {}
    for ind, codes_in_ind in members.items():
        median = _median(
            [
                value
                for code in codes_in_ind
                if (value := _pct(bars_by_code.get(code, {}).get(today_iso))) is not None
            ]
        )
        boards = [
            board
            for row in today_by_industry.get(ind, [])
            if (board := _board(row.get("board_count"))) is not None
        ]
        alive, alive_days = _alive(
            ind, days, events, sorted(codes_in_ind), bars_by_code, industry_by_code
        )
        industry_stats[ind] = {
            "industry_limit_up_n": counts.get(ind, 0) if today_available else None,
            "industry_rank": ranks.get(ind),
            "industry_median_pct": median,
            "industry_member_n": len(codes_in_ind),
            "industry_alive": alive,
            "industry_alive_days": alive_days,
            "_max_board": max(boards) if boards else None,
        }

    by_code: dict[str, dict[str, Any]] = {}
    for code in codes:
        ind = str(industry_by_code.get(code) or "").strip()
        if not ind:
            by_code[code] = {
                "industry": None,
                **{field: None for field in THEME_STRENGTH_FIELDS},
                "missing": ["industry_unknown"],
            }
            continue
        stats = industry_stats.get(
            ind,
            {
                "industry_limit_up_n": None,
                "industry_rank": None,
                "industry_median_pct": None,
                "industry_member_n": 0,
                "industry_alive": None,
                "industry_alive_days": None,
                "_max_board": None,
            },
        )
        missing: list[str] = []
        if not today_available:
            missing.extend(
                ["industry_limit_up_n", "industry_rank", "industry_front_seat", "industry_alive"]
            )
        elif counts.get(ind, 0) == 0:
            missing.append("industry_rank")
        if stats["industry_median_pct"] is None:
            missing.append("industry_median_pct")
        if not today_available:
            front: bool | None = None
        elif stats["_max_board"] is None:
            missing.append("industry_front_seat")
            front = None
        else:
            matches = [
                item for item in today_by_industry.get(ind, []) if str(item.get("code")) == code
            ]
            cand_row: dict[str, Any] | None = matches[0] if matches else None
            board = None if cand_row is None else _board(cand_row.get("board_count"))
            if cand_row is not None and board is None:
                missing.append("industry_front_seat")
                front = None
            else:
                front = bool(board is not None and board >= stats["_max_board"])
        if stats["industry_alive"] is None:
            missing.append("industry_alive")
        if stats["industry_alive_days"] is None:
            missing.append("industry_alive_days")
        by_code[code] = {
            "industry": ind,
            **{field: stats.get(field) for field in THEME_STRENGTH_FIELDS},
            "industry_front_seat": front,
            "industry_member_n": stats["industry_member_n"],
            "missing": sorted(set(missing)),
        }

    return {
        "as_of": today_iso,
        "source": _PACK_SOURCE,
        "window_days": window_days,
        "days": [day.isoformat() for day in days],
        "coverage": {
            "limit_event_days": sorted(events),
            "today_events_available": today_available,
            "industry_member_scope": "limit_pool_events+scan_candidates",
        },
        "by_code": by_code,
    }


#: 行情包不可得原因登记（业务日 ISO → 原因码）；只供证据包带出原因，成功读取即清除。
_UNAVAILABLE_REASONS: dict[str, str] = {}
REASON_ENV_UNSET = "env_unset"
REASON_RECEIPT_DAY_MISMATCH = "receipt_day_mismatch"
REASON_PACK_UNREADABLE = "pack_unreadable"


def _mark_unavailable(biz_date: _dt.date, reason: str, detail: str = "") -> None:
    """登记不可得原因并打 warning（此前静默返回 None，证据只剩笼统 unavailable）。"""
    _UNAVAILABLE_REASONS[biz_date.isoformat()] = reason
    logger.warning("行情包不可得（题材强度记 missing）: %s %s %s", biz_date, reason, detail)


def unavailable_reason(biz_date: _dt.date) -> str:
    """最近一次 :func:`_pack_from_switch` 在该业务日登记的不可得原因；无登记返回空串。"""
    return _UNAVAILABLE_REASONS.get(biz_date.isoformat(), "")


def _pack_from_switch(biz_date: _dt.date) -> Any | None:
    """从 ``MT_LAKEHOUSE_DAILY_STATE_DIR`` 的发布收据读当日统一行情包（只读）。

    不可得时返回 ``None`` 并登记原因（:func:`unavailable_reason`）：
    ``env_unset`` / ``receipt_day_mismatch`` / ``pack_unreadable``。
    """
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.intel.market_data import MarketInputPack

    _UNAVAILABLE_REASONS.pop(biz_date.isoformat(), None)
    root = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "").strip()
    if not root:
        _mark_unavailable(biz_date, REASON_ENV_UNSET, "MT_LAKEHOUSE_DAILY_STATE_DIR 未设置")
        return None
    state = Path(root)
    try:
        raw = (state / _SWITCH_FILE).read_text(encoding="utf-8")
    except _READ_FAILURES as exc:
        logger.warning("行情发布收据不可读（题材强度记 missing）: %r", exc)
        raw = ""
    try:
        doc = json.loads(raw)
    except _READ_FAILURES as exc:
        logger.warning("行情发布收据非 JSON（题材强度记 missing）: %r", exc)
        doc = None
    if not isinstance(doc, Mapping):
        _mark_unavailable(biz_date, REASON_PACK_UNREADABLE, "发布收据缺失或非对象")
        return None
    if doc.get("business_day") != biz_date.isoformat():
        _mark_unavailable(
            biz_date, REASON_RECEIPT_DAY_MISMATCH, f"收据业务日={doc.get('business_day')!r}"
        )
        return None
    # BC-S-01（D-10 根因）：发布收据现行键是 new_pack_sha256（publication.py），旧键
    # pack_sha256 只在兼容读法里出现；只读旧键会让每个交易日的题材强度证据恒 missing。
    target = doc.get("target_path")
    digest = doc.get("new_pack_sha256") or doc.get("pack_sha256")
    if not isinstance(target, str) or not isinstance(digest, str):
        _mark_unavailable(biz_date, REASON_PACK_UNREADABLE, "收据缺 target_path/new_pack_sha256")
        return None
    path = Path(target).resolve()
    pack = None
    try:
        if not path.is_relative_to(state.resolve()):
            _mark_unavailable(biz_date, REASON_PACK_UNREADABLE, "收据目标越出状态目录")
            return None
        pack = MarketInputPack.read(path, expected_sha256=digest, verify_references=True)
    except _READ_FAILURES as exc:
        logger.warning("统一行情包不可读（题材强度记 missing）: %r", exc)
        pack = None
    if pack is None:
        _mark_unavailable(biz_date, REASON_PACK_UNREADABLE, str(path))
    return pack


def load_pack_frames(
    *, biz_date: _dt.date, market_input_pack: Any = None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None:
    """读当日包的 ``limit_pool``/``stock_daily``/``instrument_detail`` 行。

    不可读 → ``None``（不置 0）；``instrument_detail`` 缺失只让流通股本类派生字段
    （如 ``bars_summary.turnover``）记 missing，不拖垮题材强度读数。
    """
    from my_trader_pkg.intel.market_data.lane_resolver import read_input_json_rows

    pack = market_input_pack if market_input_pack is not None else _pack_from_switch(biz_date)
    if pack is None:
        return None
    limit_rows: list[dict[str, Any]] = []
    daily_rows: list[dict[str, Any]] = []
    unreadable = False
    try:
        datasets = pack.payload["datasets"]
        limit_rows = read_input_json_rows(datasets["limit_pool"], "limit_pool", batch="bc_scan")
        daily_rows = read_input_json_rows(datasets["stock_daily"], "stock_daily", batch="bc_scan")
    except _READ_FAILURES as exc:
        logger.warning("统一行情包行读取失败（题材强度记 missing）: %r", exc)
        unreadable = True
    if unreadable:
        _mark_unavailable(biz_date, REASON_PACK_UNREADABLE, "stock_daily/limit_pool 行读取失败")
        return None
    try:
        detail_rows = read_input_json_rows(
            datasets["instrument_detail"], "instrument_detail", batch="bc_scan"
        )
    except _READ_FAILURES as exc:
        logger.warning("instrument_detail 不可读（换手率记 missing）: %r", exc)
        detail_rows = []
    return limit_rows, daily_rows, detail_rows


def load_pack_rows(
    *, biz_date: _dt.date, market_input_pack: Any = None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
    """读当日包的 ``limit_pool``/``stock_daily`` 行；不可读 → ``None``（不置 0）。"""
    frames = load_pack_frames(biz_date=biz_date, market_input_pack=market_input_pack)
    return None if frames is None else (frames[0], frames[1])


def theme_strength_by_code(
    *,
    biz_date: _dt.date,
    shortlist: Sequence[Mapping[str, Any]],
    market_input_pack: Any = None,
    frames: tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None = None,
) -> dict[str, dict[str, Any]]:
    """短名单 → ``{code: 行业强度读数}``；行情包不可用返回空字典（证据记 missing）。"""
    codes = [str(entry.get("code") or "") for entry in shortlist if entry.get("code")]
    industry_by_code: dict[str, str] = {}
    for entry in shortlist:
        code = str(entry.get("code") or "")
        reviews = entry.get("reviews")
        scan = reviews.get("bc_scan") if isinstance(reviews, Mapping) else None
        industry = scan.get("industry") if isinstance(scan, Mapping) else None
        if code:
            industry_by_code[code] = str(industry or "").strip()
    if frames is None:
        frames = load_pack_frames(biz_date=biz_date, market_input_pack=market_input_pack)
    if frames is None:
        return {}
    limit_rows, daily_rows, _detail_rows = frames
    days = trading_window(biz_date)
    doc = compute_theme_strength(
        biz_date=biz_date,
        codes=codes,
        industry_by_code=industry_by_code,
        limit_events=limit_rows,
        bars_by_code=bars_by_code_day(daily_rows, days=days),
    )
    by_code = doc.get("by_code")
    return by_code if isinstance(by_code, dict) else {}


# ---------------------------------------------------------------------------
# bars_summary（同一行情包 stock_daily 的近端 K 线机械读数，PIT ≤ 业务日）
# ---------------------------------------------------------------------------

#: ``bars_summary`` 逐字段输出（数据不足逐字段 ``None``，不置 0）
BARS_SUMMARY_FIELDS: tuple[str, ...] = (
    "close",
    "ma5",
    "ma10",
    "ma20",
    "ma_deviation_pct",
    "amount",
    "turnover",
    "is_yiziban",
    "near_limit_down",
)
_BARS_SOURCE = "market_input_pack.stock_daily"
_BARS_EPS = 1e-9


def _iso_day(value: Any) -> str | None:
    raw = str(value or "")
    if len(raw) == 8 and raw.isdigit():
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:]}"
    return raw if len(raw) == 10 and raw[4] == "-" and raw[7] == "-" else None


def _daily_bars(
    code: str, daily_rows: Sequence[Mapping[str, Any]], biz_date: _dt.date
) -> list[bcbars.Bar]:
    """``stock_daily`` 行 → 该代码 ≤ 业务日的 ``Bar`` 升序（PIT）。"""
    limit_iso = biz_date.isoformat()
    bars: list[bcbars.Bar] = []
    for row in daily_rows:
        if not isinstance(row, Mapping):
            continue
        if str(row.get("symbol") or "").split(".", 1)[0] != code:
            continue
        iso = _iso_day(row.get("date"))
        if iso is None or iso > limit_iso:
            continue
        bars.append(
            bcbars.as_bar(
                {
                    "biz_date": iso,
                    "open": row.get("open"),
                    "high": row.get("high"),
                    "low": row.get("low"),
                    "close": row.get("close"),
                    "volume": row.get("volume"),
                    "amount": row.get("amount"),
                    "pre_close": row.get("preClose"),
                }
            )
        )
    return sorted(bars, key=lambda bar: bar.biz_date)


def build_bars_summary(
    *,
    code: str,
    biz_date: _dt.date,
    daily_rows: Sequence[Mapping[str, Any]],
    detail_row: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """单候选近端 K 线机械摘要（只用 ≤ 业务日的 ``stock_daily``，不触网）。"""
    bars = _daily_bars(code, daily_rows, biz_date)
    fields: dict[str, Any] = {key: None for key in BARS_SUMMARY_FIELDS}
    if not bars:
        return {
            "status": "unavailable",
            "reason": "no_stock_daily_rows",
            "as_of": None,
            "source": _BARS_SOURCE,
            "bars_n": 0,
            **fields,
            "missing": list(BARS_SUMMARY_FIELDS),
        }
    last = bars[-1]
    day = _dt.date.fromisoformat(last.biz_date)
    close = _num(last.close)
    pre_close = _num(last.pre_close)
    fields["close"] = close
    fields["ma5"] = _num(bcbars.ma(bars, 5))
    fields["ma10"] = _num(bcbars.ma(bars, 10))
    fields["ma20"] = _num(bcbars.ma(bars, 20))
    if close is not None and fields["ma10"]:
        fields["ma_deviation_pct"] = round((close / fields["ma10"] - 1.0) * 100.0, 4)
    fields["amount"] = _num(last.amount)
    # 官方 1d ``volume`` 单位为「手」（=100 股），换手率 = 成交量(股)/流通股本。
    volume = _num(last.volume)
    shares = _num(detail_row.get("FloatVolume")) if isinstance(detail_row, Mapping) else None
    if volume is not None and shares is not None and shares > 0:
        fields["turnover"] = round(volume * 100.0 / shares * 100.0, 4)
    if close is not None and pre_close is not None:
        limit_up = is_limit_up_bar(close, pre_close, code, as_of=day)
        fields["is_yiziban"] = bool(
            limit_up
            and last.valid
            and abs(last.open - last.close) <= _BARS_EPS
            and abs(last.high - last.close) <= _BARS_EPS
            and abs(last.low - last.close) <= _BARS_EPS
        )
        floor = limit_down_price(pre_close, limit_pct_for(code, "", day))
        touched = last.valid and last.low > 0 and last.low <= floor + _BARS_EPS
        fields["near_limit_down"] = bool(close / pre_close - 1.0 <= -0.09 or touched)
    return {
        "status": "available" if close is not None else "unavailable",
        "reason": "" if close is not None else "invalid_stock_daily_rows",
        "as_of": last.biz_date,
        "window_start": bars[0].biz_date,
        "source": _BARS_SOURCE,
        "bars_n": len(bars),
        **fields,
        "missing": [key for key in BARS_SUMMARY_FIELDS if fields[key] is None],
    }


def bars_summary_by_code(
    *,
    biz_date: _dt.date,
    codes: Sequence[str],
    frames: tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None = None,
) -> dict[str, dict[str, Any]]:
    """短名单 → ``{code: bars_summary}``；行情包不可用返回空字典（证据记 missing）。"""
    if frames is None:
        frames = load_pack_frames(biz_date=biz_date)
    if frames is None:
        return {}
    _limit_rows, daily_rows, detail_rows = frames
    detail_by_code = {
        str(row.get("symbol") or "").split(".", 1)[0]: row
        for row in detail_rows
        if isinstance(row, Mapping)
    }
    return {
        code: build_bars_summary(
            code=code,
            biz_date=biz_date,
            daily_rows=daily_rows,
            detail_row=detail_by_code.get(code),
        )
        for code in codes
    }


def pack_readings(
    biz_date: _dt.date,
    shortlist: Sequence[Mapping[str, Any]],
    *,
    frames: tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """同一行情包一次装载，产出 ``(题材强度, bars_summary)`` 两份只读读数。"""
    frames = frames if frames is not None else load_pack_frames(biz_date=biz_date)
    codes = [str(entry.get("code") or "") for entry in shortlist if entry.get("code")]
    return (
        theme_strength_by_code(biz_date=biz_date, shortlist=shortlist, frames=frames),
        bars_summary_by_code(biz_date=biz_date, codes=codes, frames=frames),
    )


__all__ = [
    "BARS_SUMMARY_FIELDS",
    "THEME_STRENGTH_FIELDS",
    "WINDOW_DAYS",
    "bars_by_code_day",
    "bars_summary_by_code",
    "build_bars_summary",
    "compute_theme_strength",
    "events_by_day",
    "load_pack_frames",
    "load_pack_rows",
    "pack_readings",
    "theme_strength_by_code",
    "trading_window",
    "unavailable_reason",
]
