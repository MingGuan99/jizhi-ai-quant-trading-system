"""打板泳道 P1 日批 ``lu_scan``（SPEC 20261218 §6.1、§7、§12-P1；交易日 16:55）.

批序：结算上一信号日（及仍未结清的持有段）→ 当日板位表（含首板 ``height_zone``）→
§5.1 硬闸 → 三个初筛池日文件（``lu.b1.scan`` / ``lu.b2.scan`` / ``lu.b3.scan``）。

纪律：
1. **零下单路径**：全部池 ``deployable=False``，本模块不导入任何执行、风控下单入口；
2. **撤回守卫**（``pool_write_retract_guard.md``）：无可投域快照、未收盘、行情装载失败或
   当日日线不新鲜时整批拒写，旧结论原样保留，不以空清单覆盖；
3. **不跨泳道导入**：监管名单判定由 ``batch_registry`` 注入（同 mt 先例），本泳道只消费结果；
4. **重跑一致**：板位表整日替换、结算按键覆盖、日文件 ``payload_hash`` 只覆盖业务载荷。
"""

from __future__ import annotations

import calendar as _calendar
import datetime as _dt
import json
import logging
import time as _time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.lu import ladder as luladder
from my_trader_pkg.intel.lu import pools as lupools
from my_trader_pkg.intel.lu.outcomes import settle
from my_trader_pkg.intel.lu.params import LuParams, load_lu_params
from my_trader_pkg.intel.lu.series import SymbolSeries, series_from_frame
from my_trader_pkg.intel.pool_snapshot_immutability import (
    begin_close_scan_publication,
    close_scan_archive_guard,
)

logger = logging.getLogger("intel.lu.scan")

#: 位置读数窗口：dd120 需 T 前 120 个交易日（含 T 共 121 根），另留 20 根给首板启动日回读
CALENDAR_DAYS = 141
#: 结算回看：信号日早于此（交易日）仍未结清的行不再重算（X1 最长持有 15 日，留足余量）
SETTLE_LOOKBACK_DAYS = 40
#: 封板字段（涨停池文档有则填、无则空）
_SEAL_FIELDS = {
    "first_seal": "seal_first",
    "break_times": "seal_break_times",
    "seal_amount": "seal_amount",
    "turnover": "turnover",
}

#: 监管闸查询（SPEC §5.1：只认上市公司公告，口径同 mt 收窄后的监管闸）。由编排层
#: ``batch_handlers_lu`` 注入并完成分档，返回应剔除的公告行（``code`` 必填）；本泳道不跨泳道导入。
RegulatoryLookup = Callable[[Any, _dt.date, set[str]], list[dict[str, Any]]]
#: 同日重跑撤回旧准入 / 旧拒绝行的理由码（``pool_admission_log`` 原地改写为 retracted）
_RERUN_REASON = "lu_rerun_superseded"


def trading_calendar(biz_date: _dt.date, n: int) -> list[_dt.date]:
    """含 ``biz_date`` 在内向前 ``n`` 个交易日（升序）。"""
    from my_trader_pkg.market.trading_session import previous_trading_day

    days = [biz_date]
    while len(days) < n:
        days.append(previous_trading_day(days[-1]))
    return list(reversed(days))


def window_start(biz_date: _dt.date) -> _dt.date:
    """文件输入日线的回看起点（``pool_file_inputs.price_window_start`` 的 lu 分支）。

    位置读数需含 T 共 121 根，另留 20 根给二板、三板按首板启动日回读 ``height_zone``；
    结算回看 ``SETTLE_LOOKBACK_DAYS`` 落在其内。
    """
    return trading_calendar(biz_date, CALENDAR_DAYS)[0]


def _listing_day(value: Any) -> _dt.date | None:
    text = str(value or "")
    if len(text) != 8 or not text.isdigit():
        return None
    year, month, day = int(text[:4]), int(text[4:6]), int(text[6:])
    if year < 1990 or not 1 <= month <= 12 or not 1 <= day <= _calendar.monthrange(year, month)[1]:
        return None
    return _dt.date(year, month, day)


def build_ladder(
    *,
    calendar: list[_dt.date],
    series_by_code: Mapping[str, SymbolSeries],
    universe_by_code: Mapping[str, Mapping[str, Any]],
    regulatory_hits: set[str],
    zt_by_code: Mapping[str, Mapping[str, Any]],
    params: LuParams,
) -> list[dict[str, Any]]:
    """当日板位表：每只 T 日涨停股一行（含被硬闸剔除的），附准入结论与原因码。"""
    out: list[dict[str, Any]] = []
    biz = calendar[-1]
    for code in sorted(series_by_code):
        series = series_by_code[code]
        uni = universe_by_code.get(code) or {}
        listing = _listing_day(uni.get("listing_date"))
        ohlc = series.ohlc.get(biz)
        row = luladder.build_ladder_row(
            code=code,
            name=str(uni.get("name") or series.name or ""),
            rows=series.rows,
            calendar=calendar,
            listing_day=listing,
            thresholds=params.height,
            open_=ohlc[0] if ohlc else None,
            low=ohlc[2] if ohlc else None,
        )
        if row is None:
            continue
        zt = zt_by_code.get(code) or {}
        for src, dst in _SEAL_FIELDS.items():
            row[dst] = zt.get(src)
        # SPEC §7.3：封板字段有则填、无则 unknown；涨停原因 P1 未接源，如实留空
        row["seal_source"] = "zt_pool" if zt else "unknown"
        row["zt_reason"] = None
        row["origin"] = "daily_bar"
        # 可交易性：快照缺上市详情时无法判新股与档位，按不可判剔除（不猜）
        tradability = (
            ("detail_missing",) if "detail_missing" in (uni.get("excluded_reasons") or []) else ()
        )
        if not uni:
            tradability = ("universe_missing",)
        reasons = luladder.gate_reasons(
            row,
            exchange=str(uni.get("venue") or ""),
            is_st=bool(uni.get("is_st")),
            tradability_reasons=tradability,
            regulatory_hit=code in regulatory_hits,
            rules=params.universe,
        )
        row["decision"] = luladder.DECISION_REJECTED if reasons else luladder.DECISION_ADMITTED
        row["reject_reasons"] = reasons
        out.append(row)
    return out


def settle_signals(
    *,
    biz_date: _dt.date,
    signals: Iterable[Mapping[str, Any]],
    series_by_code: Mapping[str, SymbolSeries],
    params: LuParams,
    trading_days_after: Callable[[_dt.date, _dt.date], list[_dt.date]],
) -> list[dict[str, Any]]:
    """逐信号结算到 ``biz_date``；``trading_days_after(a, b)`` 返回 (a, b] 交易日升序。"""
    out: list[dict[str, Any]] = []
    for sig in signals:
        signal_day = _dt.date.fromisoformat(str(sig["signal_date"]))
        code = str(sig["code"])
        tier = int(sig["board_tier"])
        days = trading_days_after(signal_day, biz_date)
        series = series_by_code.get(code)
        if series is None:
            continue  # 本批无该票日线（缺帧、掉码）：不写，保留旧行，下批再算
        bars = series.day_bars()
        d2 = bars.get(days[0]) if days else None
        if d2 is None and sig.get("d2_date"):
            continue  # 已落定的 D2 本批缺 bar 是数据缺口，不得改写为作废
        # D2 作废须有证据：D2 之后已有有效 bar（复牌交易了而 D2 无 bar = 停牌）；否则保持待结
        d2_due = d2 is None and any(day > days[0] for day in bars) if days else False
        after = [bars[d] for d in days[1:] if d in bars]
        outcome = settle(d2, after, days[1:], params.settle_by_tier[min(tier, 3)], d2_due=d2_due)
        out.append(
            {
                "signal_date": signal_day.isoformat(),
                "code": code,
                "pool_id": str(sig["pool_id"]),
                "board_tier": tier,
                "settled_through": biz_date.isoformat(),
                **asdict(outcome),
            }
        )
    return out


def _trading_days_after(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    from my_trader_pkg.market.trading_session import next_trading_day

    days: list[_dt.date] = []
    day = start
    while True:
        day = next_trading_day(day)
        if day > end:
            return days
        days.append(day)


def _retract_rerun(st: Any, biz: _dt.date, ladder_rows: list[dict[str, Any]], scan_id: str) -> None:
    """同日重跑：本轮不再出现的旧 admitted / rejected 留痕原地改写为 retracted（不删行）。

    自然键只覆盖同码同决策；被改判（准入→剔除）或当日不再涨停的成员，旧行会残留并被
    cohort 按「任一 admitted 即准入」计入分母（审计 SB1-3）。
    """
    trace = {"scan_id": scan_id}
    for tier, layer in lupools.SCAN_LAYER_BY_TIER.items():
        for decision in (luladder.DECISION_ADMITTED, luladder.DECISION_REJECTED):
            keep = {
                str(r["code"])
                for r in ladder_rows
                if r["board_tier"] == tier and r["decision"] == decision
            }
            st.retract_rerun_admissions(
                biz,
                layer,
                keep,
                reason=_RERUN_REASON,
                trace=trace,
                decision=decision,
                _commit=False,
            )


def _refused(message: str, started: float, **stats: Any) -> dict[str, Any]:
    return {
        "ok": False,
        "degraded": True,
        "message": f"lu_scan {message} (保留旧结论不撤回)",
        "stats": {**stats, "elapsed_s": round(_time.perf_counter() - started, 3)},
    }


@close_scan_archive_guard  # 归档失败 → 显式失败结果 (RD-11(b))
def run_lu_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    market_input_pack: Any = None,
    source: Any = None,
    params: LuParams | None = None,
    regulatory: RegulatoryLookup | None = None,
    now: _dt.datetime | None = None,
) -> dict[str, Any]:
    """lu_scan 批入口。

    ``source`` 为测试注入的类 xtdata 冻结视图（须有 ``frames`` 与 ``stock_symbols``）；生产经
    ``market_input_pack`` 构造 ``PoolFileInputs``。``regulatory`` 由 ``batch_registry`` 注入，
    只对当日涨停股查询；缺席时监管闸记降级、不拦截（池不可部署，只观察）。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.source_registry import business_day
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.market.trading_session import is_trading_day

    started = _time.perf_counter()
    p = params or load_lu_params()
    own = store is None
    st = store or IntelStore(Path(cfg.db_path))
    try:
        now = now or now_cn()  # 测试注入点：收盘判定与生成时刻
        biz = business_day(today, now=now)
        if not is_trading_day(_dt.datetime.combine(biz, _dt.time(10))):
            return {"ok": True, "skipped": True, "message": f"lu_scan 非交易日跳过: {biz}"}
        closed = biz < now.date() or (
            biz == now.date() and now.time().replace(tzinfo=None) >= _dt.time(15)
        )
        if not closed:
            return _refused("目标交易日尚未收盘", started, reason="not_closed")
        universe = st.universe_rows(biz)
        if not universe:
            return _refused(f"无可投域快照: {biz}", started, reason="universe_missing")
        universe_by_code = {str(r["code"]): r for r in universe}
        codes = sorted(
            code
            for code, r in universe_by_code.items()
            if str(r.get("venue") or "").upper() != "BJ"
        )
        if source is None:
            if market_input_pack is None:
                return _refused("未提供行情输入包", started, reason="market_input_missing")
            from my_trader_pkg.intel.market_data.errors import MarketInputError
            from my_trader_pkg.intel.pool_file_inputs import PoolFileInputs

            try:
                source = PoolFileInputs(market_input_pack, "lu_scan", codes, biz)
            except (MarketInputError, KeyError, OSError, TypeError, ValueError) as exc:
                logger.warning("lu_scan 行情输入拒绝: %r", exc)
                return _refused(f"行情输入拒绝: {exc}", started, reason="market_input_rejected")
        series_by_code: dict[str, SymbolSeries] = {}
        for symbol in sorted(source.stock_symbols):
            code = symbol.split(".")[0]
            series = series_from_frame(
                code,
                str((universe_by_code.get(code) or {}).get("name") or ""),
                source.frames.get(symbol),
                biz,
            )
            if series is not None:
                series_by_code[code] = series
        fresh = [
            s for s in series_by_code.values() if s.rows and s.rows[-1].biz_date == biz.isoformat()
        ]
        if not fresh:
            return _refused(f"当日日线缺失: {biz}", started, reason="daily_stale")
        degraded: list[str] = []
        regulatory_hits: set[str] = set()
        candidates = {
            code
            for code, s in series_by_code.items()
            if s.rows[-1].biz_date == biz.isoformat() and s.rows[-1].is_limit_up
        }
        if regulatory is None:
            degraded.append("regulatory_unavailable")
        elif candidates:
            regulatory_hits = {str(hit["code"]) for hit in regulatory(st, biz, candidates)}
        zt_rows = st.zt_pool_rows(biz)
        if not zt_rows:
            degraded.append("zt_pool_missing")
        calendar = trading_calendar(biz, CALENDAR_DAYS)
        ladder_rows = build_ladder(
            calendar=calendar,
            series_by_code=series_by_code,
            universe_by_code=universe_by_code,
            regulatory_hits=regulatory_hits,
            zt_by_code={str(r["code"]): r for r in zt_rows},
            params=p,
        )
        # 结算：回看窗内每个信号日的准入成员补入账（漏跑、拒写日之后照常补齐）+ 未结清旧行续算
        window = calendar[-1 - SETTLE_LOOKBACK_DAYS : -1]
        pending = {
            (r["signal_date"], r["code"]): r
            for r in st.lu_outcomes_unsettled(window[0].isoformat())
        }
        known = st.lu_outcome_keys(window[0].isoformat())
        for signal_day in window:
            for row in st.lu_ladder_rows(
                signal_day.isoformat(), decision=luladder.DECISION_ADMITTED
            ):
                tier = int(row["board_tier"])
                key = (signal_day.isoformat(), str(row["code"]))
                if tier not in lupools.SCAN_POOL_BY_TIER or key in known:
                    continue
                pending[key] = {
                    "signal_date": key[0],
                    "code": key[1],
                    "board_tier": tier,
                    "pool_id": lupools.SCAN_POOL_BY_TIER[tier],
                }
        outcomes = settle_signals(
            biz_date=biz,
            signals=[pending[k] for k in sorted(pending)],
            series_by_code=series_by_code,
            params=p,
            trading_days_after=_trading_days_after,
        )
        scan_id = uuid.uuid4().hex
        generated_at = now.isoformat()
        docs = {
            pool_id: lupools.scan_document(
                pool_id,
                biz,
                [
                    r
                    for r in ladder_rows
                    if r["board_tier"] == tier and r["decision"] == luladder.DECISION_ADMITTED
                ],
                generated_at=generated_at,
                scan_id=scan_id,
                degraded=degraded,
            )
            for tier, pool_id in lupools.SCAN_POOL_BY_TIER.items()
        }
        paths = {pool_id: lupools.lu_pool_file_path(cfg, pool_id, biz) for pool_id in docs}
        publications = {
            pool_id: begin_close_scan_publication(path) for pool_id, path in paths.items()
        }
        admissions = [
            (
                biz.isoformat(),
                lupools.SCAN_LAYER_BY_TIER[r["board_tier"]],
                r["code"],
                r["decision"],
                ",".join(r["reject_reasons"]) or f"b{r['board_tier']}_{r['height_zone']}",
                json.dumps({"scan_id": scan_id}, ensure_ascii=False, allow_nan=False),
            )
            for r in ladder_rows
            if r["board_tier"] in lupools.SCAN_LAYER_BY_TIER
        ]
        stamp = now.isoformat()
        with st.publication_transaction():  # 板位表、准入留痕、结算同进退
            st.replace_lu_ladder(
                biz.isoformat(), [{**r, "scan_id": scan_id} for r in ladder_rows], now=stamp
            )
            st.log_admissions(admissions, _commit=False)
            _retract_rerun(st, biz, ladder_rows, scan_id)
            st.upsert_lu_outcomes(outcomes, now=stamp, _commit=False)
        for pool_id, doc in docs.items():
            publications[pool_id].replace(paths[pool_id], doc)
        counts = {pool_id: doc["count"] for pool_id, doc in docs.items()}
        return {
            "ok": True,
            "degraded": bool(degraded),
            "message": f"lu_scan {biz}: 涨停 {len(ladder_rows)} 只, 初筛 {counts}, 结算 {len(outcomes)} 行",
            "stats": {
                "biz_date": biz.isoformat(),
                "scan_id": scan_id,
                "ladder_n": len(ladder_rows),
                "scan_counts": counts,
                "outcomes_n": len(outcomes),
                "degraded_reasons": sorted(set(degraded)),
                "elapsed_s": round(_time.perf_counter() - started, 3),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "CALENDAR_DAYS",
    "build_ladder",
    "run_lu_scan",
    "settle_signals",
    "trading_calendar",
    "window_start",
]
