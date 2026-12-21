"""退潮分歧日逐分钟滚动编排 (用户裁决 2026-08-21).

9:31 → 9:35 每 1 分钟一个完整轮次:
    排名成初级池 (剔除开盘就涨停的股票) → agent 过滤成中级池 → 三策略
    (tick_momentum / orb_breakout / limit_up_chaser) 对中级池 admitted
    标的做买卖判断并执行 (纸面成交)。

回放口径 (收盘后可用 xtquant 本地 1m 数据逐分钟回放执行, 首选行情源
铁律): 三策略信号用分钟线近似 (诚实标注, 见各策略信号函数 docstring):
- limit_up_chaser: 该分钟涨幅 ≥ trigger_pct 且未封死 → 追涨买入;
- orb_breakout: 滚动开盘区间 (09:30 至上一分钟的高低点) 向上突破 → 买入;
- tick_momentum: 分钟动能 (close_t/close_{t-1}-1) ≥ entry 阈值 → 买入。
T+1: 当日买入当日不可卖, 卖出信号评估后标注 T+1 延后 (账户首日无持仓)。

用法: python -m my_trader_pkg.intel.ebb.minute_loop [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.nt_sim_accounts import FAMILY_EBB, family_account_id

logger = logging.getLogger("intel.ebb.minute_loop")

_MINUTES = ("093100", "093200", "093300", "093400", "093500")
_OPEN_BAR = "093000"
# 债-04b: 账户标识唯一权威 = nt_sim_accounts.ACCOUNT_CATALOG (禁硬编码).
_ACCOUNT_TAG = family_account_id(FAMILY_EBB, scope="paper_ledger")
# 三策略回放近似参数 (与 live 工厂 env 默认对齐)
_TM_ENTRY_PCT = 0.002  # tick_momentum entry_threshold_pct
_LU_TRIGGER_PCT = 9.0  # limit_up_chaser trigger_pct
_SHARES = 1000  # 单只固定 1000 股 (用户裁决, 不设单笔金额上限)


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """K 线/评分字段转 float; 脏值或非有限回 default, 不炸整轮分钟环.

    ``float('inf')`` 成功且 ``inf <= 0`` 为假, 动能公式会出 BUY, 纸面 fill
    带 inf 价后 ``json.dumps(..., allow_nan=False)`` 炸分钟环日报.
    """
    try:
        if raw is None or raw == "":
            return default
        parsed = float(raw)
    except (TypeError, ValueError):
        logger.debug("minute_loop 字段非数值, 保守按 %s: %r", default, raw)
        return default
    if not math.isfinite(parsed):
        logger.debug("minute_loop 字段非有限, 保守按 %s: %r", default, raw)
        return default
    return parsed


def _eligible_for_mechanical_rescue(entry: dict[str, Any]) -> bool:
    """机械救援资格: 尊重 veto / needs_review / landmine 否决 (fail-closed)."""
    f = entry.get("final") or {}
    if f.get("veto") or f.get("needs_review"):
        return False
    lm = (entry.get("reviews") or {}).get("landmine") or {}
    return lm.get("pass") is True


def _mechanical_rescue_admit(entries: list[dict[str, Any]], *, cap: int = 5) -> list[str]:
    """全否决时按 technical 分取前 cap 只; 回写 entry.final.admitted."""
    ranked = sorted(
        entries,
        key=lambda e: -_safe_float(((e.get("reviews") or {}).get("technical") or {}).get("score")),
    )
    admitted: list[str] = []
    for e in ranked:
        if len(admitted) >= cap:
            break
        if not _eligible_for_mechanical_rescue(e):
            continue
        code = str(e.get("code") or "")
        if not code:
            continue
        admitted.append(code)
        e["rescue_mechanical"] = True
        f = e.setdefault("final", {})
        f["admitted"] = True
        notes = str(f.get("notes") or "")
        if "rescue_mechanical" not in notes:
            f["notes"] = (notes + " | rescue_mechanical").strip(" |")
    return admitted


def _download_all(xtdata: Any, today: _dt.date, codes: list[str]) -> None:
    """一次性回补全市场当日 1m (v1 阻塞式, 之后各分钟只读不下载).

    XP-018（``xtquant_datadir.md`` §2.3）：批量回补必须**一次** ``download_history_data2``
    全量调用。原实现是 ``for c in codes: download_history_data(...)`` 的**逐只串行**形态
    —— QMT 端任务互相排队阻塞、SDK 等待循环无超时即无限挂起，且当时无 faulthandler
    硬限、无异常兜底。2026-10-03 审计收口：改走 ``market_data_sync.download_symbols``
    （唯一实现，自带按 period 分档的硬限与失败上抛），不再自拼循环。
    """
    from my_trader_pkg.intel.ebb.rank_scan import _REPLAY_DL_END, _REPLAY_DL_START
    from my_trader_pkg.intel.market_data_sync import download_symbols

    stamp = today.strftime("%Y%m%d")
    download_symbols(
        xtdata,
        codes,
        period="1m",
        start=stamp + _REPLAY_DL_START,
        end=stamp + _REPLAY_DL_END,
    )


def _bar_at(df: Any, minute: str) -> dict[str, Any] | None:
    """分钟窗口 df 中取指定分钟根 (字符串容错匹配); 返回纯 dict."""
    if df is None or not len(df):
        return None
    for idx_val, r in df.iterrows():
        if str(idx_val)[-6:] == minute:
            return {str(k): v for k, v in r.to_dict().items()}
    return None


def _prev_close(df: Any) -> float:
    if df is None or not len(df):
        return 0.0
    return _safe_float(df.iloc[0].get("preClose"))


def strategy_signals(
    df: Any,
    code: str,
    minute: str,
    *,
    prev_minute: str | None,
) -> dict[str, str]:
    """三策略对单标的的分钟级买卖判断 (回放近似口径).

    返回 {strategy: "BUY"|"SELL"|"HOLD"}。近似口径:
    - tick_momentum: (close_t - close_prev)/close_prev ≥ 0.2% → BUY;
    - orb_breakout: close_t > 09:30 以来至上一分钟的滚动区间高点 → BUY;
    - limit_up_chaser: 分钟涨幅 ≥ 9% 且 close 未贴涨停价 (未封死) → BUY。
    卖出信号 (止损/回落) 因 T+1 首日无持仓一律评估为 HOLD 并留痕标注。
    """
    out = {"tick_momentum": "HOLD", "orb_breakout": "HOLD", "limit_up_chaser": "HOLD"}
    if df is None or not len(df):
        return out
    row = _bar_at(df, minute)
    if row is None:
        return out
    close = _safe_float(row.get("close"))
    prev_close = _prev_close(df)
    if close <= 0 or prev_close <= 0:
        return out

    # tick_momentum: 分钟动能近似 (前一根分钟 close 对比; 9:31 用 09:30 根 close)
    base = close
    if prev_minute is not None:
        pr = _bar_at(df, prev_minute)
        base = _safe_float((pr or {}).get("close"), close)
    else:
        open_row = _bar_at(df, _OPEN_BAR)
        base = _safe_float((open_row or {}).get("close"), close)
    if base > 0 and (close / base - 1.0) >= _TM_ENTRY_PCT:
        out["tick_momentum"] = "BUY"

    # orb_breakout: 滚动开盘区间 (09:30 起至上一分钟) 向上突破
    highs: list[float] = []
    for idx_val, r in df.iterrows():
        t = str(idx_val)[-6:]
        if t == minute:
            break
        if t >= _OPEN_BAR:
            h = _safe_float(r.get("high"))
            if h > 0:
                highs.append(h)
    if highs and close > max(highs):
        out["orb_breakout"] = "BUY"

    # limit_up_chaser: 涨幅 ≥ 9% 且未封死 (close 未贴涨停价)
    pct = (close / prev_close - 1.0) * 100.0
    if pct >= _LU_TRIGGER_PCT:
        from my_trader_pkg.intel.ebb.rank_scan import _limit_ratio

        ratio = _limit_ratio(code, "")
        limit_px = round(prev_close * (1.0 + ratio), 2)
        if close < limit_px - 0.01:
            out["limit_up_chaser"] = "BUY"
    return out


def select_admitted(mid: dict[str, Any]) -> list[str]:
    """中级池 admitted 代码; 空池合法, 禁止按分数机械凑池."""
    out: list[str] = []
    for e in mid.get("entries") or []:
        if not isinstance(e, dict) or not e.get("code"):
            continue
        final = e.get("final") or {}
        if not isinstance(final, dict):
            continue
        # 只认布尔 True: 字符串 "false" 的真值会误买入
        if final.get("admitted") is True and final.get("veto") is not True:
            out.append(str(e["code"]))
    return out


def _buy_fee(code: str, notional: float) -> float:
    """买入费用走 CommissionManager 权威源 (佣金 + 沪市过户费; 买入无印花税)."""
    from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver
    from my_trader_pkg.configs.commission import get_commission_manager

    suffix = code.split(".")[-1] if "." in code else ""
    try:
        market_id = ExchangeResolver.from_suffix(suffix).market_id
    except ValueError:
        market_id = ""
    return float(get_commission_manager().estimate_total(notional, "BUY", "SSE_STOCK", market_id))


class PaperLedger:
    """逐分钟纸面账本 (账户 SIM-EBB-MIN-001, 初始 1000 万, 单只基准 1000 股)."""

    def __init__(self, initial_cash: float = PAPER_SIM_INITIAL_CASH) -> None:
        self.initial_cash = initial_cash
        self.cash = initial_cash
        self.positions: dict[str, dict[str, int]] = {}  # code -> {strategy: shares}
        self.fills: list[dict[str, Any]] = []

    def execute(self, minute: str, code: str, strategy: str, price: float) -> dict[str, Any]:
        """纸面买入固定 1000 股 (T+1 当日不可卖, 次日可卖标注). 返回 fill 记录."""
        notional = price * _SHARES
        fee = _buy_fee(code, notional)
        total = notional + fee
        fill = {
            "minute": minute,
            "code": code,
            "strategy": strategy,
            "side": "BUY",
            "shares": _SHARES,
            "price": round(price, 3),
            "cost": round(total, 2),
            "fee": round(fee, 2),
            "t1_sellable": "next_day",
        }
        if self.cash >= total:
            self.cash -= total
            pos = self.positions.setdefault(code, {})
            pos[strategy] = pos.get(strategy, 0) + _SHARES
            fill["status"] = "filled"
        else:
            fill["status"] = "rejected_no_cash"
        self.fills.append(fill)
        return fill


def _rank_minute(
    xtdata: Any,
    cfg: IntelConfig,
    today: _dt.date,
    minute: str,
    bars: dict[str, Any],
    *,
    st_fn: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """单分钟排名: 复用 fetch_0935_rank (下载 no-op) + 开盘涨停剔除 +
    可追区间筛选 (pct ∈ [ebb_stock_pct_min, ebb_minute_pct_hi], v7 §5.1
    [2%,7%] 追买纪律 —— 剔除已冲高标的, 三策略才有可执行空间)。"""
    from my_trader_pkg.intel.ebb import rank_scan

    rows, stats = rank_scan.fetch_0935_rank(
        xtdata, today, minute=minute, download_fn=lambda *a, **k: None
    )
    kept: list[dict[str, Any]] = []
    excluded_open_limit = 0
    excluded_overrun = 0
    excluded_banned = 0
    for r in rows:
        df = bars.get(r["code"])
        name = rank_scan.instrument_name(xtdata, r["code"])
        if rank_scan.is_open_limit_up(df, r["code"], name):
            excluded_open_limit += 1
            continue
        if r["pct"] > cfg.ebb_minute_pct_hi:
            excluded_overrun += 1
            continue
        # ST/新股先剔除再计名额 (否则 2-7% 区间顶部被 ST 股占用 30 名额)
        if st_fn(r["code"]):
            excluded_banned += 1
            continue
        kept.append(r)
        if len(kept) >= cfg.ebb_minute_pool_cap:
            break
    return kept, {
        "rank": stats,
        "excluded_open_limit": excluded_open_limit,
        "excluded_overrun": excluded_overrun,
        "excluded_banned": excluded_banned,
    }


def _thermo_gate_state(cfg: IntelConfig, *, as_of: _dt.datetime | None = None) -> dict[str, Any]:
    """盘中温度计开仓节奏闸 (SPEC §7 M5): fail-open —— 查询异常/数据缺失一律放行 + 留痕.

    只吃已人工确认的 OPEN_PAUSE_SUGGEST 证据 (thermo_intraday.open_gate_state
    权威; kill-switch THERMO_INTRA_GATE, 默认 0 恒放行).
    as_of 给定时按目标分钟回放读闸 (EBB-V2-05): 不接受该时点之后的确认.
    """
    try:
        from my_trader_pkg.intel.thermo_intraday import open_gate_state

        if as_of is None:
            return open_gate_state(cfg)
        return open_gate_state(cfg, now=as_of, replay=True)
    except Exception as e:  # fail-open: 战术闸是概率调节非硬安全闸 (SPEC §7)
        logger.warning("thermo 闸门查询异常, fail-open 放行: %r", e)
        return {"state": "ok", "reason": f"gate_query_failed: {e!r}", "hints": []}


def run_minute_loop(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    llm_call_fn: Any = None,
    minutes: tuple[str, ...] = _MINUTES,
) -> dict[str, Any]:
    """逐分钟滚动: 初级池 → agent 过滤 → 三策略买卖判断执行 → 汇总报告."""
    from my_trader_pkg.intel.ebb import day_flag, quick_filter, rank_scan
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    # 交易日闸 (2026-10-06 普查 #4 形态 A: 本入口零守卫 ⇒ 假日落「假日日期 + 陈旧行情」)。
    # 为什么本入口需要**自己**的闸: ebb_pipeline 的守卫是 auction_rank._tick_fresh 探针,
    # 只护 rank_scan.run_rank_scan; 本模块直接调 rank_scan.fetch_0935_rank /
    # build_primary_pool, **绕过**该探针 —— 生产只读实证: 假日 20261001/1002/1005/1006
    # 各落 5 枚 ebb_primary_pool_* + 5 枚 mid_pool_* + minute_loop_<d>.json + 报告 md
    # (rank 5226 全 failed = 陈旧行情派生)。权威 = trading_day_gate.intraday_skip_reason
    # (单源 trading_session.is_trading_day, 无第二套日历)。
    # 闸在任何落盘之前: 非交易日不下载、不成池、不纸面成交、不写报告产物, 只落 skip 标记
    # (可见留痕, 与 ebb 族既有 skip_/filter_skip_ 标记同款)。
    reason = intraday_skip_reason(today)
    if reason:
        cfg.ensure_dirs()
        payload: dict[str, Any] = {
            "date": today.isoformat(),
            "account": _ACCOUNT_TAG,
            "day_mode": "non_trading_day",
            "degraded_sources": [],
            "minutes": [],
            "note": "non_trading_day",
            "skipped": "non_trading_day",
            "reason": reason,
            "final": {
                "cash_remaining": PAPER_SIM_INITIAL_CASH,
                "total_cost": 0.0,
                "fills_n": 0,
                "positions": {},
            },
        }
        from my_trader_pkg.common.atomic_io import atomic_write_json

        skip_path = cfg.ebb_dir / f"minute_loop_skip_{today.strftime('%Y%m%d')}.json"
        atomic_write_json(skip_path, payload)
        logger.warning("非交易日, 逐分钟滚动跳过 (skipped=non_trading_day): %s", reason)
        return payload

    cfg.ensure_dirs()
    day_mode, _flag = day_flag.resolve_day_mode(cfg, today)
    if xtdata is None:
        try:
            from xtquant import xtdata as _xt
        except ImportError:
            return {"date": today.isoformat(), "note": "xtquant_unavailable"}
        xtdata = _xt

    from my_trader_pkg.intel.tradability import is_banned_name, is_new_listing

    st_fn = lambda c: is_banned_name(c, xtdata)
    new_fn = lambda c: is_new_listing(c, today, xtdata)

    # 1) 一次性回补全市场当日 1m + 开盘窗口 bars
    all_codes = list(xtdata.get_stock_list_in_sector("沪深A股"))
    _download_all(xtdata, today, all_codes)
    bars = rank_scan.fetch_open_minute_bars(xtdata, today, all_codes)

    ledger = PaperLedger()
    minute_reports: list[dict[str, Any]] = []
    # B8-W2 (2026-08-28): ths_fetch 重试耗尽 raise 会炸穿整个逐分钟循环;
    # 按源失败降级 (板块空 → 初级池空合法), 留痕计数进汇总报告。
    boards, concepts, degraded_sources = rank_scan.fetch_boards_concepts_degraded(cfg)

    for minute in minutes:
        ranked, rstats = _rank_minute(xtdata, cfg, today, minute, bars, st_fn=st_fn)
        result = rank_scan.build_primary_pool(
            cfg,
            ranked,
            boards,
            concepts,
            today,
            xtdata=xtdata,
            is_st_fn=st_fn,
            is_new_fn=new_fn,
            pool_cap=cfg.ebb_minute_pool_cap,
        )
        result["data_source"] = "xtquant_1m_replay"
        result["minute"] = minute
        result["rank_stats"] = rstats
        d = today.strftime("%Y%m%d")
        # 债-05: 逐分钟初级池同样统一 ebb_primary_pool_* 前缀 (三份同名消歧).
        # R2-B8 (盲审F2-N2): 原子写 (web api 活读)
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(cfg.ebb_dir / f"ebb_primary_pool_{d}_{minute}.json", result)
        mid = quick_filter.run_quick_filter(
            cfg, today, stamp=f"_{minute}", minute_mode=True, llm_call_fn=llm_call_fn, launch=False
        )
        # 空池合法 (master #3876): 禁止按分数机械凑池
        admitted = select_admitted(mid)
        # 盘中温度计开仓节奏闸 (SPEC §7): 分钟级检查, pause 只拦 BUY 执行
        # (池构建/注记照常, 观测连续性不受闸门影响); fail-open 见 _thermo_gate_state.
        from my_trader_pkg.common.tz_utils import CN_TZ

        gate = _thermo_gate_state(
            cfg,
            as_of=_dt.datetime.combine(
                today, _dt.time(int(minute[:2]), int(minute[2:4]), int(minute[4:6])), tzinfo=CN_TZ
            ),
        )
        fills: list[dict[str, Any]] = []
        gate_paused_n = 0
        for code in admitted:
            df = bars.get(code)
            if df is None:
                continue
            row = _bar_at(df, minute)
            if row is None:
                continue
            price = _safe_float(row.get("close"))
            if price <= 0:
                continue
            prev_minute = minutes[minutes.index(minute) - 1] if minutes.index(minute) > 0 else None
            signals = strategy_signals(df, code, minute, prev_minute=prev_minute)
            for strat, sig in signals.items():
                if sig != "BUY":
                    continue
                if gate.get("state") == "pause":
                    gate_paused_n += 1
                    fills.append(
                        {
                            "minute": minute,
                            "code": code,
                            "strat": strat,
                            "status": "gate_paused",
                            "reason": gate.get("reason", ""),
                        }
                    )
                    continue
                fills.append(ledger.execute(minute, code, strat, price))
        minute_reports.append(
            {
                "minute": minute,
                "primary_n": len(result.get("entries") or []),
                "excluded": result.get("excluded"),
                "rank_stats": rstats,
                "mid_n": len(mid.get("entries") or []),
                "filter_mode": mid.get("filter_mode"),
                "admitted": admitted,
                "gate_state": gate.get("state"),
                "gate_reason": gate.get("reason"),
                "gate_paused_n": gate_paused_n,
                "fills": fills,
            }
        )
        logger.info(
            "%s: 初级 %d 中级 %d admitted %d 成交 %d",
            minute,
            len(result.get("entries") or []),
            len(mid.get("entries") or []),
            len(admitted),
            len(fills),
        )

    total_cost = sum(f["cost"] for f in ledger.fills if f["status"] == "filled")
    report = {
        "date": today.isoformat(),
        "account": _ACCOUNT_TAG,
        "day_mode": day_mode,
        "degraded_sources": degraded_sources,
        "minutes": minute_reports,
        "final": {
            "cash_remaining": round(ledger.cash, 2),
            "total_cost": round(total_cost, 2),
            "fills_n": len([f for f in ledger.fills if f["status"] == "filled"]),
            "positions": {code: dict(s) for code, s in sorted(ledger.positions.items())},
        },
    }
    _write_report(cfg, today, report)
    return report


def _write_report(cfg: IntelConfig, today: _dt.date, report: dict[str, Any]) -> None:
    """落盘汇总报告 (markdown) 与 JSON。"""
    d = today.strftime("%Y%m%d")
    # R2-B8 (盲审F2-N2): 原子写 (web api /api/ebb/minute_loop 活读)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(cfg.ebb_dir / f"minute_loop_{d}.json", report)
    lines = [f"# 退潮分歧日逐分钟滚动报告 {today.isoformat()}", "", f"账户: {report['account']}"]
    for m in report["minutes"]:
        lines.append("")
        lines.append(f"## {m['minute'][:2]}:{m['minute'][2:]} (分钟 {m['minute']})")
        lines.append(
            f"- 初级池 {m['primary_n']} 只 (排名 {m['rank_stats']['rank']['ok']} 有效, "
            f"开盘涨停剔除 {m['rank_stats']['excluded_open_limit']}, 其他剔除 {m['excluded']})"
        )
        lines.append(
            f"- 中级池 {m['mid_n']} 条 (filter_mode={m['filter_mode']}), admitted {len(m['admitted'])}: {m['admitted']}"
        )
        if m["fills"]:
            for f in m["fills"]:
                if f.get("status") == "gate_paused":
                    lines.append(
                        f"  - {f.get('strat', '?')} BUY {f['code']} 温度计闸门拦截 ({f.get('reason', '')})"
                    )
                else:
                    lines.append(
                        f"  - {f['strategy']} BUY {f['code']} {f['shares']}股 @{f['price']} ({f['status']})"
                    )
        else:
            lines.append("  - 无成交 (空池合法)")
    fin = report["final"]
    lines.append("")
    lines.append("## 最终情况")
    lines.append(
        f"- 成交 {fin['fills_n']} 笔, 总成本 {fin['total_cost']:,.2f}, 剩余现金 {fin['cash_remaining']:,.2f}"
    )
    lines.append(f"- 持仓: {fin['positions'] or '无'}")
    lines.append("")
    lines.append(
        "> 回放口径: 三策略信号用 xtquant 本地 1m 分钟线近似 (tick 动量≈分钟动能 / ORB≈滚动区间 / 打板≈未封死追涨); T+1 当日买入次日可卖。"
    )
    # R2-B8 (B8-1): 原子写 (md 文本)
    import os as _os

    _tmp = cfg.ebb_dir / f".minute_loop_report_{d}.md.tmp.{_os.getpid()}"
    _tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    _os.replace(_tmp, cfg.ebb_dir / f"minute_loop_report_{d}.md")
    logger.info("逐分钟报告落盘: %s", cfg.ebb_dir / f"minute_loop_report_{d}.md")


def _write_slot_heartbeat(
    cfg: IntelConfig, today: _dt.date, *, status: str, reason: str = "", **fields: Any
) -> None:
    """标准排程入口的独立主心跳（不给 compare/日志代替本批终态）。"""
    from my_trader_pkg.intel.heartbeat import write_heartbeat

    write_heartbeat(
        "ebb_minute_loop",
        data_dir=cfg.data_dir,
        date=today,
        status=status,
        reason=reason or "",
        **fields,
    )


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    from pathlib import Path

    from my_trader_pkg.env_utils import load_channel_env

    # .env 加载 (GLM/DS key 自动读, 与 intel.run_batch 1A-① 同款)
    _cur = Path(__file__).resolve().parents[2]  # python/intel/ebb → python
    load_channel_env(_cur, _cur.parent)
    parser = argparse.ArgumentParser(description="退潮分歧日逐分钟滚动编排 (9:31-9:35)")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        report = run_minute_loop(cfg, today)
    except Exception:
        logger.exception("minute_loop 失败")
        _write_slot_heartbeat(cfg, today, status="failed", reason="exception")
        return 1
    if report.get("note") == "xtquant_unavailable":
        logger.error("minute_loop 失败: %s", report.get("note"))
        _write_slot_heartbeat(cfg, today, status="failed", reason="xtquant_unavailable")
        return 1
    if report.get("skipped"):
        reason = str(report.get("reason") or report.get("skipped") or "")
        _write_slot_heartbeat(cfg, today, status="skipped", reason=reason, fills_n=0, positions_n=0)
        return 0
    final = report.get("final") or {}
    degraded = [str(item) for item in report.get("degraded_sources") or []]
    _write_slot_heartbeat(
        cfg,
        today,
        status="degraded" if degraded else "ok",
        reason=",".join(degraded),
        fills_n=int(final.get("fills_n") or 0),
        positions_n=len(final.get("positions") or {}),
        minutes_n=len(report.get("minutes") or []),
    )
    logger.info(
        "完成: 成交 %d 笔, 持仓 %d 只",
        final.get("fills_n") or 0,
        len(final.get("positions") or {}),
    )
    return 0


__all__ = [
    "PaperLedger",
    "run_minute_loop",
    "select_admitted",
    "strategy_signals",
    "main",
    "_mechanical_rescue_admit",
    "_eligible_for_mechanical_rescue",
]


if __name__ == "__main__":
    import sys

    sys.exit(main())
