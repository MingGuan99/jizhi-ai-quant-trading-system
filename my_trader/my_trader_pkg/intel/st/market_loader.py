"""st 行情装载器 —— 从 ``st.pools`` 整体搬出 (大文件棘轮拆分, 2026-09-12).

st.scan 日批的默认行情装载: 裸码经 ``route_plain_to_xt_symbol`` 带后缀 →
xtdata ``get_market_data_ex`` 1d 只读批量取数 → 按交易日历严格对齐的
收盘/涨跌停/末根日/指数日收益装配。

拆分缘由: ``st/pools.py`` 因 #5117 (st 审计八项语义裁决落地) 增至 1049 行, 超
``python_large_files`` 棘轮 (1000 行)。本模块整体搬出 ``_default_market_loader``
(105 行), **语义零改动**; ``pools`` 侧保留 import, 既有直取符号的调用面
(``stp._default_market_loader``, 测试桩注入) 不受影响。

logger 名沿用 ``intel.st.pools``: 本函数原属该模块, 保持日志通道不变 (纯搬迁
不改日志归属, 免断既有日志过滤/排查口径)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from collections import Counter
from typing import Any

from my_trader_pkg.intel.market_data_sync import feed_day_stats
from my_trader_pkg.intel.board_series_common import _frame_day
from my_trader_pkg.intel.st import board_series as stb
from my_trader_pkg.market.trading_session import previous_trading_day

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.st.pools")


def _checked_limit_history(
    rows_by_code: dict[str, list[stb.BoardRow]],
    details: dict[str, dict[str, Any]],
) -> tuple[dict[str, list[stb.BoardRow]], list[dict[str, str]]]:
    """只裁剪真实缺身份、特殊价格精度和 IPO 无幅窗口，不复制涨跌停算法。"""
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        MAIN_BOARD_ST_REFORM,
        classify_board,
        compute_price_limits,
    )

    checked: dict[str, list[stb.BoardRow]] = {}
    unknown: list[dict[str, str]] = []
    first_five: dict[_dt.date, _dt.date] = {}
    for code, history in rows_by_code.items():
        detail = details.get(code) or {}
        opening = str(detail.get("OpenDate") or "")
        try:
            listed = (
                _dt.date(int(opening[:4]), int(opening[4:6]), int(opening[6:8]))
                if len(opening) == 8
                else None
            )
            if listed is None or listed <= _dt.date(1970, 1, 1):
                raise ValueError("上市日期为缺省哨兵")
        except ValueError:
            listed = None
        tick = detail.get("PriceTick")
        board = classify_board(code)
        name = str(detail.get("InstrumentName") or "")
        valid = []
        for row in history:
            day = _dt.date.fromisoformat(row.biz_date)
            why = ""
            if board not in {"MAIN", "STAR", "CHINEXT"}:
                why = "非本批沪深普通股票板块"
            elif tick != 0.01:
                why = "最小价位缺失或非既有股票分位"
            elif listed is None or listed > day:
                why = "上市日期缺失或非法"
            else:
                if day not in first_five:
                    boundary = day
                    for _ in range(4):
                        boundary = previous_trading_day(boundary)
                    first_five[day] = boundary
                if listed >= first_five[day]:
                    why = "IPO前五交易日不适用常规涨跌幅"
                elif board == "MAIN" and day < MAIN_BOARD_ST_REFORM:
                    why = "历史当日风险警示身份未证明"
                else:
                    upper, lower = compute_price_limits(code, row.pre_close, as_of=day)
                    if (
                        upper is None
                        or lower is None
                        or row.close > upper + 0.005
                        or row.close < lower - 0.005
                    ):
                        why = "价格与常规涨跌幅冲突，特殊身份待核"
                    elif row.high is not None and row.high > upper + 0.005:
                        why = "最高价与常规涨跌幅冲突，特殊身份待核"
            if why:
                unknown.append({"code": code, "date": row.biz_date, "reason": why})
            else:
                valid.append(row)
        if len(valid) == len(history):
            checked[code] = history
        elif valid:
            # 删除无幅/未知日后，连板须由原权威按真实相邻交易日重新计算。
            checked[code] = stb.analyze_symbol(
                code=code,
                name=name,
                dates=[_dt.date.fromisoformat(r.biz_date) for r in valid],
                closes=[r.close for r in valid],
                pre_closes=[r.pre_close for r in valid],
                amounts=[r.amount for r in valid],
                highs=[r.high for r in valid],
            )
    return checked, unknown


def _daily_limits(
    histories: dict[str, list[stb.BoardRow]],
    day: _dt.date,
    unknown: list[dict[str, str]],
) -> dict[str, Any]:
    """收盘封板及触板未封事实；日内开板次数、封单与首次封板时间仍未知。"""
    rows = [r for history in histories.values() for r in history if r.biz_date == day.isoformat()]
    return {
        "date": day.isoformat(),
        "status": "ok" if rows else "missing",
        "classified_n": len(rows),
        "unknown_n": sum(r["date"] == day.isoformat() for r in unknown),
        "rows": [
            {
                "code": r.code,
                "board_count": r.board_count,
                "break_times": None,
                "source": "daily_1d",
            }
            for r in rows
            if r.is_limit_up
        ],
        "unsealed_count": sum(r.touched_limit for r in rows),
        "touched_count": sum(r.is_limit_up or r.touched_limit for r in rows),
        "high_known_n": sum(r.high is not None for r in rows),
    }


def load_market(cfg: Any, codes: list[str], biz_date: _dt.date, *, xtdata: Any) -> dict[str, Any]:
    """默认行情装载器 (批内实跑; 测试注入 fake). 返回 {"closes_today",
    "closes_prev", "limit_up_codes_1d", "limit_down_codes", "last_bar_day",
    "feed_day"}.

    ``last_bar_day`` = 全码末根日期 max (历史契约, 保留); ``feed_day`` = 各码
    末根日期**众数** = 数据源实际报告日 (B01 审计 A-B01-4: max 无法识别「当日
    未批量交付」, 消费侧按 feed_day 判新鲜度)。

    裸码经 route_plain_to_xt_symbol 带后缀 (裸码批量全炸, lt_scan 实证),
    走 xtdata get_market_data_ex 1d 只读; D/D-1 严格按交易日历对齐，缺日不前移。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    syms: list[str] = []
    for c in codes:
        try:
            s = route_plain_to_xt_symbol(c)
            if s:
                syms.append(s)
        except Exception as e:
            # 留痕非静默 (silent_swallow 棘轮零容忍): 裸码转后缀失败跳过
            logger.debug("代码后缀路由失败, 跳过 %s: %r", c, e)
    start = biz_date
    for _ in range(20):
        start = previous_trading_day(start)
    details: dict[str, dict[str, Any]] = {}
    for sym in syms:
        code = sym.split(".")[0]
        try:
            details[code] = xtdata.get_instrument_detail(sym) or {}
        except Exception as exc:
            logger.warning("日线涨停身份读取失败 %s: %r", sym, exc)
    raw_rows, last_bar_day = stb.build_board_series(
        xtdata,
        syms,
        biz_date,
        lookback_days=(biz_date - start).days,
        name_by_code={c: str(d.get("InstrumentName") or "") for c, d in details.items()},
    )
    rows_by_code, unknown = _checked_limit_history(raw_rows, details)
    iso = biz_date.isoformat()
    prev_iso = previous_trading_day(biz_date).isoformat()
    closes_today: dict[str, float] = {}
    closes_prev: dict[str, float] = {}
    limit_up_codes_1d: set[str] = set()
    limit_down_codes: set[str] = set()
    boards_today: dict[str, int] = {}
    boards_prev: dict[str, int] = {}
    for code, rows in raw_rows.items():
        d_row: stb.BoardRow | None = None
        prev_row: stb.BoardRow | None = None
        for r in rows:
            if r.biz_date == iso:
                d_row = r
            elif r.biz_date == prev_iso:
                prev_row = r
        if d_row is not None:
            closes_today[code] = d_row.close
            known = next((r for r in rows_by_code.get(code, []) if r.biz_date == iso), None)
            if known is not None:
                boards_today[code] = known.board_count
            if known is not None and known.is_limit_up:
                limit_up_codes_1d.add(code)
            if known is not None and known.is_limit_down:
                limit_down_codes.add(code)
        if prev_row is not None:
            closes_prev[code] = prev_row.close
            known_prev = next(
                (r for r in rows_by_code.get(code, []) if r.biz_date == prev_iso), None
            )
            if known_prev is not None:
                boards_prev[code] = known_prev.board_count
    # 1d 侧「有效数据日」= 各码末根日期的众数 (B01 审计 A-B01-4 修复) —— 判据
    # 单一权威 ``market_data_sync.feed_day_stats`` (2026-09-12 去重: 原内联
    # Counter 众数与该权威为同逻辑第二实现)。``last_bar_day`` 仍取全码 max
    # (数据上界, 历史契约保留)。众数表达「数据源实际报告到哪一天」, 由在交易的
    # 多数码主导 (2026-09-10 实证: 5219 码中仅 8 码有当日 bar、4633 码止于
    # 09-04, max 仍等于当日 → 按 max 判新鲜必放行)。
    day_counts = Counter(hist[-1].biz_date.replace("-", "") for hist in raw_rows.values() if hist)
    feed_day = feed_day_stats(day_counts, biz_date.strftime("%Y%m%d"))[0]
    # §6.4 第三条强制修正输入: 上证指数 1d 日收益 (2026-09-12 裁决落地)。
    # 双候选代码诚实探测 (thermo_intraday 既有先例); 指数数据不可得 → None,
    # 批侧留痕注记、修正不判定 (陷阱检测非安全闸, 不 fail-closed)。
    index_ret: float | None = None
    try:
        for idx_code in ("1.000001", "000001.SH"):
            try:
                idx_raw = read_daily_frames(
                    xtdata,
                    ["close"],
                    [idx_code],
                    period="1d",
                    start_time=(biz_date - _dt.timedelta(days=10)).strftime("%Y%m%d"),
                    end_time=biz_date.strftime("%Y%m%d"),
                    fill_data=False,
                )
            except Exception as e:
                logger.debug("指数 1d 候选 %s 获取失败, 试下一候选: %r", idx_code, e)
                idx_raw = None
            frame = (idx_raw or {}).get(idx_code)
            if frame is None or len(frame) < 2:
                continue
            dates = [_frame_day(x) for x in frame.index[-2:]]
            if dates != [previous_trading_day(biz_date), biz_date]:
                logger.debug("指数 %s 日期陈旧或缺日: %s，目标 %s", idx_code, dates, biz_date)
                continue
            closes = [float(x) for x in frame["close"].iloc[-2:].tolist()]
            if all(math.isfinite(x) and x > 0 for x in closes):
                index_ret = closes[-1] / closes[-2] - 1.0
                break
    except Exception as e:
        logger.debug("指数 1d 获取失败 (§6.4 第三条修正降级不判定): %r", e)
    return {
        "closes_today": closes_today,
        "closes_prev": closes_prev,
        "limit_up_codes_1d": limit_up_codes_1d,
        "limit_down_codes": limit_down_codes,
        "rows_by_code": rows_by_code,  # P2 评分因子 (辨识度/位置/量能结构)
        "last_bar_day": last_bar_day,
        "feed_day": feed_day,
        "boards_today": boards_today,
        "boards_prev": boards_prev,
        "index_ret": index_ret,
        "daily_limits": {
            day.isoformat(): _daily_limits(rows_by_code, day, unknown)
            for day in (biz_date, previous_trading_day(biz_date))
        },
        "limit_identity_unknown": unknown,
        "limit_rule_source": "board_series_common → momentum_entry → a_share_market_rules",
    }


def _default_market_loader(cfg: Any, codes: list[str], biz_date: _dt.date) -> dict[str, Any]:
    from xtquant import xtdata

    return load_market(cfg, codes, biz_date, xtdata=xtdata)
