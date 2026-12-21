"""ms 泳道行情/序列装载与分段辅助 —— 从 ``ms.pools`` 整体搬出（大文件棘轮拆分，2026-09-12）。

拆分缘由：``ms/pools.py`` 于 #5189/#5200 后增至 1023 行，超 ``python_large_files``
棘轮（1000 行）。本模块整体搬出「板块序列装载 + 日板块上下文 + 分段边界辅助」
这一自包含块（**语义零改动**，仅搬运），``ms.pools`` 侧保留 import 再导出，
既有调用面（``msp._default_board_loader`` 等直接取符号）不受影响。

模块级纪律与 ``ms.pools`` 相同：数据面只读、缺读数不编造、涨停判定复用
``ms.board_series``（momentum_entry 权威），本模块不另写口径。
"""

from __future__ import annotations

import datetime as _dt
import logging
from collections.abc import Callable, Mapping
from typing import Any

from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN, feed_day_stats
from my_trader_pkg.intel.ms import board_series
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.ms.pools")  # 沿用原日志通道（纯搬迁不改日志归属）


def _hist_dates_before(
    dates: list[_dt.date],
    biz_date: _dt.date,
    *,
    window: int = 60,
    prev_trading_day_of: Callable[[_dt.date], _dt.date] | None = None,
) -> list[_dt.date]:
    """H_path 历史窗口: biz_date 之前 ``window`` 个**交易日** (交易日历) 内的序列日.

    确定性口径 (2026-09-11 审计: 原实现读 limit=window 受「当日是否已落盘」
    影响, 首跑/重跑窗口不一致)。审计 MS-02 (2026-11-24): 旧口径取「最近 window 个
    有记录日」, 序列缺日时窗口悄悄伸到数月前 (生产 11-23 的 60 日窗口起自 07-08);
    现按交易日历截窗, 缺日不向前补, 覆盖不足告警留痕 (gap)。
    """
    prev_of = prev_trading_day_of or previous_trading_day
    start = biz_date
    for _ in range(window):
        start = prev_of(start)
    hist = [d for d in dates if start <= d < biz_date]
    if len(hist) < window:
        logger.warning(
            "H_path 历史窗口缺日 (gap): %s 前 %d 个交易日仅 %d 日有涨停序列",
            biz_date,
            window,
            len(hist),
        )
    return hist


def _seg_covered_days(seg_start: _dt.date, seg_end: _dt.date, last_bar_day: str) -> list[_dt.date]:
    """回建段内本地行情已覆盖的日 (末根日及以前); 超出末根日不产.

    2026-09-11 审计: 原实现逐自然日无条件 replace, 行情尾部未覆盖时会把旧行
    DELETE (「无数据」当「无涨停」).
    """
    last = _dt.date(int(last_bar_day[:4]), int(last_bar_day[4:6]), int(last_bar_day[6:8]))
    return [d for d in _iter_days(seg_start, seg_end) if d <= last]


def _seg_boundary_day(
    seg_start: _dt.date, seg_end: _dt.date, day_counts: Mapping[str, int]
) -> str | None:
    """回建段边界 = 段内**最晚的覆盖率达标日** (YYYYMMDD); 无达标日返回 None.

    判据唯一权威 = ``feed_day_stats`` + ``FEED_COVERAGE_MIN`` (与 ``ms_scan`` 入口闸
    同源, 禁第三套); **腿的选择按语义**:

    - 入口闸是**当日**语义 → ``at_least=False`` (末根 == 目标日) 且众数 == 目标日;
    - 回建是**回补**语义 (与 ``thermometer.py`` 回补模式同款配方) → ``at_least=True``:
      某日覆盖率 = 「末根 ≥ 该日」的码数占比 (数据覆盖该日即可)。

    只用众数日不够 (2026-09-12 复核: 当日模式那条腿搬了, 回补腿漏搬): 众数只说明
    **多数码报到了哪天**, 不保证该日自身达标 —— 尾部「多数已交付但仍有 ≥10% 码止于
    旧日」时众数日仍按残缺面产行, 而入口闸对同一日面是拒写的 (两者对同一数据面
    结论相反)。覆盖率随日期下降单调不减 ⇒ 达标日构成前缀, 故自段末向下首个达标日
    即最晚达标日。
    """
    for d in reversed(_iter_days(seg_start, seg_end)):
        _, fresh_n, sample_n = feed_day_stats(day_counts, d.strftime("%Y%m%d"), at_least=True)
        if sample_n and fresh_n / sample_n >= FEED_COVERAGE_MIN:
            return d.strftime("%Y%m%d")
    return None


def _default_board_loader(
    cfg: Any,
    codes: list[str],
    biz_date: _dt.date,
    *,
    lookback_days: int = 60,
    backfill: bool = False,
    xtdata: Any = None,
) -> tuple[dict[str, list[board_series.BoardRow]], str]:
    """默认涨停序列装载器 (批内实跑; 测试注入 fake). 返回 (rows_by_code, 末根日).

    裸码经 route_plain_to_xt_symbol 带后缀 (裸码批量全炸 invalid stockCode,
    lt_scan/board_series 实证), 走 xtdata get_market_data_ex 1d 只读.
    ``backfill=True`` 时端窗截断到 biz_date (回补模式, 2026-09-11 审计接线:
    此前该形参无调用方传 True, 回建每段都拉最新日).
    """
    if xtdata is None:
        from xtquant import xtdata as sdk_xtdata

        xtdata = sdk_xtdata

    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    syms: list[str] = []
    for c in codes:
        try:
            s = route_plain_to_xt_symbol(c)
        except Exception:
            s = ""
        if s:
            syms.append(s)
    return board_series.build_board_series(
        xtdata, syms, biz_date, lookback_days=lookback_days, backfill=backfill
    )


def _daily_board_context(
    rows_by_code: dict[str, list[board_series.BoardRow]],
    biz_date: _dt.date,
    *,
    prev_trading_day_of: Callable[[_dt.date], _dt.date] | None = None,
) -> dict[str, Any]:
    """从逐日涨停序列抽 D 日/D-1 日上下文 (供溢价三指标 + 涨停梯队落盘).

    纯函数 (无 IO): D 行 = biz_date 当日 bar, D-1 行 = **交易日历**上前一交易日的
    bar (长假由日历顺延); 个股缺 D 行 (停牌) 则不计入当日涨停, 缺 D-1 行则不进
    昨日涨停池 (不编造). 审计 MS-07 (2026-11-24): 旧口径取「严格早于 D 的最近
    bar」, 停牌后复牌码会拿停牌前更早的涨停 bar 当「昨日涨停」, 溢价/晋级读数被
    跨停牌桥接; 现 D-1 缺 bar 即缺席。
    """
    d_iso = biz_date.isoformat()
    prev_iso = (prev_trading_day_of or previous_trading_day)(biz_date).isoformat()
    prev_limit_codes: list[str] = []
    prev_close: dict[str, float] = {}
    today_close: dict[str, float] = {}
    today_limit_codes: set[str] = set()
    today_rows: list[board_series.BoardRow] = []
    today_break_rows: list[board_series.BoardRow] = []
    prev_board_by_code: dict[str, int] = {}
    for code, rows in rows_by_code.items():
        d_row: board_series.BoardRow | None = None
        prev_row: board_series.BoardRow | None = None
        for r in rows:
            if r.biz_date == d_iso:
                d_row = r
            elif r.biz_date == prev_iso:
                prev_row = r
        if d_row is not None and d_row.is_limit_up:
            today_limit_codes.add(code)
            today_rows.append(d_row)
        elif d_row is not None and d_row.touched_limit:
            # 炸板行 (盘中触及涨停未封住, 1d high 判定) —— §8.4 高位股炸板率
            # 数据面 (2026-09-10 补缺); 不入评分, 只作快环读数
            today_break_rows.append(d_row)
        if prev_row is not None:
            prev_close[code] = prev_row.close
            if prev_row.is_limit_up:
                prev_limit_codes.append(code)
                prev_board_by_code[code] = prev_row.board_count
                if d_row is not None:
                    today_close[code] = d_row.close
    return {
        "prev_limit_codes": prev_limit_codes,
        "prev_close": prev_close,
        "today_close": today_close,
        "today_limit_codes": today_limit_codes,
        "today_rows": today_rows,
        "today_break_rows": today_break_rows,
        "prev_board_by_code": prev_board_by_code,
    }


def _iter_days(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    """段内逐自然日 (周末/节假日由「当日无 bar → 无涨停」天然落空, 不误造)."""
    out: list[_dt.date] = []
    cur = start
    while cur <= end:
        out.append(cur)
        cur += _dt.timedelta(days=1)
    return out


__all__ = [
    "_daily_board_context",
    "_default_board_loader",
    "_hist_dates_before",
    "_iter_days",
    "_seg_boundary_day",
    "_seg_covered_days",
]
