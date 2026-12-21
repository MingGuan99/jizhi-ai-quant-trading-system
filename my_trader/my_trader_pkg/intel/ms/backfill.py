"""ms 泳道涨停序列历史回建批 —— 从 ``ms.pools`` 整体搬出（大文件棘轮拆分，2026-09-14）。

拆分缘由：``ms/pools.py`` 于 C14/C16 月度晋级评审批接入后增至 1001 行，超
``python_large_files`` 棘轮（1000 行）。本模块整体搬出 ``run_ms_board_backfill``
这一自包含批函数（**语义零改动**，仅搬运），``ms.pools`` 侧保留 import 再导出，
既有调用面（``ms_pools.run_ms_board_backfill`` 直接取符号）不受影响。

模块级纪律与 ``ms.pools`` 相同：数据面只读、缺读数不编造、涨停判定复用
``ms.board_series``（momentum_entry 权威），本模块不另写口径。
"""

from __future__ import annotations

import datetime as _dt
import logging
from collections import Counter
from contextlib import nullcontext
from typing import Any, Callable

from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN
from my_trader_pkg.intel.ms import board_series
from my_trader_pkg.intel.ms.market_loader import (
    _daily_board_context,
    _default_board_loader,
    _seg_boundary_day,
    _seg_covered_days,
)

logger = logging.getLogger("intel.ms.backfill")


def board_day_has_records(st: Any, day: _dt.date) -> bool:
    """同日涨停序列是否已有记录（任何来源）。回建只补缺，已有同日一律不覆盖。

    active generation 存在但信封损坏时 ``ms_board_series_rows`` 返回空，故另核指针：
    指针存在即视为已有记录，禁止回退成「缺日」去替换。
    """
    return bool(st.ms_board_series_rows(day)) or st.ms_active_generation(day) is not None


def historical_trend_overwrite_block(
    cfg: Any, requested_day: _dt.date, *, store: Any = None
) -> str:
    """历史 ``--date`` 的 ms_trend 是否会覆盖已存在的同日规范产物（MS-N10）。

    返回拒绝原因；空串表示放行。只拒「同日规范产物已存在」（周趋势规范文件或
    trend 引擎评分行）；目标日产物缺失时的补写（授权补跑路径）照常放行。
    核验本身失败时按 fail-closed 拒绝，不得把「读不出」当「缺失」。
    """
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path
    from my_trader_pkg.intel.store import IntelStore

    own = store is None
    st = store
    try:
        canonical = ms_pool_file_path(cfg, "trend", requested_day)
        if canonical.exists():
            return f"同日规范周趋势文件已存在 ({canonical.name})"
        if st is None:
            st = IntelStore(cfg.db_path)
        if any(r.get("engine") == "trend" for r in st.ms_scores_rows(requested_day)):
            return "同日 trend 引擎评分已存在 (ms_scores)"
        return ""
    except Exception as e:
        logger.debug("ms_trend 同日产物核验失败: %r", e)
        return f"同日产物核验失败，按 fail-closed 拒绝: {str(e)[:120]}"
    finally:
        if own and st is not None:
            st.close()


def run_ms_board_backfill(
    cfg: Any,
    start: _dt.date,
    end: _dt.date,
    *,
    store: Any = None,
    board_loader: Callable[..., tuple[dict[str, list[board_series.BoardRow]], str]] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """涨停序列历史回建批 (SPEC §7.1「1d 自 2023-01 起可重建」, 2026-09-11 一次性).

    逐年装载 (lookback 覆盖年 + 60 日连板回看, 控制单次取数内存), 逐日取
    ``_daily_board_context`` 落 ``ms_board_replace`` (原子替换当日全量, 幂等重跑).
    诚实边界: ① theme_id 逐历史日取**当日 PIT 题材快照** (``build_theme_context``
    的 ``as_of=d``; A4-12: 不得用 end 日/当前映射套历史日); ② 覆盖 zt_pool 字段的
    日 (首封/炸板/封单) 只有采集期后可得, 回建期诚实 None; ③ 炸板行同步回建
    (1d high 可得)。
    **只补缺 (MS-N10)**: 同日已有记录的日子跳过不覆盖（实盘真实板不被历史近似替换）。
    **检查与替换同事务 (A4-11)**: ``board_day_has_records`` 与 ``ms_board_replace``
    在同一 ``publication_transaction`` (BEGIN IMMEDIATE 写锁) 内, 防与 16:25 日批
    并发时在间隙覆盖实盘行。
    ``dry_run=True``: 只装载与统计（含逐日应写行数），**不落库** —— 批量写生产库
    前的预览闸（层级/日期范围/量级先看清再执行）。
    返回 {ok, dry_run, days_written, days_empty, rows_planned, first_day, last_day, message}.
    """
    from my_trader_pkg.intel.ms.catalyst import build_theme_context
    from my_trader_pkg.intel.store import IntelStore

    own = store is None
    st = store or IntelStore(cfg.db_path)
    # 全市场码 (QMT 沪深A股; 单次取, 各段复用). 取数失败 → 空清单 → 各段
    # 空跑跳过 (诚实降级, 不编造).
    market_syms: list[str] = []
    try:
        from xtquant import xtdata

        market_syms = list(xtdata.get_stock_list_in_sector("沪深A股"))
    except Exception as e:
        logger.warning("全市场码获取失败, 回建无法执行: %s", str(e)[:120])
    try:
        loader = board_loader or _default_board_loader
        days_written: list[_dt.date] = []
        days_empty: list[_dt.date] = []
        days_skipped_existing: list[_dt.date] = []
        rows_planned = 0
        # 逐段 (年 + 尾巴) 装载: 每段 lookback = 段长 + 60 日回看
        segments: list[tuple[_dt.date, _dt.date]] = []
        cur = start
        while cur <= end:
            seg_end = min(_dt.date(cur.year, 12, 31), end)
            segments.append((cur, seg_end))
            cur = _dt.date(seg_end.year + 1, 1, 1)
        for seg_start, seg_end in segments:
            lookback = (end - seg_start).days + 90
            # 全市场码: QMT 沪深A股 (universe_snapshots 仅 2026-07 起有, 回建
            # 历史段不能依赖; 退市股缺席属 1d 长期录制的已知边界, 诚实标注)
            if not market_syms:
                rows_by_code, last_bar_day = loader(
                    cfg, [], seg_end, lookback_days=lookback, backfill=True
                )
            else:
                rows_by_code, last_bar_day = loader(
                    cfg, market_syms, seg_end, lookback_days=lookback, backfill=True
                )
            if not last_bar_day or not rows_by_code:
                logger.warning(
                    "回建段取数为空 (%s~%s), 该段跳过 (行情未覆盖)",
                    seg_start.isoformat(),
                    seg_end.isoformat(),
                )
                continue
            # 段边界 = **段内最晚的覆盖率达标日** (回补语义, 见 `_seg_boundary_day`)。
            # 众数与 max 都只回答「最多能算到哪天」, 「哪些日产行」必须过覆盖率下限:
            # 2026-09-12 复核 —— 只搬众数那条腿时, 尾部「多数已交付但未达 floor」的
            # 日子仍会按残缺面产行, 而入口闸对同一日面是拒写的 (同型余项)。
            # 平票无须单独守卫: 判据逐日累计、不读 argmax 插入顺序, 平票日能否成为
            # 边界只由其**累计覆盖率**是否达标决定 (k≥3 平票时该日可达标, 故非
            # 「平票日必 < floor」); #5189 的显式守卫即被本判据吸收, 其钉子保留。
            seg_day_counts = Counter(
                hist[-1].biz_date.replace("-", "") for hist in rows_by_code.values() if hist
            )
            boundary = _seg_boundary_day(seg_start, seg_end, seg_day_counts)
            if boundary is None:
                logger.warning(
                    "回建段行情覆盖不足 (%s~%s, 无一日末根覆盖占比 ≥ %.0f%%), 该段不产行",
                    seg_start.isoformat(),
                    seg_end.isoformat(),
                    FEED_COVERAGE_MIN * 100,
                )
                continue
            for _, d in enumerate(_seg_covered_days(seg_start, seg_end, boundary)):
                # A4-11: 「检查 + replace」须在同一 store 事务内 (BEGIN IMMEDIATE
                # 写锁), 否则与 16:25 日批并发时可在间隙把实盘行当「缺日」用历史
                # 近似覆盖。dry_run 不写库, 不取写锁 (避免阻塞日批)。
                tx = nullcontext() if dry_run else st.publication_transaction()
                with tx:
                    # MS-N10: 回建只补缺。同日已有记录（实盘日批写入的真实板）零覆盖。
                    if board_day_has_records(st, d):
                        days_skipped_existing.append(d)
                        continue
                    # A4-12: theme_id 逐历史日取当日 PIT 题材快照, 不得把 end 日
                    # (未来) 的映射一次套到所有历史日 (前视污染)。
                    theme_of = build_theme_context(st, as_of=d)["theme_of"]
                    ctx_d = _daily_board_context(rows_by_code, d)
                    today_rows = ctx_d["today_rows"]
                    today_breaks = ctx_d["today_break_rows"]
                    rows = [
                        {
                            "code": row.code,
                            "is_limit_up": True,
                            "board_count": row.board_count,
                            "limit_pct": row.limit_pct,
                            "amount": row.amount,
                            "theme_id": theme_of.get(row.code, ""),
                            # 与日批涨停行同口径 (2026-09-11 晚轮审计 P2): 炸板率守卫按
                            # 「当日序列有无任何 high 读数」区分「0 炸板」与「high 缺席」;
                            # 回建日若恰好 0 炸板 (无炸板行来携带 high), 涨停行不落 high
                            # 会让真实的 0% 读数退化成「不可算 None」—— 与守卫意图相反。
                            "payload": {"high": row.high, "backfill": True},
                        }
                        for row in today_rows
                    ] + [
                        {
                            "code": row.code,
                            "is_limit_up": False,
                            "board_count": 0,
                            "limit_pct": row.limit_pct,
                            "amount": row.amount,
                            "theme_id": theme_of.get(row.code, ""),
                            "payload": {
                                "touched_limit": True,
                                "high": row.high,
                                "backfill": True,
                            },
                        }
                        for row in today_breaks
                    ]
                    if today_rows:
                        days_written.append(d)
                    else:
                        days_empty.append(d)
                    rows_planned += len(rows)
                    if dry_run:
                        continue  # 预览模式: 只统计不落库 (写生产库前的人眼闸)
                    st.ms_board_replace(d, rows=rows)
        first = min(days_written) if days_written else None
        last = max(days_written) if days_written else None
        return {
            "ok": True,
            "dry_run": dry_run,
            "days_written": len(days_written),
            "days_empty": len(days_empty),
            "days_skipped_existing": len(days_skipped_existing),
            "rows_planned": rows_planned,
            "first_day": first.isoformat() if first else None,
            "last_day": last.isoformat() if last else None,
            "message": (
                ("[dry-run 未写库] " if dry_run else "")
                + f"涨停序列回建完成: {len(days_written)} 个交易日有涨停序列, "
                f"{len(days_empty)} 日无涨停, {len(days_skipped_existing)} 日已有记录未覆盖, "
                f"共计 {rows_planned} 行, "
                f"区间 {start.isoformat()}~{end.isoformat()}"
            ),
        }
    finally:
        if own:
            st.close()
