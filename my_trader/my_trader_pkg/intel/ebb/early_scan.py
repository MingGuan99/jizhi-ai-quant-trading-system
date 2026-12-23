"""退潮早盘分时点初级池扫描 (2026-12-17 用户裁决: 9:35 选股太晚, 前移到开盘后九个时点).

触发: Windows 计划任务工作日 09:29 (scripts/register_ebb_tasks.py), 单进程常驻到最后
一个时点 (09:33) 后退出。时点单源 = ``intel.ebb.early_slots.EARLY_SLOTS``:
09:30:03 / :06 / :09 / :12 / :15 / :30, 09:31 / 09:32 / 09:33。

每个时点 (个股硬闸条件与 9:35 ``rank_scan`` 完全一致, 复用其构建函数, 不另立规则):

1. 到点即抓 xtquant 全市场快照 (``rank_scan.fetch_spot_rank``), 现价涨幅排名;
2. 同时现场抓 THS 行业汇总作板块/龙头标注 (``rank_scan.fetch_boards_concepts_degraded``,
   后台单线程, 不阻塞快照); 等待上限 ``BOARD_WAIT_S`` —— 未返回则沿用最近一次成功
   结果并标 ``boards_reused=True`` + ``boards_fetched_at`` (THS 秒级未必刷新, 如实记录
   板块数据时刻, 不冒充时点数据)。开盘前 09:29 预取一次作为首个时点的兜底;
3. ``rank_scan.build_primary_pool`` 构建 (涨幅 ≥ ebb_stock_pct_min, 剔 ST/含「退」/
   新股/一字封死, 过限高闸 (``height_gate``, 默认开), 截 ebb_pool_cap)。**早盘时点
   不把强势板块为空当作空池硬闸**: THS 行业汇总是整板块均值, 开盘初段天然滞后于
   先动个股 (2026-12-21 09:30:03~09:32:00 八个时点均为 0 个强势板块、0 只入池,
   09:33 首个板块越过阈值后才出 12 只); 个股硬闸条件与 9:35 ``rank_scan`` 完全一致,
   板块结果只作标注。限高闸降级并入该时点的 ``degraded_sources``; 构建耗时记 ``build_ms``;
4. 落 ``ebb_primary_pool_<d>_t<HHMMSS>.json`` (每时点独立成池, 原子写)。

诚实边界:

- 进程起晚或上一时点处理超时, 到点时滞后 > ``MAX_LAG_S`` 记 ``missed``, **不补算、
  不用后面时点的数据冒充**;
- 板块主源故障且无可沿用结果 → 记 ``degraded``, 只写诊断文件
  ``rank_scan_failure_<d>_t<HHMMSS>.json``, 不写池文件 (池页如实显示缺失);
- 板块主源返回有效行但暂无板块达强势阈值 (开盘初段常态) ≠ 个股快照未就绪:
  按个股快照与相同硬闸独立出池, ``strong_boards=[]`` 如实落盘, 不再清空候选;
- 两道守卫并存不替换 (同 rank_scan): 日历闸判假日, ``_tick_fresh`` 判交易日内行情陈旧。

逐时点结果汇总 ``early_scan_<d>.json`` (每时点落盘后即刷新), 心跳 ``ebb_early_scan``。
dry-run: 只读行情与 THS 公开汇总, 零订单零交易通道、零模型调用。
用法: python -m my_trader_pkg.intel.ebb.early_scan
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb import day_flag, rank_scan
from my_trader_pkg.intel.ebb.early_slots import (
    EARLY_SLOTS,
    early_failure_path,
    early_pool_path,
    early_summary_path,
    slot_label,
    slot_time,
)
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus

logger = logging.getLogger("intel.ebb.early_scan")

#: 到点时允许的最大滞后 (秒); 超过即 missed —— 3 秒间隔的时点, 滞后 2 秒以上的
#: 快照已更接近下一时点, 不能再记在本时点名下。
MAX_LAG_S = 2.0
#: 每个时点等待现场板块结果的上限 (秒); 超时沿用最近一次成功结果并标注。
BOARD_WAIT_S = 1.0
#: 开盘前预取板块的等待上限 (秒); 只作首个时点的兜底, 失败不阻断。
PREFETCH_WAIT_S = 20.0
#: 睡眠粒度 (秒): 等到点时的单次最长睡眠, 控制到点精度。
_SLEEP_STEP_S = 0.2

HEARTBEAT_KEY = "ebb_early_scan"
DATA_SOURCE = "xtquant_full_tick_live"


def _default_now() -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn()


class _BoardFetcher:
    """THS 板块后台单线程拉取: 同一时刻至多一个在途请求, 结果按完成时刻留痕。"""

    def __init__(
        self,
        cfg: IntelConfig,
        *,
        boards_fn: Any,
        concepts_fn: Any,
        now_fn: Callable[[], _dt.datetime],
    ) -> None:
        self._cfg = cfg
        self._boards_fn = boards_fn
        self._concepts_fn = concepts_fn
        self._now_fn = now_fn
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ebb-early-boards")
        self._fut: Future[dict[str, Any]] | None = None
        #: 最近一次**主源可用**的板块结果 (强势板块为空也算可用: 空池合法)。
        self.last_good: dict[str, Any] | None = None

    def _fetch(self) -> dict[str, Any]:
        boards, concepts, degraded = rank_scan.fetch_boards_concepts_degraded(
            self._cfg, boards_fn=self._boards_fn, concepts_fn=self._concepts_fn
        )
        return {
            "boards": boards,
            "concepts": concepts,
            "degraded": degraded,
            "fetched_at": self._now_fn().isoformat(),
        }

    def _harvest(self, res: dict[str, Any] | None) -> None:
        if res is not None and "strong_boards" not in res["degraded"]:
            self.last_good = res

    def kick(self) -> Future[dict[str, Any]]:
        """无在途请求则发起一次; 已完成的旧请求先收割进 ``last_good``。"""
        if self._fut is not None and self._fut.done():
            self._harvest(self._safe_result(self._fut, 0))
        if self._fut is None or self._fut.done():
            self._fut = self._pool.submit(self._fetch)
        return self._fut

    @staticmethod
    def _safe_result(fut: Future[dict[str, Any]], timeout: float) -> dict[str, Any] | None:
        # 超时/拉取线程异常 = 本次无结果 (None), 由 resolve 判沿用旧结果或降级出诊断;
        # 返回值在处理器外构造 (不在 except 里 return, 避免 fail-open 返回)。
        res: dict[str, Any] | None = None
        try:
            res = fut.result(timeout=timeout)
        except FutureTimeout:
            logger.info("THS 板块本时点未在 %.1fs 内返回", timeout)
        except Exception as exc:
            logger.warning("THS 板块后台拉取异常: %r", exc)
        return res

    def resolve(
        self, fut: Future[dict[str, Any]], timeout: float
    ) -> tuple[dict[str, Any] | None, bool, list[str]]:
        """等本时点请求至多 ``timeout`` 秒; 返回 (板块结果, 是否沿用旧结果, 本次故障源)。"""
        res = self._safe_result(fut, timeout)
        self._harvest(res)
        degraded = list(res["degraded"]) if res is not None else ["strong_boards_timeout"]
        if res is not None and "strong_boards" not in res["degraded"]:
            return res, False, degraded
        if self.last_good is not None:
            return self.last_good, True, degraded
        return None, False, degraded

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


def _sleep_until(
    target: _dt.datetime,
    now_fn: Callable[[], _dt.datetime],
    sleep_fn: Callable[[float], None],
) -> None:
    while True:
        remaining = (target - now_fn()).total_seconds()
        if remaining <= 0:
            return
        sleep_fn(min(remaining, _SLEEP_STEP_S))


def _write_summary(cfg: IntelConfig, today: _dt.date, summary: dict[str, Any]) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(early_summary_path(cfg.ebb_dir, today), summary)


def _scan_slot(
    cfg: IntelConfig,
    today: _dt.date,
    slot: str,
    *,
    xtdata: Any,
    fetcher: _BoardFetcher,
    now_fn: Callable[[], _dt.datetime],
    is_st_fn: Any,
    is_new_fn: Any,
    day_mode: str,
    flag: dict[str, Any] | None,
) -> dict[str, Any]:
    """单时点: 抓快照 + 现场板块 → 构建 → 落盘; 返回该时点的汇总行。"""
    from my_trader_pkg.common.atomic_io import atomic_write_json

    target = _dt.datetime.combine(today, slot_time(slot), tzinfo=CN_TZ)
    started = now_fn()
    lag_s = (started - target).total_seconds()
    row: dict[str, Any] = {"slot": slot, "scan_at": slot_label(slot), "lag_ms": round(lag_s * 1000)}
    if lag_s > MAX_LAG_S:
        row.update(status="missed", reason=f"到点滞后 {lag_s:.1f}s > {MAX_LAG_S}s")
        logger.warning("早盘时点 %s 错过 (滞后 %.1fs), 不补算", slot_label(slot), lag_s)
        return row

    board_fut = fetcher.kick()
    spot_stats: dict[str, int] = {}
    ranked = rank_scan.fetch_spot_rank(xtdata, today=today, stats=spot_stats)
    captured_at = now_fn()
    board_res, reused, degraded_sources = fetcher.resolve(board_fut, BOARD_WAIT_S)

    if board_res is None:
        atomic_write_json(
            early_failure_path(cfg.ebb_dir, today, slot),
            {
                "date": today.isoformat(),
                "slot": slot,
                "scan_at": slot_label(slot),
                "generated_at": now_fn().isoformat(),
                "status": PoolReadStatus.DEGRADED,
                "reason": "strong_boards_unavailable",
                "degraded_sources": degraded_sources,
            },
        )
        row.update(status="degraded", reason="strong_boards_unavailable")
        logger.warning("早盘时点 %s 强势板块不可得且无可沿用结果, 不出池", slot_label(slot))
        return row

    boards = board_res["boards"]
    build_started = time.perf_counter()
    result = rank_scan.build_primary_pool(
        cfg,
        # 早盘时点不做「强势板块为空 → 空池」硬闸：THS 行业均值在开盘初段尚未走强时，
        # 个股快照与硬闸已就绪，仍按时点独立成池；板块结果只作标注（v7 §4 的
        # 空池判据留给 09:35 ``rank_scan``）。
        ranked,
        boards,
        board_res["concepts"],
        today,
        xtdata=xtdata,
        is_st_fn=is_st_fn,
        is_new_fn=is_new_fn,
    )
    build_ms = round((time.perf_counter() - build_started) * 1000)
    from my_trader_pkg.intel.ebb.height_gate import with_gate_degraded

    sources = with_gate_degraded(
        result, degraded_sources if reused else list(board_res["degraded"])
    )
    result.update(
        mode="ebb_rank_early",
        slot=slot,
        scan_at=slot_label(slot),
        data_source=DATA_SOURCE,
        captured_at=captured_at.isoformat(),
        lag_ms=row["lag_ms"],
        boards_fetched_at=board_res["fetched_at"],
        boards_reused=reused,
        spot_stats=spot_stats,
        day_flag=flag,
        day_mode=day_mode,
        degraded_sources=sources,
        build_ms=build_ms,
    )
    atomic_write_json(early_pool_path(cfg.ebb_dir, today, slot), result)
    row.update(
        status="ok",
        build_ms=build_ms,
        degraded_sources=sources,
        entries_n=len(result["entries"]),
        strong_boards_n=len(boards),
        boards_reused=reused,
    )
    logger.info(
        "早盘时点 %s 落盘: 强势板块 %d 个%s, 入池 %d 只 (滞后 %dms)",
        slot_label(slot),
        len(boards),
        " (沿用)" if reused else "",
        len(result["entries"]),
        row["lag_ms"],
    )
    return row


def run_early_scan(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    boards_fn: Any = None,
    concepts_fn: Any = None,
    is_st_fn: Any = None,
    is_new_fn: Any = None,
    now_fn: Callable[[], _dt.datetime] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    slots: tuple[str, ...] = EARLY_SLOTS,
) -> dict[str, Any]:
    """端到端: 日历闸 → 陈旧探针 → 预取板块 → 逐时点扫描落盘 → 汇总 + 心跳."""
    from my_trader_pkg.intel.auction_rank import tick_fresh
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    now = now_fn or _default_now
    sleep = sleep_fn or time.sleep
    cfg.ensure_dirs()
    day_mode, flag = day_flag.resolve_day_mode(cfg, today)
    summary: dict[str, Any] = {
        "date": today.isoformat(),
        "mode": "ebb_rank_early",
        "day_mode": day_mode,
        "generated_at": now().isoformat(),
        "slots": [],
    }

    def _finish(status: PoolReadStatus, reason: str | None = None) -> dict[str, Any]:
        summary["status"] = status
        if reason:
            summary["reason"] = reason
        summary["generated_at"] = now().isoformat()
        _write_summary(cfg, today, summary)
        rows = summary["slots"]
        write_heartbeat(
            HEARTBEAT_KEY,
            data_dir=cfg.data_dir,
            date=today,
            status=status,
            reason=reason,
            slots_ok=sum(r["status"] == "ok" for r in rows),
            slots_total=len(slots),
            entries_n=sum(int(r.get("entries_n") or 0) for r in rows),
            # 各时点降级来源并集 (含限高闸 height_gate) 与最慢一次构建耗时
            degraded_sources=sorted(
                {str(x) for r in rows for x in r.get("degraded_sources") or []}
            ),
            build_ms_max=max((int(r.get("build_ms") or 0) for r in rows), default=0),
        )
        return summary

    skip_reason = intraday_skip_reason(today)
    if skip_reason:
        logger.warning("非交易日, 早盘分时点初级池跳过 (skipped=non_trading_day): %s", skip_reason)
        return _finish(PoolReadStatus.VALID_EMPTY, "non_trading_day")

    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    if not tick_fresh(xtdata, today):
        return _finish(PoolReadStatus.DEGRADED, "stale_tick_not_trading_day")

    fetcher = _BoardFetcher(cfg, boards_fn=boards_fn, concepts_fn=concepts_fn, now_fn=now)
    try:
        # 开盘前预取: 只作首个时点的沿用兜底 (产物里 boards_reused / boards_fetched_at 如实标)。
        fetcher.resolve(fetcher.kick(), PREFETCH_WAIT_S)
        for slot in slots:
            target = _dt.datetime.combine(today, slot_time(slot), tzinfo=CN_TZ)
            _sleep_until(target, now, sleep)
            try:
                row = _scan_slot(
                    cfg,
                    today,
                    slot,
                    xtdata=xtdata,
                    fetcher=fetcher,
                    now_fn=now,
                    is_st_fn=is_st_fn,
                    is_new_fn=is_new_fn,
                    day_mode=day_mode,
                    flag=flag,
                )
            except Exception as exc:  # 单时点故障不连坐后续时点; 记 error 留痕
                logger.exception("早盘时点 %s 扫描失败", slot_label(slot))
                row = {
                    "slot": slot,
                    "scan_at": slot_label(slot),
                    "status": "error",
                    "reason": repr(exc)[:200],
                }
            summary["slots"].append(row)
            _write_summary(cfg, today, summary)
    finally:
        fetcher.close()

    rows = summary["slots"]
    if all(r["status"] == "ok" for r in rows):
        status = (
            PoolReadStatus.VALID_NONEMPTY
            if any(int(r.get("entries_n") or 0) > 0 for r in rows)
            else PoolReadStatus.VALID_EMPTY
        )
        return _finish(status)
    bad = sorted({r["status"] for r in rows if r["status"] != "ok"})
    return _finish(PoolReadStatus.DEGRADED, "slots_not_ok:" + ",".join(bad))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮早盘分时点初级池 (09:30:03 … 09:33)")
    parser.parse_args(argv)
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    cfg = IntelConfig.from_env()
    try:
        summary = run_early_scan(cfg, business_day())
    except Exception:
        logger.exception("ebb early_scan 失败")
        return 1
    if summary.get("reason") == "non_trading_day":
        return 0
    if summary["status"] == PoolReadStatus.DEGRADED and not any(
        r["status"] == "ok" for r in summary["slots"]
    ):
        return 1
    return 0


__all__ = ["BOARD_WAIT_S", "MAX_LAG_S", "run_early_scan"]


if __name__ == "__main__":
    import sys

    sys.exit(main())
