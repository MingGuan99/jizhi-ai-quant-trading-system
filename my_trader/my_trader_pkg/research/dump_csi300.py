"""一次性脚本：拉沪深 300 成分股 → dump 成 Qlib bin.

命令行用法
::

    python -m python.research.dump_csi300 \\
        --start 2020-01-01 --end 2025-12-31 \\
        --out-dir data/qlib_cn_day \\
        --interval 1.0

设计要点
--------
- 强制 ``source="sina"``：东财 ``stock_zh_a_hist`` 在批量场景下被 IP 限速概率高，
  新浪 ``stock_zh_a_daily`` 实测稳定.
- 进度日志每 20 只打一次，避免噪声.
- 失败列表落 JSON，方便后续单独补.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path

import pandas as pd
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.retry import RetryPolicy

from .qlib_dump import (
    fetch_akshare_daily,
    from_qlib_symbol,
    to_qlib_symbol,
    write_calendar,
    write_instrument_bins,
    write_instruments,
)
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


def fetch_csi300_constituents() -> list[str]:
    """拉沪深 300 成分股，返回 ``XXXXXX.SH/SZ`` 列表."""
    import akshare as ak

    df = ak.index_stock_cons_sina(symbol="000300")
    # df.symbol 是 sh600000 / sz000001 风格 → 转外部风格
    out = [from_qlib_symbol(s) for s in df["symbol"].tolist()]
    return sorted(out)


def main() -> int:
    p = argparse.ArgumentParser("dump_csi300")
    p.add_argument("--start", default="2020-01-01")
    p.add_argument("--end", default="2025-12-31")
    p.add_argument("--out-dir", default="data/qlib_cn_day")
    p.add_argument("--interval", type=float, default=1.0, help="每只股票请求间隔（秒）")
    p.add_argument("--max-retries", type=int, default=2)
    p.add_argument("--limit", type=int, default=None, help="只跑前 N 只（调试用）")
    args = p.parse_args()

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )

    instruments = fetch_csi300_constituents()
    if args.limit:
        instruments = instruments[: args.limit]
    logger.info("准备拉取 %d 只股票", len(instruments))

    out_path = Path(args.out_dir).resolve()
    out_path.mkdir(parents=True, exist_ok=True)

    raw: dict[str, pd.DataFrame] = {}
    failed: list[tuple[str, str]] = []
    t0 = clock.wall_sec()
    _retry_policy = RetryPolicy(
        max_attempts=args.max_retries,
        base_delay=2.0,
        backoff_factor=2.0,
        jitter=False,
    )
    for i, ins in enumerate(instruments):
        if i > 0:
            time.sleep(args.interval)
        df = None
        for attempt in range(1, _retry_policy.max_attempts + 1):
            try:
                df = fetch_akshare_daily(ins, args.start, args.end, source="sina")
                break
            except Exception as exc:
                if attempt < _retry_policy.max_attempts:
                    time.sleep(_retry_policy.delay_for_attempt(attempt))
                else:
                    failed.append((ins, str(exc)[:120]))
                    logger.warning("%s 拉取失败: %s", ins, str(exc)[:100])
        if df is not None:
            raw[ins] = df
        if (i + 1) % 20 == 0 or (i + 1) == len(instruments):
            elapsed = clock.wall_sec() - t0
            # Windows 上 mocked/瞬时循环可能在同一个时钟 tick 内完成 →
            # elapsed==0.0 → 除零崩溃 (2026-08-10 L3 全量批次定位)
            elapsed = max(elapsed, 1e-9)
            rate = (i + 1) / elapsed
            eta = (len(instruments) - i - 1) / rate
            logger.info(
                "[%d/%d] success=%d fail=%d  %.1f/s  ETA %.0fs",
                i + 1,
                len(instruments),
                len(raw),
                len(failed),
                rate,
                eta,
            )

    if not raw:
        logger.error("没有任何股票拉取成功")
        return 2

    # 全局 calendar = 所有日期并集
    all_dates: set = set()
    for df in raw.values():
        all_dates.update(d.date() for d in df["date"])
    calendar = sorted(pd.Timestamp(d) for d in all_dates)
    logger.info(
        "全局 calendar: %d 天 (%s ~ %s)",
        len(calendar),
        calendar[0].date(),
        calendar[-1].date(),
    )

    write_calendar(calendar, out_path, "day")

    ins_meta: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
    for ins, df in raw.items():
        qsym = to_qlib_symbol(ins)
        try:
            s, e = write_instrument_bins(df, qlib_symbol=qsym, out_dir=out_path, calendar=calendar)
            ins_meta.append((qsym, s, e))
        except Exception as exc:
            logger.warning("%s 写 bin 失败: %s", ins, exc)
            failed.append((ins, f"write_bin: {exc!s}"[:120]))

    write_instruments(ins_meta, out_path, market="all")

    # 也写一个 csi300 子集（同 instruments，但单独命名）
    write_instruments(ins_meta, out_path, market="csi300")

    summary = {
        "out_dir": str(out_path),
        "n_requested": len(instruments),
        "n_success": len(ins_meta),
        "n_failed": len(failed),
        "n_calendar_days": len(calendar),
        "calendar_first": str(calendar[0].date()),
        "calendar_last": str(calendar[-1].date()),
        "failed": failed,
        "elapsed_s": round(clock.wall_sec() - t0, 1),
        # 债-40 (2026-09-14): 当前成分回填历史 = 幸存者偏差, 显式标注非 PIT
        "universe": {
            "name": "csi300",
            "asof": "today",
            "pit": False,
            "note": "当前成分回填历史(幸存者偏差), 非 PIT 宇宙, 消费方不得视为时点宇宙",
        },
    }
    summary_path = out_path / "_dump_summary.json"
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False),
        encoding="utf-8",
    )
    logger.info("=== DONE ===")
    logger.info("summary -> %s", summary_path)
    logger.info(
        json.dumps(
            {k: v for k, v in summary.items() if k != "failed"},
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
