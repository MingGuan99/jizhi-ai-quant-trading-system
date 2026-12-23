"""全市场竞价快照落盘 (09:24 准备，09:25:03~09:25:05 请求窗口) — Agent SPEC §13.5 时间旅行 R2 输入积累 (#17 裁决上线).

09:24 准备名单，09:25:03 起在请求窗口内对沪深A股全市场拉 get_full_tick 快照, 落
data/intel/auction_full/YYYYMMDD.parquet (~5000 行/日)。用途:
- R2 LLM 重算 (盘中四段链反事实研究) 的输入底座 —— 09:25 全市场竞价
  快照本地无历史存量, 本任务即日起逐日积累 (缺一天晚一天);
- 竞价数据审计 (09:25 四段链输入留痕)。

dry-run: 只读行情落盘, 不产生任何订单。与 auction_snapshot_worker 分工:
该 worker 9:15-9:26 对监控清单 (≤10 只) 每 3 秒轮询; 本任务 09:25 对
全市场单次快照。字段 schema 与 snapshot_one 对齐 (ts/code/tick_timetag/
last_price/... 同列名), 便于 R2 与既有 auction parquet 同构消费;
code 列与既有 auction 口径一致 (6 位裸码), 另存 sym 列保留 xt 符号。

退出码: 0=已发布（不可用股票逐行标明） / 2=失败，不覆盖旧成功产物。
用法: python scripts/fullmarket_auction_snapshot.py [--date YYYYMMDD] [--sector 沪深A股]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import os
import sys
import time
import traceback
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

logger = logging.getLogger("fullmarket_auction")

from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.tz_utils import parse_iso_cn

_DATA_DIR = _ROOT / "data" / "intel"

_CAPTURE_DEADLINE = _dt.time(9, 25)  # 源事件钟截止，不是本机请求截止
_READY_DEADLINE = _dt.time(9, 25, 3)
_REQUEST_DEADLINE = _dt.time(9, 25, 5)  # 结算等待后的本机唤醒余量
_OUTPUT_DEADLINE = _dt.time(9, 30)
_SOURCE_WAIT_INTERVAL_S = 1.0  # 请求窗口内等待当日有效 tick 的轮询间隔
# 本机钟与交易所事件钟允许的偏差；只有超出该容差才按「未来时戳」fail-closed。
# 09:25:00 之后、但仍早于本次请求时刻的 tick 是真实的连续竞价数据，不能当未来时戳。
_FUTURE_TIMESTAMP_TOLERANCE_SEC = 5.0


class _CaptureDeadlineMissed(RuntimeError):
    """名单未及时准备或错过本机单次请求窗口。"""

    def __init__(self, at: _dt.datetime, n_syms: int) -> None:
        super().__init__(f"capture deadline missed at {at.isoformat()}")
        self.at = at
        self.n_syms = n_syms


class _InvalidSourceTime(RuntimeError):
    """行情时戳不可用: 真实未来时戳, 或请求窗口截止仍无当日可判定 tick。

    注意: 「当日、但晚于 09:25:00 竞价截止、且早于本次请求时刻」的 tick 是真实的
    连续竞价数据, **不是**未来时戳; 由 status=stale_source_time 逐标的标记,
    不能据此中止全市场采集(否则一只快票会否决全部 5000 只)。
    """

    def __init__(
        self,
        sym: str,
        timetag: Any,
        n_syms: int,
        *,
        reason: str,
        poll_at: _dt.datetime | None = None,
        source_at: _dt.datetime | None = None,
    ) -> None:
        super().__init__(f"无效竞价行情时戳({reason}): {sym} {timetag!r}")
        self.sym = sym
        self.timetag = timetag
        self.n_syms = n_syms
        self.reason = reason
        self.poll_at = poll_at
        self.source_at = source_at


def _as_cn_now(value: _dt.datetime) -> _dt.datetime:
    """将注入的时钟归一到北京时间，避免主机时区改变业务截止点。"""
    current = parse_iso_cn(value.isoformat())
    if current is None:  # pragma: no cover - datetime.isoformat() 不应不可解析
        raise ValueError(f"无效时钟值: {value!r}")
    return current


def _within_output_deadline(value: _dt.datetime, day: _dt.date) -> bool:
    current = _as_cn_now(value)
    return current.date() == day and current.time() <= _OUTPUT_DEADLINE


def _data_dir() -> Path:
    """intel 数据目录 (尊重 MT_INTEL_DATA_DIR, 与 IntelConfig.from_env 同口径)."""
    from my_trader_pkg.intel.config import (
        assert_intel_data_dir_outside_release_tree,
        default_intel_data_dir,
        is_release_tree,
    )

    raw = os.environ.get("MT_INTEL_DATA_DIR", "").strip()
    if raw:
        data_dir = Path(raw)
    else:
        # L2-06 裁决: 发行树缺 env 回落 STATE 布局, 不写安装树 (开发树仍为 _DATA_DIR)
        data_dir = default_intel_data_dir(_ROOT) if is_release_tree(_ROOT) else _DATA_DIR
    assert_intel_data_dir_outside_release_tree(data_dir, _ROOT)
    return data_dir


def _tick_get(tick: Any, key: str, default: Any = None) -> Any:
    """tick 字段双形态读取 (与 auction_snapshot_worker._tick_get 同款)."""
    if isinstance(tick, dict):
        return tick.get(key, default)
    return getattr(tick, key, default)


def _tick_source_at(epoch_ms: Any) -> _dt.datetime | None:
    """按行情纪元毫秒取交易所事件秒，避开 SDK 用本机时区格式化的 timetag。"""
    if not isinstance(epoch_ms, int) or epoch_ms <= 0:
        return None
    try:
        return _dt.datetime.fromtimestamp(epoch_ms // 1_000, tz=CN_TZ)
    except (OSError, OverflowError, ValueError):
        return None


def snapshot_market(
    xtdata: Any,
    now: _dt.datetime,
    *,
    sector: str = "沪深A股",
    now_fn: Any = None,
    capture_date: _dt.date | None = None,
    sleep_fn: Any = None,
) -> tuple[list[dict[str, Any]], int, int]:
    """提前准备名单，09:25:03 结算后在请求窗口内轮询全名单；源事件钟独立校验。

    官方 get_full_tick 支持合约列表，但未保证原子全市场或每股目标点可得。
    因此保留旧报价原始事实并显式标 unavailable，只有精确目标秒成交可作 final。
    """
    from my_trader_pkg.common.num_utils import to_finite_float
    from my_trader_pkg.common.tz_utils import now_cn

    now_fn = now_fn or now_cn
    sleep_fn = sleep_fn or time.sleep
    initial_now = _as_cn_now(now)
    capture_date = capture_date or initial_now.date()
    syms = list(dict.fromkeys(xtdata.get_stock_list_in_sector(sector)))
    ready_at = _as_cn_now(now_fn())
    if ready_at.date() != capture_date or ready_at.time() > _READY_DEADLINE:
        raise _CaptureDeadlineMissed(ready_at, len(syms))
    target = ready_at.replace(hour=9, minute=25, second=3, microsecond=0)
    while ready_at < target:
        sleep_fn((target - ready_at).total_seconds())
        ready_at = _as_cn_now(now_fn())
    request_at = _as_cn_now(now_fn())
    if request_at.date() != capture_date or request_at.time() > _REQUEST_DEADLINE:
        raise _CaptureDeadlineMissed(request_at, len(syms))
    if not syms:
        return [], 0, 0
    # 2026-10-14/15 生产实证: 09:25:03 首次请求可能拿到昨日缓存 tick, 单次请求
    # 立即判 invalid_source_time 属过早放弃。改为在请求窗口内 (≤09:25:05) 轮询
    # 等待当日 tick; 窗口截止仍无非当日数据 → invalid_source_time 留痕。
    #
    # 2026-11-24 生产实证: 09:25:03 请求时 600051.SH 已是 09:25:02 的连续竞价 tick。
    # 旧实现把「当日、但晚于 09:25:00 竞价截止」的 tick 当致命错误抛出, 首批里任何
    # 一只快票都会中止全市场 ~5000 只采集, 自 10-08 起 auction_full 无成功产物。
    # 现改为逐标的记 stale_source_time(已有 schema 状态, 消费方只认 final), 不许
    # 一只票否决整批; 但真正晚于请求时刻的未来时戳(超出本机钟容差)仍 fail-closed。
    ticks: Any = None
    pending: tuple[str, Any] | None = None  # 最近一轮观察到的非当日/不可解析源时间
    while True:
        poll_at = _as_cn_now(now_fn())
        if poll_at.date() != capture_date or poll_at.time() > _REQUEST_DEADLINE:
            if pending is not None:
                raise _InvalidSourceTime(
                    pending[0],
                    pending[1],
                    len(syms),
                    reason="source_time_missing_or_other_day",
                    poll_at=poll_at,
                )
            return [], 1, len(syms)
        try:
            ticks = xtdata.get_full_tick(syms)
        except Exception:
            logger.warning("全名单 get_full_tick 失败 (%d 只)", len(syms), exc_info=True)
            ticks = None
        if isinstance(ticks, dict):
            pending = None
            for sym in syms:
                tk = ticks.get(sym)
                if not isinstance(tk, dict):
                    continue
                epoch_ms = tk.get("time")
                source_at = _tick_source_at(epoch_ms)
                if source_at is not None and source_at > poll_at + _dt.timedelta(
                    seconds=_FUTURE_TIMESTAMP_TOLERANCE_SEC
                ):
                    # 超出本机钟容差的「未来时戳」= 可疑数据/时钟异常, 整批 fail-closed。
                    raise _InvalidSourceTime(
                        sym,
                        epoch_ms,
                        len(syms),
                        reason="source_in_future",
                        poll_at=poll_at,
                        source_at=source_at,
                    )
                if pending is None and (source_at is None or source_at.date() != capture_date):
                    pending = (sym, epoch_ms)
            if pending is None:
                break
        sleep_fn(_SOURCE_WAIT_INTERVAL_S)
    rows: list[dict[str, Any]] = []
    for sym in syms:
        tk = ticks.get(sym)
        if not isinstance(tk, dict):
            rows.append(
                {
                    "ts": poll_at.isoformat(),
                    "code": sym.split(".")[0],
                    "sym": sym,
                    "auction_status": "missing_tick",
                    "tick_timetag": None,
                    "last_price": None,
                }
            )
            continue
        source_at = _tick_source_at(tk.get("time"))
        assert source_at is not None  # noqa: S101 - 等待循环保证存在的 tick 均当日有效
        price = to_finite_float(_tick_get(tk, "lastPrice"))
        volume = to_finite_float(_tick_get(tk, "volume"))
        amount = to_finite_float(_tick_get(tk, "amount"))
        status = "stale_source_time"
        if source_at.time() == _CAPTURE_DEADLINE:
            status = (
                "final"
                if price is not None
                and price > 0
                and volume is not None
                and volume > 0
                and amount is not None
                and amount > 0
                else "no_auction_trade"
            )
        bid = tk.get("bidPrice") or [None] * 5
        ask = tk.get("askPrice") or [None] * 5
        bid_vol = tk.get("bidVol") or [None] * 5
        ask_vol = tk.get("askVol") or [None] * 5
        rows.append(
            {
                "ts": poll_at.isoformat(),
                "code": sym.split(".")[0],
                "sym": sym,
                "auction_status": status,
                "tick_timetag": source_at.isoformat(),
                "last_price": _tick_get(tk, "lastPrice"),
                "last_close": _tick_get(tk, "lastClose"),
                "open": _tick_get(tk, "open"),
                "high": _tick_get(tk, "high"),
                "low": _tick_get(tk, "low"),
                "volume": _tick_get(tk, "volume"),
                "pvolume": _tick_get(tk, "pvolume"),
                "amount": _tick_get(tk, "amount"),
                "stock_status": _tick_get(tk, "stockStatus"),
                "bid1_price": bid[0],
                "ask1_price": ask[0],
                "bid1_vol": bid_vol[0],
                "ask1_vol": ask_vol[0],
            }
        )
    return rows, 0, len(syms)


def _write_skip_heartbeat(d: _dt.date, reason: str) -> None:
    """非交易日跳过心跳 (2026-10-06 普查 #4 形态 A).

    载荷与正常路径同键 + ``skipped`` 判据词 (与 ``run_batch`` 入口闸同词) —— 假日
    「跑过并判定不适用」必须与「当天根本没跑」可分 (否则 watchdog「当日未运行」误报,
    而 auction_full 正登记在 intel_batch_watchdog._BATCHES)。
    """
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields

    write_heartbeat(
        "auction_full",
        data_dir=_data_dir(),
        date=d,
        rows=0,
        codes_n=0,
        failed_chunks=0,
        ok=True,
        note="non_trading_day",
        skipped="non_trading_day",
        trading_day=False,
        reason=reason,
        **batch_key_fields("auction_full", _data_dir(), today=d),
    )


def _write_failure_heartbeat(
    d: _dt.date,
    *,
    note: str,
    capture_at: _dt.datetime | None = None,
    source_sym: str | None = None,
    source_timetag: Any = None,
    source_at: _dt.datetime | None = None,
    reason: str | None = None,
    rows: int = 0,
    codes_n: int = 0,
    failed_chunks: int = 0,
    final_rows: int = 0,
) -> None:
    """为截止点或源时间校验失败写终态心跳，避免误判为未运行。

    capture_at 必须是本次实际请求/轮询时刻，不是 09:24 进程启动时刻；
    reason/source_at 分离记录判据，便于区分「未来时戳」与「竞价截止后
    的正常连续竞价 tick」，不再让 57s 的启动-请求差冒充源时间异常。
    """

    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields

    write_heartbeat(
        "auction_full",
        data_dir=_data_dir(),
        date=d,
        rows=rows,
        codes_n=codes_n,
        failed_chunks=failed_chunks,
        final_rows=final_rows,
        ok=False,
        note=note,
        reason=reason,
        capture_deadline="09:25:00",
        output_deadline="09:30:00",
        capture_at=capture_at.isoformat() if capture_at is not None else None,
        source_sym=source_sym,
        source_timetag=repr(source_timetag) if source_timetag is not None else None,
        source_at=source_at.isoformat() if source_at is not None else None,
        **batch_key_fields("auction_full", _data_dir(), today=d),
    )


def run_snapshot(
    d: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
    sector: str = "沪深A股",
    sleep_fn: Any = None,
) -> dict[str, Any]:
    """单次快照落盘 + 心跳; 返回 {ok, exit_code, rows, failed_chunks, n_syms, note}."""
    # 交易日闸 (2026-10-06 普查 #4 形态 A): auction_full/ 是 R2 LLM 重算的**逐日积累
    # 输入底座** (retention.py 明示禁删, 且「本地无历史存量、缺一天晚一天」) ⇒ 假日写入
    # 即永久污染, 只能事前停写。权威 = trading_day_gate.intraday_skip_reason
    # (单源 trading_session.is_trading_day)。生产只读实证: auction_full/20261001|1002|
    # 1005|1006 与 20260906 (周日) 五枚 Parquet 的 tick_timetag 全为 20260930/0904
    # —— 「假日日期 + 陈旧行情」。闸在 xtquant 之前: 非交易日不取数、不落盘, 只落
    # skip 心跳 (可见留痕)。
    reason = intraday_skip_reason(d)
    if reason:
        _write_skip_heartbeat(d, reason)
        logger.warning("非交易日, 全市场竞价快照不采集不落盘: %s", reason)
        return {
            "ok": True,
            "exit_code": 0,
            "rows": 0,
            "failed_chunks": 0,
            "n_syms": 0,
            "note": "non_trading_day",
        }
    from my_trader_pkg.common.tz_utils import now_cn

    now_fn = now_fn or now_cn
    now = _as_cn_now(now_fn())
    if now.time() > _READY_DEADLINE:
        logger.error("已错过全市场竞价准备截止点 09:25:03: %s", now)
        _write_failure_heartbeat(
            d, note="capture_deadline_missed", capture_at=now, reason="ready_deadline_missed"
        )
        return {
            "ok": False,
            "exit_code": 2,
            "rows": 0,
            "failed_chunks": 0,
            "n_syms": 0,
            "note": "capture_deadline_missed",
        }
    if xtdata is None:
        from xtquant import xtdata as _xt

        xt = _xt
    else:
        xt = xtdata
    try:
        rows, failed, n_syms = snapshot_market(
            xt, now, sector=sector, now_fn=now_fn, capture_date=d, sleep_fn=sleep_fn
        )
    except _CaptureDeadlineMissed as exc:
        logger.error("全市场竞价准备或请求窗口已错过: %s", exc.at)
        _write_failure_heartbeat(
            d,
            note="capture_deadline_missed",
            capture_at=exc.at,
            reason="capture_window_missed",
            codes_n=exc.n_syms,
        )
        return {
            "ok": False,
            "exit_code": 2,
            "rows": 0,
            "failed_chunks": 0,
            "n_syms": exc.n_syms,
            "note": "capture_deadline_missed",
        }
    except _InvalidSourceTime as exc:
        logger.error("竞价行情源时间校验失败: %s", exc)
        _write_failure_heartbeat(
            d,
            note="invalid_source_time",
            capture_at=exc.poll_at or now,
            source_sym=exc.sym,
            source_timetag=exc.timetag,
            source_at=exc.source_at,
            reason=exc.reason,
            codes_n=exc.n_syms,
        )
        return {
            "ok": False,
            "exit_code": 2,
            "rows": 0,
            "failed_chunks": 0,
            "n_syms": exc.n_syms,
            "note": "invalid_source_time",
        }
    if not _within_output_deadline(now_fn(), d):
        logger.error("全市场竞价快照取数已越过落盘截止点 09:30:00")
        _write_failure_heartbeat(
            d,
            note="output_deadline_missed",
            capture_at=now,
            reason="output_deadline_missed",
            rows=len(rows),
            codes_n=n_syms,
            failed_chunks=failed,
        )
        return {
            "ok": False,
            "exit_code": 2,
            "rows": len(rows),
            "failed_chunks": failed,
            "n_syms": n_syms,
            "note": "output_deadline_missed",
        }
    if failed or not any(row["auction_status"] == "final" for row in rows):
        _write_failure_heartbeat(
            d,
            note="no_final_data",
            capture_at=now,
            reason="no_auction_final_row",
            rows=len(rows),
            codes_n=n_syms,
            failed_chunks=failed,
        )
        return {
            "ok": False,
            "exit_code": 2,
            "rows": len(rows),
            "failed_chunks": failed,
            "n_syms": n_syms,
            "note": "no_final_data",
        }
    if rows:
        import pandas as pd

        out_dir = _data_dir() / "auction_full"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{d.strftime('%Y%m%d')}.parquet"
        # 单次快照语义: 同日重跑 = 人工补跑取最新, 整文件覆盖即可 (与 auction
        # worker 的 3 秒循环合并写不同, 无需锁); 原子落盘 tmp + os.replace.
        tmp_path = out_dir / f"{d.strftime('%Y%m%d')}.parquet.tmp.{os.getpid()}"
        try:
            pd.DataFrame(rows).to_parquet(tmp_path, index=False)
            if not _within_output_deadline(now_fn(), d):
                tmp_path.unlink(missing_ok=True)
                logger.error("全市场竞价快照序列化已越过落盘截止点 09:30:00")
                _write_failure_heartbeat(
                    d,
                    note="output_deadline_missed",
                    capture_at=now,
                    reason="output_deadline_missed",
                    rows=len(rows),
                    codes_n=n_syms,
                    failed_chunks=failed,
                )
                return {
                    "ok": False,
                    "exit_code": 2,
                    "rows": len(rows),
                    "failed_chunks": failed,
                    "n_syms": n_syms,
                    "note": "output_deadline_missed",
                }
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        os.replace(tmp_path, out_path)
        logger.info("全市场竞价快照落盘: %s (%d 行 / %d 只)", out_path.name, len(rows), n_syms)
    final_rows = sum(row["auction_status"] == "final" for row in rows)
    unavailable_rows = len(rows) - final_rows
    note = "partial_unavailable" if unavailable_rows else "ok"
    from my_trader_pkg.intel.heartbeat import heartbeat_dir
    from my_trader_pkg.intel.source_registry import batch_key_fields

    hb_dir = heartbeat_dir(_data_dir())
    hb_dir.mkdir(parents=True, exist_ok=True)
    (hb_dir / "auction_full.json").write_text(
        json.dumps(
            {
                "ts": _project_now_cn().isoformat(),
                "date": d.isoformat(),
                "rows": len(rows),
                "codes_n": n_syms,
                "failed_chunks": failed,
                "note": note,
                "capture_deadline": "09:25:00",
                "output_deadline": "09:30:00",
                "capture_at": rows[0]["ts"],
                "final_rows": final_rows,
                "unavailable_rows": unavailable_rows,
                "ok": True,
                **batch_key_fields("auction_full", _data_dir(), today=d),
            },
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )
    return {
        "ok": True,
        "exit_code": 1 if failed else 0,
        "rows": len(rows),
        "failed_chunks": failed,
        "n_syms": n_syms,
        "note": note,
    }


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--sector", default="沪深A股", help="板块 (默认沪深A股)")
    args = parser.parse_args(argv)
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(levelname)s %(name)s %(message)s", datefmt=None
    )
    d = _dt.datetime.strptime(args.date, "%Y%m%d").date() if args.date else _project_now_cn().date()
    try:
        result = run_snapshot(d, sector=args.sector)
    except Exception:
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
        # (auction_snapshot_worker 同款 2026-08-20 首跑事故教训)
        log_dir = runtime_log_dir(root=_ROOT)
        log_dir.mkdir(parents=True, exist_ok=True)
        with (log_dir / "fullmarket_auction_error.log").open("a", encoding="utf-8") as f:
            f.write(f"--- {_project_now_cn().isoformat()} ---\n")
            f.write(traceback.format_exc())
        return 2
    logger.info(
        "全市场竞价快照: rows=%s codes_n=%s failed_chunks=%s note=%s",
        result["rows"],
        result["n_syms"],
        result["failed_chunks"],
        result["note"],
    )
    return result["exit_code"]


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["run_snapshot", "snapshot_market"]
