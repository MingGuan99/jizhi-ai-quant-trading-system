"""系列池 worker (计划任务 09:30 触发).

默认 09:31-09:35 五窗各拍一次。``MC_LAST_WINDOW`` 非空时从首窗起按
``MC_WINDOW_STEP_MINUTES`` 循环到该时点 (午休跳过), 五账户轮转。
快照 → series_<k>_YYYYMMDD.json。

守卫两段 (2026-10-06 普查 #4 形态 B 收口, 并存不替换): ① 日历闸
``trading_day_gate.intraday_skip_reason`` (权威 ``trading_session.is_trading_day``)
判**非交易日**自退 (note=non_trading_day); ② ``auction_rank.tick_fresh`` 探针
判**交易日内行情陈旧** (note=stale_tick_not_trading_day)。日历已确认是交易日而探针三次
仍是旧日 tick 时, 属行情故障: 降级 (conclusion_valid=False / dq=degraded, CLI rc=1), 心跳带
探测次数和末次 tick 来源日期; 非交易日由日历闸预期跳过, 不受影响。
启动过晚只跑剩余窗口 (skipped_late)。
用法: python -m my_trader_pkg.intel.momentum_confirm.series_worker
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.momentum_confirm._chain_attempt import ChainAttempt
from my_trader_pkg.intel.momentum_confirm.config import (
    McConfig,
    iter_series_slots,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    cn_now_naive as _cn_now_naive,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    cn_today as _cn_today,
)
from my_trader_pkg.intel.momentum_confirm.pool_chain import _load_xtdata, snapshot_series

logger = logging.getLogger("intel.momentum_confirm.series_worker")

_LATE_GRACE_SECS = 60  # 启动晚于目标时点超过此值 → 该窗口记为 skipped_late
# 上游 09:20 池链的 LLM 双 agent 最坏耗时可越过 09:30 (每家 retries+1 次 × 单次
# agent_timeout, 两家两 agent 叠加), 与 launcher._wait_advanced 同口径短轮询等待 ——
# 原实现文件不存在即收摊, 使「池晚落盘」直接等于全天零买入 (审计 2026-08-22)。
_ADVANCED_WAIT_SECS = 90.0
_ADVANCED_POLL_SECS = 5.0
_PROBE_ATTEMPTS = 3
_PROBE_SYMBOL = "000001.SZ"  # 与 ``auction_rank.tick_fresh`` 缺省探针标的同一只


def _last_tick_date(xtdata: Any) -> str | None:
    """探针标的末次 tick 的北京业务日 (诊断用)；读不到或时间不可解析返回 ``None``。"""
    try:
        tick = (xtdata.get_full_tick([_PROBE_SYMBOL]) or {}).get(_PROBE_SYMBOL)
        if not isinstance(tick, dict):
            return None
        if "time" in tick:
            stamp_ms = float(tick["time"])
            if stamp_ms <= 0:
                return None
            return _dt.datetime.fromtimestamp(stamp_ms / 1000.0, CN_TZ).date().isoformat()
        timetag = str(tick.get("timetag") or "")[:8]
        return _dt.datetime.strptime(timetag, "%Y%m%d").replace(tzinfo=CN_TZ).date().isoformat()
    except Exception as exc:
        logger.debug("末次 tick 来源日期读取失败: %r", exc)
    return None


def run_series_worker(
    mc_cfg: McConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
    sleep_fn: Any = None,
) -> dict[str, Any]:
    """逐分钟五窗口编排. 返回汇总 (含每窗口结果摘要)."""
    if xtdata is None:
        xtdata = _load_xtdata()

    from my_trader_pkg.intel.auction_rank import tick_fresh
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    now_fn = now_fn or _cn_now_naive
    sleep_fn = sleep_fn or time.sleep
    mc_cfg.ensure_dirs()
    stamp = today.strftime("%Y%m%d")

    # 日历闸 (2026-10-06 普查 #4 形态 B, 与下面的陈旧探针**并存不替换**): 本模块
    # docstring 原写「非交易日/行情陈旧自退」—— 即用 tick_fresh 探针**替代**假日判定。
    # 假日判定改由日历权威承担 (intraday_skip_reason → trading_session.is_trading_day,
    # 与 trading_day_gate 同源); 探针保留为「**交易日内**数据陈旧」检查 (其 3 次重试
    # 专治 09:30:0x 探针标的首 tick 未到, 与假日判定无关)。
    _td_reason = intraday_skip_reason(today)
    if _td_reason:
        note: dict[str, Any] = {
            "date": today.isoformat(),
            "note": "non_trading_day",
            "skipped": "non_trading_day",
            "reason": _td_reason,
            "windows": [],
        }
        _write_summary(mc_cfg, today, note)
        logger.warning("非交易日, 五窗系列池跳过 (skipped=non_trading_day): %s", _td_reason)
        return note

    # 探针重试: 09:30:0x 探针标的首 tick 未到会误判休市 (全天零买入),
    # 短重试 3 次后再下结论 (2026-08-21 审计).
    fresh = False
    for attempt in range(_PROBE_ATTEMPTS):
        if tick_fresh(xtdata, today):
            fresh = True
            break
        logger.warning(
            "探针 tick 陈旧/缺失 (attempt %d/%d), 2s 后重试", attempt + 1, _PROBE_ATTEMPTS
        )
        sleep_fn(2.0)
    if not fresh:
        # 日历闸已确认今天是交易日: 探针三次仍陈旧 = 行情故障, 不是合法跳过。
        # 沿用「高级池不可用」同形降级字段, CLI 据 conclusion_valid=False 退出 1。
        note = {
            "date": today.isoformat(),
            "note": "stale_tick_not_trading_day",
            "reason": "stale_tick_on_trading_day",
            "conclusion_valid": False,
            "dq": "degraded",
            "probe_attempts": _PROBE_ATTEMPTS,
            "last_tick_date": _last_tick_date(xtdata),
            "windows": [],
        }
        _write_summary(mc_cfg, today, note)
        logger.error("交易日行情陈旧, 探针 %d 次均非当日 tick, 记降级", _PROBE_ATTEMPTS)
        return note

    advanced_path = mc_cfg.pool_dir / f"advanced_{stamp}.json"
    chain_attempt = ChainAttempt(mc_cfg, today)
    if not advanced_path.exists():
        waited = 0.0
        while waited < _ADVANCED_WAIT_SECS and not advanced_path.exists():
            if chain_attempt.state().get("stage") in {"failed", "unreadable"}:
                break
            logger.warning(
                "高级池未落盘 (%s), 等待上游池链 %.0f/%.0fs",
                advanced_path.name,
                waited,
                _ADVANCED_WAIT_SECS,
            )
            sleep_fn(_ADVANCED_POLL_SECS)
            waited += _ADVANCED_POLL_SECS
    if not advanced_path.exists():
        _, reason = chain_attempt.read_advanced()
        logger.error("高级池不可用 (%s), 五窗口全跳过", reason)
        note = {
            "date": today.isoformat(),
            "note": "no_advanced_pool",
            "reason": reason,
            "conclusion_valid": False,
            "dq": "degraded",
            "windows": [],
        }
        _write_summary(mc_cfg, today, note)
        return note

    windows: list[dict[str, Any]] = []
    slots = list(
        iter_series_slots(
            today,
            first_window=mc_cfg.first_window,
            window_step_minutes=mc_cfg.window_step_minutes,
            last_window=mc_cfg.last_window,
        )
    )
    for target_base, k in slots:
        target = target_base + _dt.timedelta(seconds=2)
        now = now_fn()
        if now.tzinfo is not None:
            now = now.replace(tzinfo=None)
        if now > target + _dt.timedelta(seconds=_LATE_GRACE_SECS):
            windows.append(
                {
                    "series": k,
                    "skipped_late": True,
                    "skipped_late_at": now.isoformat(),
                    "note": f"启动过晚 (现 {now:%H:%M:%S})",
                }
            )
            logger.warning("系列 %d 窗口已过 (现 %s), 跳过", k, now.strftime("%H:%M:%S"))
            continue
        while now_fn() < target:
            # max(...,0) 防 now_fn 在两次调用之间越过 target 导致 sleep 负值 ValueError
            sleep_fn(max(0.0, min(0.5, (target - now_fn()).total_seconds())))
        try:
            result = snapshot_series(mc_cfg, today, k, xtdata=xtdata, now_fn=now_fn)
        except Exception as e:
            # 逐窗口异常隔离: 原实现循环内无 try, 单窗口抛异常 (如 advanced JSON
            # 半写、落盘 OSError) 会连坐其余四窗口, 且汇总与心跳都不写 —— 心跳缺失
            # 比数据缺失更难判因 (审计 2026-08-22)。
            logger.exception("系列 %d 快照失败 (已隔离, 其余窗口继续)", k)
            windows.append({"series": k, "entries_n": 0, "note": "", "error": repr(e)})
            continue
        windows.append(
            {
                "series": k,
                "entries_n": result.get("entries_n", 0),
                "note": result.get("note", ""),
                "conclusion_valid": result.get("conclusion_valid"),
                "dq": result.get("dq"),
            }
        )
        logger.info("系列 %d 快照完成: %d 只", k, result.get("entries_n", 0))
    degraded = any(
        window.get("error") or window.get("conclusion_valid") is False for window in windows
    )
    reason = ""
    skipped = [window for window in windows if window.get("skipped_late")]
    # 过窗不执行快照，须在汇总时补查一次上游资格；保留已完成窗口的有效结论。
    if not degraded and skipped:
        _, reason = chain_attempt.read_advanced()
        degraded = bool(reason)
    # 上游资格合格不等于本批已交付: 过窗是下游的错过事实, 单独计数并决定终态
    # (MC-N02)。上游原因优先作 reason, 但过窗事实永不被它覆盖; 已成功窗口不改写。
    partial_only = False
    if skipped and not degraded:
        degraded = True
        partial_only = len(skipped) < len(windows)
        reason = "partial_windows_skipped_late" if partial_only else "all_windows_skipped_late"
    summary: dict[str, Any] = {
        "date": today.isoformat(),
        "note": "degraded" if degraded else "ok",
        "windows": windows,
        "expected_windows": len(slots),
        "skipped_late_n": len(skipped),
        "skipped_late_series": [window["series"] for window in skipped],
        "skipped_late_at": [window["skipped_late_at"] for window in skipped],
    }
    if reason:
        summary.update(reason=reason, dq="degraded")
        if not partial_only:  # 部分过窗: 已交付窗口结论仍有效, 不整批判无效
            summary["conclusion_valid"] = False
    _write_summary(mc_cfg, today, summary)
    return summary


def _write_summary(mc_cfg: McConfig, today: _dt.date, payload: dict[str, Any]) -> None:
    from my_trader_pkg.intel.momentum_confirm.pool_chain import _write_json
    from my_trader_pkg.intel.source_registry import batch_key_fields

    stamp = today.strftime("%Y%m%d")
    _write_json(mc_cfg.series_dir / f"series_summary_{stamp}.json", payload)
    mc_cfg.heartbeat_dir.mkdir(parents=True, exist_ok=True)
    _write_json(
        mc_cfg.heartbeat_dir / "mc_series.json",
        {
            "ts": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "date": today.isoformat(),
            # 保留 skipped_late / error: 原实现把 skipped_late 从心跳里剔掉, 使
            # 「窗口被跳过」在唯一的运维读数里不可见 (审计 2026-08-22)。
            "windows": [dict(w) for w in payload.get("windows", [])],
            "note": payload.get("note", ""),
            "reason": payload.get("reason", ""),
            "expected_windows": payload.get("expected_windows"),
            "skipped_late_n": payload.get("skipped_late_n"),
            "skipped_late_series": payload.get("skipped_late_series"),
            "skipped_late_at": payload.get("skipped_late_at"),
            "conclusion_valid": payload.get("conclusion_valid"),
            "dq": payload.get("dq"),
            "probe_attempts": payload.get("probe_attempts"),
            "last_tick_date": payload.get("last_tick_date"),
            **batch_key_fields("mc_series", mc_cfg.heartbeat_dir.parent, today=today),
        },
    )


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.env_utils import load_channel_env, scoped_env

    _cur = Path(__file__).resolve().parents[2]  # python/intel/momentum_confirm → python
    load_channel_env(_cur, _cur.parent)
    parser = argparse.ArgumentParser(description="动能确认系列池 worker (默认可循环到收盘)")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # PYTHONUTF8 是**进程级口径覆盖**, 权威入口 = env_utils.scoped_env
    # (.trae/rules/authority_sources.md §环境变量): 退出即还原。原
    # os.environ.setdefault 只在缺失时写入却**永不还原** —— 测试/宿主在 pytest
    # 长驻进程内直调 main() 会把 UTF-8 模式永久留在宿主 env, 而宿主解释器启动
    # 早于本行、locale 仍是 cp936 ⇒ 后续 subprocess.run(..., text=True) 由父进程
    # 按 GBK 解子进程 UTF-8 输出 ⇒ reader 线程 UnicodeDecodeError ⇒
    # result.stderr=None（2026-09-30 S16 定位: pytest-5p 分片顺序/批量态假红触发源）。
    with scoped_env("PYTHONUTF8", "1"):
        today = (
            _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            if args.date
            else _cn_today()
        )
        mc_cfg = McConfig.from_env()
        try:
            summary = run_series_worker(mc_cfg, today)
        except Exception:
            logger.exception("series_worker 失败")
            return 1
        logger.info("完成: %s (%d 窗口)", summary.get("note"), len(summary.get("windows", [])))
        return int(summary.get("note") == "degraded" or summary.get("conclusion_valid") is False)


__all__ = ["run_series_worker", "main"]


if __name__ == "__main__":
    import sys

    sys.exit(main())
