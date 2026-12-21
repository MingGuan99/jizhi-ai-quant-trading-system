"""D2 盘中确认层 (骨架) —— 策略库 SPEC §6.2-2, S3.

把 ebb 的 R5 语义 (2026-08-21: EBB 链不再独立新开仓, 只对已 fire 标的做
确认/加仓判定) 从 ebb 私有逻辑升格为公共信号层: 消费 D1.5/D1 fire-set +
盘中实时价, 09:31-10:00 窗口产出 ``signals/d2_YYYYMMDD.json``, 每标的
三态 ``confirm | wait | reject``。

骨架口径 (初版, 须 20+ 交易日重标 —— 与 d15 阈值同纪律):
- confirm: 涨幅仍 >= pct_min (动能延续), 或已封板 (price 贴涨停价, 更强);
- wait:    0 < 涨幅 < pct_min (动能不足, 窗口内可重试/再评估);
- reject:  涨幅 <= 0 (反转); 部分行情缺失时，缺报价标的按 wait (no_quote)。

消费: ebb quick_filter fire-set 优先读 D2 confirm 态 (无 D2 文件时回落
d15/d1 fire-set, R5 原语义不变)。本层 signal_only, 不产生任何订单;
涨幅/涨停价口径复用 ``momentum_entry`` 权威实现。

调度 (2026-08-26 接线): 挂 ``mynautilustrader_ebb_pipeline`` (工作日 09:35)
的 rank_scan 之后、quick_filter 之前 —— 链式顺序保证 D2 先于 ebb 消费落盘,
无时钟竞态; D2 失败只记日志不阻断 pipeline (ebb 回落 R5 原语义)。
心跳 ``data/intel/heartbeat/d2.json`` (三件套纪律; watchdog 覆盖同 ebb v1
暂不扩): 2026-09-13 起入口即写 attempted 痕迹、落盘成功以最终计数覆盖 ——
调度层静默失败 (cmd 2>> 被锁跳过 / pythonw 启动秒死) 与窗口外运行从此可辨
(零落盘根因审计, 状态对修案见 register_ebb_tasks.py D2-START/EXIT 行)。

schema 扩展预留: D2 三态即「盘中状态信号」的最小形态 (裁决 §10.4-2) ——
将来出场侧市场事实 (炸板/涨幅回落) 按 ``signals_schema`` 同一契约扩展,
不另起炉灶。
"""

from __future__ import annotations

import datetime as _dt
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.common import tz_utils
from my_trader_pkg.common.quote_utils import is_valid_price, safe_float
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn
from my_trader_pkg.common.unknown import is_unknown

logger = logging.getLogger("intel.d2_confirm")

_D2_WINDOW_START = _dt.time(9, 31)
_D2_WINDOW_END = _dt.time(10, 0)
_D2_LIVE_DATE_MISMATCH = "live_date_mismatch"
_TICK_BATCH = 500
D2_RETRYABLE_EXIT = 3


@dataclass(frozen=True)
class D2Verdict:
    """单标的盘中确认判定结果。"""

    state: str  # confirm | wait | reject
    reason: str  # momentum_held | limit_sealed_strong | below_pct_min | reversal | no_quote
    pct: float | None  # 现价涨幅 % (无行情 None)
    price: float | None
    prev_close: float | None


def confirm_code(
    *, price: float, prev_close: float, pct_min: float, code: str, name: str = ""
) -> D2Verdict:
    """三态机械判定 (纯函数, 测试友好)。

    封板判定与 ``momentum_entry`` 涨停价口径同源; 价格有效性由调用方前置。
    """
    from my_trader_pkg.intel.momentum_entry import limit_pct_for, limit_price

    pct = (price / prev_close - 1.0) * 100.0
    limit = limit_price(prev_close, limit_pct_for(code, name))
    if price >= limit - 0.005:
        return D2Verdict("confirm", "limit_sealed_strong", pct, price, prev_close)
    if pct >= pct_min:
        return D2Verdict("confirm", "momentum_held", pct, price, prev_close)
    if pct > 0:
        return D2Verdict("wait", "below_pct_min", pct, price, prev_close)
    return D2Verdict("reject", "reversal", pct, price, prev_close)


def _fire_set(
    cfg_data_dir: Path, today: _dt.date
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """返回当日 d15 ∪ d1 的已 fire 标的和各文件的读取状态。

    d1 信号是 6 位裸码、d15 是全后缀码 ("600000.SH") —— 统一归一裸码,
    与消费侧 (ebb quick_filter / signals_schema.load_signal_codes 的
    ``split(".")[0]``) 同口径, 消除混键 (B6 审计 2026-08-28: 裸码直查
    tick 恒 no_quote 的命名空间事故)。
    """
    from my_trader_pkg.intel.signals_schema import load_signals_with_status, signal_path

    out: dict[str, dict[str, Any]] = {}
    input_status: dict[str, str] = {}
    expected_date = today.isoformat()
    for kind in ("d15", "d1"):
        doc = load_signals_with_status(signal_path(cfg_data_dir, kind, today))
        if doc is None:
            input_status[kind] = "missing"
            continue
        if is_unknown(doc):
            input_status[kind] = "invalid"
            continue
        if doc.date != expected_date:
            logger.warning("D2 %s 信封日期 %s 与业务日 %s 不符", kind, doc.date, expected_date)
            input_status[kind] = "invalid"
            continue
        input_status[kind] = "available"
        for s in doc.signals:
            plain = s.code.split(".", 1)[0].strip()
            if not plain:
                input_status[kind] = "invalid"
                break
            out.setdefault(plain, {"code": plain, "pct": s.pct, "source": kind})
    return out, input_status


def run_d2_confirm(
    cfg: Any,
    today: _dt.date | None = None,
    xtdata: Any = None,
    *,
    now_fn: Any = None,
) -> dict[str, Any]:
    """D2 骨架运行入口: fire-set + 当前 tick → d2_YYYYMMDD.json (signal_only)。

    窗口纪律: 实时确认的请求日及每只报价的交易所事件日须与北京时间业务日一致。
    09:31-10:00 之外和非交易日不落盘；测试可传 ``now_fn`` 固定时点。
    无 fire 候选 → 诚实空文件 (signals=[]), 消费侧 (ebb) 对空 signals 的 D2 文件
    回落 fire-set, 不误杀当日链路。输入无效或行情全部不可用时，只写可重试心跳。

    BC-02 (股票池全链路审计 2026-11-24): 默认时钟原为宿主本地裸 ``datetime.now``,
    宿主时区美东时北京 09:35 被判窗口外、结果恒不落盘。现默认 ``tz_utils.now_cn``
    (唯一北京时钟), 注入值经 ``as_cn`` 归一 (naive 按北京解释、aware 投影到北京),
    窗口一律按北京墙钟判定。
    """
    # 调用时经模块属性取钟 (不在导入期绑定函数对象), patch tz_utils.now_cn 生效。
    now = as_cn((now_fn or tz_utils.now_cn)())
    today = business_day(today, now=now)
    if today != now.date():
        logger.warning("D2 实时请求日 %s 与北京时间业务日 %s 不符", today, now.date())
        return {"date": today.isoformat(), "signals": [], "note": _D2_LIVE_DATE_MISMATCH}
    # 启动即写 attempted 心跳 (2026-09-13 零落盘根因审计): 窗口外/未落盘/进程
    # 存活皆留痕迹 —— 原「落盘成功才写」使调度层静默失败 (cmd 2>> 被锁跳过/
    # pythonw 启动秒死) 与窗口外运行在心跳上不可辨; _persist 落盘后用最终计数覆盖。
    from my_trader_pkg.intel.heartbeat import write_heartbeat

    write_heartbeat(
        "d2",
        data_dir=cfg.data_dir,
        date=today,
        signals=0,
        counts={},
        note=f"attempted {now:%H:%M}",
    )

    # 日历闸 (BC-02): 北京时钟修正后周六 09:35 也会落进窗口 —— 非交易日不存在
    # 当日 fire-set 截面, 不落盘 (生产曾出现周六 d2_20261114.json)。权威同
    # auction_rank 的 intraday_skip_reason (trading_session.is_trading_day)。
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    td_reason = intraday_skip_reason(today)
    if td_reason:
        logger.info("D2 跳过: %s", td_reason)
        return {"date": today.isoformat(), "signals": [], "note": "non_trading_day"}

    if not (_D2_WINDOW_START <= now.time() <= _D2_WINDOW_END):
        note = f"outside_window ({now:%H:%M} ∉ [09:31,10:00]), 不落盘"
        logger.info("D2 跳过: %s", note)
        return {"date": today.isoformat(), "signals": [], "note": note}

    fired, input_status = _fire_set(cfg.data_dir, today)
    out: dict[str, Any] = {
        "date": today.isoformat(),
        "mode": "live",
        "window": "09:31-10:00",
        "signals": [],
        "input_status": input_status,
        "retryable": False,
    }
    if "invalid" in input_status.values():
        out.update(note="signal_input_invalid", retryable=True)
        return _persist(cfg, today, out, publish=False)
    if "available" not in input_status.values():
        out.update(note="signal_input_missing", retryable=True)
        return _persist(cfg, today, out, publish=False)
    if not fired:
        out["note"] = "no_fire_candidates"
        return _persist(cfg, today, out)

    if xtdata is None:
        try:
            from xtquant import xtdata as _xt
        except ImportError:
            logger.warning("D2 行情 SDK 不可用", exc_info=True)
        else:
            xtdata = _xt

    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    prices: dict[str, tuple[float, float]] = {}
    day_key = today.strftime("%Y%m%d")
    # tick 查询须用 xt 全码 ("600000.SH"); fire-set 已归一裸码, 查前转换并
    # 建 全码→裸码 反查表, tick 返回键 (全码) 映射回裸码 (B6 审计 2026-08-28)。
    xt_to_plain: dict[str, str] = {}
    query: list[str] = []
    for plain in sorted(fired):
        full = route_plain_to_xt_symbol(plain)
        if full:
            xt_to_plain[full] = plain
            query.append(full)
    for i in range(0, len(query) if xtdata is not None else 0, _TICK_BATCH):
        try:
            ticks = xtdata.get_full_tick(query[i : i + _TICK_BATCH])
        except Exception:
            logger.warning("get_full_tick 批量失败 (本批按 no_quote)", exc_info=True)
            continue
        if not isinstance(ticks, dict):
            logger.warning("D2 行情批量返回无效 (类型 %s)", type(ticks).__name__)
            continue
        for sym, tk in ticks.items():
            hit = xt_to_plain.get(str(sym))
            if hit is None:
                continue
            if not isinstance(tk, dict):
                continue
            # SDK 的 time 是 UTC 毫秒，timetag 文本可能按宿主时区生成。
            stamp_ms = safe_float(tk.get("time"))
            if stamp_ms <= 0 or not stamp_ms.is_integer():
                logger.debug("D2 tick 缺少有效 UTC 毫秒，按无行情处理: %s", sym)
                continue
            try:
                quote_day = time.strftime("%Y%m%d", tz_utils.cn_localtime(stamp_ms / 1000.0))
            except (OSError, OverflowError, ValueError):
                logger.debug("D2 tick 日期无法解析，按无行情处理: %s", sym, exc_info=True)
                continue
            if quote_day != day_key:
                logger.debug("D2 tick 交易所日期 %s 与业务日 %s 不符: %s", quote_day, day_key, sym)
                continue
            plain = hit
            last: Any = tk.get("lastPrice")
            previous_close: Any = tk.get("lastClose")
            if not (is_valid_price(last) and is_valid_price(previous_close)):
                logger.debug("D2 tick 价格无效，按无行情处理: %s", sym)
                continue
            prices[plain] = (float(last), float(previous_close))

    pct_min = getattr(cfg, "d15_pct_min", 5.0)
    signals: list[dict[str, Any]] = []
    counts = {"confirm": 0, "wait": 0, "reject": 0, "no_quote": 0}
    if not prices:
        counts["no_quote"] = len(fired)
        out.update(counts=counts, note="quote_input_unavailable", retryable=True)
        return _persist(cfg, today, out, publish=False)
    for sym in sorted(fired):
        q = prices.get(sym)
        if q is None:
            counts["no_quote"] += 1
            signals.append(
                {
                    "code": sym,
                    "state": "wait",
                    "reason": "no_quote",
                    "from_signal": fired[sym]["source"],
                    "pct": fired[sym]["pct"],
                }
            )
            continue
        v = confirm_code(price=q[0], prev_close=q[1], pct_min=pct_min, code=sym)
        counts[v.state] += 1
        signals.append(
            {
                "code": sym,
                "state": v.state,
                "reason": v.reason,
                "pct": round(v.pct or 0.0, 2),
                "price": v.price,
                "prev_close": v.prev_close,
                "from_signal": fired[sym]["source"],
                "fire_time": f"D2 确认 {now:%H:%M} (signal_only)",
            }
        )

    partial_quotes = counts["no_quote"] > 0
    out.update(
        signals=signals,
        counts=counts,
        note="partial_quotes" if partial_quotes else "",
        retryable=partial_quotes,
    )
    return _persist(cfg, today, out)


def _persist(
    cfg: Any, today: _dt.date, out: dict[str, Any], *, publish: bool = True
) -> dict[str, Any]:
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.signals_schema import save_signals, signal_path

    if publish:
        save_signals(signal_path(cfg.data_dir, "d2", today), out)
    # 写入终态心跳，证据不足时保留原信号文件。
    write_heartbeat(
        "d2",
        data_dir=cfg.data_dir,
        date=today,
        signals=len(out.get("signals", [])),
        counts=out.get("counts") or {},
        note=out["note"],
        input_status=out["input_status"],
        retryable=out["retryable"],
        published=publish,
    )
    logger.info(
        "D2 结果: published=%s note=%s，%d 信号 (confirm %d / wait %d / reject %d)",
        publish,
        out["note"],
        len(out.get("signals", [])),
        (out.get("counts") or {}).get("confirm", 0),
        (out.get("counts") or {}).get("wait", 0),
        (out.get("counts") or {}).get("reject", 0),
    )
    return out


def main(argv: list[str] | None = None) -> int:
    """CLI 手动/预留调度入口: python -m my_trader_pkg.intel.d2_confirm [--date ...]。

    2026-09-13 硬化 (零落盘根因审计): 全链路异常 fail-visible —— 任何 Python
    级异常 traceback 落 stderr 日志 (bat 2>> 通道) 并退出码 1, 不再静默 0。
    """
    import argparse

    parser = argparse.ArgumentParser(description="D2 盘中确认层 (骨架, signal_only)")
    parser.add_argument("--date", default="", help="YYYYMMDD（仅实时业务日，缺省北京时间今天）")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import ensure_basic_logging, _INTEL_BATCH_LOG_FORMAT

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    try:
        return _run(args)
    except Exception:
        logger.exception("D2 确认层运行异常 (fail-visible)")
        return 1


def _run(args: Any) -> int:
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else None
    )
    out = run_d2_confirm(cfg, today=today)
    logger.info("D2 完成: %d 信号 (%s)", len(out.get("signals", [])), out.get("note", ""))
    if out.get("note") == _D2_LIVE_DATE_MISMATCH:
        return 2
    return D2_RETRYABLE_EXIT if out.get("retryable") is True else 0


if __name__ == "__main__":
    import sys

    sys.exit(main())


__all__ = ["D2_RETRYABLE_EXIT", "D2Verdict", "confirm_code", "main", "run_d2_confirm"]
