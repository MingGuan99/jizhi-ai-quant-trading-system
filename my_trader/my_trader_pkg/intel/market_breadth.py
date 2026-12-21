"""全市场广度事实沉淀 (MSAS 行业层数据面, SPEC docs/市场状态自适应系统_SPEC_20260910.md §6.3)。

缺口出处: M2 行业层登记「行业量能比 / 行业内 20 日新高新低差未接线 —— 需全市场
逐票 1d, 应由 ms/st 泳道批 (16:25/16:30 已有全市场通道) 顺带落盘; 禁 MSAS 自读
5200 码, 且 250 日回放不容许」。本模块 = 该缺口的落盘侧。

分工 (权威源唯一, 禁同语义双实现):
- **生产**: st 泳道批 (16:30) 已装载全市场 1d (``board_series_common.BoardRow``
  逐票时间升序), 顺带调用 ``capture_daily_breadth`` 落盘 —— 零新增采集;
- **消费**: MSAS 行业层只读 ``store.read_market_breadth`` 切片 (中枢不读行情);
- **判据**: 新高/新低复用 ``thermometer.new_high_low_flags`` (C2 单一权威),
  本模块不另立口径; 量能基线 = 同窗 (前 20 根 bar) 成交额算术均值。

口径 (与 C2 同窗, 显式命名, 防与既有「量比」混用):
- 窗口 = 该票自身时间升序末 21 根 bar (当日 + 前 20 根), 停牌缺口不补
  (与 ``count_new_high_low`` 的 ``hist[-21:-1]`` 逐字节同窗);
- ``is_new_high_20`` / ``is_new_low_20``: 当日收盘 ≥ 前 20 根收盘 max / ≤ min;
- ``amount_base_20``: 前 20 根 bar 成交额均值 (行业量能比 = Σ当日额 ÷ Σ基线额)。

**与既有「量比」的区别** (禁混用): ``ms/factors.volume_ratio`` = 今量 ÷ 前 **5** 日
均量 (个股因子), ``thermo_intraday.volume_ratio`` = 今累计额 ÷ **昨日同刻**累计额
(盘中 I5); 本处 = 前 **20** 根 bar 均额, 服务 M2 行业日频温度 (与 20 日新高新低同窗)。

诚实边界 (缺口落盘, 不记 0 冒充):
- 窗口不全 (次新/长期停牌, <21 根 bar) → 三个派生列 NULL, 只落 ``bars_n`` 留痕;
- 行情未覆盖业务日 (``feed_day`` ≠ 业务日) / 装载器未供明细 / 写库异常 →
  **不落盘不撤回** (旧行保留, ``pool_write_retract_guard.md`` 纪律), 返回状态留痕;
- 本表自 2026-09-12 接线起逐日积累: 更早历史日无行 → 消费侧记 None (空数据 ≠
  无新高); 250 日回放深度 = 表内积累起点起算 (§9.8 逐面登记纪律)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.intel.thermometer import NEW_HIGH_WINDOW, new_high_low_flags

logger = logging.getLogger("intel.market_breadth")

# 派生列窗口 = C2 单一权威常量 (改此处 = 改新高口径, 须走标定四步审批)
WINDOW = NEW_HIGH_WINDOW


def build_breadth_rows(
    rows_by_code: dict[str, list[Any]],
    feed_day: _dt.date,
) -> list[dict[str, Any]]:
    """逐票 ``feed_day`` 广度事实 (纯函数, 无 IO)。

    只产**末根 == feed_day** 的票: 末根更早 = 该票当日无 bar (停牌/未交付),
    不产行 (缺行 ≠ 无新高, 消费侧禁记 0)。派生列在窗口不全时置 None。

    返回 ``[{code, close, amount, amount_base_20, is_new_high_20, is_new_low_20,
    bars_n}]`` (按 code 升序, 确定性)。
    """
    out: list[dict[str, Any]] = []
    wanted = feed_day.isoformat()
    for code in sorted(rows_by_code):
        rows = rows_by_code[code] or []
        if not rows:
            continue
        last = rows[-1]
        if str(getattr(last, "biz_date", "")) != wanted:
            continue
        complete = len(rows) >= WINDOW + 1
        is_high = is_low = False
        base: float | None = None
        if complete:
            closes = [float(r.close) for r in rows[-(WINDOW + 1) :]]
            is_high, is_low = new_high_low_flags(closes)
            refs = [r.amount for r in rows[-(WINDOW + 1) : -1]]
            vals = [
                float(a)
                for a in refs
                if a is not None and math.isfinite(float(a)) and float(a) >= 0.0
            ]
            if len(vals) == WINDOW:
                base = round(sum(vals) / WINDOW, 4)
        raw_amount = getattr(last, "amount", None)
        amount = float(raw_amount) if raw_amount is not None else None
        out.append(
            {
                "code": str(code),
                "close": float(last.close),
                "amount": amount,
                "amount_base_20": base,
                "is_new_high_20": int(is_high) if complete else None,
                "is_new_low_20": int(is_low) if complete else None,
                "bars_n": len(rows),
            }
        )
    return out


def capture_daily_breadth(
    store: Any,
    rows_by_code: Any,
    biz_date: _dt.date,
    feed_day: str,
) -> dict[str, Any]:
    """st 泳道批入口: 顺带落盘当日广度事实 (尽力而为, 失败不炸本批)。

    闸序 (`pool_write_retract_guard.md` §3):
    ① ``feed_day`` (数据源实际报告日, 众数口径) ≠ 业务日 → ``skipped_stale``,
       **不落盘不撤回** —— 陈旧行情盖当日戳 = 伪造事实;
    ② 装载器未供明细 (fake/降级) 或明细为空 → ``skipped_no_rows`` (同上不撤回);
    ③ 写库异常 → ``error`` (留痕, 不抛出: 广度是注记面, 不得炸 st_scan)。

    成功 → ``{"status": "ok", "date", "n", "n_base", "n_flag"}`` (判据值全部
    落进 stats, 复盘子可查「按什么值放行」)。
    """
    try:
        feed = _dt.date.fromisoformat(feed_day) if feed_day else None
    except ValueError:
        logger.debug("feed_day 非法 %r, 广度落盘跳过", feed_day)
        feed = None
    if feed is None or feed != biz_date:
        return {
            "status": "skipped_stale",
            "date": biz_date.isoformat(),
            "feed_day": feed_day or "",
            "n": 0,
            "note": f"行情未覆盖业务日 (有效数据日 {feed_day or '无'}), 广度不落盘不撤回",
        }
    if not isinstance(rows_by_code, dict) or not rows_by_code:
        return {
            "status": "skipped_no_rows",
            "date": biz_date.isoformat(),
            "n": 0,
            "note": "装载器未供逐票明细 (无全市场通道), 广度不落盘不撤回",
        }
    rows = build_breadth_rows(rows_by_code, feed)
    if not rows:
        return {
            "status": "skipped_no_rows",
            "date": biz_date.isoformat(),
            "n": 0,
            "note": "明细中无末根 == 业务日的票, 广度不落盘不撤回",
        }
    try:
        store.market_breadth_replace(biz_date, rows=rows)
    except Exception as e:  # 广度注记面: 写库异常不得炸 st_scan 主链
        logger.warning("广度事实写库失败 (不撤回旧行): %r", e)
        return {
            "status": "error",
            "date": biz_date.isoformat(),
            "n": len(rows),
            "note": f"广度事实写库失败: {e!r}",
        }
    return {
        "status": "ok",
        "date": biz_date.isoformat(),
        "n": len(rows),
        "n_base": sum(1 for r in rows if r["amount_base_20"] is not None),
        "n_flag": sum(1 for r in rows if r["is_new_high_20"] is not None),
    }


__all__ = [
    "WINDOW",
    "build_breadth_rows",
    "capture_daily_breadth",
]
