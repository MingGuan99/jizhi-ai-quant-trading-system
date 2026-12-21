"""收盘对账批 (1D-⑨) — 池内标的当日兑现统计 + 滚动映射准确率回写.

口径 (v4 §7/v11 §9 的最小自动版):
- 对账对象 = 昨日池快照的活跃条目 (当时时点可得, v8 P2-3 纪律);
- 兑现判定 = 当日涨幅 ≥ 9.5% 近似涨停 (全市场自算涨停价留 P4);
- 滚动映射准确率 = 近 20 交易日「兑现数/核对数」, 落晨报健康度.

数据通道: xtquant pip 直连 (契约 9 只禁 adapters.*, pip 包不受限);
行情不可用 (离线/非交易日/无 MiniQMT) → 批降级跳过不炸.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any, Callable
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.reconcile")

_SNAPSHOT_DAYS = 20  # 滚动对账窗口 (自然日, ≈13-14 交易日; R2-B6: 口径更正)
_HIT_PCT = 9.5  # 涨停近似阈值


def pct_chg_from_xt(code: str, d: _dt.date) -> float | None:
    """xtquant 日线当日涨幅; 数据缺失返回 None (跳过该标的). 可注入替换."""
    try:
        from xtquant import xtdata

        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

        sym = route_plain_to_xt_symbol(code)
        if not sym:
            return None
        ds = d.strftime("%Y%m%d")
        # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
        # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
        df = xtdata.get_market_data_ex(
            [], [sym], period="1d", start_time=ds, end_time=ds, fill_data=False
        )
        frame = df.get(sym)
        if frame is None or frame.empty:
            return None
        row = frame.iloc[-1]
        close = float(row["close"])
        prev = float(row["preClose"]) if "preClose" in row.index else float(row["open"])
        # NaN/inf 守卫 (对照 momentum_entry tick 同款): NaN <= 0 为 False 会
        # 溜过 ==0 检查, 脏价直落对账库 (B6 审计 2026-08-28)
        if not (math.isfinite(close) and math.isfinite(prev)) or prev == 0:
            return None
        return round((close / prev - 1.0) * 100.0, 2)
    except Exception as e:
        logger.warning("xtquant 日线获取失败 (%s): %s", code, e)
        return None


def run_reconcile(
    cfg: Any,
    *,
    store: Any = None,
    today: _dt.date | None = None,
    pct_fn: Callable[[str, _dt.date], float | None] | None = None,
) -> dict[str, Any]:
    """收盘对账. 返回 {batch, ok, degraded, message, stats} 由 run_batch 包装."""
    from my_trader_pkg.intel.store import IntelStore

    today = business_day(today)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    fn = pct_fn or pct_chg_from_xt
    stats: dict[str, Any] = {"checked": 0, "hit": 0, "skipped": 0}
    try:
        # 上一张业务快照 (不是自然日 yesterday): 周一/节后应对周五池,
        # 否则 calendar-1 落到周日空日, 周五快照永不兑现 (SPEC §3.6).
        prev_dates = [d for d in st.snapshot_dates(limit=40) if d < today]
        if not prev_dates:
            return {
                "batch": "reconcile",
                "ok": True,
                "degraded": False,
                "message": "昨日无池快照, 对账跳过",
                "stats": stats,
            }
        prev = st.snapshot_on(prev_dates[-1])
        if not prev:
            return {
                "batch": "reconcile",
                "ok": True,
                "degraded": False,
                "message": "昨日无池快照, 对账跳过",
                "stats": stats,
            }
        for code in prev:
            pct = fn(code, today)
            if pct is None:
                stats["skipped"] += 1
                continue
            stats["checked"] += 1
            hit = pct >= _HIT_PCT
            if hit:
                stats["hit"] += 1
            st.insert_reconcile(today, code, pct, hit)
        acc = st.rolling_accuracy(today, window=_SNAPSHOT_DAYS)
        stats["rolling_accuracy"] = acc
        # R2-B6 (B6-05): 行情全不可得 (checked==0) 原返 ok+degraded=False ——
        # watchdog/告警面无感; 对账是收盘链路的一环, 全跳过须降级可见
        all_skipped = stats.get("checked", 0) == 0 and stats.get("skipped", 0) > 0
        # -1 哨兵 = 无样本 (store.rolling_accuracy 契约): 须守卫, 否则
        # f"{-1:.0%}" 报 "-100%" (对照 run_batch 晨报 / cohort 同款守卫)。
        acc_label = "无样本" if acc < 0 else f"{acc:.0%}"
        if all_skipped:
            return {
                "batch": "reconcile",
                "ok": True,
                "degraded": True,
                "message": (
                    f"对账全跳过 (行情不可得): 核 0 兑现 0, 跳过 {stats['skipped']} 条 "
                    "—— 本地 1d 未含今日 bar, 请核 QMT 终端/数据刷新"
                ),
                "stats": stats,
            }
        return {
            "batch": "reconcile",
            "ok": True,
            "degraded": False,
            "message": (
                f"对账完成: 核 {stats['checked']} 兑现 {stats['hit']} 滚动准确率 {acc_label}"
            ),
            "stats": stats,
        }
    finally:
        if own_store:
            st.close()


__all__ = ["pct_chg_from_xt", "run_reconcile"]
