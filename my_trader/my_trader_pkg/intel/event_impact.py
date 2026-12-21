"""L4 事件研究标定与归因对账 (信息源扩容 SPEC §9.5) — event_impact 衰减库.

两条职责:
1. run_event_study: 滚动回算归因样本 (doc_attribution × documents ×
   reconcile_results 收盘涨幅) 的 (theme × event_kind) 统计参数 ——
   样本 <30 不产参 (诚实 pending); 参数只作先验权重不作硬阈值 (K9);
   口径裁决 D8: 指数超额为最终目标, 当前数据面只有绝对涨幅代理, 产出
   时 meta 诚实标注口径, 指数超额待 xtquant 1d 基准接线 (不虚假标定).
2. run_attribution_reconcile: 当日异动股 (zt_pool + 涨幅榜) vs 归因覆盖
   对账 → 命中验证 / 漏判清单 / 误报清单 → attribution_review 队列.

调度: 挂 afterclose 批尾部 (16:xx 新批 attribution_reconcile).
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from my_trader_pkg.intel.source_registry import business_day

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.event_impact")

_MIN_SAMPLES_FALLBACK = 30  # config.impact_min_samples 缺失兜底 (SPEC §9.5)


def run_event_study(st: IntelStore, cfg: IntelConfig, biz_date: date) -> dict[str, Any]:
    """回算 (theme,event_kind) impact 参数 → event_impact_stats 表.

    样本 = doc_attribution(theme) × documents(publish_date) × 当日
    reconcile_results.pct_chg; 窗口 = config.impact_window_months.
    返回 {pairs, produced, pending}.
    """
    window_start = biz_date - timedelta(days=int(cfg.impact_window_months) * 30)
    rows = st.query_rows(
        "SELECT a.theme_id, d.event_kind, a.code, d.publish_date, r.pct_chg "
        "FROM doc_attribution a "
        "JOIN documents d ON d.doc_id=a.doc_id "
        "LEFT JOIN reconcile_results r ON r.code=a.code AND r.biz_date=d.publish_date "
        "WHERE a.theme_id!='' AND a.code!='' AND d.publish_date>=? AND d.publish_date<=?",
        (window_start.isoformat(), biz_date.isoformat()),
    )
    grouped: dict[tuple[str, str], list[float]] = {}
    for r in rows:
        if r["pct_chg"] is None:
            continue
        try:
            grouped.setdefault((str(r["theme_id"]), str(r["event_kind"] or "")), []).append(
                float(r["pct_chg"])
            )
        except (TypeError, ValueError) as e:
            logger.debug("pct_chg 数值异常, 跳过样本: %r", e)
            continue
    produced = pending = 0
    min_samples = int(
        getattr(cfg, "impact_min_samples", _MIN_SAMPLES_FALLBACK) or _MIN_SAMPLES_FALLBACK
    )
    for (theme_id, event_kind), vals in grouped.items():
        n = len(vals)
        if n < min_samples:
            pending += 1
            continue
        avg = round(sum(vals) / n, 4)
        hit_rate = round(sum(1 for v in vals if v > 0) / n, 4)
        st.event_impact_upsert(
            {
                "theme_id": theme_id,
                "event_kind": event_kind,
                "n": n,
                "avg_abnormal": avg,
                "hit_rate": hit_rate,
                "half_life_d": None,  # 衰减半衰期待标定 (数据面不足, 诚实 NULL)
                "biz_date": biz_date.isoformat(),
            }
        )
        produced += 1
    return {"pairs": len(grouped), "produced": produced, "pending": pending}


def run_attribution_reconcile(st: IntelStore, cfg: IntelConfig, biz_date: date) -> dict[str, Any]:
    """当日异动股 vs 归因覆盖对账 → 复核队列 (SPEC §9.5 三类清单).

    异动面 = reconcile_results(当日) ∪ zt_pool 文档 codes;
    命中 = 当日有 doc_attribution 覆盖; 漏判/误报入 attribution_review.
    返回 {movers, covered, coverage, missed_review, false_positive_review}.
    """
    movers: dict[str, float] = {}
    for r in st.query_rows(
        "SELECT code, pct_chg FROM reconcile_results WHERE biz_date=?", (biz_date.isoformat(),)
    ):
        movers.setdefault(str(r["code"]), float(r["pct_chg"] or 0.0))
    zt_rows = st.query_rows(
        "SELECT doc_id FROM documents WHERE doc_type='zt_pool' AND publish_date=?",
        (biz_date.isoformat(),),
    )
    zt_doc_ids = [str(r["doc_id"]) for r in zt_rows]
    if zt_doc_ids:
        ph = ",".join("?" * len(zt_doc_ids))
        for r in st.query_rows(
            f"SELECT DISTINCT code FROM doc_attribution WHERE doc_id IN ({ph})",  # nosec B608 -- 占位符参数化, 非拼接注入
            tuple(zt_doc_ids),
        ):
            movers.setdefault(str(r["code"]), 9.5)
    if not movers:
        return {"movers": 0, "covered": 0, "coverage": 1.0}
    covered = 0
    missed = 0
    for code, pct in movers.items():
        rows = st.query_rows(
            "SELECT COUNT(*) c FROM doc_attribution a JOIN documents d ON d.doc_id=a.doc_id "
            "WHERE a.code=? AND d.publish_date=? AND a.attr_kind!='dict'",
            (code, biz_date.isoformat()),
        )
        if rows and int(rows[0]["c"]) > 0:
            covered += 1
        else:
            missed += 1
            if pct >= 5.0:  # 强异动未覆盖 → 漏判队列 (周聚类)
                st.attribution_review_add(
                    "", "false_negative", f"{biz_date.isoformat()} 异动 {pct}% 无归因覆盖", code
                )
    # 误报清单: 归因标的当日/次日零异动且低置信 → 周复核候选 (按
    # (code,kind) 去重, 防重复灌复核队列, P2-10)
    fp = 0
    queued: set[tuple[str, str]] = set()
    for r in st.query_rows(
        "SELECT a.code, a.confidence, a.doc_id FROM doc_attribution a "
        "JOIN documents d ON d.doc_id=a.doc_id WHERE d.publish_date=? "
        "AND a.confidence<0.7 AND a.attr_kind='llm'",
        (biz_date.isoformat(),),
    ):
        code = str(r["code"])
        if code in movers or (code, "false_positive") in queued:
            continue
        queued.add((code, "false_positive"))
        st.attribution_review_add(
            str(r["doc_id"]), "false_positive", "低置信归因无盘面异动佐证", code
        )
        fp += 1
    coverage = round(covered / len(movers), 4)
    logger.info(
        "归因对账 %s: 异动 %d 覆盖 %d (%.1f%%) 漏判队列 %d 误报候选 %d",
        biz_date.isoformat(),
        len(movers),
        covered,
        coverage * 100,
        missed,
        fp,
    )
    return {
        "movers": len(movers),
        "covered": covered,
        "coverage": coverage,
        "missed_review": missed,
        "false_positive_review": fp,
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="intel 归因对账与事件研究标定")
    parser.add_argument("--study", action="store_true", help="事件研究标定 (默认)")
    parser.add_argument("--reconcile", action="store_true", help="当日异动对账")
    parser.add_argument("--date", default="", help="业务日 YYYY-MM-DD (默认今日)")
    parser.add_argument("--data-dir", default="")
    args = parser.parse_args(argv)

    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging()
    from my_trader_pkg.env_utils import scoped_env
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

    def _body() -> int:
        cfg = IntelConfig.from_env()
        st = IntelStore(cfg.db_path)
        try:
            biz = date.fromisoformat(args.date) if args.date else business_day()
            if args.reconcile:
                r = run_attribution_reconcile(st, cfg, biz)
            else:
                r = run_event_study(st, cfg, biz)
        finally:
            st.close()
        logger.info("event_impact: %s", r)
        return 0

    if args.data_dir:
        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _body()
    return _body()


if __name__ == "__main__":
    import sys

    sys.exit(main())


__all__ = ["run_event_study", "run_attribution_reconcile"]
