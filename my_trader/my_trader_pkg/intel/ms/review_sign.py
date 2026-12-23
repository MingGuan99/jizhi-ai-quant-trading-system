"""ms 复核首签落库判定 + score 层候选筛选 (AUD-20261211 C-06 / C-12), 自 store/review 拆出守行数阈值."""

from __future__ import annotations

import datetime as _dt
import logging
from datetime import date
from typing import Any

from my_trader_pkg.intel.pool_core_commit import score_is_stale

logger = logging.getLogger(__name__)

#: 复核判词的内容指纹键 (与 ``ms.review.review_binding`` 同名; 不反向导入避环)。
BINDING_KEYS = ("hypothesis_id", "hypothesis_hash", "score_date", "score_hash")


def resolve_review_write(
    old: Any, verdict: dict[str, Any], biz_date: date, code: str
) -> dict[str, Any]:
    """有效→有效同日重写的落库判词。

    A4-05: binding 相同 → 返回 ``old`` 本身 (保留首签, 调用方据此不写库)。
    C-06: binding 不同 (同日评分/假设已重算) → 新判词替换, 旧签进 ``superseded`` 留痕;
    否则 approve 按旧 binding 恒拒 review_binding_changed, 投影与库分叉。
    ``old`` 非 dict 或为失败诊断时按首写处理 (返回 ``verdict``)。
    """
    if not isinstance(old, dict) or old.get("failed") is True:
        return verdict
    if all(old.get(k) == verdict.get(k) for k in BINDING_KEYS):
        logger.warning("ms 复核首签已存在, 保留不覆盖 (A4-05): %s %s", biz_date, code)
        return old
    logger.warning("ms 复核 binding 变化, 新判词替换旧签并留痕: %s %s", biz_date, code)
    trail = [x for x in old.get("superseded") or [] if isinstance(x, dict)]
    trail.append({k: v for k, v in old.items() if k != "superseded"})
    return {**verdict, "superseded": trail}


def latest_score_rows(
    st: Any, biz_date: date, score_min: float | None
) -> dict[str, dict[str, Any]]:
    """最近一期评分日每码取一行 (同码多引擎: 快照新者优先, 同刻非 board 优先, 同 ``ms_latest_score``).

    ``score_min`` 给定时只留总分 ≥ 门槛的行 (C-12: 防 ms_trend 全可投域低分行占满截断名额)。
    """
    best: dict[str, dict[str, Any]] = {}

    def rank(row: dict[str, Any]) -> tuple[str, bool]:
        return (str(row.get("snapshot_at") or ""), row.get("engine") != "board")

    for d in st.ms_score_dates(limit=1, before=biz_date):
        for row in st.ms_scores_rows(d):
            total = row.get("total_score")
            if score_min is not None and not (
                isinstance(total, (int, float)) and float(total) >= score_min
            ):
                continue
            code = str(row["code"])
            if code not in best or rank(row) > rank(best[code]):
                best[code] = row
    return best


def scan_admitted_codes(cfg: Any, biz_date: date, *, loader: Any = None) -> list[str]:
    """初筛池已准入代码: 深度复核候选域的最高优先来源 (初筛池 → 深度观察池).

    ``ms.scan`` 合并读面 (当日 board 初筛 + 最近有效 trend 周件) 中 ``admitted``
    的代码。读面缺失/非法/不可读时返回空, 不阻断复核, 也不把读失败当空池结论。
    2026-12-15 用户裁决: 观察池须及时在初筛池基础上更新, 初筛已准入候选不得被
    信号层或截断挤出复核候选域。
    """
    try:
        if loader is None:
            from my_trader_pkg.intel.pools_ui_registry import _load_ms_scan as loader
        rows, meta = loader(cfg, biz_date, include_historical=False)
    except Exception as exc:  # 读面异常不阻断复核主流程
        logger.warning("ms 初筛池准入读面失败 (不计入候选): %s", str(exc)[:120])
        # 统一走下方非有效读面的返回分支，避免 except 内直接折叠成确定空值（质量棘轮）。
        rows, meta = [], {"read_status": "READ_ERROR"}
    if not str(meta.get("read_status") or "").startswith("VALID_"):
        logger.debug("ms 初筛池准入读面非有效 (%s), 不计入候选", meta.get("read_status"))
        return []
    return sorted(
        {str(row["code"]) for row in rows if isinstance(row, dict) and row.get("admitted") is True}
    )


def rank_candidates(
    st: Any, codes: list[str], *, before: _dt.date, max_age_days: int | None = None
) -> list[str]:
    """按最新评分降序排列候选 (高分优先进 DSH 复核, 无评分码排尾).

    MS-N05: 给定 max_age_days 时, 评分超龄 (日历日, 上限日有效, 同 score_is_stale)
    的码不参与排序也不造零分, 由调用方标「评分过期」.

    2026-09-11 审计: 原按裸码升序截断 (60/68 开头沪市优先丢), 与「按信号
    强度取舍」意图不符.
    """

    latest = {c: st.ms_latest_score(c, before=before) for c in codes}

    def _rank(code: str) -> tuple[float, str]:
        total = (latest[code] or {}).get("total_score")
        v = total if isinstance(total, (int, float)) else 0.0
        return (-float(v), code)

    fresh = [
        c
        for c in codes
        if max_age_days is None or not score_is_stale(latest[c], before, max_age_days)
    ]
    return sorted(fresh, key=_rank)
