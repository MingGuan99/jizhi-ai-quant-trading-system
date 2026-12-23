"""中线池 scan→watch 晋级 (SPEC 20260908 §8.1 漏斗, AUD-20261211-mt-pool-audit/MT-A03).

SPEC §8.1: ``mt.scan（周度自动）→ mt.watch（月度，DSH 六维 + 双签）→ mt.core``。此前
mt.watch 只有 §11.2 研究种子 (35 只静态样例), mt_scan 每周的高分候选**没有任何晋级链路**,
复核批只审种子, 核心池恒为空。本模块只负责「挑候选」与「把快审结论落 watch」, 快审本身
复用 ``mt.review`` 的同一调用/解析 (同 preset、同六维), 不另立第二套 LLM 口径。

纪律 (与 lt 晋级 REQ-L-012 同源):

- 候选 = 最近一期已发布 mt_scan 评分 (业务日 ≤ 本批) 按总分降序, 跳过:
  已有 mt 池条目 (watch/core, 含已退出——退出不复活)、再入冷却期内、重组并购型
  (仅人工通道)、评分陈旧 (与 mt_core 同口径 ``mt_core_score_max_age_days``)。
- 快审 fit=True → 落 watch: ``observe_only``/``deployable=False``, 无假设
  (hypothesis_id=None); 进 core 仍须人工登记假设并第二签 (``hypothesis_core_block``)。
- fit=False → 只写 ``pool_admission_log`` (层 mt_watch, rejected); LLM 未产出 →
  诚实降级, 不写实质否决 (失败≠否决)。
- 只出研究域池成员变更, 绝不触达下单。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.intel.mt.scoring import PATH_MANUAL_ONLY
from my_trader_pkg.intel.pool_core_commit import score_is_stale

logger = logging.getLogger("intel.mt.promotion")

REENTRY_THEME = "mt"  # 与 mt.portfolio.REENTRY_THEME 同值 (避免反向导入组合模块)
STATUS_SCAN_PROMOTED = "scan_promoted"
REASON_PROMOTED = "scan_promotion"
REASON_PROMOTION_MISFIT = "promotion_review_misfit"
REASON_PROMOTION_MANUAL_ONLY = "promotion_manual_only"
NEXT_REVIEW_DAYS = 30
# 快审否决后的免审期 (独立审计 IA-2): 否决无记忆时, 高分被否者每月重占名额且可「重试到通过」。
MISFIT_COOLDOWN_DAYS = 90


def collect_scan_candidates(cfg: Any, st: Any, biz_date: _dt.date) -> dict[str, Any]:
    """最近一期已发布 mt_scan 评分的晋级候选 (按总分降序, 至多 ``mt_promote_max_candidates``).

    返回 ``{"candidates": [score_row...], "score_date": str, "skipped": {reason: n},
    "degraded_reason": str, "today_entries": [...]}``; 候选行即评分行 (含 dims/payload),
    供证据包直接使用。``today_entries`` 是当日先前运行已落库的晋级条目 (同日重跑时回填产物)。

    上限按「业务日」计: 当日已处理 (晋级或否决) 的只数先占用名额, 同日重跑不会顺延送审
    下一批 (独立审计 IA-1)。
    """
    limit = max(0, int(getattr(cfg, "mt_promote_max_candidates", 0) or 0))
    out: dict[str, Any] = {
        "candidates": [],
        "score_date": "",
        "skipped": {},
        "degraded_reason": "",
        "today_entries": [],
    }
    day = biz_date.isoformat()
    misfit_floor = (biz_date - _dt.timedelta(days=MISFIT_COOLDOWN_DAYS)).isoformat()
    done_today: set[str] = set()
    recent_misfit: set[str] = set()
    for adm in st.admission_rows(pool_layer="mt_watch"):
        reason = adm.get("reason")
        if reason not in (REASON_PROMOTED, REASON_PROMOTION_MISFIT):
            continue
        code = str(adm.get("code"))
        adm_day = str(adm.get("biz_date") or "")[:10]
        if adm_day == day:
            if code not in done_today:
                done_today.add(code)
                entry = _logged_review_entry(adm.get("payload"))
                if entry is not None:
                    out["today_entries"].append(entry)
        elif reason == REASON_PROMOTION_MISFIT and misfit_floor <= adm_day < day:
            recent_misfit.add(code)
    limit = max(0, limit - len(done_today))
    if limit == 0:
        out["degraded_reason"] = (
            "当日晋级名额已用完 (同日重跑)" if done_today else "晋级上限为 0 (配置关闭)"
        )
        return out
    dates = st.mt_score_dates(limit=1, before=biz_date)
    if not dates:
        out["degraded_reason"] = "无已发布 mt_scan 评分 (业务日 ≤ 本批)"
        return out
    score_date = dates[-1]
    out["score_date"] = score_date.isoformat()
    rows = [r for r in st.mt_scores_rows(score_date) if r.get("total_score") is not None]
    if not rows:
        out["degraded_reason"] = f"{score_date} 评分行为空"
        return out
    known = {str(e["code"]) for e in st.mt_pool_entries(active_only=False)} | done_today
    skipped: dict[str, int] = {}

    def _skip(reason: str) -> None:
        skipped[reason] = skipped.get(reason, 0) + 1

    rows.sort(key=lambda r: (-float(r["total_score"]), str(r.get("code"))))
    picked: list[dict[str, Any]] = []
    for row in rows:
        if len(picked) >= limit:
            break
        code = str(row.get("code") or "")
        if not code:
            continue
        if code in known:
            _skip("already_in_pool")
            continue
        if code in recent_misfit:
            _skip("recent_misfit")
            continue
        if str(row.get("path_type") or "") in PATH_MANUAL_ONLY:
            _skip("manual_only_path")
            continue
        if score_is_stale(row, biz_date, cfg.mt_core_score_max_age_days):
            _skip("stale_score")
            continue
        if st.reentry_blocked(code, REENTRY_THEME, day, as_of=biz_date):
            _skip("cooldown")
            continue
        picked.append(dict(row))
    out["candidates"] = picked
    out["skipped"] = skipped
    if not picked:
        out["degraded_reason"] = f"{score_date} 评分无可晋级候选 (已在池/冷却/人工通道/陈旧)"
    return out


def _logged_review_entry(payload: Any) -> dict[str, Any] | None:
    """从晋级准入留痕 payload 取回当时写入的产物条目。

    payload 由本模块 ``json.dumps`` 写入; 解析失败即台账损坏, 照常抛出 (不静默当作无条目)。
    """
    if isinstance(payload, str):
        payload = json.loads(payload)
    entry = payload.get("review_entry") if isinstance(payload, dict) else None
    return entry if isinstance(entry, dict) else None


def apply_promotion_verdicts(
    st: Any,
    biz_date: _dt.date,
    candidates: list[dict[str, Any]],
    verdicts: dict[str, dict[str, Any]],
    *,
    score_date: str,
) -> list[dict[str, Any]]:
    """把晋级候选的快审结论落库, 返回产物条目 (与 mt_review entries 同形)。"""
    from my_trader_pkg.intel.mt.review import evidence_id

    day = biz_date.isoformat()
    entries: list[dict[str, Any]] = []
    for row in candidates:
        code = str(row["code"])
        v = verdicts.get(code)
        failed = v is None
        fit = bool(v.get("fit")) if v is not None else False
        score_v = float(v["score"]) if v is not None else None
        raw_dims = (v or {}).get("dims")
        dims_out = raw_dims if isinstance(raw_dims, dict) else {}
        reason = "LLM 未产出, 诚实降级 (不写否决)" if failed else str((v or {}).get("reason") or "")
        entry = {
            "code": code,
            "reviews": {
                "mt_review": {
                    "fit": fit,
                    "score": score_v,
                    "score_input": "scan_promotion",
                    "dims": dims_out,
                    "reason": reason,
                    "failed": failed,
                    "manual_only": False,
                    "promotion": {"score_date": score_date, "scan_score": row.get("total_score")},
                    "evidence": [] if failed else [f"[{evidence_id(code)}] 晋级快审完成"],
                }
            },
            "final": {
                "admitted": fit,
                "needs_review": failed or not fit,
                "notes": "scan→watch 晋级 (第一签); 进 core 须人工登记假设并第二签" if fit else "",
            },
        }
        entries.append(entry)
        if failed:
            continue
        admission_payload = json.dumps(
            {"fit": fit, "score_date": score_date, "review_entry": entry},
            ensure_ascii=False,
            allow_nan=False,
        )
        if fit:
            st.mt_pool_upsert(
                code,
                "watch",
                hypothesis_id=None,
                entered_at=day,
                entry_price=None,
                next_review=(biz_date + _dt.timedelta(days=NEXT_REVIEW_DAYS)).isoformat(),
                payload={
                    "status": STATUS_SCAN_PROMOTED,
                    "observe_only": True,
                    "deployable": False,
                    "promoted_from": f"mt_scan {score_date}",
                    "scan_score": row.get("total_score"),
                    "path_type": str(row.get("path_type") or ""),
                    "reviewed_at": day,
                    "review_fit": True,
                },
            )
        st.log_admissions(
            [
                (
                    day,
                    "mt_watch",
                    code,
                    "admitted" if fit else "rejected",
                    REASON_PROMOTED if fit else REASON_PROMOTION_MISFIT,
                    admission_payload,
                )
            ]
        )
    return entries


__all__ = [
    "REASON_PROMOTED",
    "REASON_PROMOTION_MISFIT",
    "STATUS_SCAN_PROMOTED",
    "apply_promotion_verdicts",
    "collect_scan_candidates",
]
