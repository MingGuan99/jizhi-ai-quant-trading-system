"""中线池月度深度研究批 (SPEC 20260908 §5.3/§11.3, P4).

对 mt.watch 待复核候选跑 DSH 六维快审 (m4_midline_deep 口径): 复用高级池
证据包模式, 零工具调用单次批量判定, 输出 {code: {fit, score, reason, dims}};
LLM 不可用/解析失败 → failed=True 诚实降级 (与 lt_review 同纪律).

首批跑 (mt_pool_entries 无 watch 条目): 从 mt.seed.generate_mt_watch_seed 把
§11.2 研究样例转入 watch 层 (全部 status=shadow_watch / observe_only=True /
hypothesis_id=None, deployable 语义=mt 泳道研究域 §14-7 裁决), 转入后同批
快审 (next_review=biz_date 到期). 重组并购型按「仅人工通道」标 observe_only,
不直接 fit (§6.2/§14-6).

双签语义 (§5.3): 本批 DSH 快审 fit=True 仅为第一签, watch 层不转 core;
第二签 (人工审批) 由月度 mt_core 重评批承载.

产物: mt_dir/reviews/mt_review_YYYYMMDD.json + mt_pool_entries 复核回写
(payload.reviewed_at/review_fit + next_review 顺延) + 准入留痕.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.high_pool import (
    load_preset,
    parse_research_verdicts,
    research_review_state,
    restore_research_review_entries,
)
from my_trader_pkg.intel.pool_core_commit import STALE_SCORE, score_is_stale
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.mt.review")

_PRESET = "m4_midline_deep.md"
_ROLE_NAME = "中线六维深度研究官"
_TEMPERATURE = 0.0
_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"dims":{"purity":0-1,"landmine":0-1,"technical":0-1,"sentiment":0-1,'
    '"momentum":0-1,"catalyst":0-1},"reason":"≤60字"}]} —— 逐只判定中线'
    "翻倍逻辑适配性; 证据不足的维度保守给低分并在 reason 注明, 禁止编造; "
    "重组并购型标 observe_only 不直接 fit."
)


def is_manually_registered(hypothesis: dict[str, Any] | None) -> bool:
    return hypothesis is not None and hypothesis["hypothesis_id"].startswith(
        IntelStore.MT_MANUAL_HYPOTHESIS_PREFIX
    )


def resolve_hypothesis(
    store: Any, entry: dict[str, Any], *, as_of: _dt.date, core_entry: dict[str, Any] | None = None
) -> dict[str, Any] | None:
    """已签人工版本优先，保留匹配代码的既有显式关联。"""
    code = entry["code"]
    signed = store.mt_signed_hypothesis(code, as_of=as_of)
    if signed is not None:
        return signed
    linked_entry = entry if entry.get("hypothesis_id") else core_entry
    return linked_hypothesis(store, linked_entry, as_of=as_of)


def linked_hypothesis(
    store: Any, entry: dict[str, Any] | None, *, as_of: _dt.date
) -> dict[str, Any] | None:
    if not entry or not entry.get("hypothesis_id"):
        return None
    code = entry["code"]
    hypothesis_id = entry["hypothesis_id"]
    if hypothesis_id.startswith(IntelStore.MT_MANUAL_HYPOTHESIS_PREFIX):
        return store.mt_signed_hypothesis(code, as_of=as_of, hypothesis_id=hypothesis_id)
    hypothesis = store.mt_hypothesis_get(hypothesis_id)
    return hypothesis if hypothesis is not None and hypothesis["code"] == code else None


def review_fit(
    store: Any, entry: dict[str, Any], hypothesis: dict[str, Any] | None, *, as_of: _dt.date
) -> bool | None:
    """人工版本修订后，前一版本或未绑定的快审结论不能签新版本。"""
    if hypothesis is not None and is_manually_registered(hypothesis):
        return store.mt_hypothesis_review_fit(
            entry["code"], hypothesis["hypothesis_id"], entry["entered_at"], as_of=as_of
        )
    value = (entry.get("payload") or {}).get("review_fit")
    return value if isinstance(value, bool) else None


def hypothesis_core_block(hypothesis: dict[str, Any] | None, fit: bool | None) -> str:
    if fit is False:
        return "review_rejected"
    if hypothesis is None or hypothesis.get("status") == "draft":
        return "no_hypothesis"
    if hypothesis.get("status") != "active":
        return "inactive_hypothesis"
    if is_manually_registered(hypothesis) and fit is None:
        return "hypothesis_review_pending"
    return ""


def _evidence_id(code: str) -> str:
    return f"call_rule_mt_review_{code.split('.')[0]}"


def _seed_to_watch(cfg: Any, st: Any, biz_date: _dt.date) -> int:
    """首批影子观察种子转入 watch 层 (§11.3/§14-7 裁决): 调用 seed 权威生成
    (mt_watch_seed_YYYYMMDD.json) 后逐条 upsert 池条目 —— 仅观察不部署,
    hypothesis_id=None (深度研究前无逻辑假设), deployable=False.

    幂等: 已有 watch 条目时不重复转入 (run_mt_review 仅在 watch 层为空时调用).
    """
    from my_trader_pkg.intel.mt.seed import generate_mt_watch_seed

    rows = generate_mt_watch_seed(cfg, biz_date)
    created = 0
    for row in rows:
        st.mt_pool_upsert(
            str(row["code"]),
            "watch",
            hypothesis_id=None,
            entered_at=biz_date.isoformat(),
            entry_price=None,
            next_review=biz_date.isoformat(),  # 首跑即刻到期 → 同批快审
            payload={
                "status": "shadow_watch",
                "observe_only": True,
                "deployable": False,  # mt 泳道研究域语义 (§5.1/§14-7)
                "seeded_from": "SPEC 20260908 §11.2/§14-7",
                "name": row.get("name", ""),
                "tier": row.get("tier", ""),
                "theme": row.get("theme", ""),
                "verify_points": list(row.get("verify_points") or []),
            },
        )
        st.log_admissions(
            [
                (
                    biz_date.isoformat(),
                    "mt_watch",
                    str(row["code"]),
                    "admitted",
                    "seed_observe_only",
                    json.dumps({"observe_only": True}, ensure_ascii=False, allow_nan=False),
                )
            ]
        )
        created += 1
    return created


def _candidate_pack(
    entry: dict[str, Any], hyp: dict[str, Any] | None, score: dict[str, Any] | None
) -> str:
    """候选证据包 (六维快审输入): 评分/路径 + 逻辑假设 (无假设以种子验证
    要点作 thesis 摘要) + 观察态/主题标记."""
    parts: list[str] = [f"{entry['code']}"]
    if score is not None:
        total = score.get("total_score")
        total_text = "缺" if total is None else f"{float(total):.1f}"
        parts.append(f"五维总分 {total_text} 路径 {score.get('path_type') or '?'}")
    payload = entry.get("payload") or {}
    if hyp is not None:
        parts.append(f"逻辑: {str(hyp.get('thesis') or '')[:120]}")
        cats = hyp.get("catalysts") or []
        if cats:
            parts.append("催化剂: " + "; ".join(str(c) for c in cats[:4]))
        evidence = hyp.get("evidence") or []
        if evidence:
            parts.append("研究来源: " + "; ".join(str(item) for item in evidence[:4]))
    else:
        points = payload.get("verify_points") or []
        if points:
            parts.append("验证要点 (thesis 摘要): " + "; ".join(str(p) for p in points[:4]))
    if payload.get("theme"):
        parts.append(f"主题: {payload.get('theme')}")
    if payload.get("tier"):
        parts.append(f"梯队: {payload.get('tier')}")
    if payload.get("observe_only"):
        parts.append("观察态 (仅观察不部署)")
    return " | ".join(parts)


def _call_review(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., str] | None,
    timeout: float,
) -> dict[str, dict[str, Any]]:
    import my_trader_pkg.intel.llm as llm

    if llm_call_fn is not None:
        call_fn = llm_call_fn
    else:

        def call_fn(system: str, user: str, **kw: Any) -> str:
            return llm.call(
                system,
                user,
                tier="flash",
                max_tokens=4096,
                timeout=timeout,
                temperature=_TEMPERATURE,
                retries=0,
            )

    preset = load_preset(_PRESET)
    system = (
        f"{preset}\n\n中线月度深度研究快审 (盘后, 无时限压力): 零工具调用, "
        f"只基于下方候选证据包逐只输出六维判定; 证据不足如实保守, 禁止编造。{_INSTRUCTION}"
    )
    user = "候选证据包:\n" + "\n".join(packs)
    try:
        text = call_fn(system=system, user=user)
    except llm.IntelLLMUnavailable as e:
        logger.warning("%s LLM 不可用: %s", _ROLE_NAME, e)
        return {}
    return parse_research_verdicts(
        text,
        required_dims=("purity", "landmine", "technical", "sentiment", "momentum", "catalyst"),
    )


def _manual_only_path(entry: dict[str, Any], score: dict[str, Any] | None) -> bool:
    """重组并购型仅人工通道判定 (§6.2/§14-6): 种子主题=并购重组 或 最近评分
    路径=restructuring → 快审标 observe_only 不直接 fit."""
    payload = entry.get("payload") or {}
    if str(payload.get("theme") or "") == "并购重组":
        return True
    return bool(score is not None and score.get("path_type") == "restructuring")


def run_mt_review(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    llm_call_fn: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """mt_review 批: watch 候选六维快审 + 复核回写. 无候选/无 LLM 均诚实产出.

    返回 {ok, degraded, message, stats} 同 lt_review 形态; 首批跑自动把种子
    名单转入 watch 层并同批快审 (双签第一签, 不转 core).
    """
    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        watch = st.mt_pool_entries(layer="watch", active_only=True)
        seeded_n = 0
        if not watch and not st.mt_pool_entries(layer="watch", active_only=False):
            seeded_n = _seed_to_watch(cfg, st, biz_date)
            watch = st.mt_pool_entries(layer="watch", active_only=True)
        due = [e for e in watch if str(e.get("next_review") or "") <= biz_date.isoformat()]

        def _due_key(e: dict[str, Any]) -> tuple[bool, str, str]:
            # 未复核者优先 (防批量上限把尾部候选永久饿死), 再按复核到期日
            payload = e.get("payload") or {}
            return (bool(payload.get("reviewed_at")), str(e.get("next_review") or ""), e["code"])

        ordered = sorted(due or watch, key=_due_key)
        packs: dict[str, str] = {}
        manual_only: dict[str, bool] = {}
        hypotheses: dict[str, dict[str, Any] | None] = {}
        score_inputs: dict[str, str] = {}
        candidates: list[dict[str, Any]] = []
        for e in ordered:
            if len(packs) >= cfg.mt_review_max_candidates:
                break
            candidates.append(e)
            hyp = resolve_hypothesis(st, e, as_of=biz_date)
            hypotheses[e["code"]] = hyp
            score = st.mt_latest_score(e["code"], before=biz_date)
            if score is not None and score_is_stale(
                score, biz_date, cfg.mt_core_score_max_age_days
            ):
                score_inputs[e["code"]] = STALE_SCORE
                manual_only[e["code"]] = _manual_only_path(e, None)
                continue
            manual_only[e["code"]] = _manual_only_path(e, score)
            no_score = score is None or score.get("total_score") is None
            score_inputs[e["code"]] = "no_score" if no_score else "current_score"
            packs[e["code"]] = _candidate_pack(e, hyp, score)
        verdicts: dict[str, dict[str, Any]] = {}
        if packs:
            verdicts = _call_review(
                list(packs.values()), llm_call_fn=llm_call_fn, timeout=cfg.mt_review_timeout
            )
        entries: list[dict[str, Any]] = []
        for e in candidates:
            code = e["code"]
            score_input = score_inputs[code]
            stale = score_input == STALE_SCORE
            v = None if stale else verdicts.get(code)
            failed = v is None
            if v is None:
                fit = False
                score_v = None if stale else 0.0
                dims_out: dict[str, Any] = {}
                reason = STALE_SCORE if stale else "LLM 未产出, 诚实降级"
            elif manual_only.get(code):
                # 重组并购型仅人工通道: 快审结论不直接 fit (§6.2/§14-6)
                fit = False
                score_v = float(v["score"])
                raw_dims = v.get("dims")
                dims_out = raw_dims if isinstance(raw_dims, dict) else {}
                reason = "重组并购型仅人工通道 (§6.2), 快审标 observe_only"
            else:
                fit = bool(v.get("fit"))
                score_v = float(v["score"])
                raw_dims = v.get("dims")
                dims_out = raw_dims if isinstance(raw_dims, dict) else {}
                reason = str(v.get("reason") or "")
            entries.append(
                {
                    "code": code,
                    "reviews": {
                        "mt_review": {
                            "fit": fit,
                            "score": score_v,
                            "score_input": score_input,
                            "dims": dims_out,
                            "reason": reason,
                            "failed": failed,
                            "manual_only": bool(manual_only.get(code)),
                            "evidence": []
                            if stale
                            else [
                                f"[{_evidence_id(code)}] {'快审完成' if not failed else '快审失败'}"
                            ],
                        }
                    },
                    "final": {
                        "admitted": fit,
                        "needs_review": failed or not fit,
                        "notes": "双签第一签 (DSH 快审); 第二签人工审批由 mt_core 承载"
                        if fit
                        else "",
                    },
                }
            )
            if stale:
                # 陈旧输入未产生复核结论，保留原快审、到期日和准入台账。
                continue
            payload = dict(e.get("payload") or {})
            hypothesis = hypotheses[code]
            manual_hypothesis = is_manually_registered(hypothesis)
            if hypothesis is not None and manual_hypothesis:
                payload["review_hypothesis_id"] = hypothesis["hypothesis_id"]
            else:
                payload.pop("review_hypothesis_id", None)
            if failed:
                # 外部失败不是实质否决；保留到期与重试优先级，避免污染 cohort。
                next_review = str(e.get("next_review") or biz_date.isoformat())
                payload["review_fit"] = None
                payload["review_failed_at"] = biz_date.isoformat()
            else:
                next_review = (biz_date + _dt.timedelta(days=30)).isoformat()
                payload["reviewed_at"] = biz_date.isoformat()
                payload["review_fit"] = fit
            if manual_only.get(code):
                reason_adm = "manual_only_path"
            elif not fit:
                reason_adm = "review_misfit"
            else:
                reason_adm = ""
            updated = st.research_pool_review_update(
                "mt",
                e,
                next_review=next_review,
                payload=payload,
                admission=None
                if failed and not manual_hypothesis
                else (
                    biz_date.isoformat(),
                    "mt_hypothesis_review" if failed else "mt_watch",
                    code,
                    "unavailable" if failed else ("admitted" if fit else "rejected"),
                    reason_adm,
                    json.dumps(
                        {
                            "fit": None if failed else fit,
                            "failed": failed,
                            "review_entry": entries[-1],
                            "review_state": research_review_state(
                                {**e, "next_review": next_review, "payload": payload}
                            ),
                        },
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                ),
            )
            if not updated:
                entries[-1]["reviews"]["mt_review"].update(
                    fit=False,
                    failed=True,
                    reason="候选在复核期间变化，结论未应用",
                )
                entries[-1]["final"].update(admitted=False, needs_review=True, notes="")
                continue
        entries = restore_research_review_entries(
            entries,
            st.admission_rows(biz_date=biz_date, pool_layer="mt_watch"),
            active_entries=st.mt_pool_entries(layer="watch", active_only=True),
        )
        cfg.mt_dir.mkdir(parents=True, exist_ok=True)
        reviews_dir = cfg.mt_dir / "reviews"
        reviews_dir.mkdir(parents=True, exist_ok=True)
        path = reviews_dir / f"mt_review_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(
            path,
            {
                "date": biz_date.strftime("%Y%m%d"),
                "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                "meta": {
                    "engine": "intel.llm-batch",
                    "llm_enabled": bool(verdicts),
                    "role": _ROLE_NAME,
                    "preset": _PRESET,
                    "seeded_n": seeded_n,
                    "dual_sign": "first_sign_dsh_quick_review",
                },
                "entries": entries,
            },
        )
        llm_used = any(not e["reviews"]["mt_review"]["failed"] for e in entries)
        failed_n = sum(1 for e in entries if e["reviews"]["mt_review"]["failed"])
        return {
            "ok": True,
            "degraded": bool(entries) and failed_n == len(entries),
            "message": (
                f"mt_review 完成: 候选 {len(candidates)} 只 (到期 {len(due)}, "
                f"种子转入 {seeded_n}), 快审 fit {sum(1 for e in entries if e['final']['admitted'])} 只, "
                f"诚实降级 {sum(1 for e in entries if e['reviews']['mt_review']['failed'])} 只 → {path} "
                f"(双签第一签, watch 层不转 core)"
            ),
            "stats": {
                "candidates_n": len(candidates),
                "due_n": len(due),
                "seeded_n": seeded_n,
                "fit_n": sum(1 for e in entries if e["final"]["admitted"]),
                "failed_n": sum(1 for e in entries if e["reviews"]["mt_review"]["failed"]),
                "stale_score_n": sum(value == STALE_SCORE for value in score_inputs.values()),
                "llm_used": llm_used,
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["run_mt_review"]
