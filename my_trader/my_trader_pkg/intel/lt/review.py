"""长线池月度深度研究批 (SPEC 20260908 §5.3, P4).

对 lt.watch 待复核候选跑 DSH 六维快审 (h4_long_deep 口径): 复用高级池
证据包模式, 零工具调用单次批量判定, 输出 {code: {fit, score, reason, dims}};
LLM 不可用/解析失败 → needs_review 诚实降级 (与 horizon_pools 同纪律).
盘后深度复核 (a7_fundamental/a8_valuation 全工具链) 走 DSH 升级路径, 不在本批.

产物: lt_dir/reviews/lt_review_YYYYMMDD.json + lt_pool_entries 复核回写
(next_review 顺延 / needs_review 标注) + 准入留痕.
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
from my_trader_pkg.intel.lt.evidence import (
    DIMS6,
    STRENGTH_DATA,
    STRENGTH_LLM,
    build_dim_evidence,
    make_data_evidence_id,
    make_llm_evidence_id,
    record_evidence,
    validate_chain,
)
from my_trader_pkg.intel.pool_core_commit import STALE_SCORE, score_is_stale
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.review")

_PRESET = "h4_long_deep.md"
_ROLE_NAME = "长线六维深度研究官"
_TEMPERATURE = 0.0
# 催化日历回看窗口按「上一次月批日」推导 (覆盖上次快审以来的主链事件);
# 固定 30 天会在 31 天月份漏一天, 见 catalyst_calendar.monthly_window_days。
_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"dims":{"purity":0-1,"landmine":0-1,"technical":0-1,"sentiment":0-1,'
    '"fundamental":0-1,"valuation":0-1},"reason":"≤60字"}]} —— 逐只判定长线'
    "翻倍逻辑适配性; 证据不足的维度保守给低分并在 reason 注明, 禁止编造."
)


def _snapshot_ref(
    code: str, hyp: dict[str, Any] | None, score: dict[str, Any] | None
) -> dict[str, Any]:
    """候选数据快照的证据引用 (source=data, 可溯源到库内行)。

    REQ-L-010: 结论必须挂**真实调用**的证据。本批的六维判定出自一次 LLM 调用,
    其余输入是库内读取 (lt_scores / lt_hypotheses) —— 两者分别登记为
    ``llm_verdict`` / ``data_snapshot``, 不把「读了数据行」冒充「深度核验」。
    """
    # code 是这次库内读取的主参数（AUD-20261207-lt-mt-pool-audit B-05）：漏掉它会让
    # 同批判分日/路径的两只候选生成同一证据 ID，无法回溯到具体库内行。
    parts = [f"code={code}"]
    if score is not None:
        parts.append(f"score_biz_date={score.get('biz_date')}")
        parts.append(f"path_type={score.get('path_type')}")
    if hyp is not None:
        parts.append(f"hyp_updated_at={hyp.get('updated_at')}")
    digest = "|".join(parts) or "empty"
    return record_evidence(
        make_data_evidence_id(source="intel.store.lt_scores+lt_hypotheses", args_digest=digest),
        dim="fundamental",
        tool="intel.store.lt_latest_score/lt_hypothesis_get",
        source="data",
        claim=f"{code} 评分与假设快照 ({digest})",
        trace=digest,
        strength=STRENGTH_DATA,
    )


def _valuation_ref(code: str, score: dict[str, Any] | None) -> dict[str, Any] | None:
    """估值维的数据快照引用 (口径: 评分行 payload 的价格/估值维, 缺失即 None)。"""
    payload = (score or {}).get("payload") or {}
    price = payload.get("price")
    if price is None:
        return None
    return record_evidence(
        make_data_evidence_id(
            source="intel.store.lt_scores.payload", args_digest=f"{code}|{price}"
        ),
        dim="valuation",
        tool="intel.store.lt_scores_rows.payload",
        source="data",
        claim=f"{code} 估值输入 (price={price})",
        trace=f"price={price}",
        strength=STRENGTH_DATA,
    )


def _candidate_pack(
    entry: dict[str, Any],
    hyp: dict[str, Any] | None,
    score: dict[str, Any] | None,
    events: list[dict[str, Any]] | None = None,
) -> str:
    parts: list[str] = [f"{entry['code']}"]
    if score is not None:
        total = score.get("total_score")
        total_text = "缺" if total is None else f"{float(total):.1f}"
        parts.append(f"五维总分 {total_text} 路径 {score.get('path_type') or '?'}")
    if hyp is not None:
        parts.append(f"逻辑: {str(hyp.get('thesis') or '')[:120]}")
        cats = hyp.get("catalysts") or []
        if cats:
            parts.append("催化剂: " + "; ".join(str(c) for c in cats[:4]))
    if events:
        # 主链事件命中 (§5.2 催化日历): 证伪命中必须在研究输入里可见,
        # 否则「利空已出但快审看不到」= 研究面与情报面脱节
        marks = []
        for ev in events[:4]:
            tag = "证伪" if ev.get("kind") == "falsify" else "催化"
            marks.append(f"{tag}:{str(ev.get('title') or '')[:40]}")
        parts.append("近期主链事件 " + "; ".join(marks))
    payload = entry.get("payload") or {}
    if payload.get("observe_only"):
        parts.append("观察态 (仅观察不部署)")
    return " | ".join(parts)


def _call_review(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., str] | None,
    timeout: float,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any] | None]:
    """一次真实 LLM 调用 → (逐只六维判定, 该调用的证据引用或 None)。

    证据引用走 ``llm.call_usage`` 的 usage (provider/model/tokens/latency) +
    输出文本哈希 —— 可复算、可回溯; 注入 ``llm_call_fn`` (测试/离线) 时
    无 usage, 证据引用按 provider=injected 登记, 不伪造供应商信息。
    """
    import my_trader_pkg.intel.llm as llm

    usage: dict[str, Any] | None = None
    if llm_call_fn is not None:
        call_fn = llm_call_fn
    else:

        def call_fn(system: str, user: str, **kw: Any) -> str:
            nonlocal usage
            text, usage = llm.call_usage(
                system,
                user,
                tier="flash",
                max_tokens=4096,
                timeout=timeout,
                temperature=_TEMPERATURE,
                retries=0,
            )
            return text

    preset = load_preset(_PRESET)
    system = (
        f"{preset}\n\n长线月度深度研究快审 (盘后, 无时限压力): 零工具调用, "
        f"只基于下方候选证据包逐只输出六维判定; 证据不足如实保守, 禁止编造。{_INSTRUCTION}"
    )
    user = "候选证据包:\n" + "\n".join(packs)
    try:
        text = call_fn(system=system, user=user)
    except llm.IntelLLMUnavailable as e:
        logger.warning("%s LLM 不可用: %s", _ROLE_NAME, e)
        return {}, None
    verdicts = parse_research_verdicts(
        text,
        required_dims=("purity", "landmine", "technical", "sentiment", "fundamental", "valuation"),
    )
    if not text:
        return verdicts, None
    u = usage or {}
    provider = str(u.get("provider") or ("injected" if llm_call_fn is not None else "unknown"))
    model = str(u.get("model") or "")
    ref = record_evidence(
        make_llm_evidence_id(provider=provider, model=model, text=text),
        dim="purity",  # 占位维度: 真实调用是六维共同来源, 由 build 阶段按维复制
        tool=f"intel.llm.call_usage ({_PRESET})",
        source="llm",
        claim=f"六维快审 LLM 调用 (provider={provider}, model={model or 'n/a'})",
        trace=(
            f"provider={provider} model={model or 'n/a'} calls={u.get('calls')} "
            f"tokens={u.get('input_tokens')}/{u.get('output_tokens')} "
            f"latency_ms={u.get('latency_ms')} text_sha={_text_sha(text)}"
        ),
        strength=STRENGTH_LLM,
    )
    return verdicts, ref


def _text_sha(text: str) -> str:
    import hashlib

    return hashlib.sha256(str(text or "").encode("utf-8")).hexdigest()[:12]


def _clone_for_dim(ref: dict[str, Any], dim: str) -> dict[str, Any]:
    """把 LLM 调用证据复制到指定维度 (同一调用覆盖六维判定)。"""
    out = dict(ref)
    out["dim"] = dim
    out["claim"] = f"{dim} 维判定来自同一次六维快审调用"
    return out


def run_lt_review(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    llm_call_fn: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """lt_review 批: watch 候选六维快审 + 复核回写. 无候选/无 LLM 均诚实产出."""
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        watch = st.lt_pool_entries(layer="watch", active_only=True)
        due = [e for e in watch if str(e.get("next_review") or "") <= biz_date.isoformat()]

        def _due_key(e: dict[str, Any]) -> tuple[bool, str, str]:
            # 未复核者优先 (防批量上限把尾部候选永久饿死), 再按复核到期日
            payload = e.get("payload") or {}
            return (bool(payload.get("reviewed_at")), str(e.get("next_review") or ""), e["code"])

        ordered = sorted(due or watch, key=_due_key)
        # 主链事件催化日历 (§5.2/§12 P3 验收线「催化剂日历月度更新」, 与本月批同频):
        # 失败不阻断快审 (日历是研究输入增强, 不是判定前置条件)
        events_by_code: dict[str, list[dict[str, Any]]] = {}
        calendar_path = ""
        calendar_msg = ""
        try:
            from my_trader_pkg.intel.lt.catalyst_calendar import (
                build_catalyst_calendar,
                monthly_window_days,
            )

            cal = build_catalyst_calendar(
                cfg, biz_date, store=st, window_days=monthly_window_days(biz_date)
            )
            calendar_path = str(cal["stats"]["path"])
            calendar_msg = str(cal["message"])
            for hit in cal["report"]["hits"]:
                events_by_code.setdefault(str(hit["code"]), []).append(hit)
        except Exception as exc:  # 诚实降级: 研究批不因日历故障而空转
            logger.warning("催化日历构建失败 (快审继续, 无事件输入): %s", str(exc)[:120])
            calendar_msg = f"催化日历失败: {type(exc).__name__}"
        packs: dict[str, str] = {}
        hyp_map: dict[str, dict[str, Any] | None] = {}
        score_map: dict[str, dict[str, Any] | None] = {}
        score_inputs: dict[str, str] = {}
        candidates: list[dict[str, Any]] = []
        for e in ordered:
            if len(packs) >= cfg.lt_review_max_candidates:
                break
            candidates.append(e)
            hyp = st.lt_hypothesis_get(e["hypothesis_id"]) if e.get("hypothesis_id") else None
            score = st.lt_latest_score(e["code"], before=biz_date)
            if score is not None and score_is_stale(
                score, biz_date, cfg.lt_core_score_max_age_days
            ):
                score_inputs[e["code"]] = STALE_SCORE
                continue
            no_score = score is None or score.get("total_score") is None
            score_inputs[e["code"]] = "no_score" if no_score else "current_score"
            hyp_map[e["code"]] = hyp
            score_map[e["code"]] = score
            packs[e["code"]] = _candidate_pack(e, hyp, score, events_by_code.get(e["code"]))
        verdicts: dict[str, dict[str, Any]] = {}
        llm_ref: dict[str, Any] | None = None
        if packs:
            verdicts, llm_ref = _call_review(
                list(packs.values()), llm_call_fn=llm_call_fn, timeout=cfg.lt_review_timeout
            )
        entries: list[dict[str, Any]] = []
        hyp_by_code = {e["code"]: hyp_map.get(e["code"]) for e in candidates}
        score_by_code = {e["code"]: score_map.get(e["code"]) for e in candidates}
        for e in candidates:
            code = e["code"]
            score_input = score_inputs[code]
            stale = score_input == STALE_SCORE
            v = None if stale else verdicts.get(code)
            failed = v is None
            if v is None:
                fit = False
                review_score = None if stale else 0.0
                dims_out: dict[str, Any] = {}
                reason = STALE_SCORE if stale else "LLM 未产出, 诚实降级"
            else:
                fit = bool(v.get("fit"))
                review_score = float(v.get("score") or 0.0)
                raw_dims = v.get("dims")
                dims_out = raw_dims if isinstance(raw_dims, dict) else {}
                reason = str(v.get("reason") or "")
            # 证据链 (REQ-L-010): LLM 调用只覆盖它真的判过的维度; 数据快照
            # 另挂 fundamental/valuation; 其余维度显式 missing (不编造)
            refs: list[dict[str, Any]] = []
            if llm_ref is not None:
                refs.extend(_clone_for_dim(llm_ref, d) for d in dims_out if d in DIMS6)
            code_events = events_by_code.get(code) or []
            if code_events:
                # 主链事件命中 = 该维度的真实数据源证据 (催化→情绪, 证伪→排雷)
                cat_n = sum(1 for ev in code_events if ev.get("kind") == "catalyst")
                fal_n = len(code_events) - cat_n
                for dim, n, what in (("sentiment", cat_n, "催化"), ("landmine", fal_n, "证伪")):
                    if n <= 0:
                        continue
                    refs.append(
                        record_evidence(
                            make_data_evidence_id(
                                source="intel.lt.catalyst_calendar", args_digest=f"{code}|{dim}|{n}"
                            ),
                            dim=dim,
                            tool="intel.lt.catalyst_calendar.build_catalyst_calendar",
                            source="data",
                            claim=f"{code} {what}事件命中 {n} 条",
                            trace=f"calendar={calendar_path} kind={what}",
                            strength=STRENGTH_DATA,
                        )
                    )
            snapshot = _snapshot_ref(code, hyp_by_code.get(code), score_by_code.get(code))
            if dims_out:
                refs.append(snapshot)
            valuation_ref = _valuation_ref(code, score_by_code.get(code))
            if valuation_ref is not None and dims_out:
                refs.append(valuation_ref)
            by_dim, strength = build_dim_evidence(refs)
            violations = validate_chain(by_dim, strength)
            entries.append(
                {
                    "code": code,
                    "reviews": {
                        "lt_review": {
                            "fit": fit,
                            "score": review_score,
                            "score_input": score_input,
                            "dims": dims_out,
                            "reason": reason,
                            "failed": failed,
                            "evidence": [
                                f"[{llm_ref['evidence_id']}] 六维快审调用 → "
                                f"{f'产出 {len(dims_out)} 维判定' if not failed else '未产出 (诚实降级)'}"
                            ]
                            if llm_ref is not None
                            else [
                                f"[{snapshot['evidence_id']}] {snapshot['tool']} → "
                                f"{'快审失败, 仅有数据快照' if failed else '快审无调用引用'}"
                            ],
                            "evidence_by_dim": by_dim,
                            "evidence_strength": strength,
                            "evidence_violations": violations,
                        }
                    },
                    "final": {
                        "admitted": fit,
                        "needs_review": failed or not fit,
                        "notes": "" if not violations else f"证据链告警 {len(violations)} 项",
                    },
                }
            )
            if stale:
                # 陈旧输入未产生复核结论，保留原快审、到期日和准入台账。
                entries[-1]["reviews"]["lt_review"]["evidence"] = []
                continue
            # LLM 失败 = **未做出任何实质判定**, 不是否决
            # (2026-09-09 #4910 独立审计 P2): 原实现无论快审是否产出都写
            # decision='rejected' 入准入台账 —— 而 cohort.py 把「非 admitted」
            # 一律归为淘汰, 于是一次 LLM 断线就把整批 watch 候选记成
            # 「实质不合」, 污染淘汰 cohort 统计; 同时 next_review 被顺延
            # 30 天, 故障当月的候选白白丢失一次复核。现改为: 失败不写
            # 台账、不顺延到期日 (下批继续待复核、且因未标 reviewed_at
            # 而优先重试), 仅产物文件里留 failed/needs_review 供观测。
            if failed:
                next_review = str(e.get("next_review") or biz_date.isoformat())
                payload = dict(e.get("payload") or {})
                payload["review_fit"] = None
                payload["review_failed_at"] = biz_date.isoformat()
            else:
                next_review = (biz_date + _dt.timedelta(days=30)).isoformat()
                payload = dict(e.get("payload") or {})
                payload["reviewed_at"] = biz_date.isoformat()
                payload["review_fit"] = fit
            updated = st.research_pool_review_update(
                "lt",
                e,
                next_review=next_review,
                payload=payload,
                admission=None
                if failed
                else (
                    biz_date.isoformat(),
                    "lt_watch",
                    code,
                    "admitted" if fit else "rejected",
                    "" if fit else "review_misfit",
                    json.dumps(
                        {
                            "fit": fit,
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
                entries[-1]["reviews"]["lt_review"].update(
                    fit=False,
                    failed=True,
                    reason="候选在复核期间变化，结论未应用",
                )
                entries[-1]["final"].update(admitted=False, needs_review=True)
                continue
        entries = restore_research_review_entries(
            entries,
            st.admission_rows(biz_date=biz_date, pool_layer="lt_watch"),
            active_entries=st.lt_pool_entries(layer="watch", active_only=True),
        )
        cfg.lt_dir.mkdir(parents=True, exist_ok=True)
        reviews_dir = cfg.lt_dir / "reviews"
        reviews_dir.mkdir(parents=True, exist_ok=True)
        path = reviews_dir / f"lt_review_{biz_date.strftime('%Y%m%d')}.json"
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
                },
                "entries": entries,
            },
        )
        llm_used = any(not e["reviews"]["lt_review"]["failed"] for e in entries)
        failed_n = sum(1 for e in entries if e["reviews"]["lt_review"]["failed"])
        return {
            "ok": True,
            # LLM 全线未产出 = 本批未做出任何实质判定 → 诚实标 degraded
            # (2026-09-09 #4910 独立审计 P2: 原实现恒报 degraded=False,
            # 监控/台账看不出“快审整批空转”与“快审真跑了”的差别)
            "degraded": bool(entries) and failed_n == len(entries),
            "message": (
                f"lt_review 完成: 候选 {len(candidates)} 只 (到期 {len(due)}), "
                f"快审 fit {sum(1 for e in entries if e['final']['admitted'])} 只, "
                f"诚实降级 {failed_n} 只; 催化日历命中 {sum(len(v) for v in events_by_code.values())} 条 "
                f"→ {path}"
            ),
            "stats": {
                "candidates_n": len(candidates),
                "due_n": len(due),
                "fit_n": sum(1 for e in entries if e["final"]["admitted"]),
                "failed_n": failed_n,
                "stale_score_n": sum(value == STALE_SCORE for value in score_inputs.values()),
                "llm_used": llm_used,
                "catalyst_hits_n": sum(len(v) for v in events_by_code.values()),
                "catalyst_calendar_path": calendar_path,
                "catalyst_calendar_message": calendar_msg,
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["run_lt_review"]
