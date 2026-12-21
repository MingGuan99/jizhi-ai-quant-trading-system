"""bc.watch 深度研究观察池纯函数（SPEC 20261130 §6-§9）。

本模块只做**无 IO 的判定/校验**：短名单选择、LLM 研究输出 schema 校验、
机械 watch 闸。落库、DSH 调用与报告写盘由 `bc.watch` 批入口（后续 PR）装配。

口径纪律：
- 不重算辨识度/副属性/形态/环境分，只读 ``bc_primary`` 与 ``bc_factors_daily`` 的产物；
- 缺失/不可判一律 ``insufficient``，不得置 0 或冒充 pass；
- 研究排序只使用机械 ``recog_score`` + 形态命中 + 代码升序，
  不用尚未产生的 ``dim_pass_n`` 反向影响候选；
- 研究结论只做验证/否决，不新增加权总分。
"""

from __future__ import annotations

import datetime as _dt
import math
from typing import Any, Iterable, Mapping

from my_trader_pkg.common.stats import median_sorted
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.bc.params import BcParams

#: 六维受控键序（SPEC 20261130 §6.1）
DIM_KEYS: tuple[str, ...] = ("identity", "bonus", "pattern", "theme", "env", "risk")
#: 关键维：任一 insufficient 即不得进 watch（§6.2/§9.2）
CRITICAL_DIMS: tuple[str, ...] = ("identity", "theme", "risk")
#: 维度三态（§6.2）
DIM_STATES: frozenset[str] = frozenset({"pass", "veto", "insufficient"})
#: 研究结论三态（§8.4）
DECISIONS: frozenset[str] = frozenset({"watch_admit", "watch_reject", "watch_pending"})
#: 战法/轨受控枚举（沿用 bc.scoring）
TRACKS: frozenset[str] = frozenset({"track1", "track2"})
#: 硬风险标记：命中任一即不得进 watch（§9.2）
HARD_RISK_FLAGS: frozenset[str] = frozenset(
    {
        "unbuyable",
        "yield_to_st",
        "limit_down_unsellable",
        "top_table_missing",
        "liquidity_insufficient",
    }
)
#: 作战计划必填键（§6.3）
PLAN_REQUIRED: tuple[str, ...] = (
    "thesis",
    "driver",
    "node",
    "falsify",
    "entry_ref",
    "stop_ref",
    "holding_days",
)
#: 入场方式（§6.4，对齐全典 §9.1-9.7 战法族）
ENTRY_TYPES: frozenset[str] = frozenset({"low_suck", "tail", "open_board", "pullback", "other"})
#: 计划退出时间节点（§6.4）
EXIT_TIME_NODES: frozenset[str] = frozenset({"T+1_open", "10:00", "10:30", "tail"})
#: 环境熔断两态（§6.4）
FUSING_STATES: frozenset[str] = frozenset({"normal", "degraded"})
#: 历史对标状态（§6.3）
ANALOG_STATUSES: frozenset[str] = frozenset({"available", "unavailable"})
#: ``data_quality`` 受控键集（§6.6）
DATA_QUALITY_KEYS: tuple[str, ...] = (
    "dims_with_missing",
    "critical_missing",
    "source_degraded",
    "bars_ok",
)


class WatchError(ValueError):
    """bc.watch 研究输出/计划非法（fail-closed，不静默降级）。"""


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) else None


def _iso_date(value: Any) -> _dt.date | None:
    """严格 ISO 日期：非字符串/长度不符/非法日期 → ``None``（由调用方必填校验 fail-closed）。"""
    if not isinstance(value, str) or len(value) != 10:
        return None
    parsed: _dt.date | None
    try:
        parsed = _dt.date.fromisoformat(value)
    except ValueError:
        # 非法日期不是研究结论，保持「无值」并交由调用方的必填校验 fail-closed。
        parsed = None
    return parsed


def _entry_final(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    final = entry.get("final")
    return final if isinstance(final, Mapping) else {}


def _entry_review(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    reviews = entry.get("reviews")
    if not isinstance(reviews, Mapping):
        return {}
    scan = reviews.get("bc_scan")
    return scan if isinstance(scan, Mapping) else {}


def _entry_code(entry: Mapping[str, Any]) -> str:
    return str(entry.get("code") or "").strip()


def _entry_recog(entry: Mapping[str, Any]) -> float:
    value = _num(_entry_review(entry).get("recog_score"))
    return value if value is not None else -1.0


def _entry_pattern_state(entry: Mapping[str, Any]) -> str:
    final = _entry_final(entry)
    review = _entry_review(entry)
    return str(final.get("pattern_state") or review.get("pattern_state") or "")


def _entry_track(entry: Mapping[str, Any]) -> str:
    final = _entry_final(entry)
    review = _entry_review(entry)
    return str(final.get("track") or review.get("track") or "")


def _entry_play_type(entry: Mapping[str, Any]) -> str:
    final = _entry_final(entry)
    review = _entry_review(entry)
    return str(final.get("play_type") or review.get("play_type") or "")


def _median(values: list[float]) -> float | None:
    # 算法体收敛 common/stats.median_sorted（RD-607, 2026-09-22；2026-12-01 补漏：
    # 本模块新增时又抄回了一份算法体，被冗余钉抓出）。本函数只保留 bc watch 侧
    # 边界契约：自过滤非有限值 + 原始输入（调用方不预排序），空集 → None。
    return median_sorted(sorted(v for v in values if math.isfinite(v)))


def _excluded_reason(entry: Mapping[str, Any], admissions: Mapping[str, str]) -> str:
    """单票一票否决；返回受控原因或空串（§7.2）。

    ``admissions`` = 同日 ``pool_admission_log`` 的 code→reason；
    ``unbuyable`` 等闸因只在该台账里（scan payload 的 final 不含 reason）。
    """
    final = _entry_final(entry)
    code = _entry_code(entry)
    if bool(final.get("yield_to_st")):
        return "yield_to_st"
    if str(admissions.get(code) or "") in {
        "unbuyable",
        "yield_to_st",
        "theme_unverifiable",
        "env_gate_closed",
        "not_selected",
    }:
        return str(admissions.get(code))
    if _entry_pattern_state(entry) == "all_unverifiable":
        return "pattern_all_unverifiable"
    if not bool(final.get("admitted")) and _entry_track(entry) != "track2":
        return "not_admitted"
    return ""


def select_shortlist(
    primary: Mapping[str, Any],
    admissions: Mapping[str, str],
    active_codes: Iterable[str],
    params: BcParams,
    *,
    core_codes: Iterable[str] = (),
) -> tuple[list[dict[str, Any]], str]:
    """从当日 ``bc_primary`` 选研究短名单（SPEC 20261130 §7）。

    返回 ``(entries, reason)``：``entries`` 是输入 entry 的浅拷贝，带
    ``shortlist_bucket`` 供留痕；``reason`` 为 ``ok``/``scan_degraded``/
    ``env_gate_closed``/``no_candidate``。
    """
    if bool(primary.get("degraded")):
        return [], "scan_degraded"
    env = primary.get("env")
    env = env if isinstance(env, Mapping) else {}
    stage = str(env.get("stage") or "")
    coeff = _num(env.get("env_coeff"))
    if str(env.get("fusing_state") or "normal") == "degraded":
        return [], "env_gate_closed"
    if coeff is None or coeff <= 0.0 or stage == "退潮":
        return [], "env_gate_closed"

    active = {str(c) for c in active_codes}
    core = {str(c) for c in core_codes}
    pool: list[dict[str, Any]] = []
    for raw in primary.get("entries") or []:
        if not isinstance(raw, Mapping):
            continue
        code = _entry_code(raw)
        if not code or code in active:
            continue
        if _excluded_reason(raw, admissions):
            continue
        pool.append(dict(raw))
    if not pool:
        return [], "no_candidate"

    med = _median([_entry_recog(e) for e in pool])
    buckets: dict[str, list[dict[str, Any]]] = {
        "pattern_hit": [],
        "track2": [],
        "core": [],
        "recog_top": [],
    }
    for entry in pool:
        code = _entry_code(entry)
        if _entry_pattern_state(entry) == "hit":
            buckets["pattern_hit"].append(entry)
        if _entry_track(entry) == "track2":
            buckets["track2"].append(entry)
        if code in core:
            buckets["core"].append(entry)
        if med is not None and _entry_recog(entry) >= med:
            buckets["recog_top"].append(entry)

    selected: list[dict[str, Any]] = []
    selected_codes: set[str] = set()
    per_play: dict[str, int] = {}
    limit = min(int(params.research_max_candidates), 16)

    def _take(items: list[dict[str, Any]], bucket: str) -> None:
        for entry in sorted(items, key=lambda e: (-_entry_recog(e), _entry_code(e))):
            if len(selected) >= limit:
                return
            code = _entry_code(entry)
            if code in selected_codes:
                continue
            play = _entry_play_type(entry)
            if per_play.get(play, 0) >= int(params.watch_max_per_play_type):
                continue
            item = dict(entry)
            item["shortlist_bucket"] = bucket
            selected.append(item)
            selected_codes.add(code)
            per_play[play] = per_play.get(play, 0) + 1

    _take(buckets["pattern_hit"], "pattern_hit")
    _take(buckets["track2"], "track2")
    _take(buckets["core"], "core")
    _take(buckets["recog_top"], "recog_top")

    if len(selected) < limit:
        rest = [e for e in pool if _entry_code(e) not in selected_codes]
        _take(rest, "fill")
    if not selected:
        return [], "no_candidate"
    return selected, "ok"


def validate_plan(
    plan: Any,
    *,
    use_date: _dt.date,
    entry_ref: float | None = None,
) -> dict[str, Any]:
    """作战计划必填/类型/时序校验（§6.3）；非法抛 ``WatchError``。"""
    if not isinstance(plan, Mapping):
        raise WatchError("plan 非对象")
    missing = [key for key in PLAN_REQUIRED if key not in plan]
    if missing:
        raise WatchError(f"plan 缺字段: {','.join(missing)}")
    thesis = plan.get("thesis")
    driver = plan.get("driver")
    if not isinstance(thesis, str) or not thesis.strip():
        raise WatchError("plan.thesis 不得为空")
    if not isinstance(driver, str) or not driver.strip():
        raise WatchError("plan.driver 不得为空")
    node = _iso_date(plan.get("node"))
    if node is None or node < use_date:
        raise WatchError(f"plan.node 非法或早于 use_date: {plan.get('node')!r}")
    falsify = plan.get("falsify")
    if not isinstance(falsify, list) or not falsify:
        raise WatchError("plan.falsify 须为非空数组")
    if any(not isinstance(item, str) or not item.strip() for item in falsify):
        raise WatchError("plan.falsify 含空项")
    hold = plan.get("holding_days")
    if isinstance(hold, bool) or not isinstance(hold, int) or not 1 <= hold <= 5:
        raise WatchError(f"plan.holding_days 须为 1~5: {hold!r}")
    plan_entry = _num(plan.get("entry_ref"))
    stop = _num(plan.get("stop_ref"))
    if plan_entry is None or stop is None or plan_entry <= 0 or stop <= 0:
        raise WatchError("plan.entry_ref/stop_ref 须为正数")
    if stop >= plan_entry:
        raise WatchError(f"plan.stop_ref 须低于 entry_ref: {stop} >= {plan_entry}")
    if (
        entry_ref is not None
        and math.isfinite(entry_ref)
        and entry_ref > 0
        and abs(plan_entry - entry_ref) / entry_ref > 0.15
    ):
        # 研究可给区间，但不得与 scan 参考价脱节 >15%（无基线时只作护栏）
        raise WatchError(f"plan.entry_ref 与 scan 参考价偏离 >15%: {plan_entry} vs {entry_ref}")
    track = plan.get("track")
    if track is not None and track not in TRACKS:
        raise WatchError(f"plan.track 非法: {track!r}")
    coeff = _num(plan.get("position_coeff"))
    if coeff is not None and not 0.0 <= coeff <= 1.0:
        raise WatchError(f"plan.position_coeff 须在 [0,1]: {coeff}")
    next_day_min = _num(plan.get("next_day_min"))
    if next_day_min is None:
        raise WatchError("plan.next_day_min 须为数值")
    entry_type = plan.get("entry_type")
    if not isinstance(entry_type, str) or entry_type not in ENTRY_TYPES:
        raise WatchError(f"plan_entry_type 非法: {entry_type!r}")
    entry_note = plan.get("entry_note")
    if not isinstance(entry_note, str) or not entry_note.strip():
        raise WatchError("plan_entry_note 不得为空")
    target_ref_raw = plan.get("target_ref")
    target_note_raw = plan.get("target_note")
    if target_ref_raw is None and target_note_raw is None:
        raise WatchError("plan_incomplete: 缺 target_ref/target_note")
    if target_ref_raw is not None:
        target_ref = _num(target_ref_raw)
        if target_ref is None or target_ref <= 0:
            raise WatchError(f"plan_target_ref 须为正数: {target_ref_raw!r}")
    if target_note_raw is not None and (
        not isinstance(target_note_raw, str) or not target_note_raw.strip()
    ):
        raise WatchError(f"plan_target_note 须为非空字符串: {target_note_raw!r}")
    exit_plan = plan.get("exit_plan")
    if exit_plan is None:
        raise WatchError("plan_incomplete: 缺 exit_plan")
    if not isinstance(exit_plan, Mapping):
        raise WatchError("plan_exit_plan 须为对象")
    time_node = exit_plan.get("time_node")
    if not isinstance(time_node, str) or time_node not in EXIT_TIME_NODES:
        raise WatchError(f"plan_exit_plan.time_node 非法: {time_node!r}")
    condition = exit_plan.get("condition")
    if not isinstance(condition, str) or not condition.strip():
        raise WatchError("plan_exit_plan.condition 不得为空")
    regime = plan.get("regime_dependency")
    if regime is None:
        raise WatchError("plan_incomplete: 缺 regime_dependency")
    if not isinstance(regime, Mapping):
        raise WatchError("plan_regime_dependency 须为对象")
    stage = regime.get("stage")
    if not isinstance(stage, str) or not stage.strip():
        raise WatchError("plan_regime_dependency.stage 不得为空")
    fusing = regime.get("fusing")
    if not isinstance(fusing, str) or fusing not in FUSING_STATES:
        raise WatchError(f"plan_regime_dependency.fusing 非法: {fusing!r}")
    note = regime.get("note")
    if not isinstance(note, str):
        raise WatchError("plan_regime_dependency.note 须为字符串")
    risk_reward_ref = plan.get("risk_reward_ref")
    if risk_reward_ref is not None:
        rr = _num(risk_reward_ref)
        if rr is None or rr <= 0:
            raise WatchError(f"plan_risk_reward_ref 须为正有限数: {risk_reward_ref!r}")
    return dict(plan)


def _validate_dim(name: str, raw: Any, params: BcParams) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise WatchError(f"dims.{name} 非对象")
    state = str(raw.get("state") or "")
    if state not in DIM_STATES:
        raise WatchError(f"dims.{name}.state 非法: {state!r}")
    reason = raw.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise WatchError(f"dims.{name}.reason 不得为空")
    refs = raw.get("evidence_refs")
    if not isinstance(refs, list) or any(not isinstance(r, str) or not r.strip() for r in refs):
        raise WatchError(f"dims.{name}.evidence_refs 须为字符串数组")
    if state != "insufficient" and len(refs) < int(params.research_evidence_min_refs):
        raise WatchError(
            f"dims.{name} 证据引用不足: {len(refs)} < {params.research_evidence_min_refs}"
        )
    conf = _num(raw.get("confidence", 0.0))
    if conf is None or not 0.0 <= conf <= 1.0:
        raise WatchError(f"dims.{name}.confidence 须在 [0,1]")
    return {"state": state, "reason": reason, "evidence_refs": list(refs), "confidence": conf}


def _hint_case_ids(hint: Mapping[str, Any] | None) -> set[str]:
    """机械对标提示中可用的 ``case_id`` 集合（单条或 ``cases`` 列表两种形态）。"""
    if not isinstance(hint, Mapping):
        return set()
    out: set[str] = set()
    direct = hint.get("case_id")
    if isinstance(direct, str) and direct.strip():
        out.add(direct.strip())
    cases = hint.get("cases")
    if isinstance(cases, list):
        for item in cases:
            if not isinstance(item, Mapping):
                continue
            cid = item.get("case_id")
            if isinstance(cid, str) and cid.strip():
                out.add(cid.strip())
    return out


def _validate_analog(raw: Any, *, analog_hint: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """``analog`` 历史对标校验（§6.3）。

    权威契约为**对象**（``status/case_id/match_basis/similarity/
    historical_outcome/evidence_ref/unavailable_reason``）；字符串旧形态按契约
    拒绝并给出可读原因，不做静默兼容。提供 ``analog_hint`` 时，``available``
    的 ``case_id`` 必须能在提示中找到同名案例，防止编造对标。
    """
    if raw is None:
        raise WatchError("analog_missing")
    if not isinstance(raw, Mapping):
        raise WatchError(
            "analog 须为 §6.3 对象（status/case_id/match_basis/similarity/"
            "historical_outcome/evidence_ref/unavailable_reason），字符串旧形态不受支持"
        )
    status = raw.get("status")
    if not isinstance(status, str) or status not in ANALOG_STATUSES:
        raise WatchError(f"analog.status 非法: {status!r}")
    if status == "unavailable":
        reason = raw.get("unavailable_reason")
        if not isinstance(reason, str) or not reason.strip():
            raise WatchError("analog.unavailable_reason 不得为空")
        return {"status": status, "unavailable_reason": reason}
    case_id = raw.get("case_id")
    if not isinstance(case_id, str) or not case_id.strip():
        raise WatchError("analog.case_id 不得为空")
    evidence_ref = raw.get("evidence_ref")
    if not isinstance(evidence_ref, str) or not evidence_ref.strip():
        raise WatchError("analog.evidence_ref 不得为空")
    if analog_hint is not None:
        known = _hint_case_ids(analog_hint)
        if case_id.strip() not in known:
            raise WatchError(f"analog.case_id 不在 analog_hint 中: {case_id!r}")
    basis = raw.get("match_basis")
    if (
        not isinstance(basis, list)
        or not basis
        or any(not isinstance(item, str) or not item.strip() for item in basis)
    ):
        raise WatchError("analog.match_basis 须为非空字符串数组")
    outcome = raw.get("historical_outcome")
    if not isinstance(outcome, str):
        raise WatchError("analog.historical_outcome 须为一句话字符串")
    out: dict[str, Any] = {
        "status": status,
        "case_id": case_id,
        "match_basis": list(basis),
        "historical_outcome": outcome,
        "evidence_ref": evidence_ref,
    }
    similarity = raw.get("similarity")
    if similarity is not None:
        sim = _num(similarity)
        if sim is None or not 0.0 <= sim <= 1.0:
            raise WatchError(f"analog.similarity 须在 [0,1]: {similarity!r}")
        out["similarity"] = sim
    return out


def _validate_data_quality(raw: Any) -> dict[str, Any]:
    """``data_quality`` 受控结构校验（§6.6）；缺失/非法抛 ``WatchError``。"""
    if not isinstance(raw, Mapping):
        raise WatchError("data_quality_missing")
    if set(raw) != set(DATA_QUALITY_KEYS):
        raise WatchError(f"data_quality 键必须恰为 {DATA_QUALITY_KEYS}")
    dims = raw.get("dims_with_missing")
    if not isinstance(dims, list) or any(
        not isinstance(item, str) or item not in DIM_KEYS for item in dims
    ):
        raise WatchError("data_quality.dims_with_missing 须为 DIM_KEYS 字符串数组")
    out: dict[str, Any] = {"dims_with_missing": list(dims)}
    for key in ("critical_missing", "source_degraded", "bars_ok"):
        value = raw.get(key)
        if not isinstance(value, bool):
            raise WatchError(f"data_quality.{key} 须为 bool")
        out[key] = value
    return out


class _VerdictItemError(WatchError):
    """单条 verdict 语义非法；携带受控分类供逐条隔离归类。"""

    def __init__(self, category: str, detail: str) -> None:
        super().__init__(f"{category}_invalid:{detail}")
        self.category = category
        self.detail = detail


def _validate_one_verdict(
    raw: Mapping[str, Any],
    params: BcParams,
    use_date: _dt.date | None,
    *,
    analog_hint: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """单条 verdict 语义校验（代码归属/重复由上层负责）。"""
    code = str(raw.get("code") or "").strip()
    decision = str(raw.get("decision") or "")
    if decision not in DECISIONS:
        raise _VerdictItemError("decision", f"{code} decision 非法: {decision!r}")
    confidence = _num(raw.get("confidence"))
    if confidence is None or not 0.0 <= confidence <= 1.0:
        raise _VerdictItemError("verdict", f"{code} confidence 须在 [0,1]")
    dims_raw = raw.get("dims")
    if not isinstance(dims_raw, Mapping) or set(dims_raw) != set(DIM_KEYS):
        raise _VerdictItemError("dims", f"{code} dims 键必须恰为 {DIM_KEYS}")
    try:
        dims = {name: _validate_dim(name, dims_raw[name], params) for name in DIM_KEYS}
    except WatchError as exc:
        raise _VerdictItemError("dims", str(exc)) from exc
    missing = raw.get("missing", [])
    if not isinstance(missing, list) or any(not isinstance(m, str) for m in missing):
        raise _VerdictItemError("verdict", f"{code} missing 须为字符串数组")
    risk_flags = raw.get("risk_flags", [])
    if not isinstance(risk_flags, list) or any(not isinstance(r, str) for r in risk_flags):
        raise _VerdictItemError("verdict", f"{code} risk_flags 须为字符串数组")
    try:
        analog = _validate_analog(raw.get("analog"), analog_hint=analog_hint)
    except WatchError as exc:
        raise _VerdictItemError("analog", str(exc)) from exc
    try:
        data_quality = _validate_data_quality(raw.get("data_quality"))
    except WatchError as exc:
        raise _VerdictItemError("data_quality", str(exc)) from exc
    item: dict[str, Any] = {
        "code": code,
        "decision": decision,
        "confidence": confidence,
        "dims": dims,
        "missing": list(missing),
        "risk_flags": list(risk_flags),
        "analog": analog,
        "data_quality": data_quality,
    }
    if decision == "watch_admit":
        if use_date is None:
            raise _VerdictItemError("plan", f"{code} watch_admit 须提供 use_date 以校验计划")
        try:
            item["plan"] = validate_plan(raw.get("plan"), use_date=use_date)
        except WatchError as exc:
            raise _VerdictItemError("plan", str(exc)) from exc
    return item


def _requested_codes(requested_codes: Iterable[str]) -> list[str]:
    codes = [str(c) for c in requested_codes]
    if not codes:
        raise WatchError("requested_codes 为空")
    if len(codes) != len(set(codes)):
        raise WatchError("requested_codes 重复")
    return codes


def _verdict_items(payload: Any) -> list[Any]:
    if not isinstance(payload, Mapping) or set(payload) != {"verdicts"}:
        raise WatchError("研究输出须为 {'verdicts': [...]}")
    verdicts = payload.get("verdicts")
    if not isinstance(verdicts, list):
        raise WatchError("verdicts 须为数组")
    return verdicts


def validate_llm_verdicts(
    payload: Any,
    requested_codes: Iterable[str],
    params: BcParams,
    *,
    use_date: _dt.date | None = None,
    analog_hints: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """校验第一签 LLM JSON（§8.4）；非法抛 ``WatchError``，不静默丢弃。

    ``analog_hints`` 为按代码给出的机械对标提示（证据包 ``analog_hint``）；
    提供时 ``analog.available`` 的 ``case_id`` 必须与提示一致。
    """
    codes = _requested_codes(requested_codes)
    out: dict[str, dict[str, Any]] = {}
    for raw in _verdict_items(payload):
        if not isinstance(raw, Mapping):
            raise WatchError("verdict 条目非对象")
        code = str(raw.get("code") or "").strip()
        if code not in codes:
            raise WatchError(f"verdict 代码越界/缺失: {code!r}")
        if code in out:
            raise WatchError(f"verdict 代码重复: {code}")
        hint = analog_hints.get(code) if analog_hints else None
        out[code] = _validate_one_verdict(raw, params, use_date, analog_hint=hint)
    if set(out) != set(codes):
        absent = sorted(set(codes) - set(out))
        raise WatchError(f"verdict 未覆盖全部代码: {absent}")
    return out


def validate_verdicts_isolated(
    payload: Any,
    requested_codes: Iterable[str],
    params: BcParams,
    *,
    use_date: _dt.date | None = None,
    analog_hints: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """逐条隔离版第一签校验（§8.7「单条语义非法」行）。

    整体结构非法仍抛 ``WatchError``；单条语义非法落到第二返回值
    ``invalid[code] = '<category>_invalid:<detail>'``，合法条目正常返回。
    ``analog_hints`` 口径同 :func:`validate_llm_verdicts`。
    """
    codes = _requested_codes(requested_codes)
    out: dict[str, dict[str, Any]] = {}
    invalid: dict[str, str] = {}
    seen: set[str] = set()
    for raw in _verdict_items(payload):
        if not isinstance(raw, Mapping):
            raise WatchError("verdict 条目非对象")
        code = str(raw.get("code") or "").strip()
        if code not in codes:
            raise WatchError(f"verdict 代码越界/缺失: {code!r}")
        if code in seen:
            raise WatchError(f"verdict 代码重复: {code}")
        seen.add(code)
        hint = analog_hints.get(code) if analog_hints else None
        try:
            out[code] = _validate_one_verdict(raw, params, use_date, analog_hint=hint)
        except _VerdictItemError as exc:
            invalid[code] = str(exc)
        except WatchError as exc:
            invalid[code] = f"verdict_invalid:{exc}"
    absent = sorted(set(codes) - set(out) - set(invalid))
    if absent:
        raise WatchError(f"verdict 未覆盖全部代码: {absent}")
    return out, invalid


def dim_veto_reason(verdict: Mapping[str, Any]) -> str:
    """``dim_veto:<dims>``，无 veto 返回空串（§6.5：veto 任一维 → 不做 watch）。"""
    dims = verdict.get("dims")
    if not isinstance(dims, Mapping) or set(dims) != set(DIM_KEYS):
        return ""
    vetoes = [name for name in DIM_KEYS if str((dims.get(name) or {}).get("state")) == "veto"]
    return f"dim_veto:{','.join(vetoes)}" if vetoes else ""


def check_hypothesis_binding(
    hypotheses: Mapping[str, Mapping[str, Any]] | Unknown,
    hypothesis_id: str,
) -> tuple[bool, str]:
    """机械闸第 4 条（§9.2-4 / C12）：``hypothesis_id`` 必须存在且 status=open。

    ``hypotheses`` 是 ``research_pack.load_hypotheses`` 的三态结果：
    - 读成功（``Mapping``）：id 缺失 → ``hypothesis_missing``；状态非 open
      （falsified/expired/validated/retracted）→ ``hypothesis_not_open``；二者
      均受控拒绝（无假设不入选，禁机械构造 id 落库）；
    - 读失败（``Unknown``）：保持原「缺行继续」语义，**不误拒** —— 返回
      ``(True, "hypotheses_unknown")``，失败原因已由证据包 missing 留痕。
    """
    if is_unknown(hypotheses):
        return True, "hypotheses_unknown"
    row = hypotheses.get(hypothesis_id)
    if not isinstance(row, Mapping):
        return False, "hypothesis_missing"
    if str(row.get("status") or "") != "open":
        return False, "hypothesis_not_open"
    return True, "ok"


def watch_gate(
    verdict: Mapping[str, Any],
    params: BcParams,
    *,
    use_date: _dt.date,
    entry_ref: float | None = None,
) -> tuple[bool, str]:
    """机械 watch 闸（§9.2）：全部满足才允许进第二签。返回 ``(ok, reason)``。"""
    if str(verdict.get("decision") or "") != "watch_admit":
        return False, "not_watch_admit"
    dims = verdict.get("dims")
    if not isinstance(dims, Mapping) or set(dims) != set(DIM_KEYS):
        return False, "dims_incomplete"
    veto = dim_veto_reason(verdict)
    if veto:
        return False, veto
    if bool(params.watch_require_critical_dims):
        bad = [
            name
            for name in CRITICAL_DIMS
            if str((dims.get(name) or {}).get("state")) == "insufficient"
        ]
        if bad:
            return False, f"critical_insufficient:{','.join(bad)}"
    passed = sum(1 for name in DIM_KEYS if str((dims.get(name) or {}).get("state")) == "pass")
    if passed < int(params.watch_min_dim_pass):
        return False, f"dim_pass_below:{passed}<{params.watch_min_dim_pass}"
    risks = verdict.get("risk_flags")
    if isinstance(risks, list):
        hard = sorted({str(r) for r in risks} & HARD_RISK_FLAGS)
        if hard:
            return False, f"risk_hard:{','.join(hard)}"
    try:
        validate_plan(verdict.get("plan"), use_date=use_date, entry_ref=entry_ref)
    except WatchError as exc:
        return False, f"plan_invalid:{exc}"
    data_quality = verdict.get("data_quality")
    if isinstance(data_quality, Mapping) and data_quality.get("critical_missing") is True:
        return False, "data_quality_critical"
    # ``analog.status == "unavailable"`` 不是硬闸（§6.3：无可靠对标 ≠ 否决）
    return True, "ok"


__all__ = [
    "CRITICAL_DIMS",
    "DECISIONS",
    "DIM_KEYS",
    "DIM_STATES",
    "HARD_RISK_FLAGS",
    "PLAN_REQUIRED",
    "WatchError",
    "check_hypothesis_binding",
    "select_shortlist",
    "validate_llm_verdicts",
    "validate_plan",
    "validate_verdicts_isolated",
    "watch_gate",
]
