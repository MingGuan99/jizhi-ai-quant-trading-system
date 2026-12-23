"""ms 观察池 / 核心池审批的共用校验与落库 (2026-12-18 用户裁决: 核心池默认 AI 签署)。

原 ``ms.cli.cmd_approve`` 的全部闸门抽到本模块, 人工 CLI 与 AI 入 core 签署 (``ms.ai_core_sign``)
共用这一份实现, 禁同语义双实现。签署者只换 ``sign_mode`` / ``actor``:

- 人工 ``human_and_review`` (CLI 第二签, 可 ``--force`` 覆盖);
- AI ``review_and_model_core`` (只入 core, 不覆盖任何已存在的 core 成员, 不带 ``--force``)。

机械闸一条不放宽: 当日、复核发布锁与失败收据、假设 active、评分路径、复核当日 fit 且绑定一致、
冷却、扫描候选域、可交易与地雷、分数与空间赔率门槛、他泳道占用、仓位系数、``ms.portfolio`` 组合约束。

假设绑定的唯一例外: 模型生成的假设 (payload ``origin="model"``) 写于复核之后, 复核当时无假设
(复核行 ``hypothesis_id`` 为空) 且该假设登记的 ``review_date`` 等于复核日 ⇒ 只核评分指纹
(评分日 + 评分哈希), 假设本身的指纹随签名载荷落库。

只改研究池成员, 不下单、不接交易通道。
"""

from __future__ import annotations

import datetime as _dt
from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.num_utils import to_finite_float as _finite
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.ms import approve_guards as ag

#: 人工第二签 (周五双签, CLI)
HUMAN_SIGN = "human_and_review"
#: AI 入核心池签署 (复核 fit + 模型第二签之后, 2026-12-18 用户裁决)
MODEL_CORE_SIGN = "review_and_model_core"
#: 模型生成假设的来源标记 (人工假设无此标记或为 ``manual``)
ORIGIN_MODEL = "model"
_BOARD_HINT = "(连板型入核心池改用每日单签: python -m my_trader_pkg.intel.ms.core_sign)"


@dataclass
class ApprovalResult:
    ok: bool
    reason: str = "ok"
    #: 新入池条目缺同日收盘研究基准 (entry_price 留空, CLI 提示)
    entry_price_missing: bool = False
    #: 拒绝理由的补充说明 (CLI 原样附在理由后)
    hint: str = ""
    payload: dict[str, Any] = field(default_factory=dict)


def is_model_hypothesis(hyp: dict[str, Any] | None) -> bool:
    return ((hyp or {}).get("payload") or {}).get("origin") == ORIGIN_MODEL


def review_binding_matches(
    verdict: dict[str, Any], score: dict[str, Any], hyp: dict[str, Any], review_date: str
) -> bool:
    """复核行与当前评分 / 假设的指纹一致 (模型后补假设只核评分指纹, 见模块说明)。"""
    from my_trader_pkg.intel.ms.review import review_binding

    binding = review_binding(score, hyp)
    keys: tuple[str, ...] = tuple(binding)
    if (
        is_model_hypothesis(hyp)
        and hyp.get("updated_at") is None  # 首建后未修订; 修订过的假设一律全量核指纹
        and not verdict.get("hypothesis_id")
        and (hyp.get("payload") or {}).get("review_date") == review_date
    ):
        keys = ("score_date", "score_hash")
    return all(verdict.get(k) == binding[k] for k in keys)


def _trend_odds_from_scan(
    hyp: dict[str, Any], score: dict[str, Any], payload: dict[str, Any]
) -> tuple[str, dict[str, float | None]]:
    """人工 EPS 三情景口径: 扫描期已算好的读数 (trend_engine._trend_odds 单实现)。"""
    eps_entered = any(hyp.get(k) is not None for k in ("eps_bull", "eps_neutral", "eps_bear"))
    upside_bull = _finite(payload.get("upside_bull"))
    upside_neutral = _finite(payload.get("upside_neutral"))
    downside_bear = _finite(payload.get("downside_bear"))
    if upside_neutral is None:
        upside_neutral = _finite(score.get("upside_u"))
    if downside_bear is None:
        downside_bear = _finite(score.get("downside_d"))
    if not eps_entered:
        return "insufficient_eps_scenario", {}
    if upside_bull is None and upside_neutral is None and downside_bear is None:
        return "insufficient_pe_data", {}
    return "", {"bull": upside_bull, "neutral": upside_neutral, "bear": downside_bear}


def _trend_space(
    cfg: Any,
    st: Any,
    *,
    code: str,
    biz_date: _dt.date,
    hyp: dict[str, Any],
    score: dict[str, Any],
    payload: dict[str, Any],
    sign_mode: str,
) -> tuple[str, dict[str, float | None], dict[str, Any] | None]:
    """趋势型空间赔率三读数 → (拒绝理由, {bull, neutral, bear}, TTM 口径明细或 None)。

    人工已录 EPS 三情景时始终用扫描期读数 (人工优先); AI 签且无人工 EPS 时走 TTM 口径
    (``ms.trend_ttm_odds``, 2026-12-18 用户确认: 不让模型估 EPS)。
    """
    eps_entered = any(hyp.get(k) is not None for k in ("eps_bull", "eps_neutral", "eps_bear"))
    if sign_mode == MODEL_CORE_SIGN and not eps_entered:
        from my_trader_pkg.intel.ms.trend_ttm_odds import trend_ttm_odds

        reason, ups, detail = trend_ttm_odds(cfg, st, code=code, biz_date=biz_date, payload=payload)
        return reason, ups, detail
    reason, ups = _trend_odds_from_scan(hyp, score, payload)
    return reason, ups, None


def _core_space_gate(
    cfg: Any,
    st: Any,
    *,
    code: str,
    biz_date: _dt.date,
    hyp: dict[str, Any],
    score: dict[str, Any],
    payload: dict[str, Any],
    total: float | None,
    env_stage: str,
    sign_mode: str,
) -> tuple[bool, str, dict[str, Any]]:
    """入 core 的路径门槛 + 空间赔率快照 (§6.3/§10.1)。"""
    from my_trader_pkg.intel.ms.scoring import event_core_gate, event_space_odds, trend_core_gate

    path_type = hyp["path_type"]
    if score["biz_date"] != biz_date.isoformat():
        return False, "score_environment_stale", {}
    if path_type == "board_leader":  # 连板型只走每日单签 (2026-12-13)
        return False, "board_core_requires_daily_sign", {}
    if path_type == "trend_surge":
        reason, ups, detail = _trend_space(
            cfg,
            st,
            code=code,
            biz_date=biz_date,
            hyp=hyp,
            score=score,
            payload=payload,
            sign_mode=sign_mode,
        )
        if reason:
            return False, reason, {}
        bull, neutral, bear = ups.get("bull"), ups.get("neutral"), ups.get("bear")
        ok, reason = trend_core_gate(
            cfg,
            total_score=total,
            upside_neutral=neutral,
            upside_bull=bull,
            downside_bear=bear,
            env_stage=env_stage,
        )
        space: dict[str, Any] = {
            "upside_u": neutral,
            "downside_d": bear,
            "odds_ratio": (
                round(bull / abs(bear), 4)
                if bull is not None and bear is not None and bear != 0
                else None
            ),
        }
        if detail is not None:
            space["ttm_basis"] = detail
        return ok, reason, space
    # 事件型 (§6.3): 上行 = 同类事件历史涨幅 p25 (人工录入), 下行 = 悲观情景
    event_upside = _finite((hyp.get("payload") or {}).get("event_upside_pct"))
    ev_odds = event_space_odds(
        event_upside_pct=event_upside, downside_pct=float(cfg.ms_event_downside_pct)
    )
    ok, reason = event_core_gate(
        cfg,
        total_score=total,
        odds_ratio=_finite(ev_odds.get("odds_ratio")),
        env_stage=env_stage,
    )
    return (
        ok,
        reason,
        {
            "upside_u": _finite(ev_odds.get("upside_u")),
            "downside_d": _finite(ev_odds.get("downside_d")),
            "odds_ratio": _finite(ev_odds.get("odds_ratio")),
        },
    )


def run_approval(
    cfg: Any,
    st: Any,
    *,
    biz_date: _dt.date,
    code: str,
    layer: str,
    hypothesis_id: str,
    actor: str,
    force: bool = False,
    sign_mode: str = HUMAN_SIGN,
    extra_payload: dict[str, Any] | None = None,
) -> ApprovalResult:
    """全部闸门 + 落库 (成员写与准入台账同一事务); 拒绝不写任何库行。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.ms.review_publication import (
        ms_review_publication_lock,
        review_hold_reason,
    )

    if sign_mode not in (HUMAN_SIGN, MODEL_CORE_SIGN):
        raise ValueError(f"未知签名模式: {sign_mode!r}")
    code = str(code).strip().split(".")[0]
    if layer not in ("watch", "core") or len(code) != 6 or not code.isdigit():
        return ApprovalResult(False, "invalid_code_or_layer")
    if sign_mode == MODEL_CORE_SIGN and (layer != "core" or force):
        return ApprovalResult(False, "model_sign_core_only")
    if biz_date != now_cn().date():
        return ApprovalResult(False, "not_current_day")
    with ExitStack() as publication:
        try:
            publication.enter_context(ms_review_publication_lock(cfg))
        except OSError:
            return ApprovalResult(False, "review_publication_locked")
        hold = review_hold_reason(cfg, biz_date, code=code)
        if hold:
            return ApprovalResult(False, hold)
        return _approve_locked(
            cfg,
            st,
            biz_date=biz_date,
            code=code,
            layer=layer,
            hypothesis_id=hypothesis_id,
            actor=actor,
            force=force,
            sign_mode=sign_mode,
            extra_payload=extra_payload or {},
        )


def _approve_locked(
    cfg: Any,
    st: Any,
    *,
    biz_date: _dt.date,
    code: str,
    layer: str,
    hypothesis_id: str,
    actor: str,
    force: bool,
    sign_mode: str,
    extra_payload: dict[str, Any],
) -> ApprovalResult:
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.ms.cli import (
        REENTRY_THEME,
        _read_env_of_day,
        _resolve_env_coeff,
        approved_payload_valid,
    )
    from my_trader_pkg.intel.ms.review import review_binding
    from my_trader_pkg.intel.ms.scoring import (
        next_weekly_review_date,
        position_gate_for_payload,
        watch_gate,
    )
    from my_trader_pkg.intel.ms.second_sign import DUAL_SIGN as MODEL_WATCH_SIGN
    from my_trader_pkg.intel.tradability import check_entry
    from my_trader_pkg.market.trading_session import add_trading_days

    existing = ag.active_entry(st.ms_pool_entries(layer=layer, active_only=True), code)
    if existing is not None and not force:
        return ApprovalResult(False, "already_signed", hint="(同层活跃条目已存在, 需 --force 覆盖)")
    hyp = st.ms_hypothesis_get(hypothesis_id)
    if layer == "core" and (hyp or {}).get("path_type") == "board_leader":
        return ApprovalResult(False, "board_core_requires_daily_sign", hint=_BOARD_HINT)
    # 评分按假设路径分型取行 (ms_scores 主键含 engine 维, 2026-09-10 补缺)
    score = st.ms_latest_score(
        code, before=biz_date, path_type=str((hyp or {}).get("path_type") or "") or None
    )
    latest = st.ms_latest_review(code, before=biz_date)
    v = (latest or {}).get("verdict") or {}
    if not hyp or hyp.get("code") != code or hyp.get("status") != "active":
        return ApprovalResult(False, "hypothesis_not_active")
    if not score or score.get("path_type") != hyp.get("path_type"):
        return ApprovalResult(False, "score_path_mismatch")
    if latest is None or latest["biz_date"] != biz_date.isoformat():
        return ApprovalResult(False, "review_not_current")
    if v.get("fit") is not True or v.get("failed") is not False:
        return ApprovalResult(False, "review_not_signed")
    if not review_binding_matches(v, score, hyp, str(latest["biz_date"])):
        return ApprovalResult(False, "review_binding_changed")
    if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat()):
        return ApprovalResult(False, "reentry_cooldown")
    rejection = ag.scan_candidate_rejection(cfg, biz_date, code)
    if rejection:
        return ApprovalResult(False, rejection, hint=f"({code})")
    verdict = check_entry(cfg, code, biz_date, store=st)
    payload = score.get("payload") or {}
    if (
        verdict.banned
        or verdict.skipped
        or v.get("landmine_hit") is not False
        or payload.get("landmine_hit")
    ):
        return ApprovalResult(False, "tradability_or_landmine")
    path_type = hyp["path_type"]
    total = _finite(score.get("total_score"))
    ok, reason = watch_gate(cfg, total)
    if ok and layer == "watch":
        ok, reason = position_gate_for_payload(cfg, payload)
    # 情绪环境权威 = 当日 ms_scan 环境文件 (§6.4); 缺失退回评分行读数 (诚实降级)
    env_payload = _read_env_of_day(cfg, biz_date)
    env_today = {} if env_payload is None or is_unknown(env_payload) else env_payload
    env_stage = str(env_today.get("env_stage") or payload.get("env_stage") or "")
    env_coeff = _resolve_env_coeff(env_today, score)
    space_odds: dict[str, Any] = {"upside_u": None, "downside_d": None, "odds_ratio": None}
    if layer == "core":
        watch = ag.active_entry(st.ms_pool_entries(layer="watch", active_only=True), code)
        # 观察池成员可由人工签 (须绑定同一假设) 或模型签 (入观察池时无人工假设) 产生
        watch_sign = ((watch or {}).get("payload") or {}).get("dual_sign")
        if watch is None or watch_sign not in {HUMAN_SIGN, MODEL_WATCH_SIGN}:
            return ApprovalResult(False, "watch_not_signed")
        if watch_sign == HUMAN_SIGN and watch.get("hypothesis_id") != hyp["hypothesis_id"]:
            return ApprovalResult(False, "watch_not_signed")
        # 入 core 门槛结论取代 watch 门槛结论 (与抽取前 cmd_approve 同序)
        ok, reason, space_odds = _core_space_gate(
            cfg,
            st,
            code=code,
            biz_date=biz_date,
            hyp=hyp,
            score=score,
            payload=payload,
            total=total,
            env_stage=env_stage,
            sign_mode=sign_mode,
        )
        for getter in (st.mt_pool_entries, st.lt_pool_entries):
            if any(e["code"] == code for e in getter(layer="core", active_only=True)):
                ok, reason = False, "core_owned_by_other_lane"
    if not ok:
        return ApprovalResult(False, reason)
    cap = (
        cfg.ms_board_single_cap_pct if path_type == "board_leader" else cfg.ms_trend_single_cap_pct
    )
    coeff = env_coeff
    if _finite(cap) is None or cap <= 0 or coeff is None or not 0 <= coeff <= 1:
        return ApprovalResult(False, "invalid_position_cap")
    position_cap = float(cap) * coeff
    if layer == "core" and position_cap <= 0:
        return ApprovalResult(False, "zero_position_cap")
    theme_id = str(payload.get("theme_id") or "")
    style_mix: dict[str, Any] | None = None
    if layer == "core":
        if not theme_id:
            return ApprovalResult(False, "theme_missing")
        # 组合约束 (§9.1) 单一权威 = ms.portfolio; 此处只校验存量签名结构
        from my_trader_pkg.intel.ms.portfolio import portfolio_constraint_check, style_mix_readout

        core_now = [
            e for e in st.ms_pool_entries(layer="core", active_only=True) if e["code"] != code
        ]
        if not all(approved_payload_valid(e.get("payload") or {}) for e in core_now):
            return ApprovalResult(False, "existing_core_cap_unknown")
        ok_c, reason_c = portfolio_constraint_check(
            cfg,
            core_now,
            code=code,
            path_type=path_type,
            position_cap=position_cap,
            env_coeff=coeff,
            theme_id=theme_id,
            env_stage=env_stage,
        )
        if not ok_c:
            return ApprovalResult(False, reason_c)
        # 风格结构只读读数 (§9.1 参考, 不进绑定哈希)
        style_mix = style_mix_readout(
            cfg, core_now, path_type=path_type, position_cap=position_cap, env_stage=env_stage
        )
    inherited = {k: v for k, v in ((existing or {}).get("payload") or {}).items() if k != "ai_sign"}
    signed_payload = {
        **extra_payload,
        **inherited,
        **review_binding(score, hyp),
        "dual_sign": sign_mode,
        "actor": actor,
        "approved_at": now_cn().isoformat(),
        "review_date": latest["biz_date"],
        "position_cap": f"{position_cap:g}%",
        "review_fit": True,
        "theme_id": theme_id,
        "shadow": bool(cfg.ms_shadow),
        # 入 core 时测算的空间赔率快照 (§6.3/§10.1): 盈亏比兑现度的分子口径
        "space_odds": space_odds,
        **({"style_mix": style_mix} if style_mix is not None else {}),
    }
    entry_price = (existing or {}).get("entry_price")
    missing_basis = False
    if existing is None:
        basis = ag.research_entry_basis(code, biz_date)
        entry_price = basis["price"]
        signed_payload["entry_basis"] = basis["meta"]
        missing_basis = entry_price is None
    # 成员写与准入台账写同一事务 (MS-N07): 台账失败时成员不得已生效
    admission_rows = ag.admission_rows_for_approve(
        existing=existing,
        force=force,
        biz_date=biz_date,
        layer=layer,
        code=code,
        signed_payload=signed_payload,
    )
    st.ms_pool_upsert_and_log(
        code,
        layer,
        path_type=path_type,
        hypothesis_id=hyp["hypothesis_id"],
        entered_at=(existing or {}).get("entered_at") or biz_date.isoformat(),
        entry_price=entry_price,
        next_review=(
            add_trading_days(biz_date, 1).isoformat()
            if path_type == "board_leader"
            else next_weekly_review_date(biz_date).isoformat()
        ),
        payload=signed_payload,
        admission_rows=admission_rows,
    )
    return ApprovalResult(True, "ok", entry_price_missing=missing_basis, payload=signed_payload)


__all__ = [
    "HUMAN_SIGN",
    "MODEL_CORE_SIGN",
    "ORIGIN_MODEL",
    "ApprovalResult",
    "is_model_hypothesis",
    "review_binding_matches",
    "run_approval",
]
