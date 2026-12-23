"""ms 核心池 AI 签署 (2026-12-18 用户裁决: 「默认是AI签署, 同时维持人工签署备用,
人有空就签署, 没有也不会影响股票池生成」)。

两条入口, 签署者都只换 ``sign_mode`` / ``actor``, 机械闸与人工共用唯一实现:

- **连板型** (``board_tail_with_ai_sign``, ``ms_scan`` 批尾): 模型先对已签 watch 连板型成员给出结论并
  (无人工假设时) 写模型假设 → 写当日建议文件 → 对 approve 的建议行逐只 ``core_sign.sign_daily_board``
  (模式 ``model_daily_board``, 同一写事务全部复核, 一条不放宽); 多只按当日合计上限均分仓位。
- **趋势型 / 事件型** (``sign_after_review``, ``ms_review`` 批后, 已释放复核发布锁): 对复核 fit 且观察池
  已签 (人工或模型) 的成员, 模型结论 approve → ``approve_core.run_approval`` (模式
  ``review_and_model_core``); 趋势型赔率走 ``trend_ttm_odds`` (不让模型估 EPS)。

假设: 该码该路径已有 active 人工假设就用人工的; 否则由模型按评分 / 题材 / 催化写一条
``ms-{code}-{YYYYMMDD}-model`` (payload ``origin="model"`` + 模型名), 准入台账 ``ms_hypothesis`` 记
``model_upsert``; 人工可经 ``ms.cli hypothesis add --id`` 修订或作废, 已作废的模型假设不复活。

降级如实: 模型不可用 (如 HTTP 402 欠费) / 响应非法 → 全部落 pending + 原因码并写收据, 不入池、
不冒充成功、不把空池说成筛选结果; 人工备用通道 (``ms.core_sign`` / ``ms.cli approve``) 照常可用。
AI 不覆盖任何已在 core 的成员 (含人工已签)。只改研究池成员, 不下单、不接交易通道。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common import tz_utils
from my_trader_pkg.intel.model_sign import (
    MODEL,
    ModelInvalid,
    ModelUnavailable,
    call_verified,
    parse_json,
)

logger = logging.getLogger("intel.ms.ai_core_sign")

#: AI 签署记入签名载荷的 actor (模型名)
ACTOR = f"model:{MODEL}"
DECISIONS = frozenset({"approve", "reject", "pending"})
_KEYS = frozenset({"code", "decision", "reason", "thesis", "catalysts", "falsify"})
_TREND_PATHS = ("trend_surge", "event_pulse")

_INSTRUCTION = """你是中短线研究池「核心配置池」的 AI 签署者。观察池成员已经过第一签复核与观察池签署；
你只依据下面的摘要独立判断是否同意把它从观察池转入核心池（研究池，不是实盘许可，也不触发下单）。
所有机械闸（分数、空间赔率、情绪档、可交易、排雷、冷却、组合约束、仓位上限）由系统在你之后逐项复核，
你不得假设它们一定通过，也不得估算 EPS 或目标价。
每个代码给出 decision（approve|reject|pending）与非空、具体、可复核的 reason（不超过 60 字）；
并写一条逻辑假设：thesis（入池逻辑，不超过 80 字）、catalysts（催化，1-3 条字符串）、
falsify（证伪条件，1-3 条字符串，approve 时必须非空）。证据不足用 pending，风险明确用 reject。
只输出 JSON 对象：{"verdicts":[{"code":"六位代码","decision":"...","reason":"...","thesis":"...",
"catalysts":["..."],"falsify":["..."]}]}，必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""


def model_hypothesis_id(code: str, day: _dt.date) -> str:
    return f"ms-{code}-{day:%Y%m%d}-model"


def _str_list(value: Any) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ModelInvalid("假设列表字段非法")
    return [x.strip() for x in value if x.strip()][:3]


def call_core_model(
    candidates: list[dict[str, Any]], *, purpose: str, timeout: float
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """调用官方 flash 模型 (``model_sign`` 唯一实现) 并校验结构; 失败抛受控异常。"""
    codes = [str(c["code"]) for c in candidates]
    user = json.dumps(
        {
            "requested_codes": codes,
            "purpose": purpose,
            "policy": {"admission": "core (research pool only)", "deployable": False},
            "candidates": candidates,
        },
        ensure_ascii=False,
        allow_nan=False,
        default=str,
    )
    text, usage = call_verified(_INSTRUCTION, user, timeout=timeout, max_tokens=8192)
    try:
        parsed = parse_json(text)
        if not isinstance(parsed, dict) or set(parsed) != {"verdicts"}:
            raise ModelInvalid("AI 签署响应结构非法")
        items = parsed["verdicts"]
        if not isinstance(items, list):
            raise ModelInvalid("AI 签署响应结构非法")
        out: dict[str, dict[str, Any]] = {}
        for item in items:
            if not isinstance(item, dict) or set(item) != _KEYS:
                raise ModelInvalid("AI 签署条目结构非法")
            code = item["code"]
            if not isinstance(code, str) or code not in codes or code in out:
                raise ModelInvalid("AI 签署代码缺失、重复或越界")
            reason = str(item.get("reason") or "").strip()
            if item["decision"] not in DECISIONS or not reason:
                raise ModelInvalid("AI 签署结论或理由非法")
            falsify = _str_list(item["falsify"])
            thesis = str(item.get("thesis") or "").strip()
            if item["decision"] == "approve" and (not thesis or not falsify):
                raise ModelInvalid("approve 须带逻辑假设与证伪条件")
            out[code] = {
                "decision": item["decision"],
                "reason": reason,
                "thesis": thesis,
                "catalysts": _str_list(item["catalysts"]),
                "falsify": falsify,
            }
        if set(out) != set(codes):
            raise ModelInvalid("AI 签署结果不完整")
    except (ValueError, TypeError, KeyError) as exc:
        raise ModelInvalid(str(exc)) from exc
    return out, usage


def _call_or_pending(
    candidates: list[dict[str, Any]], *, purpose: str, timeout: float
) -> tuple[dict[str, dict[str, Any]], dict[str, Any], str]:
    """→ (结论, usage, 失败类型); 模型侧任何失败 → 全部 pending, 不默认批准。"""
    try:
        verdicts, usage = call_core_model(candidates, purpose=purpose, timeout=timeout)
    except (ModelUnavailable, ModelInvalid) as exc:
        kind = "unavailable" if isinstance(exc, ModelUnavailable) else "invalid"
        logger.warning("ms 核心池 AI 签署失败 (%s), 全部待签: %s", kind, str(exc)[:160])
        pending = {
            str(c["code"]): {"decision": "pending", "reason": f"ai_sign_{kind}"} for c in candidates
        }
        return pending, {"error": str(exc)[:200]}, kind
    return verdicts, usage, ""


def ensure_hypothesis(
    st: Any,
    *,
    code: str,
    path_type: str,
    day: _dt.date,
    verdict: dict[str, Any],
    usage: dict[str, Any],
) -> tuple[str, str]:
    """→ (假设号, 拒绝理由): 人工 active 优先; 否则复用或新建模型假设 (作废的不复活)。"""
    from my_trader_pkg.intel.ms.daily_core import active_hypothesis

    current = active_hypothesis(st, code, path_type)
    if current is not None:
        return str(current["hypothesis_id"]), ""
    hid = model_hypothesis_id(code, day)
    voided = [
        h
        for h in st.ms_hypotheses_list(code=code)
        if h.get("path_type") == path_type
        and (h.get("payload") or {}).get("origin") == "model"
        and h.get("status") != "active"
    ]
    if voided or st.ms_hypothesis_get(hid) is not None:  # 人工作废过 → 不复活、不另起
        return "", "model_hypothesis_voided"
    st.ms_hypothesis_upsert(
        hid,
        code,
        path_type,
        verdict["thesis"],
        catalysts=verdict["catalysts"],
        falsify=verdict["falsify"],
        payload={
            "origin": "model",
            "model": MODEL,
            "review_date": day.isoformat(),
            "input_sha256": usage.get("input_sha256"),
            "response_model": usage.get("response_model"),
            "generated_at": tz_utils.now_cn().isoformat(timespec="seconds"),
        },
    )
    st.log_admissions(
        [
            (
                day.isoformat(),
                "ms_hypothesis",
                code,
                "admitted",
                "model_upsert",
                json.dumps(
                    {"hypothesis_id": hid, "path_type": path_type, "actor": ACTOR},
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
        ]
    )
    return hid, ""


def _ai_meta(verdict: dict[str, Any], usage: dict[str, Any]) -> dict[str, Any]:
    return {
        "ai_sign": {
            "source": "model",
            "model": MODEL,
            "decision": "approve",
            "reason": verdict["reason"],
            "signed_at": tz_utils.now_cn().isoformat(timespec="seconds"),
            "input_sha256": usage.get("input_sha256"),
            "provider": usage.get("provider"),
            "response_model": usage.get("response_model"),
        }
    }


def _score_brief(score: dict[str, Any] | None) -> dict[str, Any]:
    payload = (score or {}).get("payload") or {}
    return {
        "path_type": (score or {}).get("path_type") or "",
        "total_score": (score or {}).get("total_score"),
        "odds_ratio": (score or {}).get("odds_ratio"),
        "theme_id": payload.get("theme_id") or "",
        "dims": payload.get("dims") or {},
        "board_count": payload.get("board_count"),
    }


def _hyp_brief(hyp: dict[str, Any] | None) -> dict[str, Any] | None:
    if hyp is None:
        return None
    return {
        "thesis": hyp.get("thesis"),
        "catalysts": hyp.get("catalysts") or [],
        "falsify": hyp.get("falsify") or [],
    }


def _write_receipt(path: Path, body: dict[str, Any]) -> None:
    try:
        atomic_write_json(path, {"generated_at": tz_utils.now_cn().isoformat(), **body})
    except OSError as exc:  # 收据失败不阻断已完成的签署
        logger.warning("ms 核心池 AI 签署收据写入失败: %s", str(exc)[:160])


def split_cap(daily_cap: float, used: float, n: int) -> float:
    """当日剩余连板合计额度均分给 ``n`` 只, 向下截断到 1e-6: 合计绝不超过上限。"""
    remaining = daily_cap - used
    if n <= 0 or remaining <= 0:
        return 0.0
    return math.floor(remaining / n * 1e6) / 1e6


def _enabled(cfg: Any) -> bool:
    # 与模型第二签同一开关 (生产缺省开, MT_MS_SECOND_SIGN=0 关; 直接构造的配置缺省关, 单测不触网)
    return bool(getattr(cfg, "ms_second_sign_enabled", False))


def board_tail_with_ai_sign(
    cfg: Any, st: Any, biz_date: _dt.date, fast_exit_codes: frozenset[str] = frozenset()
) -> tuple[dict[str, Any], dict[str, Any]]:
    """连板型批尾: 模型结论 + 假设 → 写建议文件 → AI 逐只单签; 返回 (建议摘要, AI 签署摘要)。

    开关关闭时只写建议 (AI 摘要为空字典), 行为与人工单签时代一致。
    """
    from my_trader_pkg.intel.ms.daily_core import (
        PATH_BOARD,
        SIGN_MODE_MODEL_DAILY_BOARD,
        SIGNED_WATCH_MODES,
        active_hypothesis,
        build_board_suggestions,
    )

    if not _enabled(cfg):
        return build_board_suggestions(cfg, st, biz_date, fast_exit_codes), {}
    core = {str(e["code"]) for e in st.ms_pool_entries(layer="core", active_only=True)}
    members = [
        e
        for e in st.ms_pool_entries(layer="watch", active_only=True)
        if e.get("path_type") == PATH_BOARD
        and str(e["code"]) not in core
        and str(e["code"]) not in fast_exit_codes
        and (e.get("payload") or {}).get("dual_sign") in SIGNED_WATCH_MODES
    ]
    ai: dict[str, Any] = {"model": MODEL, "ok": True, "failure": "", "decisions": {}}
    verdicts: dict[str, dict[str, Any]] = {}
    usage: dict[str, Any] = {}
    if members:
        briefs = [
            {
                "code": str(e["code"]),
                **_score_brief(
                    st.ms_latest_score(str(e["code"]), before=biz_date, path_type=PATH_BOARD)
                ),
                "hypothesis": _hyp_brief(active_hypothesis(st, str(e["code"]), PATH_BOARD)),
            }
            for e in members
        ]
        try:
            verdicts, usage, failure = _call_or_pending(
                briefs, purpose="board_leader daily core sign", timeout=float(cfg.ms_review_timeout)
            )
            for code, verdict in verdicts.items():
                if verdict["decision"] == "approve":
                    _hid, why = ensure_hypothesis(
                        st,
                        code=code,
                        path_type=PATH_BOARD,
                        day=biz_date,
                        verdict=verdict,
                        usage=usage,
                    )
                    if why:
                        verdict.update(decision="pending", reason=why)
        except Exception as exc:  # 不让模型阶段的意外断掉当日建议与人工单签
            logger.warning("ms 连板 AI 签署阶段异常, 全部待签: %s", str(exc)[:160])
            failure = "exception"
            verdicts = {
                str(e["code"]): {"decision": "pending", "reason": "ai_sign_exception"}
                for e in members
            }
        ai.update(ok=not failure, failure=failure, decisions=verdicts)
    suggestion = build_board_suggestions(cfg, st, biz_date, fast_exit_codes)
    approved = [
        c for c in suggestion["candidates"] if verdicts.get(c, {}).get("decision") == "approve"
    ]
    signed: list[str] = []
    rejected: list[dict[str, str]] = []
    if approved:
        from my_trader_pkg.intel.ms.core_sign import sign_daily_board

        from my_trader_pkg.intel.ms.core_sign import daily_board_used_pct

        doc = json.loads(Path(suggestion["path"]).read_bytes().decode("utf-8"))
        coeff = doc.get("env_coeff")
        daily_cap = float(cfg.ms_board_daily_cap_pct) * (
            float(coeff) if isinstance(coeff, (int, float)) and not isinstance(coeff, bool) else 0.0
        )
        try:
            used = daily_board_used_pct(st, biz_date)
        except (ValueError, TypeError, json.JSONDecodeError):
            used = daily_cap  # 合计不可核 → 不分配 (单签内亦会拒 daily_cap_unknown)
        each = split_cap(daily_cap, used, len(approved))
        for code in approved:
            if each <= 0:  # 当日合计额度已用尽或不可核 → 不调签署, 原因码如实
                rejected.append({"code": code, "reason": "daily_board_cap_exceeded"})
                continue
            try:
                ok, reason = sign_daily_board(
                    cfg,
                    st,
                    day=biz_date,
                    code=code,
                    expected_sha256=suggestion["sha256"],
                    now=tz_utils.now_cn(),
                    actor=ACTOR,
                    cap_pct=each,
                    sign_mode=SIGN_MODE_MODEL_DAILY_BOARD,
                    extra_payload=_ai_meta(verdicts[code], usage),
                )
            except Exception as exc:  # 单码签署异常可见 (写事务已回滚), 不丢建议摘要
                logger.warning("ms 连板 AI 单签异常 %s: %s", code, str(exc)[:160])
                ok, reason = False, "sign_exception"
            if ok:
                signed.append(code)
            else:
                rejected.append({"code": code, "reason": reason})
    ai.update(
        signed=signed,
        rejected=rejected,
        pending=[
            c
            for c in suggestion["candidates"]
            if c not in signed and c not in {r["code"] for r in rejected}
        ],
    )
    _write_receipt(
        Path(cfg.ms_dir) / "daily_core" / f"ms_board_ai_sign_{biz_date:%Y%m%d}.json",
        {"date": biz_date.isoformat(), "suggestion_sha256": suggestion["sha256"], **ai},
    )
    return suggestion, ai


def sign_after_review(cfg: Any, biz_date: _dt.date, *, store: Any = None) -> dict[str, Any]:
    """趋势型 / 事件型: 复核 fit 且观察池已签的成员 → AI 入 core 签署; 返回摘要 (不抛异常)。"""
    from my_trader_pkg.intel.ms.approve_core import MODEL_CORE_SIGN, run_approval
    from my_trader_pkg.intel.ms.daily_core import active_hypothesis
    from my_trader_pkg.intel.ms.second_sign import (
        DUAL_SIGN,
        HUMAN_DUAL_SIGN,
        _fit_entries,
        _read_review,
    )

    out: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "model": MODEL,
        "ok": True,
        "failure": "",
        "decisions": {},
        "signed": [],
        "rejected": [],
    }
    if not _enabled(cfg):
        return {**out, "ok": None, "failure": "disabled"}
    if biz_date != tz_utils.now_cn().date():
        return {**out, "ok": None, "failure": "not_current_day"}
    from my_trader_pkg.intel.ms.review_publication import review_hold_reason

    receipt = Path(cfg.ms_dir) / "reviews" / f"ms_ai_core_sign_{biz_date:%Y%m%d}.json"
    hold = review_hold_reason(cfg, biz_date)
    if hold:  # 复核挂起 → 整批不签, 如实可见 (批消息 + 收据), 待人工
        out.update(ok=False, failure=f"review_hold: {hold}")
        _write_receipt(receipt, out)
        return out
    try:
        projection = _read_review(cfg, biz_date)
    except ModelUnavailable as exc:
        out.update(ok=False, failure=f"review_unreadable: {str(exc)[:80]}")
        _write_receipt(receipt, out)
        return out
    own = store is None
    if own:
        from my_trader_pkg.intel.store import IntelStore

        store = IntelStore(cfg.db_path)
    st = store
    try:
        core = {str(e["code"]) for e in st.ms_pool_entries(layer="core", active_only=True)}
        watch = {str(e["code"]): e for e in st.ms_pool_entries(layer="watch", active_only=True)}
        todo: list[tuple[str, str]] = []
        for entry in _fit_entries(projection):
            code = str(entry["code"])
            w = watch.get(code)
            sign = ((w or {}).get("payload") or {}).get("dual_sign")
            if code in core or w is None or sign not in (HUMAN_DUAL_SIGN, DUAL_SIGN):
                continue
            if w.get("path_type") in _TREND_PATHS:
                todo.append((code, str(w["path_type"])))
        if not todo:
            return out
        briefs = [
            {
                "code": code,
                **_score_brief(st.ms_latest_score(code, before=biz_date, path_type=path)),
                "hypothesis": _hyp_brief(active_hypothesis(st, code, path)),
            }
            for code, path in todo
        ]
        verdicts, usage, failure = _call_or_pending(
            briefs,
            purpose="trend/event core sign after weekly review",
            timeout=float(cfg.ms_review_timeout),
        )
        out.update(ok=not failure, failure=failure, decisions=verdicts)
        for code, path in todo:
            verdict = verdicts[code]
            if verdict["decision"] != "approve":
                continue
            hid, why = ensure_hypothesis(
                st, code=code, path_type=path, day=biz_date, verdict=verdict, usage=usage
            )
            if why:
                out["rejected"].append({"code": code, "reason": why})
                continue
            result = run_approval(
                cfg,
                st,
                biz_date=biz_date,
                code=code,
                layer="core",
                hypothesis_id=hid,
                actor=ACTOR,
                sign_mode=MODEL_CORE_SIGN,
                extra_payload=_ai_meta(verdict, usage),
            )
            if result.ok:
                out["signed"].append(code)
            else:
                out["rejected"].append({"code": code, "reason": result.reason})
        return out
    except Exception as exc:  # AI 签署独立环节, 不拖垮复核批主交付
        logger.warning("ms 核心池 AI 签署异常: %s", str(exc)[:160])
        out.update(ok=False, failure=f"exception: {str(exc)[:80]}")
        return out
    finally:
        _write_receipt(receipt, out)
        if own:
            st.close()


def review_batch_note(ai: dict[str, Any]) -> str:
    """复核批消息尾注: AI 入核心池结果如实呈现 (模型不可用 ≠ 无合格标的)。"""
    if ai.get("ok") is None:
        return ""
    text = f"；AI 入核心池 {len(ai.get('signed') or [])} 只"
    if ai.get("failure"):
        text += f"（AI 签署不可用 {ai['failure']}，待人工签署）"
    if ai.get("rejected"):
        text += f"（机械闸拒 {len(ai['rejected'])} 只）"
    return text


def with_core_sign(runner: Any) -> Any:
    """包装 ``run_ms_review``: 复核批释放发布锁之后执行 AI 入 core 签署, 结果并入批消息与统计。"""

    def run(cfg: Any, today: _dt.date | None = None) -> dict[str, Any]:
        from my_trader_pkg.intel.source_registry import business_day

        result = runner(cfg, today=today)
        if not result.get("ok"):
            return result
        day = business_day(today, now=None if today is not None else tz_utils.now_cn())
        ai = sign_after_review(cfg, day)
        stats = {
            **(result.get("stats") or {}),
            "ai_core_sign_ok": ai.get("ok"),
            "ai_core_sign_failure": ai.get("failure", ""),
            "ai_core_signed_n": len(ai.get("signed") or []),
            "ai_core_rejected_n": len(ai.get("rejected") or []),
        }
        return {
            **result,
            "message": f"{result.get('message') or ''}{review_batch_note(ai)}",
            "stats": stats,
        }

    return run


__all__ = [
    "ACTOR",
    "board_tail_with_ai_sign",
    "call_core_model",
    "ensure_hypothesis",
    "model_hypothesis_id",
    "review_batch_note",
    "sign_after_review",
    "with_core_sign",
]
