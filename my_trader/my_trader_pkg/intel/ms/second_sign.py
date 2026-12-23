"""ms.watch 模型第二签 (2026-12-07 用户裁决: 人工第二签可选, 默认 DeepSeek Flash).

第一签 = `ms_review` 五维快评 (fit=True 只是建议, `final.admitted` 恒 False, 不入池)。
第二签 = 本模块的独立模型审核: 只喂第一签摘要 + 机械闸读数, 不给全量证据包
(与第一签角色独立); 结论 approve 才写 `ms.watch` (observe_only, 无人工假设),
reject / pending 只留痕。人工 `ms.cli approve` 仍是有效签署者且优先级更高:
人工签 (``dual_sign=human_and_review``) 不被模型覆盖, 人工 `--force` 可覆盖模型签。

纪律 (与 `st.second_sign` 同源):
- 只用官方 ``deepseek-flash``, 校验 provider/实际型号/结束原因; 不符即 pending,
  绝不默认批准, 不切备用供应商冒充完成;
- 模型不可用 / 超时 / 响应结构非法 → 全部 pending, 周批照常成功 (二签是独立环节,
  失败不等于复核失败, 更不等于空池结论);
- 机械闸与人工审批同源: 扫描候选域 / 可投性 / 排雷 / watch 分数门槛 / 再入冷却,
  本模块只换签署者, 不新增第二套判据;
- 可追溯: 结论、输入摘要、实际模型、时间与理由落
  ``ms_pools/reviews/ms_second_sign_<YYYYMMDD>.json``。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.model_sign import (
    MODEL,
    MODEL_VERSIONS,
    ModelInvalid as _ModelInvalid,
    ModelUnavailable as _ModelUnavailable,
    call_verified,
    parse_json,
)
from my_trader_pkg.intel.ms.approve_guards import scan_candidate_rejection
from my_trader_pkg.intel.ms.scoring import watch_gate
from my_trader_pkg.intel.ms.scoring import position_gate_for_payload

logger = logging.getLogger("intel.ms.second_sign")

#: 模型二签的成员标记; 人工签为 human_and_review (cli.cmd_approve)
DUAL_SIGN = "review_and_model"
HUMAN_DUAL_SIGN = "human_and_review"
DECISIONS = frozenset({"approve", "reject", "pending"})
#: 再入冷却台账泳道标识 (与 cli.REENTRY_THEME 同值)
REENTRY_THEME = "ms"

_INSTRUCTION = """你是中短线研究池的第二签审核者，角色与第一签研究者不同。
第一签已经给出 fit=true 的结论；你只依据下面这段摘要独立复核，不得调用工具、不得改写来源数据。
判断要点：路径分型与分数是否自洽、排雷与可投性是否确实通过、环境档与仓位系数是否允许、证据是否足够新。
approve 仅表示「同意进入研究观察池（observe_only）」，绝不是实盘许可，也不代表允许进入核心池；
证据不足用 pending，风险明确用 reject。三种结论都必须给出非空、具体、可复核的理由（每条不超过 60 字）。
只输出 JSON 对象：{"verdicts":[{"code":"六位代码","decision":"approve|reject|pending","reason":"理由"}]}，
必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""


def _fit_entries(projection: dict[str, Any]) -> list[dict[str, Any]]:
    """第一签 fit=True 且未失败、未命中排雷的条目 (第二签候选域)。"""
    out: list[dict[str, Any]] = []
    for entry in projection.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        verdict = (entry.get("reviews") or {}).get("ms_review") or {}
        if (
            verdict.get("fit") is True
            and verdict.get("failed") is False
            and verdict.get("landmine_hit") is False
            and entry.get("code")
        ):
            out.append(entry)
    return out


def _evidence(
    entry: dict[str, Any], score: dict[str, Any] | None, env: dict[str, Any]
) -> dict[str, Any]:
    """第二签证据摘要 (只给结论与机械读数, 不给全量证据包以保持角色独立)。

    引擎 A (board) 的因子在 ``payload.factors``; 引擎 B (trend) 的因子平铺在
    payload 顶层, 两代结构都要取到, 否则二签只看空快照只能 pending。
    """
    verdict = (entry.get("reviews") or {}).get("ms_review") or {}
    payload = (score or {}).get("payload") or {}
    raw_factors = payload.get("factors")
    factors = raw_factors if isinstance(raw_factors, dict) else payload
    return {
        "code": str(entry.get("code")),
        "theme_id": entry.get("theme_id") or payload.get("theme_id") or "",
        "engine": (score or {}).get("engine") or "",
        "path_type": (score or {}).get("path_type") or "",
        "total_score": (score or {}).get("total_score"),
        "factor_snapshot": {
            key: factors.get(key)
            for key in (
                "mom20",
                "mom60",
                "ret5",
                "ret20",
                "bias20",
                "rps120",
                "rps250",
                "ma_bull",
                "dd_52w_pct",
                "board_count",
                "volume_ratio",
            )
        },
        "first_sign": {
            "score": verdict.get("score"),
            "dims": verdict.get("dims") or {},
            "reason": verdict.get("reason") or "",
        },
        "environment": {"stage": env.get("env_stage") or "", "coeff": env.get("env_coeff")},
    }


def _call_model(
    system: str, user: str, codes: list[str], timeout: float
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """调用官方 deepseek-flash 并校验实际模型; 失败抛受控异常 (调用方落 pending)。"""
    text, usage = call_verified(system, user, timeout=timeout, max_tokens=8192)
    try:
        parsed = parse_json(text)
        if not isinstance(parsed, dict) or set(parsed) != {"verdicts"}:
            raise _ModelInvalid("二签响应结构非法")
        if not isinstance(parsed["verdicts"], list):
            raise _ModelInvalid("二签响应结构非法")
        out: dict[str, dict[str, Any]] = {}
        for item in parsed["verdicts"]:
            if not isinstance(item, dict) or set(item) != {"code", "decision", "reason"}:
                raise _ModelInvalid("二签条目结构非法")
            code = item["code"]
            if not isinstance(code, str) or code not in codes or code in out:
                raise _ModelInvalid("二签代码缺失、重复或越界")
            if item["decision"] not in DECISIONS or not str(item.get("reason") or "").strip():
                raise _ModelInvalid("二签结论或理由非法")
            out[code] = {"decision": item["decision"], "reason": str(item["reason"]).strip()}
        if set(out) != set(codes):
            raise _ModelInvalid("二签结果不完整")
    except (ValueError, TypeError, KeyError) as exc:
        raise _ModelInvalid(str(exc)) from exc
    return out, usage


def _mechanical_rejection(
    cfg: Any, st: Any, biz_date: _dt.date, code: str, score: dict[str, Any] | None
) -> str | None:
    """模型签入池前的机械闸 (与人工审批同源, 任一不过即拒)。"""
    from my_trader_pkg.intel.tradability import check_entry

    ok, reason = watch_gate(cfg, (score or {}).get("total_score"))
    if not ok:
        return reason
    score_payload = (score or {}).get("payload") or {}
    ok, reason = position_gate_for_payload(cfg, score_payload)
    if not ok:
        return reason
    rejection = scan_candidate_rejection(cfg, biz_date, code)
    if rejection:
        return rejection
    verdict = check_entry(cfg, code, biz_date, store=st)
    if verdict.banned or verdict.skipped:
        return "tradability_blocked"
    if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat(), as_of=biz_date):
        return "reentry_cooldown"
    return None


def _upsert_watch(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    entry: dict[str, Any],
    *,
    decision: dict[str, Any],
    score: dict[str, Any] | None,
    usage: dict[str, Any],
    existing: dict[str, Any] | None,
) -> dict[str, Any]:
    """approve 落库: 写 ms.watch 成员 + 准入台账 (同一事务)。"""
    from my_trader_pkg.intel.ms.approve_guards import research_entry_basis
    from my_trader_pkg.intel.ms.scoring import next_weekly_review_date
    from my_trader_pkg.market.trading_session import add_trading_days

    code = str(entry["code"])
    verdict = (entry.get("reviews") or {}).get("ms_review") or {}
    # 入池日 = 实际签署日 (回补历史复核时不把成员倒签到复核日); 复核日只进
    # payload.review_date。正常周五批 signed_day == biz_date, 行为不变。
    signed_day = now_cn().date()
    payload = {
        **((existing or {}).get("payload") or {}),
        "dual_sign": DUAL_SIGN,
        "observe_only": True,
        "deployable": False,
        "review_date": biz_date.isoformat(),
        "review_fit": True,
        "path_type": (score or {}).get("path_type") or "",
        "first_sign": {
            "date": biz_date.isoformat(),
            "score": verdict.get("score"),
            "dims": verdict.get("dims") or {},
            "reason": verdict.get("reason") or "",
        },
        "second_sign": {
            "source": "model",
            "model": MODEL,
            "decision": "approve",
            "reason": decision["reason"],
            "signed_at": now_cn().isoformat(),
            "input_sha256": usage.get("input_sha256"),
            "provider": usage.get("provider"),
            "response_model": usage.get("response_model"),
        },
    }
    basis = research_entry_basis(code, biz_date)
    entry_price = (existing or {}).get("entry_price")
    if entry_price is None:
        entry_price = basis.get("price")
        payload["entry_basis"] = basis.get("meta")
    admission_rows = [
        (
            biz_date.isoformat(),
            "ms_watch",
            code,
            "admitted",
            f"review_and_model:{MODEL}",
            json.dumps(payload, ensure_ascii=False, allow_nan=False),
        )
    ]
    st.ms_pool_upsert_and_log(
        code,
        "watch",
        path_type=str((score or {}).get("path_type") or ""),
        hypothesis_id=(existing or {}).get("hypothesis_id"),
        entered_at=(existing or {}).get("entered_at") or signed_day.isoformat(),
        entry_price=entry_price,
        next_review=str((existing or {}).get("next_review") or "")
        or (
            add_trading_days(signed_day, 1).isoformat()
            if str((score or {}).get("path_type") or "") == "board_leader"
            else next_weekly_review_date(signed_day).isoformat()
        ),
        payload=payload,
        admission_rows=admission_rows,
    )
    return {"code": code, "decision": "approve", "entry_price": entry_price}


def _read_review(cfg: Any, day: _dt.date) -> dict[str, Any]:
    path = cfg.ms_dir / "reviews" / f"ms_review_{day:%Y%m%d}.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise _ModelUnavailable(f"复核产物不可读: {exc}") from exc
    if not isinstance(raw, dict) or raw.get("date") not in (
        day.isoformat(),
        day.strftime("%Y%m%d"),
    ):
        raise _ModelUnavailable("复核产物业务日不匹配")
    return raw


def _write_receipt(cfg: Any, day: _dt.date, result: dict[str, Any]) -> None:
    path = cfg.ms_dir / "reviews" / f"ms_second_sign_{day:%Y%m%d}.json"
    body = {"generated_at": now_cn().isoformat(), **result}
    try:
        atomic_write_json(path, body)
    except OSError as exc:  # 收据失败不阻断已完成的签署
        logger.warning("ms 二签收据写入失败: %s", str(exc)[:160])


def run_after_review(
    cfg: Any,
    st: Any,
    day: _dt.date,
    projection: dict[str, Any],
    *,
    current_day: bool,
    all_failed: bool,
) -> tuple[dict[str, Any], str]:
    """周批收尾: 当日且 fit>0 时执行模型二签, 返回 (统计片段, 文案片段)。

    非当日/无 fit/开关关闭 → 原样返回「未改变池成员」口径; 二签异常只降级,
    不向周批主流程抛出 (失败不等于复核失败, 更不等于空池结论)。
    """
    if (
        all_failed
        or not current_day
        or not _fit_entries(projection)
        or not getattr(cfg, "ms_second_sign_enabled", True)
    ):
        return (
            {
                "second_sign_model": "",
                "second_sign_ok": None,
                "second_sign_applied_n": 0,
                "second_sign_pending_n": 0,
                "second_sign_failure": "",
            },
            "；未改变池成员（无 fit 候选或非当日）",
        )
    try:
        result = sign_from_review(cfg, st, day, projection)
    except Exception as exc:  # 二签独立环节, 不阻断周批主交付
        logger.warning("ms 模型二签异常 (不阻断周批): %s", str(exc)[:160])
        result = {"ok": False, "failure": "exception", "applied": []}
    applied = len(result.get("applied") or [])
    pending = sum(
        1 for item in (result.get("decisions") or {}).values() if item.get("decision") == "pending"
    )
    note = f"；模型二签入观察池 {applied} 只" + (f"（待审 {pending} 只）" if pending else "")
    stats = {
        "second_sign_model": result.get("model", ""),
        "second_sign_ok": result.get("ok"),
        "second_sign_applied_n": applied,
        "second_sign_pending_n": pending,
        "second_sign_failure": result.get("failure", ""),
    }
    return stats, note


def sign_from_review(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    projection: dict[str, Any] | None = None,
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    """对当日复核 fit 条目执行模型第二签; approve 写 ms.watch。

    幂等: 人工签条目跳过 (模型不得覆盖人工); 同日重复调用时已由模型签且复核日
    相同的条目重签覆盖自身, 不产生重复成员 (ms_pool_entries 主键 code+layer)。
    任何模型侧失败都落 pending 并返回 ``ok=False``; 不向周批主流程抛出。
    """
    day = biz_date
    try:
        payload = projection if projection is not None else _read_review(cfg, day)
    except _ModelUnavailable as exc:
        logger.warning("ms 模型二签跳过: %s", str(exc)[:160])
        return {"date": day.isoformat(), "model": MODEL, "ok": False, "failure": f"review_{exc}"}
    entries = _fit_entries(payload)
    result: dict[str, Any] = {
        "date": day.isoformat(),
        "model": MODEL,
        "requested": len(entries),
        "ok": True,
        "decisions": {},
        "applied": [],
        "skipped": [],
    }
    if not entries:
        return result

    existing = {e["code"]: e for e in st.ms_pool_entries(layer="watch", active_only=True)}
    # 人工签优先: 已由人工写入的条目不进入模型候选域 (模型不得覆盖人工)
    todo = [
        e
        for e in entries
        if ((existing.get(str(e["code"])) or {}).get("payload") or {}).get("dual_sign")
        != HUMAN_DUAL_SIGN
    ]
    if not todo:
        result["skipped"] = [{"code": str(e["code"]), "reason": "human_signed"} for e in entries]
        return result

    env_value = payload.get("env")
    env: dict[str, Any] = dict(env_value) if isinstance(env_value, dict) else {}
    if not env:
        # 复核产物不带环境段; 当日 ms_env 文件是情绪档/系数的权威落盘 (见 cli 同源)。
        from my_trader_pkg.intel.ms.pools import _env_file_path

        try:
            loaded = json.loads(_env_file_path(cfg, day).read_text(encoding="utf-8"))
            env = loaded if isinstance(loaded, dict) else {}
        except (OSError, ValueError):
            env = {}
    scores: dict[str, dict[str, Any] | None] = {
        str(e["code"]): st.ms_latest_score(str(e["code"]), before=day) for e in todo
    }
    evidence = {str(e["code"]): _evidence(e, scores[str(e["code"])], env) for e in todo}
    user = json.dumps(
        {
            "requested_codes": [str(e["code"]) for e in todo],
            "policy": {"admission": "watch only", "deployable": False, "observe_only": True},
            "environment": env,
            "candidates": list(evidence.values()),
        },
        ensure_ascii=False,
        allow_nan=False,
    )
    try:
        verdicts, usage = _call_model(
            _INSTRUCTION,
            user,
            [str(e["code"]) for e in todo],
            float(timeout or cfg.ms_review_timeout),
        )
    except (_ModelUnavailable, _ModelInvalid) as exc:
        kind = "unavailable" if isinstance(exc, _ModelUnavailable) else "invalid"
        logger.warning("ms 模型二签失败 (%s), 全部待审: %s", kind, str(exc)[:160])
        result.update(
            ok=False,
            failure=kind,
            decisions={
                str(e["code"]): {"decision": "pending", "reason": f"second_sign_{kind}"}
                for e in todo
            },
        )
        _write_receipt(cfg, day, result)
        return result

    for code, item in verdicts.items():
        result["decisions"][code] = item
        if item["decision"] != "approve":
            continue
        current = existing.get(code)
        if ((current or {}).get("payload") or {}).get("dual_sign") == HUMAN_DUAL_SIGN:
            result["skipped"].append({"code": code, "reason": "human_signed"})
            continue
        rejection = _mechanical_rejection(cfg, st, day, code, scores.get(code))
        if rejection:
            result["skipped"].append({"code": code, "reason": rejection})
            continue
        try:
            result["applied"].append(
                _upsert_watch(
                    cfg,
                    st,
                    day,
                    next(e for e in todo if str(e["code"]) == code),
                    decision=item,
                    score=scores.get(code),
                    usage=usage,
                    existing=current,
                )
            )
        except Exception as exc:  # 单码落库失败不拖垮整批
            logger.warning("ms 模型二签落库失败 %s: %s", code, str(exc)[:160])
            result["skipped"].append({"code": code, "reason": "persist_failed"})
    result["usage"] = {
        key: usage.get(key)
        for key in ("provider", "response_model", "input_tokens", "output_tokens", "latency_ms")
    }
    _write_receipt(cfg, day, result)
    return result


__all__ = [
    "DUAL_SIGN",
    "HUMAN_DUAL_SIGN",
    "MODEL",
    "MODEL_VERSIONS",
    "run_after_review",
    "sign_from_review",
]
