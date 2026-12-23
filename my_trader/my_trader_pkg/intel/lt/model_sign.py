"""lt 模型签署: 假设起草 + 第二签 (2026-12-07 用户裁决: 人工第二签可选).

长线池晋级链原为「人工假设 → 六维快审 → 人工第二签」。裁决后:
- 缺人工假设时由官方 flash 模型起草**待人工补全**的草稿 (thesis/催化剂/证伪),
  仍缺证据则保持 ``no_hypothesis`` 诚实拒绝; 草稿不写 EPS/目标价/买卖建议;
- 六维快审 (第一签) 通过后, 第二签默认由模型独立复核: approve 写
  ``lt_approvals(stage=second, signer=model:...)``, reject 写拒绝签并留原因,
  pending 不写签 (保持缺签); 人工 ``lt cli sign`` 仍可后到覆盖。

模型调用/核验唯一实现在 ``intel.model_sign``; 本模块只做证据装配、结构校验
与落库, 不另写一套调用逻辑。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.intel.model_sign import (
    MODEL,
    ModelInvalid,
    ModelUnavailable,
    call_verified,
    parse_json,
)

logger = logging.getLogger("intel.lt.model_sign")

#: 草稿标记 (写入 thesis 前缀, 与人工假设可区分)
DRAFT_PREFIX = "【模型草拟·待人工补全】"
#: 第二签签署人 (lt_approvals.signer)
SIGNER = f"model:{MODEL}"
_DECISIONS = frozenset({"approve", "reject", "pending"})

_DRAFT_INSTRUCTION = """你是长线研究（1~3 年持有）的逻辑假设起草者。依据给出的机械评分与产业链标签，
为每只候选起草一份**待人工补全**的逻辑假设：thesis 说明为什么可能兑现（≤120 字）；
catalysts 列 1~4 条可验证的催化剂；falsify 列 2~4 条可检验的证伪条件。
不得编造财务数字、EPS、目标价或买卖建议；证据不足就直接写「证据不足，待补」。
只输出 JSON 对象：{"hypotheses":[{"code":"六位代码","thesis":"...","catalysts":["..."],"falsify":["..."]}]}，
必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""

_SIGN_INSTRUCTION = """你是长线研究池的第二签审核者，角色与第一签研究者不同。
第一签（六维快审）已给出 fit=true；你依据机械评分、假设草稿与快审结论独立复核：
假设是否可检验、催化剂与证伪条件是否具体、证据是否足够新、是否存在逻辑跳跃。
approve 仅表示「同意进入研究观察池（observe_only）」，不是买入或部署许可；
证据不足用 pending，风险或逻辑不成立用 reject。三种结论都要给出非空、具体理由。
只输出 JSON 对象：{"verdicts":[{"code":"六位代码","decision":"approve|reject|pending","reason":"理由"}]}，
必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""


def score_evidence(score: dict[str, Any] | None) -> dict[str, Any]:
    """评分行 → 签批证据摘要 (只取可核验读数, 不带原始大数据)。"""
    payload = (score or {}).get("payload") or {}
    return {
        "total_score": (score or {}).get("total_score"),
        "path_type": (score or {}).get("path_type") or "",
        "dims": payload.get("dims") or {},
        "sector_ids": payload.get("sector_ids") or [],
        "chain_bonus": payload.get("chain_bonus"),
        "price": payload.get("price"),
        "missing": payload.get("missing") or [],
    }


def _chunks(items: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def draft_hypotheses(
    cfg: Any,
    st: Any,
    items: list[dict[str, Any]],
    biz_date: _dt.date,
    *,
    timeout: float | None = None,
    enabled: bool | None = None,
) -> dict[str, str]:
    """为缺假设的候选批量起草草稿假设; 返回 code → hypothesis_id (失败项缺省)。

    ``items``: ``[{"code","path_type","score"}]``。模型不可用/结构非法 → 返回空,
    调用方按原有 ``no_hypothesis`` 路径诚实拒绝, 不伪造假设。
    """
    if not items:
        return {}
    if enabled is None:
        enabled = bool(getattr(cfg, "lt_model_sign_enabled", True))
    if not enabled:
        return {}

    out: dict[str, str] = {}
    for chunk in _chunks(items, 15):
        codes = [str(item["code"]) for item in chunk]
        payload = {
            "requested_codes": codes,
            "candidates": [
                {
                    "code": str(item["code"]),
                    "path_type": str(item.get("path_type") or ""),
                    "score": score_evidence(item.get("score")),
                }
                for item in chunk
            ],
        }
        try:
            text, _usage = call_verified(
                _DRAFT_INSTRUCTION,
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                timeout=float(timeout or cfg.lt_review_timeout),
                max_tokens=8192,
            )
            drafts = _parse_drafts(text, codes)
        except (ModelUnavailable, ModelInvalid) as exc:
            logger.warning("lt 假设草稿不可用, 保留 no_hypothesis: %s", str(exc)[:160])
            continue
        for code, draft in drafts.items():
            hyp_id = f"lt_{code}_{biz_date:%Y%m%d}_m"
            try:
                st.lt_hypothesis_upsert(
                    hyp_id,
                    code,
                    DRAFT_PREFIX + draft["thesis"],
                    catalysts=draft["catalysts"],
                    falsify=draft["falsify"],
                    horizon_months=36,
                    status=None,
                )
            except Exception as exc:  # 单码落库失败不拖垮整批
                logger.warning("lt 假设草稿落库失败 %s: %s", code, str(exc)[:120])
                continue
            out[code] = hyp_id
    return out


def _parse_drafts(text: str, codes: list[str]) -> dict[str, dict[str, Any]]:
    try:
        parsed = parse_json(text)
    except (ValueError, TypeError) as exc:
        raise ModelInvalid(f"草稿响应非法: {exc}") from exc
    if not isinstance(parsed, dict) or set(parsed) != {"hypotheses"}:
        raise ModelInvalid("草稿响应结构非法")
    if not isinstance(parsed["hypotheses"], list):
        raise ModelInvalid("草稿响应结构非法")
    out: dict[str, dict[str, Any]] = {}
    for item in parsed["hypotheses"]:
        if not isinstance(item, dict) or set(item) != {"code", "thesis", "catalysts", "falsify"}:
            raise ModelInvalid("草稿条目结构非法")
        code = item["code"]
        if not isinstance(code, str) or code not in codes or code in out:
            raise ModelInvalid("草稿代码缺失、重复或越界")
        thesis = str(item["thesis"] or "").strip()
        if not thesis or len(thesis) > 300:
            raise ModelInvalid("草稿 thesis 非法")
        catalysts = item["catalysts"]
        falsify = item["falsify"]
        if (
            not isinstance(catalysts, list)
            or not isinstance(falsify, list)
            or len(catalysts) > 6
            or not 1 <= len(falsify) <= 6
            or not all(isinstance(x, str) and x.strip() for x in catalysts + falsify)
        ):
            raise ModelInvalid("草稿催化剂/证伪条件非法")
        out[code] = {
            "thesis": thesis,
            "catalysts": [x.strip() for x in catalysts],
            "falsify": [x.strip() for x in falsify],
        }
    if set(out) != set(codes):
        raise ModelInvalid("草稿结果不完整")
    return out


def sign_second(
    cfg: Any,
    st: Any,
    *,
    code: str,
    biz_date: _dt.date,
    hyp: dict[str, Any],
    review_out: dict[str, Any],
    score: dict[str, Any] | None,
    timeout: float | None = None,
    enabled: bool | None = None,
) -> dict[str, Any]:
    """模型第二签: approve/reject 写审批签, pending 不写 (保持缺签)。

    返回 ``{"decision","reason","failed","signed"}``; 不抛异常到晋级批。
    """
    if enabled is None:
        enabled = bool(getattr(cfg, "lt_model_sign_enabled", True))
    if not enabled:
        return {
            "decision": "pending",
            "reason": "model_sign_disabled",
            "failed": True,
            "signed": False,
        }
    from my_trader_pkg.intel.store import lt_hypothesis_version

    hypothesis_id = str(hyp.get("hypothesis_id") or "")
    version = lt_hypothesis_version(hyp)
    payload = {
        "requested_codes": [code],
        "candidates": [
            {
                "code": code,
                "score": score_evidence(score),
                "hypothesis": {
                    "thesis": str(hyp.get("thesis") or ""),
                    "catalysts": hyp.get("catalysts") or [],
                    "falsify": hyp.get("falsify") or [],
                },
                "first_sign": review_out,
            }
        ],
    }
    try:
        text, _usage = call_verified(
            _SIGN_INSTRUCTION,
            json.dumps(payload, ensure_ascii=False, allow_nan=False),
            timeout=float(timeout or cfg.lt_review_timeout),
            max_tokens=8192,
        )
        decision = _parse_verdict(text, code)
    except (ModelUnavailable, ModelInvalid) as exc:
        logger.warning("lt 模型二签不可用 (%s), 保持缺签: %s", code, str(exc)[:160])
        return {
            "decision": "pending",
            "reason": f"model_sign_unavailable: {str(exc)[:80]}",
            "failed": True,
            "signed": False,
        }
    if decision["decision"] not in ("approve", "reject"):
        return {**decision, "failed": False, "signed": False}
    try:
        st.lt_approval_add(
            code,
            hypothesis_id=hypothesis_id,
            hypothesis_version=version,
            stage="second",
            decision=decision["decision"],
            signer=SIGNER,
            layer="watch",
            note=f"{DRAFT_PREFIX if str(hyp.get('thesis') or '').startswith(DRAFT_PREFIX) else ''}"
            f"模型二签 {decision['decision']}: {decision['reason']}",
        )
    except Exception as exc:  # 落签失败不抛到批; 保持缺签
        logger.warning("lt 模型二签落库失败 %s: %s", code, str(exc)[:160])
        return {
            "decision": "pending",
            "reason": f"sign_persist_failed: {str(exc)[:80]}",
            "failed": True,
            "signed": False,
        }
    return {**decision, "failed": False, "signed": True}


def _parse_verdict(text: str, code: str) -> dict[str, Any]:
    try:
        parsed = parse_json(text)
    except (ValueError, TypeError) as exc:
        raise ModelInvalid(f"二签响应非法: {exc}") from exc
    if not isinstance(parsed, dict) or set(parsed) != {"verdicts"}:
        raise ModelInvalid("二签响应结构非法")
    items = parsed["verdicts"]
    if not isinstance(items, list) or len(items) != 1:
        raise ModelInvalid("二签结果不完整")
    item = items[0]
    if not isinstance(item, dict) or set(item) != {"code", "decision", "reason"}:
        raise ModelInvalid("二签条目结构非法")
    if item["code"] != code or item["decision"] not in _DECISIONS:
        raise ModelInvalid("二签结论非法")
    reason = str(item["reason"] or "").strip()
    if not reason:
        raise ModelInvalid("二签理由为空")
    return {"decision": item["decision"], "reason": reason}


__all__ = ["DRAFT_PREFIX", "SIGNER", "draft_hypotheses", "score_evidence", "sign_second"]
