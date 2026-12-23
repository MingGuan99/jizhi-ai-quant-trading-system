"""mt 模型签署: 缺失假设起草 + 核心池第二签 (2026-12-07 用户裁决).

中线池晋级链原为「人工假设 → 六维快审 → 人工第二签 (mt_core 月度重评)」。
裁决后:
- 快审 fit=True 但仍缺假设的观察成员, 由官方 flash 模型起草「待人工补全」草稿
  (thesis/催化剂/证伪条件; 不写 EPS/目标价/买卖建议), 草稿失败保持
  ``no_hypothesis`` 诚实拒绝;
- 核心池建议名单在发布前由模型独立第二签: approve 保留, reject/pending 撤销
  准入并写入 ``gate_rejects``; 人工审批仍可后到覆盖 (``dual_sign`` 留痕)。

模型调用/核验唯一实现在 ``intel.model_sign``。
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

logger = logging.getLogger("intel.mt.model_sign")

DRAFT_PREFIX = "【模型草拟·待人工补全】"
SIGNER = f"model:{MODEL}"
_DECISIONS = frozenset({"approve", "reject", "pending"})

_DRAFT_INSTRUCTION = """你是中线研究（6~18 个月持有）的逻辑假设起草者。依据给出的题材、层级与快审结论，
为每只候选起草一份**待人工补全**的逻辑假设：thesis 说明为什么可能兑现（≤120 字）；
catalysts 列 1~4 条可验证的催化剂；falsify 列 2~4 条可检验的证伪条件。
不得编造财务数字、EPS、目标价或买卖建议；证据不足就写「证据不足，待补」。
只输出 JSON 对象：{"hypotheses":[{"code":"六位代码","thesis":"...","catalysts":["..."],"falsify":["..."]}]}，
必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""

_SIGN_INSTRUCTION = """你是中线核心池的第二签审核者，角色与第一签快审者不同。
第一签 (六维快审) 已给出 fit=true；你依据评分、假设草稿、题材层级与快审结论独立复核：
逻辑是否可检验、证据是否足够新、是否只是题材情绪。approve 仅表示「进入核心建议名单
（研究域, 不部署）」，不是买入许可；证据不足用 pending，逻辑不成立或风险明确用 reject。
只输出 JSON 对象：{"verdicts":[{"code":"六位代码","decision":"approve|reject|pending","reason":"理由"}]}，
必须且只能覆盖 requested_codes 中的全部代码，不得输出其他字段。"""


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
    """为 fit=True 且缺假设的观察成员批量起草草稿; 返回 code → hypothesis_id。"""
    if not items:
        return {}
    if enabled is None:
        enabled = bool(getattr(cfg, "mt_model_sign_enabled", True))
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
                    "name": str(item.get("name") or ""),
                    "theme": str(item.get("theme") or ""),
                    "tier": str(item.get("tier") or ""),
                    "verify_points": list(item.get("verify_points") or [])[:5],
                    "first_sign": item.get("review") or {},
                }
                for item in chunk
            ],
        }
        try:
            text, _usage = call_verified(
                _DRAFT_INSTRUCTION,
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                timeout=float(timeout or cfg.mt_review_timeout),
                max_tokens=8192,
            )
            drafts = _parse_drafts(text, codes)
        except (ModelUnavailable, ModelInvalid) as exc:
            logger.warning("mt 假设草稿不可用, 保留 no_hypothesis: %s", str(exc)[:160])
            continue
        for code, draft in drafts.items():
            hyp_id = f"mt_{code}_{biz_date:%Y%m%d}_m"
            try:
                st.mt_hypothesis_upsert(
                    hyp_id,
                    code,
                    DRAFT_PREFIX + draft["thesis"],
                    catalysts=draft["catalysts"],
                    falsify=draft["falsify"],
                    horizon_months=18,
                    status=None,
                )
            except Exception as exc:
                logger.warning("mt 假设草稿落库失败 %s: %s", code, str(exc)[:120])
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
        catalysts, falsify = item["catalysts"], item["falsify"]
        if not thesis or len(thesis) > 300:
            raise ModelInvalid("草稿 thesis 非法")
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


def sign_core(
    cfg: Any,
    st: Any,
    items: list[dict[str, Any]],
    biz_date: _dt.date,
    *,
    timeout: float | None = None,
    enabled: bool | None = None,
) -> dict[str, dict[str, Any]]:
    """核心建议名单模型第二签; 返回 code → {decision,reason} (失败项 pending)。"""
    if not items:
        return {}
    if enabled is None:
        enabled = bool(getattr(cfg, "mt_model_sign_enabled", True))
    if not enabled:
        return {
            str(i["code"]): {"decision": "pending", "reason": "model_sign_disabled"} for i in items
        }
    codes = [str(item["code"]) for item in items]
    payload = {
        "requested_codes": codes,
        "candidates": [
            {
                "code": str(item["code"]),
                "name": str(item.get("name") or ""),
                "theme": str(item.get("theme") or ""),
                "tier": str(item.get("tier") or ""),
                "score": item.get("score") or {},
                "hypothesis": item.get("hypothesis") or {},
                "first_sign": item.get("review") or {},
                "space": item.get("space") or {},
            }
            for item in items
        ],
    }
    try:
        text, _usage = call_verified(
            _SIGN_INSTRUCTION,
            json.dumps(payload, ensure_ascii=False, allow_nan=False),
            timeout=float(timeout or cfg.mt_review_timeout),
            max_tokens=8192,
        )
        return _parse_verdicts(text, codes)
    except (ModelUnavailable, ModelInvalid) as exc:
        logger.warning("mt 模型二签不可用, 全部待审: %s", str(exc)[:160])
        return {
            code: {"decision": "pending", "reason": f"model_sign_unavailable: {str(exc)[:80]}"}
            for code in codes
        }


def _parse_verdicts(text: str, codes: list[str]) -> dict[str, dict[str, Any]]:
    try:
        parsed = parse_json(text)
    except (ValueError, TypeError) as exc:
        raise ModelInvalid(f"二签响应非法: {exc}") from exc
    if not isinstance(parsed, dict) or set(parsed) != {"verdicts"}:
        raise ModelInvalid("二签响应结构非法")
    items = parsed["verdicts"]
    if not isinstance(items, list):
        raise ModelInvalid("二签响应结构非法")
    out: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict) or set(item) != {"code", "decision", "reason"}:
            raise ModelInvalid("二签条目结构非法")
        code = item["code"]
        if not isinstance(code, str) or code not in codes or code in out:
            raise ModelInvalid("二签代码缺失、重复或越界")
        reason = str(item["reason"] or "").strip()
        if item["decision"] not in _DECISIONS or not reason:
            raise ModelInvalid("二签结论或理由非法")
        out[code] = {"decision": item["decision"], "reason": reason}
    if set(out) != set(codes):
        raise ModelInvalid("二签结果不完整")
    return out


__all__ = ["DRAFT_PREFIX", "SIGNER", "draft_hypotheses", "sign_core"]
