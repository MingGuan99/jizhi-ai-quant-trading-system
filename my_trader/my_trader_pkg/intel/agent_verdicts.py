"""裁决格式转换与结果装配的共享纯函数；各泳道保留独立规则、预算与提示词。"""

from __future__ import annotations

from typing import Any

_VETO_FALSE_TOKENS = frozenset({"false", "no", "0", "", "否", "无", "none", "null"})


def parse_batch(text: str) -> dict[str, Any] | None:
    from my_trader_pkg.intel.high_pool import extract_json_obj

    obj = extract_json_obj(text)
    if not isinstance(obj, dict) or not obj:
        return None
    return {str(k): v for k, v in obj.items() if isinstance(v, dict)}


def to_bool(v: Any) -> bool:
    """LLM 裁决布尔解析: 只信真布尔与 'true'/'false' 字面量 (防 'false' 字符串误判真)."""
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        return v.strip().lower() == "true"
    return False


def to_veto(v: Any) -> bool:
    """否决位解析 **fail-closed**: 只有明确的假值才算「不否决」.

    ``_to_bool`` 的保守方向只对 ``admit`` 成立 (非真即不准入); 用在 ``veto`` 上会
    反转成「非真即放行」—— 中文提示词下 ``"yes"`` / ``"是"`` / ``1`` 都是常见输出
    形态, 会让明确的一票否决被静默丢弃 (审计 2026-08-22)。
    """
    if isinstance(v, bool):
        return v
    if v is None:
        return False
    if isinstance(v, (int, float)):
        return bool(v)
    if isinstance(v, str):
        return v.strip().lower() not in _VETO_FALSE_TOKENS
    return True  # 其它类型 (dict/list 等畸形) 一律按否决


def to_score(v: Any) -> float:
    """数值转换与范围归一；非法类型由消费泳道决定降级政策。"""
    s = float(v)
    if s != s or s < 0 or s > 100:  # NaN 守卫 (NaN != NaN 为 True)
        return 0.0
    return s


def max_tokens_for(n: int, *, per_entry: int, floor: int, ceiling: int = 8192) -> int:
    """按池规模伸缩输出预算.

    原实现固定 2048/1024, 而中级池规模上界随主题池而定 (IntelConfig.pool_hard_cap
    已从 40 上调到 200): 每条裁决约 25-35 token, 大池日输出必被截断 →
    extract_json_obj 拿到不平衡片段 → 解析失败 → 每天白付费后降级
    (审计 2026-08-22)。留 1.6 倍余量, 并夹在 [floor, ceiling]。
    """
    return max(floor, min(ceiling, int(n * per_entry * 1.6) + 256))


def merge_verdicts(
    entries: list[dict[str, Any]], verdicts: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for e in entries:
        code = str(e["code"])
        v = verdicts.get(code) or {
            "score": 0.0,
            "admit": False,
            "reason": "无裁决",
            "veto": False,
            "veto_reason": "",
        }
        out.append(
            {
                **e,
                "agent_score": round(float(v.get("score") or 0.0), 1),
                "agent_reason": str(v.get("reason") or ""),
                "veto": bool(v.get("veto")),
                "veto_reason": str(v.get("veto_reason") or ""),
                "admitted": bool(v.get("admit")) and not bool(v.get("veto")),
                # 仅在裁决显式标记待复核时带出该键，不改变其它泳道条目的形状
                **({"needs_review": True} if v.get("needs_review") else {}),
            }
        )
    return out
