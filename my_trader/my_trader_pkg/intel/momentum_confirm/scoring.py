"""动能确认打分层 (SPEC v2 §7, P1) —— 四组加权合成 + 分档 + 排序截断.

设计要点 (与 SPEC v2 §7 一致, 违反即回归):
- **E 环境组不进个股合成分**: 环境是标量, 经环境闸 (§7.2) 与总仓系数 (§8.1)
  生效; 进入截面标准化会恒为 0, 徒增噪声;
- **缺失组剔除 + 剩余权重归一** (对齐 ``st/scoring.five_dim_score`` 语义),
  全缺 → None (不参与, 不补零);
- **合成分映射为截面分位 0-100** 供分档与展示 (相对分档: A = 前 ``grade_a``
  分位, 不表示绝对优劣); 原始 z 加权和保留供审计;
- **排序决胜机械可复现**: 分数 → P 组 z → T 组 z → 成交额;
- 排序截断只做「取前 N」, 不做阈值触发 (V4: 禁止单一阈值触发线).

纯函数优先: 输入为 ``factors.normalize_rows`` 的输出 (已截面标准化)。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("intel.momentum_confirm.scoring")

# 组间权重初值 (SPEC §7.1; P 组最高 = 核心确认信号, 标定域)
DEFAULT_WEIGHTS: dict[str, float] = {"T": 0.25, "P": 0.35, "M": 0.25, "L": 0.15}
# 分档阈值 (截面分位 0-100; 须经 §12 标定)
_GRADE_A_PCT = 70.0
_GRADE_B_PCT = 50.0


@dataclass(frozen=True)
class ScoredCandidate:
    """打分结果 (raw_total 供审计, score 为截面分位 0-100)."""

    code: str
    raw_total: float
    score: float
    grade: str
    group_z: dict[str, float | None] = field(default_factory=dict)
    theme_ids: tuple[str, ...] = ()
    amount: float = 0.0
    missing_groups: tuple[str, ...] = ()


def combine(
    weights: dict[str, float] | None, group_z: dict[str, float | None]
) -> tuple[float | None, tuple[str, ...]]:
    """组 z 加权合成: 缺失组剔除 + 剩余权重归一; 全缺或权重和 <=0 → None."""
    w = dict(DEFAULT_WEIGHTS if weights is None else weights)
    present = {g: float(v) for g, v in group_z.items() if v is not None and g in w}
    # 缺失判定按权重表 (而非传入 dict 的键): 调用方传部分组时同样正确
    missing = tuple(sorted(g for g in w if group_z.get(g) is None))
    # MC-V2-03: 非有限组 z / 权重 → 整行拒绝 (不当作缺失组归一, 否则单个 NaN/inf
    # 会让其余组撑出满分); 坏组计入 missing 供审计
    bad = tuple(sorted(g for g, v in present.items() if not math.isfinite(v)))
    if bad or any(not math.isfinite(float(x)) or x < 0 for x in w.values()):
        return None, tuple(sorted({*missing, *bad}))
    if not present:
        return None, missing
    w_sum = sum(w[g] for g in present)
    if w_sum <= 0:
        return None, missing
    total = sum(w[g] * v for g, v in present.items()) / w_sum
    if not math.isfinite(total):
        return None, missing
    return total, missing


def percentile_scores(raw_totals: dict[str, float]) -> dict[str, float]:
    """把原始合成分映射为截面分位 0-100 (最高者 100; 单点 → 100)."""
    if not raw_totals:
        return {}
    bad = sorted(c for c, v in raw_totals.items() if not math.isfinite(v))
    if bad:
        raise ValueError(f"原始合成分含非有限值, 拒绝排序: {bad}")
    ordered = sorted(raw_totals.values())
    n = len(ordered)
    if n == 1:
        return {next(iter(raw_totals)): 100.0}
    out: dict[str, float] = {}
    for code, val in raw_totals.items():
        # 排名分位: 小于等于该值者占比 (含自身), 并列同分
        rank = sum(1 for x in ordered if x <= val)
        out[code] = round(100.0 * rank / n, 2)
    return out


def grade_of(score: float, *, a: float = _GRADE_A_PCT, b: float = _GRADE_B_PCT) -> str:
    """截面分位 → 档位 (A/B/C; 相对分档, 不表示绝对优劣)."""
    if score >= a:
        return "A"
    if score >= b:
        return "B"
    return "C"


def score_rows(
    rows: Sequence[dict[str, Any]], *, weights: dict[str, float] | None = None
) -> list[ScoredCandidate]:
    """``factors.normalize_rows`` 输出 → 打分候选 (含分档), 按分降序.

    ``rows`` 元素形如 ``{"code","z","theme_ids","amount"}`` (见 factors 模块)。
    """
    from my_trader_pkg.intel.momentum_confirm.factors import group_zs

    totals: dict[str, float] = {}
    staged: dict[str, tuple[dict[str, float | None], tuple[str, ...]]] = {}
    for r in rows:
        code = str(r.get("code") or "")
        if not code:
            continue
        gz = group_zs(dict(r.get("z") or {}))
        total, missing = combine(weights, gz)
        staged[code] = (gz, missing)
        if total is not None:
            totals[code] = total
    pct = percentile_scores(totals)
    out: list[ScoredCandidate] = []
    for r in rows:
        code = str(r.get("code") or "")
        if code not in totals:
            continue  # 全缺组 → 不参与 (不补零)
        gz, missing = staged[code]
        score = pct.get(code, 0.0)
        amount = float(r.get("amount") or 0.0)
        out.append(
            ScoredCandidate(
                code=code,
                raw_total=round(totals[code], 6),
                score=score,
                grade=grade_of(score),
                group_z=gz,
                theme_ids=tuple(r.get("theme_ids") or ()),
                amount=amount if math.isfinite(amount) else 0.0,
                missing_groups=missing,
            )
        )
    out.sort(key=_rank_key, reverse=True)
    return out


def select_top(cands: Sequence[ScoredCandidate], n: int) -> list[ScoredCandidate]:
    """取前 N (排序已在 score_rows 内完成); ``n <= 0`` → 空 (环境系数归零语义)."""
    if n <= 0:
        return []
    return list(cands[:n])


def _rank_key(c: ScoredCandidate) -> tuple[float, float, float, float]:
    """降序排序键: 分数 → P 组 z → T 组 z → 成交额 (机械可复现)."""
    p = c.group_z.get("P")
    t = c.group_z.get("T")
    return (
        c.raw_total,
        float(p) if p is not None else float("-inf"),
        float(t) if t is not None else float("-inf"),
        c.amount,
    )


__all__ = [
    "DEFAULT_WEIGHTS",
    "ScoredCandidate",
    "combine",
    "grade_of",
    "percentile_scores",
    "score_rows",
    "select_top",
]
