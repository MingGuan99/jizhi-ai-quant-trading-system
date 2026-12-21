"""intel 打分 — 规则四问 + S/A/B/C 分级 (v4 §3.5 的 Phase 0 纯规则版).

新颖度 (store 历史距离) / 发酵度 (簇证据数) / 受益广度 (题材节点数) /
兑现风险 (verifiability 规则表) —— 四问全规则可算, LLM 只在 Phase 1+
对 S/A 候选做新颖度复核 (v11 §4.5).
"""

from __future__ import annotations

import math

from my_trader_pkg.intel.config import IntelConfig
from typing import Any
from my_trader_pkg.intel.rules import RuleVerdict


def four_q(
    verdict: RuleVerdict,
    *,
    theme_id: str | None,
    code: str = "",
    evidence_count: int,
    theme_nodes: int,
    novelty_days: int | None = None,
    novelty_known: bool = False,
) -> dict[str, float]:
    """计算四问分 (0-1).

    novelty_days 由调用方在事件入库**前**用 store.last_seen_days 查好
    (题材优先, 标的兜底) —— 先查后写, 否则事件会把自己判成冷饭.
    novelty_known=False (无历史库) 时新颖度取中位 0.5.
    """
    if not novelty_known:
        novelty = 0.5
    elif novelty_days is None:
        novelty = 0.9
    elif novelty_days <= 30:
        novelty = 0.45
    else:
        novelty = 0.75

    # 发酵度: 簇证据数 1→0.2, 3→0.6, ≥5→0.9 (阈值斜率初版标定)
    fermentation = min(0.9, 0.2 + 0.2 * max(0, evidence_count - 1))

    # 受益广度: 题材节点数 ≥10→0.85, 6-9→0.7, ≤5→0.5; 无题材→0.35
    if theme_nodes >= 10:
        breadth = 0.85
    elif theme_nodes >= 6:
        breadth = 0.7
    elif theme_nodes >= 1:
        breadth = 0.5
    else:
        breadth = 0.35

    # 兑现风险分 (越高越"安全"): 预期型题材空间 > 兑现型防出尽 (v1 §3.3);
    # magnitude 行业级再加成, 国家级 (政策定调) 更高
    risk = 0.85 if verdict.verifiability == "预期型" else 0.7
    risk += {"行业级": 0.1, "国家级": 0.15}.get(verdict.magnitude, 0.0)
    risk = min(1.0, risk)

    return {
        "novelty": round(novelty, 3),
        "fermentation": round(fermentation, 3),
        "breadth": round(breadth, 3),
        "risk": round(risk, 3),
    }


def composite(four: dict[str, float], cfg: IntelConfig) -> float:
    """四问加权综合分."""
    return round(
        four.get("novelty", 0.5) * cfg.weight_novelty
        + four.get("fermentation", 0.2) * cfg.weight_fermentation
        + four.get("breadth", 0.35) * cfg.weight_breadth
        + four.get("risk", 0.7) * cfg.weight_risk,
        4,
    )


def grade(score: float, cfg: IntelConfig) -> str:
    """S/A/B/C 分级; C 不入池 (B 级以下不入池的 v4 口径)."""
    if score >= cfg.grade_s:
        return "S"
    if score >= cfg.grade_a:
        return "A"
    if score >= cfg.grade_b:
        return "B"
    return "C"


def safe_float(v: Any) -> float:
    """LLM verdict 数值字段兜底解析 —— 缺省/非数值 (如 "高"/dict) 记 0.0.

    high_pool/horizon 合成循环用此解析 LLM 返回的 score, 防 float()
    抛 ValueError/TypeError 炸穿合成链 → main 返回 1 → bat errorlevel
    断链 → D1 当日断档 (2026-08-21 审计: b452456e2 只收敛了 HTTP 层)。
    """
    if v is None:
        return 0.0
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    # R3-02 / R3-10 修复 (2026-09-13, 三轮审计 S1/S2): 非有限数原样放行。
    # float("nan")/float("inf") 及字符串 "nan"/"inf" 均不抛异常, 故原实现
    # 让它们直入池产物 payload, 在落盘点被 atomic_write_json(allow_nan=False)
    # 拒绝 → ValueError → high_pool rc=1 → 顺序 bat 链当日 horizon_pools /
    # decision / momentum_entry 全不执行。本兜底件的契约是「不可用数值 → 0.0」,
    # 非有限数同属不可用数值, 归一为 0.0 (与正典 common/quote_utils.safe_float
    # 的 isnan/isinf → 0.0 保持一致)。
    return f if math.isfinite(f) else 0.0


def needs_review(verdict: RuleVerdict, four: dict[str, float]) -> bool:
    """v4 §3.3 硬规则 3 的规则版: 无强关键词 (confidence<0.6) → 需人工复核.

    只看置信度 —— 发酵度起点 0.2 是新事件的正常形态, 不是弱信号.
    """
    return verdict.confidence < 0.6


__all__ = ["composite", "four_q", "grade", "needs_review", "safe_float"]
