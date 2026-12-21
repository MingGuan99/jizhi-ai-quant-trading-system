"""intel 集中度与容量治理 (股票池建设方案 SPEC 20260824 §10).

题材维 (单题材 Top-N + 占比护栏 + HHI)、个股维 (ADV 参与度仓位帽)
三维硬约束的规则层实现, 纯机械无 LLM. 全部阈值为 config 初值
(标定域), 变更走 §11.3 参数生命周期.
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Any

# 仓位帽来源标记 (fail-visible: 行情缺失回退必须显式可见, SPEC §10.3)
CAP_SOURCE_CALC = "capacity"
CAP_SOURCE_FALLBACK = "fallback"


def hhi(theme_counts: Counter[str]) -> float:
    """题材集中度 HHI = Σ p² (p = 题材占比); 空集合返回 0.0."""
    n = sum(theme_counts.values())
    if n <= 0:
        return 0.0
    return round(sum((v / n) ** 2 for v in theme_counts.values()), 4)


def enforce_theme_share(
    entries: list[Any],
    cfg: Any,
) -> tuple[list[Any], list[Any]]:
    """主链单题材占比护栏 (SPEC §10.1): 单一题材占比 > hard 阈值时,
    该题材内按 composite 升序溢出 (最低分先出) 至该题材条目数 ≤ hard_n.
    返回 (保留, 溢出). 无 theme_id 条目不参与题材分组 (不视为同一题材).

    hard_n 锚定**入参总数** N0 = int((题材 + 无题材条目) * hard), 与
    theme_share_warn 的分母 (该层全部条目数) 同口径, 单遍截断不随池缩小
    重算 —— 迭代重算版在多题材同时超限时级联收紧 (死亡螺旋: {t1:12,t2:8}
    裁到 1/1 仍不满足占比), 24h 审计 20260825 证伪后收敛为本实现.
    """
    if not entries:
        return [], []
    hard = float(cfg.theme_share_hard)
    unthemed = [e for e in entries if not e.theme_id]
    current = [e for e in entries if e.theme_id]
    hard_n = max(1, int((len(current) + len(unthemed)) * hard))
    by_theme: dict[str, list[Any]] = {}
    for e in current:
        by_theme.setdefault(e.theme_id, []).append(e)
    kept: list[Any] = []
    overflow: list[Any] = []
    for _tid, group in by_theme.items():
        if len(group) <= hard_n:
            kept.extend(group)
            continue
        group.sort(key=lambda e: e.composite)
        drop = len(group) - hard_n
        overflow.extend(group[:drop])
        kept.extend(group[drop:])
    kept = unthemed + kept
    kept.sort(key=lambda e: -e.composite)
    return kept, overflow


def theme_share_preadmit(
    entries: list[Any],
    candidate_theme_id: str | None,
    cfg: Any,
) -> tuple[bool, str]:
    """入池前置题材占比判据 (J-02 轨A, 执行方案 SPEC 20260913 §3.4).

    与 enforce_theme_share 同口径: hard_n = max(1, int((当日已入池总数 + 1)
    × theme_share_hard)) —— 锚定总数含无题材条目 (同事后截断分母)。候选入池后
    该题材条目数 > hard_n → 拒入 (逐笔拒绝); 事后 enforce_theme_share 保留为
    兜底 (收盘溢出)。无题材候选不参与分组恒放行 (与事后截断「无 theme_id 条目
    不视为同一题材」同语义); 入参 entries 不被修改。
    """
    if not candidate_theme_id:
        return True, ""
    hard = float(cfg.theme_share_hard)
    hard_n = max(1, int((len(entries) + 1) * hard))
    count = 1 + sum(1 for e in entries if e.theme_id == candidate_theme_id)
    if count > hard_n:
        return False, (
            f"题材 {candidate_theme_id} 入池后条目数 {count} 超占比硬线 "
            f"(hard_n={hard_n}, 总数 {len(entries) + 1} × {hard:g})"
        )
    return True, ""


def theme_share_warn(entries: list[Any], cfg: Any) -> dict[str, Any]:
    """单题材占比软警示 (晨报健康度): 超 warn 阈值即警示, 不截断.

    分母 = 该层全部条目数 (SPEC §10.1「单一题材条目占该层总数」),
    与 enforce_theme_share 的 hard 截断同口径 —— 用题材条目数作分母
    会在无题材条目占比高时系统性放大警示 (软硬双口径打架).
    """
    if not entries:
        return {"warn": [], "max_share": 0.0}
    n = len(entries)
    counts = Counter(e.theme_id for e in entries if e.theme_id)
    warn = [
        {"theme_id": t, "share": round(v / n, 4)}
        for t, v in counts.most_common()
        if v / n > cfg.theme_share_warn
    ]
    max_share = round(counts.most_common(1)[0][1] / n, 4) if counts else 0.0
    return {"warn": warn, "max_share": max_share}


def group_top_n(
    entries: list[dict[str, Any]],
    cfg: Any,
    *,
    theme_of: Any = None,
    score_key: str = "grade_score",
) -> list[dict[str, Any]]:
    """竞价监控清单单题材 Top-N 截断 (SPEC §10.1): 按 theme_id 分组,
    组内按 grade_score 降序取 Top-N; 无题材组独立通道上限 N.
    返回新的条目列表 (不修改入参). theme_of: code → theme_id 回调
    (无回调时用条目自带 theme_id 字段).
    """
    n = cfg.theme_top_n
    groups: dict[str, list[dict[str, Any]]] = {}
    order: list[str] = []
    for e in entries:
        tid = ""
        if theme_of is not None:
            tids = theme_of(str(e.get("code") or ""))
            if tids:
                tid = str(tids[0])
        if not tid:
            tid = str(e.get("theme_id") or "")
        bucket = groups.setdefault(tid, [])
        if tid not in order:
            order.append(tid)
        bucket.append(e)
    out: list[dict[str, Any]] = []
    for tid in order:
        bucket = groups[tid]
        bucket.sort(key=lambda e: -float(e.get(score_key) or 0.0))
        out.extend(bucket[:n])
    return out


def participation_cap_pct(adv_20d: float | None, account_capital: float, cfg: Any) -> float | None:
    """ADV 参与度仓位帽 (%): adv_20d(亿元) × 参与度上限 / 账户资金.
    adv 缺失/非正 → None (调用方回退 fallback)."""
    if (
        adv_20d is None
        or not math.isfinite(adv_20d)
        or adv_20d <= 0
        or not math.isfinite(account_capital)
        or account_capital <= 0
    ):
        return None
    notional = adv_20d * 1e8 * cfg.participation_limit
    return round(notional / account_capital * 100.0, 4)


def position_cap_label(
    adv_20d: float | None,
    account_capital: float,
    cfg: Any,
    strategy_cap: float | None,
) -> tuple[str, str]:
    """单票仓位帽 = min(策略帽, 参与度帽); 行情缺失回退 fallback (fail-visible).

    返回 (label, cap_source). strategy_cap 为百分比数值 (如 6.0 或 0.0)
    或 None (None = 无策略帽, 只用参与度帽; 0 = 禁止开仓, 必须绑定).
    """
    caps: list[float] = []
    if strategy_cap is not None and math.isfinite(strategy_cap) and strategy_cap >= 0:
        caps.append(strategy_cap)
    p = participation_cap_pct(adv_20d, account_capital, cfg)
    if p is not None:
        caps.append(p)
    if not caps:
        return f"{cfg.position_cap_fallback:g}%", CAP_SOURCE_FALLBACK
    return f"{min(caps):g}%", CAP_SOURCE_CALC


def parse_cap_pct(raw: Any) -> float | None:
    """'6%' / 6 / 0.06 → 百分比数值; 非法返回 None."""
    if raw is None or raw == "":
        return None
    text = str(raw).strip()
    had_pct = text.endswith("%") or text.endswith("％")
    text = text.rstrip("%％")
    try:
        val = float(text)
    except ValueError:
        return None
    if val < 0 or not math.isfinite(val):
        return None
    if had_pct:
        return val
    return val if val > 1 else val * 100.0


__all__ = [
    "CAP_SOURCE_CALC",
    "CAP_SOURCE_FALLBACK",
    "enforce_theme_share",
    "group_top_n",
    "hhi",
    "parse_cap_pct",
    "participation_cap_pct",
    "position_cap_label",
    "theme_share_preadmit",
    "theme_share_warn",
]
