"""MSAS 混沌五型分型 (U1-U4) —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §5.4.

全部纯函数 (PIT 可回放, 禁随当日情绪漂移)。五型 (§5.4.1):
- A 面间冲突型: U1 分歧熵 H (五面风险方向票归一化熵)
- B 边界模糊型: U2 连续面 (E/V) 读数贴近档位边界
- C 信息缺失型: R 直接输入面 (E/T/V) 缺失/过期 (B/F 仅注记, 不参与 R 乘法)
- D 经验外新颖型: U4 状态组合历史出现率 <5% (样本 <60 → 不下结论)
- E 无主线结构型: 主线集中度低 + 最高板低位 (读 st_env 指标值)

合成 u_state = clear/mixed/chaotic (取最高档); chaos_type = 当日全部命中型列表
(多型并存, §5.4.1 C18 修订); 响应取各型最保守者 (center.chaos_discount 实现)。
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Any

from my_trader_pkg.intel.market_state import constants as C


def vote_entropy(stages: dict[str, str | None]) -> float:
    """五面风险方向票的归一化熵 H ∈ [0,1]; 缺失面跳过 (U1 输入口径 §5.4.1)."""
    votes = [C.RISK_VOTE[(face, stage)] for face, stage in stages.items() if stage is not None]
    if not votes:
        return 0.0
    counts = Counter(votes)
    n = sum(counts.values())
    # 归一化因子 ln(3): 三票种 (on/neutral/off) 的均匀分布 H=1
    h = -sum((c / n) * math.log(c / n) for c in counts.values()) / math.log(3)
    return round(h, 4)


def u2_boundary_hits(faces: dict[str, dict[str, Any]]) -> list[str]:
    """U2 边界贴近 (2026-09-12 回标定, 用户四步审批)。

    ① **E 面**: 温度分落在**段界相邻整数对** (``C.E_BOUNDARY_VALUES``, 由
       ``E_SCORE_BOUNDS`` 派生 —— 段界唯一权威仍在该表) → 边界模糊。原口径为
       「断点 ±1 整数档」(9 个整数), 895 日实测暴露 61.9% (score=0 出现 159 日,
       段界密度最高) → 收窄到跨界整数对后 40.0% (§5.4.4 覆盖率闸: 一切皆混沌 =
       混沌无定义)。
    ② **V 面**: sigma 距**分位段界** (z_info 的 boundary_lo/hi) 在**标准化邻带**
       (z_info 的 band = k × sigma 序列标准差, 对齐 §5.4.1 「|z| < kσ」语义) 内。
       原口径为「距绝对带宽 0.15/0.30 ± eps 0.02」(实测暴露 32.4%, 且 0.15 落在
       p59); 面内不带 band/boundary (旧快照/手写夹具) → 该面不判 B 型 (诚实:
       没有标定信息就不猜)。
    """
    hits: list[str] = []
    e = faces.get("E", {})
    zi = e.get("z_info") or {}
    score = zi.get("score")
    # 温度分是整数 (贡献分求和); 取整与 center._e_coeff_boundary 同域 ——
    # 非整数输入 (手写夹具) 归到最近整数档, 两条链判定不分裂
    if isinstance(score, (int, float)) and int(round(float(score))) in C.E_BOUNDARY_VALUES:
        hits.append("E")
    v = faces.get("V", {})
    zv = v.get("z_info") or {}
    sigma = zv.get("sigma")
    band = zv.get("band")
    if isinstance(sigma, (int, float)) and isinstance(band, (int, float)):
        for bnd in (zv.get("boundary_lo"), zv.get("boundary_hi")):
            if isinstance(bnd, (int, float)) and abs(float(sigma) - float(bnd)) <= float(band):
                hits.append("V")
                break
    return hits


def u3_disagree_count(faces: dict[str, dict[str, Any]]) -> int:
    """U3 子输入分歧: T/F 两规则面的 agree=False 计数 (§5.4.1 soft label 形态二)."""
    n = 0
    for face_name in ("T", "F"):
        zi = (faces.get(face_name) or {}).get("z_info") or {}
        if zi.get("agree") is False:
            n += 1
    return n


def u4_novel(history_tuples: list[tuple[str, ...]], current: tuple[str, ...]) -> tuple[bool, str]:
    """U4 经验外判定: 历史样本 <60 → insufficient (不下结论); 出现率 <5% → novel."""
    if len(history_tuples) < C.U4_MIN_HISTORY:
        return False, "insufficient"
    cnt = history_tuples.count(current)
    return cnt / len(history_tuples) < C.U4_RARE_PCT, "ok"


def state_tuple(faces: dict[str, dict[str, Any]]) -> tuple[str, ...]:
    """(T,E,B,F,V) 档位元组 (缺失面 → '?', 供 U4 历史比对)."""
    return tuple(str((faces.get(f) or {}).get("stage") or "?") for f in ("T", "E", "B", "F", "V"))


def classify_chaos(
    faces: dict[str, dict[str, Any]],
    history_tuples: list[tuple[str, ...]] | None = None,
) -> dict[str, Any]:
    """混沌五型分型 → {u_state, chaos_type, U_hat, H, details}.

    C 型口径: R 直接输入面 (E/T/V) 缺失/过期即命中 (B/F 缺失仅注记, 不参与 R
    乘法, SPEC §5.4.2 C 型响应 r=0 的作用域注释)。
    """
    history_tuples = history_tuples or []
    stages = {f: (faces.get(f) or {}).get("stage") for f in ("T", "E", "B", "F", "V")}
    h = vote_entropy(stages)
    hits: list[str] = []
    details: dict[str, Any] = {"H": h}

    # U1 面间冲突 (A 型)
    if h >= C.U1_H_MIXED:
        hits.append("A")
    details["u1_h"] = h

    # U2 边界模糊 (B 型)
    boundary = u2_boundary_hits(faces)
    if boundary:
        hits.append("B")
    details["u2_boundary_faces"] = boundary

    # U3 子输入分歧 (并入 A 族: 读数互相矛盾)
    disagree = u3_disagree_count(faces)
    if disagree > 0 and "A" not in hits:
        hits.append("A")
    details["u3_disagree_faces"] = disagree

    # C 型: R 直接输入面 (E/T/V) 缺失或过期 (>2 交易日, 由 faces freshness 闸
    # 归入 missing)。stale = 沿用前一交易日读数, 是 §5.3.3 认可的合法读数,
    # 不触发 C —— 否则任一上游批晚一天就把当日 r 打到 0 (fail-closed 过度)
    missing_core = [f for f in ("E", "T", "V") if (faces.get(f) or {}).get("status") == "missing"]
    if missing_core:
        hits.append("C")
    details["missing_core_faces"] = missing_core

    # U4 经验外 (D 型)
    novel, u4_status = u4_novel(history_tuples, state_tuple(faces))
    if novel:
        hits.append("D")
    details["u4"] = u4_status

    # E 型: 无主线结构 (读 st_env 指标值; 缺失不下结论)
    b = faces.get("B", {})
    inputs = b.get("inputs") or {}
    conc = inputs.get("mainline_conc")
    max_board = inputs.get("max_board")
    e_type = False
    if isinstance(conc, (int, float)) and isinstance(max_board, (int, float)):
        e_type = float(conc) < C.E_MAINLINE_CONC_LOW and float(max_board) <= C.E_MAX_BOARD_LOW
    if e_type:
        hits.append("E")
    details["e_no_mainline"] = e_type

    # u_state: chaotic > mixed (C/D → chaotic; A/B/E → mixed, A 高熵 → chaotic)
    severity = "clear"
    if hits:
        severity = "chaotic" if "C" in hits or "D" in hits or h >= C.U1_H_CHAOTIC else "mixed"

    # U_hat 合成 (取各分量最大, 保守口径)
    u_hat = max(
        [
            h,
            0.5 if boundary else 0.0,
            0.5 if disagree else 0.0,
            1.0 if missing_core else 0.0,
            0.8 if novel else 0.0,
            0.5 if e_type else 0.0,
        ]
    )
    return {
        "u_state": severity,
        "chaos_type": hits,
        "U_hat": round(u_hat, 4),
        "H": h,
        "details": details,
    }


__all__ = [
    "vote_entropy",
    "u2_boundary_hits",
    "u3_disagree_count",
    "u4_novel",
    "state_tuple",
    "classify_chaos",
]
