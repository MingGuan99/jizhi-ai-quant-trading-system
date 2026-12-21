"""股票池泳道共享纯数学函数 —— 单一权威 (架构收敛 C-05, SPEC 20260913).

lt/mt 泳道原自持的 ``three_multiplier`` / ``_clip_linear`` / ``_spearman``
(去 docstring 后 AST 全等) 收敛到本模块; lt/mt 的 scoring/validate 以
re-export 别名保旧 import 路径 (消费点不迁移)。

本模块只依赖标准库，避免泳道间 import 环。裁剪遇非有限数时返回缺失。
``three_multiplier`` 自身与 horizon 无关 (EPS 三情景由调用方人工录入), lt 用
3 年口径 / mt 用 18 个月口径 —— 差异在调用方数据, 不在本函数。
"""

from __future__ import annotations

import math


def three_multiplier(
    *,
    eps_bull: float | None,
    eps_neutral: float | None,
    eps_bear: float | None,
    pe_target: float | None,
    pe_bear: float | None,
    price: float | None,
) -> dict[str, float | None]:
    """翻倍三乘数 (SPEC §6.3): U = EPS_3y × PE / P_0 − 1 (百分数).

    EPS 三情景为人工录入 (禁止自动预测); 任一输入缺失 → 对应情景 None (诚实).
    """
    out: dict[str, float | None] = {"bull": None, "neutral": None, "bear": None}
    if price is None or price <= 0:
        return out
    if eps_bull is not None and pe_target is not None:
        out["bull"] = round((eps_bull * pe_target / price - 1.0) * 100.0, 4)
    if eps_neutral is not None and pe_target is not None:
        out["neutral"] = round((eps_neutral * pe_target / price - 1.0) * 100.0, 4)
    if eps_bear is not None and pe_bear is not None:
        out["bear"] = round((eps_bear * pe_bear / price - 1.0) * 100.0, 4)
    return out


def clip_linear(x: float | None, *, lo: float, hi: float, invert: bool = False) -> float | None:
    """线性映射到 [0, 1]。输入缺失或任一参数非有限时返回 None。"""
    if x is None or not (math.isfinite(x) and math.isfinite(lo) and math.isfinite(hi)):
        return None
    if hi == lo:
        return 0.0
    t = (x - lo) / (hi - lo)
    t = max(0.0, min(1.0, t))
    return 1.0 - t if invert else t


def spearman(xs: list[float], ys: list[float]) -> float | None:
    """Spearman 秩相关 (纯实现, 禁新依赖): 并列值取平均秩. 样本 <2 → None."""

    def _ranks(vals: list[float]) -> list[float]:
        order = sorted(range(len(vals)), key=lambda i: (vals[i], i))
        out = [0.0] * len(vals)
        i = 0
        while i < len(order):
            j = i
            while j + 1 < len(order) and vals[order[j + 1]] == vals[order[i]]:
                j += 1
            r = (i + j) / 2.0 + 1.0
            for k in range(i, j + 1):
                out[order[k]] = r
            i = j + 1
        return out

    if len(xs) < 2 or len(xs) != len(ys):
        return None
    rx = _ranks(list(xs))
    ry = _ranks(list(ys))
    mx = sum(rx) / len(rx)
    my = sum(ry) / len(ry)
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry, strict=True))
    vx = sum((a - mx) ** 2 for a in rx)
    vy = sum((b - my) ** 2 for b in ry)
    if vx <= 0 or vy <= 0:
        return None
    return round(cov / (vx * vy) ** 0.5, 6)


def mean(vals: list[float]) -> float | None:
    """算术均值 (不过滤非有限数; 调用方自行保证输入已清洗). C-04 公开化 (2026-09-13)."""
    return round(sum(vals) / len(vals), 6) if vals else None
