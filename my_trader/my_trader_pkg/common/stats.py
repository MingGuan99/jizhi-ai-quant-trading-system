"""统计小 helper 单一权威家（RD-607 / RD-105 收敛, 冗余消除专项 A-7, 2026-09-22）。

对拍先行（对拍表见本批 PR body）后按「语义等价 → 收敛；口径分叉 → 改名区分」落位：

- ``quantile_nearest_rank`` / ``quantile_linear_interp`` —— 原 ms 泳道内**同名**
  ``_quantile`` 两算法（``pe_target`` 最近秩 vs ``validate_metrics`` 线性插值）
  口径已分叉且消费方语义确需两种（估值锚点取实际观测水平 vs 分布统计取
  numpy 同级插值），**改名区分不合并**；值差实证（偶数样本 p75 差 0.25/10）。
- ``median_sorted`` —— 原 ``_median`` 三份（bc/scan_helpers、bc/exits、
  momentum_confirm/factors）算法同体、仅边界契约（输入预条件 / 空集行为）
  不同：收敛 core，各处薄 adapter 保各自契约（对拍电池逐字节等价）。
- ``spearman`` —— 原 ``_spearman`` 双份（st/validate、ms/validate_metrics）
  同算法（平均秩 + 秩上 Pearson）不同边界契约（n<3 vs n<4 / 成对去缺失）：
  收敛 core + ``min_pairs`` 参数，ms 侧薄 adapter 保去缺失语义。

精度契约（round 位数）**留在调用侧**：共享函数一律不 round —— 各消费方
round(…,4) / round(…,6) / round(…,8) 是展示层口径, 随调用方走。

与 ``common/num_utils.percentile_linear`` 的关系（**不合并, 登记在案**）：
percentile_linear 是百分制（q∈0..100、空集→0.0）报告展示侧口径，本模块
``quantile_linear_interp`` 是分数制（q∈0..1、空集→None）统计侧口径；两者
插值算式不同（``lo*(hi-k)+hi*(k-lo)`` vs ``lo+(hi-lo)*frac``），浮点 ulp 级
不可证逐字节等价，按「零行为变化」铁律维持两口径、各自单源（同
``ai_tools/tools/risk_query._percentile`` 分数制变体先例）。

泳道纪律（authority_sources「两泳道保持各自维度与业务策略」）：本模块只收
**机械统计算法**，不收任何业务判定（阈值 / 档位 / 门槛仍归各泳道）。
"""

from __future__ import annotations

import math
from collections.abc import Sequence


def quantile_nearest_rank(values: Sequence[float], q: float) -> float | None:
    """最近秩分位（原 ``ms/pe_target._quantile`` 体, 2026-09-22 收敛）。

    ``idx = min(int(q*(n-1)+0.5), n-1)`` —— 取**实际观测到的**顺序统计量,
    不插值; 空集 → ``None``。消费方语义 = 估值锚点（PE 分位目标要的是
    「历史上真实到过的水平」）。返回值**未 round**（精度契约在调用侧）。
    """
    if not values:
        return None
    ordered = sorted(values)
    idx = min(int(q * (len(ordered) - 1) + 0.5), len(ordered) - 1)
    return ordered[idx]


def quantile_linear_interp(values: Sequence[float], q: float) -> float | None:
    """线性插值分位（原 ``ms/validate_metrics._quantile`` 体, 2026-09-22 收敛）。

    ``idx=(n-1)*q``, ``lo=int(idx)``, ``hi=min(lo+1,n-1)`` 线性插值 ——
    numpy ``np.quantile`` 同级口径; 空集 → ``None``。消费方语义 = 分布
    统计报告（右尾 P90/95/99、H_path 分位）。返回值**未 round**。
    """
    if not values:
        return None
    s = sorted(values)
    idx = (len(s) - 1) * q
    lo = int(idx)
    hi = min(lo + 1, len(s) - 1)
    frac = idx - lo
    return s[lo] + (s[hi] - s[lo]) * frac


def median_sorted(sorted_values: Sequence[float]) -> float | None:
    """已排序序列的中位数（原 ``_median`` 三份共同算法体, 2026-09-22 收敛）。

    奇数取正中元素（**原样返回**, int 保 int —— 与原三份一致, 勿加 float()
    改变 JSON 落盘形态）; 偶数取中间两元素均值; 空集 → ``None``。

    **调用方契约**：输入必须已排序（排序 / 非有限过滤 / 空集策略是各消费方
    的边界契约, 由薄 adapter 承担 —— 参 ``bc/scan_helpers._median`` /
    ``bc/exits._median`` / ``momentum_confirm/factors._median``）。
    """
    n = len(sorted_values)
    if n == 0:
        return None
    mid = n // 2
    return sorted_values[mid] if n % 2 else (sorted_values[mid - 1] + sorted_values[mid]) / 2.0


def _average_ranks_1based(values: Sequence[float]) -> list[float]:
    """平均秩（并列取均值, 1-based）—— Spearman 秩次化（两原实现同体）。"""
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    return ranks


def spearman(xs: Sequence[float], ys: Sequence[float], *, min_pairs: int = 3) -> float | None:
    """Spearman 秩相关（原 ``st/validate._spearman`` / ``ms/validate_metrics._spearman``
    共同算法体, 2026-09-22 收敛）—— 平均秩 + 秩上 Pearson（无 scipy/numpy 依赖）。

    边界契约（对拍后统一）：长度不等 / ``n < min_pairs`` / 任一侧常数（秩方差
    0, 秩相关无定义）→ ``None`` 诚实缺段, **不以 0.0 占位**; 值 round(…, 6)。

    ``min_pairs`` 差异是消费方样本门槛语义（st 泳道 IC ≥3 可算、ms §10.1 软
    因子 IC 门 <4 不算）, 不是算法分叉, 参数化保留。成对去缺失（None 对剔除）
    归 ms 侧薄 adapter（``validate_metrics._spearman``）。

    注: 长度不等 → None 是 st 原契约; ms 原实现 zip 截断到短侧 —— 对拍确认
    ms 全部现役调用方（soft_factor_ic 由 pairs 拆列）恒等长, 该边界不可达,
    统一取更安全的 None（不静默丢样本）。
    """
    n = len(xs)
    if n != len(ys) or n < min_pairs:
        return None
    rx, ry = _average_ranks_1based(xs), _average_ranks_1based(ys)
    mx, my = sum(rx) / n, sum(ry) / n
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry, strict=True))
    vx = sum((a - mx) ** 2 for a in rx)
    vy = sum((b - my) ** 2 for b in ry)
    if vx == 0 or vy == 0:
        return None
    return round(cov / math.sqrt(vx * vy), 6)


__all__ = [
    "median_sorted",
    "quantile_linear_interp",
    "quantile_nearest_rank",
    "spearman",
]
