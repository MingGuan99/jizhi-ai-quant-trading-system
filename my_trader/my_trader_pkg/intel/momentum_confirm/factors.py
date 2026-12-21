"""动能确认因子层 (SPEC v2 §6, P1) —— P 组量价 / L 组位置 / T 组题材标记.

口径纪律 (与 SPEC v2 §6.2b 一致, 违反即回归):
- **涨幅信号正交化** (V4): ``neg_gap`` (开盘缺口, 高开为负) 与 ``win`` (盘中
  动量, 锚开盘价) 是两个独立因子, **禁止合成单一「累计涨幅」** —— 实证:
  09:31 累计涨幅 >=5% 中 60% 由高开贡献 (平均缺口 15.46%), 与盘中启动几乎
  正交 (重叠 11%), 见 docs/research/动能确认触发条件重构研究_20260912.md;
- **方向统一「越大越好」**: 取负/取倒数一律在**本模块因子表内**完成, 打分层
  不再做方向变换 (避免符号错位在两处);
- **缺失一律 None, 不补零**: 由打分层按「剔除该组 + 剩余权重归一」处理;
- **复用权威实现**: 横截面分位/52 周回撤复用 ``mt.factors``, 均线多头复用
  ``ms.factors`` —— 禁同语义双实现 (authority_sources.md).

纯函数优先: 输入为已取好的行情数值, IO (xtdata/store) 由调用方注入;
接线版包装 (``build_factor_pack``) 在候选域换向期落地 (SPEC §13.3)。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.stats import median_sorted

logger = logging.getLogger("intel.momentum_confirm.factors")

# 组的受控枚举 (SPEC §6.1; E 环境组为标量, 不进个股截面 —— §7.1)
GROUP_THEME = "T"
GROUP_PRICE = "P"
GROUP_MICRO = "M"
GROUP_POSITION = "L"
GROUPS: tuple[str, ...] = (GROUP_THEME, GROUP_PRICE, GROUP_MICRO, GROUP_POSITION)

# 因子 → 组 归属表 (唯一权威: 新增因子只改这里, 不在打分层散落)
FACTOR_GROUPS: dict[str, str] = {
    "theme_flag": GROUP_THEME,
    "theme_intensity": GROUP_THEME,
    "neg_gap": GROUP_PRICE,
    "win": GROUP_PRICE,
    "vr": GROUP_PRICE,
    "seal_strength": GROUP_MICRO,
    "seal_time": GROUP_MICRO,
    "break_score": GROUP_MICRO,
    "neg_run_up": GROUP_POSITION,
    "ma_bull": GROUP_POSITION,
    "dd_52w": GROUP_POSITION,
}

# 截面标准化所需最小样本数 (少于此时全记 0, 不做伪标准化)
_MIN_CROSS_SECTION = 3
# MAD 去极值倍数 (§6.3 ① 初值)
_WINSOR_K = 3.0
# 52 周窗口 (交易日)
_W52_BARS = 250
# 运行 20 日窗口
_RUN_UP_WINDOW = 20


@dataclass(frozen=True)
class FactorRow:
    """单标的因子原始值 (方向已统一「越大越好」; 缺失为 None)."""

    code: str
    raw: dict[str, float | None] = field(default_factory=dict)
    theme_ids: tuple[str, ...] = ()
    amount: float = 0.0  # 决胜用 (排序并列时), 不参与打分


# ---- 因子计算 (单标的, 纯函数) ----


def price_factors(
    *,
    prev_close: float,
    open_px: float,
    last_px: float,
    volume_now: float | None = None,
    volume_prev: float | None = None,
    minutes_elapsed: float | None = None,
    minutes_total: float = 240.0,
) -> dict[str, float | None]:
    """P 组三因子: neg_gap (高开为负) / win (盘中动量) / vr (量比).

    非有限/非正输入 → 该因子 None (绝不编造); ``vr`` 在缺量能或时间窗时 None。
    """
    out: dict[str, float | None] = {"neg_gap": None, "win": None, "vr": None}
    if not (
        _finite_positive(prev_close) and _finite_positive(open_px) and _finite_positive(last_px)
    ):
        return out
    out["neg_gap"] = -(open_px / prev_close - 1.0)
    out["win"] = last_px / open_px - 1.0
    # MC-V2-03: 量能/时间窗输入须有限且在合法范围 (负量、无穷分母、越窗均 → vr None)
    if (
        volume_now is not None
        and volume_prev is not None
        and minutes_elapsed is not None
        and math.isfinite(volume_now)
        and volume_now >= 0
        and _finite_positive(volume_prev)
        and _finite_positive(minutes_elapsed)
        and _finite_positive(minutes_total)
        and minutes_elapsed <= minutes_total
    ):
        expected = volume_prev * (minutes_elapsed / minutes_total)
        if expected > 0:
            out["vr"] = volume_now / expected
    return out


def position_factors(closes: Sequence[float] | None) -> dict[str, float | None]:
    """L 组三因子: neg_run_up (本轮涨幅取负, MAX 效应) / ma_bull / dd_52w (低位为正).

    序列不足 → 相应因子 None; 复用 mt/ms factors 的权威实现。

    MC-V2-03: 含非有限/缺失值 = 时间缺口, **不跨缺口拼接旧根**; 只取最后一个缺口
    之后的连续有限段计算 (该段不足窗长则因子 None)。
    """
    out: dict[str, float | None] = {"neg_run_up": None, "ma_bull": None, "dd_52w": None}
    seq: list[float] = []
    for x in closes or []:
        try:
            v = float(x) if x is not None else math.nan
        except (TypeError, ValueError):
            v = math.nan
        if math.isfinite(v):
            seq.append(v)
        else:
            seq = []  # 缺口: 丢弃缺口之前的旧根
    if len(seq) < _RUN_UP_WINDOW:
        return out
    window = seq[-_RUN_UP_WINDOW:]
    low = min(window)
    last = seq[-1]
    if low > 0 and last > 0:
        out["neg_run_up"] = -(last / low - 1.0)

    from my_trader_pkg.intel.ms.factors import ma_bull_4

    bull = ma_bull_4(seq)
    out["ma_bull"] = None if bull is None else (1.0 if bull else 0.0)

    from my_trader_pkg.intel.mt.factors import dd_52w_pct

    out["dd_52w"] = dd_52w_pct(seq)
    return out


def mark_themes(
    codes: Sequence[str], theme_members: dict[str, Sequence[str]] | None
) -> dict[str, tuple[str, ...]]:
    """T 组标记: ``{code: (theme_id, ...)}`` —— 只**标注**不过滤 (SPEC §5.1 通道 A).

    ``theme_members`` 为 ``{theme_id: [code, ...]}``; 缺失/空 → 全部空标记。
    """
    if not theme_members:
        return {c: () for c in codes}
    wanted = set(codes)
    hit: dict[str, list[str]] = {}
    for theme_id, members in theme_members.items():
        for code in members or ():
            if code in wanted:
                hit.setdefault(str(code), []).append(str(theme_id))
    return {c: tuple(sorted(hit.get(c, ()))) for c in codes}


# ---- 截面标准化管线 (SPEC §6.3) ----


def winsorize(values: Mapping[str, float | None], *, k: float = _WINSOR_K) -> dict[str, float]:
    """MAD 去极值: 中位数 ± k×MAD 截断; MAD=0 或样本 <3 时不截断 (只剔缺失)."""
    present = {c: float(v) for c, v in values.items() if v is not None and math.isfinite(float(v))}
    if len(present) < _MIN_CROSS_SECTION:
        return present
    ordered = sorted(present.values())
    median = _median(ordered)
    mad = _median(sorted(abs(v - median) for v in present.values()))
    if mad <= 0:
        return present
    lo, hi = median - k * mad, median + k * mad
    return {c: min(max(v, lo), hi) for c, v in present.items()}


def rank_center(values: Mapping[str, float | None]) -> dict[str, float]:
    """分位中心化 ``(rank_pct − 0.5) × 2 ∈ [−1, 1]`` —— 本层的标准横截面可比化.

    **为什么不用 z-score** (2026-09-12 实证, ``_probe_p1_smoke`` 首轮): 去极值把
    长尾截断到边界后, 边界上会积累大量并列值; 再 z 化则并列者得分**完全相同**
    —— 实测 09-11 致 Top20 全部并列 100 分, 排序完全退化 (同期 corr(gap,win) 仅
    +0.04, 排除因子共线, 确认是截断并列所致)。分位制对长尾稳健, 并列只出现在
    原值真正相等时, 量纲统一 [-1,1] 亦便于组内平均。
    """
    present = {c: float(v) for c, v in values.items() if v is not None and math.isfinite(float(v))}
    if len(present) < _MIN_CROSS_SECTION:
        return {}
    ordered = sorted(present.values())
    span = len(ordered) - 1
    out: dict[str, float] = {}
    for code, val in present.items():
        below = sum(1 for x in ordered if x < val)
        same = sum(1 for x in ordered if x == val)
        # 并列取平均名次 (标准竞赛排名), 并列者同分且不挤占后续名次
        rank = below + (same - 1) / 2.0
        out[code] = round((rank / span) * 2.0 - 1.0, 6) if span > 0 else 0.0
    return out


def normalize_rows(
    rows: Sequence[FactorRow], *, winsor_k: float | None = None
) -> list[dict[str, Any]]:
    """对全批做逐因子「(可选去极值) → 分位中心化」; 返回 ``[{code, z: {factor: z}}]``.

    ``winsor_k=None`` (默认) = **不做 MAD 截断** —— 2026-09-12 实证: 短线因子的
    尾部正是 alpha 所在, 3-MAD 截断把低开/放量拉升的极端标的压到同一上界, 使
    Top20 全部并列 (排序退化); 而秩变换本身对异常值稳健 (异常值与正常值对秩的
    影响同阶), 叠截断冗余且有害。仅在需要 z-score 路径时才显式传 ``winsor_k``。

    缺失因子不进 z (由打分层剔除归一); 未登记在 ``FACTOR_GROUPS`` 的因子被忽略
    (防散落未归类因子)。
    """
    by_factor: dict[str, dict[str, float | None]] = {}
    for r in rows:
        for name, val in r.raw.items():
            if name not in FACTOR_GROUPS:
                continue
            by_factor.setdefault(name, {})[r.code] = val
    z_by_factor = {
        name: rank_center(winsorize(vals, k=winsor_k) if winsor_k else vals)
        for name, vals in by_factor.items()
    }
    out: list[dict[str, Any]] = []
    for r in rows:
        z = {name: zmap[r.code] for name, zmap in z_by_factor.items() if r.code in zmap}
        out.append({"code": r.code, "z": z, "theme_ids": r.theme_ids, "amount": r.amount})
    return out


def group_zs(z: dict[str, float]) -> dict[str, float | None]:
    """把因子 z 聚成组 z (组内均值); **返回全部四组**, 缺因子的组为 None.

    必须返回全集 —— 打分层靠「键存在且为 None」判定缺失组并剔除归一;
    只返回在场组会让缺失组静默按在场组权重计算 (权重和错误)。
    """
    acc: dict[str, list[float]] = {}
    for name, val in z.items():
        grp = FACTOR_GROUPS.get(name)
        if grp is None:
            continue
        acc.setdefault(grp, []).append(val)
    return {g: (sum(acc[g]) / len(acc[g]) if acc.get(g) else None) for g in GROUPS}


def _median(ordered: Sequence[float]) -> float:
    # 算法体收敛 common/stats.median_sorted (RD-607, 2026-09-22); 本函数保留
    # mc 侧边界契约: 输入必须已排序 (MAD 管线 sorted() 后传入), 空集 → 0.0
    # (中性截断, winsorize 对 mad<=0 本就不截断)。
    v = median_sorted(ordered)
    return v if v is not None else 0.0


def _finite_positive(x: float | None) -> bool:
    return x is not None and math.isfinite(x) and x > 0


__all__ = [
    "GROUPS",
    "GROUP_MICRO",
    "GROUP_POSITION",
    "GROUP_PRICE",
    "GROUP_THEME",
    "FACTOR_GROUPS",
    "FactorRow",
    "group_zs",
    "mark_themes",
    "normalize_rows",
    "position_factors",
    "price_factors",
    "winsorize",
    "rank_center",
]
