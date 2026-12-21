"""中线池评分与翻倍潜力模型 (SPEC 20260908 §6 权威单实现).

纯函数模块 (无 IO, 无 LLM): 五维加权评分 (权重 v1.1 定稿 §14-4) / 七类路径
分型 (中线覆盖调整 §6.2) / 中线三乘数 (18 个月 horizon §6.3) / 基率环境闸
(§6.4, §14-5 裁决). 全部参数读 IntelConfig (标定域), 禁散落业务码.

纪律 (SPEC §6.1): 权重与阈值初值全部标定域, 变更走 §10.3 参数生命周期;
负 IC 归零走 §10 验证闭环; 重组并购型 (restructuring) 仅人工通道
(§14-6 裁决), 不参与自动初筛评分; 任一因子不可得 → None (诚实降级,
禁止编造中性分).
"""

from __future__ import annotations

import math
from typing import Any

from my_trader_pkg.intel.stats_common import clip_linear, three_multiplier

DIMS = ("momentum", "earnings", "catalyst", "valuation", "flow")

# 七类路径受控枚举 (SPEC §6.2); 新增值走 schema 评审
PATH_GROWTH_BOOM = "growth_boom"  # 景气爆发型
PATH_TURNAROUND = "turnaround"  # 困境反转型
PATH_POLICY = "policy"  # 政策催化型
PATH_TECH_CYCLE = "tech_cycle"  # 技术/产品周期型
PATH_RESTRUCTURING = "restructuring"  # 重组并购型 (仅人工通道, §14-6 裁决)
PATH_CYCLE_PRICE = "cycle_price"  # 周期涨价型
PATH_SUPPLY_CLEAR = "supply_clear"  # 供给出清型
PATH_UNCLASSIFIED = "unclassified"  # 机械规则未能判定 (诚实留白, 深度研究复核)
PATH_TYPES = (
    PATH_GROWTH_BOOM,
    PATH_TURNAROUND,
    PATH_POLICY,
    PATH_TECH_CYCLE,
    PATH_RESTRUCTURING,
    PATH_CYCLE_PRICE,
    PATH_SUPPLY_CLEAR,
    PATH_UNCLASSIFIED,
)
PATH_MANUAL_ONLY = frozenset({PATH_RESTRUCTURING})

# 默认基率闸系数表 (§6.4, §14-5 裁决; config mt_env_coeff_map 可覆盖):
# (滚动12月翻倍占比上限%, 总仓位系数) 升序
DEFAULT_ENV_COEFF_MAP: tuple[tuple[float, float], ...] = ((2.0, 0.3), (5.0, 0.5), (1e9, 0.8))


def base_weights(cfg: Any) -> dict[str, float]:
    """五维基础权重 (%) 归一化 (§6.1; §14-4 裁决已落在 config 初值:
    动量 35 / 业绩加速 25 / 催化 20 / 估值 10 / 资金筹码 10)."""
    raw = {
        "momentum": float(cfg.mt_w_momentum),
        "earnings": float(cfg.mt_w_earnings),
        "catalyst": float(cfg.mt_w_catalyst),
        "valuation": float(cfg.mt_w_valuation),
        "flow": float(cfg.mt_w_flow),
    }
    total = sum(raw.values())
    if total <= 0:
        raise ValueError("五维权重之和必须为正")
    return {k: v / total * 100.0 for k, v in raw.items()}


def effective_weights(cfg: Any, path_type: str) -> dict[str, float]:
    """路径调整后权重 (每行 Δ 求和恒 0, 截断为负的维度回补归一, 防零权重维度)."""
    w = base_weights(cfg)
    adj: dict[str, float] = dict(zip(DIMS, (0.0,) * len(DIMS), strict=True))
    for path, d_mom, d_earn, d_cat, d_val, d_flow in cfg.mt_path_adj:
        if path == path_type:
            adj = {
                "momentum": d_mom,
                "earnings": d_earn,
                "catalyst": d_cat,
                "valuation": d_val,
                "flow": d_flow,
            }
            break
    for k in DIMS:
        w[k] = max(0.0, w[k] + adj[k])
    total = sum(w.values())
    if total <= 0:
        return base_weights(cfg)
    return {k: v / total * 100.0 for k, v in w.items()}


# 三击共振硬约束 (SPEC §1.2): 动量/业绩加速/催化三维缺失任一 → 无总分
# (防单维候选归一化虚高到 1.0 霸榜); 催化维 P1/P2 恒 0.5 基线 (§6.1),
# 实际必缺失维为动量/业绩加速. 估值/资金筹码允许缺失按可用维归一
# (龙虎榜席位级数据面未落地, Flow 维 P1/P2 恒 None, 诚实留白).
REQUIRED_DIMS = ("momentum", "earnings", "catalyst")


def five_dim_score(
    cfg: Any,
    dims: dict[str, float | None],
    path_type: str,
) -> tuple[dict[str, float], float | None, list[str]]:
    """五维加权总分 (**0-1** 量纲 = 子维同量纲加权平均; 见下方量纲注).
    三击共振硬约束: 动量/业绩/催化任一缺失 → total None; 其余缺失维 (None) 从分子
    分母剔除并记 missing; 全维缺失 → None (诚实无分, 非 0 分).
    重组并购型 → 全部 None (仅人工通道, §14-6).

    量纲注 (审计 F-08, 2026-09-12 更正原 docstring 的「0-100」): 本泳道 ``total``
    与子维同量纲 (0-1) 且无绝对阈值消费; ``ms`` 泳道同类函数乘 100 (``ms_scores``
    0-100, 配 ``ms_*_score_min`` 阈值) —— 跨泳道数值不可直接比较。"""
    if path_type in PATH_MANUAL_ONLY:
        return {k: 0.0 for k in DIMS}, None, list(DIMS)
    missing = [k for k in DIMS if dims.get(k) is None]
    # 局部取值收窄 None 类型 (dims.get 守卫不影响下标访问的静态类型)
    scored: dict[str, float] = {}
    if any(k in missing for k in REQUIRED_DIMS):
        for k in DIMS:
            v = dims.get(k)
            if v is not None:
                scored[k] = float(v)
        return scored, None, missing
    w = effective_weights(cfg, path_type)
    available = [k for k in DIMS if dims.get(k) is not None]
    total_w = sum(w[k] for k in available)
    total: float = 0.0
    for k in available:
        v = dims.get(k)
        if v is not None:
            scored[k] = float(v)
            total += w[k] * float(v)
    total /= total_w
    return scored, round(total, 4), missing


def type_path_from_signals(
    *,
    sector_path_hint: str = "",
    roe: float | None = None,
    roe_prev: float | None = None,
    has_control_change: bool = False,
    price_boom_hint: bool = False,
    single_q_turn: bool = False,
) -> str:
    """七类路径机械分型 (确定性规则, SPEC §6.2).

    与 lt 同款优先次序, 中线覆盖差异 (§6.2 困境反转型): ROE 历史要求豁免,
    以「单季扭亏 + 毛利率连续 2 季上行」替代 —— single_q_turn (单季扭亏
    证据) 命中亦可判困境反转; roe/roe_prev 缺失不得推断反转.
    注意: 价格二阶导转负是周期类退出闸信号 (§8.3 cycle_peak), 不作分型依据.
    """
    if has_control_change:
        return PATH_RESTRUCTURING
    roe_turn = roe is not None and roe_prev is not None and roe_prev <= 0 and roe > 0
    if roe_turn or single_q_turn:
        return PATH_TURNAROUND
    if sector_path_hint in (PATH_CYCLE_PRICE, PATH_SUPPLY_CLEAR):
        return PATH_CYCLE_PRICE if price_boom_hint else PATH_SUPPLY_CLEAR
    if sector_path_hint in (
        PATH_GROWTH_BOOM,
        PATH_POLICY,
        PATH_TECH_CYCLE,
    ):
        return sector_path_hint
    return PATH_UNCLASSIFIED


def pe_target_mt(
    *,
    industry_pe_mid: float | None = None,
    self_pe_p75: float | None = None,
    fallback_pe_mid: float | None = None,
    premium: float = 1.2,
) -> float | None:
    """三乘数 PE_up 中性情景口径 (SPEC §6.3):
    min(行业可比 PE 中枢 × 动量溢价系数, 自身 3 年 PE 分位 75% 对应值).

    - 行业可比 PE 中枢: P3/P4 深度研究接线题材库 chain_map 赛道可比公司
      (chain_map 未命中则全市场中位 PE 兜底, 即 fallback_pe_mid);
    - 动量溢价系数初值 1.2 (config mt_pe_momentum_premium, 标定域);
    - 全部不可得 → None (诚实降级, 禁止编造).
    """
    candidates: list[float] = []
    if industry_pe_mid is not None and industry_pe_mid > 0:
        candidates.append(industry_pe_mid * premium)
    if self_pe_p75 is not None and self_pe_p75 > 0:
        candidates.append(self_pe_p75)
    if candidates:
        return round(min(candidates), 4)
    if fallback_pe_mid is not None and fallback_pe_mid > 0:
        return round(fallback_pe_mid * premium, 4)
    return None


def core_gate(
    cfg: Any, upside_neutral: float | None, downside_bear: float | None
) -> tuple[bool, str]:
    """核心池门槛 (§6.3): 中性 18 个月 ≥100% 且悲观 ≥−40% (回撤容忍宽于长线
    −35%, 依据 §3.5 回撤铁律); 缺失即拒 (诚实)."""
    if upside_neutral is None or downside_bear is None:
        return False, "insufficient_hypothesis"
    if upside_neutral < cfg.mt_core_upside_min_pct:
        return False, "upside_below_threshold"
    if downside_bear < cfg.mt_core_downside_max_pct:
        return False, "downside_below_tolerance"
    return True, "ok"


def watch_gate(cfg: Any, upside_neutral: float | None) -> tuple[bool, str]:
    """观察池门槛 (§6.3): 中性 ≥60%. 首批候选影子观察 (§14-7 裁决) 仅观察
    不部署, 不因 insufficient_hypothesis 拒绝入观察名单."""
    if upside_neutral is None:
        return False, "insufficient_hypothesis"
    if upside_neutral < cfg.mt_watch_upside_min_pct:
        return False, "upside_below_threshold"
    return True, "ok"


def env_coeff(
    year_double_ratio: float | None,
    *,
    valuation_downgrade: bool = False,
    coeff_map: tuple[tuple[float, float], ...] | None = None,
) -> float:
    """基率环境闸仓位系数 (§6.4, §14-5 裁决): 滚动 12 个月全市场翻倍股占比
    (%) → mt 总仓位系数. <2%→0.3 / [2%,5%]→0.5 / >5%→0.8 (表原文闭区间口径,
    首档下界开放; 初值标定域, config mt_env_coeff_map 可覆盖).

    未知基率 (None / NaN / ±Inf / 不可解析) → **最低档系数**: 未知不得抬高
    仓位; 原实现下非有限值因全部比较为 False 会落最高档 (LM-V2-P3-05,
    2026-11-29; 同族 = LM-V2-16「非有限值不能变成最高分」)。

    valuation_downgrade (估值修正降档规则, config mt_env_valuation_downgrade):
    全 A 估值高水位时降一档执行 (2026-09 当前: 6.5% 牛市档 × 全A估值 80.24%
    分位 → 降档执行 50%, §14-5 裁决); 系数已至最低档不再降.
    """
    tiers = sorted({c for _, c in (coeff_map or DEFAULT_ENV_COEFF_MAP)})
    ordered = sorted(coeff_map or DEFAULT_ENV_COEFF_MAP, key=lambda t: t[0])
    ratio = math.nan
    if year_double_ratio is not None:
        try:
            ratio = float(year_double_ratio)
        except (TypeError, ValueError):
            ratio = math.nan
    # 有限值才查档; 未知/非有限直接取最低档 (ordered 首项 = 最低基率档)
    coeff: float = ordered[0][1]
    if math.isfinite(ratio):
        coeff = ordered[-1][1]
        for i, (upper, c) in enumerate(ordered):
            # 首档为下界开放区间 (ratio < upper); 其余为闭区间 (ratio <= upper)
            if i == 0 and ratio < upper:
                coeff = c
                break
            if i > 0 and ratio <= upper:
                coeff = c
                break
    if valuation_downgrade and coeff > tiers[0]:
        idx = tiers.index(coeff)
        coeff = tiers[max(0, idx - 1)]
    return coeff


def score_momentum(
    mom_pctile: float | None,
    rps_250: float | None,
    template_8: str | None,
    dd_52w_pct: float | None,
    new_high_12m: bool | None,
    bottom_months: float | None,
) -> float | None:
    """趋势动量维 (0-1, 可用子因子归一; SPEC §6.1 因子口径):

    - 12-1 动量全市场分位 (0-100): 前 20% 起评 (≥80), ≥95 满档 → 0.25
    - 250 日 RPS (0-100): ≥70 起评, ≥87 满档 → 0.25
    - 米勒维尼趋势模板 8 条达标数/8 (全部达标满分) → 0.20
    - 距 52 周高点 ≤25% 且近 12 个月创新高 → 1.0; 仅距离达标 → 0.6 → 0.20
    - 底部盘整 3-12 个月加分 → 0.10
    全缺失 → None (诚实无分, 非 0 分).
    """
    parts: list[tuple[float, float]] = []
    if (momentum_score := _clip_linear(mom_pctile, lo=80.0, hi=95.0)) is not None:
        parts.append((momentum_score, 0.25))
    if (rps_score := _clip_linear(rps_250, lo=70.0, hi=87.0)) is not None:
        parts.append((rps_score, 0.25))
    if template_8 is not None:
        n_pass = sum(1 for ch in template_8 if ch == "1")
        parts.append((round(n_pass / 8.0, 4), 0.20))
    if dd_52w_pct is not None and math.isfinite(dd_52w_pct):
        near_high = dd_52w_pct <= 0.25
        if new_high_12m is True and near_high:
            s = 1.0
        elif near_high:
            s = 0.6
        else:
            s = 0.0
        parts.append((s, 0.20))
    if bottom_months is not None and math.isfinite(bottom_months):
        s = 1.0 if 3.0 <= bottom_months <= 12.0 else (0.6 if 12.0 < bottom_months <= 18.0 else 0.0)
        parts.append((s, 0.10))
    if not parts:
        return None
    total_w = sum(w for _, w in parts)
    score = sum(s * w for s, w in parts) / total_w
    return round(min(max(score, 0.0), 1.0), 4)


def score_earnings(
    np_yoy: float | None,
    np_accel: bool | None,
    eps_3y_up: bool | None,
    pead_abnormal: float | None,
    roe: float | None,
    roe_prev: float | None,
    gross_margin: float | None = None,
    gross_margin_prev: float | None = None,
) -> float | None:
    """业绩加速维 (0-1; SPEC §6.1 CANSLIM 口径):

    - 单季净利同比: <0 记 0; 0→60% 线性 → 0.40; ≥20% 加成 +0.15 (CANSLIM-C)
    - 同比双加速 (np_accel, lt.financial_factors 既有) → +0.15
    - 近 3 年年度 EPS 连续增长 (CANSLIM-A) → +0.15
    - PEAD 代理 (业绩预告/快报发布后 3 日累计超额为正, §14-4 零外部依赖
      口径) → +0.15; 负超额记 0 (证据不足不罚)
    - ROE 拐点 (软因子): 由负/零转正 +0.10; 环比上行 +0.05
    - 毛利率连升 (软因子, 需连续两期数据) → +0.05
    主因子 (np_yoy) 缺失 → None (诚实); 加成项 None 时跳过该项归一.
    """
    if np_yoy is None:
        return None
    yoy_score = _clip_linear(np_yoy * 100.0, lo=0.0, hi=60.0)
    if yoy_score is None:
        return None
    score = yoy_score * 0.40
    if np_yoy >= 0.20:
        score += 0.15
    if np_accel is True:
        score += 0.15
    if eps_3y_up is True:
        score += 0.15
    if pead_abnormal is not None and pead_abnormal > 0:
        score += 0.15
    if roe is not None and roe_prev is not None:
        if roe_prev <= 0 < roe:
            score += 0.10
        elif roe > roe_prev > 0:
            score += 0.05
    if (
        gross_margin is not None
        and gross_margin_prev is not None
        and gross_margin > gross_margin_prev
    ):
        score += 0.05
    return round(min(max(score, 0.0), 1.0), 4)


def score_catalyst(
    catalyst_evidence: dict[str, float] | None = None,
    baseline: float = 0.5,
) -> float:
    """催化维 (0-1; SPEC §6.1): 6 个月催化剂日历内有可命名事件 (E1-E3 分级).

    P1/P2 阶段无事件流接线 (§12 路线图): 恒按 config 基线 0.5 (确定性优先,
    不编造证据); P3 catalyst_mapper 接线后 catalyst_evidence 携带
    {E1/E2/E3: 0-1 强度} 时按 max(E1×1.0, E2×0.7, E3×0.4) 封顶 1 计算.
    """
    if not catalyst_evidence:
        return round(min(max(baseline, 0.0), 1.0), 4)
    parts = [
        (float(catalyst_evidence.get("E1") or 0.0), 1.0),
        (float(catalyst_evidence.get("E2") or 0.0), 0.7),
        (float(catalyst_evidence.get("E3") or 0.0), 0.4),
    ]
    score = max(s * w for s, w in parts)
    return round(min(max(score, 0.0), 1.0), 4)


def score_valuation(
    peg: float | None,
    dd_52w_pct: float | None,
) -> float | None:
    """估值位置维 (0-1, 可用子因子归一; SPEC §6.1 允许强势但封顶):

    - PEG (3y CAGR 增速代理, §14-4 一致预期未接入): <1 → 1 / 1-2 线性 /
      >2 记 0 / 负 PEG (亏损) 记 0 → 0.60
    - 距 52 周高点回撤: 0% (强势贴顶) → 0.2 / ≥25% → 1.0 线性 → 0.40
    - 估值封顶条款 (动态 PE > 行业 50% 分位一票否决) 与拥挤度扣分
      (机构持仓 >30% 且距高点 <10%): 数据源 P3/P4 接线, 本维不承载
    - 全缺失 → None.
    """
    parts: list[tuple[float, float]] = []
    if peg is not None and math.isfinite(peg):
        s = 0.0 if peg < 0 else _clip_linear(peg, lo=1.0, hi=2.0, invert=True)
        if s is not None:
            parts.append((s, 0.60))
    if dd_52w_pct is not None:
        drawdown_score = _clip_linear(dd_52w_pct * 100.0, lo=0.0, hi=25.0)
        if drawdown_score is not None:
            parts.append((drawdown_score * 0.8 + 0.2, 0.40))
    if not parts:
        return None
    total_w = sum(w for _, w in parts)
    score = sum(s * w for s, w in parts) / total_w
    return round(min(max(score, 0.0), 1.0), 4)


def score_flow(lhb_inst_net_wan: float | None) -> float | None:
    """资金筹码维 (0-1; SPEC §6.1): 龙虎榜不换手机构专用净买入 (20 日窗口).

    万元口径: 0→0 / 3 亿→1.0 线性; >1.5 亿强加分 +0.2 (封顶 1.0, §3.3
    开源证券口径); 股东户数连降/机构持股家数因子 (§14-4 裁决不接入数据面)
    不承载. 席位级龙虎榜数据面未落地 (fetchers_phase2 只落榜单级 documents)
    → P1/P2 恒 None (诚实留白), 数据面补全后自动生效.
    """
    if lhb_inst_net_wan is None:
        return None
    score = _clip_linear(lhb_inst_net_wan, lo=0.0, hi=30000.0)
    if score is None:
        return None
    if lhb_inst_net_wan > 15000.0:
        score += 0.2
    return round(min(max(score, 0.0), 1.0), 4)


_clip_linear = (
    clip_linear  # C-05 收敛 (2026-09-13): 权威 = intel.stats_common.clip_linear, 内部消费点不迁移
)


__all__ = [
    "DEFAULT_ENV_COEFF_MAP",
    "DIMS",
    "PATH_CYCLE_PRICE",
    "PATH_GROWTH_BOOM",
    "PATH_MANUAL_ONLY",
    "PATH_POLICY",
    "PATH_RESTRUCTURING",
    "PATH_SUPPLY_CLEAR",
    "PATH_TECH_CYCLE",
    "PATH_TURNAROUND",
    "PATH_TYPES",
    "PATH_UNCLASSIFIED",
    "REQUIRED_DIMS",
    "base_weights",
    "core_gate",
    "effective_weights",
    "env_coeff",
    "five_dim_score",
    "pe_target_mt",
    "score_catalyst",
    "score_earnings",
    "score_flow",
    "score_momentum",
    "score_valuation",
    "three_multiplier",
    "type_path_from_signals",
    "watch_gate",
]
