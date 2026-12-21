"""长线池评分与翻倍潜力模型 (SPEC 20260908 §6 权威单实现).

纯函数模块 (无 IO, 无 LLM): 五维加权评分 / 七类路径分型 / 翻倍三乘数 /
入池门槛 / 季度调样缓冲带. 全部参数读 IntelConfig (标定域), 禁散落业务码.

纪律 (SPEC §6.1): 权重与阈值初值全部标定域; 负 IC 归零走 §10 验证闭环;
重组并购型 (restructuring) 仅人工通道, 不参与自动初筛评分.
"""

from __future__ import annotations

import math
from typing import Any

from my_trader_pkg.intel.stats_common import clip_linear, three_multiplier

DIMS = ("growth", "quality", "industry", "valuation", "position")

# 七类路径受控枚举 (SPEC §6.2); 新增值走 schema 评审
PATH_GROWTH_BOOM = "growth_boom"  # 景气爆发型
PATH_TURNAROUND = "turnaround"  # 困境反转型
PATH_POLICY = "policy"  # 政策催化型
PATH_TECH_CYCLE = "tech_cycle"  # 技术/产品周期型
PATH_RESTRUCTURING = "restructuring"  # 重组并购型 (仅人工通道)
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


def base_weights(cfg: Any) -> dict[str, float]:
    """五维基础权重 (%) 归一化. Position 降权裁决 (§14-4) 已落在 config 初值."""
    raw = {
        "growth": float(cfg.lt_w_growth),
        "quality": float(cfg.lt_w_quality),
        "industry": float(cfg.lt_w_industry),
        "valuation": float(cfg.lt_w_valuation),
        "position": float(cfg.lt_w_position),
    }
    total = sum(raw.values())
    if total <= 0:
        raise ValueError("五维权重之和必须为正")
    return {k: v / total * 100.0 for k, v in raw.items()}


def effective_weights(cfg: Any, path_type: str) -> dict[str, float]:
    """路径调整后权重 (Δ 按 SPEC §6.2 原表叠加后整体归一; 截断为负的维度回补归一).

    2026-12-09 参数裁决 (AUD-20261209-lt-pool-audit/L-09): 不再要求每行 Δ 代数和为 0 ——
    旧实现为凑 Δ=0 额外扣 Position, 使部分路径该维权重精确为 0。
    """
    w = base_weights(cfg)
    adj: dict[str, float] = dict(zip(DIMS, (0.0,) * len(DIMS), strict=True))
    for path, d_growth, d_quality, d_industry, d_valuation, d_position in cfg.lt_path_adj:
        if path == path_type:
            adj = {
                "growth": d_growth,
                "quality": d_quality,
                "industry": d_industry,
                "valuation": d_valuation,
                "position": d_position,
            }
            break
    for k in DIMS:
        w[k] = max(0.0, w[k] + adj[k])
    total = sum(w.values())
    if total <= 0:
        return base_weights(cfg)
    return {k: v / total * 100.0 for k, v in w.items()}


# 三层共振硬约束 (SPEC §1.2): 成长/质量/估值三元缺失任一 → 无总分
# (单维候选归一化会虚高到 1.0 霸榜, 2026-09-08 lt_scan 实证); 产业/位置
# 允许缺失按可用维归一 (Position 数据源未接入, §14-4 裁决)
REQUIRED_DIMS = ("growth", "quality", "valuation")


def five_dim_score(
    cfg: Any,
    dims: dict[str, float | None],
    path_type: str,
) -> tuple[dict[str, float], float | None, list[str]]:
    """五维加权总分 (**0-1** 量纲 = 子维同量纲加权平均; 见下方量纲注).
    成长/质量/估值三元缺失任一 → total None (三层共振硬约束); 其余缺失维 (None)
    从分子分母剔除并记 missing; 全维缺失 → None (诚实无分, 非 0 分).
    重组并购型 → 全部 None (人工通道).

    量纲注 (审计 F-08, 2026-09-12 更正原 docstring 的「0-100」): 本泳道
    ``total`` 与子维同量纲 (0-1), 无绝对阈值消费 (仅相对比较/末位分档);
    ``ms`` 泳道同类函数乘 100 (``ms_scores`` 0-100, 配 ``ms_*_score_min`` 阈值)
    —— **跨泳道数值不可直接比较**, 移交/看板需先对齐量纲。"""
    if path_type in PATH_MANUAL_ONLY:
        return {k: 0.0 for k in DIMS}, None, list(DIMS)
    scored: dict[str, float] = {}
    for k in DIMS:
        v = dims.get(k)
        if v is not None:
            scored[k] = float(v)
    missing = [k for k in DIMS if k not in scored]
    if any(k in missing for k in REQUIRED_DIMS):
        return scored, None, missing
    w = effective_weights(cfg, path_type)
    total_w = sum(w[k] for k in scored)
    total = sum(w[k] * scored[k] for k in scored) / total_w
    return scored, round(total, 4), missing


def type_path_from_signals(
    *,
    sector_path_hint: str = "",
    roe: float | None = None,
    roe_prev: float | None = None,
    has_control_change: bool = False,
    price_2nd_deriv_negative: bool = False,
    price_boom_hint: bool = False,
) -> str:
    """七类路径机械分型 (确定性规则, SPEC §6.2).

    优先次序: 重组并购 (事件) → 困境反转 (ROE 由负/零转正, 须有前期证据:
    roe_prev 缺失不得推断反转) → 周期涨价/供给出清 (价格二阶导转负 + 周期
    题材) → 赛道路径提示 (政策/技术/景气) → 未分类.
    """
    if has_control_change:
        return PATH_RESTRUCTURING
    if roe is not None and roe_prev is not None and roe_prev <= 0 and roe > 0:
        return PATH_TURNAROUND
    if sector_path_hint in (PATH_CYCLE_PRICE, PATH_SUPPLY_CLEAR):
        if price_boom_hint or price_2nd_deriv_negative:
            return PATH_CYCLE_PRICE
        return PATH_SUPPLY_CLEAR
    if sector_path_hint in (
        PATH_GROWTH_BOOM,
        PATH_POLICY,
        PATH_TECH_CYCLE,
    ):
        return sector_path_hint
    return PATH_UNCLASSIFIED


def pe_percentile_value(pe_series: list[float] | tuple[float, ...], pct: float) -> float | None:
    """PE 序列的分位值 (线性插值, 确定性): pct ∈ [0,100]. 空序列 → None.

    与「估值分位」语义一致: 0.8 分位 = 80% 的样本 PE 低于该值 (SPEC §6.3
    「自身 3 年 PE 分位 80% 对应值」)。纯函数, 禁新依赖。
    """
    vals = sorted(float(v) for v in pe_series if v is not None and float(v) > 0)
    if not vals:
        return None
    if len(vals) == 1:
        return round(vals[0], 6)
    pos = min(max(float(pct), 0.0), 100.0) / 100.0 * (len(vals) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(vals) - 1)
    frac = pos - lo
    return round(vals[lo] * (1.0 - frac) + vals[hi] * frac, 6)


def peer_pe_median(
    peer_pes: list[float] | tuple[float, ...], *, min_peers: int = 3
) -> float | None:
    """行业可比 PE 中枢 = 同赛道可比 PE 中位数; 样本 < min_peers → None (诚实缺失).

    中位数抗极值 (亏损/微利公司 PE 失真), 样本门槛防「两三家凑一个中枢」。
    """
    vals = sorted(float(v) for v in peer_pes if v is not None and float(v) > 0)
    if len(vals) < max(1, int(min_peers)):
        return None
    n = len(vals)
    mid = n // 2
    return round(vals[mid] if n % 2 else (vals[mid - 1] + vals[mid]) / 2.0, 6)


def capped_pe_target(
    *,
    pe_target: float | None,
    pe_bear: float | None = None,
    industry_peer_pe: float | None = None,
    own_pe_p80: float | None = None,
    own_pe_p10: float | None = None,
    growth_premium: float = 1.0,
) -> dict[str, Any]:
    """目标 PE 上限接线 (SPEC §6.3, 审计 REQ-L-029).

    口径: ``PE_target = min(行业可比 PE 中枢 × 成长溢价系数, 自身 3 年 PE 分位
    80% 对应值)``; 人工录入值作为**候选**参与取 min (人工不能突破上限)。
    悲观情景估值优先用自身 PE 分位 10% 对应值, 不可得时回退人工 ``pe_bear``。

    缺数据一律显式回退 + 标注 (``fallback=True`` / ``missing``), 不用占位数字
    冒充「已封顶」; 返回值可直接喂 :func:`three_multiplier`。
    """
    caps: dict[str, float] = {}
    if industry_peer_pe is not None and float(industry_peer_pe) > 0:
        caps["industry_peer_x_premium"] = round(
            float(industry_peer_pe) * float(growth_premium or 1.0), 6
        )
    if own_pe_p80 is not None and float(own_pe_p80) > 0:
        caps["own_p80"] = round(float(own_pe_p80), 6)
    missing: list[str] = []
    if "industry_peer_x_premium" not in caps:
        missing.append("industry_peer_pe")
    if "own_p80" not in caps:
        missing.append("own_pe_p80")

    cap: float | None = min(caps.values()) if caps else None
    cap_source = min(caps, key=lambda k: caps[k]) if caps else "none"
    manual = float(pe_target) if pe_target is not None else None
    if cap is None:
        resolved = manual
        capped = False
        fallback = True
        reason = "无行业可比 PE 与自身 PE 分位数据 → 回退人工录入值 (诚实缺失, 未封顶)"
    else:
        resolved = min(manual, cap) if manual is not None else cap
        capped = manual is not None and manual > cap
        fallback = manual is None
        reason = (
            f"人工目标 PE {manual} 超上限 {cap} ({cap_source}) → 已封顶"
            if capped
            else f"未超上限 {cap} ({cap_source})"
            if manual is not None
            else "人工目标 PE 缺失 → 直接用上限值"
        )
    bear_resolved = (
        round(float(own_pe_p10), 6)
        if own_pe_p10 is not None and float(own_pe_p10) > 0
        else (float(pe_bear) if pe_bear is not None else None)
    )
    bear_source = "own_p10" if bear_resolved is not None and own_pe_p10 else "manual"
    return {
        "pe_target": resolved,
        "pe_bear": bear_resolved,
        "manual_pe_target": manual,
        "cap": cap,
        "cap_source": cap_source,
        "cap_components": caps,
        "capped": capped,
        "fallback": fallback,
        "bear_source": bear_source,
        "missing": missing,
        "reason": reason,
    }


def core_gate(
    cfg: Any, upside_neutral: float | None, downside_bear: float | None
) -> tuple[bool, str]:
    """核心池门槛 (§6.3, §14-5 裁决): 中性 ≥100% 且悲观 ≥−35%; 缺失即拒 (诚实)."""
    if upside_neutral is None or downside_bear is None:
        return False, "insufficient_hypothesis"
    if upside_neutral < cfg.lt_core_upside_min_pct:
        return False, "upside_below_threshold"
    if downside_bear < cfg.lt_core_downside_max_pct:
        return False, "downside_below_tolerance"
    return True, "ok"


def watch_gate(cfg: Any, upside_neutral: float | None) -> tuple[bool, str]:
    """观察池门槛 (§6.3): 中性 ≥60%. 仅观察种子 (无 EPS 情景) 走人工通道,
    不因 insufficient_hypothesis 拒绝入观察 (SPEC §11 首批候选裁决)."""
    if upside_neutral is None:
        return False, "insufficient_hypothesis"
    if upside_neutral < cfg.lt_watch_upside_min_pct:
        return False, "upside_below_threshold"
    return True, "ok"


def core_rebalance(
    cfg: Any,
    *,
    prev_active: set[str],
    ranked: list[dict[str, Any]],
    retained: set[str] | None = None,
) -> dict[str, Any]:
    """季度调样缓冲带 (§8.2): 按总分降序; 末位 = 第 core_max 名分数.

    - 在池者: 分数 ≥ 末位×0.9 保留 (跌出才移除);
    - 新进者: 分数 ≥ 末位×(1+10%) 才准入, 按序补位至 core_max;
    - 池规模不达 core_min 不硬凑 (宁缺毋滥, 与父 SPEC「禁止凑池」同纪律).
    """
    ordered = sorted(ranked, key=lambda r: (-(r.get("total_score") or -1.0), r["code"]))
    kept = sorted(retained or ())
    available = cfg.lt_core_max - len(kept)
    if not ordered or available <= 0:
        return {
            "kept": kept,
            "entered": [],
            "exited": sorted(prev_active.difference(kept)),
            "admitted": kept.copy(),
        }
    # 缺新评分的既有成员先占用原名额，其余候选按剩余容量计算末位。
    if len(ordered) <= available:
        cutoff_score = 0.0
    else:
        cutoff_score = ordered[available - 1].get("total_score") or 0.0
    keep_bar = cutoff_score * cfg.lt_buffer_out_factor
    enter_bar = cutoff_score * (1.0 + cfg.lt_buffer_in_pct / 100.0)

    entered: list[str] = []
    # 先保留缓冲带内的旧成员（同样受 core_max 约束），剩余容量再供新进。
    selection_order = [r for r in ordered if r["code"] in prev_active] + [
        r for r in ordered if r["code"] not in prev_active
    ]
    for r in selection_order:
        code = r["code"]
        if len(kept) + len(entered) >= cfg.lt_core_max:
            break
        if code in prev_active:
            if (r.get("total_score") or 0.0) >= keep_bar:
                kept.append(code)
            continue
        if (r.get("total_score") or 0.0) >= enter_bar:
            entered.append(code)
    admitted = kept + entered
    # 补齐逻辑: 新进闸已按 enter_bar 过滤, 不足 core_max 不硬凑
    exited = [c for c in prev_active if c not in kept]
    return {"kept": kept, "entered": entered, "exited": exited, "admitted": admitted}


def score_growth(rev_cagr: float | None, np_yoy: float | None, np_accel: bool) -> float | None:
    """成长维 (0-1): 营收 3y CAGR 线性 5%→45% 计 0→1; 利润双加速 +0.15;
    利润同比为负封顶 0.3 (防伪成长). 全缺失 → None."""
    cagr_score = _clip_linear(None if rev_cagr is None else rev_cagr * 100.0, lo=5.0, hi=45.0)
    if np_yoy is not None and not math.isfinite(np_yoy):
        np_yoy = None
    if cagr_score is None and np_yoy is None:
        return None
    # 债-23 (2026-09-14): 营收 CAGR 缺失时旧实现给 0.5 中性分 —— 「缺数据」
    # 被伪装成「中等成长」, 真实 CAGR 1% 的标的得 0 分反而排在缺数据的次新股
    # 之后(缺数据优先于真实低成长, 排序反转)。改: 主输入缺失 → 0.0 参与
    # (不假装中等、不整单拒评; 与 score_position「不编造中性分」纪律同向),
    # 利润加速/负封顶逻辑保留(有利润面证据仍可加分/封顶)。
    base = 0.0 if cagr_score is None else cagr_score
    if np_accel:
        base += 0.15
    if np_yoy is not None and np_yoy < 0:
        base = min(base, 0.3)
    return round(min(max(base, 0.0), 1.0), 4)


def score_quality(
    roe: float | None,
    ocf_np_ratio: float | None,
    goodwill_ratio: float | None,
    debt_ratio: float | None,
) -> float | None:
    """质量维 (0-1, 可用子因子归一): ROE 0→0 / 15%→0.6 线性;
    现金流净利比 <40%→0 / ≥80%→0.2; 商誉/净资产 >30% 扣 0.3;
    资产负债率 >60% 扣 0.15. 全缺失 → None.

    量纲: ``roe`` 是**百分数** (xtdata PershareIndex ``net_roe`` 摊薄 ROE, 7.0 即 7%;
    2026-11-24 生产封存补件实测 roe/(eps/bps) 中位数≈100), 直接按 0–15 映射, 不再乘 100;
    其余三项为小数比率。"""
    parts: list[tuple[float, float]] = []
    if (roe_score := _clip_linear(roe, lo=0.0, hi=15.0)) is not None:
        parts.append((roe_score, 0.6))
    if ocf_np_ratio is not None:
        cash_score = _clip_linear(ocf_np_ratio * 100.0, lo=40.0, hi=80.0)
        if cash_score is not None:
            parts.append((cash_score, 0.2))
    if goodwill_ratio is not None and math.isfinite(goodwill_ratio):
        parts.append((1.0 if goodwill_ratio <= 0.30 else 0.0, 0.3))
    if debt_ratio is not None and math.isfinite(debt_ratio):
        parts.append((1.0 if debt_ratio <= 0.60 else 0.0, 0.15))
    if not parts:
        return None
    total_w = sum(w for _, w in parts)
    score = sum(s * w for s, w in parts) / total_w
    return round(min(max(score, 0.0), 1.0), 4)


def score_industry(
    sector_composite: float | None,
    chain_bonus: float,
    policy_bonus: float,
) -> float | None:
    """产业维 (0-1): 赛道综合分 (0-1) × 环节卡位加成 × 政策顺风加成, 封顶 1."""
    if sector_composite is None:
        return None
    score = sector_composite * (1.0 + chain_bonus) * (1.0 + policy_bonus)
    return round(min(score, 1.0), 4)


def score_valuation(
    peg: float | None,
    pe_pctile: float | None,
    dd_52w_pct: float | None,
) -> float | None:
    """估值赔率维 (0-1, 可用子因子归一): PEG <1→1 / >2→0 线性;
    PE 分位 <60%→0.5 起评 / <20%→1; 距 52 周高点回撤 ≥30% 满分, 0→0.2.
    负 PEG (亏损) 与分位 >80% 记 0. 全缺失 → None."""
    parts: list[tuple[float, float]] = []
    if peg is not None and math.isfinite(peg):
        # 负 PEG (亏损) 记 0; PEG ≤1 满分, ≥2 归零, 其间线性递减。
        # 2026-09-09 #4910 独立审计 P1: 原实现 lo=2.0/hi=1.0 已自带反向,
        # 再叠 invert=True 构成双重反转 —— 便宜成长股 (PEG<1) 得 0 分、
        # 贵股 (PEG>2) 得满分, 且负 PEG 走 1.0 满分分支, 与本 docstring
        # 及 SPEC §6.1「PEG<1 可买 / >2 警惕」全反 (估值维权重 15 系统性反向)。
        s = 0.0 if peg < 0 else _clip_linear(peg, lo=1.0, hi=2.0, invert=True)
        if s is not None:
            parts.append((s, 0.4))
    if pe_pctile is not None and math.isfinite(pe_pctile):
        if pe_pctile > 0.8:
            s = 0.0
        else:
            s = (
                1.0
                if pe_pctile <= 0.2
                else _clip_linear(pe_pctile * 100.0, lo=20.0, hi=60.0, invert=True)
            )
        if s is not None:
            parts.append((s, 0.35))
    if dd_52w_pct is not None:
        s = _clip_linear(dd_52w_pct * 100.0, lo=0.0, hi=30.0)
        if s is not None:
            parts.append((s, 0.25))
    if not parts:
        return None
    total_w = sum(w for _, w in parts)
    score = sum(s * w for s, w in parts) / total_w
    return round(min(max(score, 0.0), 1.0), 4)


def score_position(
    cfg: Any,
    *,
    institution_ratio: float | None = None,
    report_count: float | None = None,
    price_pctile_3y: float | None = None,
    unlock_penalty: float | None = None,
) -> float | None:
    """位置筹码维 (0-1, 可用子因子归一; 2026-09-14 **解冻接线**).

    背景: 本维原为字面 ``return None`` —— §14-4 裁决时机构持仓/研报关注/北向均无数据面,
    维权重由 30 降到 5 并由其余维分担。2026-09-14 用户裁决「按数据面现状解冻」:
    四项输入中三项已备, **北向个股持股永久不可得**(上游 2024-08-16 起停止披露, 实测
    600519/300750 双票同日终止) ⇒ 以「北向缺席」登记, 不再冻结整维 (长线 SPEC §14-4 更新)。

    三项加分 (低者加分 —— 低配/低关注/低位; 区间为 config 标定域):
    - 机构持仓分位: 六类合计占流通股 **比例 (0-1)** ≤``lt_position_inst_low_pct`` → 1.0,
      ≥``..._high_pct`` → 0.0 (≥30% 即拥挤区, 与退出规则 ``crowding_reverse`` 同锚)。
      参数名带 ``ratio`` 是刻意的: 输入 0-1 比例, 与 ``crowding_reverse`` 读的**百分数**
      ``institution_pct`` 是两套量纲, 键名不混用 (2026-09-14 审计 P3-3)。
    - 研报关注度: 近 ``lt_position_report_lookback_days`` 日评级条数, 0 条 → 1.0, ≥high → 0.0;
    - 长期横盘/历史低位: 3 年价格分位 (``price_factors.price_pctile_3y``) 低者加分。
    一项扣分: 近 ``lt_position_unlock_lookback_days`` 日存在解禁记录 → 扣
    ``lt_position_unlock_penalty`` (绝对扣减, 结果下限 0)。

    全部子因子缺失 → None (评分侧按可用维归一, 不编造中性分)。参数标定域初值,
    负 IC 归零走 SPEC §10 验证闭环。
    """
    parts: list[tuple[float, float]] = []
    if institution_ratio is not None:
        inst_score = _clip_linear(
            institution_ratio * 100.0,
            lo=float(cfg.lt_position_inst_low_pct),
            hi=float(cfg.lt_position_inst_high_pct),
            invert=True,
        )
        if inst_score is not None:
            parts.append((inst_score, 0.4))
    if report_count is not None:
        report_score = _clip_linear(
            float(report_count),
            lo=float(cfg.lt_position_report_low),
            hi=float(cfg.lt_position_report_high),
            invert=True,
        )
        if report_score is not None:
            parts.append((report_score, 0.3))
    if price_pctile_3y is not None:
        price_score = _clip_linear(
            price_pctile_3y * 100.0,
            lo=float(cfg.lt_position_lowpct_low),
            hi=float(cfg.lt_position_lowpct_high),
            invert=True,
        )
        if price_score is not None:
            parts.append((price_score, 0.3))
    if not parts:
        return None
    total_w = sum(w for _, w in parts)
    score = sum(sv * w for sv, w in parts) / total_w
    if unlock_penalty and math.isfinite(unlock_penalty):
        score -= float(unlock_penalty)
    return round(min(max(score, 0.0), 1.0), 4)


_clip_linear = (
    clip_linear  # C-05 收敛 (2026-09-13): 权威 = intel.stats_common.clip_linear, 内部消费点不迁移
)


def sector_composite_raw(space: float, certainty: float, valuation: float) -> float:
    """赛道三维加权原始综合分 (§11.1, 1-5 尺度) —— **落库口径唯一实现**.

    ``lt_sector_ratings.composite`` 存的就是本值 (SPEC §7.2 schema 注释同口径);
    需要 0-1 时一律再走 ``normalize_sector_composite``, 禁止另写换算。
    """
    return round(0.4 * space + 0.4 * certainty + 0.2 * valuation, 2)


def normalize_sector_composite(raw: float) -> float:
    """1-5 尺度综合分 → 0-1 (min-max: 1→0, 5→1) —— **归一口径唯一实现**.

    2026-09-09 #4910 独立审计 P2: 此前本模块 ``sector_composite`` 是死代码,
    实盘走 ``sectors.latest_sector_scores`` 内联的 ``raw/5.0`` —— 同语义双实现
    且口径冲突 (raw/5 给最弱赛道 0.2 地板分, 系统性抬高产业维输入),
    违反仓库铁律「权威源唯一」(authority_sources.md)。收敛到本函数。
    """
    return round(max(0.0, min(1.0, (raw - 1.0) / 4.0)), 4)


def sector_composite(space: float, certainty: float, valuation: float) -> float:
    """赛道综合分 0-1 (§11.1 口径): 三维加权 → min-max 归一."""
    return normalize_sector_composite(sector_composite_raw(space, certainty, valuation))


__all__ = [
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
    "capped_pe_target",
    "core_gate",
    "core_rebalance",
    "effective_weights",
    "five_dim_score",
    "normalize_sector_composite",
    "peer_pe_median",
    "pe_percentile_value",
    "score_growth",
    "score_industry",
    "score_position",
    "score_quality",
    "score_valuation",
    "sector_composite",
    "sector_composite_raw",
    "three_multiplier",
    "type_path_from_signals",
    "watch_gate",
]
