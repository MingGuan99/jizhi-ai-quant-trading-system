"""中短线池评分与空间赔率模型 (SPEC 20260909 §6 权威单实现).

纯函数模块 (无 IO, 无 LLM): 五维加权评分 (权重 v1 §6.1 各 20, 三路径覆盖
§6.2) / 三路径分型 (board_leader/trend_surge/event_pulse, §6.2) / 空间赔率
(连板型梯队空间映射 + 趋势型短窗三乘数, §6.3) / 入池门槛 (§6.2).

复用权威单实现 (禁另写同语义双实现):
- 三乘数 (three_multiplier) 与 PE_up 口径 (pe_target_mt) 复用 ``mt.scoring``
  (趋势型短窗三乘数与 mt 18 个月三乘数同公式, 差异仅在溢价系数 1.15 与门槛,
  经 ``ms_pe_momentum_premium`` 传入);
- 催化维 E1/E2/E3 打分复用 ``mt.scoring.score_catalyst`` (同基线 0.5 口径).

反双重计价 (v1.2): 宏观情绪 (温度计/ebb/涨停溢价) 只由 §6.4 环境闸消费
(开不开仓), 不进评分五维 (选谁)——评分只留个股/题材级横截面信号, 与 mt/lt
「基率环境闸独立于评分」同构。排雷否决闸 (§6.1) 独立于评分, 不进总分。

纪律 (§6.1): 任一维不可得 → None (诚实降级, 禁编中性分); 负 IC 归零走
§10 验证闭环; 权重/阈值初值全部标定域 (config), 变更走 §10.3 参数生命周期。
"""

from __future__ import annotations

import math
from typing import Any

from my_trader_pkg.intel.ms.sentiment_gate import ENV_CONFIRM, ENV_FERMENT
from my_trader_pkg.intel.mt.scoring import (
    pe_target_mt,
    score_catalyst as _score_catalyst,
    three_multiplier,
)

# 五维受控枚举 (§6.1); 新增值走 schema 评审
DIMS = ("rhythm", "identity", "momentum", "catalyst", "flow")

# 三路径受控枚举 (§6.2); 新增值走 schema 评审
PATH_BOARD_LEADER = "board_leader"  # 连板龙头 (引擎 A)
PATH_TREND_SURGE = "trend_surge"  # 趋势加速 (引擎 B)
PATH_EVENT_PULSE = "event_pulse"  # 事件脉冲 (人工立项, 引擎 C)
PATH_UNCLASSIFIED = ""  # 机械分型未判定 (诚实留白, 深度研究复核)
PATH_TYPES = (PATH_BOARD_LEADER, PATH_TREND_SURGE, PATH_EVENT_PULSE)

# 入 core 允许的情绪环境档 (§6.3: {启动, 发酵}; 退潮/冰点/高潮不新开核心仓)
CORE_ENV_STAGES = (ENV_FERMENT, ENV_CONFIRM)

# 五维基础权重维度序 (与 config ms_w_* 对应; effective_weights 归一消费)
_W_DIM_ORDER = ("rhythm", "identity", "momentum", "catalyst", "flow")

# 三击共振硬约束 (§6.1): 动量维 (1d 聚合, 高权威) 缺失 → 无总分, 防单维候选
# 归一化虚高霸榜; 催化维有 0.5 基线恒可算; 题材节奏/龙头辨识/资金筹码允许
# 缺失按可用维归一 (题材库映射/席位级龙虎榜数据面 P2/P3 逐步落地, 诚实留白).
REQUIRED_DIMS = ("momentum",)

# 缺失的非 REQUIRED 维按基线 0.5 计入分子分母 (A3-02): 旧实现把缺失维从分母
# 剔除并按可用维归一, 使「仅 momentum=1.0 + catalyst 基线 0.5」的 trend_surge
# 总分 77.27 越过 core 门槛 75.0, 反而高于五维齐全各 0.75 的 75.0.
_MISSING_DIM_BASELINE = 0.5


def base_weights(cfg: Any) -> dict[str, float]:
    """五维基础权重 (%) 归一化 (§6.1; §14 裁决已落在 config 初值各 20)."""
    raw = {
        "rhythm": float(cfg.ms_w_rhythm),
        "identity": float(cfg.ms_w_identity),
        "momentum": float(cfg.ms_w_momentum),
        "catalyst": float(cfg.ms_w_catalyst),
        "flow": float(cfg.ms_w_flow),
    }
    total = sum(raw.values())
    if total <= 0:
        raise ValueError("五维权重之和必须为正")
    return {k: v / total * 100.0 for k, v in raw.items()}


def effective_weights(cfg: Any, path_type: str) -> dict[str, float]:
    """路径调整后权重 (§6.2; 每行 Δ 求和恒 0, 截断为负的维回补归一防零权)."""
    w = base_weights(cfg)
    adj: dict[str, float] = {k: 0.0 for k in _W_DIM_ORDER}
    for path, d_rhythm, d_identity, d_momentum, d_catalyst, d_flow in cfg.ms_path_adj:
        if path == path_type:
            adj = {
                "rhythm": d_rhythm,
                "identity": d_identity,
                "momentum": d_momentum,
                "catalyst": d_catalyst,
                "flow": d_flow,
            }
            break
    for k in _W_DIM_ORDER:
        w[k] = max(0.0, w[k] + adj[k])
    total = sum(w.values())
    if total <= 0:
        return base_weights(cfg)
    return {k: v / total * 100.0 for k, v in w.items()}


def five_dim_score(
    cfg: Any,
    dims: dict[str, float | None],
    path_type: str,
) -> tuple[dict[str, float], float | None, list[str]]:
    """五维加权总分 (0-100). 硬约束: 动量维缺失 → total None; 其余缺失维
    (None) 按基线 0.5 计入分子分母 (惩罚缺失, 不按可用维归一抬分) 且记 missing;
    可用维权重为零时也无总分。"""
    # 子维统一为 0-1；非有限值与缺失同义，不能参与评分或写入严格 JSON。
    dims = {
        k: v if v is not None and math.isfinite(v) else None for k in DIMS for v in (dims.get(k),)
    }
    missing = [k for k in DIMS if dims.get(k) is None]
    scored: dict[str, float] = {}
    if any(k in missing for k in REQUIRED_DIMS):
        for k in DIMS:
            v = dims.get(k)
            if v is not None:
                scored[k] = float(v)
        return scored, None, missing
    w = effective_weights(cfg, path_type)
    available = [k for k in DIMS if dims.get(k) is not None]
    for k in available:
        v = dims.get(k)
        if v is not None:
            scored[k] = float(v)
    if sum(w[k] for k in available) <= 0.0:
        return scored, None, missing
    total_w = sum(w[k] for k in DIMS)
    if total_w <= 0.0:
        return scored, None, missing
    total: float = 0.0
    for k in DIMS:
        v = dims.get(k)
        total += w[k] * (_MISSING_DIM_BASELINE if v is None else float(v))
    total = total / total_w * 100.0
    return scored, round(total, 4), missing


def type_path_from_signals(
    *,
    current_board_count: int = 0,
    recent_limit_days: int = 0,
    recent_5d_limit_driven: bool = False,
    active_theme: bool = False,
    ma_bull: bool = False,
    rps120: float | None = None,
    dd_52w: float | None = None,
) -> str:
    """三路径机械分型 (§6.2 确定性规则; event_pulse 仅人工 cli 立项, 不在此产出).

    - board_leader: (当前连板 ≥2) 或 (近 5 日涨停 ≥3 且 5 日累计涨幅 ≥50% 由
      涨停日贡献), 且处于活跃题材梯队;
    - trend_surge: 均线多头 (5>10>20>60) + RPS120 ≥85 + 距 52 周高点 ≤25%,
      且不满足 board_leader;
    - 重叠裁决: 同时命中两者 → 默认 trend_surge (可用线闸者不套板闸), 除非
      当前连板 ≥3 则判 board_leader (路径错配是 §1.2 点名最大亏损源, 收紧防
      把可用线闸的趋势股误打成板闸).
    """
    board = (
        current_board_count >= 2 or (recent_limit_days >= 3 and recent_5d_limit_driven)
    ) and active_theme
    trend = (
        ma_bull and rps120 is not None and rps120 >= 85.0 and dd_52w is not None and dd_52w <= 0.25
    )
    if board and trend:
        return PATH_BOARD_LEADER if current_board_count >= 3 else PATH_TREND_SURGE
    if board:
        return PATH_BOARD_LEADER
    if trend:
        return PATH_TREND_SURGE
    return PATH_UNCLASSIFIED


def board_run_gain_pct(limit_pct: float | None, board_count: int | None) -> float:
    """本轮连板累计已实现涨幅 (1d 可得机械口径, §6.3 高位接盘折减输入).

    2026-09-11 审计: board_space_odds.already_gained_pct 无调用方传参恒 0,
    「已实现涨幅 >50% → U×0.5」条款实际未生效; 此处以 (1+r)^连板数 − 1 作
    机械代理 (r = 板块涨停有效涨幅).
    """
    if limit_pct is None or board_count is None or limit_pct <= 0 or board_count < 1:
        return 0.0
    return (1.0 + limit_pct) ** board_count - 1.0


def board_space_odds(
    *,
    r: float | None,
    h_now: int | None,
    h_path: int | None,
    already_gained_pct: float = 0.0,
    lambda_: float = 0.6,
    downside_pessimistic: float = -0.15,
) -> dict[str, float | None]:
    """连板型空间赔率 (§6.3 梯队空间映射, 不用 EPS).

    U = [(1+r)^(H_path−H_now) − 1] × λ (价格空间: 剩余板数复利, 禁板高比值);
    已实现涨幅 >50% 后 U 再 ×0.5 (高位接盘折减); D_pessimistic = 跌停卖不出尾险
    (弃乐观板闸损失); O = U / |D_pessimistic|. 输入缺失/非法 → 全 None (诚实).

    Returns {upside_u (百分数), downside_d (百分数, 负), odds_ratio (无量纲)}.
    """
    if r is None or h_now is None or h_path is None or r <= 0:
        return {"upside_u": None, "downside_d": None, "odds_ratio": None}
    delta = h_path - h_now
    if delta <= 0:
        u_decimal = 0.0
    else:
        u_decimal = ((1.0 + r) ** delta - 1.0) * lambda_
        if already_gained_pct > 0.50:
            u_decimal *= 0.5
    u_pct = round(u_decimal * 100.0, 4)
    d_pct = round(downside_pessimistic * 100.0, 4)
    odds = round(u_decimal / abs(downside_pessimistic), 4) if downside_pessimistic != 0 else None
    return {"upside_u": u_pct, "downside_d": d_pct, "odds_ratio": odds}


def trend_multiplier(
    *,
    eps_bull: float | None,
    eps_neutral: float | None,
    eps_bear: float | None,
    pe_target: float | None,
    pe_bear: float | None,
    price: float | None,
) -> dict[str, float | None]:
    """趋势型短窗三乘数 (§6.3, 60 交易日 horizon) —— 复用 mt.scoring.three_multiplier
    (同公式: U = EPS × PE / P_0 − 1, 百分数口径). EPS 三情景人工录入 (禁止自动
    预测); 任一输入缺失 → 对应情景 None (诚实). P2 无人工 EPS → upside 全 None 属预期."""
    return three_multiplier(
        eps_bull=eps_bull,
        eps_neutral=eps_neutral,
        eps_bear=eps_bear,
        pe_target=pe_target,
        pe_bear=pe_bear,
        price=price,
    )


def watch_gate(cfg: Any, total_score: float | None) -> tuple[bool, str]:
    """入 ms.watch 门槛 (§6.2): 总分 ≥60 且排雷否决闸通过 (排雷在 caller 承载,
    此处只管分数)."""
    if total_score is None or not math.isfinite(total_score):
        return False, "insufficient_score"
    if total_score < cfg.ms_watch_score_min:
        return False, "score_below_watch"
    return True, "ok"


def board_core_gate(
    cfg: Any,
    *,
    total_score: float | None,
    odds_ratio: float | None,
    env_stage: str,
) -> tuple[bool, str]:
    """连板型入 ms.core 门槛 (§6.2/§6.3): 总分 ≥75 + 赔率 O ≥3.0 + 情绪档
    ∈ {启动, 发酵}. 缺失即拒 (诚实)."""
    if total_score is None or not math.isfinite(total_score) or total_score < cfg.ms_core_score_min:
        return False, "score_below_core"
    if odds_ratio is None or not math.isfinite(odds_ratio) or odds_ratio < cfg.ms_board_odds_min:
        return False, "odds_below_threshold"
    if env_stage not in CORE_ENV_STAGES:
        return False, "env_not_permitted"
    return True, "ok"


def trend_core_gate(
    cfg: Any,
    *,
    total_score: float | None,
    upside_neutral: float | None,
    upside_bull: float | None,
    downside_bear: float | None,
    env_stage: str,
) -> tuple[bool, str]:
    """趋势型入 ms.core 门槛 (§6.2/§6.3, v1.2 修正): 总分 ≥75 + 中性 ≥60% +
    乐观 ≥100% + 乐观对悲观 ≥3 + 悲观 ≥−15% (短窗止损紧于 mt) + 情绪档
    ∈ {启动, 发酵}. 缺失即拒 (诚实)."""
    if total_score is None or not math.isfinite(total_score) or total_score < cfg.ms_core_score_min:
        return False, "score_below_core"
    if env_stage not in CORE_ENV_STAGES:
        return False, "env_not_permitted"
    if (
        upside_neutral is None
        or not math.isfinite(upside_neutral)
        or upside_neutral < cfg.ms_trend_upside_neutral_min_pct
    ):
        return False, "upside_neutral_below"
    if (
        upside_bull is None
        or not math.isfinite(upside_bull)
        or upside_bull < cfg.ms_trend_upside_bull_min_pct
    ):
        return False, "upside_bull_below"
    if (
        downside_bear is None
        or not math.isfinite(downside_bear)
        or downside_bear < cfg.ms_trend_downside_bear_min_pct
    ):
        return False, "downside_bear_below"
    if downside_bear == 0:
        return False, "downside_zero"
    if upside_bull / abs(downside_bear) < cfg.ms_trend_odds_min:
        return False, "odds_below_threshold"
    return True, "ok"


def event_space_odds(
    *,
    event_upside_pct: float | None,
    downside_pct: float | None = None,
) -> dict[str, float | None]:
    """事件型空间赔率 (§6.3, 2026-09-10 补缺): 上行 = 同类事件 (重组/政策)
    历史涨幅分布 p25 保守值 (人工通道录入), 下行 = 悲观情景 (默认 -15%,
    config ms_event_downside_pct). O = U / |D|. 输入缺失/非法 → 全 None (诚实)."""
    if event_upside_pct is None or not math.isfinite(event_upside_pct):
        return {"upside_u": None, "downside_d": None, "odds_ratio": None}
    d = downside_pct if downside_pct is not None else -15.0
    odds = round(event_upside_pct / abs(d), 4) if d < 0 else None
    return {
        "upside_u": round(float(event_upside_pct), 4),
        "downside_d": round(float(d), 4),
        "odds_ratio": odds,
    }


event_core_gate = board_core_gate  # 事件型与连板型共享相同核心门槛，保留调用名。


# 题材发酵阶段五态 → 节奏分 (§6.1 题材节奏, 题材库五态映射; 软因子只排序)
# C-04 公开化 (2026-09-13): market_state.concept 跨泳道消费走公开名
THEME_STAGE_SCORE = {
    "启动": 0.5,
    "发酵": 0.8,
    "高潮": 0.6,  # 情绪正但不追高 (拥挤止盈区)
    "退潮": 0.2,
    "冰点": 0.1,
}


def score_rhythm(
    theme_stage: str | None,
    tier_position: str | None,
    theme_crowding_pct: float | None,
) -> float | None:
    """题材节奏维 (0-1, 可用子因子归一; §6.1): 题材发酵阶段 (权重 0.5) +
    题材内梯队位置 (龙头 1.0/跟风 0.5/补涨 0.3, 权重 0.3) + 题材拥挤度
    (成交额占比分位, 越高越拥挤扣分, 权重 0.2). 全缺失 → None (诚实)."""
    parts: list[tuple[float | None, float]] = []
    if theme_stage is not None and theme_stage in THEME_STAGE_SCORE:
        parts.append((THEME_STAGE_SCORE[theme_stage], 0.5))
    if tier_position in ("leader", "follower", "laggard"):
        tier = {"leader": 1.0, "follower": 0.5, "laggard": 0.3}[tier_position]
        parts.append((tier, 0.3))
    if theme_crowding_pct is not None:
        # 拥挤度 0-100: 越高越拥挤 (越扣分)
        parts.append((_clip_linear(theme_crowding_pct, lo=0.0, hi=100.0, invert=True), 0.2))
    return _sub_weighted(parts)


def score_identity(
    board_count: int | None,
    first_seal_order: int | None,
    resonance_count: int | None,
    theme_level: str | None,
) -> float | None:
    """龙头辨识维 (0-1, 可用子因子归一; §6.1 连板型口径): 连板高度 (权重 0.4) +
    首封顺序 (权重 0.2, 盘中字段常缺失) + 板块共振数 (权重 0.2) + 题材级别
    (权重 0.2). 趋势型辨识度并入动量维, 本维可全 None. 全缺失 → None (诚实)."""
    parts: list[tuple[float | None, float]] = []
    if board_count is not None:
        parts.append((_board_count_score(board_count), 0.4))
    if first_seal_order is not None and first_seal_order >= 1:
        # 首封顺序: 第 1 名满档, 1→10 线性衰减 (越早封辨识度越高)
        parts.append((_clip_linear(float(first_seal_order), lo=1.0, hi=10.0, invert=True), 0.2))
    if resonance_count is not None:
        parts.append((_clip_linear(float(resonance_count), lo=0.0, hi=5.0), 0.2))
    if theme_level in ("顶级", "中级", "小题材"):
        lvl = {"顶级": 1.0, "中级": 0.6, "小题材": 0.3}[theme_level]
        parts.append((lvl, 0.2))
    return _sub_weighted(parts)


def _board_count_score(bc: int) -> float:
    """连板高度 → 0-1 辨识分 (连板越高龙头辨识度越高, 离散映射)."""
    return min(1.0, max(0.0, 0.15 * bc + 0.05))


def score_momentum(
    mom_pctile: float | None,
    rps120: float | None,
    rps250: float | None,
    dd_52w: float | None,
    ma_bull: bool | None,
    volume_ratio: float | None,
) -> float | None:
    """趋势动量维 (0-1, 可用子因子归一; §6.1/§5.3 引擎 B 口径):

    - 20/60 日动量全市场分位 (0-100): ≥80 起评, ≥95 满档 → 0.25
    - RPS120: ≥70 起评, ≥85 满档 → 0.15
    - RPS250: ≥70 起评, ≥87 满档 → 0.15
    - 距 52 周高点 (0-1, 越小越好): ≤25% 满档 → 0.15
    - 均线多头 (5>10>20>60): 1.0/0.0 → 0.15
    - 放量突破量比: 1→2 线性满档 → 0.15
    全缺失 → None (诚实无分, 非 0 分).
    """
    parts: list[tuple[float | None, float]] = []
    if mom_pctile is not None:
        parts.append((_clip_linear(mom_pctile, lo=80.0, hi=95.0), 0.25))
    if rps120 is not None:
        parts.append((_clip_linear(rps120, lo=70.0, hi=85.0), 0.15))
    if rps250 is not None:
        parts.append((_clip_linear(rps250, lo=70.0, hi=87.0), 0.15))
    if dd_52w is not None:
        parts.append((_clip_linear(dd_52w * 100.0, lo=0.0, hi=25.0, invert=True), 0.15))
    if ma_bull is not None:
        parts.append((1.0 if ma_bull else 0.0, 0.15))
    if volume_ratio is not None:
        parts.append((_clip_linear(volume_ratio, lo=1.0, hi=2.0), 0.15))
    return _sub_weighted(parts)


def score_catalyst(
    catalyst_evidence: dict[str, float] | None = None, baseline: float = 0.5
) -> float:
    """催化事件维 (0-1; §6.1) —— 复用 mt.scoring.score_catalyst 权威实现
    (4 周内可命名催化 E1/E2/E3 → max(E1×1.0, E2×0.7, E3×0.4); 无证据 → 基线 0.5,
    确定性优先不编造)."""
    return _score_catalyst(catalyst_evidence, baseline)


def score_flow(
    lhb_inst_net_wan: float | None,
    turnover: float | None,
    seal_strength: float | None,
) -> float | None:
    """资金筹码维 (0-1, 可用子因子归一; §6.1): 龙虎榜机构净买 (权重 0.5, 万元
    0→3 亿线性) + 换手率黄金区 (权重 0.3, 百分比 3%-25% 满分, 同
    _turnover_golden 实现) + 封单强度 (权重 0.2, 盘中字段常缺失).
    封单强度非有限 (NaN/Inf) 或为负 → 视作缺失剔除 (不折满分/零分伪分, 其余子因子
    按可用权重重归). 全缺失 → None (诚实)."""
    parts: list[tuple[float | None, float]] = []
    if lhb_inst_net_wan is not None:
        s = _clip_linear(lhb_inst_net_wan, lo=0.0, hi=30000.0)
        if s is not None:
            if lhb_inst_net_wan > 15000.0:
                s += 0.2
            parts.append((min(s, 1.0), 0.5))
    if turnover is not None:
        parts.append((_turnover_golden(turnover), 0.3))
    if seal_strength is not None and math.isfinite(seal_strength) and seal_strength >= 0.0:
        parts.append((min(max(seal_strength, 0.0), 1.0), 0.2))
    return _sub_weighted(parts)


def _turnover_golden(turnover_pct: float) -> float | None:
    """换手率黄金区 (§6.1 换手黄金区, 软因子只排序): 3%-25% 健康满分, <3% 缩量
    线性衰减, >25% 起拥挤线性衰减至 40% (游资口径 5%-20% 最优, 放宽至 3-25
    初值; 2026-09-11 审计修正 docstring: 原写 >30% 与实现 25 不符)."""
    if turnover_pct <= 3.0:
        return _clip_linear(turnover_pct, lo=0.0, hi=3.0)
    if turnover_pct <= 25.0:
        return 1.0
    return _clip_linear(turnover_pct, lo=25.0, hi=40.0, invert=True)


def _sub_weighted(parts: list[tuple[float | None, float]]) -> float | None:
    """子因子加权归一 (None 子因子剔除, 权重随可用集重归; 空集 → None)."""
    usable = [(s, w) for s, w in parts if s is not None]
    if not usable:
        return None
    total_w = sum(w for _, w in usable)
    if total_w <= 0:
        return None
    score = sum(s * w for s, w in usable) / total_w
    return round(min(max(score, 0.0), 1.0), 4)


def _clip_linear(x: float, *, lo: float, hi: float, invert: bool = False) -> float | None:
    """x 在 [lo, hi] 线性映射到 [0, 1] (invert: 越小越好).

    非有限输入 (NaN/Inf) → None (诚实缺因子, 由 _sub_weighted 剔除; 2026-09-11
    审计: 原实现 NaN 经 min/max 折叠成满分 = fail-open).
    """
    if not math.isfinite(x):
        return None
    if hi == lo:
        return 0.0
    t = (x - lo) / (hi - lo)
    t = max(0.0, min(1.0, t))
    return 1.0 - t if invert else t


__all__ = [
    "CORE_ENV_STAGES",
    "DIMS",
    "PATH_BOARD_LEADER",
    "PATH_EVENT_PULSE",
    "PATH_TREND_SURGE",
    "PATH_TYPES",
    "PATH_UNCLASSIFIED",
    "REQUIRED_DIMS",
    "base_weights",
    "board_core_gate",
    "board_run_gain_pct",
    "board_space_odds",
    "effective_weights",
    "event_core_gate",
    "event_space_odds",
    "five_dim_score",
    "pe_target_mt",
    "score_catalyst",
    "score_flow",
    "score_identity",
    "score_momentum",
    "score_rhythm",
    "three_multiplier",
    "trend_core_gate",
    "trend_multiplier",
    "type_path_from_signals",
    "watch_gate",
]
