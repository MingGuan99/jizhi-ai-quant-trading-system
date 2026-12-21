"""st 五维评分 + 五型分型 + 三段标注 (SPEC 20260909 v1.1 §6, P2 评分模型).

评分纪律 (§6.1): 五维全部机械可重算 (确定性), LLM 只用于 P4 六维报告定性
过闸项; 总分与各维分数随 st_scores 落盘 (PIT 可审计); 负 IC 归零走 §10.3
参数生命周期 (权重由 config 承载, st_validate 报告后人工裁决); 权重 v1
全部标定域。分型器只规定正向口径、不叠加权重调整 (权重和恒 100, §6.2
实施注记); 三段标注 P2 影子期数据未标定 → 诚实全 None (§6.3 门槛 watch/
core 属 P4/P5)。
"""

from __future__ import annotations

from typing import Any

# 五型打法受控枚举 (§6.2, §7.2 play_type 列)
PLAY_FIRST_BOARD = "首板族"
PLAY_PROMOTE = "接力族"
PLAY_LOW_PULL = "低吸族"
PLAY_START = "启动族"
PLAY_RIDE = "骑乘族"
PLAY_TYPES = (PLAY_FIRST_BOARD, PLAY_PROMOTE, PLAY_LOW_PULL, PLAY_START, PLAY_RIDE)

# 情绪档位基分 (§6.1 情绪维: 高潮满档/退潮清分, 标定域)
_EMOTION_BASE = {
    "退潮": 0.0,
    "冰点": 30.0,
    "分歧": 60.0,
    "发酵": 80.0,
    "高潮": 100.0,
}

_GRADE_BONUS = {"S": 8.0, "A": 5.0, "B": 0.0, "C": -3.0}


def _clamp(v: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(float(v), hi))


def score_emotion(
    *,
    stage: str,
    stage_score: float | None,
    promote_rate: float | None,
    break_rate: float | None,
) -> float:
    """情绪环境维 (25): 档位基分 + 七指标合成微调 + 晋级/炸板修正 (§6.1).

    退潮 → 绝对清分 0 (§6.1「退潮清分」, 修正项不复活); 其余档位基分 +
    微调 (标定域).
    """
    if stage == "退潮":
        return 0.0
    base = _EMOTION_BASE.get(stage, 30.0)
    adj = (stage_score - 0.5) * 20.0 if stage_score is not None else 0.0
    if promote_rate is not None:
        adj += (promote_rate - 0.15) * 20.0
    if break_rate is not None:
        adj -= max(0.0, break_rate - 0.25) * 40.0
    return round(_clamp(base + adj), 2)


def score_theme(
    *,
    intensity: float | None,
    grade: str,
    cluster_n: int,
    catalyst: dict[str, float] | None,
) -> float:
    """题材主线维 (25): 题材强度 + 主线地位 (集群) + 催化等级 E1>E2>E3 (§6.1).

    无题材映射 → 无主线基线 30 (杂毛题材首板潮 = 陷阱, §4 主线层).
    """
    base = 30.0 if intensity is None else 50.0 + _clamp(float(intensity), 0.0, 1.0) * 30.0
    base += min(int(cluster_n), 3) / 3.0 * 10.0
    base += _GRADE_BONUS.get(grade, 0.0)
    cat = catalyst or {}
    base += (
        max(float(cat.get("E1") or 0.0), float(cat.get("E2") or 0.0), float(cat.get("E3") or 0.0))
        * 15.0
    )
    return round(_clamp(base), 2)


def score_leader(
    *,
    board_ratio: float,
    theme_top: bool,
    recognition: int,
) -> float:
    """龙头梯队维 (20): 全场板高位次 + 题材内真龙 + 辨识度 + 梯队完整度 (§6.1)."""
    score = board_ratio * 50.0
    score += 15.0 if theme_top else 0.0
    score += min(int(recognition), 5) / 5.0 * 25.0
    # 梯队完整度代理: 连板 ≥2 具备晋级基因 (board_ratio>0 且位次分已含高度)
    score += 10.0 if board_ratio > 0 else 0.0
    return round(_clamp(score), 2)


def _first_seal_score(first_seal: str) -> float | None:
    """首封时间 → 0-1 (越早越强, §3.3 封板五因子); 缺失 None (评分侧中性)."""
    if not first_seal:
        return None
    value = first_seal.strip()
    if len(value) == 6 and value.isdigit():
        value = f"{value[:2]}:{value[2:4]}:{value[4:]}"
    try:
        hh, mm = (value.split(":")[:2] + ["0"])[:2]
        if not (0 <= int(hh) <= 23 and 0 <= int(mm) <= 59):
            return None
        minutes = int(hh) * 60 + int(mm)
    except ValueError:
        return None
    # 09:30 开盘封板 → 1.0, 14:30 后 → ≤0.09, 15:00 → 0 (尾盘偷袭板拉黑方向)
    return _clamp((900.0 - minutes) / 330.0, 0.0, 1.0)


def score_capital(
    *,
    seal_ratio: float | None,
    turnover: float | None,
    break_times: int | None,
    first_seal: str,
    volume_shrink: bool,
    lhb_inst_net: dict[str, Any] | None,
    board_count: int,
) -> float:
    """量价资金维 (20): 封板五因子 + 量能结构 + 席位 (§6.1).

    封单占比 (>3% 强封, 自媒体量表, 方向有华安佐证) / 换手黄金区 5%~15%
    / 开板回封 (秒开速封=洗盘; ≥3 次烂板减分) / 缩量加速 (高位尾声减分) /
    龙虎榜机构净买 (开源席位实证硬因子).
    """
    score = 40.0
    if seal_ratio is not None:
        score += min(seal_ratio / 0.03, 1.0) * 25.0
    else:
        score += 8.0  # 数据缺席中性偏低 (不编造)
    if turnover is not None:
        if 5.0 <= float(turnover) <= 15.0:
            score += 15.0
        elif 3.0 <= float(turnover) < 5.0 or 15.0 < float(turnover) <= 20.0:
            score += 9.0
        elif float(turnover) > 20.0:
            score += 2.0  # 分歧过大
        else:
            score += 3.0  # 一字无交易价值
    if break_times is None:
        # 审计 F-21 (2026-09-15): 缺席 ≠ 最强档 —— 旧实现 ``int(break_times or 0)``
        # 把 None(断板日无封板过程/数据缺失) 与「0 次开板」同判 +10, 与同函数
        # seal_ratio 缺席「中性偏低不编造」纪律自相矛盾; 改按 ≤2 次档 (+6) 计,
        # 不编造最优也不当烂板。
        score += 6.0
    else:
        bt = int(break_times)
        if bt == 0:
            score += 10.0
        elif bt <= 2:
            score += 6.0  # 秒开速封=洗盘方向
        else:
            score += 0.0  # 烂板
    fs = _first_seal_score(first_seal)
    if fs is not None:
        score += fs * 15.0
    if volume_shrink and board_count >= 3:
        score -= 12.0  # 缩量加速 = 一致尾声 (§4 量价层)
    if lhb_inst_net:
        inst = lhb_inst_net.get("机构买入净额")
        if isinstance(inst, (int, float)) and float(inst) > 0:
            score += 10.0
    return round(_clamp(score), 2)


def score_position(
    *,
    pos_low_pct: float | None,
    dist_high_pct: float | None,
    cap_ok: bool,
    overdraft: bool,
) -> float:
    """位置安全维 (10): 启动位置 + 距高点 + 容量 + 换手透支 (§6.1, 位置层)."""
    score = 40.0
    if pos_low_pct is not None:
        if pos_low_pct <= 25.0:
            score += 30.0  # 低位首板
        elif pos_low_pct <= 60.0:
            score += 20.0  # 平台突破
        else:
            score += 8.0  # 高位加速 (MAX 效应扣分方向)
    if dist_high_pct is not None:
        if dist_high_pct <= -15.0:
            score += 15.0
        elif dist_high_pct < 0.0:
            score += 10.0
        else:
            score += 5.0
    if cap_ok:
        score += 15.0
    if overdraft:
        score -= 10.0
    return round(_clamp(score), 2)


def five_dim_score(
    cfg: Any,
    dims: dict[str, float | None],
    play_type: str,
) -> tuple[dict[str, float | None], float | None, list[str]]:
    """五维加权总分 (权重 25/25/20/20/10, config 承载, 标定域).

    缺失维 → 该维剔除、总分按剩余权重归一 (诚实降级); 全缺 → (dims, None,
    missing)。分型器不叠加权重调整 (§6.2 实施注记)。

    量纲注 (架构收敛 C-10, 2026-09-13): 子维由 ``_clamp(hi=100.0)`` 归一到
    0-100, 总分同量纲 0-100 —— 与 ms 同档 (但 ms 是子维 0-1 乘 100 的另一机制),
    与 lt/mt 的 0-1 不同; **跨泳道数值不可直接比较** (口径表口径 1)。
    """
    weights = {
        "emotion": float(cfg.st_w_emotion),
        "theme": float(cfg.st_w_theme),
        "leader": float(cfg.st_w_leader),
        "capital": float(cfg.st_w_capital),
        "position": float(cfg.st_w_position),
    }
    missing = [k for k, v in dims.items() if v is None]
    present = {k: float(v) for k, v in dims.items() if v is not None}
    if not present:
        return dims, None, missing
    w_sum = sum(weights[k] for k in present)
    if w_sum <= 0:
        return dims, None, missing
    total = round(sum(weights[k] * v for k, v in present.items()) / w_sum, 2)
    return dims, total, missing


def score_theme_item(item: dict[str, Any]) -> float | None:
    """``theme_factors`` 单码输出 → 题材维分; 无可用强度截面 → None.

    ``intensity_status`` 为 ``blocked`` (补算/重建截面, 值已在因子侧剔除) 或 ``missing``
    (有题材映射但无可用截面; ST-05, 2026-11-24 用户裁决) 时返回 None, 由
    ``five_dim_score`` 按缺失维剔除并归一 —— **不得**落 ``score_theme(None)`` 的「无主线」
    30 分基线: 那是对已判定无映射 (``unmapped``) 的结论, 不是对「无可用数据」的。
    """
    if item.get("intensity_status") in ("blocked", "missing"):
        return None
    return score_theme(
        intensity=item.get("intensity"),
        grade=str(item.get("grade") or ""),
        cluster_n=int(item.get("cluster_n") or 0),
        catalyst=item.get("catalyst"),
    )


def classify_play_type(
    *,
    board_count: int,
    prev_limit_up: bool,
    max_board: int,
    theme_top: bool,
    low_pull: bool,
) -> str:
    """五型打法分型器 (§6.2, 机械判定优先; 无法判定 → "" DSH 辅助留痕 P4).

    判定序: 低吸 (断板回调) → 骑乘 (≥3 板且全场/题材总龙) → 接力 (晋级) →
    首板。启动族需题材强度跃升数据 (P3 接线), P2 机械不可判不产。
    """
    if low_pull:
        return PLAY_LOW_PULL
    if board_count >= 3 and (board_count == max_board or theme_top):
        return PLAY_RIDE
    if board_count >= 2 and prev_limit_up:
        return PLAY_PROMOTE
    if board_count == 1 and not prev_limit_up:
        return PLAY_FIRST_BOARD
    return ""


def three_targets(play_type: str) -> dict[str, float | None]:
    """三段空间标注 (§6.3): T1/T2/T3 P2 影子期数据未标定 → 诚实全 None.

    T2 中性论证 (≥10% watch / ≥15% core 门槛) 与 T3 骑乘段 (≥100%) 属
    P4/P5 深度研究层 (DSH 人工录入留痕), P2 只落字段机制。
    """
    return {"t1": None, "t2": None, "t3": None}


__all__ = [
    "PLAY_FIRST_BOARD",
    "PLAY_LOW_PULL",
    "PLAY_PROMOTE",
    "PLAY_RIDE",
    "PLAY_START",
    "PLAY_TYPES",
    "classify_play_type",
    "five_dim_score",
    "score_capital",
    "score_emotion",
    "score_leader",
    "score_position",
    "score_theme",
    "score_theme_item",
    "three_targets",
]
