"""bc 泳道参数加载器 (SPEC 20260912 §5.5/§6.9)。

**唯一参数权威 = ``configs/bc_params.toml``**（SPEC §6.9 初始参数总表）；模块内
禁硬编码阈值，任何批/纯函数所需数值一律经 ``load_bc_params`` 取。

加载即校验（fail-closed）：缺段/缺键/非有限/越界 → ``BcParamsError`` 抛出，
**不静默取默认值** —— 参数表是承重面，「初值」静默漂移会让标定与棘轮收紧
失去可追溯性（父 SPEC §11）。参数标定后只允许收紧，收紧单独成 PR。
"""

from __future__ import annotations

import math
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

# <my_trader>/configs/bc_params.toml（与 gov_watch_sites.toml 同款路径惯例）
DEFAULT_PARAMS_PATH = Path(__file__).resolve().parents[3] / "configs" / "bc_params.toml"

#: 辨识度六因子键序（§6.1；与 SPEC 表格顺序一致，权重和须为 1.00）
RECOG_KEYS = ("height", "amount", "price", "reversal", "seat", "popularity")
#: 环境五档键序（§6.4；TOML 键名）
STAGE_KEYS = ("ice", "ferment", "diverge", "climax", "recede")
#: st 五档**受控枚举中文名** → TOML 键（§6.4 精确映射表的唯一换算点，禁调用方自行 map）
STAGE_NAME_TO_KEY: dict[str, str] = {
    "冰点": "ice",
    "发酵": "ferment",
    "分歧": "diverge",
    "高潮": "climax",
    "退潮": "recede",
}


class BcParamsError(ValueError):
    """参数表缺失/非法（fail-closed，不静默降级）。"""


@dataclass(frozen=True)
class BcParams:
    """bc 泳道参数快照（全部字段来自 ``configs/bc_params.toml``）。"""

    schema_version: int

    # 退出层 (§6.6)
    hard_stop_pct: float
    break_ma_days: int
    pullback_ma_fast: int
    pullback_ma_slow: int

    # 作顶成交额分档 (§6.6)
    top_rolling_days: int
    top_buckets_yi: tuple[float, ...]
    top_bucket_names: tuple[str, ...]
    top_overload_quantile: float

    # 辨识度六因子 (§6.1)
    recog_weights: tuple[float, ...]
    recog_spike_days: int
    recog_spike_max: float
    recog_price_full_yuan: float

    # 副属性六加分 (§6.2)
    bonus_each: float
    bonus_cap: float
    bonus_oversold_lowprice_extra: float
    bonus_oversold_days: int
    bonus_oversold_pct: float
    bonus_new_listing_days: int
    bonus_new_high_days: int
    bonus_jgjj_min_yuan: float
    bonus_sr_window_days: int
    bonus_equity_window_days: int
    bonus_small_cap_yi: float
    seat_roster_window_days: int
    seat_roster_min_hits: int
    seat_roster_exclude: tuple[str, ...]

    # 总分装配 (§6.7)
    score_w1: float
    score_w2: float
    score_w3: float
    core_min: int
    core_max: int
    single_exposure_max: float
    yield_to_st: bool

    # 上游就绪闸 (§7 数据面纪律；2026-09-15 补：涨停池缺失曾静默降级)
    require_upstream: bool
    # 行业覆盖硬线（2026-12-01 补：行业缺失不得静默通过初筛）；〔初值〕待标定
    industry_missing_max_ratio: float
    # 前一日涨停缺行业行按「新股未分类」豁免的上市自然日窗口（N-1；0 = 不豁免）
    new_listing_unclassified_days: int

    # 深度研究观察池 bc.watch (SPEC 20261130 §13; 全部〔初值〕待标定)
    watch_max_active: int
    watch_ttl_days: int
    watch_max_per_play_type: int
    watch_min_dim_pass: int
    watch_reentry_cooldown_days: int
    watch_require_critical_dims: bool
    watch_capacity_policy: str
    research_max_candidates: int
    research_timeout_s: float
    research_max_tokens: int
    research_temperature: float
    research_model: str
    second_sign_mode: str
    research_evidence_min_refs: int
    research_report_schema_version: str

    # 环境闸 (§6.4/§6.5)
    env_stage_coeffs: tuple[float, ...]
    env_ice_streak_cap: float
    env_ice_streak_min: int
    env_weekday_delta: float
    env_weekday_plus: tuple[int, ...]
    env_weekday_minus: tuple[int, ...]
    env_fusing_window: int
    env_fusing_up_ratio_min: float
    env_fusing_recover_days: int
    env_fusing_recover_ratio: float
    env_bottom_ma_days: int
    env_bottom_shrink_ratio: float
    env_bottom_no_new_low_days: int
    env_bottom_shadow_ratio: float

    # 形态层 (§6.3)
    pat_shadow_ratio_min: float
    pat_shrink_ratio: float
    pat_sideways_min: int
    pat_sideways_max: int
    pat_reversal_days: int
    pat_reversal_cap: int
    pat_pullback_boards_10d: int
    pat_pullback_ma_band: float
    pat_n_shape_ma_days: int
    pat_volume_surge_ratio: float
    pat_tail_closed_board: bool
    pat_intraday_available: bool

    # 隔日纪律 / 冷却 / 轨 2 / 人气 / 验证 (§6.6/§9/§6.3/§6.1/§10.1)
    premium_next_day_min: float
    premium_next_day_band: float
    cooldown_consecutive_losses: int
    cooldown_days: int
    track2_position_coeff: float
    track2_confidence: str
    track2_first_day_gain_pct: float
    popularity_top_n: int
    popularity_neutral_value: float
    validate_win_rate_floor: float
    validate_win_rate_relief_pl_ratio: float
    validate_pl_ratio_floor: float
    validate_premium_hit_plus_pp: float
    validate_ice_buy_success_floor: float
    validate_cohort_min_sample: int

    # ---- 便捷读法（口径收敛点，禁调用方自行换算）----

    def stage_coeff(self, stage: str) -> float:
        """st 五档（中文受控枚举）→ 基础 env_coeff（§6.4 精确映射表；未知档 fail-closed 0.0）。"""
        key = STAGE_NAME_TO_KEY.get(str(stage))
        if key is None:
            return 0.0
        return dict(zip(STAGE_KEYS, self.env_stage_coeffs, strict=True))[key]

    def bucket_of(self, mktcap: float) -> str:
        """流通市值（元）→ 分档名；非有限值归 ``unknown``（不静默混入某档）。"""
        if not math.isfinite(mktcap):
            return "unknown"
        for bound_yi, name in zip(self.top_buckets_yi, self.top_bucket_names, strict=False):
            if mktcap < bound_yi * 1e8:
                return name
        return self.top_bucket_names[-1]


def _need(section: dict[str, Any], key: str, where: str) -> Any:
    if key not in section:
        raise BcParamsError(f"bc_params 缺键: [{where}].{key}（禁静默默认值）")
    return section[key]


def _fnum(raw: Any, where: str) -> float:
    try:
        out = float(raw)
    except (TypeError, ValueError) as e:
        raise BcParamsError(f"bc_params 非数值: {where}={raw!r}") from e
    if not math.isfinite(out):
        raise BcParamsError(f"bc_params 非有限数值: {where}={raw!r}")
    return out


def _inum(raw: Any, where: str) -> int:
    val = _fnum(raw, where)
    if val != int(val):
        raise BcParamsError(f"bc_params 非整数: {where}={raw!r}")
    return int(val)


def _floats(raw: Any, where: str) -> tuple[float, ...]:
    if not isinstance(raw, (list, tuple)) or not raw:
        raise BcParamsError(f"bc_params 需非空数组: {where}={raw!r}")
    return tuple(_fnum(v, f"{where}[{i}]") for i, v in enumerate(raw))


def _ints(raw: Any, where: str) -> tuple[int, ...]:
    if not isinstance(raw, (list, tuple)) or not raw:
        raise BcParamsError(f"bc_params 需非空整数数组: {where}={raw!r}")
    return tuple(_inum(v, f"{where}[{i}]") for i, v in enumerate(raw))


def _strs(raw: Any, where: str) -> tuple[str, ...]:
    if not isinstance(raw, (list, tuple)) or not raw:
        raise BcParamsError(f"bc_params 需非空字符串数组: {where}={raw!r}")
    return tuple(str(v) for v in raw)


def parse_bc_params(payload: dict[str, Any]) -> BcParams:
    """TOML 载荷 → ``BcParams``（全字段显式映射 + 越界校验）。"""
    stop, top = payload.get("stop") or {}, payload.get("top_turnover") or {}
    recog, bonus = payload.get("recog") or {}, payload.get("bonus") or {}
    score, env = payload.get("score") or {}, payload.get("env") or {}
    pat, prem = payload.get("pattern") or {}, payload.get("premium") or {}
    cool, track2 = payload.get("cooldown") or {}, payload.get("track2") or {}
    pop, val = payload.get("popularity") or {}, payload.get("validate") or {}
    seat = payload.get("seat") or {}
    scan = payload.get("scan") or {}
    watch, research = payload.get("watch") or {}, payload.get("research") or {}

    weights = tuple(_fnum(_need(recog, k, "recog"), f"recog.{k}") for k in RECOG_KEYS)
    if abs(sum(weights) - 1.0) > 1e-9:
        raise BcParamsError(f"recog 六因子权重之和须为 1.00，当前 {sum(weights):.6f}")
    coeffs = tuple(_fnum(_need(env, k, "env"), f"env.{k}") for k in STAGE_KEYS)
    if any(c < 0.0 for c in coeffs):
        raise BcParamsError("env 档位系数不得为负（§6.4）")
    buckets = _floats(_need(top, "buckets_yi", "top_turnover"), "top_turnover.buckets_yi")
    names = _strs(_need(top, "bucket_names", "top_turnover"), "top_turnover.bucket_names")
    if len(names) != len(buckets) + 1:
        raise BcParamsError("top_turnover.bucket_names 须比 buckets_yi 多一项（含最高档）")

    params = BcParams(
        schema_version=_inum(_need(payload, "schema_version", "root"), "schema_version"),
        hard_stop_pct=_fnum(_need(stop, "hard_stop_pct", "stop"), "stop.hard_stop_pct"),
        break_ma_days=_inum(_need(stop, "break_ma_days", "stop"), "stop.break_ma_days"),
        pullback_ma_fast=_inum(_need(stop, "pullback_ma_fast", "stop"), "stop.pullback_ma_fast"),
        pullback_ma_slow=_inum(_need(stop, "pullback_ma_slow", "stop"), "stop.pullback_ma_slow"),
        top_rolling_days=_inum(
            _need(top, "rolling_days", "top_turnover"), "top_turnover.rolling_days"
        ),
        top_buckets_yi=buckets,
        top_bucket_names=names,
        top_overload_quantile=_fnum(
            _need(top, "overload_quantile", "top_turnover"), "top.overload_quantile"
        ),
        recog_weights=weights,
        recog_spike_days=_inum(_need(recog, "spike_days", "recog"), "recog.spike_days"),
        recog_spike_max=_fnum(_need(recog, "spike_max", "recog"), "recog.spike_max"),
        recog_price_full_yuan=_fnum(
            _need(recog, "price_full_score_yuan", "recog"), "recog.price_full_score_yuan"
        ),
        bonus_each=_fnum(_need(bonus, "each", "bonus"), "bonus.each"),
        bonus_cap=_fnum(_need(bonus, "cap", "bonus"), "bonus.cap"),
        bonus_oversold_lowprice_extra=_fnum(
            _need(bonus, "oversold_lowprice_extra", "bonus"), "bonus.oversold_lowprice_extra"
        ),
        bonus_oversold_days=_inum(_need(bonus, "oversold_days", "bonus"), "bonus.oversold_days"),
        bonus_oversold_pct=_fnum(_need(bonus, "oversold_pct", "bonus"), "bonus.oversold_pct"),
        bonus_new_listing_days=_inum(
            _need(bonus, "new_listing_days", "bonus"), "bonus.new_listing_days"
        ),
        bonus_new_high_days=_inum(_need(bonus, "new_high_days", "bonus"), "bonus.new_high_days"),
        bonus_jgjj_min_yuan=_fnum(_need(bonus, "jgjj_min_yuan", "bonus"), "bonus.jgjj_min_yuan"),
        bonus_sr_window_days=_inum(_need(bonus, "sr_window_days", "bonus"), "bonus.sr_window_days"),
        bonus_equity_window_days=_inum(
            _need(bonus, "equity_window_days", "bonus"), "bonus.equity_window_days"
        ),
        bonus_small_cap_yi=_fnum(_need(bonus, "small_cap_yi", "bonus"), "bonus.small_cap_yi"),
        seat_roster_window_days=_inum(
            _need(seat, "roster_window_days", "seat"), "seat.roster_window_days"
        ),
        seat_roster_min_hits=_inum(_need(seat, "roster_min_hits", "seat"), "seat.roster_min_hits"),
        seat_roster_exclude=_strs(_need(seat, "roster_exclude", "seat"), "seat.roster_exclude"),
        score_w1=_fnum(_need(score, "w1", "score"), "score.w1"),
        score_w2=_fnum(_need(score, "w2", "score"), "score.w2"),
        score_w3=_fnum(_need(score, "w3", "score"), "score.w3"),
        core_min=_inum(_need(score, "core_min", "score"), "score.core_min"),
        core_max=_inum(_need(score, "core_max", "score"), "score.core_max"),
        single_exposure_max=_fnum(
            _need(score, "single_exposure_max", "score"), "score.single_exposure_max"
        ),
        yield_to_st=bool(_need(score, "yield_to_st", "score")),
        require_upstream=bool(_need(scan, "require_upstream", "scan")),
        industry_missing_max_ratio=_fnum(
            _need(scan, "industry_missing_max_ratio", "scan"), "scan.industry_missing_max_ratio"
        ),
        new_listing_unclassified_days=_inum(
            _need(scan, "new_listing_unclassified_days", "scan"),
            "scan.new_listing_unclassified_days",
        ),
        watch_max_active=_inum(_need(watch, "max_active", "watch"), "watch.max_active"),
        watch_ttl_days=_inum(_need(watch, "ttl_days", "watch"), "watch.ttl_days"),
        watch_max_per_play_type=_inum(
            _need(watch, "max_per_play_type", "watch"), "watch.max_per_play_type"
        ),
        watch_min_dim_pass=_inum(_need(watch, "min_dim_pass", "watch"), "watch.min_dim_pass"),
        watch_reentry_cooldown_days=_inum(
            _need(watch, "reentry_cooldown_days", "watch"), "watch.reentry_cooldown_days"
        ),
        watch_require_critical_dims=bool(_need(watch, "require_critical_dims", "watch")),
        watch_capacity_policy=str(_need(watch, "capacity_policy", "watch")),
        research_max_candidates=_inum(
            _need(research, "max_candidates", "research"), "research.max_candidates"
        ),
        research_timeout_s=_fnum(_need(research, "timeout_s", "research"), "research.timeout_s"),
        research_max_tokens=_inum(_need(research, "max_tokens", "research"), "research.max_tokens"),
        research_temperature=_fnum(
            _need(research, "temperature", "research"), "research.temperature"
        ),
        research_model=str(_need(research, "model", "research")),
        second_sign_mode=str(_need(research, "second_sign_mode", "research")),
        research_evidence_min_refs=_inum(
            _need(research, "evidence_min_refs", "research"), "research.evidence_min_refs"
        ),
        research_report_schema_version=str(_need(research, "report_schema_version", "research")),
        env_stage_coeffs=coeffs,
        env_ice_streak_cap=_fnum(_need(env, "ice_streak_cap", "env"), "env.ice_streak_cap"),
        env_ice_streak_min=_inum(_need(env, "ice_streak_min", "env"), "env.ice_streak_min"),
        env_weekday_delta=_fnum(_need(env, "weekday_delta", "env"), "env.weekday_delta"),
        env_weekday_plus=_ints(_need(env, "weekday_plus", "env"), "env.weekday_plus"),
        env_weekday_minus=_ints(_need(env, "weekday_minus", "env"), "env.weekday_minus"),
        env_fusing_window=_inum(_need(env, "fusing_window", "env"), "env.fusing_window"),
        env_fusing_up_ratio_min=_fnum(
            _need(env, "fusing_up_ratio_min", "env"), "env.fusing_up_ratio_min"
        ),
        env_fusing_recover_days=_inum(
            _need(env, "fusing_recover_days", "env"), "env.fusing_recover_days"
        ),
        env_fusing_recover_ratio=_fnum(
            _need(env, "fusing_recover_ratio", "env"), "env.fusing_recover_ratio"
        ),
        env_bottom_ma_days=_inum(_need(env, "bottom_ma_days", "env"), "env.bottom_ma_days"),
        env_bottom_shrink_ratio=_fnum(
            _need(env, "bottom_shrink_ratio", "env"), "env.bottom_shrink_ratio"
        ),
        env_bottom_no_new_low_days=_inum(
            _need(env, "bottom_no_new_low_days", "env"), "env.bottom_no_new_low_days"
        ),
        env_bottom_shadow_ratio=_fnum(
            _need(env, "bottom_shadow_ratio", "env"), "env.bottom_shadow_ratio"
        ),
        pat_shadow_ratio_min=_fnum(
            _need(pat, "shadow_ratio_min", "pattern"), "pattern.shadow_ratio_min"
        ),
        pat_shrink_ratio=_fnum(_need(pat, "shrink_ratio", "pattern"), "pattern.shrink_ratio"),
        pat_sideways_min=_inum(_need(pat, "sideways_min", "pattern"), "pattern.sideways_min"),
        pat_sideways_max=_inum(_need(pat, "sideways_max", "pattern"), "pattern.sideways_max"),
        pat_reversal_days=_inum(_need(pat, "reversal_days", "pattern"), "pattern.reversal_days"),
        pat_reversal_cap=_inum(_need(pat, "reversal_cap", "pattern"), "pattern.reversal_cap"),
        pat_pullback_boards_10d=_inum(
            _need(pat, "pullback_boards_10d", "pattern"), "pattern.pullback_boards_10d"
        ),
        pat_pullback_ma_band=_fnum(
            _need(pat, "pullback_ma_band", "pattern"), "pattern.pullback_ma_band"
        ),
        pat_n_shape_ma_days=_inum(
            _need(pat, "n_shape_ma_days", "pattern"), "pattern.n_shape_ma_days"
        ),
        pat_volume_surge_ratio=_fnum(
            _need(pat, "volume_surge_ratio", "pattern"), "pattern.volume_surge_ratio"
        ),
        pat_tail_closed_board=bool(_need(pat, "tail_closed_board", "pattern")),
        pat_intraday_available=bool(_need(pat, "intraday_available", "pattern")),
        premium_next_day_min=_fnum(_need(prem, "next_day_min", "premium"), "premium.next_day_min"),
        premium_next_day_band=_fnum(
            _need(prem, "next_day_band", "premium"), "premium.next_day_band"
        ),
        cooldown_consecutive_losses=_inum(
            _need(cool, "consecutive_losses", "cooldown"), "cooldown.consecutive_losses"
        ),
        cooldown_days=_inum(_need(cool, "cooldown_days", "cooldown"), "cooldown.cooldown_days"),
        track2_position_coeff=_fnum(
            _need(track2, "position_coeff", "track2"), "track2.position_coeff"
        ),
        track2_confidence=str(_need(track2, "confidence", "track2")),
        track2_first_day_gain_pct=_fnum(
            _need(track2, "first_day_gain_pct", "track2"), "track2.first_day_gain_pct"
        ),
        popularity_top_n=_inum(_need(pop, "top_n", "popularity"), "popularity.top_n"),
        popularity_neutral_value=_fnum(
            _need(pop, "neutral_value", "popularity"), "popularity.neutral_value"
        ),
        validate_win_rate_floor=_fnum(
            _need(val, "win_rate_floor", "validate"), "validate.win_rate_floor"
        ),
        validate_win_rate_relief_pl_ratio=_fnum(
            _need(val, "win_rate_relief_pl_ratio", "validate"),
            "validate.win_rate_relief_pl_ratio",
        ),
        validate_pl_ratio_floor=_fnum(
            _need(val, "pl_ratio_floor", "validate"), "validate.pl_ratio_floor"
        ),
        validate_premium_hit_plus_pp=_fnum(
            _need(val, "premium_hit_plus_pp", "validate"), "validate.premium_hit_plus_pp"
        ),
        validate_ice_buy_success_floor=_fnum(
            _need(val, "ice_buy_success_floor", "validate"), "validate.ice_buy_success_floor"
        ),
        validate_cohort_min_sample=_inum(
            _need(val, "cohort_min_sample", "validate"), "validate.cohort_min_sample"
        ),
    )
    _check_ranges(params)
    return params


def _check_ranges(p: BcParams) -> None:
    """跨字段一致性校验（越界即抛，防参数表被改坏后静默跑偏）。"""
    if not (0.0 < p.top_overload_quantile < 1.0):
        raise BcParamsError(f"top_overload_quantile 须在 (0,1)：{p.top_overload_quantile}")
    if not (0.0 < p.industry_missing_max_ratio <= 1.0):
        raise BcParamsError(
            "industry_missing_max_ratio 须在 (0,1]："
            f"{p.industry_missing_max_ratio}（1.0 = 永不因行业缺失降级）"
        )
    if p.new_listing_unclassified_days < 0:
        raise BcParamsError(
            f"new_listing_unclassified_days 须 >= 0：{p.new_listing_unclassified_days}"
        )
    if not (0.0 < p.validate_win_rate_floor <= 1.0):
        raise BcParamsError(f"validate_win_rate_floor 须在 (0,1]：{p.validate_win_rate_floor}")
    if p.validate_win_rate_relief_pl_ratio <= p.validate_pl_ratio_floor:
        raise BcParamsError(
            "validate_win_rate_relief_pl_ratio 必须 > pl_ratio_floor（胜率退路须比主指标更严，"
            f"否则退路恒成立、胜率合格线形同虚设）：{p.validate_win_rate_relief_pl_ratio} "
            f"<= {p.validate_pl_ratio_floor}"
        )
    if p.core_min < 1 or p.core_max < p.core_min:
        raise BcParamsError(f"core 规模非法：min={p.core_min} max={p.core_max}")
    if p.hard_stop_pct >= 0.0:
        raise BcParamsError(f"hard_stop_pct 必须为负（全典 §10.2 硬止损）：{p.hard_stop_pct}")
    buckets = list(p.top_buckets_yi)
    if any(buckets[i] >= buckets[i + 1] for i in range(len(buckets) - 1)):
        raise BcParamsError(f"top_buckets_yi 必须严格升序（分档线性扫描）：{buckets}")
    if any(c > 0.0 for c in p.env_stage_coeffs) is False:
        raise BcParamsError("env_stage_coeffs 不得全为 0（环境闸恒关 = 天天零产出）")
    if p.validate_cohort_min_sample < 1:
        raise BcParamsError(
            f"validate_cohort_min_sample 必须 ≥1（F7 小样本闸）：{p.validate_cohort_min_sample}"
        )
    if not (0.0 <= p.premium_next_day_band <= 1.0):
        raise BcParamsError(
            f"premium_next_day_band 须在 [0,1]（0 = 纯平开线）：{p.premium_next_day_band}"
        )
    if p.score_w1 + p.score_w2 + p.score_w3 <= 0:
        raise BcParamsError("score 三项权重之和须为正")
    if p.bonus_sr_window_days < 3:
        # IA-6b (2026-09-15 增量审计): 送转窗口下界在 disclosure.in_sr_window
        # 硬编码为 3 —— 参数 <3 时窗口 [3, max] 恒空, 送转腿静默恒 False
        # (stage_coeff 静默 0 同型的参数消费边界)。
        raise BcParamsError(
            f"bonus_sr_window_days 必须 ≥3（送转窗口下界, 否则窗口恒空）：{p.bonus_sr_window_days}"
        )
    if p.pat_sideways_max < p.pat_sideways_min:
        raise BcParamsError("pattern 横盘窗口上下限倒挂")
    if not (0.0 <= p.popularity_neutral_value <= 1.0):
        raise BcParamsError("popularity_neutral_value 须在 [0,1]")
    if p.seat_roster_window_days < 1 or p.seat_roster_min_hits < 1:
        raise BcParamsError("seat.roster_window_days / roster_min_hits 必须 ≥ 1")
    if p.env_bottom_ma_days < 2 or p.recog_spike_days < 2:
        raise BcParamsError("均线/回看窗口至少 2 日")
    if p.watch_max_active < 1 or p.watch_ttl_days < 1:
        raise BcParamsError("watch.max_active / ttl_days 必须 ≥ 1")
    if p.watch_max_per_play_type < 1:
        raise BcParamsError("watch.max_per_play_type 必须 ≥ 1")
    if not 1 <= p.watch_min_dim_pass <= 6:
        raise BcParamsError("watch.min_dim_pass 须在 [1,6]")
    if p.watch_reentry_cooldown_days < 0:
        raise BcParamsError("watch.reentry_cooldown_days 不得为负")
    if p.watch_capacity_policy not in {"priority"}:
        raise BcParamsError(
            f"watch.capacity_policy 非法（当前仅 priority）：{p.watch_capacity_policy}"
        )
    if not 1 <= p.research_max_candidates <= 16:
        raise BcParamsError("research.max_candidates 须在 [1,16]")
    if p.research_timeout_s <= 0 or p.research_max_tokens <= 0:
        raise BcParamsError("research.timeout_s / max_tokens 必须 > 0")
    if not 0.0 <= p.research_temperature <= 1.0:
        raise BcParamsError("research.temperature 须在 [0,1]")
    if p.research_evidence_min_refs < 1:
        raise BcParamsError("research.evidence_min_refs 必须 ≥ 1")
    if p.second_sign_mode not in {"human", "human_then_model"}:
        raise BcParamsError(f"research.second_sign_mode 非法：{p.second_sign_mode}")
    if p.research_model != "deepseek-flash":
        raise BcParamsError(
            f"research.model 仅允许官方 deepseek-flash（2026-11-10 R2 裁决）：{p.research_model}"
        )
    if not p.research_report_schema_version:
        raise BcParamsError("research.report_schema_version 不得为空")
    unknown = {f.name for f in fields(p)} - set(p.__dataclass_fields__)
    if unknown:  # pragma: no cover - 防御性（dataclass 自洽时不可达）
        raise BcParamsError(f"BcParams 字段异常: {sorted(unknown)}")


def load_bc_params(path: Path | str | None = None) -> BcParams:
    """读 TOML → ``BcParams``；文件缺失/不可解析 → ``BcParamsError``（不静默）。"""
    target = Path(path) if path is not None else DEFAULT_PARAMS_PATH
    if not target.is_file():
        raise BcParamsError(f"bc_params 不存在: {target}（SPEC §5.5 唯一参数权威）")
    try:
        with target.open("rb") as fh:
            payload = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as e:
        raise BcParamsError(f"bc_params 读取/解析失败: {target}: {e!r}") from e
    if not isinstance(payload, dict):
        raise BcParamsError(f"bc_params 顶层须为表: {target}")
    return parse_bc_params(payload)


__all__ = [
    "DEFAULT_PARAMS_PATH",
    "RECOG_KEYS",
    "STAGE_KEYS",
    "BcParams",
    "BcParamsError",
    "load_bc_params",
    "parse_bc_params",
]
