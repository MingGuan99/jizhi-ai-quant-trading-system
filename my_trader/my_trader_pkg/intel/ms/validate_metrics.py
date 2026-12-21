"""ms §10.1/§6.3 验证指标纯函数 (SPEC 20260909, 2026-09-10 补缺).

从 ``ms.validate`` 拆出 (2026-09-10 门禁: 单文件 >1000 行触发 python_large_files
棘轮, 拆分是唯一出路; 函数体与语义原样搬迁, 无行为变更)。本模块只放**纯函数**
(输入显式注入, 无 IO), 装配 (store/行情取数/报告落盘) 留在 ``ms.validate``:

- 期望超额 / 右尾厚度 / 盈亏比兑现 / 软因子 IC(BH-FDR) / 晋级命中 / 三快闸质量
  (§10.1); 情绪闸规避 A 杀 / 路径分型错配代价 / 回撤治理 (§10.1 核心);
- 连板赔率 λ·H_path 敏感性 (§6.3 常设报告)。

纪律: 样本门槛不满足一律 ``insufficient_sample`` (不出结论); 比率型指标分母只含
成熟样本且单列未成熟计数; 缺失输入不得按兜底值编造读数。
"""

from __future__ import annotations

import datetime as _dt
import json
import random
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Sequence

from my_trader_pkg.common.num_utils import to_finite_float as _number
from my_trader_pkg.common.stats import quantile_linear_interp, spearman
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.ms.pools import _env_file_path
from my_trader_pkg.intel.ms.sentiment_gate import ENV_ORDER, ENV_RECEDE
from my_trader_pkg.intel.mt.validate import mean

# 均线单一权威转发: 线闸 ``exits._ma`` (简单算术均值, 与 ms.factors.ma_bull_4 同口径);
# 「break_ma 后收回」判定必须与线闸触发用同一个均线实现 —— 重写第三份 = 同语义双实现
# (authority_sources 禁则), 故此处只转发不重写。
from my_trader_pkg.intel.ms.exits import (
    _DEF_MA_LONG,
    _DEF_MA_SHORT,
    EXIT_BREAK_MA10,
    EXIT_BREAK_MA20,
    _ma,
)

logger = __import__("logging").getLogger("intel.ms.validate_metrics")


_MIN_EVENTS = 30  # §10.1「每层 ≥30 事件」样本门槛 (期望超额/右尾厚度两侧同用)
_ENV_STAGE_MIN_DAYS = 20
_MISMATCH_MIN_SAMPLES = 100
_BOARD_BUT_TREND_FWD20 = 0.15
_DRAWDOWN_MIN_DAYS = 20
_A_KILL_THRESHOLD = -0.20
_BASELINE_MAX_PER_DAY = 120
# 信号命中率口径 (A4-01): 只用 fwd20; 回看窗口与取数缓存上界随产物落 since。
SIGNAL_HORIZON_DAYS = 20
SIGNAL_LOOKBACK_DAYS = 400
RETURNS_CACHE_SIZE = 20000
_RECOVER_WINDOW_DAYS = 10  # §10.1 三快闸质量「break_ma 后 10 日收回比例」的 10 交易日
_RE_LIMIT_WINDOW_DAYS = 5

# 线闸 exit_reason → 对应均线窗口 (§8.3「破 10 日线减半 / 破 20 日线清仓」);
# 窗口数取自线闸自身默认值 exits._DEF_MA_SHORT/_DEF_MA_LONG (同一常量, 不抄数字)
_BREAK_MA_MA_N: dict[str, int] = {
    EXIT_BREAK_MA10: _DEF_MA_SHORT,
    EXIT_BREAK_MA20: _DEF_MA_LONG,
}


def sampled_baseline_fwd20(
    pool: Sequence[str],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
    day: _dt.date,
    *,
    seed: int,
) -> float | None:
    """同日可投域 fwd20 等权基线 (抽样上界 ``_BASELINE_MAX_PER_DAY``)."""
    if not pool:
        return None
    picks = random.Random(seed + day.toordinal()).sample(
        pool, min(len(pool), _BASELINE_MAX_PER_DAY)
    )
    baseline = [_number(returns_fn(code, day).get("fwd20")) for code in picks]
    valid = [b for b in baseline if b is not None]
    return sum(valid) / len(valid) if valid and len(valid) == len(baseline) else None


def break_ma_recovery(
    closes: Sequence[float],
    *,
    exit_idx: int,
    ma_n: int,
    window: int = _RECOVER_WINDOW_DAYS,
) -> bool | None:
    """线闸误杀读数 (§10.1「break_ma 后 10 日收回比例」的逐事件原语).

    「收回」口径 = SPEC §8.3 线闸判定的同一语义 (「破 20 日线次日**不收回**」=
    收盘仍在均线之下): 退出后 ``window`` 个交易日内任一日收盘 ``>= ma_n`` 日线
    即收回 —— 恰为线闸触发条件 ``close < ma`` 的否定, 不引入新阈值; 均线复用
    线闸同一实现 (``exits._ma``, 模块顶层转发), 不重写第三份.

    ``closes`` = 该码升序 1d 收盘序列 (含退出日 bar 与退出后 bar), ``exit_idx``
    = 退出日 bar 的下标。**未成熟/缺数据一律 None** (窗口不足 ``window`` 个 bar,
    或均线历史/收盘缺值): None 不进误杀率分母、不按「未收回」编造 —— 分母只含
    窗口已满且均线可算的样本 (与 promotion_hit_rate 成熟分母同纪律)。
    """
    if exit_idx < 0 or ma_n <= 0:
        return None
    if exit_idx + window >= len(closes):
        return None
    for j in range(exit_idx + 1, exit_idx + 1 + window):
        close = _number(closes[j])
        ma_value = _ma(closes[: j + 1], ma_n)
        if close is None or ma_value is None:
            return None
        if close >= ma_value:
            return True
    return False


def _quantile(values: list[float], q: float) -> float | None:
    """分位数 (线性插值, 空集 → None).

    算法体已收敛 ``common/stats.quantile_linear_interp`` (RD-607 对拍裁决:
    与 pe_target 的最近秩口径分叉且消费方语义确需两种, 改名区分不合并);
    本函数仅保留 round(…, 6) 展示精度契约 (§10.1 报告读数口径).
    """
    v = quantile_linear_interp(values, q)
    return round(v, 6) if v is not None else None


def _spearman(xs: list[float], ys: list[float]) -> float | None:
    """Spearman 秩相关 (成对去缺失; 样本 <4 或秩差恒零 → None).

    算法体已收敛 ``common/stats.spearman`` (RD-607); 本函数是 ms 侧薄
    adapter, 保留 §10.1 的两个边界契约: 成对去缺失 (None 对剔除) 与
    样本 <4 → None (min_pairs=4, 比 st 泳道 IC 的 ≥3 更严).
    """
    pairs = [(x, y) for x, y in zip(xs, ys, strict=False) if x is not None and y is not None]
    if len(pairs) < 4:
        return None
    return spearman([p[0] for p in pairs], [p[1] for p in pairs], min_pairs=4)


def _bh_fdr(pvalues: list[float], q: float = 0.1) -> list[bool]:
    """Benjamini-Hochberg 多重比较校正 (SPEC §10.1 软因子 IC q=0.1).

    返回与输入等长的布尔列表 (True = 校正后仍显著). 空输入 → [].
    """
    n = len(pvalues)
    if n == 0:
        return []
    order = sorted(range(n), key=lambda i: pvalues[i])
    thresholds = [q * (rank + 1) / n for rank in range(n)]
    largest = -1
    for rank, i in enumerate(order):
        if pvalues[i] <= thresholds[rank]:
            largest = rank
    reject: set[int] = set()
    for rank in range(largest + 1):
        reject.add(order[rank])
    return [i in reject for i in range(n)]


def _ic_test(ic: float | None, n: int) -> float | None:
    """Spearman 秩相关显著性 (§10.1): t = r·sqrt((n−2)/(1−r²)), 双侧 p.
    n<4 → None; |r|=1 → p=0 (完全单调)."""
    if ic is None or n < 4:
        return None
    if abs(ic) >= 1.0:
        return 0.0
    t = ic * ((n - 2) / (1 - ic * ic)) ** 0.5
    from math import erf

    p = 2.0 * (1.0 - 0.5 * (1.0 + erf(abs(t) / 2.0**0.5)))
    return round(p, 6)


def expected_excess_vs_baseline(
    admitted_returns: list[float],
    baseline_returns: list[float],
    *,
    min_samples: int = _MIN_EVENTS,
) -> dict[str, Any]:
    """期望超额收益 (§10.1 核心): admitted 平均 − 可投域等权基线平均.

    §10.1 样本门槛「每层 ≥30 事件」对 admitted 与基线同等适用 —— 基线样本过少
    时「超额」只是噪声 (2026-09-10 盲审 L1: 原实现 n=1 即出结论)."""
    if len(admitted_returns) < min_samples or len(baseline_returns) < min_samples:
        return {
            "conclusion": "insufficient_sample",
            "n_admitted": len(admitted_returns),
            "n_baseline": len(baseline_returns),
            "min_samples": min_samples,
        }
    a = sum(admitted_returns) / len(admitted_returns)
    b = sum(baseline_returns) / len(baseline_returns)
    return {
        "conclusion": "ok",
        "admitted_mean": round(a, 6),
        "baseline_mean": round(b, 6),
        "excess": round(a - b, 6),
        # 机械达标读数与样本足否分列 (2026-09-11 审计 D4): SPEC「正值且显著」的
        # 正值半边机械可判; 「样本足」不再隐含「达标」.
        "excess_positive": (a - b) > 0,
        "n_admitted": len(admitted_returns),
        "n_baseline": len(baseline_returns),
    }


def right_tail_vs_baseline(
    admitted_returns: list[float],
    baseline_returns: list[float],
    *,
    min_samples: int = _MIN_EVENTS,
) -> dict[str, Any]:
    """右尾厚度 (§10.1 核心): admitted fwd60 P90/P95/P99 vs 基线同分位.

    两侧同门槛 (§10.1「每层 ≥30 事件」): 基线分位样本过少时「上沿更厚」不成立."""
    if len(admitted_returns) < min_samples or len(baseline_returns) < min_samples:
        return {
            "conclusion": "insufficient_sample",
            "n": len(admitted_returns),
            "n_baseline": len(baseline_returns),
            "min_samples": min_samples,
        }
    p90 = _quantile(admitted_returns, 0.90)
    p95 = _quantile(admitted_returns, 0.95)
    p99 = _quantile(admitted_returns, 0.99)
    base_p90 = _quantile(baseline_returns, 0.90)
    base_p95 = _quantile(baseline_returns, 0.95)
    base_p99 = _quantile(baseline_returns, 0.99)
    return {
        "conclusion": "ok",
        "p90": p90,
        "p95": p95,
        "p99": p99,
        "baseline_p90": base_p90,
        "baseline_p95": base_p95,
        "baseline_p99": base_p99,
        # 机械达标读数 (2026-09-11 审计 D4): SPEC「上沿显著厚于基线」的机械半边
        # —— P95 高于基线 P95 即视为上沿更厚; 与样本足否分列, 便于人工判读.
        "upper_tail_thicker": bool(p95 is not None and base_p95 is not None and p95 > base_p95),
        "n": len(admitted_returns),
    }


def payoff_realization(
    odds_entries: list[tuple[float, float, float]],
    *,
    n_candidates: int | None = None,
) -> dict[str, Any]:
    """盈亏比/赔率兑现度 (§10.1 核心): 入 core 时测算赔率 vs 实际 max 上行/
    下行分布; 赔率 ≥3 组的实际平均盈利/平均亏损. 输入 [(odds_ratio,
    max60 上行, min60 下行)]; 样本 <50 → insufficient_sample.

    ``n_candidates`` = 装配侧 core 事件去重总数 (含未成熟/缺字段者); 传入时单列
    ``n_immature`` (= 总数 − 成熟条目), 未成熟样本可数可见、不进比率分母
    (2026-09-11 审计 D5).
    """
    immature = max(int(n_candidates) - len(odds_entries), 0) if n_candidates is not None else None
    if len(odds_entries) < 50:
        return {
            "conclusion": "insufficient_sample",
            "n": len(odds_entries),
            "n_candidates": n_candidates,
            "n_immature": immature,
        }
    high = [e for e in odds_entries if e[0] is not None and e[0] >= 3.0]
    real_gain = [e[1] for e in high if e[1] is not None]
    real_loss = [e[2] for e in high if e[2] is not None]
    avg_gain = mean(real_gain)
    avg_loss = mean(real_loss)
    realized = (
        round(avg_gain / abs(avg_loss), 4)
        if avg_gain is not None and avg_loss is not None and avg_loss < 0
        else None
    )
    return {
        "conclusion": "ok" if len(high) >= 50 else "insufficient_sample",
        "n": len(odds_entries),
        "n_candidates": n_candidates,
        "n_immature": immature,
        "odds_ge3_n": len(high),
        "real_avg_gain": avg_gain,
        "real_avg_loss": avg_loss,
        "realized_ratio": realized,
        # 机械达标读数与样本足否分列 (§10.1 盈亏比兑现度; 2026-09-11 审计 D4):
        # 「样本足」不等于「兑现达标」—— 实际盈亏比 ≥ 入池测算赔率 3:1 才算兑现。
        "realized_ge_odds_min": (realized is not None and realized >= 3.0),
    }


def soft_factor_ic(
    factors: dict[str, list[tuple[float | None, float]]],
    *,
    min_samples: int = 500,
    fdr_q: float = 0.1,
) -> dict[str, Any]:
    """软因子 IC (§10.1): 各因子 (封单/换手/首封/共振等) vs 前向收益 Spearman,
    批量检验 BH-FDR (q=0.1). ``factors`` = {因子名: [(factor_value, fwd_ret)...]};
    每因子样本 <500 → 该因子 insufficient (SPEC: 决定软因子能否升门槛)."""
    if not factors:
        return {"conclusion": "insufficient_sample", "n_factors": 0}
    ics: list[float | None] = []
    ps: list[float | None] = []
    names: list[str] = []
    per_factor: list[dict[str, Any]] = []
    for name, samples in factors.items():
        valid = [
            (float(x), float(y))
            for x, y in samples
            if x is not None and isinstance(y, (int, float))
        ]
        if len(valid) < min_samples:
            per_factor.append(
                {
                    "factor": name,
                    "conclusion": "insufficient_sample",
                    "n_samples": len(valid),
                    "ic": None,
                }
            )
            continue
        ic = _spearman([p[0] for p in valid], [p[1] for p in valid])
        p = _ic_test(ic, len(valid))
        ics.append(ic)
        ps.append(p)
        names.append(name)
        per_factor.append(
            {"factor": name, "conclusion": "ok", "n_samples": len(valid), "ic": ic, "p": p}
        )
    if not names:
        return {
            "conclusion": "insufficient_sample",
            "n_factors": len(factors),
            "factors": per_factor,
        }
    valid_ps = [p for p in ps if p is not None]
    significant = (
        _bh_fdr(valid_ps, q=fdr_q)
        if len(valid_ps) > 1
        else [bool(p is not None and p < fdr_q) for p in ps]
    )
    sig_iter = iter(significant)
    for item in per_factor:
        if item["conclusion"] == "ok" and item["p"] is not None:
            item["significant"] = next(sig_iter, False)
        else:
            item["significant"] = False
    return {
        "conclusion": "ok",
        "n_factors": len(factors),
        "factors": per_factor,
        "significant_n": sum(1 for f in per_factor if f.get("significant")),
        "fdr_q": fdr_q,
    }


def promotion_hit_rate(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    candidates: list[tuple[_dt.date, str]],
    horizon_days: int = 3,
    min_samples: int = 200,
) -> dict[str, Any]:
    """晋级命中率 (§10.1): 引擎 A 候选 [次日, 3 日内] 再涨停率 **vs 全市场基线**.

    ``candidates`` = [(score_date, code)]. **分母只算成熟样本** —— 候选日不在
    序列内或次日尚无序列 (序列末端/取数缺口) 的候选不计入分母, 并单列
    ``n_immature`` 留痕; 旧实现以全体候选为分母, 未成熟样本会把比率稀释成
    假低 (命中率 100% 的 200 只候选里半数未成熟 → 报 0.5 且仍标 ok).
    样本门槛 (§10.1 ≥200 个候选) 按**成熟**样本计, 不足 → insufficient_sample.

    全市场基线 (§10.1 原文「vs 全市场基线晋级率」, 2026-09-12 补缺): 同一涨停
    序列内**全部涨停个股**的同口径次日 / 3 日内再涨停率 —— 即 A 股口径的「晋级
    率」本身 (昨日涨停股今日再涨停的比例), 逐日全量不抽样, 种子无关可重算。
    两侧共用一份 ``limit_by_day`` 涨停成员集 (同一成员判定, 不写第二份), 成熟
    规则亦同候选侧 (末位无次日序列的行不计入分母), 故候选率与基线率可直接相减。
    基线样本量门槛与候选侧同值 (§10.1 每层/每项 ≥200 的口径; 与
    :func:`expected_excess_vs_baseline` 两侧同门槛同纪律), 基线不足时
    ``baseline_conclusion="insufficient_sample"`` 且基线率与超额留 None —— 候选
    侧结论不因此被阻断 (两侧样本足否分列, 2026-09-11 审计 D4 纪律).

    不设 ``beat_baseline`` 布尔读数: SPEC 本行只要求「vs 基线」对照, 未写入
    方向性或显著性判据 (与「正值且显著」「显著厚于基线」两行不同) —— 自造判据
    即自造阈值, 读数以 ``excess_next_day`` / ``excess_in3_day`` 原样呈现。
    """
    if len(candidates) < min_samples:
        return {
            "conclusion": "insufficient_sample",
            "n": len(candidates),
            "min_samples": min_samples,
        }
    limit_by_day = {
        d: {str(r.get("code")) for r in rows if r.get("is_limit_up")}
        for d, rows in board_by_day.items()
    }
    next_limit = 0
    in3_limit = 0
    matured = 0
    immature = 0
    dates = sorted(board_by_day)
    for d, code in candidates:
        idx = dates.index(d) if d in dates else -1
        if idx < 0 or idx + 1 >= len(dates):
            immature += 1
            continue
        matured += 1
        if code in limit_by_day[dates[idx + 1]]:
            next_limit += 1
        for j in range(idx + 1, min(idx + 1 + horizon_days, len(dates))):
            if code in limit_by_day[dates[j]]:
                in3_limit += 1
                break
    # 全市场基线: 每个交易日全体涨停股的同口径晋级率 (成熟规则同候选侧)
    base_matured = 0
    base_next = 0
    base_in3 = 0
    for idx, d in enumerate(dates):
        if idx + 1 >= len(dates):
            continue
        for code in limit_by_day[d]:
            base_matured += 1
            if code in limit_by_day[dates[idx + 1]]:
                base_next += 1
            for j in range(idx + 1, min(idx + 1 + horizon_days, len(dates))):
                if code in limit_by_day[dates[j]]:
                    base_in3 += 1
                    break
    out: dict[str, Any] = {
        "n": len(candidates),
        "n_matured": matured,
        "n_immature": immature,
        "min_samples": min_samples,
        "n_baseline_matured": base_matured,
    }
    # 显式可选: 分母不足时置 None, 消费侧按 `is not None` 判 (见 excess_* 两行)
    base_next_rate: float | None = None
    base_in3_rate: float | None = None
    if base_matured >= min_samples:
        base_next_rate = round(base_next / base_matured, 4)
        base_in3_rate = round(base_in3 / base_matured, 4)
        out.update(
            {
                "baseline_conclusion": "ok",
                "baseline_next_day_rate": base_next_rate,
                "baseline_in3_day_rate": base_in3_rate,
            }
        )
    else:
        base_next_rate = base_in3_rate = None
        out["baseline_conclusion"] = "insufficient_sample"
        out["baseline_next_day_rate"] = None
        out["baseline_in3_day_rate"] = None
        out["baseline_reason"] = f"全市场基线成熟样本 {base_matured} < {min_samples}, 基线率不结论"
    if matured < min_samples:
        out["conclusion"] = "insufficient_sample"
        out["reason"] = f"成熟候选 {matured} < {min_samples} (未成熟 {immature}), 不结论"
        out["next_day_rate"] = None
        out["in3_day_rate"] = None
        out["excess_next_day"] = None
        out["excess_in3_day"] = None
        return out
    out["conclusion"] = "ok"
    out["next_day_rate"] = round(next_limit / matured, 4)
    out["in3_day_rate"] = round(in3_limit / matured, 4)
    out["excess_next_day"] = (
        round(out["next_day_rate"] - base_next_rate, 4) if base_next_rate is not None else None
    )
    out["excess_in3_day"] = (
        round(out["in3_day_rate"] - base_in3_rate, 4) if base_in3_rate is not None else None
    )
    return out


def _re_limit_observation(daily: Sequence[bool | None]) -> tuple[float | None, bool]:
    """返回完整窗口的 0/1，以及未完整窗口内已观测的命中。"""
    hit = True in daily
    if len(daily) == _RE_LIMIT_WINDOW_DAYS and None not in daily:
        return float(hit), False
    return None, hit


def exit_gate_quality(
    exits: list[tuple[str, float]],
    *,
    re_limit_5d: dict[str, list[float]],
    re_limit_incomplete_hits: Counter[str] | None = None,
    recover_10d: dict[str, list[float]] | None = None,
    min_samples: int = 30,
) -> dict[str, Any]:
    """三快闸质量 (§10.1): 各 exit_reason 触发率 + 误杀率两读数.

    ``exits`` = [(exit_reason, weight)]; 触发率分母 = 全部触发样本, 样本门槛
    §10.1「触发样本 ≥30」。

    误杀率 (§10.1 原文「board_fail 后 5 日再涨停比例、break_ma 后 10 日收回
    比例」):
    - ``kill_rate_5d_re_limit`` ← ``re_limit_5d`` {exit_reason: [0/1...]};
    - ``kill_rate_10d_recover`` ← ``recover_10d`` {exit_reason: [0/1...]}, 逐事件
      0/1 由 caller 用 :func:`break_ma_recovery` 算出 (本模块无 IO)。
    两读数均为该 reason 的样本均值; **未注入或该 reason 无样本 → None** ——
    不落 0 (0 是「全部未收回」的结论读数, 与「无读数」不同, 不得互相冒充)。
    仅完整 5 日窗口进入主读数。未完整窗口内已见命中另报，不改变分母或结论。
    """
    total = len(exits)
    if total < min_samples:
        return {"conclusion": "insufficient_sample", "n": total, "min_samples": min_samples}
    recover = recover_10d or {}
    incomplete_hits = re_limit_incomplete_hits or Counter()
    counter = Counter(r for r, _ in exits)
    reasons: dict[str, Any] = {}
    for reason, n in counter.most_common():
        mis = re_limit_5d.get(reason)
        rec = recover.get(reason)
        reasons[reason] = {
            "trigger_rate": round(n / total, 4),
            "n": n,
            "kill_rate_5d_re_limit": (round(sum(mis) / len(mis), 4) if mis else None),
            "n_re_limit_5d": len(mis) if mis else 0,
            "n_re_limit_5d_incomplete": n - len(mis or ()),
            "n_re_limit_5d_incomplete_hits": incomplete_hits[reason],
            "kill_rate_10d_recover": (round(sum(rec) / len(rec), 4) if rec else None),
            "n_recover_10d": len(rec) if rec else 0,
        }
    return {
        "conclusion": "ok",
        "n": total,
        "min_samples": min_samples,
        "recover_window_days": _RECOVER_WINDOW_DAYS,
        "reasons": reasons,
    }


# ---- 2026-09-10 补缺: 情绪闸规避 A 杀 / 路径分型错配代价 / 回撤治理 ----


def _iso_day(value: Any) -> _dt.date | None:
    """ISO 串 (可带时间) → date; 缺值/不可解析 → None (调用侧跳过, 不猜).

    新增装配块共用此解析 (既有块的行内 try/except 保持原样, 不把无关 diff
    混进补缺提交; 同语义同口径, 非第二实现).
    """
    try:
        return _dt.date.fromisoformat(str(value or "")[:10])
    except ValueError:
        return None


def _read_env_stage(cfg: Any, biz_date: _dt.date) -> str | None:
    """当日 ms_scan 情绪环境档 (ms_env_YYYYMMDD.json 的 env_stage 权威字段).

    读法与 cli.py::_read_env_of_day 同源 (路径走 pools._env_file_path); 文件
    缺失 / 损坏 / **结构非法（合法 JSON 但根非对象）** / 无 env_stage → None,
    调用侧该日不参与统计 (诚实跳过, 不补档)。
    """

    path = _env_file_path(cfg, biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
    except (OSError, ValueError) as e:
        logger.debug("ms_env 读数不可用, 该日不参与情绪闸统计 (%s): %r", path.name, e)
        return None
    if not isinstance(payload, dict):  # 2026-09-14: 根非对象原会抛 AttributeError
        logger.debug("ms_env 结构非法 (根非对象), 该日不参与统计 (%s)", path.name)
        return None
    return str(payload.get("env_stage") or "") or None


def _stage_order(stages: set[str]) -> list[str]:
    """环境档稳定排序 (受控枚举 ENV_ORDER 在前, 未知档按字典序追加在后)."""
    known = [s for s in ENV_ORDER if s in stages]
    return known + sorted(s for s in stages if s not in ENV_ORDER)


def _a_kill_rate(values: list[float]) -> float | None:
    """A 杀遭遇率 (§10.1): 前向 20 日 ≤ −20% 的占比 (含边界; 空集 → None)."""
    if not values:
        return None
    return round(sum(1 for v in values if v <= _A_KILL_THRESHOLD) / len(values), 4)


def _max_drawdown(daily: list[tuple[str, float]]) -> tuple[float | None, int]:
    """等权日收益序列 → (最大回撤, 参与净值计算的交易日数).

    口径: 净值 = cumprod(1 + r) 按日期升序; 回撤 = 净值/历史峰值 − 1, 取最小值
    (负值, 如 −0.32); 非有限值或 ≤ −100% 的坏点跳过且不计入交易日数, 全无有效值
    → (None, 0).
    """
    nav = 1.0
    peak = 1.0
    worst: float | None = None
    used = 0
    for _day, value in sorted(daily, key=lambda kv: str(kv[0])):
        r = _number(value)
        if r is None or r <= -1.0:
            continue
        nav *= 1.0 + r
        peak = max(peak, nav)
        drawdown = nav / peak - 1.0
        worst = drawdown if worst is None else min(worst, drawdown)
        used += 1
    return (round(worst, 6) if worst is not None else None, used)


def _auction_full_start(cfg: Any) -> str | None:
    """auction_full 积累起点 (实扫描, 不硬编码日期).

    落点权威 = <intel 数据目录>/auction_full/YYYYMMDD.parquet (与
    scripts/fullmarket_auction_snapshot.py 同目录口径); 取最早可解析文件名 →
    ISO 日期; 目录不存在/空/文件名不可解析 → None (PIT 边界不可确认时诚实留空,
    不编造起点).
    """
    adir = Path(str(cfg.data_dir)) / "auction_full"
    stamps = sorted(p.stem for p in adir.glob("*.parquet") if len(p.stem) == 8 and p.stem.isdigit())
    for stamp in stamps:
        try:
            return _dt.datetime.strptime(stamp, "%Y%m%d").replace(tzinfo=CN_TZ).date().isoformat()
        except ValueError:
            logger.debug("auction_full 文件名日期非法, 跳过: %s", stamp)
    return None


def env_stage_avoidance(
    env_by_day: dict[_dt.date, str],
    returns: dict[tuple[_dt.date, str], float],
    *,
    baseline_builder: Callable[[_dt.date, int], list[float]] | None = None,
    max_per_day: int = _BASELINE_MAX_PER_DAY,
) -> dict[str, Any]:
    """情绪闸规避 A 杀 (§10.1 核心): 各环境档 ms.scan 候选前向收益对照.

    ``env_by_day`` = 交易日 → 环境档 (ms_env 权威读数); ``returns`` =
    (交易日, 裸码) → 该候选前向 20 交易日收益 (小数口径, ≤ −0.20 计 A 杀).
    每档输出 n_days (该档在有读数的交易日中出现几日) / n_candidates /
    fwd20_mean / a_kill_rate / baseline_a_kill_rate / n_baseline / sample_ok。
    基线 = ``baseline_builder(day, n)`` 逐日提供 (该日可投域随机抽样的成熟
    fwd20, n ≤ ``max_per_day`` 截断); 未注入基线 → 基线字段 None (不假装有对照)。

    ``conclusion="ok"`` 仅当每档 n_days ≥ 20 且每档 ≥1 个候选样本; 否则
    insufficient_sample 并在 reason 列出不足档。退潮档 (档名含「退潮」) 的
    n_candidates/fwd20_mean 顶层回声 ``ebb_stage`` —— SPEC 要求「退潮档候选应为
    负或空集」, 空集必须显式可见 (present/n_candidates 为 0 而非字段缺失)。
    """
    stage_days: dict[str, set[_dt.date]] = {}
    for d, stage in env_by_day.items():
        name = str(stage or "")
        if name:
            stage_days.setdefault(name, set()).add(d)
    by_stage: dict[str, list[tuple[_dt.date, float]]] = {}
    for (d, _code), raw in sorted(returns.items()):
        value = _number(raw)
        stage = str(env_by_day.get(d) or "")
        if value is None or not stage:
            continue  # 无档读数或非数样本不参与统计 (诚实跳过)
        by_stage.setdefault(stage, []).append((d, value))

    stages: list[dict[str, Any]] = []
    short: list[str] = []
    baseline_all: list[float] = []
    for stage in _stage_order(set(stage_days) | set(by_stage)):
        candidates = by_stage.get(stage, [])
        values = [v for _d, v in candidates]
        n_days = len(stage_days.get(stage, ()))
        per_day: dict[_dt.date, int] = {}
        for d, _v in candidates:
            per_day[d] = per_day.get(d, 0) + 1
        baseline_values: list[float] = []
        if baseline_builder is not None:
            for d in sorted(per_day):
                baseline_values.extend(baseline_builder(d, min(per_day[d], max_per_day)))
        baseline_all.extend(baseline_values)
        sample_ok = n_days >= _ENV_STAGE_MIN_DAYS and bool(values)
        if not sample_ok:
            short.append(f"{stage}(日 {n_days}/{_ENV_STAGE_MIN_DAYS}, 候选 {len(values)})")
        stages.append(
            {
                "env_stage": stage,
                "n_days": n_days,
                "n_candidates": len(values),
                "fwd20_mean": mean(values),
                "a_kill_rate": _a_kill_rate(values),
                "baseline_a_kill_rate": _a_kill_rate(baseline_values),
                "n_baseline": len(baseline_values),
                "sample_ok": sample_ok,
            }
        )

    ebb_stages = [s for s in _stage_order(set(stage_days) | set(by_stage)) if "退潮" in s]
    ebb_values = [v for s in ebb_stages for _d, v in by_stage.get(s, [])]
    ebb_days: set[_dt.date] = set()
    for s in ebb_stages:
        ebb_days |= stage_days.get(s, set())
    ebb_mean = mean(ebb_values)
    ebb_echo = {
        "env_stage": ebb_stages[0] if ebb_stages else ENV_RECEDE,
        "present": bool(ebb_stages),
        "n_days": len(ebb_days),
        "n_candidates": len(ebb_values),
        "fwd20_mean": ebb_mean,
        "a_kill_rate": _a_kill_rate(ebb_values),
        # SPEC 原话「退潮档候选应为负或空集」的机械读数 (空集亦合规)
        "negative_or_empty": (not ebb_values) or (ebb_mean is not None and ebb_mean < 0),
    }
    out: dict[str, Any] = {
        "conclusion": (
            "ok" if stages and all(s["sample_ok"] for s in stages) else "insufficient_sample"
        ),
        "stages": stages,
        "n_stages": len(stages),
        "n_candidates": sum(s["n_candidates"] for s in stages),
        "a_kill_threshold": _A_KILL_THRESHOLD,
        "baseline_a_kill_rate": _a_kill_rate(baseline_all),
        "n_baseline": len(baseline_all),
        "baseline_available": baseline_builder is not None,
        "ebb_stage": ebb_echo,
    }
    if out["conclusion"] != "ok":
        out["reason"] = (
            f"档样本不足: {' / '.join(short)}"
            if short
            else "无环境档样本 (档读数或候选为空), 不结论"
        )
    return out


def path_mismatch_cost(typed: list[dict[str, Any]]) -> dict[str, Any]:
    """路径分型错配代价 (§10.1 核心; §1.2 点名的最大亏损源).

    ``typed`` 每个元素 = ``{"path_type": "board_leader"|"trend_surge",
    "is_limit_up_on_score_day": bool, "promoted_5d": bool|None, "fwd20": float|None}``
    (判型日 = score 日; promoted_5d = score 日后 5 个交易日内该码是否再涨停,
    None = 窗口未成熟/无序列)。输出口径:
    - ``board_leader.promo_5d_rate`` = 判 board_leader 组 5 日晋级率;
    - ``trend_surge.intermittent_promo_5d_rate`` = 判 trend_surge 中 score 日
      涨停的间歇涨停股子集的 5 日晋级率; ``promo_5d_gap`` = 前者 − 后者
      (SPEC 要求前者显著高于后者);
    - 错配① ``board_but_trend`` = 判 board_leader 而 5 日无晋级且 ex-post
      fwd20 ≥ +15% (板闸次日即砍, 实际该走趋势持有): n + fwd20_mean +
      ``forgone_gain_pct`` (丢掉的收益, 与 fwd20 同标度小数口径);
    - 错配② ``trend_but_board`` = 判 trend_surge 而 score 日涨停且 5 日内晋级
      (本该按板闸管理, 风险暴露口径错配): n + fwd20_mean/n_fwd20;
    - ``mismatch_n`` / ``mismatch_ratio`` = 两方向合计数量与其占判型样本比。
    样本门槛 ≥100 个判型样本, 否则 insufficient_sample (``n_typed`` 照报)。
    ``conclusion="ok"`` 还须**成熟**判型样本 ≥ ``_MISMATCH_MIN_SAMPLES`` ——
    与 :func:`promotion_hit_rate` 按成熟分母计门槛同纪律: 全部样本
    ``promoted_5d is None`` (窗口未成熟) 时四个率值均不可读, 不得报 ok。
    """
    n_typed = len(typed)
    board = [t for t in typed if str(t.get("path_type")) == "board_leader"]
    trend = [t for t in typed if str(t.get("path_type")) == "trend_surge"]

    def _rate(group: list[dict[str, Any]]) -> tuple[float | None, int]:
        mature = [t for t in group if t.get("promoted_5d") is not None]
        if not mature:
            return None, 0
        return round(sum(1 for t in mature if t["promoted_5d"]) / len(mature), 4), len(mature)

    board_rate, board_mature = _rate(board)
    trend_intermittent = [t for t in trend if bool(t.get("is_limit_up_on_score_day"))]
    trend_rate, trend_mature = _rate(trend_intermittent)
    gap = (
        round(board_rate - trend_rate, 4)
        if board_rate is not None and trend_rate is not None
        else None
    )

    board_but_trend: list[float] = []
    for t in board:
        if t.get("promoted_5d") is not False:  # None (未成熟) 不入错配组
            continue
        v = _number(t.get("fwd20"))
        if v is not None and v >= _BOARD_BUT_TREND_FWD20:
            board_but_trend.append(v)
    trend_but_board = [t for t in trend_intermittent if t.get("promoted_5d") is True]
    trend_but_board_fwd: list[float] = []
    for t in trend_but_board:
        v = _number(t.get("fwd20"))
        if v is not None:
            trend_but_board_fwd.append(v)
    mismatch_n = len(board_but_trend) + len(trend_but_board)
    mature_n = sum(1 for t in typed if t.get("promoted_5d") is not None)
    sample_ok = n_typed >= _MISMATCH_MIN_SAMPLES and mature_n >= _MISMATCH_MIN_SAMPLES
    out: dict[str, Any] = {
        "conclusion": "ok" if sample_ok else "insufficient_sample",
        "n_typed": n_typed,
        "n_mature": mature_n,
        "n_immature": n_typed - mature_n,
        "board_leader": {
            "n": len(board),
            "mature_5d_n": board_mature,
            "promo_5d_rate": board_rate,
        },
        "trend_surge": {
            "n": len(trend),
            "intermittent_n": len(trend_intermittent),
            "mature_5d_n": trend_mature,
            "intermittent_promo_5d_rate": trend_rate,
        },
        "promo_5d_gap": gap,
        # 机械达标读数 (2026-09-11 审计 D4): SPEC 要求前者显著高于后者, 与
        # 「样本足否」(conclusion) 分列, 不得让负 gap 也标 ok.
        "gap_positive": bool(gap is not None and gap > 0),
        "board_but_trend": {
            "n": len(board_but_trend),
            "fwd20_mean": mean(board_but_trend),
            "forgone_gain_pct": mean(board_but_trend),
            "threshold_fwd20": _BOARD_BUT_TREND_FWD20,
        },
        "trend_but_board": {
            "n": len(trend_but_board),
            "n_fwd20": len(trend_but_board_fwd),
            "fwd20_mean": mean(trend_but_board_fwd),
        },
        "mismatch_n": mismatch_n,
        # 分母只含成熟判型样本 (2026-09-11 审计 D7): 分子两方向都要求 promoted_5d
        # 已定, 分母含未成熟样本会把错配率稀释成假低 (与 promotion_hit_rate 分母
        # 成熟化同纪律).
        "mismatch_ratio": round(mismatch_n / mature_n, 4) if mature_n else None,
        "min_samples": _MISMATCH_MIN_SAMPLES,
    }
    if n_typed < _MISMATCH_MIN_SAMPLES:
        out["reason"] = f"判型样本 {n_typed} < {_MISMATCH_MIN_SAMPLES}, 不结论"
    elif mature_n < _MISMATCH_MIN_SAMPLES:
        out["reason"] = (
            f"成熟判型样本 {mature_n} < {_MISMATCH_MIN_SAMPLES} "
            f"(未成熟 {n_typed - mature_n}), 不结论"
        )
    return out


def drawdown_governance(
    portfolio_daily: list[tuple[str, float]],
    baseline_daily: list[tuple[str, float]],
    a_kill: tuple[int, int],
    baseline_a_kill: tuple[int, int],
) -> dict[str, Any]:
    """回撤治理 (§10.1): 仿真组合最大回撤 / A 杀遭遇率 vs 全 A 等权基线.

    ``portfolio_daily`` / ``baseline_daily`` = [(交易日 ISO 串, 该日等权收益)],
    最大回撤取净值 cumprod(1+r) 的最小回撤 (负值, 如 −0.32); ``a_kill`` /
    ``baseline_a_kill`` = (A 杀遭遇数, 有效样本数), 遭遇口径同 §10.1 核心:
    前向 20 交易日 ≤ −20%。``conclusion="ok"`` 仅当组合有效交易日数 ≥ 20 且
    组合样本可用, 否则 insufficient_sample (基线缺失不阻断结论, 字段留 None)。

    注: 装配侧在无真实成交账本时用 **等权代理口径** (ms.core 持仓窗口逐日
    fwd1 均值) —— P4 仿真户启用后由仿真账本口径替换。
    """
    max_dd, n_days = _max_drawdown(portfolio_daily)
    baseline_dd, baseline_days = _max_drawdown(baseline_daily)
    kill_n, kill_total = int(a_kill[0]), int(a_kill[1])
    base_kill_n, base_kill_total = int(baseline_a_kill[0]), int(baseline_a_kill[1])
    ok = n_days >= _DRAWDOWN_MIN_DAYS and max_dd is not None
    out: dict[str, Any] = {
        "conclusion": "ok" if ok else "insufficient_sample",
        "max_drawdown": max_dd,
        "baseline_max_drawdown": baseline_dd,
        "a_kill_rate": round(kill_n / kill_total, 4) if kill_total > 0 else None,
        "baseline_a_kill_rate": (
            round(base_kill_n / base_kill_total, 4) if base_kill_total > 0 else None
        ),
        "n_days": n_days,
        "baseline_n_days": baseline_days,
        "a_kill_n": kill_n,
        "a_kill_samples": kill_total,
        "baseline_a_kill_n": base_kill_n,
        "baseline_a_kill_samples": base_kill_total,
        "a_kill_threshold": _A_KILL_THRESHOLD,
        "min_days": _DRAWDOWN_MIN_DAYS,
        "proxy_note": "无成交账本的等权代理口径 (core 持仓窗口 fwd1 均值), P4 仿真户启用后由账本替换",
    }
    if not ok:
        out["reason"] = f"组合有效交易日 {n_days} < {_DRAWDOWN_MIN_DAYS}, 不结论"
    return out


def board_odds_sensitivity(
    samples: list[tuple[int, float]],
    *,
    lambdas: tuple[float, ...] = (0.5, 0.6, 0.7),
    h_path_quantiles: tuple[float, ...] = (0.25, 0.5, 0.75),
    downside: float = -0.15,
    odds_min: float = 3.0,
    min_samples: int = 20,
) -> dict[str, Any]:
    """连板型赔率对 λ 与 H_path 取位的敏感性 (§6.3 纪律: ms_validate 常设报告).

    ``samples`` = 历史涨停样本 [(当前连板数 H_now, 板块涨停幅度 r)], 只取
    H_now ≥ 2 (§6.2 判型下限). H_path 取位来源 = 历史连板高度分布的 p25/p50/p75
    (各分位); 对每个 (λ, H_path 分位) 组合算
    ``U=[(1+r)^(H_path−H_now)−1]×λ``、``O=U/|D_pessimistic|``, 报过闸率
    (O ≥ ``odds_min``) 与赔率中位数 —— λ 敏感性是 P2 影子期首要标定对象 (§6.3),
    「core 连板型长期空转属模型结论, 禁止为让池子不空反向放松 λ/D/门槛」的
    证据由本报告承载.

    诚实边界: H_path 的**题材级别映射** (顶级/中级/s小题材) 尚未接线, 本报告用
    全市场连板高度分位作代理; 已实现涨幅 >50% 的高位折减无法从当前表取,
    故未计入 (报告偏乐观, 实际过闸率应更低)。
    """
    valid = [(int(h), float(r)) for h, r in samples if int(h) >= 2 and r > 0]
    if len(valid) < min_samples:
        return {
            "conclusion": "insufficient_sample",
            "n_samples": len(valid),
            "min_samples": min_samples,
            "reason": f"连板样本 {len(valid)} < {min_samples}, 敏感性不结论",
        }
    heights = sorted(h for h, _ in valid)
    h_paths = {
        f"p{int(q * 100)}": _quantile([float(x) for x in heights], q) for q in h_path_quantiles
    }
    grid: list[dict[str, Any]] = []
    for lam in lambdas:
        for label, h_path in h_paths.items():
            if h_path is None:
                continue
            passed = 0
            odds_values: list[float] = []
            for h_now, r in valid:
                delta = int(round(h_path)) - h_now
                u = ((1.0 + r) ** delta - 1.0) * lam if delta > 0 else 0.0
                odds = u / abs(downside) if downside != 0 else 0.0
                odds_values.append(round(odds, 4))
                passed += int(odds >= odds_min)
            grid.append(
                {
                    "lambda": lam,
                    "h_path_bucket": label,
                    "h_path": h_path,
                    "pass_rate": round(passed / len(valid), 4),
                    "odds_median": _quantile(odds_values, 0.5),
                    "n_samples": len(valid),
                }
            )
    return {
        "conclusion": "ok",
        "n_samples": len(valid),
        "odds_min": odds_min,
        "downside": downside,
        "h_path_source": "全市场连板高度分位代理 (题材级别映射未接线)",
        "high_gain_discount_applied": False,
        "grid": grid,
    }


__all__ = [
    "_A_KILL_THRESHOLD",
    "_BASELINE_MAX_PER_DAY",
    "_BREAK_MA_MA_N",
    "_DRAWDOWN_MIN_DAYS",
    "_ENV_STAGE_MIN_DAYS",
    "_MIN_EVENTS",
    "_MISMATCH_MIN_SAMPLES",
    "_RECOVER_WINDOW_DAYS",
    "_a_kill_rate",
    "_auction_full_start",
    "_bh_fdr",
    "_ic_test",
    "_iso_day",
    "_max_drawdown",
    "_quantile",
    "_read_env_stage",
    "_spearman",
    "_stage_order",
    "board_odds_sensitivity",
    "break_ma_recovery",
    "drawdown_governance",
    "env_stage_avoidance",
    "expected_excess_vs_baseline",
    "exit_gate_quality",
    "path_mismatch_cost",
    "payoff_realization",
    "promotion_hit_rate",
    "right_tail_vs_baseline",
    "soft_factor_ic",
]
