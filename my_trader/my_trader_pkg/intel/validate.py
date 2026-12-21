"""P2 池增益验证 (v11 §9/v3 统计纪律) — 分级区分度 IC + 随机基线对照.

口径:
- 样本 = pool_snapshots 各日快照 (当日最晚 as_of, 当时时点可得纪律 v8 P2-3);
- 收益 = 快照日后 1/3/5 个有行情日的累计涨幅 (xtquant 日线, 注入可 mock);
- IC = event_grade 编码 (S=4/A=3/B=2/C=1) 与收益的 Spearman 秩相关
  (numpy 手算, 不引 scipy);
- horizon 超额口径 (2026-09-08 标定诊断升级, Phase 1): 各窗口 IC 一律
  按**快照日去均值**后的横截面超额收益计算 —— raw 口径混入大盘日效应
  (实证: fermentation 1d raw IC +0.02 系污染, 超额口径 -0.058); 附 t 值
  (t = ic·sqrt((n-2)/(1-ic²))) 与逐日 IC 符号一致性, 结论分
  显著正/显著负/不显著 (|t|>=2);
- 随机基线 (v3 三基线之一): 同数量全市场随机标的同窗口收益分布,
  池均值 vs 基线均值差 (超额);
- 样本 < 5 天: 输出「样本不足」提示不报错 (科学纪律: 不拿噪声当结论).

预注册 (Phase 2 权重裁决硬门槛, 见 _PHASE2_GATE): 本模块只度量不改
任何生产打分值; 权重变更须 ≥40 交易日样本 + walk-forward 样本外两段确认.

输出: data/intel/reports/validate_P2_<date>.json + 人类可读摘要.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import random
from typing import Any, Callable

from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.validate")

_MIN_DAYS = 5  # 少于该天数不产出统计结论
_HORIZONS = (1, 3, 5)  # 题材信号自然周期: 1d 兼容历史口径, 3/5d 发酵窗口
_MAX_AHEAD_DAYS = 20  # 收集 horizon 个有行情日的自然日扫描上限 (跨节假日)
_SIGNIF_T = 2.0  # |t| 达标即判显著 (≈95% 置信)
_PER_DAY_MIN_N = 30  # 逐日 IC 计入符号一致性的最小日样本量

# Phase 2 权重裁决预注册门槛 (2026-09-08 与用户约定的三裁决点之一)
# min_trading_days 单独抽为 int 常量: _PHASE2_GATE 是 int/str 混值字典, mypy
# 将其值类型推断为 object, 直接拿 `trading_days >= _PHASE2_GATE[...]` 比较会报
# Unsupported operand types for >= ("int" and "object")。
# 2026-09-09 #4910 独立审计搭车清偿: 该 2 红由 #4908 (46edd6992) 带入 master,
# 属硬门禁 mypy 的存量阻断项 (与 lt 泳道无关, 但会拖红后续每一个 PR)。
_PHASE2_MIN_TRADING_DAYS = 40
_PHASE2_GATE = {
    "min_trading_days": _PHASE2_MIN_TRADING_DAYS,
    "dim_entry_rule": "样本外窗口超额 IC>=+0.03 且 t>=2 且双窗口同号",
    "confirm_rule": "walk-forward 样本外连续两段为正才出建议采纳",
    "note": "Phase 1 仅度量升级, 不改任何生产打分值",
}


def pct_chg_fn_factory() -> Callable[[str, str], float | None]:
    """xtquant 日线涨幅查询 (code, YYYYMMDD) -> pct|None. 注入点."""
    from xtquant import xtdata

    def fn(code: str, ds: str) -> float | None:
        # 中级池 DSH 落盘 schema 的 code 带交易所后缀 (mid_pool_gate CODE_RE 强制),
        # 裸化后再拼后缀, 否则 "600000.SH" 会拼成 "600000.SH.SH" 查无静默 None.
        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

        bare = str(code).split(".")[0]
        sym = route_plain_to_xt_symbol(bare)
        if not sym:
            return None
        try:
            # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
            # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
            df = xtdata.get_market_data_ex(
                [], [sym], period="1d", start_time=ds, end_time=ds, fill_data=False
            )
            frame = df.get(sym)
            if frame is None or frame.empty:
                return None
            row = frame.iloc[-1]
            close = float(row["close"])
            prev = float(row["preClose"]) if "preClose" in row.index else float(row["open"])
            # NaN/inf 守卫 (对照 momentum_entry tick 同款): NaN 溜过 ==0 检查
            # 会污染 IC/基线统计 (B6 审计 2026-08-28)
            if not (math.isfinite(close) and math.isfinite(prev)) or prev == 0:
                return None
            return (close / prev - 1.0) * 100.0
        except Exception:
            return None

    return fn


def _avg_ranks(values: list[float]) -> list[float]:
    """平均秩 (并列取均值, 秩从 1 起) —— Spearman 定义口径, 纯 Python 实现."""
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(values):
        j = i
        while j + 1 < len(values) and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    return ranks


def spearman(x: list[float], y: list[float]) -> float:
    """手算 Spearman 秩相关 (平均秩; 并列不符定义的 argsort-of-argsort 序数
    秩已在 B6 审计 2026-08-28 收敛到本实现, calibrate/theme_validate 复用)."""
    if len(x) < 3:
        return 0.0
    rx, ry = _avg_ranks(x), _avg_ranks(y)
    mx = sum(rx) / len(rx)
    my = sum(ry) / len(ry)
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry, strict=True))
    denom = math.sqrt(sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry))
    return cov / denom if denom else 0.0


_GRADE_ENC = {"S": 4.0, "A": 3.0, "B": 2.0, "C": 1.0}


def fwd_pct_after_snapshot(
    fn: Callable[[str, str], float | None],
    code: str,
    snapshot_date: _dt.date,
    *,
    max_ahead_days: int = 3,
    horizon: int = 1,
) -> float | None:
    """快照日后第 horizon 个有行情日的累计涨幅 (复合, %).

    horizon=1 = 次日单日涨幅 (历史口径, SPEC §3.6; 默认 snapshot_payloads
    取当日最晚 as_of 盘后最终池, 用快照日当日涨幅是已实现收益不是前向)。
    horizon=3/5 = 3/5 个有行情日累计 (题材发酵自然周期, 2026-09-08 标定
    诊断: 打分信号在 3-5 日窗口才显现, 1d 口径漏信号)。收集不足 horizon
    个有行情日 (长停牌/数据窗截断) 返回 None。max_ahead_days 为自然日扫描
    上限, horizon>1 须放大 (跨节假日, 建议 20)。
    """
    cum = 1.0
    got = 0
    for i in range(1, max_ahead_days + 1):
        r = fn(code, (snapshot_date + _dt.timedelta(days=i)).strftime("%Y%m%d"))
        if r is None:
            continue
        cum *= 1.0 + r / 100.0
        got += 1
        if got >= horizon:
            # horizon=1 直返原值: 复利浮点往返有 1e-15 级 epsilon, 历史
            # 口径逐字节兼容优先 (消费方含既有钉子的精确断言)
            return r if horizon == 1 else (cum - 1.0) * 100.0
    return None


def day_demean(records: list[tuple[Any, float]]) -> list[float]:
    """按日去均值 → 横截面超额收益 (剔除大盘日效应的权威口径).

    records = [(快照日, 前向收益)]; 返回逐条 r - 当日横截面均值。
    2026-09-08 诊断实证: raw 口径下 fermentation 1d IC +0.02 系大盘
    污染, 超额口径为 -0.058 —— 凡 IC/分组均值一律先过本口径。
    """
    sums: dict[Any, float] = {}
    cnt: dict[Any, int] = {}
    for d, r in records:
        sums[d] = sums.get(d, 0.0) + r
        cnt[d] = cnt.get(d, 0) + 1
    return [r - sums[d] / cnt[d] for d, r in records]


def ic_t_stat(ic: float, n: int) -> float:
    """秩相关 IC 的 t 统计近似: t = ic·sqrt((n-2)/(1-ic²)); |t|>=2 判显著.

    钳到 ±99 保证 JSON 可序列化 (ic=±1 完全相关时 t 本应无界)。
    """
    if n <= 2 or not math.isfinite(ic):
        return 0.0
    denom = 1.0 - ic * ic
    if denom <= 0.0:
        return 99.0 if ic > 0 else -99.0
    return max(-99.0, min(99.0, ic * math.sqrt((n - 2) / denom)))


def trading_day_profile(days: list[_dt.date]) -> tuple[int, int, list[str]]:
    """快照日的交易日口径画像 (Phase 2 达门槛判定辅助, 2026-09-08).

    返回 (交易日快照数, 周末快照数, 缺失工作日列表):
    - 交易日 = weekday<5 近似 (周末快照系批任务照跑产物, 时点语义为周五
      盘后截面, 不计入 40 交易日门槛; 节假日快照届时人工校准);
    - 缺失工作日 = 覆盖区间内 weekday<5 但无快照的日期 (断档检测,
      walk-forward 分段须留痕, 实证 09-01~04 池链断档).
    """
    trading = [d for d in days if d.weekday() < 5]
    gaps: list[str] = []
    if len(days) >= 2:
        have = set(days)
        d = days[0] + _dt.timedelta(days=1)
        while d < days[-1]:
            if d.weekday() < 5 and d not in have:
                gaps.append(d.isoformat())
            d += _dt.timedelta(days=1)
    return len(trading), len(days) - len(trading), gaps


def run_validate(
    cfg: Any,
    *,
    store: Any = None,
    today: _dt.date | None = None,
    pct_fn: Callable[[str, str], float | None] | None = None,
    universe: list[str] | None = None,
    seed: int = 42,
) -> dict[str, Any]:
    """跑分级 IC + 随机基线. 返回结果 dict (落盘由调用方)."""
    from my_trader_pkg.intel.store import IntelStore

    today = business_day(today)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    fn = pct_fn or pct_chg_fn_factory()
    rng = random.Random(seed)
    try:
        # limit=None 全量: Phase 2 门槛 40 交易日 > 旧默认 20, 天数不得截断
        days = st.snapshot_dates(limit=None)  # 全量 (Phase 2 门槛 40 交易日, store 已支持 None)
        samples: list[tuple[float, float]] = []  # (grade_enc, ret1) — close3 死查询已删
        pool_rets: list[float] = []
        # horizon 超额口径样本: (快照日, grade_enc, 前向累计收益)
        h_recs: dict[int, list[tuple[_dt.date, float, float]]] = {h: [] for h in _HORIZONS}
        for d in days:
            for payload in st.snapshot_payloads(d):
                code = payload.get("code")
                grade = payload.get("event_grade")
                if not code or grade not in _GRADE_ENC:
                    continue
                g = _GRADE_ENC[grade]
                r1 = fwd_pct_after_snapshot(fn, code, d)
                for h in _HORIZONS:
                    rh = (
                        r1
                        if h == 1
                        else fwd_pct_after_snapshot(
                            fn, code, d, max_ahead_days=_MAX_AHEAD_DAYS, horizon=h
                        )
                    )
                    if rh is not None:
                        h_recs[h].append((d, g, rh))
                # R2-B6 (B6-14): close3 死查询删除 —— 第三位从未被任何下游
                # 消费 (IC 只吃 r1), 每样本白耗一次行情查询
                if r1 is not None:
                    samples.append((_GRADE_ENC[grade], r1))
                    pool_rets.append(r1)
        trading_days, weekend_days, gaps = trading_day_profile(days)
        result: dict[str, Any] = {
            "today": today.isoformat(),
            "snapshot_days": len(days),
            "trading_days": trading_days,
            "weekend_days": weekend_days,
            "snapshot_gaps": gaps,
            "pool_n": len(pool_rets),
            "conclusion_ready": len(days) >= _MIN_DAYS,
            "phase2_gate": {
                "min_trading_days": _PHASE2_GATE["min_trading_days"],
                "trading_days": trading_days,
                "ready": trading_days >= _PHASE2_MIN_TRADING_DAYS,
            },
        }
        if not samples:
            # F-21 (2026-10-03 审计 D01-1): 快照天数达标但有效样本 0 (源异常/
            # 行情全空) 时不再沿用天数判定 —— 三态 (正常/天数不足/样本零) 曾共用
            # conclusion_ready=True 绿, 下游 collect_gain_summary 读到「结论就绪」。
            # 零样本无 IC 可算, 诚实置 False (天数门槛信息保留在字段里)。
            result["conclusion_ready"] = False
            result["note"] = "无有效快照样本"
            result["verdict"] = "无有效快照样本"
            return result
        grades = [s[0] for s in samples]
        rets1 = [s[1] for s in samples]
        ic1 = spearman(grades, rets1)
        result["ic_1d"] = round(ic1, 4)
        # 分组均值: S/A vs B/C
        hi = [r for g, r in zip(grades, rets1, strict=True) if g >= 3.0]
        lo = [r for g, r in zip(grades, rets1, strict=True) if g < 3.0]
        result["mean_sa"] = round(sum(hi) / len(hi), 2) if hi else None
        result["mean_bc"] = round(sum(lo) / len(lo), 2) if lo else None
        # 随机基线: 同数量全市场随机标的, 与池样本同口径 —— 全窗口快照日 +
        # 次日前向收益 (fwd_pct_after_snapshot)。旧实现 days[:3] 取最旧 3 日
        # 且用当日已实现收益, 与池样本口径双重错位 (B6 审计 2026-08-28)。
        base_rets: list[float] = []
        if universe and days:
            for d in days:
                for _ in range(len(samples) // max(1, len(days))):
                    code = rng.choice(universe)
                    r = fwd_pct_after_snapshot(fn, code, d)
                    if r is not None:
                        base_rets.append(r)
        if base_rets:
            result["baseline_mean"] = round(sum(base_rets) / len(base_rets), 2)
            result["excess_1d_pp"] = round(
                sum(pool_rets) / len(pool_rets) - result["baseline_mean"], 2
            )
        else:
            # R2-B6 (B6-02): 随机基线生产接线恒缺席 (run_batch 两调用点均不传
            # universe) —— 报告显式注记, 防止「无基线段」被误读为「无基线可算」
            result["baseline_note"] = "随机基线未跑 (universe 未注入), excess 口径缺席"
        # Phase 1 (2026-09-08): 多窗口 × 横截面超额口径 —— 分级区分度的主口径
        # 升级为 3d/5d 超额 IC; 旧字段 (ic_1d/mean_sa/mean_bc, raw 1d) 全部
        # 保留供向后兼容 (pools_ui 消费), 不复用作裁决依据
        result["horizons"] = _horizon_stats(h_recs)
        result["horizon_summary"] = _horizon_summary(result["horizons"])
        result["preregistration"] = dict(_PHASE2_GATE)
        result["verdict"] = _verdict(result)
        return result
    finally:
        if own_store:
            st.close()


def _horizon_stats(h_recs: dict[int, list[tuple[_dt.date, float, float]]]) -> dict[str, Any]:
    """各窗口: 超额 IC + t 值 + 逐日符号一致性 + 分级超额均值 (pp).

    逐日 IC 与超额口径逐日等价 (秩对日内常数平移不变), 用 raw 计算即可;
    日样本 < _PER_DAY_MIN_N 不计入符号一致性 (小样本日 IC 是噪声)。
    """
    out: dict[str, Any] = {}
    rev = {v: k for k, v in _GRADE_ENC.items()}
    for h in _HORIZONS:
        recs = h_recs.get(h) or []
        if not recs:
            continue
        by_day: dict[_dt.date, list[tuple[float, float]]] = {}
        for d, g, r in recs:
            by_day.setdefault(d, []).append((g, r))
        grades: list[float] = []
        excess: list[float] = []
        grade_ex: dict[str, list[float]] = {}
        for _d, rows in by_day.items():
            # R2-B6 (B6-08): 剔除日内单样本日 (n=1) —— 去均值后 excess≡0,
            # 混入会衰减秩相关并虚增 t 的 n (显著性夸大); 多样本小日保留
            if len(rows) < 2:
                continue
            m = sum(r for _g, r in rows) / len(rows)
            for g, r in rows:
                grades.append(g)
                excess.append(r - m)
                grade_ex.setdefault(rev.get(g, "?"), []).append(r - m)
        ic = spearman(grades, excess)
        t = ic_t_stat(ic, len(grades))
        pos_days = tot_days = 0
        for _d, rows in by_day.items():
            if len(rows) < _PER_DAY_MIN_N:
                continue
            tot_days += 1
            if spearman([g for g, _r in rows], [r for _g, r in rows]) > 0:
                pos_days += 1
        band = (
            "显著正"
            if t >= _SIGNIF_T and ic > 0
            else "显著负"
            if t <= -_SIGNIF_T and ic < 0
            else "不显著"
        )
        out[str(h)] = {
            "n": len(grades),
            "ic_excess": round(ic, 4),
            "t": round(t, 2),
            "band": band,
            "days_ic_pos": f"{pos_days}/{tot_days}" if tot_days else None,
            "grade_excess_pp": {
                k: round(sum(v) / len(v), 3) for k, v in sorted(grade_ex.items()) if v
            },
        }
    return out


def _horizon_summary(hs: dict[str, Any]) -> str:
    parts = []
    for h in ("1", "3", "5"):
        b = hs.get(h)
        if b:
            parts.append(f"{h}d超额IC={b['ic_excess']:+.4f}(t={b['t']:+.1f},{b['band']})")
    return "; ".join(parts)


def _verdict(r: dict[str, Any]) -> str:
    if not r.get("conclusion_ready"):
        return f"样本不足 ({r['snapshot_days']}/{_MIN_DAYS} 天), 不产出统计结论"
    # R2-B6 (B6-07): 结论改用 Phase 1 主口径 (1d 超额 IC, 日效应去污染) ——
    # raw ic_1d 受大盘日效应污染, 模块自证「不复用作裁决依据」却仍进结论
    h1 = (r.get("horizons") or {}).get("1") or {}
    ic = h1.get("ic_excess")
    if ic is None:
        ic = r.get("ic_1d")
    if ic is None:
        return "IC 不可算"
    if ic > 0.2:
        return f"分级区分度显著为正 (IC={ic})"
    if ic > 0:
        return f"区分度弱正 (IC={ic}), 继续攒样本"
    return f"区分度为负 (IC={ic}), 需重标定四问权重/阈值"


def write_report(cfg: Any, result: dict[str, Any]) -> Any:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = cfg.report_dir / f"validate_P2_{result['today']}.json"
    atomic_write_json(path, result)
    return path


__all__ = [
    "day_demean",
    "fwd_pct_after_snapshot",
    "ic_t_stat",
    "pct_chg_fn_factory",
    "run_validate",
    "spearman",
    "trading_day_profile",
    "write_report",
]
