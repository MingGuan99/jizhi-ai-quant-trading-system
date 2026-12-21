"""P2 四问权重与分级阈值标定 (v3 科学纪律: 标定结论须样本外确认后才收紧).

输入 = pool_snapshots 各日快照 (含 four_q_json/composite/event_grade) ×
次日收益 (xtquant 注入). 输出标定建议 (不改 config 默认值):
- 四问各维 IC (与次日收益 Spearman 秩相关) → 权重建议 = IC 归一化
  (负 IC 维度归零; 全部无信号时维持现状权重);
- 分级阈值建议 = 历史 composite 分布的 80/65/50 分位 (S/A/B 切线);
- 与 config 现行值 diff 报告 → data/intel/reports/calibrate_P2_<date>.json.

样本 <5 天不产出结论 (与 validate 同纪律).

Phase 1 升级 (2026-09-08): 报告新增 horizons 块 = 四问分维 + composite 的
1/3/5 日**超额** IC 矩阵 (按快照日去均值, 附 t 值) —— 2026-09-08 诊断实证
legacy 1d raw 口径受大盘日效应污染 (fermentation raw +0.02 / 超额 -0.058)。
权重采纳按预注册门槛 (validate._PHASE2_GATE: ≥40 交易日 + 样本外两段确认
+ 窗口超额 IC>=+0.03 且 t>=2 双窗口同号), Phase 1 只度量不改 config。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.validate import (
    _HORIZONS,
    _MAX_AHEAD_DAYS,
    _PHASE2_GATE,
    _PHASE2_MIN_TRADING_DAYS,
    day_demean,
    fwd_pct_after_snapshot,
    ic_t_stat,
    pct_chg_fn_factory,
    spearman,
    trading_day_profile,
)

logger = logging.getLogger("intel.calibrate")

_MIN_DAYS = 5
_Q_DIMS = ("novelty", "fermentation", "breadth", "risk")


def run_calibrate(
    cfg: IntelConfig,
    *,
    store: Any = None,
    today: _dt.date | None = None,
    pct_fn: Callable[[str, str], float | None] | None = None,
) -> dict[str, Any]:
    """标定: 四问 IC + 阈值分位建议. 返回结果 dict (含 verdict)."""
    from my_trader_pkg.intel.store import IntelStore

    today = business_day(today)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    fn = pct_fn or pct_chg_fn_factory()
    try:
        # limit=None 全量: Phase 2 门槛 40 交易日 > 旧默认 30, 天数不得截断
        days = st.snapshot_dates(limit=None)
        dim_scores: dict[str, list[float]] = {k: [] for k in _Q_DIMS}
        composites: list[float] = []
        rets: list[float] = []
        # horizon 超额口径样本: (快照日, four_q, composite, 前向累计收益)
        h_recs: dict[int, list[tuple[_dt.date, dict[str, Any], float, float]]] = {
            h: [] for h in _HORIZONS
        }
        for d in days:
            for payload in st.snapshot_payloads(d):
                code = payload.get("code")
                four = payload.get("four_q_json") or {}
                # 生产快照里 four_q_json 是 TEXT 列原样 (JSON 串, 双重编码),
                # dict 形态只是测试注入 —— str 必须先解析 (theme_validate 同款
                # 守卫; 0907 实证 weekly_validate 批崩于此, calibrate_P2 从未产出)
                if isinstance(four, str):
                    try:
                        four = json.loads(four)
                    except json.JSONDecodeError:
                        logger.debug("four_q_json 损坏, 样本跳过")
                        continue
                # 合法 JSON 但非 dict (标量 "123"/数组 "[1,2]"/双重编码残留 str):
                # 下方 ``not four`` 对非空标量/数组为 False 会绕过跳过闸 → four.get(k)
                # AttributeError 穿透 try/finally (无 except) 崩整批; 与损坏同路跳样本
                if not isinstance(four, dict):
                    logger.debug("four_q_json 非对象 (type=%s), 样本跳过", type(four).__name__)
                    continue
                comp = payload.get("composite")
                if not code or not four or comp is None:
                    continue
                r = fwd_pct_after_snapshot(fn, code, d)
                for h in _HORIZONS:
                    rh = (
                        r
                        if h == 1
                        else fwd_pct_after_snapshot(
                            fn, code, d, max_ahead_days=_MAX_AHEAD_DAYS, horizon=h
                        )
                    )
                    if rh is not None:
                        h_recs[h].append((d, four, float(comp), rh))
                if r is None:
                    continue
                rets.append(r)
                composites.append(float(comp))
                for k in _Q_DIMS:
                    # 非数值维度回退 0.5: dim_scores 须与 rets 逐位等长
                    # (spearman 按位对齐), 不能单维跳过
                    v = four.get(k, 0.5)
                    dim_scores[k].append(float(v) if isinstance(v, (int, float)) else 0.5)
        trading_days, weekend_days, gaps = trading_day_profile(days)
        result: dict[str, Any] = {
            "today": today.isoformat(),
            "snapshot_days": len(days),
            "trading_days": trading_days,
            "weekend_days": weekend_days,
            "snapshot_gaps": gaps,
            "sample_n": len(rets),
            "conclusion_ready": len(days) >= _MIN_DAYS,
            "phase2_gate": {
                "min_trading_days": _PHASE2_GATE["min_trading_days"],
                "trading_days": trading_days,
                # 比较走 int 常量 (混值字典取值被 mypy 当 object, 2026-09-09
                # #4910 审计搭车清偿 #4908 带入的存量 mypy 红)
                "ready": trading_days >= _PHASE2_MIN_TRADING_DAYS,
            },
        }
        if not rets:
            result["verdict"] = "无有效样本"
            return result
        ics = {k: round(spearman(v, rets), 4) for k, v in dim_scores.items()}
        result["dim_ic"] = ics
        pos = {k: max(0.0, v) for k, v in ics.items()}
        total = sum(pos.values())
        if total > 0:
            suggested = {k: round(pos[k] / total, 3) for k in _Q_DIMS}
        else:
            suggested = {
                "novelty": cfg.weight_novelty,
                "fermentation": cfg.weight_fermentation,
                "breadth": cfg.weight_breadth,
                "risk": cfg.weight_risk,
            }
        result["weight_suggested"] = suggested
        result["weight_current"] = {
            "novelty": cfg.weight_novelty,
            "fermentation": cfg.weight_fermentation,
            "breadth": cfg.weight_breadth,
            "risk": cfg.weight_risk,
        }
        if len(composites) >= 10:
            import numpy as np

            arr: np.ndarray = np.asarray(composites, dtype=float)
            result["grade_threshold_suggested"] = {
                "S": round(float(np.quantile(arr, 0.8)), 3),
                "A": round(float(np.quantile(arr, 0.65)), 3),
                "B": round(float(np.quantile(arr, 0.5)), 3),
            }
        result["grade_threshold_current"] = {
            "S": cfg.grade_s,
            "A": cfg.grade_a,
            "B": cfg.grade_b,
        }
        # Phase 1 (2026-09-08): 分维多窗口超额 IC 矩阵 —— 权重建议的裁决口径。
        # legacy dim_ic (1d raw) 保留向后兼容但不再作为权重依据: raw 口径混入
        # 大盘日效应 (实证 fermentation 1d raw +0.02 系污染, 超额口径 -0.058);
        # weight_suggested 仍由 legacy 算法产出, Phase 2 达 40 交易日 + walk-forward
        # 样本外两段确认后按 _PHASE2_GATE 重估, 本阶段只度量
        result["horizons"] = _dim_horizon_stats(h_recs)
        result["verdict"] = _verdict(result)
        return result
    finally:
        if own_store:
            st.close()


def _dim_horizon_stats(
    h_recs: dict[int, list[tuple[_dt.date, dict[str, Any], float, float]]],
) -> dict[str, Any]:
    """各窗口: composite + 四问分维的超额 IC 与 t 值 (按快照日去均值)."""
    out: dict[str, Any] = {}
    for h in _HORIZONS:
        recs = h_recs.get(h) or []
        if not recs:
            continue
        excess = day_demean([(d, r) for d, _four, _c, r in recs])
        n = len(recs)
        comp_ic = spearman([c for _d, _f, c, _r in recs], excess)
        entry: dict[str, Any] = {
            "n": n,
            "composite_ic_excess": round(comp_ic, 4),
            "composite_t": round(ic_t_stat(comp_ic, n), 2),
            "dim_ic_excess": {},
            "dim_t": {},
        }
        for k in _Q_DIMS:
            vals = []
            for _d, four, _c, _r in recs:
                v = four.get(k, 0.5)
                vals.append(float(v) if isinstance(v, (int, float)) else 0.5)
            ic = spearman(vals, excess)
            entry["dim_ic_excess"][k] = round(ic, 4)
            entry["dim_t"][k] = round(ic_t_stat(ic, n), 2)
        out[str(h)] = entry
    return out


def _verdict(r: dict[str, Any]) -> str:
    if not r.get("conclusion_ready"):
        return f"样本不足 ({r['snapshot_days']}/{_MIN_DAYS} 天), 不产出标定结论"
    ics = r.get("dim_ic", {})
    best = max(ics.values()) if ics else 0.0
    if best <= 0:
        return "四问各维 IC 均无正信号, 维持现状权重 (样本外确认前不动 config)"
    strong = [k for k, v in ics.items() if v > 0.1]
    return f"标定建议已产出: 正 IC 维度 {strong}; 收紧 config 须样本外二次确认 (v3 纪律)"


def write_report(cfg: IntelConfig, result: dict[str, Any]) -> Any:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = cfg.report_dir / f"calibrate_P2_{result['today']}.json"
    atomic_write_json(path, result)
    return path


__all__ = ["run_calibrate", "write_report"]
