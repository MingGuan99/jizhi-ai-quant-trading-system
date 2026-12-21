"""题材验证扩展 (SPEC §12.3-12.5, G4) — 衰减曲线 / 四问消融 / 一致性度量.

全部消费库内数据 (pool_snapshots × reconcile_results), 离线可跑不触网;
样本 <5 快照日不产出统计结论 (v3 科学纪律: 不拿噪声当结论).

口径留痕:
- 次日收益 = 快照日之后的最近一个对账日 (reconcile_results.biz_date)
  的 pct_chg (T+1 近似, 周末/节假日自动跳空);
- 超额基线 = 样本内均值 (无指数对照, 与 validate 随机基线互补).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.validate import spearman

logger = logging.getLogger("intel.theme_validate")

_MIN_DAYS = 5  # 少于该天数不产出统计结论 (与 validate 同纪律)
_FOUR_Q_DIMS = ("novelty", "fermentation", "breadth", "risk")


def next_ret(st: Any, snap_date: _dt.date, code: str, *, horizon: int = 4) -> float | None:
    """快照日之后最近对账日的涨幅 (T+1 近似); 无数据返回 None."""
    row = st._conn.execute(
        "SELECT pct_chg FROM reconcile_results WHERE code=? AND biz_date>? "
        "AND biz_date<=? ORDER BY biz_date LIMIT 1",
        (code, snap_date.isoformat(), (snap_date + _dt.timedelta(days=horizon)).isoformat()),
    ).fetchone()
    return float(row["pct_chg"]) if row else None


def theme_decay(st: Any) -> dict[str, Any]:
    """衰减曲线第一点: 各主题快照日成员平均次日收益 (SPEC §12.3).

    conclusion_ready = 快照日数 ≥ _MIN_DAYS (与 validate 同门槛).
    """
    days = st.snapshot_dates(limit=20)
    by_theme: dict[str, list[float]] = {}
    for d in days:
        for payload in st.snapshot_payloads(d):
            tid = payload.get("theme_id")
            code = payload.get("code")
            if not tid or not code:
                continue
            r = next_ret(st, d, str(code))
            if r is not None:
                by_theme.setdefault(str(tid), []).append(r)
    rows = [
        {
            "theme_id": tid,
            "n": len(rets),
            "mean_next_ret": round(sum(rets) / len(rets), 2),
        }
        for tid, rets in sorted(by_theme.items(), key=lambda kv: -sum(kv[1]) / len(kv[1]))
    ]
    all_rets = [r for rets in by_theme.values() for r in rets]
    result: dict[str, Any] = {
        "snapshot_days": len(days),
        "conclusion_ready": len(days) >= _MIN_DAYS,
        "by_theme": rows,
    }
    if all_rets:
        result["baseline_mean"] = round(sum(all_rets) / len(all_rets), 2)
    if not result["conclusion_ready"]:
        result["note"] = f"样本不足 ({len(days)}/{_MIN_DAYS} 快照日), 不产出衰减结论"
    return result


def four_q_ablation(st: Any) -> dict[str, Any]:
    """四问消融: 各维度分 vs 次日收益 Spearman IC (SPEC §12.4)."""
    days = st.snapshot_dates(limit=20)
    per_dim: dict[str, list[tuple[float, float]]] = {k: [] for k in _FOUR_Q_DIMS}
    for d in days:
        for payload in st.snapshot_payloads(d):
            code = payload.get("code")
            if not code:
                continue
            four = payload.get("four_q_json") or {}
            if isinstance(four, str):
                try:
                    four = json.loads(four)
                except json.JSONDecodeError:
                    logger.debug("four_q_json 损坏, 消融样本跳过")
                    continue
            r = next_ret(st, d, str(code))
            if r is None:
                continue
            for dim in _FOUR_Q_DIMS:
                v = four.get(dim)
                if isinstance(v, (int, float)):
                    per_dim[dim].append((float(v), r))
    ics: dict[str, Any] = {}
    for dim, samples in per_dim.items():
        if len(samples) < 3:
            ics[dim] = {"ic": None, "n": len(samples)}
            continue
        xs = [s[0] for s in samples]
        ys = [s[1] for s in samples]
        ics[dim] = {"ic": round(spearman(xs, ys), 4), "n": len(samples)}
    result = {
        "snapshot_days": len(days),
        "conclusion_ready": len(days) >= _MIN_DAYS,
        "ics": ics,
        "negative_dims": [
            dim for dim, v in ics.items() if v.get("ic") is not None and v["ic"] <= 0
        ],
    }
    if not result["conclusion_ready"]:
        result["note"] = f"样本不足 ({len(days)}/{_MIN_DAYS} 快照日), 不产出消融结论"
    return result


def consistency_metric(pool_files: list[str]) -> dict[str, Any]:
    """同输入多跑一致性 (SPEC §12.5): Jaccard + 综合分变异系数.

    输入 = 同日多次落盘的池 JSON 文件路径 (含 entries/final.admitted);
    文件数 <2 返回样本不足 (诚实不编造).
    """
    if len(pool_files) < 2:
        return {
            "files": len(pool_files),
            "conclusion_ready": False,
            "note": "同口径多跑样本不足 (<2 份)",
        }
    import statistics

    # B4 (2026-09-09 轮 8 钉子清偿): 一致性只对「同日多份」有意义 —— 跨日
    # 文件不得混算; 规则池条目 admitted 缺省 True 且综合分回退
    # primary_composite (纯规则池无 final 子结构, 原实现恒空集假报不足)。
    by_day: dict[str, list[set[str]]] = {}
    # V-01 修复 (验证批 F7 未推翻, 2026-09-14): CV 端原按 code **跨日**聚合 ——
    # `by_day` 只护住 Jaccard 端, 于是 score_cv_mean 量的是「跨日行情漂移」而非
    # 它声称的「同输入多跑一致性」(生产实测: 跨日 359 码 / 同日样本 0)。
    # CV 端与 Jaccard 端同构: 先按日分组, 再按 code 聚合。
    scores: dict[str, dict[str, list[float]]] = {}
    for p in pool_files:
        try:
            data = json.loads(Path(p).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            logger.debug("池文件不可读, 一致性样本跳过: %s", p)
            continue
        # 同日判定: date 键缺失/不可靠时从文件名提取 8 位日期 (PIT 审计
        # 实证: 部分落盘形态 date 键为序号尾缀, 日期权威在文件名)。
        import re as _re

        _m = _re.search(r"(\d{8})", str(data.get("date") or ""))
        if not _m:  # date 键非空但无日期 (序号尾缀形态) → 落文件名
            _m = _re.search(r"(\d{8})", Path(p).stem)
        # 无任何 8 位日期的文件归 unknown 组: 无从判定跨日, 视为同日可比
        # (同日性由落盘方保证; 测试与历史形态无日期键)。
        day = _m.group(1) if _m else "unknown"
        entries = data.get("entries") or []
        admitted: set[str] = set()
        for it in entries:
            if not isinstance(it, dict):
                continue
            final = it.get("final") or {}
            code = str(it.get("code") or "").split(".")[0]
            if final.get("admitted", True) and code:
                admitted.add(code)
                scores.setdefault(day, {}).setdefault(code, []).append(
                    float(final.get("composite") or it.get("primary_composite") or 0.0)
                )
        if admitted:
            by_day.setdefault(day, []).append(admitted)
    jaccards = [
        round(len(a & b) / len(a | b), 4)
        for day_sets in by_day.values()
        if len(day_sets) >= 2
        for i, a in enumerate(day_sets)
        for b in day_sets[i + 1 :]
        if a | b
    ]
    if not jaccards:
        return {
            "files": len(by_day),
            "conclusion_ready": False,
            "note": "有效文件不足 2 份 (同日口径)",
        }
    cvs = []
    for _day, day_scores in scores.items():
        for _code, vals in day_scores.items():
            # 同日多跑才有「一致性」可言: vals 只在「同一日多份文件都判 admitted」
            # 时有 ≥2 个样本 (同一文件同码只贡献一次) —— 与 Jaccard 端同口径。
            if len(vals) >= 2 and statistics.fmean(vals):
                cvs.append(statistics.pstdev(vals) / statistics.fmean(vals))
    return {
        "files": len(by_day),
        "conclusion_ready": True,
        "jaccard_mean": round(statistics.fmean(jaccards), 4),
        "score_cv_mean": round(statistics.fmean(cvs), 4) if cvs else None,
    }


def run_theme_validate(
    cfg: Any, *, store: Any = None, today: _dt.date | None = None
) -> dict[str, Any]:
    """周度批入口: 衰减 + 消融 + 一致性 (与 validate/calibrate 并列)."""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore

    today = business_day(today, now=None if today is not None else now_cn())
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        # 一致性: 读历史 mid_pool/high_pool 同日多份 (当前生产每日一份,
        # 样本不足由 consistency_metric 诚实标记)
        import glob

        mid_files = sorted(glob.glob(str(cfg.mid_pool_dir / "mid_pool_*.json")))
        cons = (
            consistency_metric(mid_files)
            if len(mid_files) >= 2
            else {
                "files": len(mid_files),
                "conclusion_ready": False,
                "note": "生产每日单份池文件, 多跑样本待积累 (SPEC §12.5)",
            }
        )
        return {
            "today": today.isoformat(),
            "decay": theme_decay(st),
            "ablation": four_q_ablation(st),
            "consistency": cons,
        }
    finally:
        if own_store:
            st.close()


def write_report(cfg: Any, result: dict[str, Any]) -> Any:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = cfg.report_dir / f"theme_validate_G4_{result['today']}.json"
    atomic_write_json(path, result)
    return path


__all__ = [
    "theme_decay",
    "four_q_ablation",
    "consistency_metric",
    "next_ret",
    "run_theme_validate",
    "write_report",
]
