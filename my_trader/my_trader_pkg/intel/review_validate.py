"""P3 评审层验证 (v5 §5 五检验的 Python 侧) — 中级池 vs 初级池事后对比.

口径:
- 初级池 = pool_snapshots 各日快照 (event_grade S/A);
- 中级池 = DSH 评审输出 data/intel/mid_pool/mid_pool_YYYYMMDD.json
  (schema 见 dsh/intel_review/README.md: final{admitted,grade,position_cap});
  入增益口径前先过 P3 纪律闸门 (intel.mid_pool_gate): 无工具调用 ID /
  schema 不过 / A6 否决 的条目排除, 并计入 mid_gated_n;
- 对比 = 两组标的的次日收益差 (过滤增益检验): 中级池均值 vs 初级池
  (S/A) 均值, Bootstrap 不做 (样本小时点估计 + 样本量标注);
- 样本 <5 天不产出结论 (同 validate/calibrate 纪律).

输出: data/intel/reports/review_validate_P3_<date>.json
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.review_validate")

_MIN_DAYS = 5


def run_review_validate(
    cfg: Any,
    *,
    store: Any = None,
    today: _dt.date | None = None,
    pct_fn: Callable[[str, str], float | None] | None = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.mid_pool_gate import validate_mid_pool
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.validate import fwd_pct_after_snapshot, pct_chg_fn_factory

    today = business_day(today)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    fn = pct_fn or pct_chg_fn_factory()
    try:
        days = st.snapshot_dates(limit=30)
        primary_rets: list[float] = []
        mid_rets: list[float] = []
        mid_days = 0
        mid_gated = 0
        for d in days:
            for payload in st.snapshot_payloads(d):
                if payload.get("event_grade") not in ("S", "A"):
                    continue
                code = payload.get("code")
                if not code:
                    continue
                r = fwd_pct_after_snapshot(fn, code, d)
                if r is not None:
                    primary_rets.append(r)
            mid_path = cfg.data_dir / "mid_pool" / f"mid_pool_{d.strftime('%Y%m%d')}.json"
            if not mid_path.exists():
                continue
            try:
                mid = json.loads(mid_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                logger.debug("中级池快照读取/解析失败跳过该日: path=%r", mid_path, exc_info=True)
                continue
            mid_days += 1
            # P3 纪律闸门 (3.7): 先过闸, 只统计 admitted && !needs_review 的条目
            # (无工具调用 ID / schema 不过 / A6 否决 的条目不参与增益口径).
            gate = validate_mid_pool(mid)
            mid_gated += gate.get("gated_n", 0)
            for item in gate.get("entries", []):
                if not item.get("admitted") or item.get("needs_review"):
                    continue
                code = item.get("code")
                if not code:
                    continue
                r = fwd_pct_after_snapshot(fn, code, d)
                if r is not None:
                    mid_rets.append(r)
        result: dict[str, Any] = {
            "today": today.isoformat(),
            "snapshot_days": len(days),
            "mid_pool_days": mid_days,
            "mid_gated_n": mid_gated,
            "primary_n": len(primary_rets),
            "mid_n": len(mid_rets),
            "conclusion_ready": mid_days >= _MIN_DAYS and mid_rets,
        }
        if primary_rets:
            result["primary_mean_1d"] = round(sum(primary_rets) / len(primary_rets), 2)
        if mid_rets:
            result["mid_mean_1d"] = round(sum(mid_rets) / len(mid_rets), 2)
        if primary_rets and mid_rets:
            result["filter_gain_pp"] = round(result["mid_mean_1d"] - result["primary_mean_1d"], 2)
        result["verdict"] = _verdict(result)
        return result
    finally:
        if own_store:
            st.close()


def _verdict(r: dict[str, Any]) -> str:
    if r.get("mid_pool_days", 0) == 0:
        return "中级池尚无落盘 (DSH 评审未跑), 等待首批评审产物"
    if not r.get("conclusion_ready"):
        return f"样本不足 (中级池 {r['mid_pool_days']}/{_MIN_DAYS} 天), 不产出过滤增益结论"
    gain = r.get("filter_gain_pp")
    if gain is None:
        return "对比样本缺失, 无法计算增益"
    if gain > 0:
        return f"过滤增益为正 (+{gain}pp), 评审层有效 (继续攒样本确认显著性)"
    return f"过滤增益非正 ({gain}pp), 评审层无增益 → 按 v5 先验考虑撤销/降级"


def write_report(cfg: Any, result: dict[str, Any]) -> Any:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = cfg.report_dir / f"review_validate_P3_{result['today']}.json"
    atomic_write_json(path, result)
    return path


__all__ = ["run_review_validate", "write_report"]
