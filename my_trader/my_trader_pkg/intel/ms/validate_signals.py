"""ms_validate 信号命中率块 (A4-01) —— 从 ``ms.validate`` 下沉.

预算纪律: 未成熟信号行不取数; ``mt_signals_rows`` 带 ``since`` 窗口; 同日基线
逐日只算一次且抽样上界 ``_BASELINE_MAX_PER_DAY``; 取数缓存有界。
"""

from __future__ import annotations

import datetime as _dt
import logging
from collections.abc import Callable
from typing import Any

from my_trader_pkg.intel.ms.catalyst import SIGNAL_TYPES
from my_trader_pkg.intel.ms.validate_metrics import (
    SIGNAL_HORIZON_DAYS,
    SIGNAL_LOOKBACK_DAYS,
    sampled_baseline_fwd20,
)
from my_trader_pkg.intel.mt.validate import mean

logger = logging.getLogger("intel.ms.validate")

_SIGNAL_MIN_SAMPLES = 30


def signal_hit_rate(
    st: Any,
    biz_date: _dt.date,
    *,
    ufn: Callable[[_dt.date], list[str]],
    rfn: Callable[[str, _dt.date], dict[str, Any]],
    mature_days: Callable[[_dt.date], int],
    seed: int,
) -> list[dict[str, Any]]:
    """弱转强/晋级/共振前向 20 日平均超额 (逐信号类型)."""
    signal_since = biz_date - _dt.timedelta(days=SIGNAL_LOOKBACK_DAYS)
    baseline_cache: dict[_dt.date, float | None] = {}

    def baseline_fwd20(d: _dt.date) -> float | None:
        if d not in baseline_cache:
            baseline_cache[d] = sampled_baseline_fwd20(ufn(d), rfn, d, seed=seed)
        return baseline_cache[d]

    signal_stats: list[dict[str, Any]] = []
    for stype in SIGNAL_TYPES:
        rows = [
            r
            for r in st.mt_signals_rows(signal_type=stype, since=signal_since)
            if str(r["biz_date"])[:10] <= biz_date.isoformat()
        ]
        stat_s: dict[str, Any] = {
            "signal_type": stype,
            "n": len(rows),
            "since": signal_since.isoformat(),
            "conclusion": "insufficient_sample",
        }
        if len(rows) < _SIGNAL_MIN_SAMPLES:
            stat_s["reason"] = f"信号次数 {len(rows)} < {_SIGNAL_MIN_SAMPLES}, 不结论"
            signal_stats.append(stat_s)
            continue
        fwds: list[float] = []
        excess: list[float] = []
        for r in rows:
            try:
                d = _dt.date.fromisoformat(str(r["biz_date"]))
            except ValueError:
                logger.debug("信号行 biz_date 不可解析, 跳过: %r", r["biz_date"])
                continue
            if mature_days(d) < SIGNAL_HORIZON_DAYS:
                continue
            v = rfn(str(r["code"]), d).get("fwd20")
            if v is not None:
                fwds.append(float(v))
                base = baseline_fwd20(d)
                if base is not None:
                    excess.append(float(v) - base)
        stat_s["fwd20_mean"] = mean(fwds)
        stat_s["fwd20_excess_mean"] = mean(excess)
        stat_s["mature_samples"] = len(fwds)
        stat_s["excess_samples"] = len(excess)
        stat_s["conclusion"] = (
            "ok" if min(len(fwds), len(excess)) >= _SIGNAL_MIN_SAMPLES else "insufficient_sample"
        )
        signal_stats.append(stat_s)
    return signal_stats


__all__ = ["signal_hit_rate"]
