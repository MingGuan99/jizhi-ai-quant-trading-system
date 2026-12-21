"""st 域顶部识别 KPI（SPEC §10.4 裁判口径）。

从验证视图的窗口读数聚合：见顶率 / 右尾 / 平均 MFE-MAE / T+1 开盘可得率。
独立模块承载，避免把 ``validate.py`` 顶过 python_large_files 棘轮阈值。
"""

from __future__ import annotations

import datetime as _dt
from typing import Any, Protocol

MIN_RIDE = 5


class _View(Protocol):
    def stock(self, code: str, biz_date: _dt.date) -> dict[str, float | None]: ...


def sample_status(n: int, floor: int) -> str:
    return "insufficient_sample" if n < floor else "ready"


def mean(values: list[float]) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), 6)


def top_kpis(events: list[tuple[_dt.date, str]], view: _View) -> dict[str, Any]:
    """顶部识别 KPI（SPEC §10.4 裁判口径）: 见顶率 / 右尾 / 平均 MFE-MAE / T+1 开盘可得率.

    见顶率 = ``mfe_5 < 3%`` 且 ``mae_5 ≤ −7%``（冲高无力 + 深度回撤, 报告 §4.4 口径）；
    右尾 = ``mfe_10 ≥ 20%``（护住池子的收益来源, §10.4 双判据之一）。
    样本门槛 ``_MIN_RIDE``: 不足 ``insufficient_sample``, 派生读数不给结论。
    """
    mfe5: list[float] = []
    mae5: list[float] = []
    mfe10: list[float] = []
    have_t1 = 0
    for day, code in events:
        window = view.stock(code, day)
        if window.get("t1_open") is not None:
            have_t1 += 1
        mfe5_raw = window.get("mfe_5")
        mae5_raw = window.get("mae_5")
        mfe10_raw = window.get("mfe_10")
        if mfe5_raw is not None and mae5_raw is not None:
            mfe5.append(float(mfe5_raw))
            mae5.append(float(mae5_raw))
        if mfe10_raw is not None:
            mfe10.append(float(mfe10_raw))
    n = len(mfe5)
    status = sample_status(n, MIN_RIDE)
    top_hit = (
        sum(1 for m, a in zip(mfe5, mae5, strict=True) if m < 0.03 and a <= -0.07) / n
        if n
        else None
    )
    return {
        "status": status,
        "n_matured": n,
        "top_hit_rate": top_hit if status == "ready" else None,
        "right_tail_rate": (sum(1 for m in mfe10 if m >= 0.20) / len(mfe10) if mfe10 else None),
        "mean_mfe5": mean(mfe5),
        "mean_mae5": mean(mae5),
        "t1_open_available_rate": (have_t1 / len(events)) if events else None,
        "thresholds": {
            "top_hit": {"mfe5_lt": 0.03, "mae5_le": -0.07},
            "right_tail": {"mfe10_ge": 0.20},
        },
    }
