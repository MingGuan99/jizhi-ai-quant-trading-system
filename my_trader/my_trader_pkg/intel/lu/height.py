"""打板泳道位置读数与首板高度分区（SPEC 20261218 §3.6、§5.9；纯函数，无 IO）.

位置指标一律只用信号日 T 之前（T−1 及以前）的复权收盘，T 日涨停本身不计入：

- ``runup_k``：T−1 收盘较 k 个交易日前（T−1−k）收盘的涨幅（LU-H1 用 k = 5）；
- ``dd_k``：T−1 收盘相对 [T−k, T−1] 这 k 个交易日最高收盘的回撤（≤ 0；LU-H2 用 60，LU-H3 用 120）。

复权用前收链（``close / pre_close``）逐日累乘，除权除息安全；停牌日沿用前值（不当缺失），
上市前为缺失；上市首日相对发行价的涨幅不计入。与仓库外研究脚本 ``height_gate.py`` 同口径：
回撤窗口内可用收盘不足窗口长度八成记不可算，不拿短窗口替代（SPEC §5.9「历史不足」）。

分区（SPEC §5.9）：命中 LU-H1 或 LU-H2 为 ``high``；未命中且 LU-H3 成立为 ``low``；其余 ``mid``。
任一上限不可算时该项不按高位判；低位线不可算时不判低位；不可算的项写进 ``flags`` 留痕。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass

ZONE_HIGH = "high"
ZONE_MID = "mid"
ZONE_LOW = "low"

#: 可算所需的最少可用收盘占窗口长度的比例（与研究脚本 rolling min_periods = int(0.8k) 同口径）
HISTORY_MIN_RATIO = 0.8


@dataclass(frozen=True)
class HeightThresholds:
    """LU-H1 ~ LU-H3 的阈值（初值见 configs/lu_params.toml ``[height]``）。"""

    runup_days: int = 5
    runup_cap: float = 0.10
    near_high_days: int = 60
    near_high_min_distance: float = 0.06
    low_days: int = 120
    low_drawdown: float = 0.40


@dataclass(frozen=True)
class HeightReadings:
    """位置读数与分区；读数不可算为 None，``flags`` 记不可算的项。"""

    runup5: float | None
    runup20: float | None
    runup60: float | None
    dd60: float | None
    dd120: float | None
    zone: str
    flags: tuple[str, ...]
    #: 高位原因码（``height_runup`` / ``height_near_high``），首板深度池准入留痕用（§5.9）
    zone_reasons: tuple[str, ...] = ()


def adjusted_closes(
    days: list[_dt.date],
    bars: dict[_dt.date, tuple[float, float]],
    listing_day: _dt.date | None,
) -> list[float | None]:
    """``days``（交易日历，升序）上的复权收盘序列；``bars`` = {交易日: (close, pre_close)}.

    停牌日（交易日历上无 bar）沿用前值；``listing_day`` 已知时上市前记 None、上市首日涨幅不计入。
    窗口起点前已上市的股票，窗口内首根 bar 之前的停牌日按同一前值（值 1.0）处理。
    """
    out: list[float | None] = []
    value = 1.0
    for day in days:
        if listing_day is not None and day < listing_day:
            out.append(None)
            continue
        bar = bars.get(day)
        if bar is not None and day != listing_day:
            close, pre_close = bar
            if close > 0 and pre_close > 0:
                value *= close / pre_close
        out.append(value)
    return out


def _runup(adj: list[float | None], t: int, k: int) -> float | None:
    if t - 1 - k < 0:
        return None
    last, base = adj[t - 1], adj[t - 1 - k]
    if last is None or base is None:
        return None
    return last / base - 1.0


def _drawdown(adj: list[float | None], t: int, k: int) -> float | None:
    last = adj[t - 1] if t >= 1 else None
    if last is None:
        return None
    window = [v for v in adj[max(0, t - k) : t] if v is not None]
    if len(window) < int(k * HISTORY_MIN_RATIO):
        return None
    return last / max(window) - 1.0


def height_readings(
    adj: list[float | None], t: int, thresholds: HeightThresholds | None = None
) -> HeightReadings:
    """第 ``t`` 个交易日（信号日）的位置读数与分区；只读 ``adj[: t]``（T−1 及以前）。"""
    th = thresholds or HeightThresholds()
    runup = _runup(adj, t, th.runup_days)
    near = _drawdown(adj, t, th.near_high_days)
    low = _drawdown(adj, t, th.low_days)
    flags: list[str] = []
    if runup is None:
        flags.append("runup_na")
    if near is None:
        flags.append("near_high_na")
    if low is None:
        flags.append("low_line_na")
    reasons: list[str] = []
    if runup is not None and runup > th.runup_cap:
        reasons.append("height_runup")
    if near is not None and near > -th.near_high_min_distance:
        reasons.append("height_near_high")
    if reasons:
        zone = ZONE_HIGH
    elif low is not None and low <= -th.low_drawdown:
        zone = ZONE_LOW
    else:
        zone = ZONE_MID
    return HeightReadings(
        runup5=_runup(adj, t, 5),
        runup20=_runup(adj, t, 20),
        runup60=_runup(adj, t, 60),
        dd60=_drawdown(adj, t, 60),
        dd120=_drawdown(adj, t, 120),
        zone=zone,
        flags=tuple(flags),
        zone_reasons=tuple(reasons),
    )


__all__ = [
    "HISTORY_MIN_RATIO",
    "ZONE_HIGH",
    "ZONE_LOW",
    "ZONE_MID",
    "HeightReadings",
    "HeightThresholds",
    "adjusted_closes",
    "height_readings",
]
