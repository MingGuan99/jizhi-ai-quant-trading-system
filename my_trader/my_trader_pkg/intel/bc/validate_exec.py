"""bc 验证批 · 可执行口径台账与同日对照超额（纯函数，无 IO）。

为什么有本模块（2026-12-11 绩效基线复盘）：旧台账以「入池日收盘」为入场价、不计成本、
没有对照组。冰川池准入大量是当日涨停票，收盘封板实际买不进；同日全部涨停票的次日效应
也会被误读成选股能力。基线复算结果是：研究口径 r1 为 +0.9%，可执行口径为 −0.5%；
准入涨停票与同日全部涨停票几乎无差。所以合格线判定一律改用本模块的**可执行口径**，
收盘口径只留作描述。

可执行口径（``exec_return``）：

- **入场**：T+1 开盘按 ``board_liquidity.buy_fill`` 撮合——开盘即涨停价（一字开）视为
  **买不到**，剔除并计入 ``unfillable``；否则以开盘价加连板型滑点成交；
- **出场**：持有 ``hold`` 个交易日后，在 T+1+hold 开盘按 ``deferred_sell_fill`` 卖出——
  开盘跌停则顺延，最多顺延 ``_SELL_DEFER_MAX`` 天，仍卖不出计 ``sell_blocked``；
- **成本**：滑点已含在成交价里（``board_liquidity`` 权威初值），另扣双边佣金与卖出印花税；
- **相邻性**：T+1 / 卖出日以全样本交易日日历为准，停牌缺 bar 一律不拼接；
- 涨跌停档 ``limit_pct`` 缺失即 ``no_limit_info``，**不猜档位**。

对照超额（``daily_edge``）：每个入池日先算准入组均值与对照组均值的差，再对「日度差值
序列」求均值、t 值与 95% 置信区间——同日样本高度相关，逐笔当独立样本会把显著性算高。
对照组：① 同日收盘涨停的全部可投域标的；② 全可投域等权。
"""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from typing import Any

from my_trader_pkg.intel import board_liquidity as liquidity
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import env as bcenv

#: 可执行台账持有天数：1 日对应旧 r1、3 日对应旧 r3 与 watch TTL。
EXEC_HOLDS: tuple[int, ...] = (1, 3)
#: 对照超额判定用的持有天数（与 watch_ttl_days 默认值一致）。
EDGE_HOLD = 3
#: 对照超额判定的最少有效入池日（少于此数不判定，禁小样本报功）。
EDGE_MIN_DAYS = 10
#: 跌停顺延卖的最大顺延天数（与 board_liquidity.deferred_sell_fill 文档的 v1 默认一致）。
_SELL_DEFER_MAX = 5
#: 单边佣金（券商常见费率，研究口径）与卖出印花税（2023-08-28 起减半后的现行税率）。
_COMMISSION = 0.00025
_STAMP_SELL = 0.0005
FEES_ROUNDTRIP = 2 * _COMMISSION + _STAMP_SELL

#: 逐笔可执行收益的受控状态枚举（台账 attrition 按此计数）。
STATUS_OK = "ok"
STATUS_UNFILLABLE = "unfillable"
STATUS_NO_FORWARD = "no_forward"
STATUS_NO_LIMIT_INFO = "no_limit_info"
STATUS_SELL_BLOCKED = "sell_blocked"

#: 双侧 95% 的 t 分位（自由度 1..30）；超过 30 用正态 1.96。
_T975 = (
    12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
    2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
    2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042,
)  # fmt: skip


def agg_returns(returns: list[float]) -> dict[str, Any]:
    """胜率 × 盈亏比聚合（空样本 → count=0，不产出伪值）。"""
    vals = [r for r in returns if math.isfinite(r)]
    if not vals:
        return {"count": 0}
    wins = [r for r in vals if r > 0]
    # 债-28 (2026-09-14): 收益恰为 0 是「持平」非亏损 —— 旧实现 r<=0 把它计入
    # losses 分母, 稀释 avg_loss → pl_ratio 虚高。
    losses = [r for r in vals if r < 0]
    avg_win = sum(wins) / len(wins) if wins else None
    avg_loss = abs(sum(losses) / len(losses)) if losses else None
    pl_ratio = (avg_win / avg_loss) if (avg_win is not None and avg_loss) else None
    return {
        "count": len(vals),
        "win_rate": round(len(wins) / len(vals), 6),
        "mean": round(sum(vals) / len(vals), 6),
        "avg_win": None if avg_win is None else round(avg_win, 6),
        "avg_loss": None if avg_loss is None else round(avg_loss, 6),
        "pl_ratio": None if pl_ratio is None else round(pl_ratio, 6),
    }


def aggregate_rows(rows: list[dict[str, Any]], stages_by_date: dict[str, str]) -> dict[str, Any]:
    """逐笔行 → 台账读数（总体 / 冰点子集 / 两轨 / 分型 / 分型×形态态）。

    两种口径共用：行内 ``r1`` / ``r3`` 由调用方按各自口径填好（研究口径 = 收盘到收盘，
    可执行口径 = T+1 开盘买、持有 n 日后开盘卖、扣成本）。
    """

    def _vals(subset: list[dict[str, Any]], key: str) -> list[float]:
        return [float(r[key]) for r in subset if r.get(key) is not None]

    premium = _vals(rows, "open_premium")
    premium_hit = round(sum(1 for v in premium if v >= 0) / len(premium), 6) if premium else None
    ice_rows = [r for r in rows if stages_by_date.get(str(r["biz_date"])) == bcenv.STAGE_ICE]

    def _cohort(key_of: Callable[[dict[str, Any]], str]) -> dict[str, Any]:
        keys = sorted({key_of(r) for r in rows})
        return {k: agg_returns(_vals([r for r in rows if key_of(r) == k], "r1")) for k in keys}

    return {
        "r1": agg_returns(_vals(rows, "r1")),
        "r3": agg_returns(_vals(rows, "r3")),
        "nextday_premium_hit": premium_hit,
        "nextday_premium_n": len(premium),
        "ice_buy": agg_returns(_vals(ice_rows, "r1")),
        "by_track": _cohort(lambda r: str(r["track"])),
        "by_play": _cohort(lambda r: str(r["play_type"])),
        # 键 = `<play_type>|<pattern_state>`（两个受控枚举拼接，禁自由文本；v1.17 起）
        "by_play_state": _cohort(lambda r: f"{r['play_type']}|{r.get('pattern_state') or ''}"),
    }


class _Series:
    """单标的按日索引的 bar 视图（日历相邻性 + 前收回退）。"""

    def __init__(self, bars: Sequence[bcbars.Bar]) -> None:
        self.by_day = {b.biz_date: b for b in bars}

    def get(self, day: str | None) -> bcbars.Bar | None:
        return None if day is None else self.by_day.get(day)


def _pre_close(series: _Series, bar: bcbars.Bar, prev_day: str | None) -> float:
    """当日前收：优先 bar 自带 ``pre_close``，缺失时取日历前一日收盘；都没有 → NaN。"""
    if bar.pre_close is not None and math.isfinite(bar.pre_close) and bar.pre_close > 0:
        return float(bar.pre_close)
    prev = series.get(prev_day)
    return float(prev.close) if prev is not None and prev.valid else float("nan")


def exec_return(
    series: _Series,
    calendar: Sequence[str],
    pos: dict[str, int],
    *,
    entry_iso: str,
    hold: int,
) -> tuple[float | None, str]:
    """单笔可执行收益（T+1 开盘买 → 持有 ``hold`` 日后开盘卖，扣成本）及状态。"""
    ci = pos.get(entry_iso)
    if ci is None or ci + 1 + hold >= len(calendar):
        return None, STATUS_NO_FORWARD
    entry = series.get(entry_iso)
    buy_bar = series.get(calendar[ci + 1])
    if entry is None or not entry.valid or buy_bar is None or not buy_bar.valid:
        return None, STATUS_NO_FORWARD
    if buy_bar.limit_pct is None:
        return None, STATUS_NO_LIMIT_INFO
    buy = liquidity.buy_fill(
        buy_bar.open, _pre_close(series, buy_bar, entry_iso), float(buy_bar.limit_pct)
    )
    if not buy.fillable or buy.fill_price is None:
        status = STATUS_UNFILLABLE if buy.reason == "one_side_limit" else STATUS_NO_LIMIT_INFO
        return None, status
    days: list[tuple[Any, float, float, float]] = []
    for k in range(ci + 1 + hold, min(ci + 1 + hold + _SELL_DEFER_MAX, len(calendar))):
        bar = series.get(calendar[k])
        if bar is None or not bar.valid or bar.limit_pct is None:
            days.append((calendar[k], float("nan"), float("nan"), float("nan")))
            continue
        days.append(
            (calendar[k], bar.open, _pre_close(series, bar, calendar[k - 1]), float(bar.limit_pct))
        )
    fill, _defer = liquidity.deferred_sell_fill(days)
    if fill is None or fill.fill_price is None:
        return None, STATUS_SELL_BLOCKED
    return fill.fill_price / buy.fill_price - 1.0 - FEES_ROUNDTRIP, STATUS_OK


def _open_premium(
    series: _Series, calendar: Sequence[str], ci: int, entry_iso: str
) -> float | None:
    entry = series.get(entry_iso)
    nxt = series.get(calendar[ci + 1]) if ci + 1 < len(calendar) else None
    if entry is None or not entry.valid or nxt is None or not nxt.valid:
        return None
    return nxt.open / entry.close - 1.0


def _t975(df: int) -> float:
    return _T975[df - 1] if 1 <= df <= len(_T975) else 1.96


def edge_stats(diffs: list[float]) -> dict[str, Any]:
    """日度差值序列的均值 / t 值 / 95% 置信区间（样本 < 2 只给均值）。"""
    vals = [d for d in diffs if math.isfinite(d)]
    n = len(vals)
    if n == 0:
        return {"days": 0}
    mean = sum(vals) / n
    out: dict[str, Any] = {
        "days": n,
        "mean": round(mean, 6),
        "pos_days": round(sum(1 for v in vals if v > 0) / n, 6),
    }
    if n < 2:
        return out
    sd = math.sqrt(sum((v - mean) ** 2 for v in vals) / (n - 1))
    se = sd / math.sqrt(n)
    half = _t975(n - 1) * se
    out.update(
        {
            "t": None if se == 0 else round(mean / se, 4),
            "ci_lo": round(mean - half, 6),
            "ci_hi": round(mean + half, 6),
        }
    )
    return out


def daily_edge(admitted: dict[str, list[float]], control: dict[str, list[float]]) -> dict[str, Any]:
    """逐入池日「准入均值 − 对照均值」，两组当日都有样本才计入。"""
    per_day: list[dict[str, Any]] = []
    for day in sorted(admitted):
        a, c = admitted[day], control.get(day) or []
        if not a or not c:
            continue
        am, cm = sum(a) / len(a), sum(c) / len(c)
        per_day.append(
            {
                "biz_date": day,
                "admitted_n": len(a),
                "control_n": len(c),
                "admitted_mean": round(am, 6),
                "control_mean": round(cm, 6),
                "diff": round(am - cm, 6),
            }
        )
    return {**edge_stats([float(r["diff"]) for r in per_day]), "per_day": per_day}


def build_exec_ledger(
    entries: list[dict[str, Any]],
    bars_by_code: dict[str, list[bcbars.Bar]],
    stages_by_date: dict[str, str],
) -> dict[str, Any]:
    """可执行口径台账 + 同日对照超额（``bars_by_code`` 须是全可投域行情）。"""
    calendar = sorted({b.biz_date for bars in bars_by_code.values() for b in bars})
    pos = {d: i for i, d in enumerate(calendar)}
    series = {code: _Series(bars) for code, bars in bars_by_code.items()}
    attrition = {
        s: 0
        for s in (
            STATUS_UNFILLABLE,
            STATUS_NO_FORWARD,
            STATUS_NO_LIMIT_INFO,
            STATUS_SELL_BLOCKED,
            "no_bars",
        )
    }
    rows: list[dict[str, Any]] = []
    adm_edge: dict[str, list[float]] = {}
    for e in entries:
        s = series.get(str(e["ts_code"]))
        if s is None:
            attrition["no_bars"] += 1
            continue
        day = str(e["biz_date"])
        rets: dict[str, float | None] = {}
        first_status = STATUS_OK
        for h in EXEC_HOLDS:
            ret, status = exec_return(s, calendar, pos, entry_iso=day, hold=h)
            rets[f"r{h}"] = ret
            if h == EXEC_HOLDS[0]:
                first_status = status
        if all(v is None for v in rets.values()):
            attrition[first_status] += 1
            continue
        ci = pos[day]
        rows.append({**e, **rets, "open_premium": _open_premium(s, calendar, ci, day)})
        edge_ret = rets.get(f"r{EDGE_HOLD}")
        if edge_ret is not None:
            adm_edge.setdefault(day, []).append(edge_ret)
    # 对照组：只在有准入样本的入池日计算（全可投域 × 入池日数，规模可控）
    ctrl_zt: dict[str, list[float]] = {}
    ctrl_all: dict[str, list[float]] = {}
    for s in series.values():
        for day in adm_edge:
            bar = s.get(day)
            if bar is None or not bar.valid:
                continue
            ret, _status = exec_return(s, calendar, pos, entry_iso=day, hold=EDGE_HOLD)
            if ret is None:
                continue
            ctrl_all.setdefault(day, []).append(ret)
            if bar.is_limit_up:
                ctrl_zt.setdefault(day, []).append(ret)
    out = aggregate_rows(rows, stages_by_date)
    out.update(
        {
            "rows": len(rows),
            "attrition": attrition,
            "edge": {
                "hold_days": EDGE_HOLD,
                "vs_limit_up": daily_edge(adm_edge, ctrl_zt),
                "vs_market": daily_edge(adm_edge, ctrl_all),
            },
        }
    )
    return out


def evaluate_exec_edge(edge: dict[str, Any], *, min_rows: int, rows: int) -> dict[str, Any]:
    """对照超额的机械判定：样本闸优先；95% 置信下限 > 0 才算达标。"""
    from my_trader_pkg.intel.bc.validate import VERDICT_FAIL, VERDICT_INSUFFICIENT, VERDICT_PASS

    out: dict[str, Any] = {}
    for key in ("vs_limit_up", "vs_market"):
        st = edge.get(key) or {}
        days = int(st.get("days") or 0)
        name = f"exec_edge_{key}"
        if days < EDGE_MIN_DAYS or rows < min_rows or st.get("ci_lo") is None:
            out[name] = {
                "verdict": VERDICT_INSUFFICIENT,
                "value": st.get("mean"),
                "days": days,
                "note": f"有效入池日 ≥ {EDGE_MIN_DAYS} 且逐笔样本 ≥ {min_rows} 才判定",
            }
            continue
        lo, hi = float(st["ci_lo"]), float(st["ci_hi"])
        verdict = VERDICT_PASS if lo > 0 else VERDICT_FAIL
        note = (
            "95% 置信下限 > 0，显著跑赢对照"
            if lo > 0
            else ("95% 置信上限 < 0，显著跑输对照" if hi < 0 else "置信区间跨 0，未显著跑赢对照")
        )
        out[name] = {
            "verdict": verdict,
            "value": float(st["mean"]),
            "ci_lo": lo,
            "ci_hi": hi,
            "days": days,
            "note": note,
        }
    return out


__all__ = [
    "EDGE_HOLD",
    "EDGE_MIN_DAYS",
    "EXEC_HOLDS",
    "FEES_ROUNDTRIP",
    "STATUS_NO_FORWARD",
    "STATUS_NO_LIMIT_INFO",
    "STATUS_OK",
    "STATUS_SELL_BLOCKED",
    "STATUS_UNFILLABLE",
    "agg_returns",
    "aggregate_rows",
    "build_exec_ledger",
    "daily_edge",
    "edge_stats",
    "evaluate_exec_edge",
    "exec_return",
]
