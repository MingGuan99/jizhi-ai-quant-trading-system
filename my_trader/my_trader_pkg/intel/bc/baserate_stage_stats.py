"""bc P2 基率校验 —— 纯函数统计层（SPEC 20260912 §3.4）。

职责: 只做「已备好的样本 → 读数」的确定性计算 —— 取值/归一化/格式化（``_f`` / ``_as_date`` /
``_norm_day`` / ``_pct``）、骨架分档与阈值键（``_banned`` / ``_board_bucket`` /
``_threshold_key``）、分布统计（``_finite`` / ``_stats`` / ``_ratio_stats`` / ``_share`` /
``_quintile_edges`` / ``_quintile_of``）、向量与小工具（``_rolling`` / ``_date_ratio`` /
``_ratio``），以及各基率项的 ``aggregate_*`` 聚合: B2 冰点分层与续冰率、B3 隔日溢价、
B4/B5 形态、B7 辨识度五分位、B8 副属性增量、B10 失灵窗口。

分层分工（本层是公共底层，只被 import，不反向 import 另两层）:
- ``baserate_stage_stats``（本模块）: 纯函数统计 + 三层共享常量（分档名 / 分层组名 / 阈值键口径）；
- ``baserate_stage_md``: 人读报告渲染（``render_md`` 及其表格骨架）；
- ``baserate_stage``: 取数与回放（``_fetch`` / ``_panel`` / ``_scan_*`` / ``run`` / CLI），
  并把本层与渲染层的名字显式再导出。

纪律: 本模块**无 IO、无 xtquant、无网络**；空样本一律显式留空（``_stats`` → ``{"count": 0}``、
比例类 → None），不编造 0、不补位、不做优劣判定（SPEC §3.4 只出数据不出结论）。
"""

from __future__ import annotations

import datetime as _dt
import math
from collections import defaultdict
from collections.abc import Iterable, Sequence
from typing import Any

import numpy as np

from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc import factors as bcfactors
from my_trader_pkg.intel.bc.bars import _to_float as _f
from my_trader_pkg.intel.pool_enums import STAGE_ORDER

# ---- 三层共享常量（取数回放层与人读渲染层共同消费，唯一权威在此）----
_NEW_LISTING_SKIP_DAYS = 60
_BANNED_TOKENS = ("ST", "退")
_ICE = bcenv.STAGE_ICE  # "冰点"（st 五档受控枚举，bc 侧只读引用）
_BOARD_BUCKETS: tuple[tuple[int, str], ...] = ((1, "1板"), (2, "2板"), (99, "≥3板"))
_QUINTILES = ("Q1", "Q2", "Q3", "Q4", "Q5")
_ICE_GROUPS = ("全部交易日", "非冰点日", "冰点第1日", "双冰点第2日", "三冰点及以上")
_PATTERN_KEYS = ("pullback", "rub_line", "n_shape")  # SPEC §3.4 B4/B5 点名项
_ACTIVE_LIMIT_DAYS = 10  # B4/B5 评估域: 近 N 日至少 1 次涨停（bc 战法活跃子集）
_FOCUS_MONTHS = ("2026-03", "2026-07")  # SPEC §12: 量化时代失效段（B10 点名）
_MIN_BUCKET_SAMPLES = 30  # 分档最小样本（低于此标注「样本不足」，不做显著性判定）


def _as_date(day: str) -> _dt.date:
    """``YYYYMMDD`` → ``date``（调用方保证格式）。"""
    return _dt.date(int(day[:4]), int(day[4:6]), int(day[6:8]))


def _norm_day(raw: Any) -> str:
    """帧索引值 → ``YYYYMMDD``（xtdata 索引形态不一的归一化，单一实现）。"""
    if isinstance(raw, (_dt.datetime, _dt.date)):
        return raw.strftime("%Y%m%d")
    return "".join(ch for ch in str(raw) if ch.isdigit())[:8]


def _pct(value: Any, digits: int = 4) -> str:
    """小数比例 → 百分数字符串（None/非法 → 「—」，不打印伪值）。"""
    x = _f(value)
    return "—" if not math.isfinite(x) else f"{x:.{digits}%}"


def _banned(name: str) -> bool:
    """E1: 名称含 ``ST`` / ``退``（当前名称近似历史，已知局限）。"""
    return any(tok in str(name or "").upper() for tok in _BANNED_TOKENS)


def _board_bucket(boards: int) -> str:
    """连板数 → 分档名（1 板 / 2 板 / ≥3 板）。

    ``boards`` 是 **1 基**（``consecutive_boards`` 首板 = 1），故用 ``<= upper`` 比较；
    原 ``< upper`` 会把首板标成「2板」、二板起标「≥3板」，「1板」档恒空（2026-09-12
    审计实测：74 交易日窗口 1 板 = 0 且每轮都报「B3 连板分档 1板 未产出」）。
    """
    for upper, label in _BOARD_BUCKETS:
        if int(boards) <= upper:
            return label
    return _BOARD_BUCKETS[-1][1]


def _threshold_key(prefix: str, threshold: float) -> str:
    """阈值 → 稳定键名（0.4 → ``prefix_040``）；键名由阈值派生，不写死字面量。"""
    return f"{prefix}_{float(threshold):.2f}".replace(".", "")


def _finite(values: Iterable[Any]) -> list[float]:
    """样本 → 有限值列表（None/NaN 剔除，不补 0）。"""
    return [x for x in (_f(v) for v in values) if math.isfinite(x)]


def _stats(values: Iterable[Any]) -> dict[str, Any]:
    """样本分布统计（空样本 → ``{"count": 0}``，不产出伪值）。"""
    arr: np.ndarray = np.asarray(_finite(values), dtype="float64")
    if arr.size == 0:
        return {"count": 0}
    q = np.percentile(arr, [10, 25, 75, 90])
    return {
        "count": int(arr.size),
        "mean": round(float(arr.mean()), 6),
        "median": round(float(np.median(arr)), 6),
        "std": round(float(arr.std(ddof=0)), 6),
        "win_rate": round(float((arr > 0).mean()), 6),
        "p10": round(float(q[0]), 6),
        "p25": round(float(q[1]), 6),
        "p75": round(float(q[2]), 6),
        "p90": round(float(q[3]), 6),
    }


def _ratio_stats(values: Iterable[Any], *, thresholds: Sequence[float] = ()) -> dict[str, Any]:
    """「每日一个比例」样本分布（日数 + 均值/中位/分位/极值 + 阈值达标占比）。"""
    arr: np.ndarray = np.asarray(_finite(values), dtype="float64")
    if arr.size == 0:
        return {"days": 0}
    out = {
        "days": int(arr.size),
        "mean": round(float(arr.mean()), 6),
        "median": round(float(np.median(arr)), 6),
        "p10": round(float(np.percentile(arr, 10)), 6),
        "p90": round(float(np.percentile(arr, 90)), 6),
        "min": round(float(arr.min()), 6),
        "max": round(float(arr.max()), 6),
    }
    for thr in thresholds:
        out[_threshold_key("share_ge", thr)] = round(float((arr >= float(thr)).mean()), 6)
    return out


def _share(values: Iterable[Any], floor: float) -> float | None:
    """占比（≥ ``floor`` 的样本比例）；空样本 → None（不编造 0%）。"""
    vals = _finite(values)
    return round(sum(1 for v in vals if v >= floor) / len(vals), 6) if vals else None


def _quintile_edges(scores: Iterable[Any]) -> tuple[float, ...] | None:
    """五分位边界（20/40/60/80 分位）；样本不足 → None（不分档，不凑数）。"""
    arr: np.ndarray = np.asarray(_finite(scores), dtype="float64")
    if arr.size < len(_QUINTILES):
        return None
    return tuple(float(x) for x in np.percentile(arr, [20, 40, 60, 80]))


def _quintile_of(score: Any, edges: Sequence[float] | None) -> str | None:
    """得分 → 五分位标签（``edges`` 为 None → None，表示不可分档）。"""
    value = _f(score)
    if edges is None or not math.isfinite(value):
        return None
    for quintile, edge in zip(_QUINTILES, edges, strict=False):
        if value < float(edge):
            return quintile
    return _QUINTILES[-1]


def _rolling(values: np.ndarray, window: int, *, mode: str) -> np.ndarray:
    """滑动窗口聚合（``mode`` ∈ {"sum","max"}）；窗口非法/样本不足 → 空数组。"""
    if window <= 0 or values.size < window:
        return np.zeros(0, dtype="int64")
    view = np.lib.stride_tricks.sliding_window_view(values, window)
    return (view.max(axis=1) if mode == "max" else view.sum(axis=1)).astype("int64")


def _date_ratio(numer: np.ndarray, denom: np.ndarray) -> np.ndarray:
    """逐元素比值（分母 ≤0 或结果非法 → NaN），不产生伪值。"""
    with np.errstate(divide="ignore", invalid="ignore"):
        out = np.divide(numer, denom, out=np.full(numer.shape, np.nan), where=denom > 0)
    return np.where(np.isfinite(out), out, np.nan)


def _three_day_returns(close: np.ndarray, positions: np.ndarray) -> np.ndarray:
    """逐起点的三日实际收益，四个收盘与连续交易日位置均须可用。"""
    valid = np.isfinite(close) & (close > 0) & (positions >= 0)
    steps = valid[:-1] & valid[1:] & (positions[1:] == positions[:-1] + 1)
    returns = _date_ratio(close[3:], close[:-3]) - 1.0
    return np.where(steps[:-2] & steps[1:-1] & steps[2:], returns, np.nan)


def _ratio(numer: float, denom: float) -> float | None:
    """标量比值 ``numer/denom − 1``（任一非法 / 分母 ≤0 → None）。"""
    a, b = _f(numer), _f(denom)
    if not (math.isfinite(a) and math.isfinite(b)) or b <= 0:
        return None
    out = a / b - 1.0
    return round(out, 6) if math.isfinite(out) else None


def _fill_event_returns(cd: dict[str, Any], ev: dict[str, Any], diag: dict[str, int]) -> None:
    """计算事件次日溢价、次日和三日收益及各自同窗的市场超额。"""
    i, n, positions = ev["idx"], cd["n"], cd["pos"]
    c0 = cd["aclose"][i]
    if i + 1 < n and int(positions[i + 1]) == int(positions[i]) + 1:
        ev["r_open_next"] = _ratio(cd["aopen"][i + 1], c0)
        ev["r1_next"] = _ratio(cd["aclose"][i + 1], c0)
    else:
        ev["r_open_next"] = ev["r1_next"] = None
        diag["event_no_next_bar"] += 1
    close3 = np.asarray(cd["aclose"][i : i + 4])
    r3_values = _three_day_returns(close3, np.asarray(positions[i : i + 4]))
    if r3_values.size and math.isfinite(r3_values[0]):
        ev["r3_next"] = round(float(r3_values[0]), 6)
    else:
        ev["r3_next"] = None
        diag["event_no_3rd_bar"] += 1
    mean_next = _f(ev.get("mean_next"))
    mean_next3 = _f(ev.get("mean_next3"))
    r1, r3 = ev["r1_next"], ev["r3_next"]
    ev["excess_r1"] = (
        round(r1 - mean_next, 6) if r1 is not None and math.isfinite(mean_next) else None
    )
    ev["excess_r3"] = (
        round(r3 - mean_next3, 6) if r3 is not None and math.isfinite(mean_next3) else None
    )
    if r3 is not None and ev["excess_r3"] is None:
        diag["event_no_3d_benchmark"] += 1


def aggregate_ice_days(
    day_rows: Sequence[dict[str, Any]], *, thresholds: Sequence[float] = ()
) -> dict[str, Any]:
    """B2: 冰点日分层（``_ICE_GROUPS``）→ 次日广度/指数收益分布；不做优劣判定。"""
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in day_rows:
        groups["全部交易日"].append(row)
        stage = row.get("stage")
        if stage is None:
            continue
        if stage != _ICE:
            groups["非冰点日"].append(row)
            continue
        streak = int(row.get("ice_streak") or 1)
        key = "冰点第1日" if streak == 1 else ("双冰点第2日" if streak == 2 else "三冰点及以上")
        groups[key].append(row)
    return {
        key: {
            "days": len(rows := groups.get(key) or []),
            "breadth_next": _ratio_stats(
                [r.get("breadth_next") for r in rows], thresholds=thresholds
            ),
            "index_ret_next": _stats([r.get("index_ret_next") for r in rows]),
            "breadth_same": _ratio_stats([r.get("breadth_same") for r in rows]),
        }
        for key in _ICE_GROUPS
    }


def aggregate_ice_continuation(day_rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """续冰实测率: P(次日仍冰点 | 冰点) 与 P(次日仍冰点 | 连续第 ≥2 日冰点)。

    对照 SPEC §3.2 引全典 §4.5 的「冰点后再冰点 ≈10% / 双冰点后再冰点 ≈1%」假设 —— 只报
    实测计数与比例，不宣称验证或证伪（P2 纪律）。
    """
    ice = [r for r in day_rows if r.get("stage") == _ICE]

    def _rate(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
        observed = [r["next_stage"] for r in rows if r.get("next_stage") in STAGE_ORDER]
        hit = observed.count(_ICE)
        return {
            "days": len(observed),
            "next_ice": hit,
            "rate": round(hit / len(observed), 6) if observed else None,
        }

    cohorts = {
        "after_ice_first_day": [r for r in ice if int(r.get("ice_streak") or 1) == 1],
        "after_double_or_more": [r for r in ice if int(r.get("ice_streak") or 1) >= 2],
    }
    return {
        "coverage": {
            "sessions": len(day_rows),
            "current_observed": sum(r.get("stage") in STAGE_ORDER for r in day_rows),
            "next_observed": sum(r.get("next_stage") in STAGE_ORDER for r in day_rows),
            "condition_days": {key: len(rows) for key, rows in cohorts.items()},
        },
        "ice_days_with_next": sum(r.get("next_stage") in STAGE_ORDER for r in ice),
        **{key: _rate(rows) for key, rows in cohorts.items()},
    }


def aggregate_fusing(
    ice_rows: Sequence[dict[str, Any]], *, window: int, up_min: float, recover_ratio: float
) -> dict[str, Any]:
    """B10: 冰点信号滚动窗口成功率（熔断阈值校准口径）。

    ``ice_rows`` = 冰点信号日（升序，含 ``date``/``breadth_next``）；输出按年、按月切段 + 滚动
    均值轨迹（= ``bc.env.evaluate_fusing`` 的实际输入序列），显式列出 ``_FOCUS_MONTHS`` 段。
    无信号月份照实记 0，不补位。
    """

    def _signal_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
        vals = _finite(r.get("breadth_next") for r in rows)
        if not vals:
            return {"signals": 0}
        return {
            "signals": len(vals),
            "mean_up_ratio": round(sum(vals) / len(vals), 6),
            "median_up_ratio": round(float(np.median(vals)), 6),
            "min_up_ratio": round(min(vals), 6),
            "max_up_ratio": round(max(vals), 6),
            _threshold_key("share_ge", up_min): round(
                sum(1 for v in vals if v >= up_min) / len(vals), 6
            ),
            _threshold_key("share_ge", recover_ratio): round(
                sum(1 for v in vals if v >= recover_ratio) / len(vals), 6
            ),
        }

    ordered = sorted(ice_rows, key=lambda r: r["date"])
    by_year: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_month: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in ordered:
        by_year[str(row["date"])[:4]].append(row)
        by_month[f"{row['date'][:4]}-{row['date'][4:6]}"].append(row)
    vals = _finite(r.get("breadth_next") for r in ordered)
    trace = []
    for i in range(max(0, len(vals) - window + 1)) if window > 0 else []:
        trace.append(
            {"end_index": i + window, "mean": round(sum(vals[i : i + window]) / window, 6)}
        )
    return {
        "window": int(window),
        "up_min": up_min,
        "recover_ratio": recover_ratio,
        "signals_total": len(vals),
        "by_year": {k: _signal_stats(v) for k, v in sorted(by_year.items())},
        "by_month": {k: _signal_stats(v) for k, v in sorted(by_month.items())},
        "focus_months": {m: _signal_stats(by_month.get(m) or []) for m in _FOCUS_MONTHS},
        "rolling": {
            "windows": len(trace),
            "below_up_min": sum(1 for t in trace if t["mean"] < up_min),
            "min_mean": min((t["mean"] for t in trace), default=None),
            "max_mean": max((t["mean"] for t in trace), default=None),
            "last_mean": trace[-1]["mean"] if trace else None,
            "trace": trace,
        },
    }


def _return_block(events: Sequence[dict[str, Any]], *, floor: float) -> dict[str, Any]:
    """单组事件的溢价/收益读数（事件数 + 各口径分布 + 开盘溢价达标占比）。"""
    opens = [e.get("r_open_next") for e in events]
    return {
        "events": len(events),
        "r_open_next": _stats(opens),
        "r1_next": _stats([e.get("r1_next") for e in events]),
        "r3_next": _stats([e.get("r3_next") for e in events]),
        _threshold_key("share_open_ge", floor): _share(opens, floor),
    }


def aggregate_premium(events: Sequence[dict[str, Any]], *, floor: float = 0.0) -> dict[str, Any]:
    """B3: 涨停股次日开盘溢价 → 全样本 + 连板分档 + 辨识度五分位分档。"""
    return {
        "premium_floor": float(floor),
        "all": _return_block(events, floor=floor),
        "by_board": {
            label: _return_block([e for e in events if e.get("board_bucket") == label], floor=floor)
            for _upper, label in _BOARD_BUCKETS
        },
        "by_recog_quintile": {
            q: _return_block([e for e in events if e.get("recog_q") == q], floor=floor)
            for q in _QUINTILES
        },
    }


def aggregate_recog_quintiles(
    events: Sequence[dict[str, Any]], *, edges: Sequence[float] | None
) -> dict[str, Any]:
    """B7: 辨识度五分位 → 次日/3 日收益与超额（基准 = 当日全市场等权均值）。"""
    return {
        "edges": list(edges) if edges else None,
        "by_quintile": {
            q: {
                "events": len(rows := [e for e in events if e.get("recog_q") == q]),
                "r1_next": _stats([e.get("r1_next") for e in rows]),
                "r3_next": _stats([e.get("r3_next") for e in rows]),
                "excess_r1": _stats([e.get("excess_r1") for e in rows]),
                "excess_r3": _stats([e.get("excess_r3") for e in rows]),
            }
            for q in _QUINTILES
        },
    }


def aggregate_bonus(
    events: Sequence[dict[str, Any]], *, keys: Sequence[str] = bcfactors.BONUS_KEYS
) -> dict[str, Any]:
    """B8: 逐副属性「命中 vs 未命中」次日收益差。

    仅**可算**该属性的事件进入两侧比较（``missing`` 中者不计入任一侧，计数落
    ``uncomputable``）；``delta_*`` = 命中侧 − 未命中侧（None = 有一侧无样本）。
    """
    out: dict[str, Any] = {}
    for key in keys:
        hit = [e for e in events if key in (e.get("bonus_hits") or ())]
        miss = [
            e
            for e in events
            if key not in (e.get("bonus_hits") or ()) and key not in (e.get("bonus_missing") or ())
        ]
        h, m = _stats([e.get("r1_next") for e in hit]), _stats([e.get("r1_next") for e in miss])
        both = bool(h.get("count")) and bool(m.get("count"))
        out[key] = {
            "hit": h,
            "miss": m,
            "uncomputable": sum(1 for e in events if key in (e.get("bonus_missing") or ())),
            "delta_mean": round(float(h["mean"]) - float(m["mean"]), 6) if both else None,
            "delta_median": round(float(h["median"]) - float(m["median"]), 6) if both else None,
        }
    return out


def aggregate_patterns(
    events: Sequence[dict[str, Any]], *, evaluated: dict[str, int] | None = None
) -> dict[str, Any]:
    """B4/B5: 逐形态触发后 1/3 日收益与胜率（附评估样本与触发率）。"""
    out: dict[str, Any] = {}
    for key in _PATTERN_KEYS:
        rows = [e for e in events if e.get("pattern") == key]
        n_eval = int((evaluated or {}).get(key) or 0)
        out[key] = {
            "evaluated": n_eval,
            "hits": len(rows),
            "hit_rate": round(len(rows) / n_eval, 6) if n_eval else None,
            "r1_next": _stats([e.get("r1_next") for e in rows]),
            "r3_next": _stats([e.get("r3_next") for e in rows]),
        }
    return out


__all__ = [
    "_ACTIVE_LIMIT_DAYS",
    "_BANNED_TOKENS",
    "_BOARD_BUCKETS",
    "_FOCUS_MONTHS",
    "_ICE",
    "_ICE_GROUPS",
    "_MIN_BUCKET_SAMPLES",
    "_NEW_LISTING_SKIP_DAYS",
    "_PATTERN_KEYS",
    "_QUINTILES",
    "_as_date",
    "_banned",
    "_board_bucket",
    "_date_ratio",
    "_f",
    "_finite",
    "_norm_day",
    "_pct",
    "_quintile_edges",
    "_quintile_of",
    "_ratio",
    "_ratio_stats",
    "_return_block",
    "_rolling",
    "_share",
    "_stats",
    "_threshold_key",
    "aggregate_bonus",
    "aggregate_fusing",
    "aggregate_ice_continuation",
    "aggregate_ice_days",
    "aggregate_patterns",
    "aggregate_premium",
    "aggregate_recog_quintiles",
]
