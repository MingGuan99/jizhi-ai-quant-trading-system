"""MSAS 验证报告 —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §9 (只读研究域).

2026-12-11 AUD-20261211-market-adaptive-r2 补齐的缺失核心功能 (原仓内零实现, §9 全部验收项
无测量入口, M5「§9 全过」无从判定):

- **§9.1 状态区分度**: 各 R 档后验 5/20 交易日指数收益分层 + r_eff 与后验收益的
  Spearman IC; walk-forward 三段同号且 |IC| > 0.03 才判「有区分度」;
- **§9.3 状态转移矩阵**: R 档与五面档位的一步转移计数/概率 + 状态持续期 (run
  length) 分布 —— 迟滞参数 (确认天数/驻留期) 与 U4 经验外标定的依据;
- **§9.5 快照连续率**: 窗口内应有交易日 vs 实有首版快照, 缺日清单 (≥98% 达标)。

纪律:
- **零行为**: 只读快照与行情, 不写任何状态; 结论只作 M5 裁决证据, 不自动放行;
- 评估的是**模型输出** (人工降档前的 ``r_eff_before_manual``), 人工覆盖不混入区分度;
- 后验收益按交易日序列前移 h 根 (不是自然日); 窗口未到期 → None (不拿半窗冒充);
- 纯函数与取数分离: 指数收盘经 ``daily_market_data.read_daily_frames``
  (``fill_data=False`` + time 列北京时区归一, 唯一候选链), 测试注入 ``closes``。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import numbers
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from typing import Any

from my_trader_pkg.intel.market_state import center
from my_trader_pkg.intel.market_state import constants as C

logger = logging.getLogger("intel.market_state.validation")

#: 区分度基准指数 (T 面同一权威指数, §5.1)
BENCHMARK_SYM = C.INDEX_SYM
HORIZONS = (5, 20)
#: §9.1 达标线: |IC| > 0.03 且 walk-forward 三段方向一致
IC_MIN_ABS = 0.03
WALK_FORWARD_SEGMENTS = 3
#: 区分度结论最少到期样本 (与 U4_MIN_HISTORY 同口径纪律: 样本不足不下结论)
MIN_MATURED = 60
#: §9.5 快照连续率达标线
CONTINUITY_MIN = 0.98
FACES = ("T", "E", "B", "F", "V")


# ---------------------------------------------------------------------------
# 纯函数
# ---------------------------------------------------------------------------


def transition_matrix(seq: Sequence[str | None]) -> dict[str, Any]:
    """一步转移计数/概率 (§9.3); None (缺失) 断开相邻对, 不伪造转移。"""
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    for a, b in zip(seq, seq[1:], strict=False):
        if a is None or b is None:
            continue
        counts[a][b] += 1
    labels = sorted({s for s in seq if s is not None})
    probs: dict[str, dict[str, float]] = {}
    for a, row in counts.items():
        total = sum(row.values())
        probs[a] = {b: round(n / total, 4) for b, n in sorted(row.items())}
    return {
        "labels": labels,
        "counts": {a: dict(sorted(row.items())) for a, row in sorted(counts.items())},
        "probs": dict(sorted(probs.items())),
        "n_transitions": sum(sum(r.values()) for r in counts.values()),
    }


def run_lengths(seq: Sequence[str | None]) -> dict[str, dict[str, Any]]:
    """状态持续期分布 (§9.3): 每档连续段的段数/均长/最长; None 断段。"""
    runs: dict[str, list[int]] = defaultdict(list)
    cur: str | None = None
    length = 0
    for s in [*seq, None]:
        if s is not None and s == cur:
            length += 1
            continue
        if cur is not None and length:
            runs[cur].append(length)
        cur, length = (s, 1) if s is not None else (None, 0)
    return {
        k: {"n_runs": len(v), "mean": round(sum(v) / len(v), 3), "max": max(v)}
        for k, v in sorted(runs.items())
    }


def snapshot_continuity(
    present: Iterable[_dt.date], sessions: Sequence[_dt.date]
) -> dict[str, Any]:
    """§9.5 快照连续率: 窗口交易日中有首版快照的占比 + 缺日清单。"""
    have = set(present)
    expected = list(sessions)
    missing = [d for d in expected if d not in have]
    n = len(expected)
    rate = (n - len(missing)) / n if n else None
    return {
        "expected": n,
        "present": n - len(missing),
        "rate": round(rate, 4) if rate is not None else None,
        "missing": [d.isoformat() for d in missing],
        "meets_98pct": bool(rate is not None and rate >= CONTINUITY_MIN),
    }


def forward_returns(
    closes: dict[_dt.date, float], dates: Iterable[_dt.date], horizon: int
) -> dict[_dt.date, float | None]:
    """后验 h 交易日收益: close[t+h]/close[t] − 1 (t 为该日在收盘序列中的位置)。

    快照日不在收盘序列 (指数当日无 bar) 或窗口未到期 → None。
    """
    days_sorted = sorted(d for d, c in closes.items() if isinstance(c, (int, float)) and c > 0)
    pos = {d: i for i, d in enumerate(days_sorted)}
    out: dict[_dt.date, float | None] = {}
    for d in dates:
        i = pos.get(d)
        if i is None or i + horizon >= len(days_sorted):
            out[d] = None
            continue
        out[d] = closes[days_sorted[i + horizon]] / closes[d] - 1.0
    return out


def _avg_ranks(xs: Sequence[float]) -> list[float]:
    seq_idx = sorted(range(len(xs)), key=lambda i: xs[i])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(seq_idx):
        j = i
        while j + 1 < len(seq_idx) and xs[seq_idx[j + 1]] == xs[seq_idx[i]]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[seq_idx[k]] = avg
        i = j + 1
    return ranks


def spearman_ic(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Spearman 秩相关 (并列取平均秩); 样本 <3 或任一侧零方差 → None。"""
    if len(xs) != len(ys) or len(xs) < 3:
        return None
    rx, ry = _avg_ranks(xs), _avg_ranks(ys)
    mx, my = sum(rx) / len(rx), sum(ry) / len(ry)
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry, strict=True))
    vx = sum((a - mx) ** 2 for a in rx)
    vy = sum((b - my) ** 2 for b in ry)
    if vx <= 0 or vy <= 0:
        return None
    return round(cov / math.sqrt(vx * vy), 4)


def _stable_ic(ic: float | None, seg_ics: Sequence[float | None]) -> bool:
    """§9.1 达标: |IC| > 0.03, 且 walk-forward 各段 IC 都可算、与全样本 IC 同号。"""
    if ic is None or abs(ic) <= IC_MIN_ABS or not seg_ics:
        return False
    return all(s is not None and s != 0 and (s > 0) == (ic > 0) for s in seg_ics)


def band_discrimination(
    records: Sequence[tuple[_dt.date, float]],
    closes: dict[_dt.date, float],
    *,
    horizons: Sequence[int] = HORIZONS,
) -> dict[str, Any]:
    """§9.1 区分度: R 档分层后验收益 + IC + walk-forward 三段稳定性。

    ``records`` = (快照日, 模型 r_eff) 升序; 档位由 ``center.r_band`` 唯一口径派生。
    """
    out: dict[str, Any] = {}
    dates = [d for d, _ in records]
    for h in horizons:
        fwd = forward_returns(closes, dates, h)
        matured: list[tuple[_dt.date, float, float]] = []
        for d, r in records:
            ret = fwd.get(d)
            if ret is not None:
                matured.append((d, float(r), float(ret)))
        by_band: dict[str, list[float]] = defaultdict(list)
        for _, r, ret in matured:
            by_band[center.r_band(r)].append(ret)
        bands = {
            b: {
                "n": len(v),
                "mean": round(sum(v) / len(v), 5),
                "neg_share": round(sum(1 for x in v if x < 0) / len(v), 4),
            }
            for b, v in sorted(by_band.items())
        }
        ic = spearman_ic([r for _, r, _ in matured], [x for _, _, x in matured])
        seg_ics: list[float | None] = []
        if matured:
            size = math.ceil(len(matured) / WALK_FORWARD_SEGMENTS)
            for k in range(WALK_FORWARD_SEGMENTS):
                seg = matured[k * size : (k + 1) * size]
                seg_ics.append(spearman_ic([r for _, r, _ in seg], [x for _, _, x in seg]))
        if len(matured) < MIN_MATURED:
            verdict = "insufficient"
        elif _stable_ic(ic, seg_ics):
            verdict = "discriminative"
        else:
            verdict = "not_discriminative"
        out[f"h{h}"] = {
            "n_matured": len(matured),
            "n_pending": len(records) - len(matured),
            "bands": bands,
            "ic": ic,
            "walk_forward_ic": seg_ics,
            "verdict": verdict,
        }
    return out


# ---------------------------------------------------------------------------
# 装配 (只读)
# ---------------------------------------------------------------------------


def _model_r_eff(snapshot: dict[str, Any]) -> float | None:
    """模型输出 r_eff (人工降档前); 非有限 → None。"""
    r = snapshot.get("R") or {}
    v = r.get("r_eff_before_manual", r.get("r_eff"))
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
        return None
    return float(v)


def _load_benchmark_closes(start: _dt.date) -> dict[_dt.date, float]:
    """基准指数日收盘 {北京交易日: close} (read_daily_frames 唯一日线读口)。"""
    from xtquant import xtdata

    from my_trader_pkg.intel.daily_market_data import read_daily_frames

    frames = read_daily_frames(
        xtdata,
        ["time", "close"],
        [BENCHMARK_SYM],
        start_time=start.strftime("%Y%m%d"),
        end_time="",
        fill_data=False,
    )
    df = frames.get(BENCHMARK_SYM)
    out: dict[_dt.date, float] = {}
    if df is None or len(df) == 0:
        return out
    # 日期只认 time 列 (UTC 毫秒) 换算的北京交易日; 索引标签随宿主时区生成,
    # 美东宿主恒早一天 (同 F-01)。time 缺失/坏值 → 不出读数, 不拿索引凑。
    from my_trader_pkg.market.xtdata_bar_dates import normalize_daily_trade_dates

    try:
        days = normalize_daily_trade_dates(df, context=f"验证基准[{BENCHMARK_SYM}]")
    except (ValueError, TypeError, KeyError) as exc:
        logger.warning("验证基准 %s 交易日无法从 time 列确定, 不出收盘读数: %r", BENCHMARK_SYM, exc)
        return out
    for day, close in zip(days, df["close"].tolist(), strict=True):
        if isinstance(close, numbers.Real) and not isinstance(close, bool):
            value = float(close)
            if math.isfinite(value) and value > 0:
                out[day] = value
    return out


def _sessions_between(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    from my_trader_pkg.market.trading_session import is_trading_day

    out: list[_dt.date] = []
    d = start
    while d <= end:
        if is_trading_day(d):
            out.append(d)
        d += _dt.timedelta(days=1)
    return out


def build_validation_report(
    cfg: Any,
    *,
    since: _dt.date | None = None,
    until: _dt.date | None = None,
    closes_loader: Callable[[_dt.date], dict[_dt.date, float]] | None = None,
    sessions_fn: Callable[[_dt.date, _dt.date], list[_dt.date]] | None = None,
) -> dict[str, Any]:
    """§9.1/§9.3/§9.5 只读验证报告 (CLI ``--validation``)。"""
    from my_trader_pkg.intel.market_state import store
    from my_trader_pkg.intel.source_registry import business_day

    upper = (until or business_day()) + _dt.timedelta(days=1)
    states = store.read_history_states(cfg, before=upper, limit=100000)
    if since is not None:
        states = [s for s in states if str(s.get("date") or "") >= since.isoformat()]
    report: dict[str, Any] = {
        "spec": "§9.1 区分度 / §9.3 转移矩阵与持续期 / §9.5 快照连续率",
        "n_snapshots": len(states),
        "since": since.isoformat() if since else None,
        "benchmark": BENCHMARK_SYM,
        "zero_behavior": True,
    }
    if not states:
        report["status"] = "no_snapshots"
        return report
    dates = [_dt.date.fromisoformat(s["date"]) for s in states]
    r_stage_seq = [(s.get("R") or {}).get("stage") for s in states]
    report["transition"] = {
        "R": transition_matrix(r_stage_seq),
        "faces": {
            f: transition_matrix(
                [((s.get("faces") or {}).get(f) or {}).get("stage") for s in states]
            )
            for f in FACES
        },
        "note": "相邻**快照**转移; 快照断档日不补, 连续性见 continuity",
    }
    report["persistence"] = {
        "R": run_lengths(r_stage_seq),
        "u_state": run_lengths([(s.get("uncertainty") or {}).get("u_state") for s in states]),
    }
    report["chaos_share"] = dict(
        Counter((s.get("uncertainty") or {}).get("u_state") or "?" for s in states)
    )
    sessions = (sessions_fn or _sessions_between)(dates[0], dates[-1])
    report["continuity"] = snapshot_continuity(dates, sessions)
    records = [
        (d, r) for d, s in zip(dates, states, strict=True) if (r := _model_r_eff(s)) is not None
    ]
    try:
        closes = (closes_loader or _load_benchmark_closes)(dates[0])
    except Exception as exc:  # 取数失败 = 区分度不可测, 不冒充「无区分度」
        logger.warning("MSAS 验证: 基准指数收盘不可读: %r", exc)
        report["discrimination"] = {"status": "unavailable", "reason": repr(exc)}
    else:
        report["discrimination"] = (
            band_discrimination(records, closes)
            if closes
            else {"status": "unavailable", "reason": "benchmark_closes_empty"}
        )
    report["status"] = "ok"
    return report


__all__ = [
    "BENCHMARK_SYM",
    "HORIZONS",
    "band_discrimination",
    "build_validation_report",
    "forward_returns",
    "run_lengths",
    "snapshot_continuity",
    "spearman_ic",
    "transition_matrix",
]
