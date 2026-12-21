"""集合竞价池 P3 验证标定期回测 (SPEC 20260907 v1.1 §11.3 / §11.5).

P3-a 增益验证: 实验组 (竞价涨幅前 N ∩ W=2 情报命中, 可投性闸后) vs
对照组 1 (同涨幅无情报) / 对照组 2 (有情报无竞价确认) vs 基线,
开盘买入口径的当日 / T+1 / T+3 收益, 同日配对 (消除日历效应).

P3-c 竞价量比: 情报命中票按竞价量比分层 (近 5 交易日同时段均量),
对比各层收益, 回测先行 (有效则作为确认条件叠加项, 无效则证伪留档).

P7 阈值校准 (§12.6.3): 初选候选 (双入口并集) 逐票计算 catalyst score
三元组 (E1/E2/E3) × 未来 3 日超额收益 (开盘买入 ret_t3), 分位数扫描
catalyst_threshold 最优档 + 单通道/多通道权重敏感度 (--calibrate).

数据源 (本地行情回放；SDK 只读连接取得全市场名单，不下载、不下单):
- intel.sqlite documents: 窗口情报命中重建 (单一权威源 auction_rank._window_docs)
- intel.sqlite universe_snapshots: 可投性闸历史回放 (2026-07-21 起)
- xtdata 本地 1d (open/close, 全市场): 竞价排名重建 + 收益，缺行情显式失败/降级
- xtdata 本地 1m (volume): P3-c 竞价量比，覆盖由实际输入决定

用法: python -m my_trader_pkg.intel.call_auction_p3a_backtest
        [--end YYYYMMDD] [--days N] [--with-volume-ratio] [--calibrate]

报告落 data/intel/reports/call_auction_p3a_gain_report_<end>.md;
样本日数不足 20 的时段按 §11.3 诚实不结论。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
import statistics
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pandas as pd

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.market.trading_session import previous_trading_day
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.call_auction_p3a")

# 裁决阈值 (§11.3): 样本日数下限, 不足则诚实不结论
_MIN_SAMPLE_DAYS = 20
# P3-c 量比分层界
_VR_TIERS = ((2.0, "2x-5x"), (5.0, ">=5x"))

_REPORT_FIELDS = ("ret_d", "ret_t1", "ret_t3")

# P7 阈值校准 (§12.6.3): 阈值扫描档位与样本量下限
_CALIB_THRESHOLDS = (0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.9)
_CALIB_MIN_SAMPLES = 10


def daily_intel_hits(db_path: Path | str, day: _dt.date, window_days: int = 2) -> set[str]:
    """窗口情报命中码集: [day-window_days+1 交易日, day] 利好非噪音文档 symbols.

    与中级池同源 (auction_rank._window_docs 单一权威源别名口径).
    """
    from my_trader_pkg.intel.auction_rank import _window_docs

    days: list[str] = [day.isoformat()]
    d = day
    for _ in range(window_days - 1):
        d = previous_trading_day(d)
        days.append(d.isoformat())
    # R3-09 修复 (2026-09-14, 三轮审计 S2): 回测在盘后重放, T 日盘中/盘后文档在
    # 09:25 决策时点并不存在 —— 原实现只按 publish_date **日粒度**取窗口, 前视混入
    # T 日 09:25 之后发布的文档 (实证差集达命中码 24–25%)。加时刻上界。
    return set(_window_docs(db_path, (days[-1], days[0]), before=f"{day.isoformat()}T09:25:00"))


def catalyst_day_series(
    db_path: Path | str,
    day: _dt.date,
    codes: set[str] | list[str],
    *,
    extract_fn: Any | None = None,
    heat_floor: float | None = None,
) -> dict[str, dict[str, float]]:
    """单日逐票 catalyst score 三元组 (SPEC 20260907 v1.3 §12.3, P7 校准复用).

    E1 = 窗口 documents 利好命中 (单一权威源 auction_rank._window_docs, 1.0);
    E2/E3 复用 catalyst_mapper 评分函数 (权威评分表);
    score = max(E1, E2, E3)。us_map 豁免历史不可重建, 回测口径不含
    (与 build_day_groups 口径声明一致)。返回 {code: {e1, e2, e3, score}}。
    """
    from my_trader_pkg.intel.auction_rank import _window_docs
    from my_trader_pkg.intel.catalyst_mapper import e2_score_many, e3_score_many

    codes_plain = {str(c).split(".")[0] for c in codes}
    if heat_floor is None:
        from my_trader_pkg.intel.call_auction_pool import _DEFAULT_THEME_HEAT_FLOOR

        heat_floor = _DEFAULT_THEME_HEAT_FLOOR
    prev = previous_trading_day(day)
    window = (prev.isoformat(), day.isoformat())
    # R3-09: 校准与回测同源同口径, 一并加 T 日 09:25 时刻上界 (防前视)。
    docs_idx = _window_docs(db_path, window, before=f"{day.isoformat()}T09:25:00")
    # F-06 (20261003 审计 B03): E2/E3 通道与 E1 同源同口径补 PIT 上界 ——
    # 原实现只封了 E1 通道 (E2 以日粒度 publish_date 混入 09:25 后发布的文档,
    # E3 读当日 heat, 而 intensity 批约 15:50 才落盘), 被 E1 上界挡住的票
    # 分数经 E2/E3 旁路原样抬回 (上界只封了三分之一通道)。E2 加同一 09:25
    # 时界; E3 排除决策日 heat 行 (只用 T-1 及以前, 实盘 09:25 当日行本就
    # 缺席), 与 E1 的 R3-09 语义对齐。
    e2_idx = e2_score_many(
        db_path,
        window,
        extract_fn or (lambda t, c="": []),
        before=f"{day.isoformat()}T09:25:00",
    )
    e3_idx = e3_score_many(
        db_path, codes_plain, day, heat_floor=heat_floor, exclude_day=day.isoformat()
    )
    out: dict[str, dict[str, float]] = {}
    for code in codes_plain:
        e1 = 1.0 if docs_idx.get(code) else 0.0
        e2 = e2_idx.get(code, (0.0, []))[0]
        e3 = e3_idx.get(code, (0.0, None))[0]
        score = max(e1, e2, e3)
        out[code] = {"e1": e1, "e2": e2, "e3": e3, "score": round(score, 2)}
    return out


def investable_codes(db_path: Path | str, day: _dt.date) -> set[str]:
    """当日可投域 (universe_snapshots in_investable=1 历史回放)."""
    from my_trader_pkg.intel.store import read_only_rows

    rows = read_only_rows(
        db_path,
        "select code from universe_snapshots where biz_date=? and in_investable=1",
        (day.isoformat(),),
    )
    return {str(r[0]).split(".")[0] for r in rows}


def rank_pct_series(day_df: pd.DataFrame) -> pd.Series:
    """单日全市场开盘涨幅: (open / 昨收 - 1) * 100, 剔除无效 (停牌/新股)."""
    df = day_df.copy()
    df["_prev_close"] = df["close"].shift(1)
    ok = (df["open"] > 0) & (df["_prev_close"] > 0)
    pct = ((df["open"] / df["_prev_close"] - 1.0) * 100.0)[ok]
    pct.name = "pct"
    return pct


def build_day_groups(
    *,
    hits: set[str],
    investable: set[str],
    pct: pd.Series,
    top_n: int = 300,
    confirm_pct: float = 1.0,
) -> dict[str, list[str]]:
    """单日四组划分 (§11.3): 实验组 / 对照 1 / 对照 2 / 基线.

    实验组 = topN ∩ 情报命中 ∩ 可投 (中级池口径, us_map 豁免未回放——历史
    活跃态不可重建, 报告口径声明近似);
    对照 1 = topN ∩ 可投 - 情报命中 (同涨幅无情报);
    对照 2 = 情报命中 ∩ 可投 - 高开≥confirm_pct (有情报无竞价确认);
    基线 = 当日全部可投票.
    """
    # 生产口径: 全市场涨幅排序前 top_n (未过闸), 实验/对照再 ∩ 可投域
    top_codes = {c for c in pct.sort_values(ascending=False).head(top_n).index}
    top_investable = top_codes & investable
    hit_ok = {c for c in hits if c in investable and c in pct.index}
    confirmed = {c for c in hit_ok if float(pct[c]) >= confirm_pct}
    experiment = sorted(top_investable & hit_ok)
    control1 = sorted(top_investable - hit_ok)
    control2 = sorted(hit_ok - confirmed)
    baseline = sorted(investable)
    return {
        "experiment": experiment,
        "control1": control1,
        "control2": control2,
        "baseline": baseline,
    }


def group_returns(
    kline_by_code: dict[str, pd.DataFrame],
    codes: list[str],
    day: _dt.date,
) -> dict[str, list[float]]:
    """开盘买入口径收益: D.close/D.open-1, D+1.close/D.open-1, D+3.close/D.open-1.

    以 1d 序列自身的交易日序做 shift (停牌日跳过的收益口径为
    复牌后首个 close 计价, 报告注明近似).
    """
    out: dict[str, list[float]] = {k: [] for k in _REPORT_FIELDS}
    for code in codes:
        df = kline_by_code.get(code)
        if df is None or len(df) < 2:
            continue
        s = df.reset_index(drop=True)
        # 定位当日行 (1d 序列按时间升序)
        idx = s.index[s["time"].str.startswith(day.strftime("%Y%m%d"))]
        if len(idx) == 0:
            continue
        i = int(idx[0])
        op = float(s.at[i, "open"])
        if not (op > 0):  # NaN 防御: NaN<=0 为 False 会放行, not(x>0) 连 NaN 一起挡
            continue
        closes = s["close"]
        for field, shift in (("ret_d", 0), ("ret_t1", 1), ("ret_t3", 3)):
            if i + shift >= len(closes):
                continue
            c = float(closes.iloc[i + shift])
            if not (c > 0):  # NaN 透传会炸下游 json.dumps(allow_nan=False) 整批落盘
                continue
            out[field].append(c / op - 1.0)
    return out


def paired_summary(
    day_means: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """同日配对统计: 各组日均序列的中位/均值/胜率 + 实验组相对各组的同日差值."""
    out: dict[str, Any] = {"groups": {}, "paired": {}}
    for field in _REPORT_FIELDS:
        for gname, rows in day_means.items():
            vals = [r[field] for r in rows if r.get(field) is not None]
            if not vals:
                out["groups"].setdefault(gname, {})[field] = {
                    "n_days": 0,
                    "median": None,
                    "mean": None,
                    "win_rate": None,
                }
                continue
            out["groups"].setdefault(gname, {})[field] = {
                "n_days": len(vals),
                "median": round(statistics.median(vals), 4),
                "mean": round(statistics.fmean(vals), 4),
                "win_rate": round(sum(1 for v in vals if v > 0) / len(vals), 4),
            }
        # 实验组 vs 各组同日差值 (按日期配对)
        exp = {
            r["day"]: r[field] for r in day_means.get("experiment", []) if r.get(field) is not None
        }
        for gname in ("control1", "control2", "baseline"):
            diffs = [
                exp[r["day"]] - r[field]
                for r in day_means.get(gname, [])
                if r.get(field) is not None and r["day"] in exp
            ]
            if not diffs:
                out["paired"].setdefault(gname, {})[field] = {
                    "n_days": 0,
                    "median": None,
                    "mean": None,
                    "pos_ratio": None,
                }
                continue
            out["paired"].setdefault(gname, {})[field] = {
                "n_days": len(diffs),
                "median": round(statistics.median(diffs), 4),
                "mean": round(statistics.fmean(diffs), 4),
                "pos_ratio": round(sum(1 for v in diffs if v > 0) / len(diffs), 4),
            }
    return out


def auction_volume_ratio(
    minute_by_code: dict[str, pd.DataFrame],
    code: str,
    day: _dt.date,
    window_days: int = 5,
) -> tuple[float, int]:
    """竞价量比: 当日首根 1m bar 成交量 / 近 window_days 交易日同 bar 均值.

    返回 (ratio, 有效样本数); 当日无竞价量或基期全空 → (0.0, 0).
    首根 bar 定位: time 落在 09:20-09:35 且 volume>0 的第一根.
    """
    df = minute_by_code.get(code)
    if df is None:
        return 0.0, 0

    def _first_vol(sub: pd.DataFrame) -> float | None:
        m = sub[
            (sub["time"].str.slice(9, 14) >= "09:20")
            & (sub["time"].str.slice(9, 14) <= "09:35")
            & (sub["volume"] > 0)
        ]
        return float(m.iloc[0]["volume"]) if len(m) else None

    days: list[_dt.date] = [day]
    d = day
    for _ in range(window_days):
        d = previous_trading_day(d)
        days.append(d)

    vols: list[float] = []
    for k, dd in enumerate(days):
        sub = df[df["time"].str.startswith(dd.strftime("%Y%m%d"))]
        if len(sub) == 0:
            if k == 0:
                return 0.0, 0  # 当日无 1m → 无法确认
            continue
        v = _first_vol(sub)
        if v is not None:
            vols.append(v)
        elif k == 0:
            return 0.0, 0
    if len(vols) < 2:
        return 0.0, 0
    base = statistics.fmean(vols[1:])
    return (vols[0] / base if base > 0 else 0.0), len(vols) - 1


def volume_ratio_tiers(ratio: float) -> str:
    """量比分层: <2x / 2x-5x / >=5x (§11.5)."""
    if ratio >= 5.0:
        return ">=5x"
    if ratio >= 2.0:
        return "2x-5x"
    return "<2x"


def _norm_time_col(df: pd.DataFrame, period: str) -> pd.DataFrame:
    """统一 time 列 → 'YYYYMMDD HH:MM:SS' 文本 (QMT 本地口径按周期分型).

    - 1d: time 为毫秒 epoch, 且标在「交易日 - 1 天 16:00」(本机实证) → +1 天对齐;
    - 1m: 双形态自适应 —— 回补历史文件为整数 YYYYMMDDHHMMSS
      (20260907093100 = 09-07 09:31), 当日实时录制为毫秒 epoch (~1.7e12),
      按首值量级判别。
    """
    out = df.reset_index(drop=True)
    if "time" not in out.columns:
        out = out.reset_index(names="time").copy()
    if period == "1d":
        # 毫秒 epoch (UTC 表盘, 交易日-1 天 16:00) → +1 天对齐交易日
        ts = pd.to_datetime(out["time"], unit="ms") + pd.Timedelta(days=1)
    elif float(out["time"].iloc[0]) > 5e12:
        # 整数 YYYYMMDDHHMMSS (~2.0e13, 14 位) 已是东八区钟表时间
        ts = pd.to_datetime(out["time"].astype(str), format="%Y%m%d%H%M%S")
    else:
        # 毫秒 epoch (~1.7e12, 13 位, UTC 表盘) → +8h 转东八区钟表 (无夏令时恒稳)
        ts = pd.to_datetime(out["time"], unit="ms") + pd.Timedelta(hours=8)
    out["time"] = ts.dt.strftime("%Y%m%d %H:%M:%S")
    return out


def _load_1d(codes: list[str], start: str, end: str, data_dir: str) -> dict[str, pd.DataFrame]:
    """本地 1d 全市场批量载入 (open/close/time)."""
    from xtquant import xtdata

    out: dict[str, pd.DataFrame] = {}
    for i in range(0, len(codes), 800):
        try:
            # fill_data=False：填充柱把停牌日补齐成 open=前收 的平价假 bar，
            # `_day_open_pct` 的「op<=0 即停牌剔除」守卫失效，停牌日会以 ≈0% 混入排名。
            res = xtdata.get_local_data(
                ["open", "close", "time"],
                codes[i : i + 800],
                "1d",
                start,
                end,
                -1,
                data_dir=data_dir,
                fill_data=False,
            )
        except Exception as e:
            raise RuntimeError("1d 批量载入失败，禁止以缺失行情完成采样") from e
        if not isinstance(res, dict):
            raise ValueError("1d SDK 返回必须为代码到DataFrame的映射")
        for code, df in res.items():
            if df is not None and len(df):
                if not isinstance(df, pd.DataFrame) or not {"open", "close", "time"} <= set(
                    df.columns
                ):
                    raise ValueError(f"1d SDK 行情字段缺失：{code}")
                out[code.split(".")[0]] = _norm_time_col(df, "1d")
    return out


def _load_1m(codes: list[str], start: str, end: str, data_dir: str) -> dict[str, pd.DataFrame]:
    """本地 1m 载入 (volume/time), 仅情报命中域 (控制体积)."""
    from xtquant import xtdata

    out: dict[str, pd.DataFrame] = {}
    for i in range(0, len(codes), 800):
        try:
            # fill_data=False：合成柱 volume=0 把「该日无 bar」与「当日停牌」抹平，
            # 竞价量比的「近 5 日同时段均量」分母失去真实日期判据（本处无日期守卫）。
            res = xtdata.get_local_data(
                ["volume", "time"],
                codes[i : i + 800],
                "1m",
                start,
                end,
                -1,
                data_dir=data_dir,
                fill_data=False,
            )
        except Exception as e:
            raise RuntimeError("1m 批量载入失败，禁止以缺失行情完成量比采样") from e
        if not isinstance(res, dict):
            raise ValueError("1m SDK 返回必须为代码到DataFrame的映射")
        for code, df in res.items():
            if df is not None and len(df):
                if not isinstance(df, pd.DataFrame) or not {"volume", "time"} <= set(df.columns):
                    raise ValueError(f"1m SDK 行情字段缺失：{code}")
                out[code.split(".")[0]] = _norm_time_col(df, "1m")
    return out


def _prepare_backtest_env(
    cfg: IntelConfig, end: _dt.date, days: int = 0, *, data_dir: str = ""
) -> dict[str, Any]:
    """P3-a/P7 共用回测前置: 目录解析 + 交易日序列 + 1d 行情 + 情报/可投映射."""
    from my_trader_pkg.adapters.xtquant.xtdata_history import resolve_datadir_candidates
    from my_trader_pkg.intel.store import read_only_rows

    if days < 0:
        raise ValueError("days 必须非负；0 表示全部可回放历史")
    dates = read_only_rows(
        cfg.db_path,
        "select (select min(biz_date) from universe_snapshots), "
        "(select min(publish_date) from documents)",
    )[0]
    if not dates[0] or not dates[1]:
        raise ValueError("输入缺失：可投域快照或情报历史为空")
    window_start = max(_dt.date.fromisoformat(dates[0]), _dt.date.fromisoformat(dates[1]))
    if end < window_start:
        raise ValueError("评估日早于共同历史起点")
    trading_days: list[_dt.date] = []
    d = end
    while d >= window_start and (days == 0 or len(trading_days) < days):
        trading_days.append(d)
        d = previous_trading_day(d)
    trading_days.reverse()
    snapshot_days = {
        row[0]
        for row in read_only_rows(
            cfg.db_path,
            "select distinct biz_date from universe_snapshots where biz_date between ? and ?",
            (trading_days[0].isoformat(), end.isoformat()),
        )
    }
    missing = [d.isoformat() for d in trading_days if d.isoformat() not in snapshot_days]
    if missing:
        raise ValueError(f"输入缺失：可投域快照日期 {missing}")
    # sector 全市场对照仍沿用 SDK 权威名单；只读会话，不下载、不下单。
    from xtquant import xtdata

    xtdata.connect()
    codes = list(xtdata.get_stock_list_in_sector("沪深A股"))
    if not codes:
        raise ValueError("输入缺失：SDK 沪深A股名单为空")
    if data_dir:
        if not Path(data_dir).is_dir():
            raise ValueError("显式本地行情目录不存在")
        dirs = [data_dir]
    else:
        dirs = resolve_datadir_candidates()
    if not dirs:
        raise RuntimeError("无可用 xtdata 本地数据目录")
    use_dir = dirs[0]

    # 首个评估日也需前收：只扩行情读区间一交易日，不改变共同评估起点或days。
    price_start = previous_trading_day(window_start)
    kline = _load_1d(codes, price_start.strftime("%Y%m%d"), end.strftime("%Y%m%d"), use_dir)
    hits_by_day = {d: daily_intel_hits(cfg.db_path, d) for d in trading_days}
    invest_by_day = {d: investable_codes(cfg.db_path, d) for d in trading_days}
    return {
        "use_dir": use_dir,
        "window_start": window_start,
        "trading_days": trading_days,
        "codes": codes,
        "kline": kline,
        "hits_by_day": hits_by_day,
        "invest_by_day": invest_by_day,
    }


def _day_open_pct(kline: dict[str, pd.DataFrame], day: _dt.date) -> dict[str, float]:
    """单日全市场开盘涨幅映射 {code: pct%} (P3-a/P7 共用, 口径同 run_backtest)."""
    day_str = day.strftime("%Y%m%d")
    pct_by_code: dict[str, float] = {}
    for code, df in kline.items():
        s = df.reset_index(drop=True)
        idx = s.index[s["time"].str.startswith(day_str)]
        if len(idx) == 0:
            continue
        i = int(idx[0])
        if i < 1:
            continue
        op = float(s.at[i, "open"])
        prev = float(s.at[i - 1, "close"])
        if not math.isfinite(op) or not math.isfinite(prev) or op <= 0 or prev <= 0:
            continue
        pct_by_code[code] = (op / prev - 1.0) * 100.0
    return pct_by_code


def run_backtest(
    cfg: IntelConfig,
    end: _dt.date,
    days: int = 0,
    *,
    with_volume_ratio: bool = False,
    data_dir: str = "",
) -> dict[str, Any]:
    """P3-a (含 P3-c 可选) 全量回算, 返回结果 dict (供渲染报告)."""
    env = _prepare_backtest_env(cfg, end, days, data_dir=data_dir)
    use_dir = env["use_dir"]
    window_start = env["window_start"]
    trading_days = env["trading_days"]
    codes = env["codes"]
    kline = env["kline"]
    hits_by_day = env["hits_by_day"]
    invest_by_day = env["invest_by_day"]

    day_means: dict[str, list[dict[str, Any]]] = {
        g: [] for g in ("experiment", "control1", "control2", "baseline")
    }
    vr_rows: list[dict[str, Any]] = []
    skipped_days: list[str] = []
    vr_need: set[str] = set()
    vr_by_day: dict[str, list[str]] = {}

    for day in trading_days:
        day_str = day.strftime("%Y%m%d")
        pct_by_code = _day_open_pct(kline, day)
        if len(pct_by_code) < 300:
            skipped_days.append(f"{day_str}(有效行情不足300)")
            continue
        pct = pd.Series(pct_by_code, name="pct")
        groups = build_day_groups(
            hits=hits_by_day[day],
            investable=invest_by_day[day],
            pct=pct,
        )
        if not groups["experiment"]:
            continue  # 中级池口径空日: 该日不计入样本 (无配对对象)
        for gname in ("experiment", "control1", "control2", "baseline"):
            rets = group_returns(kline, groups[gname], day)
            day_means[gname].append(
                {
                    "day": day_str,
                    **{f: (statistics.fmean(vals) if vals else None) for f, vals in rets.items()},
                }
            )

        if with_volume_ratio:
            codes_need = set(groups["experiment"]) | set(groups["control2"])
            vr_need |= codes_need
            vr_by_day[day_str] = sorted(codes_need)

    if with_volume_ratio and vr_need:
        # get_local_data 需带交易所后缀码; 裸码 → 全称码映射自 sector 清单
        code_full = {c.split(".")[0]: c for c in codes}
        minute = _load_1m(
            [code_full.get(c, c) for c in sorted(vr_need)],
            window_start.strftime("%Y%m%d"),
            end.strftime("%Y%m%d"),
            use_dir,
        )
        if not minute:
            raise RuntimeError("输入缺失：量比所需分钟行情全部缺失")
        for day_str, codes_list in vr_by_day.items():
            day = _dt.date.fromisoformat(day_str)
            for code in codes_list:
                ratio, n = auction_volume_ratio(minute, code, day)
                if n == 0:
                    continue
                rets = group_returns(kline, [code], day)
                vr_rows.append(
                    {
                        "day": day_str,
                        "code": code,
                        "tier": volume_ratio_tiers(ratio),
                        "ratio": round(ratio, 2),
                        **{k: (v[0] if v else None) for k, v in rets.items()},
                    }
                )

    summary = paired_summary(day_means)
    exp_days = summary["groups"].get("experiment", {}).get("ret_d", {}).get("n_days", 0)
    if len(skipped_days) == len(trading_days):
        raise RuntimeError("输入缺失：全部交易日有效行情不足300，未完成采样")
    return {
        "status": "degraded" if skipped_days else "complete",
        "end": end.isoformat(),
        "window_start": window_start.isoformat(),
        "trading_days": len(trading_days),
        "sample_days": exp_days,
        "data_dir": use_dir,
        "skipped_days": skipped_days,
        "groups": summary["groups"],
        "paired": summary["paired"],
        "volume_ratio": _volume_ratio_summary(vr_rows) if vr_rows else None,
    }


def _volume_ratio_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    tiers: dict[str, list[dict[str, Any]]] = {"<2x": [], "2x-5x": [], ">=5x": []}
    for r in rows:
        tiers[r["tier"]].append(r)
    out: dict[str, Any] = {"n_rows": len(rows), "tiers": {}}
    for tier, items in tiers.items():
        if not items:
            continue
        stat: dict[str, Any] = {"n": len(items)}
        for field in _REPORT_FIELDS:
            vals = [r[field] for r in items if r.get(field) is not None]
            stat[field] = {
                "n": len(vals),
                "mean": round(statistics.fmean(vals), 4) if vals else None,
                "median": round(statistics.median(vals), 4) if vals else None,
            }
        out["tiers"][tier] = stat
    return out


def calibrate_threshold(
    rows: list[dict[str, Any]],
    *,
    thresholds: tuple[float, ...] = _CALIB_THRESHOLDS,
    min_samples: int = _CALIB_MIN_SAMPLES,
) -> dict[str, Any]:
    """P7 阈值扫描 (§12.6.3): 按未来 3 日收益 (开盘买入 ret_t3) 与 score 分层.

    每档统计 score≥threshold 组的平均 ret_t3、超额 (组均值 - 全体均值)、
    样本量、胜率; 最优档 = 超额最高且样本 ≥ min_samples (并列取更宽松档)。
    ret_t3 缺失的行不计入任何统计。另附单通道/多通道敏感度 (channels)。
    """
    valid = [r for r in rows if r.get("ret_t3") is not None and r.get("score") is not None]
    overall_mean = statistics.fmean(r["ret_t3"] for r in valid) if valid else None

    scan: list[dict[str, Any]] = []
    best: dict[str, Any] | None = None
    for t in thresholds:
        grp = [r for r in valid if float(r["score"]) >= t]
        entry: dict[str, Any] = {
            "threshold": t,
            "n": len(grp),
            "mean": None,
            "excess": None,
            "win_rate": None,
            "eligible": len(grp) >= min_samples,
        }
        if grp:
            mean = statistics.fmean(r["ret_t3"] for r in grp)
            entry["mean"] = round(mean, 4)
            entry["excess"] = round(mean - overall_mean, 4) if overall_mean is not None else None
            entry["win_rate"] = round(sum(1 for r in grp if r["ret_t3"] > 0) / len(grp), 4)
        scan.append(entry)
        if (
            entry["eligible"]
            and entry["excess"] is not None
            and (best is None or entry["excess"] > best["excess"])
        ):
            best = entry
    return {
        "n_rows": len(valid),
        "overall_mean": round(overall_mean, 4) if overall_mean is not None else None,
        "min_samples": min_samples,
        "scan": scan,
        "best": best,
        "channels": _channel_sensitivity(valid, overall_mean),
    }


def _channel_sensitivity(
    valid: list[dict[str, Any]], overall_mean: float | None
) -> list[dict[str, Any]]:
    """单通道 vs 多通道收益敏感度 (权重观察: 哪些证据通道贡献超额)."""
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in valid:
        vals = {k: float(r.get(k) or 0.0) for k in ("e1", "e2", "e3")}
        tops = [k for k, v in vals.items() if v > 0 and abs(v - float(r["score"])) < 1e-6]
        channel = "multi" if len(tops) >= 2 else (tops[0].upper() if tops else "none")
        groups.setdefault(channel, []).append(r)
    out: list[dict[str, Any]] = []
    for channel in ("E1", "E2", "E3", "multi", "none"):
        grp = groups.get(channel)
        if not grp:
            continue
        mean = statistics.fmean(r["ret_t3"] for r in grp)
        out.append(
            {
                "channel": channel,
                "n": len(grp),
                "mean": round(mean, 4),
                "excess": round(mean - overall_mean, 4) if overall_mean is not None else None,
                "win_rate": round(sum(1 for r in grp if r["ret_t3"] > 0) / len(grp), 4),
            }
        )
    return out


def run_calibration(
    cfg: IntelConfig,
    end: _dt.date,
    days: int = 0,
    *,
    data_dir: str = "",
) -> dict[str, Any]:
    """P7 阈值权重校准回算 (SPEC v1.3 §12.6.3).

    初选候选 = (topN ∩ 可投) ∪ (情报命中 ∩ 可投) 双入口并集 (初级池候选域);
    逐票 catalyst score 三元组 × 开盘买入 T+3 收益, 分位数扫描阈值.
    """
    from my_trader_pkg.intel.call_auction_pool import (
        _DEFAULT_RANK_N,
        _DEFAULT_THEME_HEAT_FLOOR,
    )

    env = _prepare_backtest_env(cfg, end, days, data_dir=data_dir)
    kline = env["kline"]
    top_n = int(getattr(cfg, "call_auction_rank_n", _DEFAULT_RANK_N))
    heat_floor = float(getattr(cfg, "call_auction_theme_heat_floor", _DEFAULT_THEME_HEAT_FLOOR))

    day_candidates: dict[str, list[str]] = {}
    skipped_days: list[str] = []
    for day in env["trading_days"]:
        day_str = day.strftime("%Y%m%d")
        pct_by_code = _day_open_pct(kline, day)
        if len(pct_by_code) < 300:
            skipped_days.append(f"{day_str}(有效行情不足300)")
            continue
        pct = pd.Series(pct_by_code, name="pct")
        top_codes = {c for c in pct.sort_values(ascending=False).head(top_n).index}
        invest = env["invest_by_day"][day]
        hits = {c for c in env["hits_by_day"][day] if c in pct.index}
        day_candidates[day_str] = sorted((top_codes | hits) & invest)

    # E2 实体词典 (单一权威 #4895 L1): 空库零命中降级不阻断
    from my_trader_pkg.intel.entity_dict import EntityDict
    from my_trader_pkg.intel.store import IntelStore

    st = IntelStore(cfg.db_path)
    try:
        extract_fn = EntityDict(st).extract
    finally:
        st.close()

    rows: list[dict[str, Any]] = []
    for day in env["trading_days"]:
        day_str = day.strftime("%Y%m%d")
        candidates = day_candidates.get(day_str)
        if not candidates:
            continue
        scores = catalyst_day_series(
            cfg.db_path, day, candidates, extract_fn=extract_fn, heat_floor=heat_floor
        )
        for code in candidates:
            rets = group_returns(kline, [code], day)
            ret_t3 = rets["ret_t3"][0] if rets["ret_t3"] else None
            s = scores.get(code, {"e1": 0.0, "e2": 0.0, "e3": 0.0, "score": 0.0})
            rows.append({"day": day_str, "code": code, "ret_t3": ret_t3, **s})

    scan = calibrate_threshold(rows)
    return {
        "end": end.isoformat(),
        "window_start": env["window_start"].isoformat(),
        "trading_days": len(env["trading_days"]),
        "sample_days": len({r["day"] for r in rows}),
        "data_dir": env["use_dir"],
        "skipped_days": skipped_days,
        **scan,
    }


def render_report_md(result: dict[str, Any]) -> str:
    """§11.3 报告渲染: 统计表 + 裁决建议 (样本不足诚实不结论)."""

    def _fmt(v: Any) -> str:
        return "-" if v is None else str(v)

    gname_cn = {
        "experiment": "实验组(双确认)",
        "control1": "对照1(无情报)",
        "control2": "对照2(无确认)",
        "baseline": "基线(全可投域)",
    }
    field_cn = {"ret_d": "当日", "ret_t1": "T+1", "ret_t3": "T+3"}
    lines: list[str] = [
        "# 集合竞价池 P3-a 增益验证回测报告",
        "",
        f"- 评估日: {result['end']} · 窗口起点: {result['window_start']} "
        f"· 交易日: {result['trading_days']} · 样本日: {result['sample_days']}",
        f"- 数据目录: {result['data_dir']}",
    ]
    if result.get("skipped_days"):
        lines.append(f"- 跳过日 (有效行情不足/无样本): {', '.join(result['skipped_days'])}")
    lines += ["", "## 各组收益 (开盘买入口径)", ""]
    lines.append("| 组 | 指标 | n | 中位 | 均值 | 胜率 |")
    lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
    for gname, stat in result["groups"].items():
        for field in _REPORT_FIELDS:
            s = stat.get(field, {})
            lines.append(
                f"| {gname_cn.get(gname, gname)} | {field_cn[field]} | {s.get('n_days', 0)} "
                f"| {_fmt(s.get('median'))} | {_fmt(s.get('mean'))} | {_fmt(s.get('win_rate'))} |"
            )
    lines += ["", "## 同日配对 (实验组 - 对照, 逐日差值)", ""]
    lines.append("| 对照 | 指标 | n | 差值中位 | 差值均值 | 正差比例 |")
    lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
    for gname, stat in result["paired"].items():
        for field in _REPORT_FIELDS:
            s = stat.get(field, {})
            lines.append(
                f"| {gname_cn.get(gname, gname)} | {field_cn[field]} | {s.get('n_days', 0)} "
                f"| {_fmt(s.get('median'))} | {_fmt(s.get('mean'))} | {_fmt(s.get('pos_ratio'))} |"
            )
    if result.get("volume_ratio"):
        vr = result["volume_ratio"]
        lines += ["", f"## P3-c 竞价量比分层 (n={vr['n_rows']})", ""]
        lines.append("| 层 | n | 当日均值 | T+1 均值 | T+3 均值 |")
        lines.append("| :--- | :--- | :--- | :--- | :--- |")
        for tier, stat in vr["tiers"].items():
            vals = {f: stat.get(f, {}).get("mean") for f in _REPORT_FIELDS}
            lines.append(
                f"| {tier} | {stat['n']} | {_fmt(vals['ret_d'])} | {_fmt(vals['ret_t1'])} | {_fmt(vals['ret_t3'])} |"
            )
    lines += ["", "## 裁决", ""]
    if result["sample_days"] < _MIN_SAMPLE_DAYS:
        lines.append(
            f"样本日 {result['sample_days']} < {_MIN_SAMPLE_DAYS} —— 按 §11.3 诚实不结论; "
            "继续累积 (计划任务每日产出), 样本达标后重跑本回测即可。"
        )
    else:
        lines.append(
            "样本日数达标; 对照上述配对统计按 §11.3 裁决矩阵终判 "
            "(增益成立→参数不动 / 不成立→管线降级低频)。"
        )
    lines += [
        "",
        "*口径声明: us_map 豁免未回放 (历史活跃态不可重建); T+N 遇停牌以复牌首日 close 计价; 实验组已含可投性闸回放。*",
        "",
    ]
    return "\n".join(lines)


def render_calibration_md(result: dict[str, Any]) -> str:
    """P7 校准报告渲染 (§12.6.3): 扫描表 + 最优档 + 通道敏感度 + 建议."""

    def _fmt(v: Any) -> str:
        return "-" if v is None else str(v)

    lines: list[str] = [
        "# 集合竞价池 P7 catalyst 阈值校准报告",
        "",
        f"- 评估日: {result['end']} · 窗口起点: {result['window_start']} "
        f"· 交易日: {result['trading_days']} · 样本行: {result['n_rows']}",
        f"- 数据目录: {result['data_dir']}",
        "- 口径: 初选候选 = (topN ∩ 可投) ∪ (情报命中 ∩ 可投) 双入口并集; "
        "收益 = 开盘买入 T+3 (ret_t3); 超额 = 组均值 - 全体均值",
    ]
    if result.get("skipped_days"):
        lines.append(f"- 跳过日: {', '.join(result['skipped_days'])}")
    lines += ["", f"## 阈值扫描 (min_samples={result['min_samples']})", ""]
    lines.append("| 阈值 | n | 平均 ret_t3 | 超额 | 胜率 | 样本达标 |")
    lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
    for s in result["scan"]:
        lines.append(
            f"| {s['threshold']} | {s['n']} | {_fmt(s['mean'])} | {_fmt(s['excess'])} "
            f"| {_fmt(s['win_rate'])} | {'是' if s['eligible'] else '否'} |"
        )
    lines += ["", "## 最优档", ""]
    best = result.get("best")
    if best:
        lines.append(
            f"**threshold={best['threshold']}**: n={best['n']}, 平均 ret_t3={best['mean']}, "
            f"超额={best['excess']}, 胜率={best['win_rate']}"
        )
    else:
        lines.append("无 (无任一档位样本达标)")
    if result.get("channels"):
        lines += ["", "## 单通道 vs 多通道 敏感度", ""]
        lines.append("| 通道 | n | 平均 ret_t3 | 超额 | 胜率 |")
        lines.append("| :--- | :--- | :--- | :--- | :--- |")
        for c in result["channels"]:
            lines.append(
                f"| {c['channel']} | {c['n']} | {_fmt(c['mean'])} | {_fmt(c['excess'])} "
                f"| {_fmt(c['win_rate'])} |"
            )
    lines += ["", "## 裁决建议", ""]
    best_excess = float(best.get("excess") or -1.0) if best else -1.0
    if best and best_excess > 0:
        lines.append(
            f"建议 call_auction_catalyst_threshold = {best['threshold']} "
            "(超额为正且样本达标); 参数收敛后 tighten 进 SPEC §12.6.3。"
        )
    elif best:
        lines.append(
            f"各档超额均为非正 (最优档 {best['threshold']} 超额 {best['excess']}) —— "
            "阈值暂维持 SPEC §12.4 默认 0.4, 待样本累积 (≥20 样本日) 后重跑再校准。"
        )
    else:
        lines.append(
            f"无任一档位样本 ≥ {result['min_samples']} —— 按 §12.6.3 诚实不校准; "
            "继续累积样本后重跑。"
        )
    lines += [
        "",
        "*口径声明: us_map 豁免未回放; T+3 遇停牌以复牌首日 close 计价; "
        "E2 依赖实体词典 EntityDict (空库零命中降级); 单通道敏感度按「唯一最高"
        "证据」归类 —— 回填后 E2 命中票多被 E1(symbols 已标) 吸收, E2 独占行"
        "缺失属口径预期非失效。*",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="集合竞价池 P3 验证标定期回测")
    parser.add_argument("--end", default="", help="YYYYMMDD 评估日 (默认今日)")
    parser.add_argument("--days", type=int, default=0, help="回看交易日数 (默认至可投域起点)")
    parser.add_argument("--with-volume-ratio", action="store_true", help="含 P3-c 竞价量比")
    parser.add_argument(
        "--calibrate", action="store_true", help="含 P7 catalyst 阈值校准 (§12.6.3)"
    )
    parser.add_argument("--data-dir", default="", help="显式指定本地数据目录")
    args = parser.parse_args(argv)

    from my_trader_pkg.intel.source_registry import business_day

    cfg = IntelConfig.from_env()
    end = business_day()
    try:
        if args.days < 0:
            raise ValueError("days 必须非负；0 表示全部可回放历史")
        end = (
            _dt.datetime.strptime(args.end, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            if args.end
            else business_day()
        )
        result = run_backtest(
            cfg, end, args.days, with_volume_ratio=args.with_volume_ratio, data_dir=args.data_dir
        )
        calib = (
            run_calibration(cfg, end, args.days, data_dir=args.data_dir) if args.calibrate else None
        )
    except (ValueError, RuntimeError, sqlite3.Error, OSError) as exc:
        logger.error("P3 回测拒绝：%s", exc)
        from my_trader_pkg.intel.heartbeat import write_heartbeat

        write_heartbeat(
            "call_auction_p3a",
            data_dir=cfg.data_dir,
            date=end,
            ok=False,
            note=f"status=failed; error={exc}",
        )
        return 2
    report = render_report_md(result)
    out = cfg.report_dir / f"call_auction_p3a_gain_report_{end.strftime('%Y%m%d')}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report, encoding="utf-8")
    print(report)
    print(f"\n报告已落盘: {out}")
    json_out = cfg.report_dir / f"call_auction_p3a_gain_report_{end.strftime('%Y%m%d')}.json"
    json_out.write_text(
        json.dumps(result, ensure_ascii=False, indent=1, allow_nan=False), encoding="utf-8"
    )
    if calib is not None:
        calib_md = render_calibration_md(calib)
        calib_out = cfg.report_dir / f"call_auction_p3a_calibration_{end.strftime('%Y%m%d')}.md"
        calib_out.parent.mkdir(parents=True, exist_ok=True)
        calib_out.write_text(calib_md, encoding="utf-8")
        print(calib_md)
        print(f"\n校准报告已落盘: {calib_out}")
        calib_json = cfg.report_dir / f"call_auction_p3a_calibration_{end.strftime('%Y%m%d')}.json"
        calib_json.write_text(
            json.dumps(calib, ensure_ascii=False, indent=1, allow_nan=False), encoding="utf-8"
        )
    # 周度计划任务心跳 (watchdog date 校验语义): 成功带样本日数, 供终判触发观察
    from my_trader_pkg.intel.heartbeat import write_heartbeat

    write_heartbeat(
        "call_auction_p3a",
        data_dir=cfg.data_dir,
        date=end,
        ok=result["status"] == "complete",
        note=f"status={result['status']}; sample_days={result['sample_days']}",
    )
    return 0 if result["status"] == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
