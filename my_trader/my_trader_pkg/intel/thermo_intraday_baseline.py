"""盘中温度计（战术层）基线构建与数据面读取 —— SPEC docs/盘中温度计战术层_SPEC_20260907.md.

拆分子模块（thermo_intraday.py 的配套）：同时段分位基线构建（§5.2, 逐日
PIT, 离线一次性）+ xtquant 本地 1d/1m 批量读取（§3.3）。核心指标/事件/
快照/闸门在 thermo_intraday.py（互为单向依赖: 本模块 import 核心, 核心
仅在函数内懒 import 本模块, 无模块级环）。

数据口径: 原始价（不复权）; 涨停价复用 momentum_entry 权威。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import statistics
from bisect import bisect_left
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.thermo_intraday import (
    SLOTS,
    _FETCH_BATCH,
    _MIN_SAMPLE,
    _NH_WINDOW,
    _day_start_end,
    _limit_pct,
    _limit_price,
    limit_up,
)

logger = logging.getLogger("intel.thermo_intraday_baseline")

BASELINE_DAYS = 250  # 基线表交易日窗口 (SPEC §5.2)
BASELINE_MIN_SAMPLES = 20  # 每桶样本不足 20 日不产出行 (分布不可信)


# ───────────────────────── 基线表（SPEC §5.2, 离线构建, 逐日 PIT） ─────────────────────────


def _slot_minutes() -> list[int]:
    return [int(s[:2]) * 60 + int(s[3:]) for s in SLOTS]


def _bar_minutes(idx: Any) -> Any:
    """帧索引 (YYYYMMDDHHMMSS...) → 当日分钟数 (HH*60+MM) 数组."""
    import numpy as np

    return np.array([int(str(t)[8:10]) * 60 + int(str(t)[10:12]) for t in idx], dtype=int)


def _day_slot_stats(
    xtdata: Any,
    codes: list[str],
    closes_by_code: dict[str, list[float]],
    dates_by_code: dict[str, list[str]],
    day: _dt.date,
    *,
    dirs: list[str] | None = None,
) -> dict[str, dict[str, float]] | None:
    """单日回放: 48 桶 × (I1/I2/I4/I5/I6) 分量值 (PIT: 收盘序列截断 < day).

    覆盖闸: 1m 帧覆盖 < max(500, 80% universe) 的日子整体跳过 —— 防
    部分标的子集日 (如仅股票池回补的 570 只) 以缩水 universe 混入分布,
    绝对家数分量 (I1/I4) 对 universe 大小敏感 (SPEC §5.2 缺日跳过).

    P1 修复 (24h 审计 20260908) 两处 PIT 口径:
    - 截断改 bisect_left (< day): 原 bisect_right (≤ day) 把回放日**当日
      收盘**当 "昨日基准" → I6 = 盘中价/当日收盘 (未来函数, z 恒正偏,
      温度分系统性抬升约 +2 分), 且 I6/I4 选票集合错位 (当日新高 vs 盘中
      端昨日新高); I4 窗同步从 [-N-1:-1] (原为剔当日) 改 [-N:] (含昨日,
      对齐盘中端 new_high_low_diff), I6 选票窗保持 [-N-1:-1] (不含昨收,
      对齐 yest_new_high_set).
    - d1 改 previous_trading_day(day): 原自然日-1 在周一/节后首日指向
      休息日 → sub_d1 恒空 → 全票 continue → acc 全零仍产出 I1/I4 零值桶
      混入分布 (199 日中 41 日零污染, I1 均值被拉低约 21%); 兜底: 有效票
      为 0 的日子整日跳过 (return None), 不再产出零值桶.
    """
    import numpy as np

    from my_trader_pkg.market.trading_session import previous_trading_day

    d1 = previous_trading_day(day)
    ds, ds1 = day.strftime("%Y%m%d"), d1.strftime("%Y%m%d")
    frames = _fetch_minute_frames(xtdata, codes, f"{ds1}091500", f"{ds}150100", dirs=dirs)
    if len(frames) < max(500, int(len(codes) * 0.8)):
        return None
    slot_mins = _slot_minutes()
    acc: dict[str, dict[str, Any]] = {
        s: {"at": 0, "blown": 0, "nh": 0, "nl": 0, "amt": 0.0, "amt1": 0.0, "rets": []}
        for s in SLOTS
    }
    n_valid = 0  # 有效票计数 (P1: 全票跳过日不产出零值桶)
    for code, closes0 in closes_by_code.items():
        f = frames.get(code)
        if f is None or len(f) < 2:
            continue
        dates = dates_by_code.get(code) or []
        # P1: bisect_left (< ds) —— 截断掉回放日当日收盘, "昨日基准"= 真昨日
        n = bisect_left(dates, ds) if dates else len(closes0)
        closes = closes0[:n]
        if len(closes) < _NH_WINDOW + 2:
            continue
        try:
            sub_d = f[[str(t)[:8] == ds for t in f.index]]
            sub_d1 = f[[str(t)[:8] == ds1 for t in f.index]]
        except (ValueError, TypeError) as e:
            logger.debug("基线帧切分失败, 跳过 %s: %r", code, e)
            continue
        if sub_d is None or len(sub_d) < 1 or sub_d1 is None or len(sub_d1) < 1:
            continue
        try:
            prev = (
                float(sub_d["preClose"].iloc[0])
                if "preClose" in sub_d.columns
                else float(sub_d1["close"].iloc[-1])
            )
            if not (math.isfinite(prev) and prev > 0):
                continue
            close_a = np.asarray([float(x) for x in sub_d["close"].tolist()])
            high_a = np.asarray([float(x) for x in sub_d["high"].tolist()])
            amt_a = np.cumsum(
                np.nan_to_num(np.asarray([float(x) for x in sub_d["amount"].tolist()]), nan=0.0)
            )
            mins = _bar_minutes(sub_d.index)
            amt1_a = np.cumsum(
                np.nan_to_num(np.asarray([float(x) for x in sub_d1["amount"].tolist()]), nan=0.0)
            )
            mins1 = _bar_minutes(sub_d1.index)
        except (ValueError, TypeError, IndexError, KeyError) as e:
            logger.debug("基线帧解析失败, 跳过 %s: %r", code, e)
            continue
        limit = _limit_price(prev, _limit_pct(code))
        touched_a = np.maximum.accumulate(np.where(high_a >= limit, 1.0, 0.0)) > 0
        cnts = np.searchsorted(mins, [m + 1 for m in slot_mins])
        cnts1 = np.searchsorted(mins1, [m + 1 for m in slot_mins])
        # P1: 截断改 < ds 后 closes[-1] = 真昨日收盘 —— I6 选票窗保持
        # [-N-1:-1] (不含昨收, 对齐盘中端 yest_new_high_set); I4 判定窗改
        # [-N:] (含昨日, 对齐盘中端 new_high_low_diff; 原两窗同源共享
        # [-N-1:-1] 是为剔当日收盘的旧写法, 截断修正后 I4 须显式含昨).
        yest = closes[-1]
        yest_nh = yest >= max(closes[-_NH_WINDOW - 1 : -1])
        win = closes[-_NH_WINDOW:]
        w_hi, w_lo = max(win), min(win)
        n_valid += 1
        for i, s in enumerate(SLOTS):
            c = int(cnts[i])
            if c <= 0:
                continue
            close_s = float(close_a[c - 1])
            touched_s = bool(touched_a[c - 1])
            amt_s = float(amt_a[c - 1])
            acc[s]["amt"] += amt_s
            c1 = int(cnts1[i])
            acc[s]["amt1"] += float(amt1_a[c1 - 1]) if c1 > 0 else 0.0
            if limit_up(close_s, prev, code):
                acc[s]["at"] += 1
            elif touched_s:
                acc[s]["blown"] += 1
            if close_s >= w_hi:
                acc[s]["nh"] += 1
            elif close_s <= w_lo:
                acc[s]["nl"] += 1
            if yest_nh and close_s > 0 and yest > 0:
                acc[s]["rets"].append(close_s / yest - 1.0)
    if n_valid == 0:
        # P1: 全票被跳过的日子 (如上一交易日 1m 无录制) 不得产出 I1/I4 零值桶
        # 混入分布 (199 日实测 41 日零污染) —— 整日跳过, 与覆盖闸同口径。
        return None
    out: dict[str, dict[str, float]] = {}
    for s, a in acc.items():
        denom = a["at"] + a["blown"]
        i6 = (sum(a["rets"]) / len(a["rets"])) if len(a["rets"]) >= _MIN_SAMPLE else None
        i5 = (a["amt"] / a["amt1"]) if a["amt1"] > 0 and a["amt"] > 0 else None
        row = {
            "I1": float(a["at"]),
            "I2": (a["blown"] / denom) if denom >= _MIN_SAMPLE else None,
            "I4": float(a["nh"] - a["nl"]),
            "I5": i5,
            "I6": i6,
        }
        out[s] = {k: v for k, v in row.items() if v is not None}
    return out


def build_bucket_stats(
    cfg: Any,
    *,
    days: int = BASELINE_DAYS,
    xtdata: Any = None,
    through: _dt.date | None = None,
) -> dict[str, Any]:
    """离线构建同时段分位基线 (SPEC §5.2, 逐日 PIT).

    数据 = 本地多目录候选链 (resolve_datadir_candidates 权威): userdata_mini
    (1d 全史+新鲜) 先到先得, 终端根 datadir 补 1m 长期史 —— get_local_data
    纯本地读, 无 download 挂死面 (P-20260907-12), **零下载**. through 显式
    截断回放末日 (1m 长期史停更日之后的日子由覆盖闸自动跳过, 传 through
    只是省空跑). 两段式: 单只老票推交易日历 (<1s) + 1d 限窗 60 自然日 ——
    全市场 1d 全史批读是 DataFrame 构造 CPU 热点 (20260907 实证 17min+ 未
    完成). 250 交易日 ≈ 40 分钟 (实测 4.7s/日窗), 一次性研究构建 (M1).
    """
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    dirs = _resolve_local_dirs()
    if dirs:
        logger.info("基线构建本地候选目录: %s", dirs)
    else:
        logger.warning("本地候选目录为空, 退回默认连接路径 (有服务端补数风险)")
    try:
        codes = list(xtdata.get_stock_list_in_sector("沪深A股") or [])
    except Exception as e:
        logger.warning("股票列表获取失败: %r", e)
        return {}
    if not codes:
        return {}
    from my_trader_pkg.common.tz_utils import now_cn

    today = business_day(now=now_cn())
    cutoff = min(today, through) if through else today
    cutoff_s = cutoff.strftime("%Y%m%d")
    all_days = _trading_calendar(xtdata, cutoff_s=cutoff_s, dirs=dirs or None)
    if not all_days:
        logger.warning("交易日历探测失败, 基线构建中止")
        return {}
    if len(all_days) < days:
        logger.warning("1d 历史不足 %d 交易日 (实际 %d), 基线按可用窗口构建", days, len(all_days))
    target = [d for d in all_days[-days:] if len(d) == 8]
    if not target:
        return {}
    earliest = (
        _dt.date(int(target[0][:4]), int(target[0][4:6]), int(target[0][6:8]))
        - _dt.timedelta(days=60)
    ).strftime("%Y%m%d")
    closes_by_code, dates_by_code, _last = _fetch_daily_closes(
        xtdata,
        codes,
        through=None,
        with_dates=True,
        dirs=dirs or None,
        start=earliest,
        end=cutoff_s,
    )
    if len(closes_by_code) < 500:
        logger.warning("1d 覆盖不足 (%d), 基线构建中止", len(closes_by_code))
        return {}
    samples: dict[str, dict[str, list[float]]] = {}
    n_days = 0
    for k, dstr in enumerate(target):
        day = _dt.date(int(dstr[:4]), int(dstr[4:6]), int(dstr[6:8]))
        stat = _day_slot_stats(xtdata, codes, closes_by_code, dates_by_code, day, dirs=dirs or None)
        if stat is None:
            logger.info("基线回放 %s 跳过 (1m 覆盖不足/缺日, %d/%d)", dstr, k + 1, len(target))
            continue
        for slot, stat_comps in stat.items():
            bucket: dict[str, list[float]] = samples.setdefault(slot, {})
            for comp, v in stat_comps.items():
                bucket.setdefault(comp, []).append(v)
        n_days += 1
    out: dict[str, Any] = {
        "version": 1,
        "days": n_days,
        "built_at": now_cn().isoformat(timespec="seconds"),
        "buckets": {},
    }
    for _slot, sample_comps in samples.items():
        for comp, vals in sample_comps.items():
            if len(vals) < BASELINE_MIN_SAMPLES:
                continue
            s = sorted(vals)
            out["buckets"].setdefault(_slot, {})[comp] = {
                "n": len(vals),
                "mean": round(statistics.fmean(vals), 6),
                "std": round(statistics.pstdev(vals), 6),
                "p10": round(s[max(0, int(len(s) * 0.1) - 1)], 6),
                "p50": round(statistics.median(s), 6),
                "p90": round(s[min(len(s) - 1, int(len(s) * 0.9))], 6),
            }
    return out


def _fetch_daily_closes(
    xtdata: Any,
    codes: list[str],
    *,
    through: _dt.date | None,
    with_dates: bool = False,
    dirs: list[str] | None = None,
    start: str = "",
    end: str = "",
) -> tuple[dict[str, list[float]], dict[str, list[str]], str]:
    """1d 收盘序列 {code: closes}（end/through 截断到该日含）; with_dates → 日期列.

    dirs 传入 → 走本地多目录 get_local_data (基线路径, start/end 限窗防全史
    DataFrame 构造热点); None → 默认连接路径.
    """
    end_s = end or (through.strftime("%Y%m%d") if through else "")
    closes_by_code: dict[str, list[float]] = {}
    dates_by_code: dict[str, list[str]] = {}
    last_day = ""
    if dirs is not None:
        raw_all = _get_local_frames(
            xtdata, ["close"], codes, period="1d", start=start, end=end_s, dirs=dirs
        )
        raw_iter: list[tuple[str, Any]] = list(raw_all.items())
    else:
        raw_iter = []
        for i in range(0, len(codes), _FETCH_BATCH):
            try:
                # fill_data 必须显式 False: 默认 True 把停牌/缺口向后填成无标识「平价假 bar」,
                # 合成 close 污染连板/新高判据与 last_day; 须与本地路径 (D-1) 同口径。
                raw = xtdata.get_market_data_ex(
                    ["close"],
                    codes[i : i + _FETCH_BATCH],
                    period="1d",
                    start_time=start,
                    end_time=end_s,
                    fill_data=False,
                )
            except Exception as e:
                logger.warning("1d 批量读取失败 (本批跳过): %r", e)
                continue
            raw_iter.extend((raw or {}).items())
    for sym, f in raw_iter:
        try:
            if f is None or len(f) < 2:
                continue
            # 全序列有限值过滤: 终端供数形态含上市前日历对齐 NaN 填充
            # (2026-09-08 实证 5218 只中 ~99.9% 头部 NaN; fill_data 只向后
            # 填充, 上市前无前值恒 NaN)。只滤尾部会让头部 NaN 漏进缓存,
            # json.dumps allow_nan=False 直接炸 → 全天空快照。dates 与
            # closes 锁步过滤, 保 with_dates 路径不错位。
            raw = f["close"].tolist()
            keep = [i for i, c in enumerate(raw) if math.isfinite(c)]
            if len(keep) < 2:
                continue
            closes = [float(raw[i]) for i in keep]
            closes_by_code[sym] = closes
            if with_dates:
                dates_by_code[sym] = [str(f.index[i])[:8] for i in keep]
            day = str(f.index[-1])[:8]
            if day > last_day:
                last_day = day
        except (TypeError, ValueError, IndexError) as e:
            logger.debug("1d 帧解析失败, 跳过 %s: %r", sym, e)
            continue
    return closes_by_code, dates_by_code, last_day


def _load_daily_cache(
    cfg: Any, xtdata: Any, codes: list[str], today: _dt.date
) -> tuple[dict[str, list[float]], _dt.date | None]:
    """当日收盘历史缓存: 首跑构建 (截断到 < 今日), 当日复跑直读.

    返回 (closes_by_code, 上一交易日 | None) —— last_day 取 1d 帧最后bar日期
    (≤ 自然昨日, 周一/节假日后自动回退到上一交易日), 是盘中侧 y_frames 窗口的
    前交易日权威信号 (2026-09-07 实证: 周一用自然昨日=周日 → I5/K4 全天
    no_data)。缓存缺 last_day (旧版缓存) → None, 调用方退自然昨日。
    """
    cache_dir = cfg.thermo_intra_dir / "cache"
    cache_path = cache_dir / f"daily_closes_{today.strftime('%Y%m%d')}.json"
    if cache_path.is_file():
        try:
            data = json.loads(cache_path.read_text(encoding="utf-8"))
            out = {c: [float(x) for x in v] for c, v in data.get("closes", {}).items()}
            if len(out) >= 500:
                last_raw = str(data.get("last_day") or "")
                last_day = (
                    _dt.date(int(last_raw[:4]), int(last_raw[4:6]), int(last_raw[6:8]))
                    if len(last_raw) == 8
                    else None
                )
                return out, last_day
            logger.warning("收盘缓存覆盖不足, 重建: %s", cache_path.name)
        except (OSError, ValueError) as e:
            logger.warning("收盘缓存损坏, 重建: %r", e)
    closes_by_code, _, last_raw = _fetch_daily_closes(
        xtdata, codes, through=today - _dt.timedelta(days=1)
    )
    last_day = (
        _dt.date(int(last_raw[:4]), int(last_raw[4:6]), int(last_raw[6:8]))
        if len(last_raw) == 8
        else None
    )
    # 覆盖不足不落缓存 (读侧同款 500 下限; 2026-09-08 实证终端重启窗空
    # fetch 落过 68B 空缓存, 只制造每轮「覆盖不足重建」噪声); 缓存写失败
    # 不致命 —— 数据已在内存, 返回本轮值, 勿让落盘异常把整轮快照打空
    # (2026-09-08 全天 33 空快照根因: 写缓存 NaN ValueError 冒泡吞掉取数)。
    if len(closes_by_code) >= 500:
        from my_trader_pkg.common.tz_utils import now_cn

        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            cache_path.write_text(
                json.dumps(
                    {
                        "built": now_cn().isoformat(timespec="seconds"),
                        "last_day": last_raw,
                        "closes": closes_by_code,
                    },
                    allow_nan=False,
                ),
                encoding="utf-8",
            )
        except (OSError, ValueError) as e:
            logger.warning("收盘缓存写入失败 (non-fatal, 本轮用内存值): %r", e)
    else:
        logger.warning("收盘历史覆盖 %d < 500, 不落缓存 (下轮重建)", len(closes_by_code))
    return closes_by_code, last_day


def _load_yest_amounts(
    cfg: Any, xtdata: Any, codes: list[str], prev_day: _dt.date
) -> tuple[dict[str, float], dict[str, float]]:
    """上一交易日分钟级量能聚合日缓存: (总额 {code: amount}, 首根额 {code: amount}).

    两个聚合都是日静态 (上一交易日收盘后不再变), 但 2026-09-07 前的实现每 5
    分钟快照都全市场重拉一遍昨日 1m (fetch 24-79s 的一半), 且 stale_secs=运行
    墙钟 → fetch>60s 直接制造 E4 假告警。首跑算一次落 JSON, 当日复跑直读。

    覆盖闸 (2026-09-08 00:12 实证: 过零点后上一交易日 1m 仅 3618/5218, 终端
    EOD 落盘未齐): 聚合覆盖 < max(500, 80%·universe) 时**不落缓存** —— 用本轮
    内存值降级, 下轮重拉, 直到终端补齐; 防不完整分母被日缓存冻结一整天。
    """
    cache_dir = cfg.thermo_intra_dir / "cache"
    cache_path = cache_dir / f"yest_amt_{prev_day.strftime('%Y%m%d')}.json"
    min_cover = max(500, int(len(codes) * 0.8))
    if cache_path.is_file():
        try:
            data = json.loads(cache_path.read_text(encoding="utf-8"))
            cached_amounts = {c: float(v) for c, v in data.get("amounts", {}).items()}
            cached_first = {c: float(v) for c, v in data.get("first_amounts", {}).items()}
            if cached_amounts:
                return cached_amounts, cached_first
            logger.warning("昨日量能缓存为空, 重建: %s", cache_path.name)
        except (OSError, ValueError) as e:
            logger.warning("昨日量能缓存损坏, 重建: %r", e)

    frames = _fetch_minute_frames(xtdata, codes, *_day_start_end(prev_day))
    amounts: dict[str, float] = {}
    first: dict[str, float] = {}
    for code, f in frames.items():
        try:
            sub = _bars_of_day(f, prev_day)
            if sub is None or len(sub) < 1:
                continue
            amts = [float(x) for x in sub["amount"].tolist()]
            total = sum(a for a in amts if math.isfinite(a) and a > 0)
            if total > 0:
                amounts[code] = total
            fa = amts[0]
            if math.isfinite(fa) and fa > 0:
                first[code] = fa
        except (TypeError, ValueError, IndexError, KeyError) as e:
            logger.debug("昨日 1m 帧解析失败, 跳过 %s: %r", code, e)
            continue

    from my_trader_pkg.common.tz_utils import now_cn

    if len(amounts) < min_cover:
        # 覆盖不足 (终端 EOD 落盘未齐/局部缺数): 不冻结不完整分母, 下轮重拉
        logger.warning(
            "昨日量能覆盖 %d < %d (80%%·universe 下限), 不落缓存本轮降级: %s",
            len(amounts),
            min_cover,
            prev_day,
        )
        return amounts, first
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(
            json.dumps(
                {
                    "built": now_cn().isoformat(timespec="seconds"),
                    "day": prev_day.isoformat(),
                    "amounts": amounts,
                    "first_amounts": first,
                },
                allow_nan=False,
            ),
            encoding="utf-8",
        )
    except OSError as e:  # 缓存写失败不致命: 本轮用内存值, 下轮重算
        logger.warning("昨日量能缓存写入失败 (non-fatal): %r", e)
    return amounts, first


def _fetch_minute_frames(
    xtdata: Any, codes: list[str], start: str, end: str, *, dirs: list[str] | None = None
) -> dict[str, Any]:
    """1m 帧 {code: DataFrame} (start 起全量; 调用方按索引日期过滤).

    dirs 传入 → 纯本地多目录 get_local_data (基线回放, 无服务端挂死面);
    None → 默认 get_market_data_ex 连接路径 (盘中快照).
    """
    if dirs is not None:
        return _get_local_frames(
            xtdata,
            ["open", "high", "low", "close", "amount", "preClose"],
            codes,
            period="1m",
            start=start,
            end=end,
            dirs=dirs,
        )
    frames: dict[str, Any] = {}
    for i in range(0, len(codes), _FETCH_BATCH):
        try:
            # fill_data 必须显式 False: 默认 True 会给停牌股补出「今日假帧」, 打穿温度计
            # 「停牌/无今日帧退出当日判定」的 c in cur 判据; 须与本地路径 (D-1) 同口径。
            raw = xtdata.get_market_data_ex(
                ["open", "high", "low", "close", "amount", "preClose"],
                codes[i : i + _FETCH_BATCH],
                period="1m",
                start_time=start,
                end_time=end,
                fill_data=False,
            )
        except Exception as e:
            logger.warning("1m 批量读取失败 (本批跳过): %r", e)
            continue
        for sym, f in (raw or {}).items():
            if f is not None and len(f) >= 2:
                frames[sym] = f
    return frames


def _resolve_local_dirs() -> list[str]:
    """本地多目录候选链 (基线构建用; 权威 = resolve_datadir_candidates, 禁双实现).

    顺序 [userdata_mini/datadir (新鲜+1d 全史), 终端根/datadir (1m 长期史)] ——
    code 级先到先得: 盘中新鲜数据优先, 长期史补缺.
    """
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_history import resolve_datadir_candidates

        return resolve_datadir_candidates()
    except Exception as e:  # 无 xtquant / 候选解析失败 → 空链退回默认路径
        logger.warning("本地候选目录解析失败, 退回默认数据目录: %r", e)
        return []


def _get_local_frames(
    xtdata: Any,
    fields: list[str],
    codes: list[str],
    *,
    period: str,
    start: str,
    end: str,
    dirs: list[str],
) -> dict[str, Any]:
    """纯本地多目录读取 (get_local_data, 无自动补数 → 无服务端挂死面).

    逐目录 × 分批, code 级先到先得 (空帧 <2 行不入) —— userdata 新鲜优先,
    终端根 datadir 补长期史. data_dir 纯本地读取不触发下载 (P-20260907-12).
    """
    frames: dict[str, Any] = {}
    for d in dirs:
        for i in range(0, len(codes), _FETCH_BATCH):
            try:
                raw = xtdata.get_local_data(
                    field_list=fields,
                    stock_list=codes[i : i + _FETCH_BATCH],
                    period=period,
                    start_time=start,
                    end_time=end,
                    count=-1,
                    dividend_type="none",
                    fill_data=False,
                    data_dir=d,
                )
            except Exception as e:
                logger.warning("本地 %s 批量读取失败 (本批跳过): %r", period, e)
                continue
            for sym, f in (raw or {}).items():
                if f is not None and len(f) >= 2 and sym not in frames:
                    frames[sym] = f
    return frames


def _trading_calendar(xtdata: Any, *, cutoff_s: str, dirs: list[str] | None) -> list[str]:
    """交易日历 (YYYYMMDD 升序, < cutoff): 老票 1d 全史日期序列轻量探测.

    单只全史读取 <1s —— 全市场 1d 全史批量读取会构造 5218 只 × ~6400 行
    DataFrame (CPU 热点, 20260907 实证 17min+ 未完成), 日历只须一只老票.
    """
    code = "600000.SH"
    f = None
    try:
        if dirs:
            for d in dirs:
                raw = xtdata.get_local_data(
                    field_list=["close"],
                    stock_list=[code],
                    period="1d",
                    start_time="",
                    end_time=cutoff_s,
                    count=-1,
                    dividend_type="none",
                    fill_data=False,
                    data_dir=d,
                )
                f = (raw or {}).get(code)
                if f is not None and len(f) > 0:
                    break
        else:
            # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
            # 本处仅传 1 码 ⇒ 并集=自身日历（实测 True/False 等价）；显式 False 与 dirs 本地分支 (D-1) 同口径。
            raw = xtdata.get_market_data_ex(
                ["close"], [code], period="1d", start_time="", end_time=cutoff_s, fill_data=False
            )
            f = (raw or {}).get(code)
    except Exception as e:
        logger.warning("交易日历探测失败: %r", e)
        return []
    if f is None or len(f) == 0:
        return []
    return sorted({str(t)[:8] for t in f.index if str(t)[:8] < cutoff_s})


def _bars_of_day(f: Any, day: _dt.date) -> Any:
    """DataFrame → 该日子帧 (index 为时间字符串 YYYYMMDDHHMMSS...)."""
    mask = [str(t)[:8] == day.strftime("%Y%m%d") for t in f.index]
    if not any(mask):
        return None
    return f[mask]


__all__ = [
    "BASELINE_DAYS",
    "BASELINE_MIN_SAMPLES",
    "_bars_of_day",
    "_fetch_daily_closes",
    "_fetch_minute_frames",
    "_load_daily_cache",
    "_load_yest_amounts",
    "build_bucket_stats",
]
