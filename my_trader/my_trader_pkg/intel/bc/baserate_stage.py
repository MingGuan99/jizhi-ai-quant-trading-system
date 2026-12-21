"""bc P2 基率校验（SPEC 20260912 §3.4 余下项）: B2 / B3 / B4 / B5 / B7 / B8 / B10 + B11 声明。

定位（SPEC §3.4 / §12 P2）: 只报自有数据实测值，因子有效性和参数定稿留给后续验证。

- **B2 冰点次日效应**: 按连续冰点日数分层，计算次日市场广度、指数收益及续冰率（全典 §4.5）。
- **B10 失灵窗口**: 按年/月计算冰点信号滚动成功率，单列 2026-03 / 2026-07。
- **B3 隔日溢价**: 次日开盘溢价 ``open[T+1]/close[T] − 1``，按连板和辨识度五分位分层。
- **B4 断板回踩、B5 揉搓线 / N 字**: 统计触发后第 1、3 日收益与胜率。
- **B7 辨识度分层**: 辨识度五分位 → 次日/3 日收益与超额（基准 = 当日全市场等权均值）。
- **B8 副属性增量**: ``bc.factors.bonus_attrs`` 逐属性「命中 vs 未命中」次日收益差。
- **B11 人气因子**: 无历史回补 → **未验证**，禁代理伪造（§3.4-B11 特殊条款），只落声明。

涨停、跌停、触板和连板沿用 ``intel.board_series_common``。ST 的 ``board_ecology`` 聚合炸板率，
``classify_stage`` 判定五档。冰点连日数、形态和因子分别复用 ``bc.env``、``bc.patterns``、``bc.factors``。

数据面（只读）: ``bc.fetch`` 按指数日历与分片取数，原始价用于日线判定和形态，前复权价用于收益。

已知降级（报告须同步标注，不静默）: ① 题材/行业映射缺位 → ``mainline_conc`` 为 None，§6.4 第三条
强制修正（指数红 + 主线集中度骤降 → 降一档）在回放中**不触发**；② 炸板次数仅补同日封存板池的盘中
观测，日线触板未封单列；③ B4 板块龙头口径不可得 → ``hit_pullback`` 的 ``theme_rank`` 一律传 1
（不筛板块龙头），退化为「近 10 日 ≥3 板 + 断板状态 + 回踩 6/12 日线」——**v1.10 起生产侧已按
昨日连板高度筛板块龙头（SPEC §6.3 位次口径注）⇒ 本项读数是「严格口径的乐观上界」，比率
不可外推**到生产事件集（生产候选 ⊆ 本项事件集）；④ B5 揉搓线题材前置条件
不可得 → ``theme_alive`` 一律 True（纯 K 线口径）；⑤ B4/B5 评估域 = 「近 10 日内至少 1 次涨停」
的活跃子集（bc 战法语境），不是全市场基线，触发率不可与全市场口径混读；⑥ B8 六腿**全部接线**
（2026-09-13：超跌 = 当日横截面 ``−ret60`` 分位；送转 = 每股公积金（**公告日 PIT**）+ 小市值 +
披露前窗口；股权 = 近 90 日增持/减持公告），但送转/股权两腿**各有数据源覆盖起点**（披露日历
快照年 / ``documents`` 最早发布日）—— 窗口落在覆盖之外的交易日该腿传 ``None``（**不可算**，
不冒充「未命中」，见 ``disclosure.coverage_bounds`` 注释与 ``diag.b8_*``）；小市值腿用**当期**
流通股本近似历史（与生产同源局限）；⑦ 超跌分位**分母** = 当日**可投域**（E1-E3 通过）的
``ret60`` 集，生产用 ``investable ∪ 当日涨停码``（``pools.market_codes``；``investable`` 本身
已排除 ST/退市/上市不足 60 日/停牌超限，见 ``universe.py``）—— 两侧都属「可投域系」，差在
涨停码是否入分母与 E2/E3 边界，分位值有轻微差异，阈值附近的判定可能翻转。

排除规则（与 P0 一致，E1/E2 缺失一律剔除样本，不估算补位）: E1 名称含 ST/退（**当前名称近似
历史，已知局限**）；E2 上市未满 60 交易日；E3 当日无成交；E4 一字板（**仅对「买不进」类统计
生效**：B3/B4/B5/B7/B8 触发日；B2 市场广度口径不剔除，与 P0-B9 同处置）。

CLI: ``python -m my_trader_pkg.intel.bc.baserate_stage [--start 20230101] [--end YYYYMMDD]``

分层实现（2026-09-12 按行数棘轮拆分，语义零改动）: 本模块 = 取数与回放 + payload 装配 + CLI
+ 对外再导出；纯函数统计层在 ``baserate_stage_stats``，人读报告渲染层在 ``baserate_stage_md``。
``_f`` / ``_stats`` / ``_pct`` / ``render_md`` 等既有名字由本模块**显式再导入**（保持既有调用面）。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import math
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text
from my_trader_pkg.intel import config as intel_config
from my_trader_pkg.intel import store as intel_store
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import disclosure as bcdis
from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc import factors as bcfactors
from my_trader_pkg.intel.bc import fetch as bcfetch

# 显式再导出两层的 __all__ 名字，保留调用面及对象身份。
# 契约钉子 = tests/bc/test_baserate_stage.py::test_reexport_identity_matches_layers。
from my_trader_pkg.intel.bc.baserate_stage_md import (
    _bucket_gap,
    _count_row,
    _gaps,
    _stat_row,
    _tbl,
    render_md,
)
from my_trader_pkg.intel.bc.baserate_stage_stats import (
    _ACTIVE_LIMIT_DAYS,
    _BANNED_TOKENS,
    _BOARD_BUCKETS,
    _FOCUS_MONTHS,
    _ICE,
    _ICE_GROUPS,
    _MIN_BUCKET_SAMPLES,
    _NEW_LISTING_SKIP_DAYS,
    _PATTERN_KEYS,
    _QUINTILES,
    _as_date,
    _banned,
    _board_bucket,
    _date_ratio,
    _fill_event_returns,
    _f,
    _finite,
    _norm_day,
    _pct,
    _quintile_edges,
    _quintile_of,
    _ratio,
    _ratio_stats,
    _return_block,
    _rolling,
    _share,
    _stats,
    _three_day_returns,
    _threshold_key,
    aggregate_bonus,
    aggregate_fusing,
    aggregate_ice_continuation,
    aggregate_ice_days,
    aggregate_patterns,
    aggregate_premium,
    aggregate_recog_quintiles,
)
from my_trader_pkg.intel.bc.market_loader import jgjj_asof, jgjj_pit_rows
from my_trader_pkg.intel.bc.params import BcParams, load_bc_params

# 形态扫描辅助已原样搬迁到 ``bc.patterns``（2026-09-13 纯搬迁）；此处再导入保持既有调用面
from my_trader_pkg.intel.bc.patterns import (
    _scan_patterns,
    _window_bars,
)
from my_trader_pkg.intel.board_series_common import (
    consecutive_boards,
    is_limit_down_bar,
    is_limit_up_bar,
    is_touched_limit,
)

logger = logging.getLogger("intel.bc.baserate_stage")

_RAW_FIELDS = ("open", "high", "low", "close", "volume", "amount", "preClose")
_ADJ_FIELDS = ("open", "close")
_SECTOR_ALL_A = "沪深A股"
_ONE_WORD_EPS = 1e-6
# 涨停判定必要条件预筛（全档位最小 5%，留按分取整容差）：只减少权威判定调用次数，判定本身
# 仍走 board_series_common，不改变任何样本归属。
_LIMIT_PREFILTER = 0.04
#: 60 日收益窗口 = 61 根 bar（当日 + 前 60），与生产 ``market_loader`` 的 61 根窗口同口径
_RET60_SPAN = 61
#: 财务面取数回看（自然日）：覆盖 4 个季度报告期 + 公告滞后，与生产 ``_fetch_jgjj`` 同口径
_FIN_LOOKBACK_DAYS = 400


def _fetch(
    xtdata: Any, syms: list[str], start: str, end: str, diag: dict[str, int], dividend_type: str
) -> dict[str, Any]:
    """全市场分片取日线，覆盖与故障写进报告诊断。"""
    return bcfetch.fetch_1d_frames(
        xtdata,
        syms,
        start,
        end,
        fields=_RAW_FIELDS if dividend_type == "none" else _ADJ_FIELDS,
        dividend_type=dividend_type,
        progress=lambda done, total: logger.info(
            "取数进度 %d/%d（%s）", done, total, dividend_type
        ),
        logger=logger,
        diag=diag,
    ).frames


def _panel(frame: Any, fields: Sequence[str]) -> tuple[list[str], dict[str, np.ndarray]]:
    """DataFrame → (日期升序 ``YYYYMMDD``, 字段 float ndarray)；缺列以 NaN 填充。"""
    days_raw = [_norm_day(x) for x in frame.index]
    order = np.argsort(np.asarray(days_raw))
    days = [days_raw[i] for i in order]
    cols: dict[str, np.ndarray] = {}
    for name in fields:
        cols[name] = (
            np.asarray(frame[name].to_numpy(), dtype="float64")[order]
            if name in frame.columns
            else np.full(len(days), float("nan"))
        )
    return days, cols


def _ret60_series(close: np.ndarray, bar_valid: np.ndarray) -> np.ndarray:
    """未复权 ``close`` 的 60 日收益序列（``close[i]/close[j] − 1``，``j`` = 往前第 60 根**有效** bar）。

    与生产 ``bc.market_loader`` 同口径：窗口 = 最近 ``_RET60_SPAN`` 根 ``Bar.valid``（OHLC 全有限
    且为正）的 bar；不足 → NaN（不估算）。**方向陷阱**：超跌分位必须对 **−ret60** 取
    （直接对收益率取分位会把「涨得最多的前 20%」判成超跌，见 ``pools`` 同款口径注）。
    """
    n = int(close.size)
    out = np.full(n, np.nan)
    idx = np.flatnonzero(bar_valid)
    if idx.size < _RET60_SPAN:
        return out
    cur = idx[_RET60_SPAN - 1 :]
    prev = idx[: idx.size - _RET60_SPAN + 1]
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = close[cur] / close[prev] - 1.0
    out[cur] = np.where(np.isfinite(ratio), ratio, np.nan)
    return out


def _build_calendar(xtdata: Any, start: str, end: str) -> tuple[list[str], np.ndarray]:
    """交易日历 = 上证指数 1d（只做对齐，不做判定）；返回 (日期, 指数收盘价)。

    薄包装 —— 实现见 ``bc.fetch.build_index_calendar``（双候选诚实探测，皆失败则抛错）。
    """
    return bcfetch.build_index_calendar(xtdata, start, end, logger=logger)


def _parse_open_date(raw: str) -> _dt.date | None:
    """``OpenDate``（``YYYYMMDD``）→ ``date``；缺失/非法 → None（次新腿按不可得处理，不估算）。"""
    if len(raw) != 8 or not raw.isdigit():
        return None
    try:
        return _dt.date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError:
        return None


def _list_position(open_date: str, calendar: Sequence[str]) -> int | None:
    """上市日 → 交易日历位置（E2 起点）；未知 → None（E2 不生效，如实计 diag）。

    **窗口前上市的老码返回负位置**（``-_NEW_LISTING_SKIP_DAYS``）：日历只在回放窗口内，
    若把「窗口内首个 ≥ OpenDate 的日子」当作上市日，则窗口起点上市的判定会退化成
    「窗口前 60 个交易日全部剔除」（74 日窗口只剩最后 13 日可算，2026-09-12 审计实测
    ``有效统计日 13/74`` 的根因）。老码用负位置表达「早已过次新期」。
    """
    if len(open_date) != 8 or not open_date.isdigit():
        return None
    if calendar and open_date < str(calendar[0]):
        return -int(_NEW_LISTING_SKIP_DAYS)
    return next((i for i, day in enumerate(calendar) if day >= open_date), None)


def _scan_universe(
    xtdata: Any,
    syms: list[str],
    calendar: Sequence[str],
    start: str,
    end: str,
    diag: dict[str, int],
) -> dict[str, dict[str, Any]]:
    """两趟日线按交易日对齐，保留形态、收益及反包判定所需的原价前收和档位。"""
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    cal_pos = {day: i for i, day in enumerate(calendar)}
    raw = _fetch(xtdata, syms, start, end, diag, "none")
    logger.info("原始价帧 %d 个；开始逐码判定（涨停/跌停/炸板/连板）", len(raw))
    codes: dict[str, dict[str, Any]] = {}
    kept_syms: list[str] = []
    for seq, (sym, frame) in enumerate(raw.items()):
        code = str(sym).split(".")[0]
        try:
            det = xtdata.get_instrument_detail(sym) or {}
        except Exception as e:
            logger.debug("instrument detail 失败 %s: %r", sym, e)
            det = {}
        name = str(det.get("InstrumentName") or "")
        if _banned(name):
            diag["excluded_banned"] += 1
            continue
        days, cols = _panel(frame, _RAW_FIELDS)
        n = len(days)
        if n < 3:
            diag["excluded_too_short"] += 1
            continue
        close, pre = cols["close"], cols["preClose"]
        open_, high, low = cols["open"], cols["high"], cols["low"]
        pos = np.asarray([cal_pos.get(day, -1) for day in days], dtype="int64")
        dates = [_as_date(day) for day in days]
        ratio, hratio = _date_ratio(close, pre), _date_ratio(high, pre)
        # 必要条件预筛（全档位最小 5%）：只对可能触板/跌停的行调用权威判定
        ups = np.zeros(n, dtype=bool)
        downs = np.zeros(n, dtype=bool)
        touched = np.zeros(n, dtype=bool)
        for i in np.flatnonzero(np.isfinite(ratio) & (ratio >= _LIMIT_PREFILTER)):
            ups[i] = is_limit_up_bar(close[i], pre[i], code, name, as_of=dates[i])
        for i in np.flatnonzero(np.isfinite(ratio) & (ratio <= 1.0 - _LIMIT_PREFILTER)):
            downs[i] = is_limit_down_bar(close[i], pre[i], code, name, as_of=dates[i])
        for i in np.flatnonzero(np.isfinite(hratio) & (hratio >= _LIMIT_PREFILTER)):
            touched[i] = is_touched_limit(high[i], pre[i], code, name, as_of=dates[i])
        open_date_raw = str(det.get("OpenDate") or "")
        list_pos = _list_position(open_date_raw, calendar)
        if list_pos is None:
            diag["e2_open_date_unknown"] += 1
        e2 = (pos - list_pos) >= _NEW_LISTING_SKIP_DAYS if list_pos is not None else True
        # 与生产同口径：股本用当期快照，60 日收益用最近 61 根四价有效的原价日线。
        fs = _f(det.get("FloatVolume"))
        code_bar_valid = (
            np.isfinite(open_)
            & (open_ > 0)
            & np.isfinite(high)
            & (high > 0)
            & np.isfinite(low)
            & (low > 0)
            & np.isfinite(close)
            & (close > 0)
        )
        codes[code] = {
            "days": days,
            "dates": dates,
            "pos": pos,
            "n": n,
            "list_pos": list_pos,
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "pre_close": pre,
            "limit_pct": [
                limit_pct_for(code, name, day) if hit else None
                for day, hit in zip(dates, touched, strict=True)
            ],
            "volume": cols["volume"],
            "amount": cols["amount"],
            "ups": ups,
            "downs": downs,
            "touched": touched,
            "one_word": ups
            & (np.abs(open_ - high) < _ONE_WORD_EPS)
            & (np.abs(open_ - low) < _ONE_WORD_EPS)
            & (np.abs(open_ - close) < _ONE_WORD_EPS),
            # 连板数 = board_series_common 权威（交易日历回溯，长假不清零）
            "boards": np.asarray(consecutive_boards([bool(x) for x in ups], dates), dtype="int16"),
            "eligible": (
                np.isfinite(close + pre + open_ + high + low)
                & (close > 0)
                & (pre > 0)
                & (cols["volume"] > 0)
                & (cols["amount"] > 0)
                & e2
                & (pos >= 0)
            ),
            "aopen": np.full(n, np.nan),
            "aclose": np.full(n, np.nan),
            "float_shares": fs if (math.isfinite(fs) and fs > 0) else None,
            "ret60": _ret60_series(close, code_bar_valid),
            "list_date": _parse_open_date(open_date_raw),
        }
        kept_syms.append(str(sym))
        if seq and seq % 1000 == 0:
            logger.info("判定进度 %d/%d（保留 %d）", seq, len(raw), len(codes))
    del raw
    logger.info("原始价面完成：保留 %d 码；取前复权面（收益口径）", len(codes))
    adj = _fetch(xtdata, kept_syms, start, end, diag, "front")
    for sym, frame in adj.items():
        cd = codes.get(str(sym).split(".")[0])
        if cd is None:
            continue
        days, cols = _panel(frame, _ADJ_FIELDS)
        by_day = {day: (cols["open"][k], cols["close"][k]) for k, day in enumerate(days)}
        nan = float("nan")
        cd["aopen"] = np.asarray([by_day.get(d, (nan, nan))[0] for d in cd["days"]])
        cd["aclose"] = np.asarray([by_day.get(d, (nan, nan))[1] for d in cd["days"]])
    del adj
    diag["adj_missing"] += sum(1 for cd in codes.values() if not np.isfinite(cd["aclose"]).any())
    logger.info("前复权面完成（缺复权面 %d 码 → 其收益样本按 NaN 剔除）", diag["adj_missing"])
    return codes


def _scan_market(
    codes: dict[str, dict[str, Any]],
    n_days: int,
    diag: dict[str, int],
    *,
    break_counts: dict[int, dict[str, int | None]] | None = None,
) -> dict[str, Any]:
    """逐码扫描 → 日度累积（广度/等权收益两口径）+ 五档输入面（涨停行/跌停集/收盘）+ 横截面。"""
    up_cnt = np.zeros(n_days, dtype="int64")
    tot_cnt = np.zeros(n_days, dtype="int64")
    base_up = np.zeros(n_days, dtype="int64")
    base_tot = np.zeros(n_days, dtype="int64")
    ret_sum = np.zeros(n_days, dtype="float64")
    base_sum = np.zeros(n_days, dtype="float64")
    base3_tot = np.zeros(n_days, dtype="int64")
    base3_sum = np.zeros(n_days, dtype="float64")
    valid_cnt = np.zeros(n_days, dtype="int64")
    touch_unsealed = np.zeros(n_days, dtype="int64")
    counts_by_day = break_counts or {}
    zt_rows: dict[int, list[dict[str, Any]]] = defaultdict(list)
    zt_close: dict[int, dict[str, float]] = defaultdict(dict)
    down_codes: dict[int, set[str]] = defaultdict(set)
    day_amounts: dict[int, list[np.ndarray]] = defaultdict(list)
    day_closes: dict[int, list[np.ndarray]] = defaultdict(list)
    # 超跌腿的当日横截面（负收益分位分母）；与 day_closes 同形态按日累积
    day_ret60: dict[int, list[np.ndarray]] = defaultdict(list)
    for seq, (code, cd) in enumerate(codes.items()):
        pos, n = cd["pos"], cd["n"]
        one_word, eligible, close = cd["one_word"], cd["eligible"], cd["close"]
        valid_cnt += np.bincount(pos[pos >= 0], minlength=n_days)[:n_days]
        adj = np.zeros(n, dtype=bool)
        adj[:-1] = (pos[:-1] >= 0) & (pos[1:] == pos[:-1] + 1)  # 相邻性（交易日历）
        # 收益率口径（与 P0 baserate.py 一致）：比值 − 1；漏减 1 会让均值 ≈ 100%、
        # 胜率 ≈ 100%、超额 ≈ −99%（2026-09-12 审计实测的三处失真同源）
        r1 = _date_ratio(cd["aclose"][1:], cd["aclose"][:-1]) - 1.0
        mask = eligible[:-1] & adj[:-1] & np.isfinite(r1)  # 逐 bar「次日可算」掩码
        eff, vals = pos[1:][mask], r1[mask]
        np.add.at(up_cnt, eff, (vals > 0).astype("int64"))
        np.add.at(tot_cnt, eff, 1)
        np.add.at(ret_sum, eff, vals)
        keep = mask & ~one_word[:-1]  # E4：买入日一字板（买不进）不入 B1 口径基线
        np.add.at(base_up, pos[1:][keep], (r1[keep] > 0).astype("int64"))
        np.add.at(base_tot, pos[1:][keep], 1)
        np.add.at(base_sum, pos[1:][keep], r1[keep])
        r3 = _three_day_returns(cd["aclose"], pos)
        keep3 = eligible[:-3] & ~one_word[:-3] & np.isfinite(r3)
        np.add.at(base3_tot, pos[3:][keep3], 1)
        np.add.at(base3_sum, pos[3:][keep3], r3[keep3])
        diag["excluded_one_word_baseline"] += int((mask & one_word[:-1]).sum())
        sel = np.flatnonzero(eligible)
        if sel.size:
            for p in np.unique(pos[sel]).tolist():
                picked = pos[sel] == p
                day_amounts[p].append(cd["amount"][sel[picked]])
                day_closes[p].append(close[sel[picked]])
                day_ret60[p].append(cd["ret60"][sel[picked]])
        unsealed = cd["touched"] & ~cd["ups"] & (pos >= 0) & np.isfinite(close) & (close > 0)
        np.add.at(touch_unsealed, pos[unsealed], 1)
        for i in np.flatnonzero(cd["ups"]):
            p = int(pos[i])
            if p < 0:
                continue
            zt_rows[p].append(
                {
                    "code": code,
                    "industry": "",
                    "board_count": int(cd["boards"][i]),
                    "break_times": counts_by_day.get(p, {}).get(code),
                }
            )
            # 涨停日前中后三日收盘（board_ecology 溢价指标只需 D-1/D 涨停股收盘）
            for j in (i - 1, i, i + 1):
                if 0 <= j < n and int(pos[j]) >= 0:
                    zt_close[int(pos[j])].setdefault(code, float(close[j]))
        for i in np.flatnonzero(cd["downs"]):
            if int(pos[i]) >= 0:
                down_codes[int(pos[i])].add(code)
        if seq and seq % 1000 == 0:
            logger.info("市场扫描进度 %d/%d", seq, len(codes))
    diag["break_times_known"] = sum(
        r["break_times"] is not None for rs in zt_rows.values() for r in rs
    )
    diag["break_times_unknown"] = sum(map(len, zt_rows.values())) - diag["break_times_known"]
    diag["touch_unsealed"] = int(touch_unsealed.sum())
    return {
        "up_cnt": up_cnt,
        "tot_cnt": tot_cnt,
        "ret_sum": ret_sum,
        "base_up": base_up,
        "base_tot": base_tot,
        "base_sum": base_sum,
        "mean_r3": _date_ratio(base3_sum, base3_tot),
        "samples_r3": base3_tot,
        "valid_cnt": valid_cnt,
        "zt_rows": zt_rows,
        "touch_unsealed": touch_unsealed,
        "zt_close": zt_close,
        "down_codes": down_codes,
        "day_amounts": day_amounts,
        "day_closes": day_closes,
        "day_ret60": day_ret60,
    }


def _day_rows(
    market: dict[str, Any],
    calendar: Sequence[str],
    index_close: np.ndarray,
    cfg: Any,
    params: BcParams,
    diag: dict[str, int],
) -> list[dict[str, Any]]:
    """逐日: ``board_ecology`` → ``classify_stage`` → 五档/冰点计数/次日广度与指数收益。"""
    from my_trader_pkg.intel.st import env as stenv
    from my_trader_pkg.intel.st import indicators as sti

    zt_rows, zt_close, down_codes = market["zt_rows"], market["zt_close"], market["down_codes"]
    tot_cnt, up_cnt = market["tot_cnt"], market["up_cnt"]
    base_tot, base_sum, valid_cnt = market["base_tot"], market["base_sum"], market["valid_cnt"]
    peak_valid = int(valid_cnt.max()) if len(calendar) else 0
    index_ret = np.full(len(calendar), np.nan)
    index_ret[1:] = _date_ratio(index_close[1:], index_close[:-1]) - 1.0  # 同上：收益率而非比值
    stages: list[str] = []
    rows: list[dict[str, Any]] = []
    prev_mainline: float | None = None
    for p, day in enumerate(calendar):
        ind = sti.board_ecology(
            zt_today=zt_rows.get(p) or [],
            zt_prev=zt_rows.get(p - 1) or [],
            closes_today=zt_close.get(p) or {},
            closes_prev=zt_close.get(p - 1) or {},
            limit_down_codes=down_codes.get(p) or set(),
            min_samples=int(cfg.st_min_samples),
            min_prev_cov=float(cfg.st_prev_cov_floor) / 100.0,
        )
        stage, _coeff, _score, notes = stenv.classify_stage(
            limit_up_cnt=ind["limit_up_cnt"],
            limit_down_cnt=ind["limit_down_cnt"],
            promote_rate=ind["promotion_rate"],
            break_rate=ind["break_rate"],
            yest_board_prem=ind["yest_board_prem"],
            board_prem=ind["board_prem"],
            ice_cnt=float(cfg.st_zt_cnt_ice),
            dt_cnt=float(cfg.st_dt_cnt_recede),
            hot_cnt=float(cfg.st_zt_cnt_hot),
            break_recede=float(cfg.st_break_rate_recede),
            promo_floor=float(cfg.st_promo_floor),
            prem_strong=float(cfg.st_prem_strong),
            coeffs=stenv.coeffs_from_cfg(cfg),
            index_ret=float(index_ret[p]) if math.isfinite(index_ret[p]) else None,
            mainline_conc=ind["mainline_conc"],
            prev_mainline_conc=prev_mainline,
            index_protect_pct=float(cfg.st_index_protect_pct),
            mainline_drop_abs=float(cfg.st_mainline_drop_abs),
            intraday_optional=True,
        )
        prev_mainline = ind["mainline_conc"]
        coverage = round(int(valid_cnt[p]) / peak_valid, 6) if peak_valid else 0.0
        data_ok = bool(
            p > 0
            and coverage >= float(cfg.st_cov_hard_pct) / 100.0
            and ind["limit_up_cnt"] > 0
            and zt_rows.get(p - 1)
        )
        daily_ready = (
            data_ok and ind["promotion_rate"] is not None and ind["yest_board_prem"] is not None
        )
        stage_known = daily_ready and ind["break_rate"] is not None
        stages.append(stage if stage_known else "")
        n_tot = int(tot_cnt[p])
        rows.append(
            {
                "date": day,
                "stage": stage if stage_known else None,
                "observation_stage": stage if daily_ready and not stage_known else None,
                "ice_streak": bcenv.count_ice_streak(stages) if stage_known else None,
                "breadth_same": round(int(up_cnt[p]) / n_tot, 6) if n_tot else None,
                "index_ret_same": round(float(index_ret[p]), 6)
                if math.isfinite(index_ret[p])
                else None,
                "limit_up_cnt": int(ind["limit_up_cnt"]),
                "limit_down_cnt": int(ind["limit_down_cnt"]),
                "break_rate": ind["break_rate"],
                "touch_unsealed_cnt": int(market["touch_unsealed"][p]),
                "promote_rate": ind["promotion_rate"],
                "yest_board_prem": ind["yest_board_prem"],
                "prem_samples": int(ind["samples"] or 0),
                "coverage": coverage,
                "data_ok": data_ok,
                "market_mean_r1": round(float(base_sum[p]) / int(base_tot[p]), 6)
                if int(base_tot[p])
                else None,
                "notes": notes,
            }
        )
    for p, row in enumerate(rows):
        has_next = p + 1 < len(rows)
        n_tot = int(tot_cnt[p + 1]) if has_next else 0
        idx_next = index_ret[p + 1] if has_next else np.nan
        row["next_stage"] = rows[p + 1]["stage"] if has_next else None
        row["breadth_next"] = round(int(up_cnt[p + 1]) / n_tot, 6) if n_tot else None
        row["index_ret_next"] = round(float(idx_next), 6) if math.isfinite(idx_next) else None
        row["data_ok"] = row["data_ok"] and has_next
    kept = [r for r in rows if r["data_ok"]]
    diag["days_excluded_data"] += len(rows) - len(kept)
    diag["days_stage_unknown"] = sum(row["stage"] is None for row in kept)
    logger.info("五档回放完成：有效统计日 %d/%d", len(kept), len(rows))
    return kept


def _scan_events(
    codes: dict[str, dict[str, Any]],
    calendar: Sequence[str],
    day_rows: Sequence[dict[str, Any]],
    params: BcParams,
    market: dict[str, Any],
    diag: dict[str, int],
) -> list[dict[str, Any]]:
    """B3/B7/B8 事件面: 涨停事件（E1-E4 通过）+ 溢价/收益 + 辨识度/副属性。"""
    mean_by_day = {r["date"]: r.get("market_mean_r1") for r in day_rows}
    mean3, samples3 = market["mean_r3"], market["samples_r3"]
    events: list[dict[str, Any]] = []
    for seq, (code, cd) in enumerate(codes.items()):
        for i in np.flatnonzero(cd["ups"] & cd["eligible"]):
            p = int(cd["pos"][i])
            if p < 0:
                continue
            if cd["one_word"][i]:
                diag["excluded_one_word_event"] += 1
                continue
            if p + 1 >= len(calendar):
                diag["excluded_no_next_day"] += 1
                continue
            events.append(
                {
                    "date": calendar[p],
                    "pos": p,
                    "code": code,
                    "idx": int(i),
                    "boards": int(cd["boards"][i]),
                    "board_bucket": _board_bucket(int(cd["boards"][i])),
                    "mean_next": mean_by_day.get(calendar[p + 1]),
                    "mean_next3": float(mean3[p + 3])
                    if p + 3 < len(calendar) and samples3[p + 3]
                    else None,
                    "market_samples_r3": int(samples3[p + 3]) if p + 3 < len(calendar) else 0,
                }
            )
        if seq and seq % 1000 == 0:
            logger.info("事件面进度 %d/%d（涨停事件 %d）", seq, len(codes), len(events))
    logger.info("涨停事件（E1-E4 通过）%d 条；补收益面", len(events))
    for ev in events:
        _fill_event_returns(codes[ev["code"]], ev, diag)
    logger.info("收益面完成；补辨识度/副属性（按日横截面分位）")
    _fill_event_factors(codes, events, params, market, diag)
    return events


def _iso_day(day: str) -> str:
    """``YYYYMMDD`` → ``YYYY-MM-DD``（documents/披露日历的日期口径）。"""
    return f"{day[:4]}-{day[4:6]}-{day[6:8]}"


def _load_equity_events(
    db_path: Any, start: str, end: str
) -> tuple[dict[str, set[str]], bool, str]:
    """股权变动公告按**发布日**分桶 → ``({publish_date: {裸码}}, 读取是否成功, 覆盖起点)``。

    只读走 ``intel_store.read_only_rows``（**不实例化 IntelStore** —— 其 ``__init__`` 带
    ``PRAGMA``/DDL/迁移写副作用，回放不得触发）；SQL 与 ``IntelStore.documents_by_event_kinds``
    **同一份文本**（``documents_event_kinds_sql``），行解析同调
    ``bcdis.equity_event_codes_from_rows``（禁第二实现）。第二返回值为 False 时调用方把该腿整体
    置 **None（不可算）** 而非 False —— 数据源失败 ≠ 空结论（``pool_write_retract_guard`` 同纪律）。

    ``start``/``end`` 必须是 ISO ``YYYY-MM-DD``（``documents.publish_date`` 的口径）。传
    ``YYYYMMDD`` 会让字符串比较把**全部**行判成窗口外、静默读成「无事件」（2026-09-13 冒烟
    实测 ``b8_equity_days=0``，股权腿 hit 恒 0 却毫无提示）——故此处**硬校验格式**：
    宁可炸回放，也不出静默空结论。

    **覆盖起点 = 本次实读到的股权族行里最早的 ``publish_date``**（第三返回值）。**不得**改用
    ``documents`` 全表 ``MIN(publish_date)``：该值由两行 1 月的无关 ``irm`` 文档决定
    （2026-01-23），而股权族行首现 **2026-03-11**（且 3/5 月各仅 3/5 行）—— 用全表 MIN 会把
    2026-04-23~07-31 这 46 个「回看窗口整体落在稀疏期」的交易日判成**可算**，miss 侧于是被
    数据缺口灌满，正是本闸要消灭的那类失真（审计 F1，2026-09-13 实测：全表 MIN→98 可算日，
    股权族 MIN→68 可算日）。
    """
    if "-" not in start or "-" not in end:
        raise ValueError(
            f"股权事件窗口须为 ISO 日期（YYYY-MM-DD），收到 start={start!r} end={end!r}"
        )
    by_day: dict[str, set[str]] = defaultdict(set)
    ok = True
    cov_start = ""
    for direction, kinds in intel_store.EQUITY_EVENT_KINDS:
        try:
            rows = intel_store.read_only_rows(
                db_path,
                intel_store.documents_event_kinds_sql(len(kinds)),
                (direction, *kinds, start, end),
            )
        except Exception as e:  # 读取失败留痕，不静默当「无事件」
            logger.warning("股权事件只读查询失败 direction=%s: %r", direction, e)
            ok = False
            continue
        for row in rows:
            day = str(row["publish_date"] or "")
            if not day:
                continue
            by_day[day] |= bcdis.equity_event_codes_from_rows([dict(row)])
            if not cov_start or day < cov_start:
                cov_start = day
    return dict(by_day), ok, cov_start


def _equity_day_covered(day_iso: str, cov_start: str, window_days: int) -> bool:
    """股权腿覆盖闸：回看窗口起点 ``d − window_days`` 是否**不早于**股权族行覆盖起点。

    覆盖起点 = ``_load_equity_events`` 实读到的股权族最早 ``publish_date``（见其 docstring：
    **不是**全表 MIN）。起点未知（``""``）按**不可算**处理（保守，不把「不知道」当「没有」）。
    """
    if not cov_start:
        return False
    day = _dt.date.fromisoformat(day_iso)
    start = (day - _dt.timedelta(days=max(1, int(window_days)))).isoformat()
    return start >= cov_start


def _equity_codes_asof(
    events_by_day: dict[str, set[str]], day_iso: str, window_days: int
) -> set[str]:
    """近 ``window_days`` 自然日（**含当日**）窗口内的股权事件码并集（与生产同口径）。"""
    start = (
        _dt.date.fromisoformat(day_iso) - _dt.timedelta(days=max(1, int(window_days)))
    ).isoformat()
    out: set[str] = set()
    for day, codes in events_by_day.items():
        if start <= day <= day_iso:
            out |= codes
    return out


def _fill_event_factors(
    codes: dict[str, dict[str, Any]],
    events: list[dict[str, Any]],
    params: BcParams,
    market: dict[str, Any],
    diag: dict[str, int],
) -> None:
    """事件因子面: 辨识度 + 副属性（权威 ``bc.factors``；缺数据项进 missing 不估算）。

    B8 六腿输入（2026-09-13 接线，此前 超跌/送转/股权 三腿恒传 None ⇒ 全部事件
    ``uncomputable``）：超跌 = 当日横截面 ``−ret60`` 分位；送转 = 每股公积金（**公告日
    PIT**）+ 小市值 + 披露前窗口；股权 = 近 90 日增持/减持公告。**覆盖闸**：送转/股权两腿
    各有数据源覆盖起点（披露日历快照年 / ``documents`` 最早发布日），窗口落在覆盖之外时
    一律传 ``None``（不可算）而非 ``False`` —— 否则「数据源没覆盖的那几年」会被当成
    「确实没命中」灌进 miss 侧，把基率稀释成假的「无增量」。
    """
    by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for ev in events:
        by_day[ev["date"]].append(ev)
    zt_rows = market["zt_rows"]
    window_len = max(int(params.bonus_new_high_days), _ACTIVE_LIMIT_DAYS)
    jgjj_pit = market.get("jgjj_pit") or {}
    equity_by_day = market.get("equity_by_day") or {}
    equity_ok = bool(market.get("equity_ok"))
    equity_cov_start = str(market.get("equity_cov_start") or "")
    disc_cal = market.get("disclosure_cal") or {}
    disc_cov = market.get("disclosure_cov")
    sr_days = int(params.bonus_sr_window_days)
    eq_window = int(params.bonus_equity_window_days)
    for seq, (_day, rows) in enumerate(sorted(by_day.items())):
        p = rows[0]["pos"]
        amounts = _day_list(market["day_amounts"].get(p))
        closes = _day_list(market["day_closes"].get(p))
        # ``.get`` 兜底：夹具/旧 payload 可能没有该键 → 空横截面 ⇒ 超跌腿判不可算（非 0）
        neg_ret60 = [-v for v in _day_list((market.get("day_ret60") or {}).get(p))]
        day_iso = _iso_day(_day)
        sr_ok = bcdis.sr_window_covered(disc_cov, _as_date(_day), max_days=sr_days)
        eq_day_ok = equity_ok and _equity_day_covered(day_iso, equity_cov_start, eq_window)
        eq_codes = _equity_codes_asof(equity_by_day, day_iso, eq_window) if eq_day_ok else set()
        diag["b8_sr_window_days"] += int(sr_ok)
        diag["b8_equity_window_days"] += int(eq_day_ok)
        market_max = max((int(r["board_count"]) for r in (zt_rows.get(p) or [])), default=0)
        for ev in rows:
            cd, i = codes[ev["code"]], ev["idx"]
            window = _window_bars(cd, i, window_len)
            amount = float(cd["amount"][i]) if math.isfinite(cd["amount"][i]) else None
            close = float(cd["close"][i]) if math.isfinite(cd["close"][i]) else None
            score, detail = bcfactors.recognizability(
                params,
                board_count=ev["boards"],
                market_max_board=market_max,
                amount=amount,
                universe_amounts=amounts,
                close=close,
                universe_closes=closes,
                bars=window,
                seat_hit=False,
                popularity_rank=None,
                popularity_universe=None,
            )
            ev["recog"] = round(float(score), 6)
            diag["recog_total"] += 1
            for key in detail.get("missing") or ():
                diag[f"recog_missing_{key}"] += 1
            # 超跌腿：当日横截面 −ret60 分位（与生产 ``pools`` 同调 ``bc.bars.pct_rank``；
            # 方向必须取负值 —— 直接对收益率取分位会把「涨得最多的前 20%」判成超跌）
            ret60_i = _f(cd["ret60"][i])
            drawdown_rank = bcbars.pct_rank(-ret60_i, neg_ret60) if math.isfinite(ret60_i) else None
            # 小市值腿：流通股本（当期快照）× 当日收盘（与生产同源近似）
            shares = cd.get("float_shares")
            float_mv = (
                float(shares) * close if (shares and close is not None and close > 0) else None
            )
            _bonus, bonus_detail = bcfactors.bonus_attrs(
                params,
                bars=window,
                close=close,
                list_days_ago=_list_days_ago(cd, i),
                drawdown_pct_rank=drawdown_rank,
                jgjj=jgjj_asof(jgjj_pit.get(ev["code"]) or (), _as_date(ev["date"])),
                small_cap=(
                    None if float_mv is None else float_mv / 1e8 <= float(params.bonus_small_cap_yi)
                ),
                sr_window=(
                    bcdis.in_sr_window(disc_cal, ev["code"], _as_date(ev["date"]), max_days=sr_days)
                    if sr_ok
                    else None
                ),
                equity_event=(ev["code"] in eq_codes) if eq_day_ok else None,
            )
            ev["bonus_hits"] = list(bonus_detail.get("hits") or [])
            ev["bonus_missing"] = list(bonus_detail.get("missing") or [])
        if seq and seq % 100 == 0:
            logger.info("因子面进度 %d/%d 日（事件 %d）", seq, len(by_day), len(events))


def _day_list(fragments: list[np.ndarray] | None) -> list[float]:
    """日横截面碎片 → Python list（``pct_rank`` 输入形态；空 → 空表）。"""
    return np.concatenate(fragments).tolist() if fragments else []


def _list_days_ago(cd: dict[str, Any], idx: int) -> int | None:
    """事件日距上市日的**自然日**数（次新属性口径，与生产 ``market_loader`` 同口径）。

    生产用 ``(biz_date − OpenDate).days``（自然日，取 ``max(0, …)``）。此前回放用「日历位置差」
    （**交易日**）**且**窗口前上市的老码被 ``_list_position`` 的负哨兵折成 ``pos + 60``
    ⇒ 窗口前 ~305 个交易日里**所有**老码都落进「上市未满 365」被判成次新：9 交易日冒烟实测
    ``new_listing`` hit 426 / miss 0（全员命中），`new_listing` 腿的基率因此不可用
    （2026-09-13 接线 B8 时实测发现）。改为直接读上市日算自然日。上市日未知 → None（不估算）。
    """
    listed = cd.get("list_date")
    if listed is None:
        return None
    return max(0, (cd["dates"][idx] - listed).days)


def _baseline_stats(market: dict[str, Any]) -> dict[str, Any]:
    """本窗口 B1 对照基线（E4 已剔 / 含一字板两口径），与 P0 报告直接可比。"""
    out: dict[str, Any] = {}
    for key, tot_key, sum_key, up_key in (
        ("r1", "base_tot", "base_sum", "base_up"),
        ("r1_wide", "tot_cnt", "ret_sum", "up_cnt"),
    ):
        total = int(market[tot_key].sum())
        if total:
            out[key] = {
                "count": total,
                "mean": round(float(market[sum_key].sum()) / total, 6),
                "win_rate": round(float(market[up_key].sum()) / total, 6),
            }
    return out


def run(
    start: str,
    end: str,
    *,
    window_note: str = "",
    limit_pool_packs: Sequence[tuple[str, Path, str, Path]] = (),
) -> tuple[dict[str, Any], Path]:
    """跑 P2 基率项并落盘（JSON + MD，幂等原子写）；返回 (payload, json_path)。"""
    from xtquant import xtdata

    params = load_bc_params()
    cfg = intel_config.IntelConfig.from_env()
    syms = list(xtdata.get_stock_list_in_sector(_SECTOR_ALL_A) or [])
    if not syms:
        raise RuntimeError(f"标的池为空: get_stock_list_in_sector({_SECTOR_ALL_A})")
    calendar, index_close = _build_calendar(xtdata, start, end)
    diag: dict[str, int] = defaultdict(int)
    codes = _scan_universe(xtdata, syms, calendar, start, end, diag)
    break_counts = bcfetch.load_break_counts(limit_pool_packs, calendar, diag)
    market = _scan_market(codes, len(calendar), diag, break_counts=break_counts)
    # B8 三腿挂到 market；缺数时单腿不可算。财务多取 400 个自然日覆盖季度期，
    # 与生产 ``_fetch_jgjj`` 同口径，由 ``jgjj_asof`` 按公告日取 PIT。
    fin_start = (_as_date(start) - _dt.timedelta(days=_FIN_LOOKBACK_DAYS)).strftime("%Y%m%d")
    market["jgjj_pit"] = jgjj_pit_rows(xtdata, syms, fin_start, end)
    eq_by_day, eq_ok, eq_cov_start = _load_equity_events(
        cfg.db_path, _iso_day(start), _iso_day(end)
    )
    market["equity_by_day"], market["equity_ok"], market["equity_cov_start"] = (
        eq_by_day,
        eq_ok,
        eq_cov_start,
    )
    market["disclosure_cal"] = bcdis.load_disclosure_calendar(cfg)
    market["disclosure_cov"] = bcdis.coverage_bounds(market["disclosure_cal"])
    diag["b8_jgjj_codes"] = len(market["jgjj_pit"])
    diag["b8_equity_days"] = len(eq_by_day)
    diag["b8_equity_read_ok"] = int(eq_ok)
    cov = market["disclosure_cov"]
    logger.info(
        "B8 数据面: 财务 %d 码 / 股权公告 %d 日(读取%s) / 披露日历覆盖 %s",
        len(market["jgjj_pit"]),
        len(eq_by_day),
        "成功" if eq_ok else "失败",
        f"{cov[0]}~{cov[1]}" if cov else "缺失",
    )
    day_rows = _day_rows(market, calendar, index_close, cfg, params, diag)
    events = _scan_events(codes, calendar, day_rows, params, market, diag)
    edges = _quintile_edges([e.get("recog") for e in events])
    for ev in events:
        ev["recog_q"] = _quintile_of(ev.get("recog"), edges)
    pattern_events = _scan_patterns(codes, calendar, params, diag)
    evaluated = {k: int(diag.get(f"eval_{k}", 0)) for k in _PATTERN_KEYS}
    last_days = [max(cd["days"]) for cd in codes.values() if cd["days"]]
    thr = (float(params.env_fusing_up_ratio_min), float(params.env_fusing_recover_ratio))
    payload: dict[str, Any] = {
        "spec": "docs/爱在冰川股票池建设方案_SPEC_20260912.md §3.4 P2(B2/B3/B4/B5/B7/B8/B10/B11)",
        "start": start,
        "end": end,
        "window_note": window_note or f"本次窗口 = {start}~{end}",
        "calendar_days": len(calendar),
        "symbols": len(syms),
        "codes_kept": len(codes),
        "last_bar_day": max(last_days) if last_days else "",
        "limit_pool_packs": [list(map(str, pack)) for pack in limit_pool_packs],
        "diag": {k: int(v) for k, v in sorted(diag.items())},
        "params": {
            "schema_version": params.schema_version,
            "premium_next_day_min": params.premium_next_day_min,
            "env_fusing_window": params.env_fusing_window,
            "env_fusing_up_ratio_min": params.env_fusing_up_ratio_min,
            "env_fusing_recover_ratio": params.env_fusing_recover_ratio,
            "pat_pullback_boards_10d": params.pat_pullback_boards_10d,
            "bonus_new_high_days": params.bonus_new_high_days,
            "popularity_neutral_value": params.popularity_neutral_value,
            # B8 六腿输入参数（§6.9 第 6/19-22/28 项）—— 2026-09-13 接线超跌/送转/股权三腿后
            # 一并留痕：报告读者无需回查 TOML 即可对齐本次读数的参数口径（§6.9 纪律③）。
            "bonus_oversold_days": params.bonus_oversold_days,
            "bonus_oversold_pct": params.bonus_oversold_pct,
            "bonus_jgjj_min_yuan": params.bonus_jgjj_min_yuan,
            "bonus_sr_window_days": params.bonus_sr_window_days,
            "bonus_small_cap_yi": params.bonus_small_cap_yi,
            "bonus_equity_window_days": params.bonus_equity_window_days,
        },
        "exclusions": {
            "E1": "名称含 ST/退（当前名称近似历史）",
            "E2": f"上市未满 {_NEW_LISTING_SKIP_DAYS} 交易日",
            "E3": "当日无成交（volume/amount ≤ 0）",
            "E4": "一字板（仅「买不进」类统计的触发日：B3/B4/B5/B7/B8）",
            "adjacency": "T+1 / T+3 必须为紧邻交易日（缺失交易日 = 停牌，样本剔除不拼接）",
        },
        "baseline": _baseline_stats(market),
        "b2": aggregate_ice_days(day_rows, thresholds=thr),
        "b2_continuation": aggregate_ice_continuation(day_rows),
        "b10": aggregate_fusing(
            [r for r in day_rows if r["stage"] == _ICE],
            window=int(params.env_fusing_window),
            up_min=thr[0],
            recover_ratio=thr[1],
        ),
        "b3": aggregate_premium(events, floor=float(params.premium_next_day_min)),
        "b7": aggregate_recog_quintiles(events, edges=edges),
        "b8": aggregate_bonus(events),
        "patterns": aggregate_patterns(pattern_events, evaluated=evaluated),
        "events": len(events),
        "pattern_events": len(pattern_events),
        "day_rows": day_rows,
        "b11_note": "未验证（无人气榜历史回补 → 禁止代理伪造，SPEC §3.4-B11 特殊条款）；回放期人气"
        f"因子一律取参数表中性值 {params.popularity_neutral_value}（见 ``bc.factors.recognizability``）",
    }
    payload["b3"]["recog_quintile_edges"] = list(edges) if edges else None
    payload["gaps"] = _gaps(payload)
    cfg.report_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{start}_{end}"
    json_path = cfg.report_dir / f"bc_baserate_p2_{stamp}.json"
    md_path = cfg.report_dir / f"bc_baserate_p2_{stamp}.md"
    payload["json_path"], payload["md_path"] = str(json_path), str(md_path)
    md = render_md(payload)
    atomic_write_json(json_path, payload)
    atomic_write_text(md_path, md)
    logger.info("P2 基率产物: %s / %s", json_path, md_path)
    print(md)
    return payload, json_path


def main(argv: list[str] | None = None) -> int:
    """CLI 入口（中文日志；默认近 3 年窗口，支持 ``--start/--end`` 缩窗 + 窗口标注）。"""
    from my_trader_pkg.common.tz_utils import now_cn

    ap = argparse.ArgumentParser(
        description="bc P2 基率校验 B2/B3/B4/B5/B7/B8/B10（只读，只出数据不出结论）"
    )
    ap.add_argument("--start", default="20230101")
    ap.add_argument("--end", default=now_cn().date().strftime("%Y%m%d"))
    ap.add_argument("--window-note", default="", help="覆盖报告窗口说明（缩窗实跑须标注）")
    ap.add_argument(
        "--limit-pool-pack",
        action="append",
        nargs=4,
        default=[],
        metavar=("YYYYMMDD", "PATH", "SHA256", "QUALITY_ROOT"),
        help="同日封存涨停池及质量原件目录，可重复传入",
    )
    ap.add_argument("--log-level", default="INFO")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    note = args.window_note or (
        f"本次窗口 = {args.start}~{args.end}"
        + ("" if args.start <= "20230101" else "（**缩窗实跑，非默认近 3 年窗口**，见 §10）")
    )
    packs = [(day, Path(path), sha, Path(root)) for day, path, sha, root in args.limit_pool_pack]
    run(args.start, args.end, window_note=note, limit_pool_packs=packs)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
