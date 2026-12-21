"""bc 验证闭环批 (SPEC 20260912 §10.1/§3.4, 周五 17:10): ``run_bc_validate``。

四件事：① 胜率 × 盈亏比台账（admitted 条目 + 1d 行情 T+1/T+3 机械收益，研究域口径、
不含成本）；② cohort 报告（两轨 / 战法分型切段）；③ 作顶分档滚动校准刷新（§6.6）；
④ §10.1 合格线机械判定（``evaluate_thresholds``）。样本不足一律 ``insufficient_sample``。
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import hashlib
import json
import logging
import math
import time as _time
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import disclosure as bcdis
from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import seats as bcseats
from my_trader_pkg.intel.bc import version_archive
from my_trader_pkg.intel.bc.market_input import BcMarketInputPackError, pack_market_loader
from my_trader_pkg.intel.bc.pools import TOP_TURNOVER_CACHE
from my_trader_pkg.intel.bc.version_archive import VersionArchiveError as ValidateArchiveError

#: 存储读取面可枚举失败只保留一份权威定义（research_pack 导出；测试替身可能抛
#: RuntimeError/TypeError），本模块不复制第二份元组。
from my_trader_pkg.intel.bc.research_pack import STORE_FAILURES
from my_trader_pkg.intel.market_data import MarketInputPack
from my_trader_pkg.intel.market_data.lane_resolver import resolve_lane_input
from my_trader_pkg.intel.market_data.pack import canonical_sha256
from my_trader_pkg.intel.market_data.registry import REQUIREMENT_BORROWS
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.bc.validate")

#: 前向收益回看窗口（交易日）：覆盖 T+3 结果 + 周末/假期顺延
_FORWARD_TD = 6
#: 校准缓存刷新间隔（自然日；§6.6「每月重估」）
_CALIBRATION_REFRESH_DAYS = 30
#: 写入保护（BC-N07）：实到的有效行情日须覆盖滚动窗口的至少 80%。
_CALIBRATION_MIN_DAY_COVERAGE = 0.8
#: 逐日横截面有效读数下限（占可投域比例；复用池层 50% 覆盖率硬线，BC-N07）。
_CALIBRATION_MIN_CROSS_SECTION = 0.5
#: 分档有效样本下限（n < 5 时该档阈值不可当校准值发布，不虚报小样本单档）。
_CALIBRATION_MIN_BUCKET_SAMPLES = 5
#: 席位名册刷新间隔（自然日；名册专用 7 天，消费侧最多滞后一周）。
_ROSTER_REFRESH_DAYS = 7
#: 台账回看窗口（交易日）
_LEDGER_TD = 20

#: 阈值判定受控枚举（§10.1）：达标 / 未达标 / 样本不足不判定 / 基线未注入不判定
VERDICT_PASS = "pass"
VERDICT_FAIL = "fail"
VERDICT_INSUFFICIENT = "insufficient_sample"
VERDICT_NO_BASELINE = "insufficient_baseline"

#: 行情输入留痕模式：pack / 注入 loader；两者都未给即阻断（xtdata 直连已删除）。
MARKET_INPUT_PACK_MODE = "market_input_pack"
MARKET_INPUT_INJECTED_MODE = "injected_loader"
MARKET_INPUT_MISSING_MODE = "missing"
#: 本批在行情包合同中的身份（registry 正式声明借用 bc_scan 需求）。
_VALIDATE_BATCH = "bc_validate"
_PACK_LANE_REQUIREMENT = REQUIREMENT_BORROWS[_VALIDATE_BATCH]


def _blocked_result(code: str, message: str, started: float, **stats: Any) -> dict[str, Any]:
    """写入任何台账/报告/缓存之前拒绝：保留既有验证结论，不用故障空集覆盖。"""
    return {
        "ok": False,
        "degraded": True,
        "blocked": code,
        "preserve_previous": True,
        "message": message,
        "stats": {
            "blocked": code,
            "preserve_previous": True,
            "executable_set": [],
            **stats,
            "elapsed_s": round(_time.perf_counter() - started, 3),
        },
    }


def _pack_market_binding(
    pack: Any, biz_date: _dt.date
) -> tuple[Callable[..., dict[str, Any]], dict[str, Any]]:
    """按本批身份（借用 bc_scan 需求、钉 afterclose）校验 pack 并取 bc_scan 同一装载入口。

    只接受已解析的 ``MarketInputPack``；不可消费即抛错，绝不回退 xtdata。
    """
    if not isinstance(pack, MarketInputPack):
        raise BcMarketInputPackError("bc_validate 只接受已解析的 MarketInputPack")
    purpose = pack.payload.get("purpose")
    evidence = resolve_lane_input(
        pack,
        _VALIDATE_BATCH,
        expected_business_day=biz_date,
        historical_date=biz_date if purpose == "backfill" else None,
    ).evidence
    loader = pack_market_loader(pack)
    if loader is None:
        raise BcMarketInputPackError("bc_validate pack 没有只读行情 adapter")
    return loader, {
        "mode": MARKET_INPUT_PACK_MODE,
        "lane_requirement": _PACK_LANE_REQUIREMENT,
        "pack_id": evidence.get("pack_id"),
        "pack_sha256": evidence.get("pack_sha256"),
        "business_day": evidence.get("business_day"),
    }


def _agg_returns(returns: list[float]) -> dict[str, Any]:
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


def forward_returns(
    bars: list[bcbars.Bar],
    *,
    entry_iso: str,
    horizons: tuple[int, ...] = (1, 3),
    calendar: Sequence[str] | None = None,
) -> dict[str, float | None]:
    """入场日之后的 T+n 机械收益与隔日开盘溢价（PIT：只用 entry 日及之后的数据）。

    **相邻性（2026-09-13 深检补严）**：给定 ``calendar``（全样本交易日并集，升序）时，
    T+n 必须落在**日历紧邻**的那一天，且该标的当日有 bar —— 停牌期间没有 bar 视为
    样本不足（``None``），**不把「停牌一周后的下一根 bar」当 T+1**（对照回放侧
    `patterns._pattern_event` 的严格相邻性，两处口径统一）。
    ``calendar=None`` 时退化为「按该标的自身序列取紧邻 bar」（兼容路径，用于离线单测）。
    """
    idx = next((i for i, b in enumerate(bars) if b.biz_date == entry_iso), None)
    out: dict[str, float | None] = {"open_premium": None}
    for n in horizons:
        out[f"r{n}"] = None
    if idx is None or not bars[idx].valid:
        return out
    base = bars[idx].close
    if base <= 0:
        return out

    def _by_own_series(k: int) -> bcbars.Bar | None:
        if idx + k >= len(bars):
            return None
        return bars[idx + k]

    def _by_calendar(k: int) -> bcbars.Bar | None:
        assert calendar is not None
        pos = {d: i for i, d in enumerate(calendar)}
        ci = pos.get(entry_iso)
        if ci is None or ci + k >= len(calendar):
            return None
        target = calendar[ci + k]
        return next((b for b in bars if b.biz_date == target), None)

    pick = _by_own_series if calendar is None else _by_calendar
    nxt = pick(1)
    if nxt is not None and nxt.valid:
        out["open_premium"] = nxt.open / base - 1.0
    for n in horizons:
        bar = pick(n)
        if bar is not None and bar.valid:
            out[f"r{n}"] = bar.close / base - 1.0
    return out


def build_ledger(
    entries: list[dict[str, Any]],
    bars_by_code: dict[str, list[bcbars.Bar]],
    stages_by_date: dict[str, str],
) -> dict[str, Any]:
    """台账聚合：总体 + 两轨分型切段 + 冰点抄底子集（纯函数，离线可测）。

    ``entries`` 每项 = ``{"biz_date", "ts_code", "track", "play_type",
    "pattern_state", "admitted"}``（``pattern_state`` 由 v1.17 起随载荷提供；
    缺键回落空串，切段按空串归并，不静默丢样本）。
    """
    # 交易日并集 = 全样本 bar 的日期并集（相邻性校验的日历基准；无需额外取数）
    calendar = sorted({b.biz_date for bars in bars_by_code.values() for b in bars})
    rows: list[dict[str, Any]] = []
    dropped_no_bars = 0
    dropped_no_forward = 0
    for e in entries:
        bars = bars_by_code.get(str(e["ts_code"])) or []
        if not bars:
            # 标的已退出可投域/退市 → 行情面取不到：计数留痕（防「台账只统计幸存者」被误读）
            dropped_no_bars += 1
            continue
        fwd = forward_returns(bars, entry_iso=str(e["biz_date"]), calendar=calendar)
        if fwd["r1"] is None and fwd["r3"] is None:
            dropped_no_forward += 1
            continue
        rows.append({**e, **fwd})
    overall = _agg_returns([float(r["r1"]) for r in rows if r["r1"] is not None])
    r3 = _agg_returns([float(r["r3"]) for r in rows if r["r3"] is not None])
    premium = [float(r["open_premium"]) for r in rows if r["open_premium"] is not None]
    premium_hit = round(sum(1 for v in premium if v >= 0) / len(premium), 6) if premium else None
    ice_rows = [r for r in rows if stages_by_date.get(str(r["biz_date"])) == bcenv.STAGE_ICE]
    ice_stat = _agg_returns([float(r["r1"]) for r in ice_rows if r["r1"] is not None])
    by_track: dict[str, Any] = {}
    for track in sorted({str(r["track"]) for r in rows}):
        subset = [float(r["r1"]) for r in rows if str(r["track"]) == track and r["r1"] is not None]
        by_track[track] = _agg_returns(subset)
    by_play: dict[str, Any] = {}
    for play in sorted({str(r["play_type"]) for r in rows}):
        subset = [
            float(r["r1"]) for r in rows if str(r["play_type"]) == play and r["r1"] is not None
        ]
        by_play[play] = _agg_returns(subset)
    # 分型 × 形态态 双维切段（2026-09-21 v1.17）：把 `low_suck` 段拆成
    # 「真·低吸形态命中」与「零形态兜底」两条读数 —— 二者混在一起时该段的
    # 胜率不构成任何战法效果读数（SPEC §8.2 口径精度，不新增 play_type 枚举值）。
    # 键格式 = `<play_type>|<pattern_state>`（两个受控枚举拼接，禁自由文本）。
    by_play_state: dict[str, Any] = {}
    for key in sorted({f"{r['play_type']}|{r.get('pattern_state') or ''}" for r in rows}):
        subset = [
            float(r["r1"])
            for r in rows
            if f"{r['play_type']}|{r.get('pattern_state') or ''}" == key and r["r1"] is not None
        ]
        by_play_state[key] = _agg_returns(subset)
    return {
        "rows": len(rows),
        "dropped_no_bars": dropped_no_bars,
        "dropped_no_forward": dropped_no_forward,
        "r1": overall,
        "r3": r3,
        "nextday_premium_hit": premium_hit,
        "nextday_premium_n": len(premium),
        "ice_buy": ice_stat,
        "by_track": by_track,
        "by_play": by_play,
        "by_play_state": by_play_state,
    }


def evaluate_thresholds(
    p: bcparams.BcParams,
    *,
    r1: dict[str, Any],
    ice_buy: dict[str, Any],
    premium_hit: float | None,
    premium_n: int,
) -> dict[str, Any]:
    """§10.1 合格线的机械达标判定（四态，样本闸优先）——纯函数，离线可测。

    - 主样本 < ``validate_cohort_min_sample`` → 全部 ``insufficient_sample``（§9.1 F7）；
    - 胜率 ≥ ``win_rate_floor`` 或跌破但盈亏比 **>** ``win_rate_relief_pl_ratio`` 仍达标；
    - 盈亏比 **>** ``pl_ratio_floor``（主指标，严格大于）；
    - 冰点抄底成功率按其自身样本独立过闸，达标线 **>** ``ice_buy_success_floor``；
    - 隔日溢价命中率 = 随机基线 + ``premium_hit_plus_pp``；基线由 B1/B3 注入，未注入记 ``insufficient_baseline``。
    """
    floor_n = int(p.validate_cohort_min_sample)
    n_main = int(r1.get("count") or 0)
    win_rate = r1.get("win_rate")
    pl_ratio = r1.get("pl_ratio")
    out: dict[str, Any] = {}

    def _need_more(n: int) -> bool:
        return n < floor_n

    # ---- 胜率（含 §10.1 退路）----
    if _need_more(n_main) or win_rate is None:
        out["win_rate"] = {"verdict": VERDICT_INSUFFICIENT, "value": win_rate, "n": n_main}
    elif float(win_rate) >= p.validate_win_rate_floor:
        out["win_rate"] = {
            "verdict": VERDICT_PASS,
            "value": float(win_rate),
            "n": n_main,
            "note": f"≥ 合格线 {p.validate_win_rate_floor}",
        }
    elif pl_ratio is not None and float(pl_ratio) > p.validate_win_rate_relief_pl_ratio:
        out["win_rate"] = {
            "verdict": VERDICT_PASS,
            "value": float(win_rate),
            "n": n_main,
            "note": (
                f"跌破合格线 {p.validate_win_rate_floor} 但盈亏比 {float(pl_ratio):.4f} "
                f"> 退路门槛 {p.validate_win_rate_relief_pl_ratio}（§10.1 退路）"
            ),
        }
    else:
        out["win_rate"] = {
            "verdict": VERDICT_FAIL,
            "value": float(win_rate),
            "n": n_main,
            "note": f"< 合格线 {p.validate_win_rate_floor} 且退路未成立",
        }

    # ---- 盈亏比（主指标）----
    if _need_more(n_main) or pl_ratio is None:
        out["pl_ratio"] = {"verdict": VERDICT_INSUFFICIENT, "value": pl_ratio, "n": n_main}
    else:
        out["pl_ratio"] = {
            "verdict": (
                VERDICT_PASS if float(pl_ratio) > p.validate_pl_ratio_floor else VERDICT_FAIL
            ),
            "value": float(pl_ratio),
            "n": n_main,
            "note": f"合格线 > {p.validate_pl_ratio_floor}（严格大于）",
        }

    # ---- 冰点抄底成功率（子集样本，独立过闸）----
    n_ice = int(ice_buy.get("count") or 0)
    ice_rate = ice_buy.get("win_rate")
    if _need_more(n_ice) or ice_rate is None:
        out["ice_buy_success"] = {"verdict": VERDICT_INSUFFICIENT, "value": ice_rate, "n": n_ice}
    else:
        out["ice_buy_success"] = {
            "verdict": (
                VERDICT_PASS if float(ice_rate) > p.validate_ice_buy_success_floor else VERDICT_FAIL
            ),
            "value": float(ice_rate),
            "n": n_ice,
            "note": f"合格线 > {p.validate_ice_buy_success_floor}（子集样本独立过闸）",
        }

    # ---- 隔日溢价命中率（样本闸优先，其次才是基线）----
    n_premium = int(premium_n)
    if _need_more(n_premium):
        out["nextday_premium_hit"] = {
            "verdict": VERDICT_INSUFFICIENT,
            "value": premium_hit,
            "n": n_premium,
        }
    else:
        out["nextday_premium_hit"] = {
            "verdict": VERDICT_NO_BASELINE,
            "value": premium_hit,
            "n": n_premium,
            "note": (
                f"合格线 = 随机基线 + {p.validate_premium_hit_plus_pp}pp，而随机基线须由 "
                "B1/B3 实测注入（§10.1）→ 未注入前不判定（禁猜基线）"
            ),
        }
    return out


def _calibration_stale(cfg: Any, *, today: _dt.date) -> bool:
    path = cfg.bc_dir / TOP_TURNOVER_CACHE
    if not path.is_file():
        return True
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        as_of = str(payload.get("as_of") or "")
        when = _dt.date.fromisoformat(as_of)
    except (OSError, json.JSONDecodeError, ValueError) as e:
        logger.warning("作顶校准缓存不可读，按过期处理: %r", e)
        return True
    return (today - when).days >= _CALIBRATION_REFRESH_DAYS


def _disclosure_stale(cfg: Any, *, today: _dt.date) -> bool:
    """披露日历缓存是否过期（复用校准刷新间隔口径）。"""
    path = cfg.bc_dir / bcdis.CACHE_NAME
    if not path.is_file():
        return True
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        when = _dt.date.fromisoformat(str(payload.get("as_of") or ""))
    except (OSError, json.JSONDecodeError, ValueError) as e:
        logger.warning("披露日历缓存不可读，按过期处理: %r", e)
        return True
    return (today - when).days >= _CALIBRATION_REFRESH_DAYS


def _roster_stale(cfg: Any, *, today: _dt.date) -> bool:
    """席位名册缓存是否过期（``_ROSTER_REFRESH_DAYS``；与两个校准闸**各管各的**）。

    名册窗口只有 ``seat_roster_window_days`` 个交易日（默认 20 ≈ 4 周），故新鲜度
    必须按自己的节奏判：若借用作顶校准的 30 天阈值（2026-09-13 前的实现），名册实际
    30~35 天才刷一次 ⇒ 消费到的「近 20 交易日活跃席位」可能是一个多月前的快照；且刷新
    当次抛异常 / 名册为空未写缓存时，最长 30 天不再重试（审计 S2-1）。
    """
    path = cfg.bc_dir / bcseats.CACHE_NAME
    if not path.is_file():
        return True
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        when = _dt.date.fromisoformat(str(payload.get("as_of") or ""))
    except (OSError, json.JSONDecodeError, ValueError) as e:
        logger.warning("席位名册缓存不可读，按过期处理: %r", e)
        return True
    # 与 ``_calibration_stale`` / ``_disclosure_stale`` 同形：达阈值即过期（周批下
    # 恰好每周重刷；写成「严格大于」会退化成双周刷）
    return (today - when).days >= _ROSTER_REFRESH_DAYS


def refresh_seat_roster(
    store: Any, cfg: Any, p: bcparams.BcParams, *, as_of: _dt.date
) -> dict[str, Any]:
    """构建并缓存「活跃席位名册」（§6.1 营业部口径；``bc_validate`` 周刷）。

    数据面 = 本地龙虎榜 documents 的 ``营业部席位``（自采，零网络）；PIT：只取
    **严格早于 ``as_of``** 的交易日，窗口 = 最近 ``seat_roster_window_days`` 个
    **有席位数据**的交易日（不足则用多少算多少，并如实记录 ``days_used``）。
    名册为空（无席位数据）**不写缓存**（保留旧缓存，不伪装成功）。
    """
    window = int(p.seat_roster_window_days)
    rows: list[dict[str, Any]] = []
    used_days: list[str] = []
    day = previous_trading_day(as_of)
    for _ in range(int(window) * 3 + 10):  # 有界回看（含无席位数据的交易日）
        got = store.lhb_rows(day)
        seats = [
            r.get("营业部席位")
            for r in got
            if isinstance(r.get("营业部席位"), list) and r.get("营业部席位")
        ]
        if seats:
            iso = day.isoformat()
            rows.append({"biz_date": iso, "seats": [x for group in seats for x in group]})
            used_days.append(iso)
            if len(used_days) >= window:
                break
        day = previous_trading_day(day)
    roster = bcseats.build_roster(
        rows,
        as_of=as_of,
        window_days=window,
        min_hits=int(p.seat_roster_min_hits),
        exclude=tuple(p.seat_roster_exclude),
    )
    if not roster.seats:
        return {
            "refreshed": False,
            "reason": f"席位数据不足（有席位数据的交易日 {len(used_days)} 个 / 窗口 {window}），不写缓存",
            "days_used": len(used_days),
        }
    path = bcseats.save_roster(cfg, roster)
    return {
        "refreshed": True,
        "size": roster.size,
        "days_used": len(roster.days_used),
        "as_of": roster.as_of,
        "path": str(path),
    }


def refresh_top_turnover_cache(
    cfg: Any,
    p: bcparams.BcParams,
    *,
    biz_date: _dt.date,
    universe: list[str],
    market_loader: Callable[..., dict[str, Any]],
) -> dict[str, Any]:
    """重算作顶分档校准并落缓存（§6.6 滚动 ``top_rolling_days`` 中位换手）。

    数据面用与 bc_scan 同一装载器（260 交易日窗口），装载器必须由调用方显式给出
    （pack 装载器或注入），不默认直连 xtdata（BC-12）；``float_mv`` 为当期股本近似。

    **两道写入保护**（BC-N07 / BC-N07 剩余）：

    1. 日期覆盖：窗口内有效行情日须达 ``ceil(window × 80%)``；
    2. 逐日覆盖：这些交易日还必须**逐日**有足够横截面读数（至少
       ``ceil(可投域 × 50%)`` 只标的）——只按日期并集统计时，一只长历史票即可把
       整窗口的日期顶满，但那并不代表整截面，算出的分档中位是单票读数；
    3. 分档有效样本：单档样本不足时不产该档阈值（消费侧该档作顶闸不判定 = 降档），
       落 ``insufficient_buckets`` 证据，不写 0、不冒充通过。

    有效行情日不足、逐日截面不足或没有已达样本下限的分档时保留旧缓存。
    """
    market = (market_loader(cfg, universe, biz_date) or {}) if universe else {}
    bars_by_code = market.get("bars_by_code") or {}
    window_days = int(p.top_rolling_days)
    minimum_days = math.ceil(window_days * _CALIBRATION_MIN_DAY_COVERAGE)
    window: set[str] = set()
    # 以校准日为上界，周末或休市日不能充当下一交易日。
    day = previous_trading_day(biz_date + _dt.timedelta(days=1))
    for _ in range(window_days):
        window.add(day.isoformat())
        day = previous_trading_day(day)
    # 两套口径同一次遍历算完：①日期并集（原有保护）②逐日不同标的数（BC-N07 剩余）。
    # 并集只问「那天有没有任何一只票」，一只长历史票就能满足；逐日密度才代表整截面。
    covered: set[str] = set()
    codes_by_day: dict[str, set[str]] = {}
    for code, bars in bars_by_code.items():
        for bar in bars:
            if bar.biz_date not in window or not bar.valid:
                continue
            covered.add(bar.biz_date)
            codes_by_day.setdefault(bar.biz_date, set()).add(str(code))
    expected_codes = len({str(c) for c in universe if str(c)})
    min_codes_per_day = max(1, math.ceil(expected_codes * _CALIBRATION_MIN_CROSS_SECTION))
    breadth_values = sorted(len(codes) for codes in codes_by_day.values())
    dense_days = sum(1 for n in breadth_values if n >= min_codes_per_day)
    coverage = {
        "days_used": len(covered),
        "minimum_days": minimum_days,
        "window_days": window_days,
        "cross_section_expected": expected_codes,
        "min_codes_per_day": min_codes_per_day,
        "dense_days": dense_days,
        "median_codes_per_day": (breadth_values[len(breadth_values) // 2] if breadth_values else 0),
    }
    if len(covered) < minimum_days:
        return {
            "refreshed": False,
            "reason": f"有效行情日 {len(covered)}/{window_days}，至少需 {minimum_days} 日，不写缓存",
            **coverage,
        }
    if dense_days < minimum_days:
        return {
            "refreshed": False,
            "reason": (
                f"逐日覆盖不足：{dense_days}/{window_days} 个交易日达到横截面下限 "
                f"{min_codes_per_day} 只（{_CALIBRATION_MIN_CROSS_SECTION:.0%} × 可投域 "
                f"{expected_codes}），至少需 {minimum_days} 日；一只长历史票不代表整截面，"
                "不写缓存"
            ),
            **coverage,
        }
    # 作顶换手记录必须用**股本**（市值入参会把价格计两次，见 exits 该函数 docstring）
    float_shares = market.get("float_shares_by_code") or {}
    trading_days = sorted(window)
    as_of = biz_date.isoformat()
    diagnostics: dict[str, int] = {}
    records = bcexits.top_turnover_records(
        bars_by_code,
        float_shares,
        p,
        trading_days=trading_days,
        as_of=as_of,
        diagnostics=diagnostics,
    )
    calib = bcexits.calibrate_top_turnover(records, p, trading_days=trading_days, as_of=as_of)
    # 分档有效样本（BC-N07 剩余）：阈值按档发布，单档样本不足时整档不产阈值（降档），
    # 证据另键留痕；绝不写 0 或把单笔读数冒充该档校准值。
    bucket_floor = min(_CALIBRATION_MIN_BUCKET_SAMPLES, len(records))
    calibrated_table = dict(calib.get("table") or {})
    bucket_samples = {
        name: int((calibrated_table.get(name) or {}).get("n") or 0)
        for name in (*p.top_bucket_names, "unknown")
    }
    insufficient_buckets = {
        name: {"n": int(row.get("n") or 0), "minimum": bucket_floor}
        for name, row in calibrated_table.items()
        if int(row.get("n") or 0) < bucket_floor
    }
    calib = {
        **calib,
        "table": {
            name: row
            for name, row in calibrated_table.items()
            if int(row.get("n") or 0) >= bucket_floor
        },
        "bucket_samples": bucket_samples,
        "insufficient_buckets": insufficient_buckets,
    }
    calib.update(coverage, **diagnostics)
    if not calib["table"]:
        if records:
            return {
                "refreshed": False,
                "records_n": len(records),
                "reason": (
                    f"分档有效样本不足（{len(records)} 笔，各档须 ≥ {bucket_floor} 笔），"
                    "不写缓存（不编造阈值）"
                ),
                **calib,
            }
        return {"refreshed": False, "reason": "样本为空，不写缓存（不编造阈值）", **calib}
    cfg.bc_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(cfg.bc_dir / TOP_TURNOVER_CACHE, {**calib, "records_n": len(records)})
    return {"refreshed": True, "records_n": len(records), **calib}


def params_fingerprint(p: bcparams.BcParams) -> tuple[dict[str, Any], str]:
    """参数快照 + 稳定指纹（§6.9 纪律③：每次标定须在 ``bc_validate`` 台账留痕）。

    快照 = 参数表全字段（tuple → list，便于 JSON）；指纹 = 快照规范化 JSON 的 sha256 前 16 位
    （同日重跑一致、**只随参数取值变化**）。标定（如 B10 熔断窗口/阈值收紧）落地后，
    下一次 ``bc_validate`` 的台账即记录「当时生效的参数集」，复盘可机械对齐。
    """
    snap: dict[str, Any] = {}
    for f in dataclasses.fields(p):
        val = getattr(p, f.name)
        snap[f.name] = list(val) if isinstance(val, tuple) else val
    canon = json.dumps(snap, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return snap, hashlib.sha256(canon.encode("utf-8")).hexdigest()[:16]


def validate_report_path(cfg: Any, day: _dt.date) -> Path:
    """验证报告日文件路径唯一 helper（批写入与派发执行证明共用，证据层不另拼路径）。"""
    return Path(cfg.bc_dir) / f"bc_validate_{day.strftime('%Y%m%d')}.json"


def validate_archive_dir(cfg: Any) -> Path:
    """bc_validate 旧版报告归档目录（``<bc_dir>/bt_versions``）。"""
    return version_archive.archive_dir_for(cfg.bc_dir)


def archive_validate_report_if_changed(
    cfg: Any, path: Path, document: dict[str, Any]
) -> Path | None:
    """写盘前归档旧版报告（结论不同才归档）；失败抛 :class:`ValidateArchiveError`。"""
    return version_archive.archive_if_changed(
        bc_dir=cfg.bc_dir, path=path, document=document, writer=atomic_write_file
    )


def run_bc_validate(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    market_loader: Callable[..., dict[str, Any]] | None = None,
    params: bcparams.BcParams | None = None,
    calibration_refresh: bool = True,
    market_input_pack: Any = None,
) -> dict[str, Any]:
    """bc_validate 周批：台账 + cohort + 作顶分档刷新（样本不足一律诚实标记）。

    ``market_input_pack`` 或注入 loader 二选一；pack 缺失/过期即阻断并保留既有结论。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore

    if market_input_pack is not None and market_loader is not None:
        raise ValueError("bc_validate 的 market_input_pack 与 market_loader 只能二选一")
    started = _time.perf_counter()
    if market_input_pack is None and market_loader is None:
        return _blocked_result(
            "market_input_pack_required",
            "bc_validate 必须经统一行情包取数（不再直连 xtdata），保留既有验证结论",
            started,
            market_input_mode=MARKET_INPUT_MISSING_MODE,
        )
    p = params or bcparams.load_bc_params()
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        biz_date = business_day(today, now=None if today is not None else now_cn())
        params_snapshot, params_hash = params_fingerprint(p)
        snap = st.bc_validation_snapshot()
        universe = [str(r["code"]) for r in st.universe_rows(biz_date) if r.get("in_investable")]
        # 可投域缺失是**输入缺失**（BC-07，2026-11-24）：样本不足不再置 degraded 后，
        # 必须显式保留这条降级腿，否则「无可投域」会被读成「影子期样本不足」的预期态。
        # 名册/披露刷新不依赖可投域，故不提前返回（行为与修复前一致，只改判据）。
        inputs_missing = [] if universe else ["universe"]
        if market_loader is not None:
            loader = market_loader
            market_input: dict[str, Any] = {"mode": MARKET_INPUT_INJECTED_MODE}
            market = (loader(cfg, universe, biz_date) or {}) if universe else {}
        else:
            try:
                loader, market_input = _pack_market_binding(market_input_pack, biz_date)
                market = (loader(cfg, universe, biz_date) or {}) if universe else {}
            except Exception as exc:
                # 与 bc_scan 对同一 pack 装载器的处理同口径（pools.run_bc_scan 亦 except
                # Exception 后拒写）：文件装载链还会抛 pandas/类型等异常，一律留痕阻断。
                logger.warning("bc_validate 行情包不可消费，阻断并保留既有结论: %r", exc)
                return _blocked_result(
                    "market_input_pack_unusable",
                    f"bc_validate 统一行情包不可消费（不回退 xtdata 直连），保留既有验证结论: {exc}",
                    started,
                    market_input_mode=MARKET_INPUT_PACK_MODE,
                    market_input_pack_error=str(exc),
                )
        daily_read_evidence = market.get("daily_read_evidence")
        extra_read_evidence = market.get("extra_read_evidence")
        read_groups = (("daily", daily_read_evidence), ("open_low_volume", extra_read_evidence))
        failed_reads = [
            name
            for name, evidence in read_groups
            if isinstance(evidence, dict) and evidence.get("status") == "all_failed"
        ]
        if failed_reads:
            # 严格失败通道只在验证批消费；正常空样本/停牌和部分恢复仍走原台账。
            # 此处早于校准刷新、日表和报告写入，不用故障空集覆盖既有结论。
            return _blocked_result(
                "daily_source_read_failed",
                f"bc_validate 必需日线读取失败 ({','.join(failed_reads)})，保留既有验证结论",
                started,
                market_input_mode=market_input["mode"],
                daily_read_evidence=daily_read_evidence,
                extra_read_evidence=extra_read_evidence,
                failed_read_groups=failed_reads,
            )
        # 部分读取失败仍按原 attrition 口径出台账（部分恢复），但属输入失败 → degraded；
        # read_succeeded 的空面（停牌/无样本）是有效空结论，不降级。
        partial_reads = [
            name
            for name, evidence in read_groups
            if isinstance(evidence, dict) and evidence.get("status") == "partial_failure"
        ]
        bars_by_code = market.get("bars_by_code") or {}
        # 台账条目 = 近 _LEDGER_TD 交易日的 admitted 因子行（研究域机械口径）
        entries: list[dict[str, Any]] = []
        stages_by_date: dict[str, str] = {}
        day = biz_date
        for _ in range(_LEDGER_TD):
            iso = day.isoformat()
            # P3-19：台账读取属输入失败 → blocked/preserve，不掀翻整批。
            try:
                env_row = st.bc_env_by_date(day)
            except STORE_FAILURES as exc:
                logger.warning("bc_validate 环境行读取失败 (%s): %r", iso, exc)
                return _blocked_result(
                    "ledger_read_failed",
                    f"台账环境行读取失败 ({iso})",
                    started,
                    market_input_mode=market_input["mode"],
                    ledger_read_failure={"table": "bc_env", "biz_date": iso, "error": repr(exc)},
                    partial_read_groups=partial_reads,
                )
            if env_row:
                stages_by_date[iso] = str(env_row.get("stage") or "")
            try:
                factor_rows = st.bc_factors_rows(day)
            except STORE_FAILURES as exc:
                logger.warning("bc_validate 因子行读取失败 (%s): %r", iso, exc)
                return _blocked_result(
                    "ledger_read_failed",
                    f"台账因子行读取失败 ({iso})",
                    started,
                    market_input_mode=market_input["mode"],
                    ledger_read_failure={
                        "table": "bc_factors",
                        "biz_date": iso,
                        "error": repr(exc),
                    },
                    partial_read_groups=partial_reads,
                )
            for row in factor_rows:
                if not int(row.get("admitted") or 0):
                    continue
                entries.append(
                    {
                        "biz_date": iso,
                        "ts_code": str(row["ts_code"]),
                        "track": str(row.get("track") or ""),
                        "play_type": str((row.get("payload") or {}).get("play_type") or ""),
                        # 载荷 pattern_state；旧行缺键 → 空串（与 play_type 同款降级）。
                        "pattern_state": str((row.get("payload") or {}).get("pattern_state") or ""),
                        "admitted": True,
                    }
                )
            day = previous_trading_day(day)
        ledger = build_ledger(entries, bars_by_code, stages_by_date)
        floor = int(p.validate_cohort_min_sample)
        sample_n = int(ledger["r1"].get("count") or 0)
        sufficient = sample_n >= floor
        calib: dict[str, Any] = {"refreshed": False, "reason": "跳过（calibration_refresh=False）"}
        disclosure: dict[str, Any] = {
            "refreshed": False,
            "reason": "跳过（calibration_refresh=False）",
        }
        roster: dict[str, Any] = {
            "refreshed": False,
            "reason": "跳过（calibration_refresh=False 或名册缓存未过期）",
        }
        # 外部缓存刷新：拒写是预期态；异常须进 degraded（否则断刷到 bc_scan PIT 闸才可见）。
        refresh_failures: list[str] = []
        if calibration_refresh and _calibration_stale(cfg, today=biz_date):
            try:
                calib = refresh_top_turnover_cache(
                    cfg, p, biz_date=biz_date, universe=universe, market_loader=loader
                )
            except Exception as e:  # 校准失败不炸批（台账是主产物）
                logger.warning("作顶分档校准刷新失败: %r", e)
                calib = {"refreshed": False, "reason": f"刷新失败: {e!r}"}
                refresh_failures.append("top_turnover")
        if calibration_refresh:  # 接不住阈值每周按 bc_env 历史重算（C-04，只合并写保留键）
            cache = cfg.bc_dir / TOP_TURNOVER_CACHE
            overload = bcexits.refresh_overload_cache(cache, st, p, biz_date, bars_by_code)
            calib = {**calib, "overload": overload}
        # 名册刷新独立成闸（S2-1）：按 _ROSTER_REFRESH_DAYS 判新鲜；calibration_refresh 仍是总开关。
        if calibration_refresh and _roster_stale(cfg, today=biz_date):
            try:
                roster = refresh_seat_roster(st, cfg, p, as_of=biz_date)
            except Exception as e:  # 名册失败不炸批（台账是主产物）
                logger.warning("席位名册刷新失败: %r", e)
                roster = {"refreshed": False, "reason": f"刷新失败: {e!r}"}
                refresh_failures.append("seat_roster")
        # 披露日历 stale 独立评估（DL-1）：不得嵌套在校准条件内，否则送转腿静默缺席。
        if calibration_refresh and _disclosure_stale(cfg, today=biz_date):
            try:
                disclosure = bcdis.refresh_disclosure_calendar(cfg, as_of=biz_date)
            except Exception as e:  # 网络源失败不炸批（保留旧缓存）
                logger.warning("披露日历刷新失败: %r", e)
                disclosure = {"refreshed": False, "reason": f"刷新失败: {e!r}"}
                refresh_failures.append("disclosure")
        # 外部缓存照常刷新；可投域缺失只挡台账+报告写入（否则 0 样本会把 ready 台账覆写成空）。
        if inputs_missing:
            return _blocked_result(
                "universe_missing",
                f"bc_validate 无可投域快照 ({biz_date.isoformat()})，输入缺失，保留既有验证结论",
                started,
                market_input_mode=market_input["mode"],
                inputs_missing=inputs_missing,
                partial_read_groups=partial_reads,
                refresh_failures=refresh_failures,
                calibration=calib,
                disclosure_refresh=disclosure,
                seat_roster_refresh=roster,
            )
        report: dict[str, Any] = {
            "date": biz_date.isoformat(),
            "honest_note": (
                "研究域机械口径：入场 = 入池日收盘，收益 = T+1/T+3 收盘（**不含成交假设、"
                "手续费与冲击成本**）；样本 < {} 笔一律 insufficient_sample（§9.1 F7，"
                "禁小样本报功）；B11 人气因子无历史回补 → 回放期置中性，未验证".format(floor)
            ),
            "status": "ready" if sufficient else "insufficient_sample",
            "sample_attrition": {
                "entries_in": len(entries),
                "rows_used": int(ledger["rows"]),
                "dropped_no_bars": int(ledger["dropped_no_bars"]),
                "dropped_no_forward": int(ledger["dropped_no_forward"]),
                "note": (
                    "no_bars = 标的已退出可投域/退市，行情面取不到（**幸存者偏差可见度**）；"
                    "no_forward = 入场日后无紧邻交易日 bar（停牌/期末）"
                ),
            },
            "metrics": {
                "win_rate_pl_ratio": ledger["r1"],
                "r3": ledger["r3"],
                "nextday_premium_hit": ledger["nextday_premium_hit"],
                "nextday_premium_n": ledger["nextday_premium_n"],
                "ice_buy_success": ledger["ice_buy"],
                "top_exit_saved_dd": {
                    "status": "insufficient_sample",
                    "note": "作顶闸规避回撤需配对持仓路径（对照组），影子期后产出",
                },
                "cohort_by_track": ledger["by_track"],
                "cohort_by_play_type": ledger["by_play"],
                # §8.2 分型切段的精度增强（v1.17）：键 = `<play_type>|<pattern_state>`，
                # 用于把 `low_suck` 拆成「真·低吸命中」与「零命中兜底」——
                # 只看 cohort_by_play_type 时该段混了两类，胜率不可当战法读数
                "cohort_by_play_and_state": ledger["by_play_state"],
            },
            "thresholds": {
                "win_rate_floor": p.validate_win_rate_floor,
                "pl_ratio_floor": p.validate_pl_ratio_floor,
                "premium_hit_plus_pp": p.validate_premium_hit_plus_pp,
                "ice_buy_success_floor": p.validate_ice_buy_success_floor,
                "cohort_min_sample": floor,
            },
            # §10.1 合格线的机械判定（三态 + 基线未注入态）：与 thresholds（合格线读数）
            # 成对落库，便于影子期直接读「达标/未达标/样本不足」而不必人眼比对
            "threshold_verdicts": evaluate_thresholds(
                p,
                r1=ledger["r1"],
                ice_buy=ledger["ice_buy"],
                premium_hit=ledger["nextday_premium_hit"],
                premium_n=int(ledger["nextday_premium_n"]),
            ),
            "calibration": calib,
            "market_input": market_input,
            "disclosure_refresh": disclosure,
            "params": {"hash": params_hash, "snapshot": params_snapshot},
            "seat_roster_refresh": roster,
            "totals": snap,
        }
        cfg.bc_dir.mkdir(parents=True, exist_ok=True)
        path = validate_report_path(cfg, biz_date)
        document = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {"engine": "bc.validate", "llm_enabled": False},
            "report": report,
        }
        # P2-6：同日重跑覆盖前先归档旧版；归档失败拒绝替换并显式失败。
        try:
            archived_report = archive_validate_report_if_changed(cfg, path, document)
        except ValidateArchiveError as exc:
            logger.warning("bc_validate 旧报告归档失败，保留既有验证结论: %r", exc)
            return _blocked_result(
                "validate_report_archive_failed",
                f"旧报告归档失败: {exc}",
                started,
                market_input_mode=market_input["mode"],
                report_path=str(path),
                report_archive_error=str(exc),
                partial_read_groups=partial_reads,
                refresh_failures=refresh_failures,
            )
        st.bc_validate_upsert(
            biz_date,
            sample_n=sample_n,
            win_rate=ledger["r1"].get("win_rate"),
            pl_ratio=ledger["r1"].get("pl_ratio"),
            nextday_premium_hit=ledger["nextday_premium_hit"],
            ice_buy_success=ledger["ice_buy"].get("win_rate"),
            top_exit_saved_dd=None,
            payload={
                "report": report,
                "note": report["honest_note"],
                # §6.9 纪律③：台账记录「当时生效的参数集」（标定留痕，复盘可对齐）
                "params_hash": params_hash,
                "params_snapshot": params_snapshot,
            },
        )
        report_digest = canonical_sha256(document)
        atomic_write_json(path, document)
        # 影子期样本不足是预期态（§9.1 F7「不出结论只积累」）：只进 stats.status，
        # degraded 只留给输入失败（BC-07，2026-11-24；此前恒 degraded 致哨兵分不清故障）。
        # 可投域缺失已在上游阻断，此处只剩「日线部分读取失败 / 缓存刷新异常」。
        return {
            "ok": True,
            "degraded": bool(partial_reads or refresh_failures),
            "message": (
                f"bc_validate 完成: 台账样本 {sample_n} 笔 (门槛 {floor}, "
                f"{report['status']}), 因子 "
                f"{snap['factors_n']} 行 / 假设 {snap['hypotheses_n']} 条 / 环境 "
                f"{snap['env_n']} 日, 作顶校准 "
                f"{'已刷新' if calib.get('refreshed') else '未刷新'}"
                + (f"; 日线部分读取失败 ({','.join(partial_reads)})" if partial_reads else "")
                + (
                    f"; 缓存刷新异常，旧缓存保留 ({','.join(refresh_failures)})"
                    if refresh_failures
                    else ""
                )
                + f" → {path}"
            ),
            "stats": {
                "sample_n": sample_n,
                "sufficient": sufficient,
                "status": report["status"],
                "inputs_missing": inputs_missing,
                "partial_read_groups": partial_reads,
                "refresh_failures": refresh_failures,
                "win_rate": ledger["r1"].get("win_rate"),
                "pl_ratio": ledger["r1"].get("pl_ratio"),
                "nextday_premium_hit": ledger["nextday_premium_hit"],
                "ice_buy_win_rate": ledger["ice_buy"].get("win_rate"),
                # 达标判定摘要（逐指标三态；完整判因见报告 threshold_verdicts）
                "threshold_verdicts": {
                    k: str(v.get("verdict")) for k, v in report["threshold_verdicts"].items()
                },
                "factors_n": snap["factors_n"],
                "hypotheses_by_status": snap["hypotheses_by_status"],
                "admission_counts": snap["admission_counts"],
                "calibration_refreshed": bool(calib.get("refreshed")),
                # run_batch 会用 pack 血缘覆盖 stats["market_input"]，取数口径另键留痕。
                "market_input_mode": market_input["mode"],
                "market_input_binding": market_input,
                "bc_validate_report_sha256": report_digest,
                "params_hash": params_hash,
                "seat_roster_size": int(roster.get("size") or 0),
                "path": str(path),
                # P2-6 归档留痕：本次写盘前归档的旧版路径（幂等重跑/首跑为空串）
                "report_archive_path": str(archived_report) if archived_report is not None else "",
                "elapsed_s": round(_time.perf_counter() - started, 3),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "MARKET_INPUT_INJECTED_MODE",
    "MARKET_INPUT_MISSING_MODE",
    "MARKET_INPUT_PACK_MODE",
    "VERDICT_FAIL",
    "VERDICT_INSUFFICIENT",
    "VERDICT_NO_BASELINE",
    "VERDICT_PASS",
    "ValidateArchiveError",
    "_agg_returns",
    "archive_validate_report_if_changed",
    "build_ledger",
    "evaluate_thresholds",
    "forward_returns",
    "refresh_seat_roster",
    "refresh_top_turnover_cache",
    "run_bc_validate",
    "validate_archive_dir",
    "validate_report_path",
]
