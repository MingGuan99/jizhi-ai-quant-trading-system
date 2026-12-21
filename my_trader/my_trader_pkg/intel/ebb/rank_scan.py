"""退潮分歧日初级池 — 9:35 全市场涨跌幅排名扫描 (2026-08-21).

触发: Windows 计划任务工作日 09:35 (scripts/register_ebb_tasks.py)。

管线:
1. 日型标注: 旗标只作 day_mode 分层 (ebb_divergence / daily_intraday),
   不再作硬闸 — 非退潮分歧日同样跑盘中观察通道 (2026-08-22 用户裁决);
2. 守卫两段 (2026-10-06 普查 #4 形态 B 收口, **并存不替换**):
   ① 日历闸 ``trading_day_gate.intraday_skip_reason``
   (权威 ``trading_session.is_trading_day``) 判**假日** (非交易日无当日截面);
   ② 复用 auction_rank._tick_fresh 探针 (tick timetag 非今日 = 行情未推进/
   陈旧, 拒绝产出) 判**交易日内数据陈旧** —— 混用会让其中一类语义失效;
3. 板块排名: THS 行业汇总 (90 行业实时涨跌幅/上涨下跌家数/领涨股,
   08-19 实证可用) → 强势板块 = 涨幅 ≥ ebb_board_pct_min 且上涨家数
   占比 ≥ ebb_board_up_ratio_min; THS 概念汇总 (驱动事件/龙头股) 作
   语义上下文 (概念汇总无涨跌幅字段, 只作标注不作判定, 诚实标注);
4. 个股排名: xtquant 全市场快照 (沪深A股, lastPrice/lastClose 现价涨幅,
   判定以 xtquant 自建为准 —— 东财 spot 被 WAF 掐的裁决在案), 批 500;
5. 强势个股选取: 涨幅 ≥ ebb_stock_pct_min → 硬排除 (ST/含「退」字/
   新股首日/一字封死) → 全市场涨幅序截 ebb_pool_cap;
6. 板块归属标注: 候选命中强势板块/概念「领涨股/龙头股」名称 →
   is_leader_of 标注。v1 盲区诚实标注: THS 成分接口 401 反爬 (§2.6
   裁决不搞无头浏览器), 个股-板块成员映射只有领涨匹配一条证据线,
   巨潮行业归属富化待 v1.5;
7. **强势板块为空 → 初级池空** (v7 §4: 空池合法, 凑池才是失败信号)。

dry-run: 只读行情与 THS 公开汇总, 落盘 data/intel/ebb/, 零订单零交易
通道。用法: python -m my_trader_pkg.intel.ebb.rank_scan [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb import day_flag
from my_trader_pkg.intel.ebb.reconcile import rank_artifact_paths, read_rank_scan_state
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus

logger = logging.getLogger("intel.ebb.rank_scan")


def _now_iso() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().isoformat()


_TICK_BATCH = 500
_SCAN_AT = "09:35"  # 计划任务触发时刻 (口径标注, 实际以 tick timetag 为准)

# 9:35 分钟线回放 (--replay-0935): 首选行情源 = MiniQMT + xtquant
# (authority_sources.md 行情源铁律, 2026-08-21 用户裁决) ——
# v1 阻塞式 download_history_data 逐代码回补当日 1m (实测 0.02s/只,
# 全市场约 2 分钟; v2 对 688/301 板存在不回补缺陷) + get_local_data
# 批量读 09:35 根。东财等外部源仅辅助, 不进判定主链。
_REPLAY_DL_START = "090000"
_REPLAY_DL_END = "160000"
_REPLAY_READ_START = "093000"
_REPLAY_READ_END = "093600"
_REPLAY_TARGET = "093500"

# 涨跌停幅度 (一字封死判定用): 按代码段近似归档, ST 5% 档由名称前缀识别。
_LIMIT_RATIO = {"main": 0.10, "gem_star": 0.20, "bj": 0.30, "st": 0.05}


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """tick/K 线/板块字段转 float; 脏值或非有限回 0, 由调用方按阈值跳过.

    xtquant 可回 ``float('nan')``: ``float()`` 成功但 ``nan <= 0`` 为 False,
    票会进排名且 ``pct=nan``, ``json.dumps(..., allow_nan=False)`` 炸初级池落盘。
    """
    try:
        if raw is None or raw == "":
            return default
        parsed = float(raw)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(parsed):
        return default
    return parsed


def _limit_ratio(code: str, name: str) -> float:
    """涨跌幅档位 (薄转发 → ``adapters.common.a_share_market_rules`` 唯一权威).

    原为本模块第五份档位实现, 与权威表分叉同型 (ST 先判 → 创业板/科创板/北交所
    ST 被压到 5%; 主板 ST 新规 2026-07-06 起 ±10% 未跟进) —— 会把普通上涨日误判
    为一字封死/贴板, 2026-09-11 审计收敛为单一权威 (禁同语义双实现)。实时路径
    (今日) 不传 as_of = 现行档位。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        is_st_by_name,
        limit_coefficient,
    )

    return float(limit_coefficient(code, is_st=is_st_by_name(name)))


def _is_yizi_locked(tk: dict[str, Any], code: str, name: str) -> bool:
    """一字封死判定: 现价贴涨停价且卖一无量 (买不进, 硬排除).

    近涨停但未封死的不排除 —— 打板/涨停追逐策略的目标域正是它们,
    是否参与由中级池 agent 与策略层决定。
    回放 1m 无卖一盘口时: 该根 open/high/low/close 均贴涨停 → 一字近似。
    """
    lc = _safe_float(tk.get("lastClose"))
    last = _safe_float(tk.get("lastPrice"))
    if lc <= 0 or last <= 0:
        return False
    limit_px = round(lc * (1.0 + _limit_ratio(code, name)), 2)
    if last < limit_px - 1e-6:
        return False
    ask_vols = tk.get("askVol")
    if ask_vols is not None:
        try:
            return sum(_safe_float(v) for v in ask_vols) <= 0
        except (TypeError, ValueError):
            return False
    high = _safe_float(tk.get("high"))
    low = _safe_float(tk.get("low"))
    open_px = _safe_float(tk.get("open"))
    if high <= 0 or low <= 0 or open_px <= 0:
        return False
    return high <= limit_px + 1e-6 and low >= limit_px - 1e-6 and open_px >= limit_px - 1e-6


def instrument_name(xtdata: Any, code: str) -> str:
    """标的名称 (xtquant 本地数据, 零网络); 失败返空串不误杀."""
    try:
        det = xtdata.get_instrument_detail(code) or {}
    except Exception as e:
        # 名称缺失只降级标注, 不阻断扫描 (BLE001 全局豁免在案)
        logger.debug("instrument_detail 失败 %s: %r", code, e)
        return ""
    return str(det.get("InstrumentName") or "").strip()


def fetch_spot_rank(
    xtdata: Any = None,
    *,
    sector: str = "沪深A股",
    batch: int = _TICK_BATCH,
    today: _dt.date | None = None,
    stats: dict[str, int] | None = None,
) -> list[dict[str, Any]]:
    """全市场按现价涨幅降序排名 (9:35 口径: lastPrice/lastClose-1).

    返回 [{code, pct, last, open, prev_close, volume, amount, tick}];
    无成交/无现价/无昨收的不参与排名 (无法定价)。逐票 tick 时点必须落在 slot
    业务日（复用 ``reconcile._tick_on_day`` 同源解析），缺失/隔日陈旧一律剔除，
    不把停牌或陈旧行情当作当日活动交易证据；计数写入 ``stats``。
    """
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    day = today or business_day()
    from my_trader_pkg.intel.ebb.reconcile import _tick_on_day

    counters = stats if stats is not None else {}
    for key in ("ticks_n", "stale_date", "invalid_price", "kept"):
        counters.setdefault(key, 0)
    codes = list(xtdata.get_stock_list_in_sector(sector))
    rows: list[dict[str, Any]] = []
    for i in range(0, len(codes), batch):
        ticks = xtdata.get_full_tick(codes[i : i + batch])
        for sym, tk in (ticks or {}).items():
            if not isinstance(tk, dict):
                continue
            counters["ticks_n"] += 1
            if not _tick_on_day(tk, day):
                counters["stale_date"] += 1
                continue
            vol = _safe_float(tk.get("volume"))
            last = _safe_float(tk.get("lastPrice"))
            lc = _safe_float(tk.get("lastClose"))
            if vol <= 0 or last <= 0 or lc <= 0:
                counters["invalid_price"] += 1
                continue
            rows.append(
                {
                    "code": sym,
                    "pct": (last / lc - 1.0) * 100.0,
                    "last": last,
                    "open": _safe_float(tk.get("open")),
                    "prev_close": lc,
                    "volume": vol,
                    "amount": _safe_float(tk.get("amount")),
                    "tick": tk,
                }
            )
            counters["kept"] += 1
    rows.sort(key=lambda r: -r["pct"])
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    return rows


def fetch_0935_rank(
    xtdata: Any = None,
    today: _dt.date | None = None,
    *,
    sector: str = "沪深A股",
    minute: str = _REPLAY_TARGET,
    download_fn: Any = None,
    local_fn: Any = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """任意分钟时点全市场排名回放 (首选行情源 = MiniQMT + xtquant).

    成组一次 download_history_data2 回补当日 1m (market_data_sync.download_symbols,
    带硬限; download_fn 注入口一次接收全量代码列表) → get_local_data 批量读目标分钟根 → 按
    close/preClose 涨幅排名 (默认 09:35, 逐分钟滚动用 minute="093100"..)。
    返回 (rows, stats): rows 与 fetch_spot_rank 同构 (含 rank);
    stats = {total, ok, failed, download_failed}；download_failed=1 表示回补失败/超时，
    与「下载成功但目标分钟无根」的 failed 计数分开。
    """
    if today is None:
        today = business_day()
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    stamp = today.strftime("%Y%m%d")
    codes = list(xtdata.get_stock_list_in_sector(sector))
    lf = local_fn or xtdata.get_local_data
    # EBB-V2-03a: 一次成组有界回补（XP-018，复用 market_data_sync.download_symbols 的
    # download_history_data2 + 硬限），禁止逐股 download_history_data 无限串行阻塞。
    # 下载失败不炸穿回放，但单独记 download_failed，不与「真实空目标分钟」混淆。
    download_failed = 0
    try:
        if download_fn is not None:
            download_fn(
                codes,
                period="1m",
                start_time=stamp + _REPLAY_DL_START,
                end_time=stamp + _REPLAY_DL_END,
            )
        else:
            from my_trader_pkg.intel.market_data_sync import download_symbols

            download_symbols(
                xtdata,
                codes,
                period="1m",
                start=stamp + _REPLAY_DL_START,
                end=stamp + _REPLAY_DL_END,
            )
    except Exception:
        download_failed = 1
        logger.warning(
            "9:35 回放成组回补失败/超时: %d 码, 仅读本地已有数据", len(codes), exc_info=True
        )
    data: dict[str, Any] = {}
    for i in range(0, len(codes), _TICK_BATCH):
        chunk = codes[i : i + _TICK_BATCH]
        part = lf(
            ["close", "open", "high", "low", "preClose", "volume", "amount"],
            chunk,
            period="1m",
            start_time=stamp + _REPLAY_READ_START,
            end_time=stamp + _REPLAY_READ_END,
            # 排名回放同族口径: 填充柱为停牌/无根标的补出平价假分钟根 (close=前收)
            # ⇒ 目标分钟价与「无根 ⇒ failed 计数」判据双失真, 故显式关填充。
            fill_data=False,
        )
        if part:
            data.update(part)
    target_str = stamp + minute
    rows: list[dict[str, Any]] = []
    for code, df in (data or {}).items():
        if df is None or not len(df):
            continue
        row = None
        for idx_val, r in df.iterrows():
            if str(idx_val) == target_str:
                row = r
                break
        if row is None:
            continue
        close = _safe_float(row.get("close"))
        vol = _safe_float(row.get("volume"))
        prev_close = _safe_float(df.iloc[0].get("preClose"))
        if close <= 0 or vol <= 0 or prev_close <= 0:
            continue
        open_px = _safe_float(row.get("open"))
        high = _safe_float(row.get("high"))
        low = _safe_float(row.get("low"))
        rows.append(
            {
                "code": code,
                "pct": (close / prev_close - 1.0) * 100.0,
                "last": close,
                "open": open_px,
                "prev_close": prev_close,
                "volume": vol,
                "amount": _safe_float(row.get("amount")),
                # 回放无 L1 卖一: 把 OHLC 交给 _is_yizi_locked 做一字近似
                "tick": {
                    "lastPrice": close,
                    "lastClose": prev_close,
                    "open": open_px,
                    "high": high,
                    "low": low,
                },
            }
        )
    rows.sort(key=lambda r: -r["pct"])
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    failed = len(codes) - len(rows)  # 缺失/停牌/无目标分钟根的诚实计数
    return rows, {
        "total": len(codes),
        "ok": len(rows),
        "failed": failed,
        "download_failed": download_failed,
    }


def fetch_open_minute_bars(
    xtdata: Any,
    today: _dt.date,
    codes: list[str],
) -> dict[str, Any]:
    """读 09:30-09:36 分钟线窗口 (逐分钟编排用).

    返回 {code: DataFrame} (字段 close/open/high/low/preClose/volume/amount,
    索引为分钟标签); 供开盘涨停判定与三策略回放信号消费。
    """
    from my_trader_pkg.intel.market_data_sync import read_local_frames

    stamp = today.strftime("%Y%m%d")
    # 09:30-09:36 窗口判据: 填充柱会为停牌/无根标的补出平价假分钟根
    # (close=前收, volume=0) ⇒ 一字板判定读到假 open, 故显式关填充。
    # data_dir 走唯一权威候选链且显式传入（xtquant_datadir.md §5 / P-20260925-10）。
    return read_local_frames(
        xtdata,
        codes,
        period="1m",
        start_time=stamp + _REPLAY_READ_START,
        end_time=stamp + "093600",
        fields=["close", "open", "high", "low", "preClose", "volume", "amount"],
        batch=_TICK_BATCH,
    )


def is_open_limit_up(
    df: Any,
    code: str,
    name: str,
    *,
    open_bar: str = "093000",
) -> bool:
    """开盘就涨停判定: 09:30 根 open ≥ 涨停价 (剔除此类股票, 用户裁决).

    df 为 fetch_open_minute_bars 的分钟窗口; prev_close 取首根 preClose;
    涨停幅度按代码段归档 (_limit_ratio, ST 5% 档由名称识别)。
    """
    if df is None or not len(df):
        return False
    stamp_prefix = str(df.index[0])[:8]
    target = stamp_prefix + open_bar
    row = None
    for idx_val, r in df.iterrows():
        if str(idx_val) == target:
            row = r
            break
    if row is None:
        return False
    open_px = _safe_float(row.get("open"))
    prev_close = _safe_float(df.iloc[0].get("preClose"))
    if open_px <= 0 or prev_close <= 0:
        return False
    limit_px = round(prev_close * (1.0 + _limit_ratio(code, name)), 2)
    return open_px >= limit_px - 1e-6


def fetch_strong_boards(cfg: IntelConfig, *, boards_fn: Any = None) -> list[dict[str, Any]]:
    """THS 行业汇总 → 强势板块列表 (涨幅达标 且 上涨家数占比达标)."""
    from my_trader_pkg.intel import ths_fetch

    fn = boards_fn or ths_fetch.fetch_industry_summary
    rows = fn()
    raw_rows = getattr(rows, "raw_rows", 0)
    if not rows and raw_rows > 0:
        raise ValueError(f"THS 行业汇总无有效行 (原始 {raw_rows} 行)")
    out: list[dict[str, Any]] = []
    for board, chg, net_inflow, up, down, leader in rows:
        chg_f = _safe_float(chg)
        inflow_f = _safe_float(net_inflow)
        try:
            up_i = int(up)
            down_i = int(down)
        except (TypeError, ValueError):
            logger.debug("强势板块脏上涨/下跌家数，跳过: %s up=%r down=%r", board, up, down)
            continue
        total = up_i + down_i
        ratio = (up_i / total) if total > 0 else 0.0
        if chg_f < cfg.ebb_board_pct_min or ratio < cfg.ebb_board_up_ratio_min:
            continue
        out.append(
            {
                "name": board,
                "chg": round(chg_f, 2),
                "net_inflow": round(inflow_f, 2),
                "up": up_i,
                "down": down_i,
                "up_ratio": round(ratio, 3),
                "leader": leader,
            }
        )
    out.sort(key=lambda b: -b["chg"])
    return out


def fetch_concept_context(*, concepts_fn: Any = None) -> list[dict[str, str]]:
    """THS 概念汇总 → [{name, driver_event, leader}] 语义上下文 (无涨跌幅
    字段, 只作标注不作判定 —— 诚实标注数据边界)."""
    from my_trader_pkg.intel import ths_fetch

    fn = concepts_fn or ths_fetch.fetch_concept_summary
    out: list[dict[str, str]] = []
    for name, driver, leader, _count in fn():
        if not name:
            continue
        out.append(
            {
                "name": name,
                "driver_event": str(driver or "")[:60],
                "leader": str(leader or ""),
            }
        )
    return out


def fetch_boards_concepts_degraded(
    cfg: IntelConfig, *, boards_fn: Any = None, concepts_fn: Any = None
) -> tuple[list[dict[str, Any]], list[dict[str, str]], list[str]]:
    """拉取板块与概念上下文, 通过 degraded_sources 标记各自故障.

    板块是入池判定主源, 故障时不能发布初级池结论。概念只提供标注,
    缺失时仍可用板块与行情生成初级池。
    """
    degraded: list[str] = []
    try:
        boards = fetch_strong_boards(cfg, boards_fn=boards_fn)
    except Exception as e:
        boards = []
        degraded.append("strong_boards")
        logger.warning("强势板块不可得 (THS 源故障): %r", e)
    try:
        concepts = fetch_concept_context(concepts_fn=concepts_fn)
    except Exception as e:
        concepts = []
        degraded.append("concept_context")
        logger.warning("概念上下文拉取失败 (THS 源故障), 降级为空: %r", e)
    return boards, concepts, degraded


def build_primary_pool(
    cfg: IntelConfig,
    ranked: list[dict[str, Any]],
    boards: list[dict[str, Any]],
    concepts: list[dict[str, str]],
    today: _dt.date,
    *,
    xtdata: Any = None,
    is_st_fn: Any = None,
    is_new_fn: Any = None,
    pool_cap: int | None = None,
) -> dict[str, Any]:
    """规则筛选: 涨幅达标 → 硬排除 → 领涨标注 → 截池上限 → 初级池 payload.

    pool_cap 缺省用 cfg.ebb_pool_cap; 逐分钟编排传 ebb_minute_pool_cap。
    """
    from my_trader_pkg.intel.tradability import is_banned_name, is_new_listing

    cap = pool_cap or cfg.ebb_pool_cap

    st_fn = is_st_fn or (lambda c: is_banned_name(c, xtdata))
    new_fn = is_new_fn or (lambda c: is_new_listing(c, today, xtdata))

    # 领涨/龙头名称 → 板块归属索引 (v1 唯一板块证据线, 盲区见模块 docstring)
    leader_boards: dict[str, list[str]] = {}
    for b in boards:
        if b.get("leader"):
            leader_boards.setdefault(str(b["leader"]).strip(), []).append(f"行业:{b['name']}")
    for c in concepts:
        if c.get("leader"):
            leader_boards.setdefault(str(c["leader"]).strip(), []).append(f"概念:{c['name']}")

    entries: list[dict[str, Any]] = []
    excluded = {"below_pct_min": 0, "banned_name": 0, "new_listing": 0, "yizi_locked": 0}
    for r in ranked:
        if len(entries) >= cap:
            break
        if r["pct"] < cfg.ebb_stock_pct_min:
            excluded["below_pct_min"] += 1
            continue  # 涨幅序已排, 后续只会更低 —— 但截断逻辑在 cap, 这里只跳过
        name = instrument_name(xtdata, r["code"]) if xtdata is not None else ""
        if st_fn(r["code"]):
            excluded["banned_name"] += 1
            continue
        if new_fn(r["code"]):
            excluded["new_listing"] += 1
            continue
        if _is_yizi_locked(r.get("tick") or {}, r["code"], name):
            excluded["yizi_locked"] += 1
            continue
        entries.append(
            {
                "code": r["code"],
                "name": name,
                "rank": r["rank"],
                "pct": round(r["pct"], 2),
                "last": r["last"],
                "open": r["open"],
                "prev_close": r["prev_close"],
                "amount": r["amount"],
                "is_leader_of": leader_boards.get(name.strip(), []),
            }
        )
    return {
        "date": today.isoformat(),
        "mode": "ebb_rank",
        "scan_at": _SCAN_AT,
        "generated_at": _now_iso(),
        "strong_boards": boards,
        "concept_context": concepts[:20],
        "board_attribution_note": (
            "v1: 个股-板块归属仅「领涨股/龙头股名称匹配」一条证据线 "
            "(THS 成分接口 401 反爬裁决在案); 巨潮行业归属富化待 v1.5"
        ),
        "rank_total": len(ranked),
        "entries": entries,
        "excluded": excluded,
    }


def run_rank_scan(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    boards_fn: Any = None,
    concepts_fn: Any = None,
    is_st_fn: Any = None,
    is_new_fn: Any = None,
    replay_0935: bool = False,
    download_fn: Any = None,
    replay_local_fn: Any = None,
) -> dict[str, Any]:
    """端到端: 旗标守卫 → 日历闸 → 探针守卫 → 板块/个股排名 → 初级池落盘 + 心跳.

    replay_0935=True: 用 xtquant 本地 1m 回放目标时点全市场排名 (盘后重生成用),
    跳过 tick 新鲜度守卫; payload 标注 data_source=xtquant_1m_replay_0935。

    **两道独立守卫, 并存不替换** (2026-10-06 普查 #4 形态 B): 本模块 docstring 第 2 条
    原写「节假日守卫: 复用 auction_rank._tick_fresh 探针」= 以行情可得性**替代**假日
    判定。现假日判定改由日历闸 ``intraday_skip_reason`` (权威
    ``trading_session.is_trading_day``) 承担; ``_tick_fresh`` 保留为「交易日内数据
    陈旧」探针 —— 二者职责不同, 去掉任一个都会丢一类故障语义。
    """
    from my_trader_pkg.intel.auction_rank import _tick_fresh
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    cfg.ensure_dirs()
    stamp = today.strftime("%Y%m%d")

    def _skip(reason: str) -> dict[str, Any]:
        skip = {"date": today.isoformat(), "reason": reason}
        # R2-B8 (B8-1): 原子写
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(cfg.ebb_dir / f"skip_{stamp}.json", skip)
        logger.info("退潮分歧日初级池跳过: %s", reason)
        result: dict[str, Any] = {
            "date": today.isoformat(),
            "mode": "ebb_rank",
            "entries": [],
            "note": reason,
        }
        _, failure, _statuses = read_rank_scan_state(cfg, today)
        if failure is not None:
            # 普通跳过没有产生新板块结论，管线仍需阻止消费保留下来的旧池。
            result.update(
                ok=False,
                degraded=True,
                reason=failure.get("reason"),
                degraded_sources=failure.get("degraded_sources"),
            )
            logger.warning("初级池板块主源故障仍未解除，跳过后续管线: %s", reason)
        return result

    day_mode, flag = day_flag.resolve_day_mode(cfg, today)

    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    if not replay_0935:
        # 日历闸 (2026-10-06 普查 #4 形态 B): 假日判定走日历权威; replay_0935 是
        # **显式研究/重生成语义** (与 run_batch 的显式 --date 绕过同判据), 不受本闸约束。
        _td_reason = intraday_skip_reason(today)
        if _td_reason:
            logger.warning("非交易日, 初级池跳过 (skipped=non_trading_day): %s", _td_reason)
            return _skip("non_trading_day")
    if not replay_0935 and not _tick_fresh(xtdata, today):
        # 数据陈旧探针 (职责 = 交易日内行情未推进/延迟; 假日已由上面日历闸拦下)
        return _skip("stale_tick_not_trading_day")

    boards, concepts, degraded_sources = fetch_boards_concepts_degraded(
        cfg, boards_fn=boards_fn, concepts_fn=concepts_fn
    )
    if "strong_boards" in degraded_sources:
        result: dict[str, Any] = {
            "date": today.isoformat(),
            "mode": "ebb_rank",
            "day_mode": day_mode,
            "entries": [],
            "ok": False,
            "degraded": True,
            "reason": "strong_boards_unavailable",
            "degraded_sources": degraded_sources,
        }
        _write_outputs(cfg, today, result, flag)
        return result

    if not boards:
        # v7 §4: 退潮分歧日无强势板块 = 空池合法, 禁止凑池
        result = build_primary_pool(cfg, [], boards, concepts, today, xtdata=xtdata)
        result["day_flag"] = flag
        result["day_mode"] = day_mode
        result["degraded_sources"] = degraded_sources
        _write_outputs(cfg, today, result, flag)
        logger.info("强势板块为空 → 初级池空 (v7 §4 合法)")
        return result

    if replay_0935:
        ranked, replay_stats = fetch_0935_rank(
            xtdata, today, download_fn=download_fn, local_fn=replay_local_fn
        )
        result = build_primary_pool(
            cfg,
            ranked,
            boards,
            concepts,
            today,
            xtdata=xtdata,
            is_st_fn=is_st_fn,
            is_new_fn=is_new_fn,
        )
        result["data_source"] = "xtquant_1m_replay_0935"
        result["replay_stats"] = replay_stats
        result["day_flag"] = flag
        result["day_mode"] = day_mode
        result["degraded_sources"] = degraded_sources
        _write_outputs(cfg, today, result, flag)
        logger.info(
            "初级退潮分歧日池(9:35 回放)落盘: 强势板块 %d 个, 入池 %d 只 (剔除 %s; 回放 %s)",
            len(boards),
            len(result["entries"]),
            result["excluded"],
            replay_stats,
        )
        return result

    spot_stats: dict[str, int] = {}
    ranked = fetch_spot_rank(xtdata, today=today, stats=spot_stats)
    result = build_primary_pool(
        cfg,
        ranked,
        boards,
        concepts,
        today,
        xtdata=xtdata,
        is_st_fn=is_st_fn,
        is_new_fn=is_new_fn,
    )
    result["spot_stats"] = spot_stats
    result["day_flag"] = flag
    result["day_mode"] = day_mode
    result["degraded_sources"] = degraded_sources
    _write_outputs(cfg, today, result, flag)
    logger.info(
        "初级盘中池落盘 (day_mode=%s): 强势板块 %d 个, 入池 %d 只 (剔除 %s)",
        day_mode,
        len(boards),
        len(result["entries"]),
        result["excluded"],
    )
    return result


def _write_outputs(
    cfg: IntelConfig, today: _dt.date, result: dict[str, Any], flag: dict[str, Any] | None
) -> None:
    result.setdefault("day_flag", flag)
    # 债-05: ebb 自产初级池统一 ebb_primary_pool_* 前缀, 与 intel 主链投影
    # data/intel/primary_pool/primary_pool_*.json (auction_rank 导出) 及
    # momentum_confirm/pools/primary_* 三份同名产物消歧 (禁再写旧名).
    # R2-B8 (盲审F2-N2): 原子写 (pools_ui/web 活读)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    ts = _now_iso()
    primary_path, failure_path = rank_artifact_paths(cfg, today)
    if result.get("degraded"):
        status = PoolReadStatus.DEGRADED
        # 日历/行情跳过没有更新板块结论，使用不同落点保留故障证据。
        atomic_write_json(
            failure_path,
            {
                "date": today.isoformat(),
                "generated_at": ts,
                "status": status,
                "reason": result["reason"],
                "degraded_sources": result["degraded_sources"],
            },
        )
    else:
        atomic_write_json(primary_path, result)
        status = PoolReadStatus.VALID_NONEMPTY if result["entries"] else PoolReadStatus.VALID_EMPTY
    write_heartbeat(
        "ebb_rank_scan",
        data_dir=cfg.data_dir,
        date=today,
        status=status,
        reason=result.get("reason"),
        degraded_sources=result["degraded_sources"],
        entries_n=len(result["entries"]),
        strong_boards_n=len(result.get("strong_boards") or []),
        spot_stats=result.get("spot_stats") or {},
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮分歧日初级池 9:35 排名扫描")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument(
        "--replay-0935",
        action="store_true",
        help="盘后重生成: 用 xtquant 本地 1m 回放 9:35 时点全市场排名 (替代实时 tick)",
    )
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        result = run_rank_scan(cfg, today, replay_0935=args.replay_0935)
    except Exception:
        logger.exception("ebb rank_scan 失败")
        return 1
    if result.get("ok") is False:
        return 1
    logger.info("完成: 入池 %d 只", len(result["entries"]))
    return 0


__all__ = [
    "build_primary_pool",
    "fetch_0935_rank",
    "fetch_concept_context",
    "fetch_spot_rank",
    "fetch_strong_boards",
    "run_rank_scan",
]


if __name__ == "__main__":
    import sys

    sys.exit(main())
