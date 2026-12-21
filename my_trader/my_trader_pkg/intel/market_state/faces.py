"""MSAS 五面读数装载 —— 只读聚合既有产物, 不重算任何指标 (权威源唯一).

SPEC docs/市场状态自适应系统_SPEC_20260910.md §5.1:
- T 面 = mt 市场闸 (CANSLIM M) + ADX regime 两输入规则表 (M1 注记期)
- E 面 = 日频温度计四段 (thermometer.py 权威, 直接引用)
- B 面 = st_env 表 board_ecology 指标值 (数据口径, 不读 stage 语义)
- F 面 = 温度计 C4 两融 + THS 行业资金流净流入 (全市场量能分位数据面未接线,
  诚实 pending)
- V 面 = 上证综指/创业板指/科创50 三指数等权聚合已实现波动 (唯一新增面级计算)

每面统一返回 dict:
{face, stage, status(ok/stale/missing), date, inputs{...}, note, z_info{...}|None}
所有函数带 biz_date (PIT 口径), 数据缺失诚实降级, 禁猜测补齐。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import sqlite3
import statistics
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.market_state import constants as C
from my_trader_pkg.intel.thermometer import STAGES, read_thermo

logger = logging.getLogger("intel.market_state.faces")

# 交易日回溯步数上限: 覆盖最长假期段 (十一 8 天) + 充足余量, 防日历故障死循环
_SESSION_WALK_CAP = 40


def _recent_sessions(before: _dt.date, n: int) -> list[_dt.date]:
    """``before`` 之前最近 n 个 A 股交易日 (升序)。

    日历不可用时 is_trading_day 降级 True → 退化为自然日序列 (fail-open,
    与该权威源自身降级语义一致, 绝不比现状更保守)。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.market.trading_session import is_trading_day

    out: list[_dt.date] = []
    d = before - _dt.timedelta(days=1)
    for _ in range(_SESSION_WALK_CAP):
        if len(out) >= n:
            break
        if is_trading_day(_dt.datetime(d.year, d.month, d.day, tzinfo=CN_TZ)):
            out.append(d)
        d -= _dt.timedelta(days=1)
    return list(reversed(out))


# ---------------------------------------------------------------------------
# E 面: 日频温度计四段 (直接引用, 不重算)
# ---------------------------------------------------------------------------


def read_face_e(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """E 面 = 温度计四段; 当日缺失 → 上一交易日读数标 stale; 再缺 → missing."""
    t = read_thermo(cfg, biz_date)
    if t is not None and t.get("ok") is True:
        stage = str(t.get("stage") or "")
        if stage not in STAGES:
            return _face("E", "missing", biz_date, note=f"温度计段位非法: {stage!r}", z_info=None)
        return _face(
            "E",
            "ok",
            biz_date,
            stage=stage,
            inputs={"score": t.get("score"), "message": t.get("message")},
            z_info={"kind": "score", "score": t.get("score")},
        )
    # 上一交易日回退 (非自然日): 周一缺失应沿用周五读数标 stale (§5.3.3);
    # 自然日回退会去找周日文件 → 本应 stale 被误判 missing
    prev_sessions = _recent_sessions(biz_date, 1)
    prev_d = prev_sessions[0] if prev_sessions else biz_date - _dt.timedelta(days=1)
    t_prev = read_thermo(cfg, prev_d)
    if t_prev is not None and t_prev.get("ok") is True:
        stage = str(t_prev.get("stage") or "")
        if stage not in STAGES:
            return _face("E", "missing", biz_date, note="温度计段位非法(上一交易日)", z_info=None)
        return _face(
            "E",
            "stale",
            prev_d,
            stage=stage,
            inputs={"score": t_prev.get("score"), "message": t_prev.get("message")},
            z_info={"kind": "score", "score": t_prev.get("score")},
            note="当日温度计缺失, 沿用上一交易日读数 (§5.3.3)",
        )
    return _face("E", "missing", biz_date, note="温度计连续缺失")


# ---------------------------------------------------------------------------
# T 面: mt 市场闸 + ADX regime 两输入规则表
# ---------------------------------------------------------------------------


def _index_bars(biz_date: _dt.date) -> dict[str, Any]:
    """沪深300 OHLC 装载 (尽力而为): 收盘走 lt.factors 权威装载 (meta 版, 附
    末根真实日期); 高低价经 ``read_local_frames`` 显式候选链直取, 失败 →
    收盘近似 (high=low=close, 诚实注记).

    F-09 修复 (2026-10-04 用户裁决一步收敛, 审计 B06-C03, E2 复现 d07_4):
    - 高低价原走裸 ``get_market_data_ex`` **隐式** ``data_dir``
      (P-20260925-10 形态; 收口 V 面 1m 腿的同一提交漏改本腿) —— 现改
      ``read_local_frames`` (显式候选链 + ``fill_data=False`` + 互补合并,
      形态照抄同文件 V 面 1m 腿先例);
    - 尾对齐加**末根日期闸** (V 面 IC-2 同型): 长度对齐不再是唯一判据 ——
      收盘腿末根 != biz_date → 整面 missing 化 (ADX 输入窗整体早退, 不再
      静默错标 date=biz_date); 高低价腿末根 != biz_date → 收盘近似 + 注记,
      陈旧窗不再覆写新鲜 closes。末根判据缺失 (日期不可解析) → 不降级
      (不因判据缺失误伤, 同 mt market_gate 口径)。
    """
    # C-04：跨泳道只用公开名（intel.lt.factors.index_date_str，2026-10-05 由
    # _index_date_str 转正；私有名跨泳道 import 原被 test_intel_pool_convergence_g6 判红）。
    from my_trader_pkg.intel.lt.factors import index_date_str, load_price_series_meta

    iso_day = biz_date.strftime("%Y%m%d")
    info = (load_price_series_meta([C.INDEX_SYM], as_of=biz_date) or {}).get(C.INDEX_BARE) or {}
    closes: list[float] = list(info.get("closes") or [])
    closes_last = str(info.get("last_date") or "")
    if closes and closes_last and closes_last != iso_day:
        # 收盘腿陈旧闸: 末根 < biz_date 时 ADX 输入窗整体早退, 快照却承诺
        # date=biz_date —— 按数据不足降级 (closes 置空 → read_face_t missing)。
        logger.warning(
            "T 面指数 %s 收盘腿末根 %s 陈旧 (< biz_date %s) → 按数据不足降级 (T 面 missing)",
            C.INDEX_SYM,
            closes_last,
            iso_day,
        )
        return {
            "closes": [],
            "highs": None,
            "lows": None,
            "stale_note": f"收盘腿陈旧 (末根 {closes_last} < {iso_day}), ADX 输入窗整体早退",
        }
    highs: list[float] | None = None
    lows: list[float] | None = None
    stale_note = ""
    try:
        from xtquant import xtdata

        from my_trader_pkg.intel.market_data_sync import read_local_frames

        def _note_read_failure(dir_: str | None, e: Exception) -> None:
            # 同 V 面 1m 腿 (#5292 bandit B112 守卫钉): read_local_frames 吞异常
            # 续读下一候选, 通用 warning 不含标的 —— sym 级失败留痕由本回调补回
            # (谁记的 + 记了哪个指数, 措辞可变、语义不可变)。
            logger.warning(
                "T 面指数高低价取数失败 (按收盘近似): sym=%s dir=%s err=%r",
                C.INDEX_SYM,
                dir_,
                e,
            )

        # start_time="" = 全史 (同旧 get_market_data_ex 语义, 尾对齐需全史尾段);
        # data_dir 显式走唯一权威候选链 (xtquant_datadir.md §5 / P-20260925-10:
        # 隐式默认值需活连接, 终端离线即抛 ⇒ 高低价恒收盘近似)。
        fr = read_local_frames(
            xtdata,
            [C.INDEX_SYM],
            period="1d",
            start_time="",
            end_time=iso_day,
            fields=["high", "low", "close"],
            batch=1,
            on_read_error=_note_read_failure,
        )
        df = fr.get(C.INDEX_SYM)
        if df is not None and len(df):
            cols = []
            for col in ("high", "low", "close"):
                try:
                    cols.append([float(x) for x in df[col].tolist()])
                except (KeyError, TypeError, ValueError):
                    cols = []
                    break
            try:
                last = index_date_str(list(df.index)[-1])
            except (AttributeError, TypeError, IndexError):
                last = ""
            if len(cols) == 3 and len(cols[0]) == len(cols[1]) == len(cols[2]):
                n = len(closes)
                # n<=0 守卫 (2026-09-12): 原 `[-0:]` 退化为**全史**切片, 绕过
                # read_face_t 的 `if not closes: missing` 守卫 → ADX 语义由 1100
                # 日窗变全史 (既有隐患, #5058 后触发面收窄但未消除)。
                if n > 0 and len(cols[0]) >= n:
                    if last and last != iso_day:
                        # 末根日期闸: 陈旧窗即使长度足够也不得通过尾对齐 (d07_4
                        # E2 形态: 末根落后 5 交易日全链通过、快照 ok)。高低价
                        # missing 化 → 收盘近似; 新鲜 closes 不被陈旧窗覆写。
                        logger.warning(
                            "T 面指数 %s 高低价腿末根 %s 陈旧 (< biz_date %s) → 收盘近似 + 注记",
                            C.INDEX_SYM,
                            last,
                            iso_day,
                        )
                        stale_note = f"高低价腿陈旧 (末根 {last} < {iso_day}) → ADX 收盘近似"
                    else:
                        # 尾部对齐 (market_gate 量能同款): 全史与 lt.factors 1100
                        # 自然日窗长度恒不齐, 不对齐则真实高低价被静默丢弃,
                        # ADX 恒走收盘近似。末根判据缺失 (last 空) → 照旧对齐
                        # (不因判据缺失误伤)。
                        highs, lows = cols[0][-n:], cols[1][-n:]
                        closes = cols[2][-n:]
                    # xtquant 样本短于 closes 窗口 → 保留 None (收盘近似, 诚实注记)
    except Exception as e:  # xtquant 不可用/接口异常 → 收盘近似 (同 mt market_gate 降级形态)
        # warning 级 (F-09③, 对齐 IC-6 口径): 生产批日志级别 INFO, debug 不可见
        # —— 降级留痕须与「不静默吞没」的注释承诺一致。
        logger.warning("T 面指数高低价取数失败 (按收盘近似): %r", e)
        highs = lows = None
    return {"closes": closes, "highs": highs, "lows": lows, "stale_note": stale_note}


def _adx_regime(
    closes: list[float], highs: list[float] | None, lows: list[float] | None
) -> tuple[Any, bool]:
    """ADX regime (market/market_state.py 权威); 无高低价 → 收盘近似 (approx=True)."""
    from my_trader_pkg.market.market_state import ADXTracker

    tracker = ADXTracker()
    # 无高低价 → 收盘近似 (high=low=close, 诚实注记); hs/ls 具名赋值满足
    # mypy 收窄 (invariance 下两分支互不相容, 同 mt market_gate vols 口径)
    hs: list[float] = highs if highs is not None and len(highs) == len(closes) else closes
    ls: list[float] = lows if lows is not None and len(lows) == len(closes) else closes
    approx = hs is closes or ls is closes
    for i, c in enumerate(closes):
        tracker.update(float(hs[i]), float(ls[i]), c)
    if not tracker.initialized:
        return None, approx
    return tracker.regime, approx


def _fuse_t(mt_state: str, adx: Any, adx_approx: bool) -> dict[str, Any]:
    """T 三档规则表 v1 (注记期): mt 状态优先, 否则 ADX; 一致性注记 (§5.1)."""
    mt_map = {"uptrend": "上升", "defensive": "下降"}
    adx_map = {"trending_up": "上升", "trending_down": "下降", "ranging": "震荡"}
    mt_stage = mt_map.get(mt_state)
    # F-18 (2026-10-03 审计): Py3.12 下 str(MarketRegime.X)='MarketRegime.X'
    # 不命中小写值键 → ADX 腿 stage 映射恒失效 (mt 缺失时有读数却报 unknown,
    # agree 恒 None)。取枚举 value 形态; 纯 str 入参 (旧测试桩) 原样命中。
    adx_stage = adx_map.get(getattr(adx, "value", adx)) if adx is not None else None
    if mt_stage is not None:
        stage = mt_stage
    elif adx_stage is not None:
        stage = adx_stage
    else:
        return {"stage": "unknown", "note": "mt 无结论且 ADX 无读数", "agree": None}
    agree: bool | None = None
    if mt_stage is not None and adx_stage is not None:
        agree = mt_stage == adx_stage
    note_parts = [f"mt={mt_state}", f"adx={adx}"]
    if adx_approx:
        note_parts.append("ADX 收盘近似(无高低价)")
    return {"stage": stage, "note": ", ".join(note_parts), "agree": agree}


def read_face_t(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """T 面 = mt 市场闸 (只记录不控制) + ADX regime 聚合."""
    from my_trader_pkg.intel.mt.market_gate import load_market_gate_state

    mt = load_market_gate_state(cfg, as_of=biz_date)
    mt_state = str(mt.get("state") or "")
    bars = _index_bars(biz_date)
    closes = bars["closes"]
    # F-09: 装载器带回的陈旧注记并入快照 note (陈旧降级不再静默)
    stale_note = str(bars.get("stale_note") or "")
    if not closes:
        note = f"指数序列空 (mt={mt_state})"
        if stale_note:
            note = f"{note}; {stale_note}"
        return _face("T", "missing", biz_date, note=note)
    adx, approx = _adx_regime(closes, bars["highs"], bars["lows"])
    fused = _fuse_t(mt_state, adx, approx)
    stage = fused["stage"]
    status = "ok" if stage != "unknown" else "missing"
    fused_note = fused["note"] + (f"; {stale_note}" if stale_note else "")
    return _face(
        "T",
        status,
        biz_date,
        stage=stage if stage != "unknown" else None,
        inputs={
            "mt_state": mt_state,
            # F-18: 与 _fuse_t 同口径记枚举 value 形态 (str(枚举) 在 Py3.12 下
            # 是 'MarketRegime.X' 全名, 快照 inputs 无法与 adx_map 键对照)
            "adx": getattr(adx, "value", adx),
            "adx_approx": approx,
        },
        note=fused_note,
        z_info={"agree": fused["agree"]},
    )


# ---------------------------------------------------------------------------
# B 面: st_env 表 board_ecology 指标值 (数据口径, 不读 stage 语义)
# ---------------------------------------------------------------------------


def _st_env_row(db_path: Path, biz_date: _dt.date) -> dict[str, Any] | None:
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            db_path,
            "SELECT * FROM st_env WHERE biz_date<=? ORDER BY biz_date DESC LIMIT 1",
            (biz_date.isoformat(),),
        )
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return None
    return dict(rows[0]) if rows else None


def read_face_b(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """B 面 = 涨停生态指标值档化 (st_env 表); 阈值标定域初值."""
    row = _st_env_row(cfg.db_path, biz_date)
    if row is None:
        return _face("B", "missing", biz_date, note="st_env 无读数")
    lu = row.get("limit_up_cnt")
    br = row.get("break_rate")
    row_date = row.get("biz_date")
    # freshness 闸 (§5.3.3): 读数龄 >2 交易日 → missing (fail-closed, 窗口外
    # 旧行不再无限沿用); 当日 ok / 前 2 个交易日内 stale
    usable = {biz_date.isoformat()} | {s.isoformat() for s in _recent_sessions(biz_date, 2)}
    if str(row_date) not in usable:
        return _face(
            "B",
            "missing",
            biz_date,
            inputs={"biz_date": row_date},
            note="st_env 读数过期 (>2 交易日, §5.3.3)",
        )
    stale = str(row_date) != biz_date.isoformat()
    if lu is None or br is None:
        return _face(
            "B",
            "missing",
            biz_date,
            inputs={"biz_date": row_date},
            note="st_env 涨停生态指标值为空",
        )
    lu, br = float(lu), float(br)
    if lu >= C.B_LIMIT_UP_EXPAND and br <= C.B_BREAK_RATE_EXPAND:
        stage = "扩散"
    elif lu < C.B_LIMIT_UP_CONTRACT or br > C.B_BREAK_RATE_CONTRACT:
        stage = "收缩"
    else:
        stage = "中性"
    return _face(
        "B",
        "stale" if stale else "ok",
        row_date if isinstance(row_date, str) else biz_date,
        stage=stage,
        inputs={
            "limit_up_cnt": lu,
            "limit_down_cnt": row.get("limit_down_cnt"),
            "max_board": row.get("max_board"),
            "break_rate": br,
            "mainline_conc": row.get("mainline_conc"),
            "biz_date": row_date,
        },
        note="st_env 指标值口径 (不引用 stage 语义, SPEC §5.1)",
        z_info=None,
    )


# ---------------------------------------------------------------------------
# F 面: 温度计 C4 两融 + THS 行业资金流净流入 (量能分位 pending)
# ---------------------------------------------------------------------------


# THS 行业资金流净流入查询 (静态 SQL, 禁动态拼表名/条件 —— SAST B608 纪律;
# 双源 = 主源 ths_industry_summary / 备源 ths_flow_summary(industry))
_SQL_THS_INDUSTRY_NET = (
    "SELECT d, SUM(net_inflow) AS s FROM ths_industry_summary "
    "GROUP BY d HAVING d<=? ORDER BY d DESC LIMIT 1"
)
_SQL_THS_FLOW_NET = (
    "SELECT d, SUM(net_inflow) AS s FROM ths_flow_summary "
    "WHERE kind='industry' GROUP BY d HAVING d<=? ORDER BY d DESC LIMIT 1"
)


def _ths_fresh(read_date: str | None, biz_date: _dt.date) -> bool:
    """THS 资金流读数是否新鲜: 读数日 ∈ {业务日} ∪ 最近 2 个交易日.

    ``_ths_net_inflow`` 取 ``<= biz_date`` 的最近一行, 断供数月也会命中旧行;
    不设闸时过期读数仍参与 F 面多数投票且 status=ok (PIT 诚实性缺陷)。
    """
    if not read_date:
        return False
    try:
        day: _dt.date | None = _dt.date.fromisoformat(read_date)
    except ValueError:
        logger.debug("THS 资金流读数日期非法: %r", read_date)
        day = None
    return day is not None and day in {biz_date, *_recent_sessions(biz_date, 2)}


def _ths_net_inflow(db_path: Path, biz_date: _dt.date) -> tuple[float | None, str | None]:
    """THS 行业资金流净流入 (亿元): 主源 ths_industry_summary, 备源
    ths_flow_summary(industry); 缺失 → (None, None) 诚实降级."""
    from my_trader_pkg.intel.store import read_only_rows

    for sql in (_SQL_THS_INDUSTRY_NET, _SQL_THS_FLOW_NET):
        try:
            rows = read_only_rows(db_path, sql, (biz_date.isoformat(),))
        except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
            logger.debug("THS 资金流查询失败 (换备源): %r", e)
            continue
        if rows and rows[0]["s"] is not None:
            return float(rows[0]["s"]), str(rows[0]["d"])
    return None, None


def _c4_value(thermo: dict[str, Any] | None) -> float | None:
    for ind in (thermo or {}).get("indicators") or []:
        if ind.get("id") == "C4" and ind.get("status") == "ok" and ind.get("value") is not None:
            return float(ind["value"])
    return None


def _amount_percentile(db_path: Path, biz_date: _dt.date) -> tuple[float | None, float | None, int]:
    """F 面第三输入: 全市场量能分位 (§5.1, 2026-09-13 立项接线).

    当日总量 = Σ market_breadth.amount (同表同码口径); 分位 = 该值在严格早于
    业务日的日总量序列 (PIT 右端点 T-1) 中的下侧占比。基线 < F_AMT_MIN_BASELINE
    或当日无行 → 诚实 None (不猜); 表不可读由 sqlite3 异常冒泡 (调用侧已 catch)。
    """
    from my_trader_pkg.intel.store import read_market_breadth, read_market_breadth_totals

    rows = read_market_breadth(db_path, biz_date)
    amt_total: float | None = None
    if rows:
        vals = [float(r["amount"]) for r in rows if r["amount"] is not None]
        if vals:
            amt_total = sum(vals)
    totals = read_market_breadth_totals(db_path, before=biz_date)
    n = len(totals)
    if amt_total is None or n < C.F_AMT_MIN_BASELINE:
        return amt_total, None, n
    below = sum(1 for t in totals.values() if t < amt_total)
    return amt_total, below / n, n


def read_face_f(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """F 面 = C4 两融 + THS 行业资金流 + 全市场量能分位 三输入多数投票 (§5.1)."""
    thermo = read_thermo(cfg, biz_date)
    c4 = _c4_value(thermo)
    ths_net, ths_date = _ths_net_inflow(cfg.db_path, biz_date)
    ths_stale = ths_net is not None and not _ths_fresh(ths_date, biz_date)
    if ths_stale:  # 过期读数不投票 (THS 断供数月仍命中旧行的 PIT 诚实闸)
        ths_net = None
    amt_err = False
    try:
        amt_total, amt_pct, amt_n = _amount_percentile(cfg.db_path, biz_date)
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
        logger.warning("量能分位数据面不可读 (F 面降级): %r", e)
        amt_total, amt_pct, amt_n = None, None, 0
        amt_err = True  # IC-3: 失败态须与欠采样态可判别 (note 不冒充「基线不足」)
    c4_vote = (
        "流入"
        if c4 is not None and c4 > C.F_C4_INFLOW
        else "流出"
        if c4 is not None and c4 < C.F_C4_OUTFLOW
        else "均衡"
        if c4 is not None
        else None
    )
    ths_vote = (
        "流入"
        if ths_net is not None and ths_net > 0
        else "流出"
        if ths_net is not None and ths_net < 0
        else "均衡"
        if ths_net is not None
        else None
    )
    amt_vote = (
        "流入"
        if amt_pct is not None and amt_pct > C.F_AMT_PCT_HIGH
        else "流出"
        if amt_pct is not None and amt_pct < C.F_AMT_PCT_LOW
        else "均衡"
        if amt_pct is not None
        else None
    )
    votes = [v for v in (c4_vote, ths_vote, amt_vote) if v is not None]
    stage = None
    if votes:
        from collections import Counter

        top_vote, top_n = Counter(votes).most_common(1)[0]
        stage = top_vote if top_n > len(votes) // 2 else "均衡"
    # U3 子输入分歧注记 (chaos.u3 消费): ≥2 票全一致 → agree=True, 有分歧 → False
    agree: bool | None = None
    if len(votes) >= 2:
        agree = len(set(votes)) == 1
    note_parts = []
    if ths_stale:
        note_parts.append(f"THS 行业资金流读数过期 ({ths_date}, 不计票)")
    if amt_pct is None:
        if amt_err:
            note_parts.append("全市场量能分位数据面不可读 (降级, 诚实 pending)")
        else:
            note_parts.append(
                "全市场量能分位基线不足 (诚实 pending)"
                if amt_n < C.F_AMT_MIN_BASELINE
                else "全市场量能分位数据面缺当日行 (诚实 None)"
            )
    if agree is False:
        note_parts.append("资金面输入分歧")
    return _face(
        "F",
        "ok" if stage is not None else "missing",
        biz_date,
        stage=stage,
        inputs={
            "c4": c4,
            "ths_net_inflow_yi": ths_net,
            "ths_date": ths_date,
            "c4_vote": c4_vote,
            "ths_vote": ths_vote,
            "amount_total": round(amt_total, 2) if amt_total is not None else None,
            "amount_pct": round(amt_pct, 4) if amt_pct is not None else None,
            "amount_baseline_n": amt_n,
            "amount_vote": amt_vote,
        },
        note=", ".join(note_parts) if note_parts else "",
        z_info={"agree": agree},
    )


# ---------------------------------------------------------------------------
# V 面: 三指数等权聚合已实现波动 (唯一新增面级计算)
# ---------------------------------------------------------------------------


def realized_vol(closes: list[float], window: int = 20) -> dict[str, Any]:
    """20 日年化已实现波动 (纯函数): sigma = pstdev(近 window 日日收益) × √252."""
    if len(closes) < window + 1:
        return {"sigma": None, "status": "insufficient", "n": len(closes)}
    rets = [closes[i] / closes[i - 1] - 1.0 for i in range(len(closes) - window, len(closes))]
    sigma = statistics.pstdev(rets) * math.sqrt(252)
    return {"sigma": sigma, "status": "ok", "n": len(rets)}


def realized_vol_series(closes: list[float], window: int = 20) -> list[float]:
    """逐点 20 日年化已实现波动序列 (与 ``realized_vol`` 同口径, 右端点逐步右移)。

    末值 = 当日读数; 全序列即该指标的**自身历史分布** (V 面段位分位的基线, PIT:
    右端点 ≤ 当日, 无前视)。
    """
    out: list[float] = []
    for i in range(window + 1, len(closes) + 1):
        rets = [closes[j] / closes[j - 1] - 1.0 for j in range(i - window, i)]
        out.append(statistics.pstdev(rets) * math.sqrt(252))
    return out


def _quantile(vals: list[float], q: float) -> float:
    """经验分位点 (升序取样, 端点夹紧; 空序列 → 0.0)。"""
    if not vals:
        return 0.0
    ordered = sorted(vals)
    idx = int(round(q * (len(ordered) - 1)))
    return ordered[max(0, min(len(ordered) - 1, idx))]


def _stale_note(stale_by: dict[str, str]) -> str:
    """陈旧指数注记 (IC-2): 名 + 有效段末根日期, 供排查与快照留痕。"""
    if not stale_by:
        return ""
    return "; 未参与聚合 (数据陈旧): " + ", ".join(f"{b}@{d}" for b, d in sorted(stale_by.items()))


def _agg_vol_series(series_by_bare: dict[str, list[float]]) -> list[float]:
    """三指数 sigma 序列尾对齐等权平均 (三指数同日历 ⇒ 尾对齐 = 同日对齐)。

    科创50 史短故取公共尾部 (n = 各序列最小长度); 聚合当日读数 = agg_series[-1]
    (= 逐指数当日 sigma 均值, 口径唯一取 agg_series[-1])。
    """
    n = min(len(s) for s in series_by_bare.values())
    out: list[float] = []
    for i in range(n):
        out.append(sum(s[len(s) - n + i] for s in series_by_bare.values()) / len(series_by_bare))
    return out


# 1m 日内波动腿: 当日 1m 收盘 < 该数根 (<25% 时长) → 诚实 None (不拿半日冒充全日)。
_INTRADAY_MIN_BARS = 60


def _index_intraday_vols(biz_date: _dt.date) -> dict[str, float | None]:
    """V 面 1m 日内已实现波动注记 (年化): {裸码: sigma_1m 或 None}。

    数据面 = ``market_data_sync`` 指数 1m 下载段落地处 (userdata_mini/datadir,
    xtdata 默认 data_dir); 2026-09-13 探测实证: 终端自录指数 1m 断更不可依赖。
    年化口径 = pstdev(1m 收益率) × √(240×252) (A 股日 240 分钟); 取数异常/当日
    无行/不足 _INTRADAY_MIN_BARS 根 → 该指数 None (注记面, 不炸 V 面主口径)。
    """
    out: dict[str, float | None] = {b: None for b in C.V_INDEX_BARES}
    try:
        from xtquant import xtdata
    except Exception:
        return out
    from my_trader_pkg.intel.market_data_sync import read_local_frames

    start = biz_date.strftime("%Y%m%d")
    for sym, bare in zip(C.V_INDEX_SYMS, C.V_INDEX_BARES, strict=True):

        def _note_read_failure(dir_: str | None, e: Exception, *, _sym: str = sym) -> None:
            # read_local_frames 吞异常续读下一候选, 通用 warning 不含标的 ——
            # 逐指数注记面须自记 sym 级失败留痕 (#5292 bandit B112 守卫钉钉住
            # 「谁记的 + 记了哪个指数」, 措辞可变、语义不可变)。
            logger.warning("指数 1m 取数失败, 该指数注记 None: sym=%s dir=%s err=%r", _sym, dir_, e)

        try:
            # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
            # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
            # data_dir 显式走权威候选链（xtquant_datadir.md §5 / P-20260925-10：
            # 隐式默认值需活连接，终端离线即抛 ⇒ 指数注记面静默全 None）。
            fr = read_local_frames(
                xtdata,
                [sym],
                period="1m",
                start_time=start,
                end_time=start,
                fields=["close"],
                batch=1,
                on_read_error=_note_read_failure,
            )
            df = fr.get(sym)
            if df is None or not len(df):
                continue
            closes = [float(df.at[i, "close"]) for i in df.index]
        except Exception as e:
            # 注记面降级: 取数异常 → 该指数 None (不炸 V 面主口径)。留痕以免静默吞没
            # (bandit B112 try/except/continue 基线外发现, 2026-09-13 L3 轮 [21/91])。
            # warning 级 (2026-09-15 增量审计 IC-6): 生产批日志级别 INFO, debug
            # 不可见 —— 注释自称「留痕以免静默吞没」须与实际级别一致。
            # 循环内解析行 (float(df.at[...])) 抛错仍走本臂; 取数失败已由
            # on_read_error 回调在吞异常前留痕, 不再依赖本臂。
            logger.warning("指数 1m 取数失败, 该指数注记 None: sym=%s err=%r", sym, e)
            continue
        if len(closes) < _INTRADAY_MIN_BARS:
            continue
        rets = [closes[i] / closes[i - 1] - 1.0 for i in range(1, len(closes))]
        if not rets:
            continue
        out[bare] = round(statistics.pstdev(rets) * math.sqrt(240 * 252), 4)
    return out


def read_face_v(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """V 面 = 上证综指/创业板指/科创50 三指数等权聚合已实现波动档化。

    聚合不影响每个指数的单独使用: 逐指数 sigma/pct/series_n 并列保留在
    inputs.index_sigma/index_pct/index_series_n (2026-09-13 用户裁决 B 方案)。
    """
    from my_trader_pkg.intel.lt.factors import load_price_series_meta

    # 窗口显式传参 (2026-09-13 口径校准, 数值不变): 此前走缺省参数 = 隐式继承
    # lt.factors._PRICE_LOOKBACK_DAYS, lt 泳道改窗口 V 面会静默漂移; 阈值是窗口内
    # 滚动历史三分位 (机制), 故取数窗口必须由 market_state 自己的常量锚定。
    # meta 版 (2026-09-15 增量审计 IC-2): 附带各指数有效段末根真实日期, 供陈旧
    # 判别 —— 三指数尾对齐=同日对齐的前提是各指数末日都 == biz_date, 任一指数
    # 本地 1d 末端陈旧时其序列整体错位, agg[-1] 会混不同日期的 sigma 平均。
    meta_by = load_price_series_meta(
        list(C.V_INDEX_SYMS), as_of=biz_date, lookback_days=C.V_PRICE_LOOKBACK_DAYS
    )
    index_sigma: dict[str, float | None] = {}
    index_pct: dict[str, float | None] = {}
    index_series_n: dict[str, int] = {}
    stale_by: dict[str, str] = {}
    series_by: dict[str, list[float]] = {}
    iso_day = biz_date.strftime("%Y%m%d")
    for bare in C.V_INDEX_BARES:
        meta_i = meta_by.get(bare) or {}
        closes = meta_i.get("closes") or []
        last_date = str(meta_i.get("last_date") or "")
        sigma_i = realized_vol(closes)["sigma"]
        index_sigma[bare] = round(sigma_i, 4) if sigma_i is not None else None
        series_i = realized_vol_series(closes)
        index_series_n[bare] = len(series_i)
        if sigma_i is not None and series_i:
            index_pct[bare] = round(sum(1 for x in series_i if x <= sigma_i) / len(series_i), 4)
        else:
            index_pct[bare] = None
        if last_date and last_date != iso_day:
            # 陈旧指数不参与聚合 (与「序列不足不参与聚合」同处置): 参与即把
            # 陈旧日期的 sigma 错位映射到 biz_date (2026-09-12 实证: 000300.SH
            # 本地陈旧 12 个交易日)。last_date 落 note 供排查。
            stale_by[bare] = last_date
        elif sigma_i is not None:
            series_by[bare] = series_i

    if len(series_by) < 1:
        return _face(
            "V",
            "missing",
            biz_date,
            inputs={
                "sigma": None,
                "index_sigma": index_sigma,
                "index_pct": index_pct,
                "index_series_n": index_series_n,
            },
            note=(
                "三指数序列均不足 (n="
                + ", ".join(f"{b}:{index_series_n[b]}" for b in C.V_INDEX_BARES)
                + ")"
                + _stale_note(stale_by)
            ),
            z_info=None,
        )
    # 段位 = 聚合 sigma 序列的历史三分位 (2026-09-12 回标定; 2026-09-13 三指数等权);
    # U2 邻带 = k × 聚合序列标准差 (标准化带)
    agg_series = _agg_vol_series(series_by)
    if len(agg_series) < C.V_MIN_SERIES:
        return _face(
            "V",
            "missing",
            biz_date,
            inputs={
                "sigma": None,
                "series_n": len(agg_series),
                "index_sigma": index_sigma,
                "index_pct": index_pct,
                "index_series_n": index_series_n,
            },
            note=(
                f"聚合序列不足 {C.V_MIN_SERIES} 点 ({len(agg_series)})"
                " —— 分位段位不可靠, 诚实 missing" + _stale_note(stale_by)
            ),
            z_info=None,
        )
    sigma = agg_series[-1]
    lo_b = _quantile(agg_series, C.V_PCT_LOW)
    hi_b = _quantile(agg_series, C.V_PCT_HIGH)
    band = C.U2_V_SIGMA_K * statistics.pstdev(agg_series)
    pct = sum(1 for x in agg_series if x <= sigma) / len(agg_series)
    stage = "低" if sigma <= lo_b else "高" if sigma > hi_b else "中"
    # 1m 日内波动注记腿 (§5.4.7 遗留①收口, 2026-09-13): 档位仍以 1d 聚合为主口径,
    # 1m 逐指数读数并列保留 (聚合不影响单指数使用) + 聚合均值注记。
    intraday = _index_intraday_vols(biz_date)
    intraday_vals = [v for v in intraday.values() if v is not None]
    sigma_1m = round(sum(intraday_vals) / len(intraday_vals), 4) if intraday_vals else None
    note = (
        "三指数等权聚合 (上证/创业板指/科创50, §5.4.7 回标定 2026-09-13); "
        "逐指数读数见 inputs.index_sigma; 1m 日内波动注记见 inputs.index_sigma_1m"
    )
    absent = [b for b in C.V_INDEX_BARES if b not in series_by and b not in stale_by]
    if absent:
        note += f"; 未参与聚合 (序列不足): {', '.join(absent)}"
    note += _stale_note(stale_by)
    return _face(
        "V",
        "ok",
        biz_date,
        stage=stage,
        inputs={
            "sigma": round(sigma, 4),
            "pct": round(pct, 4),
            "series_n": len(agg_series),
            "index_sigma": index_sigma,
            "index_pct": index_pct,
            "index_series_n": index_series_n,
            "index_sigma_1m": intraday,
            "sigma_1m": sigma_1m,
        },
        note=note,
        z_info={
            "kind": "sigma",
            "sigma": sigma,
            "pct": pct,
            "boundary_lo": lo_b,
            "boundary_hi": hi_b,
            "band": band,
        },
    )


# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------


def _face(
    face: str,
    status: str,
    date: _dt.date | str,
    *,
    stage: str | None = None,
    inputs: dict[str, Any] | None = None,
    note: str = "",
    z_info: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "face": face,
        "stage": stage,
        "status": status,
        "date": date.isoformat() if isinstance(date, (_dt.date, _dt.datetime)) else str(date),
        "inputs": inputs or {},
        "note": note,
        "z_info": z_info,
    }


def read_all_faces(cfg: Any, biz_date: _dt.date) -> dict[str, dict[str, Any]]:
    """五面齐读 (PIT); 单面失败不影响其余面 (诚实降级)."""
    return {
        "T": read_face_t(cfg, biz_date),
        "E": read_face_e(cfg, biz_date),
        "B": read_face_b(cfg, biz_date),
        "F": read_face_f(cfg, biz_date),
        "V": read_face_v(cfg, biz_date),
    }


__all__ = [
    "read_all_faces",
    "read_face_e",
    "read_face_t",
    "read_face_b",
    "read_face_f",
    "read_face_v",
    "realized_vol",
    "realized_vol_series",
]
