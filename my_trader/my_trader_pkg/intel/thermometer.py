"""趋势资金周期温度计 v2 (P4.6 接线机械半边, 2026-08-26).

权威定义: 情绪周期 v9 §3 (换钟: 连板 M1-M10 → 趋势资金周期温度计 v2)。
指标 C1-C8 全部可由 xtquant 日线计算 (v9 §3.1 「层 A 回测全覆盖」):

- C1 主线新高数   主线板块内创 20 日新高个股数 (主线经 THERMO_MAINLINE_CODES
  显式指定; 未指定 → 指标缺席如实登记 —— 主线确认条件含 AI 情报层 §4.1,
  非机械半边职责)
- C2 新高新低差   全市场 20 日新高数 − 新低数
- C3 成交集中度   前 5% 个股成交额占比 (**2026-09-06 标定后退出评分**, 仅
  注记: 891 日实证绝对≥45%/滚动分位两种形态对 5 日降温均无 IC —— 绝对线
  后5日转负率 44%=基线、滚动 p90 38%<基线 44%; 且中枢漂移会系统性压偏总分)
- C4 两融环比     融资余额周环比 (akshare 盘后源, best-effort 降级)
- C5 涨停家数     全市场涨停数 (降权; 涨停价口径复用 momentum_entry 权威)
- C6 主线趋势强度 主线板块 20 日等权涨幅 (同 C1 主线依赖)
- C7 拥挤度复合   C3 Z-score + C4 Z-score (风格漂移度数据源不可机械得,
  v2 初版缺省并入后续标定; 需滚动窗 z, 单日缺省缺席)
- C8 赚钱效应延续 昨日 20 日新高股今日平均表现

四段映射 (**2026-09-06 按 891 日全史回放标定**): score ≤ -5 瓦解 / -4~0
分歧修复 / +1~+4 一致 / ≥+5 高潮。贡献断点按经验分位 (±2 ≈ p10/p90):
C2 >+800→+2 / >0→+1 / <-100→-1 / <-1200→-2; C5 ≥140→+2 / ≥90→+1 /
<30→-1; C8 ≥+1.2%→+2 / >0→+1 / <0→-1 / ≤-1.2%→-2。机械半边 (C1/C4/C6
缺席) 正贡献上限 +6, 高潮 ≥+5 可达 —— 标定回放实证高潮 20 日 (2.2%) 全部
落在已知热点窗口 (2024-02-27 V 反 / 2024-09-26~10-08 九二四行情 / 2024-Q4
簇 / 2025-02/04/08 / 2026-01), 瓦解 58 日 (6.5%)。

**标定后纪律 (诚实边界)**: 阈值已按 891 日全史 (2023-01~2026-09) 实证标定,
温度计两端 (瓦解后5日 -0.51% vs 基线 +0.15%、一致 +0.38%) 有前向区分力。
**裁-14 终裁接线 (2026-09-06)**: 上半场 (一致/高潮) 经 ``mainline_online``
驱动 pool.decay 趋势容量池衰减豁免 (读数缺失/过期 fail-closed 照常衰减);
ebb 日型自动判型模块 (``ebb/auto_day_type.py``, J-01 执行方案 SPEC 2026-09-13)
已启用 (2026-09-13 用户裁决「全部启用」, day_flag.AUTO_DAY_TYPE=True) ——
无有效读数回退人工旗标再回退 daily; 接入仓位控制仍禁止。
P5 门槛②「温度计拐点命中 >60%」的判定 = ``inflection_hit_rate``
测量 + 人工裁决, 永不自动判。

调度: run_batch --batch thermometer (16:15, universe 批之后; 本地 1d 只读,
不自动下载历史 —— 标定回补走既有 xtdata 历史工具)。心跳由 run_batch 统一写。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from collections import Counter
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.thermometer")

NEW_HIGH_WINDOW = 20
C3_WARN = 0.45  # 注记线 (2026-09-06 标定后仅 meta 注记, 不再扣分)
C3_WATCH = 0.40
STAGES = ("瓦解", "分歧修复", "一致", "高潮")

# 贡献断点 (2026-09-06 891 日经验分位标定, ±2 ≈ p10/p90):
C2_STRONG, C2_WEAK, C2_BREAK = 800, -100, -1200
C5_STRONG, C5_GOOD, C5_WEAK = 140, 90, 30
C8_STRONG, C8_WEAK = 0.012, -0.012
_C3_PCT_WINDOW = 250  # C3 滚动分位窗口 (交易日)

_TREND_WINDOW = 20
_FETCH_BATCH = 800
# C4 两融查询窗口 (自然日, 30 日): 覆盖国庆/春节长假后仍余 ≥6 个交易日样本;
# 尾 6 样本 = 最新完整周 (SSE 次日发布, 当日 16:15 批读到的末样本天然为前一交易日)。
_C4_WINDOW_DAYS = 30
# 覆盖率下限 (0.9) 的语义与量级裕度见 market_data_sync.FEED_COVERAGE_MIN ——
# 读取侧共享权威 (2026-09-12 提取, ms_scan 同判据复用).


# ───────────────────────── 纯计算 (测试友好, 输入显式) ─────────────────────────


def new_high_low_flags(closes: list[float]) -> tuple[bool, bool]:
    """单票 20 日新高/新低判定 (C2 判据**单一权威**, 全市场广度面共用)。

    序列时间升序, 末值 = 当日; 窗口 = 前 ``NEW_HIGH_WINDOW`` 个交易日 (不含当日);
    序列 < 窗口+1 根 → ``(False, False)`` (数据不足不冒判, 同 ``count_new_high_low``)。
    平窗 (窗口 max == min, 如连续封板无波动) 按**新高**优先 —— 与
    ``count_new_high_low`` 原 if/elif 判据逐字节一致 (抽取不改变计数口径)。
    """
    if len(closes) < NEW_HIGH_WINDOW + 1:
        return False, False
    last, window = closes[-1], closes[-NEW_HIGH_WINDOW - 1 : -1]
    if last >= max(window):
        return True, False
    if last <= min(window):
        return False, True
    return False, False


def count_new_high_low(closes_hist: dict[str, list[float]]) -> tuple[int, int]:
    """C2 材料: {code: 截至当日的时间升序收盘序列} → (20 日新高数, 新低数)。

    序列末值为当日; 不足窗口+1 根的标的跳过 (数据不足不冒判)。判据委托
    ``new_high_low_flags`` (与全市场广度面共用同一权威)。
    """
    nh = nl = 0
    for hist in closes_hist.values():
        is_high, is_low = new_high_low_flags(hist)
        nh += is_high
        nl += is_low
    return nh, nl


def turnover_concentration(amounts: dict[str, float]) -> float | None:
    """C3: 前 5% 个股成交额占比; 空输入/非有限值剔除后 <10 只 → None (样本不足)."""
    vals = sorted((v for v in amounts.values() if math.isfinite(v) and v > 0), reverse=True)
    if len(vals) < 10:
        return None
    k = max(1, math.ceil(len(vals) * 0.05))
    top = sum(vals[:k])
    total = sum(vals)
    return top / total if total > 0 else None


def limit_up_count(frames: dict[str, dict[str, Any]]) -> int:
    """C5: 全市场涨停数 (收盘 ≥ 涨停价-0.005; 涨停价口径复用 momentum_entry)."""
    from my_trader_pkg.intel.momentum_entry import limit_pct_for, limit_price

    n = 0
    for code, f in frames.items():
        close = f.get("close")
        prev = f.get("prev_close") or f.get("preClose")
        if close is None or prev is None:
            continue
        try:
            close_f, prev_f = float(close), float(prev)
        except (TypeError, ValueError) as e:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后跳过
            logger.debug("涨停判定价格解析失败, 跳过 %s: %r", code, e)
            continue
        if not (math.isfinite(close_f) and math.isfinite(prev_f)) or close_f <= 0 or prev_f <= 0:
            continue
        limit = limit_price(prev_f, limit_pct_for(code, str(f.get("name") or "")))
        if close_f >= limit - 0.005:
            n += 1
    return n


def mainline_metrics(
    closes_hist: dict[str, list[float]], mainline_codes: frozenset[str]
) -> dict[str, float | None] | None:
    """C1/C6: 主线板块 20 日新高数 + 等权 20 日涨幅; 主线交集为空 → None."""
    hist = {c: h for c, h in closes_hist.items() if c.split(".")[0] in mainline_codes}
    if not hist:
        return None
    nh = 0
    rets: list[float] = []
    for h in hist.values():
        if len(h) < 2:
            continue
        base, last = h[-1], h[-_TREND_WINDOW - 1] if len(h) > _TREND_WINDOW else h[0]
        if base > 0 and last > 0:
            rets.append(base / last - 1.0)
        if len(h) >= NEW_HIGH_WINDOW + 1 and h[-1] >= max(h[-NEW_HIGH_WINDOW - 1 : -1]):
            nh += 1
    if not rets:
        return None
    return {"new_highs": float(nh), "trend_20d": sum(rets) / len(rets)}


def is_backfill_date(target: _dt.date | None) -> bool:
    """``--date`` 回补语义判据: 仅显式**历史**日才进回补 (标定回算) 模式.

    2026-09-06 修复 (24h 审计): 两入口原先用 ``bool(args.date)`` 区分回补 ——
    ``--date <今日>`` (当日补跑) 会误入回补模式: C4 诚实缺席 + end_time 截断,
    且原子覆盖当日读数文件, 当日已采集的 C4 数据静默丢失 (文件无 mode 字段,
    消费方不可辨)。
    """
    if target is None:
        return False
    return target < _cn_today()


def _cn_today() -> _dt.date:
    """CN 时区当日 (权威源 now_cn; 盲审 P1: 默认日界与 is_backfill_date 同源,
    否则非 CN 时区主机在 CN 日界错位窗口会误入回补)。"""
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


def margin_wow_pct() -> float | None:
    """C4: 融资余额周环比 (akshare 上交所源, 最新 6 个样本点 = 5 个交易日窗口).

    失败/不足 6 期 → None 降级 (不拿两期日环比冒充周环比: 日变化 ~0.5%
    量级, ±2% 断点按周变化设计, 失配会致 C4 实盘惰化 — 第二轮审计 B6-06)。

    R3-16 (2026-09-13): 原无参调用 akshare, 库默认 ``end_date=20230922``
    (历史常数) → C4 恒算 2023 年固定窗口、每日同值 (潜伏 E2)。改为显式
    窗口 [now-_C4_WINDOW_DAYS, now], 尾 6 样本即最新完整周。
    """
    try:
        import akshare as ak

        # 2026-09-06 (24h 审计): #4669 只给 run_batch 主体的两融采集加了硬超时,
        # 本入口 (16:15 温度计批 C4) 仍裸调同款接口 —— akshare 内部 requests
        # 无 timeout, SSL/DNS 级挂起可拖死整批 (8-31 实证 9.5h)。复用
        # fetchers_c4 权威实现, 不另造同语义双实现。
        from my_trader_pkg.common.tz_utils import now_cn
        from my_trader_pkg.intel.fetchers_c4 import _MARGIN_TIMEOUT_S, _fetch_hard_timeout

        end = business_day(now=now_cn())
        start = end - _dt.timedelta(days=_C4_WINDOW_DAYS)
        df = _fetch_hard_timeout(
            lambda: ak.stock_margin_sse(
                start_date=start.strftime("%Y%m%d"), end_date=end.strftime("%Y%m%d")
            ),
            _MARGIN_TIMEOUT_S,
        )
        col = next(c for c in df.columns if "融资余额" in str(c))
        rows = df.sort_values(df.columns[0]).tail(6)[col].astype(float).tolist()
        if len(rows) < 6 or rows[0] <= 0:
            return None
        return rows[-1] / rows[0] - 1.0
    except Exception as e:  # akshare 列名/网络任一失败均属外部源降级
        logger.info("两融数据获取失败, C4 按缺席降级: %r", e)
        return None


def money_effect_continuation(yest_new_highs: list[tuple[float, float]]) -> float | None:
    """C8: 昨日 20 日新高股今日平均收益; 输入 [(昨收, 今收)] <5 只 → None."""
    rets = []
    for y, t in yest_new_highs:
        if y > 0 and t > 0 and math.isfinite(y) and math.isfinite(t):
            rets.append(t / y - 1.0)
    if len(rets) < 5:
        return None
    return sum(rets) / len(rets)


# ───────────────────────── 评分与四段 (初版骨架, 待标定) ─────────────────────────


def score_and_stage(
    *,
    c1_new_highs: float | None,
    c2_diff: int | None,
    c4_wow: float | None,
    c5_limit_ups: int,
    c6_trend_20d: float | None,
    c8: float | None,
) -> tuple[int, str, list[dict[str, Any]]]:
    """贡献映射 (2026-09-06 891 日标定版 —— 禁止行为路径消费) → (score, stage, 明细)。

    标定要点: ① C3 退出评分 (绝对/滚动形态对 5 日降温均无 IC, 且中枢漂移
    压偏总分 —— 转为 run_thermometer 侧 meta 注记); ② 断点按经验分位
    (±2 ≈ p10/p90); ③ 瓦解 ≤-5 (回放 58 日 6.5%, 恢复稀疏语义) / 高潮 ≥+5
    (机械半边上限 +6, 可达 —— 回放 20 日全落已知热点窗口)。
    每条贡献显式留痕 (指标/条件/贡献分), 供 IC 标定研究回溯。
    """
    contrib: list[dict[str, Any]] = []

    def add(indicator: str, cond: str, points: int) -> None:
        contrib.append({"indicator": indicator, "cond": cond, "points": points})

    if c2_diff is not None:
        if c2_diff > C2_STRONG:
            add("C2", f"新高新低差 {c2_diff:+d} > +{C2_STRONG} (广度强)", 2)
        elif c2_diff > 0:
            add("C2", f"新高新低差 {c2_diff:+d} > 0", 1)
        elif c2_diff < C2_BREAK:
            add("C2", f"新高新低差 {c2_diff:+d} < {C2_BREAK} (广度崩塌)", -2)
        elif c2_diff < C2_WEAK:
            add("C2", f"新高新低差 {c2_diff:+d} < {C2_WEAK}", -1)
    if c4_wow is not None:
        if c4_wow >= 0.02:
            add("C4", f"两融环比 {c4_wow:+.1%} ≥ +2% (回补)", 1)
        elif c4_wow <= -0.02:
            add("C4", f"两融环比 {c4_wow:+.1%} ≤ -2% (去杠杆)", -1)
    if c5_limit_ups >= C5_STRONG:
        add("C5", f"涨停 {c5_limit_ups} 家 ≥ {C5_STRONG} (情绪高潮)", 2)
    elif c5_limit_ups >= C5_GOOD:
        add("C5", f"涨停 {c5_limit_ups} 家 ≥ {C5_GOOD}", 1)
    elif c5_limit_ups < C5_WEAK:
        add("C5", f"涨停 {c5_limit_ups} 家 < {C5_WEAK}", -1)
    if c1_new_highs is not None and c1_new_highs >= 5:
        add("C1", f"主线新高 {int(c1_new_highs)} 只 ≥ 5 (密集)", 1)
    if c6_trend_20d is not None:
        if c6_trend_20d >= 0.10:
            add("C6", f"主线 20 日 {c6_trend_20d:+.1%} ≥ +10%", 1)
        elif c6_trend_20d <= -0.10:
            add("C6", f"主线 20 日 {c6_trend_20d:+.1%} ≤ -10%", -2)
    if c8 is not None:
        if c8 >= C8_STRONG:
            add("C8", f"赚钱效应延续 {c8:+.2%} ≥ +1.2% (强)", 2)
        elif c8 > 0:
            add("C8", f"赚钱效应延续 {c8:+.2%}", 1)
        elif c8 <= C8_WEAK:
            add("C8", f"赚钱效应延续 {c8:+.2%} ≤ -1.2% (崩塌)", -2)
        else:
            add("C8", f"赚钱效应延续 {c8:+.2%}", -1)

    score = sum(c["points"] for c in contrib)
    if score <= -5:
        stage = STAGES[0]
    elif score <= 0:
        stage = STAGES[1]
    elif score <= 4:
        stage = STAGES[2]
    else:
        stage = STAGES[3]
    return score, stage, contrib


# ───────────────────────── 日频装配 (本地 1d 只读, 不自动下载) ─────────────────────────


def _env_mainline_codes() -> frozenset[str]:
    from my_trader_pkg.env_utils import env_str_set

    return frozenset(t.split(".")[0] for t in env_str_set("THERMO_MAINLINE_CODES"))


def run_thermometer(
    cfg: Any,
    today: _dt.date | None = None,
    xtdata: Any = None,
    backfill: bool = False,
    *,
    market_input_pack: Any = None,
    market_loader: Any = None,
    require_market_input_pack: bool = False,
    historical_date: _dt.date | None = None,
) -> dict[str, Any]:
    """当日温度计读数计算 + 落盘 thermo_YYYYMMDD.json (研究性读数).

    数据面: xtquant 本地 1d (get_market_data_ex 只读) + akshare 两融(降级)。
    覆盖不足/指标缺席如实登记 (indicators[].status), 不猜测补齐。
    新鲜度判据 (2026-09-12 换): 有效数据日众数 + 覆盖率比例 ≥ ``FEED_COVERAGE_MIN``
    (禁 max/any 极值代理); 判据值随读数落盘于 ``feed`` 块。
    backfill=True (历史标定回算, 2026-09-05): 末根校验语义反转 —— 本地 1d
    已下载到最新后末根恒为今日, 回算历史日时要求「末根 ≥ 目标日」(数据覆盖
    该日即可), 且 C4 两融为当日截面源历史不可回溯 → 诚实缺席不盖历史戳。
    ``historical_date``: 显式历史日（与 ``market_input_pack`` 的 ``backfill``
    身份同日）。``purpose=backfill`` 的包必须由它通过
    ``validate_pack_for_batch`` 的历史合同；缺省 ``None`` 时生产当日路径不变。
    """
    today = today or _cn_today()
    if require_market_input_pack:
        if market_input_pack is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "thermometer 缺少 MarketInputPack (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": "blocked",
                    "blocked": True,
                    "executable_set": [],
                    "preserve_previous": True,
                },
            }
        try:
            from my_trader_pkg.intel.market_data import validate_pack_for_batch

            payload = getattr(market_input_pack, "payload", market_input_pack)
            # 显式历史日必须原样下传：``purpose=backfill`` 包的日期合同就靠它，
            # 缺省 None 会把历史包当成「没给日期」而 fail-closed。
            validate_pack_for_batch(
                payload,
                "thermometer",
                verify_references=True,
                historical_date=historical_date,
            )
        except Exception as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": f"thermometer 行情包拒绝: {exc} (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": "blocked",
                    "blocked": True,
                    "executable_set": [],
                    "preserve_previous": True,
                },
            }
        if not callable(market_loader) and xtdata is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "thermometer 缺少显式 provider adapter (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": "blocked",
                    "blocked": True,
                    "executable_set": [],
                    "preserve_previous": True,
                },
            }
        if callable(market_loader):
            xtdata = market_loader(market_input_pack, today)
    if xtdata is None:
        return {
            "batch": "thermometer",
            "ok": False,
            "degraded": True,
            "status": "BLOCKED",
            "rc": 2,
            "blocked": True,
            "preserve_previous": True,
            "executable_set": [],
            "message": "缺少显式 MiniQMT 行情 adapter，保留旧结论",
            "stats": {"blocked": True, "preserve_previous": True, "executable_set": []},
        }
    stamp = today.strftime("%Y%m%d")

    out: dict[str, Any] = {
        "date": today.isoformat(),
        "schema_version": "1",
        "note": "阈值已按 891 日全史标定 (2026-09-06); mainline_online 为 "
        "pool.decay 行为路径唯一权威 (fail-closed); 本读数为日频快照与注记",
        "indicators": [],
    }
    ind = out["indicators"]

    def _mark(cid: str, name: str, value: Any, status: str = "ok") -> None:
        ind.append({"id": cid, "name": name, "value": value, "status": status})

    try:
        codes = list(xtdata.get_stock_list_in_sector("沪深A股") or [])
    except Exception as e:
        logger.warning("股票列表获取失败: %r", e)
        codes = []
    closes_hist: dict[str, list[float]] = {}
    amounts: dict[str, float] = {}
    frames_last: dict[str, dict[str, Any]] = {}
    yest_nh: list[tuple[float, float]] = []
    bar_day_counts: Counter[str] = Counter()  # 各码 1d 末根日期直方图 (新鲜度判据材料)
    # 回补模式 (2026-09-05 修复): end_time 截断到目标日 —— 不截断时帧尾恒为
    # 缓存末根 (最新交易日), 逐日回算会全部读到同一天的数据盖历史戳 (#4699 缺陷,
    # 25 日读数全同实证)。当日模式维持 end_time='' (读全量, 末根校验防陈旧)。
    end_time = stamp if backfill else ""
    for i in range(0, len(codes), _FETCH_BATCH):
        try:
            raw = read_daily_frames(
                xtdata,
                ["close", "amount"],
                codes[i : i + _FETCH_BATCH],
                period="1d",
                start_time="",
                end_time=end_time,
                count=NEW_HIGH_WINDOW + 2,
            )
        except Exception as e:
            logger.warning("1d 批量读取失败 (本批跳过): %r", e)
            continue
        for sym, f in (raw or {}).items():
            try:
                if f is None or len(f) < 2:
                    continue
                # 逐码末根日期入直方图, 新鲜度由**众数 + 覆盖率比例**判 (见下方闸):
                # 停牌/滞后股的末根是旧日期, 不得让「个别码刷新」代表「数据源已
                # 交付当日」(24h 审计 2026-08-29 原意保留: 个别码旧 ≠ 全天降级;
                # 2026-09-12 换判据: max 极值代理下「只有个别码新」也会放行)。
                closes = [float(x) for x in f["close"].tolist()]
                if not all(math.isfinite(c) for c in closes[-NEW_HIGH_WINDOW - 2 :]):
                    continue
                day = str(f.index[-1])[:8]
                bar_day_counts[day] += 1
                closes_hist[sym] = closes
                amounts[sym] = float(f["amount"].iloc[-1])
                frames_last[sym] = {
                    "close": closes[-1],
                    "prev_close": closes[-2],
                }
                # C8 材料: 昨日为 20 日新高者 → (昨收, 今收)
                if len(closes) >= NEW_HIGH_WINDOW + 2:
                    y, win = closes[-2], closes[-NEW_HIGH_WINDOW - 2 : -2]
                    if y >= max(win) and closes[-1] > 0 and y > 0:
                        yest_nh.append((y, closes[-1]))
            except (TypeError, ValueError, IndexError) as e:
                # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后跳过
                logger.debug("1d 帧解析失败, 跳过 %s: %r", sym, e)
                continue

    # 新鲜度判据材料 (两处降级分支共用): 有效数据日众数 + 目标日覆盖数 + 样本数。
    # 判据**不得用极值代理** (规则 pool_write_retract_guard §2.6): 「末端根 =
    # max(各码末根)」曾被个别已刷新码满足 → 放行 → 落盘读数出自异质陈旧混合面
    # (2026-09-07/09-09~09-11 实证: C2 落盘 −204/−206/−209/−207 vs 真值
    # +253/+119/−771/−1583; C5 落盘 12/8/8/5 vs 真值 94/49/39/40)。
    # 判据值随读数落盘 (含降级分支): 使「部分缺失」与「大面积陈旧」复盘可区分。
    fresh = feed_freshness(bar_day_counts, stamp, at_least=backfill, expected_n=len(set(codes)))
    feed_day, fresh_n, sample_n = fresh["feed_day"], fresh["fresh_n"], fresh["sample_n"]
    ratio = fresh["coverage"]
    out["feed"] = {
        "feed_day": feed_day,
        "fresh_n": fresh_n,
        "coverage_n": sample_n,
        "coverage_ratio": round(ratio, 4),
    }
    coverage = len(closes_hist)
    _mark("coverage", "全市场 1d 覆盖数", coverage)
    if coverage < 500:
        out["ok"] = False
        out["message"] = f"本地 1d 覆盖 {coverage} < 500, 读数不可信 (须先回补历史)"
        _persist(cfg, today, out)
        return out
    # 新鲜度闸 (B7 审计 2026-08-28 原意, 2026-09-12 换判据): 本地 1d 从不自动
    # 刷新, 末根仍是昨日时昨日事实会盖今日戳落盘。
    # 回补模式 (历史标定, 2026-09-05): 语义 = 数据覆盖目标日即可 (末根 ≥ 目标日)。
    stale = not fresh["ok"]
    if stale:
        out["ok"] = False
        out["message"] = (
            f"本地 1d 未覆盖目标日 (有效数据日 {feed_day or '无'}, "
            f"末根≥{stamp} 覆盖 {fresh_n}/{sample_n}), 按覆盖不足降级"
            if backfill
            else f"本地 1d 未含今日 bar (疑似未刷新), 按覆盖不足降级 "
            f"(有效数据日 {feed_day or '无'}, 覆盖 {fresh_n}/{sample_n})"
        )
        _persist(cfg, today, out)
        return out

    mainline = _env_mainline_codes()
    nh, nl = count_new_high_low(closes_hist)
    _mark("C2", "新高新低差", nh - nl)
    c3 = turnover_concentration(amounts)
    _mark("C3", "成交集中度", c3, "ok" if c3 is not None else "insufficient")
    c5 = limit_up_count(frames_last)
    _mark("C5", "涨停家数", c5)
    ml = mainline_metrics(closes_hist, mainline) if mainline else None
    _mark("C1", "主线新高数", ml and ml["new_highs"], "ok" if ml else "no_mainline")
    _mark("C6", "主线趋势强度20d", ml and ml["trend_20d"], "ok" if ml else "no_mainline")
    # C4 两融 = akshare 当日截面源, 历史不可回溯 (2026-09-05 回补模式诚实缺席:
    # 取今日值会盖历史戳, 禁); 当日模式维持 best-effort 降级语义。
    c4 = None if backfill else margin_wow_pct()
    _mark(
        "C4", "两融周环比", c4, "ok" if c4 is not None else ("absent" if backfill else "degraded")
    )
    c8 = money_effect_continuation(yest_nh)
    _mark("C8", "赚钱效应延续", c8, "ok" if c8 is not None else "insufficient")
    _mark("C7", "拥挤度复合", None, "pending_calibration (风格漂移源缺失, 滚动 z 需序列)")

    score, stage, contrib = score_and_stage(
        c1_new_highs=(ml or {}).get("new_highs") if ml else None,
        c2_diff=nh - nl,
        c4_wow=c4,
        c5_limit_ups=c5,
        c6_trend_20d=(ml or {}).get("trend_20d") if ml else None,
        c8=c8,
    )
    out["score"] = score
    out["stage"] = stage
    out["contributions"] = contrib
    # C3 注记 (2026-09-06 标定: 退出评分, 仅观察面 —— 绝对水位 + 滚动 250 日
    # 分位 + 全史分位; C3 原始值跨映射版本不变, 历史序列可直接复用)
    out["c3_context"] = _c3_context(cfg, c3, today)
    out["ok"] = True
    out["message"] = f"温度 {score:+d} ({stage}) / 覆盖 {coverage}"
    _persist(cfg, today, out)
    return out


def _c3_context(cfg: Any, c3: float | None, today: _dt.date) -> dict[str, Any] | None:
    """C3 观察注记: 绝对水位 + 滚动 250 日分位 + 全史分位 (读 thermo 前序序列).

    C3 已退出评分 (无 IC 实证), 本函数仅供 meta/晨报观察拥挤度形态;
    序列不足 (前序 <30 日) 或 C3 缺席 → 如实登记, 不猜。
    """
    if c3 is None:
        return None
    hist: list[tuple[str, float]] = []
    try:
        for p in sorted(Path(cfg.thermo_dir).glob("thermo_*.json")):
            try:
                t = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, ValueError) as e:
                logger.debug("C3 注记序列读取失败, 跳过 %s: %r", p.name, e)
                continue
            if not t.get("ok") or not t.get("date") or t["date"] >= today.isoformat():
                continue
            for it in t.get("indicators", []):
                if it.get("id") == "C3" and it.get("value") is not None:
                    hist.append((t["date"], float(it["value"])))
                    break
    except OSError as e:
        logger.debug("C3 注记目录读取失败: %r", e)
    if len(hist) < 30:
        return {"abs": c3, "pct_1y": None, "pct_hist": None, "note": "序列不足30日"}
    vals = [v for _, v in hist]
    return {
        "abs": c3,
        "abs_warn": c3 >= C3_WARN,
        "pct_1y": round(_rank_in(vals[-_C3_PCT_WINDOW:], c3), 4),
        "pct_hist": round(_rank_in(vals, c3), 4),
    }


def _rank_in(vals: list[float], v: float) -> float:
    """v 在 vals 中的分位 (≤ 计数占比); 空序列 → 0.0。"""
    if not vals:
        return 0.0
    return sum(1 for x in vals if x <= v) / len(vals)


# 主线在线判定 (裁-14 终裁接线, 2026-09-06): 上半场 (一致/高潮) = 趋势在线
# —— pool.decay 趋势容量池豁免衰减 (v9「趋势还在逻辑就没过期」);
# 分歧修复/瓦解/读数缺失或过期 = fail-closed 离线 (衰减照常, 对池 freshness 保守)。
MAINLINE_STAGES = frozenset({"一致", "高潮"})


def _latest_ok_reading(
    thermo_dir: Path, *, max_age_days: int = 4, as_of: _dt.date | None = None
) -> dict[str, Any] | None:
    """最近一次有效 ok 读数 (mainline_online / ebb 自动日型的共同 as-of 权威).

    读 thermo_dir 最新 ok 读数: 日期距今 ≤ max_age_days (4 个自然日覆盖周末;
    afterclose 15:45 早于当日 16:15 温度计批, 消费的是昨收读数 —— as-of 语义
    正确)。最新一条 ok 读数即过期 → None (不翻旧档); 任何缺失/降级 → None。

    ``as_of`` (2026-09-15 增量审计 IE-1): 历史重跑日按该日取 as-of 读数 ——
    只看 ``date ≤ as_of`` 的读数、过期基准也锚定 as_of (与当日实跑时看到的
    读数面一致)。缺省 None = 走 now_cn() (在线消费语义, mainline_online 不变)。
    """
    try:
        files = sorted(Path(thermo_dir).glob("thermo_*.json"))
    except OSError:
        return None
    for p in reversed(files):
        try:
            t = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.debug("最新读数解析失败, 跳过 %s: %r", p.name, e)
            continue
        if not t.get("ok") or not t.get("date"):
            continue
        try:
            d = _dt.date.fromisoformat(str(t["date"]))
        except ValueError as e:
            logger.debug("最新读数日期解析失败, 跳过 %s: %r", p.name, e)
            continue
        # 日界走 CN 权威钟 (thermometer 守卫钉: 机器钟 date.today() 在非 CN
        # 时区主机/日界错位窗口会误判离线, 与 _cn_today 同源)。
        from my_trader_pkg.common.tz_utils import now_cn

        anchor = as_of if as_of is not None else business_day(now=now_cn())
        if d > anchor:
            # as-of 语义: 目标日之后落盘的读数对历史日不可见 (IE-1)。
            continue
        if (anchor - d).days > max_age_days:
            return None  # 最新一条即过期 → 无效 (不翻旧档)
        return t
    return None


def mainline_online(thermo_dir: Path, *, max_age_days: int = 4) -> bool:
    """最近一次有效读数判主线是否在线 (pool.decay 消费的唯一权威).

    读 thermo_dir 最新 ok 读数: stage ∈ {一致, 高潮} 且日期距今 ≤ max_age_days
    (4 个自然日覆盖周末; afterclose 15:45 早于当日 16:15 温度计批, 消费的
    是昨收读数 —— as-of 语义正确)。任何缺失/降级/过期 → False (fail-closed)。
    """
    t = _latest_ok_reading(thermo_dir, max_age_days=max_age_days)
    return t is not None and str(t["stage"]) in MAINLINE_STAGES


def latest_ok_stage(
    thermo_dir: Path, *, max_age_days: int = 4, as_of: _dt.date | None = None
) -> str | None:
    """最近一次有效读数的 stage (ebb 自动日型判定的唯一 as-of 权威).

    与 mainline_online 同款 as-of 语义: 最新 ok 读数过期/缺失/降级 → None
    (fail-closed 交回退链, 不猜)。stage 不在四段枚举内 → None。
    ``as_of`` 透传 `_latest_ok_reading` (历史重跑日按该日截读数, IE-1)。
    """
    t = _latest_ok_reading(thermo_dir, max_age_days=max_age_days, as_of=as_of)
    if t is None:
        return None
    stage = str(t.get("stage") or "")
    return stage if stage in STAGES else None


def _persist(cfg: Any, today: _dt.date, out: dict[str, Any]) -> None:
    """落盘当日读数 (原子写).

    守卫 (2026-09-07 午间审计 R10): 收到 ok=False 且磁盘已有同日 ok=True
    读数时跳过 —— 16:15 成功读数后晚间手工重跑遇 QMT 未开 (覆盖不足/末根
    陈旧)不得把好读数毁掉 (mainline_online 退化 T-1、晨报注记丢失当日值);
    ok=True 覆写 ok=False (当日补跑救回) 与无好读数时失败照落 (fail-visible)
    均保持原语义。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    if out.get("ok") is False:
        _p = cfg.thermo_dir / f"thermo_{today.strftime('%Y%m%d')}.json"
        existing = read_thermo(cfg, today)
        if existing is not None and existing.get("ok") is True:
            logger.warning(
                "温度计 %s 已有 ok=True 读数, 跳过失败读数落盘 (保留好读数): %s",
                today.isoformat(),
                out.get("message", ""),
            )
            return
        # 2026-09-28 真因 (L3 轮次内偶发红)：守卫复用了 read_thermo —— 它按「缺失/损坏 → None」
        # 设计 (为注记侧诚实降级)，任何 OSError 都降级为 None ⇒ 只要读那一刻瞬时失败
        # (Windows 文件被占用等)，守卫就 fail-open ⇒ 把当日好读数毁掉 (且只留 debug 日志)。
        # 故这里**区分**「无文件」(照写，fail-visible 语义不变) 与「文件在但读不出来」(拒写，
        # fail-closed)：宁可少写一条失败读数，也不冒毁掉 16:15 好读数的风险。
        if existing is None and _p.exists():
            logger.warning(
                "温度计 %s 读数存在但读取失败/日期不符, 跳过失败读数落盘以防覆写好读数: %s",
                today.isoformat(),
                out.get("message", ""),
            )
            return
    cfg.thermo_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(cfg.thermo_dir / f"thermo_{today.strftime('%Y%m%d')}.json", out)


def read_thermo(cfg: Any, d: _dt.date) -> dict[str, Any] | None:
    """读当日温度计读数; 缺失/损坏/日期不符 → None (注记侧诚实降级)."""
    p: Path = cfg.thermo_dir / f"thermo_{d.strftime('%Y%m%d')}.json"
    try:
        payload = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("温度计读数缺失/损坏, 注记降级: %s %r", p.name, e)
        return None
    if payload.get("date") != d.isoformat():
        return None
    return payload


def thermo_annotation(cfg: Any, d: _dt.date) -> dict[str, Any] | None:
    """日型注记附件 (只注记不判型): {thermo_score, thermo_stage, note}."""
    t = read_thermo(cfg, d)
    if t is None:
        return None
    return {
        "thermo_score": t.get("score"),
        "thermo_stage": t.get("stage"),
        "note": "温度计 v2 初版读数 (未标定), 仅注记",
    }


# ───────────────────── P5 门槛②测量骨架: 拐点命中率 (判定永远人工) ─────────────────────


def inflection_hit_rate(data_dir: Path, *, horizon_days: int = 5) -> dict[str, Any]:
    """读 thermo_* 序列 → 拐点事件与后验命中统计 (P5 门槛②测量骨架).

    拐点定义 (初版): stage 相邻两日迁移且跨大段 (分歧修复↔瓦解 = 下拐,
    分歧修复→一致/高潮 = 上拐)。命中: 下拐后 horizon 日 C6 或 C2 差分
    均值继续走弱 (≤0), 上拐后走强 (≥0)。序列不足/主线缺席如实登记。
    """
    # 读数实际落 data_dir/thermometer/ (出生即 glob 错层 → series 恒空,
    # 2026-09-06 接线时发现并修复; 兼容保留旧直落路径)
    files = sorted(Path(data_dir).glob("thermometer/thermo_*.json"))
    if not files:
        files = sorted(Path(data_dir).glob("thermo_*.json"))
    series: list[dict[str, Any]] = []
    for p in files:
        try:
            t = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后跳过
            logger.debug("温度计序列文件读取失败, 跳过 %s: %r", p.name, e)
            continue
        if t.get("ok") and t.get("stage"):
            series.append({"date": t["date"], "score": t.get("score"), "stage": t["stage"]})
    events: list[dict[str, Any]] = []
    if len(series) >= 2:
        for prev, cur in zip(series, series[1:], strict=False):
            p_idx = STAGES.index(prev["stage"]) if prev["stage"] in STAGES else None
            c_idx = STAGES.index(cur["stage"]) if cur["stage"] in STAGES else None
            if p_idx is None or c_idx is None or p_idx == c_idx:
                continue
            direction = "down" if c_idx < p_idx else "up"
            events.append(
                {
                    "date": cur["date"],
                    "from": prev["stage"],
                    "to": cur["stage"],
                    "direction": direction,
                }
            )
    return {
        "series_n": len(series),
        "events_n": len(events),
        "events": events,
        "hit_check": "pending_series (后验验证须 C6/C2 序列 ≥ horizon+1 日, 标定研究承接)",
        "note": "P5 门槛②判定 = 本测量 + 人工裁决, 永不自动判 (v9 §8 / A5 边界)",
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="温度计 v2 (研究性读数, P4.6 机械半边)")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日; 本地 1d 须覆盖)")
    parser.add_argument("--hit-rate", action="store_true", help="只输出拐点命中率测量骨架结果")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    if args.hit_rate:
        print(json.dumps(inflection_hit_rate(cfg.data_dir), ensure_ascii=False, allow_nan=False))
        return 0
    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else _cn_today()
    )
    # --date 显式历史日 = 标定回算模式 (末根 ≥ 目标日语义 + C4 诚实缺席);
    # 当日补跑 (--date <今日>) 仍走当日模式, 不覆盖丢失当日 C4
    out = run_thermometer(cfg, today=today, backfill=is_backfill_date(today))
    logger.info("温度计: %s", out.get("message", ""))
    return 0 if out.get("ok") else 2


__all__ = [
    "C3_WARN",
    "STAGES",
    "count_new_high_low",
    "inflection_hit_rate",
    "is_backfill_date",
    "limit_up_count",
    "mainline_metrics",
    "main",
    "margin_wow_pct",
    "money_effect_continuation",
    "new_high_low_flags",
    "read_thermo",
    "run_thermometer",
    "score_and_stage",
    "thermo_annotation",
    "turnover_concentration",
]
