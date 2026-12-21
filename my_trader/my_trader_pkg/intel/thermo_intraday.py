"""盘中温度计（战术层）—— 盘中市场温度监测子系统.

权威 SPEC: docs/盘中温度计战术层_SPEC_20260907.md（§3 交易时钟 / §4 指标族 /
§5 同时段分位 / §6 事件层 / §8 快照落盘）。与日频温度计 thermometer.py
（战略层, 16:15 批）并存：本模块**不改动** mainline_online / pool.decay /
thermo_annotation 任何语义。

一步落地形态（无影子期 / 无兼容层）:
- 数据面: xtquant 本地 1m（当日, get_market_data_ex 批量只读, 代码侧按索引
  日期过滤, 对边界语义免疫）+ 1d 收盘历史（当日首跑构建日缓存, 供新高 /
  连板 / 昨日涨停判定）+ 上一交易日分钟量能聚合（I5/K4 分母; 日静态 →
  首跑构建日缓存 yest_amt_*.json, 交易日历取 trading_session.
  previous_trading_day 权威日历, 周一/节后自动跳过非交易日 —— 2026-09-07
  前自然日昨日口径致周一 I5/K4 全天 no_data）;
- 竞价指标 K1-K3 用当日首根 1m 的 open（A 股官方开盘价 = 集合竞价撮合价,
  精确口径）; K4 竞价量能近似版 = 首根 1m amount 含竞价+首分钟
  （SPEC §4.3 M2 近似; tick 流期精确版替换）;
- 评分: 各分量同时段分位 z（基线表 bucket_stats_v1.json, --build-baseline
  离线构建, 逐日 PIT）等权合成温度分 [-10,10] 与四段映射（断点沿用日频
  标定口径, 战术层独立标定研究承接）; 基线缺失 → score=null 诚实降级;
- 事件层 E1-E6: 纯函数判定 + 台账去重 / 日上限 + action_hint 建议
  （SPEC §6.4/6.5）; 冰点/过热形态证据文件 + open_gate_state 闸门 API
  （fail-open, 只吃已人工确认的建议, SPEC §6.6/§7）。

调度: schtasks mynautilustrader_intel_thermo_intra 每 5 分钟（注册器
scripts/register_intel_scheduled_tasks.py, live_scan 同款先例）; 非交易
时段自退写 skip 心跳（与 live/mc_watchdog 同口径）。心跳 key=thermo_intra。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
from typing import Any
from my_trader_pkg.common.tz_utils import CN_TZ

from my_trader_pkg.intel.thermo_intraday_store import (
    EVIDENCE_TTL_MIN,
    _append_events,
    _load_baseline,
    _persist,
    _read_events,
    _read_snapshot,
    _update_evidence,
    confirm_hint,
    open_gate_state,
)

logger = logging.getLogger("intel.thermo_intraday")

# ───────────────────────── 常量（阈值集中, SPEC §6.2/§9 纪律） ─────────────────────────

BUCKET_MINUTES = 5
_FETCH_BATCH = 800

# 交易时段: [09:31, 15:01) 分钟快照; 非此窗口自退 (skip 心跳).
_TRADING_START = _dt.time(9, 31)
_TRADING_END = _dt.time(15, 1)
# 午休不采样 (SPEC §3.1): 11:30 是合法 SLOT(末快照保留), 故扣开区间 (11:30, 13:00)。
_LUNCH_OPEN = _dt.time(11, 30)
_LUNCH_CLOSE = _dt.time(13, 0)

# 5 分钟桶全集: 09:35..11:30 (24) + 13:05..15:00 (24)
_SLOT_TIMES = (
    [(9, 35), (9, 40), (9, 45), (9, 50), (9, 55)]
    + [(10, m) for m in range(0, 60, 5)]
    + [(11, m) for m in range(0, 30, 5)]
    + [(11, 30)]
    + [(13, m) for m in range(5, 60, 5)]
    + [(14, m) for m in range(0, 60, 5)]
    + [(15, 0)]
)
SLOTS = tuple(f"{h:02d}:{m:02d}" for h, m in _SLOT_TIMES)

# 事件阈值 (E1-E6, v1 常量; 分位形态升级由标定研究承接, SPEC §6.2):
E1_BLOWUP_ABS, E1_BLOWUP_JUMP = 0.60, 0.20
E2_MIN_HEIGHT = 2
E3_PULSE = 0.005
E4_COVER_PCT, E4_STALE_S, E4_MISS_SNAPS = 0.80, 60, 3
E5_LD_ABS, E5_LD_JUMP = 30, 15
E6_LU_JUMP = 20
EVENT_DEDUP_WINDOW_MIN = 15
EVENT_DAILY_CAPS = {"E1": 3, "E2": 2, "E4": 5, "E5": 3, "E6": 3}
ACTION_HINTS = frozenset({"OPEN_PAUSE_SUGGEST", "HOT_NOTE", "RISK_NOTE", "OPS_CHECK"})


# ───────────── 指标族纯计算层（已迁至 thermo_intraday_indicators.py） ─────────────
# 2026-09-19 拆分 (python_large_files 棘轮清偿): 限价判定 / I1-I6 / K1-K4 /
# 同时段分位 z / 温度分合成, 连同 _MIN_SAMPLE / _NH_WINDOW / STAGES /
# SCORE_BOUNDS / Z_CAP 阈值, 整体迁至 ``thermo_intraday_indicators``（纯函数,
# 无 I/O / 不吃 cfg, 与下方采样-事件-落盘-入口职责不相干）。此处 re-export
# 保持本模块全部同名公共符号, 既有
# ``from my_trader_pkg.intel.thermo_intraday import limit_up`` 调用路径与
# ``thermo_intraday_baseline`` 的模块级依赖组合形态不变, **零行为变更**。
from my_trader_pkg.intel.thermo_intraday_indicators import (
    SCORE_BOUNDS,
    STAGES,
    Z_CAP,
    _MIN_SAMPLE,
    _NH_WINDOW,
    _limit_down_price,
    _limit_pct,
    _limit_price,
    auction_limit_open_count,
    auction_premium,
    blowup_rate,
    board2_advance_rate,
    consecutive_height,
    high_low_open_ratio,
    intraday_score,
    limit_down_count,
    limit_down_hit,
    limit_up,
    limit_up_count_frame,
    money_effect_realtime,
    new_high_low_diff,
    trailing_limit_ups,
    volume_ratio,
    yest_limit_up_set,
    yest_new_high_set,
    zscore,
)


def bucket_slot(ts: _dt.datetime) -> str:
    """快照时刻 → 5 分钟桶标签 (钳制到 [09:35, 15:00]; 13:00–13:05 归 13:05, 尾盘归 15:00).

    R3-17 (2026-09-14): 原 docstring 自称「午休归 13:05」与实现**不符** —— 11:31–12:59
    既不被钳制、也不在 ``SLOTS`` 内 (会原样输出非法 slot)。本函数**刻意不改行为**:
    既有钉子 ``test_bucket_slot_clamping`` 明确钉住 ``11:45 → "11:45"``; 缺口改由
    采样闸 ``_in_trading_window`` 扣除午休承担 —— 该区间不再有快照进入本函数。
    """
    t = ts.time()
    if t <= _dt.time(9, 35):
        return "09:35"
    if t >= _dt.time(14, 56):  # 收盘定型桶捕获 14:56-15:00 尾盘
        return "15:00"
    if _dt.time(13, 0) <= t <= _dt.time(13, 5):
        return "13:05"
    m = (t.minute // BUCKET_MINUTES) * BUCKET_MINUTES
    return f"{t.hour:02d}:{m:02d}"


def _day_start_end(day: _dt.date) -> tuple[str, str]:
    return f"{day.strftime('%Y%m%d')}091500", f"{day.strftime('%Y%m%d')}150100"


def _parse_bar_ts(raw: Any) -> _dt.datetime | None:
    """1m 帧索引时间串 (``YYYYMMDDHHMMSS``) → 带 CN 时区的 datetime; 不可解析 → None.

    R3-04 (2026-09-14): 供「数据年龄」判据取帧**末根**时间 —— 原实现只用进程
    取数时长冒充数据新鲜度, 使「数据停更」与「市场不动」不可区分。
    """
    s = str(raw).strip()
    if len(s) < 14 or not s[:14].isdigit():
        return None
    try:
        return _dt.datetime.strptime(s[:14], "%Y%m%d%H%M%S").replace(tzinfo=CN_TZ)
    except ValueError:
        return None


# ───────────────────────── 事件判定（纯函数, SPEC §6.2） ─────────────────────────


def detect_events(
    *,
    now_iso: str,
    i1: int,
    i2: float | None,
    ld_count: int,
    index_ret: float | None,
    coverage: int,
    universe: int,
    stale_secs: float,
    miss_snaps: int,
    prev_i1: int | None,
    prev_i2: float | None,
    prev_ld: int | None,
    dragon_code: str | None,
    dragon_height: int,
    dragon_blown: bool,
    ledger: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """E1-E6 判定 → 事件列表 (未过 §6.4 去重/上限闸; 闸在 _append_events).

    龙头定义 v1 (operational, 无主线依赖, SPEC §6.2): 连板高度最高者;
    并列时取价格更高者 (竞价成交额口径待研究承接)。
    """
    events: list[dict[str, Any]] = []

    def _dedup_ok(etype: str, code: str | None) -> bool:
        for e in ledger:
            if e.get("type") != etype or e.get("code") != code:
                continue
            try:
                ts = _dt.datetime.fromisoformat(e["ts"])
            except (KeyError, ValueError, TypeError) as e:
                logger.debug("台账时间戳异常, 视无冲突: %r", e)
                continue
            age_min = (_dt.datetime.fromisoformat(now_iso) - ts).total_seconds() / 60.0
            if 0 <= age_min < EVENT_DEDUP_WINDOW_MIN:
                return False
        return True

    def _cap_ok(etype: str) -> bool:
        return sum(1 for e in ledger if e.get("type") == etype) < EVENT_DAILY_CAPS.get(etype, 3)

    def _add(
        etype: str, severity: str, hint: str | None, code: str | None, payload: dict[str, Any]
    ) -> None:
        if not _dedup_ok(etype, code):
            return
        ev = {
            "id": f"{etype}-{now_iso[:10].replace('-', '')}-{len(ledger) + len(events):03d}",
            "type": etype,
            "ts": now_iso,
            "severity": severity,
            "code": code,
            "action_hint": hint,
            "payload": payload,
            "status": "open",
        }
        # R3-03 修复 (2026-09-14, 三轮审计 S2): SPEC §6.4/§6.3「触顶后当日同型事件
        # **只落台账**不投 webhook」「本地事件台账(权威, **恒写**)」—— 原实现在
        # ``_cap_ok`` 不过时**直接 return**, 事件既不进台账也不进 payload, 使触顶
        # 时段出现**零留痕缺口**(日上限闸被当成抑制器)。改为: 触顶仍进 events 并打
        # ``suppressed`` 标记, 由调用方分流 —— **台账全写, 投递/证据面只用未标记者**。
        if not _cap_ok(etype):
            ev["suppressed"] = "daily_cap"
        events.append(ev)

    if (
        i2 is not None
        and prev_i2 is not None
        and i2 >= E1_BLOWUP_ABS
        and i2 - prev_i2 >= E1_BLOWUP_JUMP
    ):
        _add(
            "E1",
            "high",
            "OPEN_PAUSE_SUGGEST",
            None,
            {"blowup": round(i2, 4), "prev": round(prev_i2, 4)},
        )
    if dragon_blown and dragon_code and dragon_height >= E2_MIN_HEIGHT:
        sev = "high" if dragon_height >= 5 else ("medium" if dragon_height >= 3 else "low")
        _add(
            "E2",
            sev,
            "OPEN_PAUSE_SUGGEST" if sev == "high" else None,
            dragon_code,
            {"height": dragon_height},
        )
    if index_ret is not None and abs(index_ret) > E3_PULSE:
        _add("E3", "low", None, None, {"ret_1m": round(index_ret, 5)})
    if coverage < universe * E4_COVER_PCT or stale_secs > E4_STALE_S or miss_snaps >= E4_MISS_SNAPS:
        _add(
            "E4",
            "high",
            "OPS_CHECK",
            None,
            {
                "coverage": coverage,
                "universe": universe,
                "stale_secs": round(stale_secs, 1),
                "miss_snaps": miss_snaps,
            },
        )
    if ld_count >= E5_LD_ABS and prev_ld is not None and ld_count - prev_ld >= E5_LD_JUMP:
        _add("E5", "high", "RISK_NOTE", None, {"limit_down": ld_count, "prev": prev_ld})
    if prev_i1 is not None and i1 - prev_i1 >= E6_LU_JUMP:
        _add("E6", "medium", "HOT_NOTE", None, {"limit_up": i1, "prev": prev_i1})
    return events


# ───────────────────────── 快照装配（盘中主路径） ─────────────────────────


def _dragon(
    touched: set[str], cur: dict[str, tuple[float, float]], closes_by_code: dict[str, list[float]]
) -> dict[str, Any] | None:
    """龙头 v1 (SPEC §6.2): 连板高度最高者; 并列取现价更高者."""
    best: dict[str, Any] | None = None
    for code, closes in closes_by_code.items():
        if len(closes) < 2:
            continue
        pair = cur.get(code)
        if pair is None:
            continue
        p, y = pair
        if not (math.isfinite(p) and math.isfinite(y) and p > 0 and y > 0):
            continue
        t = trailing_limit_ups(closes, code)
        if limit_up(p, y, code):
            t += 1
        if t < E2_MIN_HEIGHT:
            continue
        blown = code in touched and not limit_up(p, y, code)
        if best is None or t > best["height"] or (t == best["height"] and p > best["price"]):
            best = {"code": code, "height": t, "blown": blown, "price": p}
    return best


def _prev_slot_values(
    cfg: Any, day: _dt.date, slot: str
) -> tuple[int | None, float | None, int | None, int]:
    """读前序快照: 5 分钟前的 I1/I2/跌停数; 连续缺失快照数 (E4 材料)."""
    prev_i1 = prev_i2 = prev_ld = None
    miss = 0
    idx = SLOTS.index(slot) if slot in SLOTS else -1
    if idx < E4_MISS_SNAPS:
        return prev_i1, prev_i2, prev_ld, 0  # 每日首跑冷启动, 不误触 E4
    for k in range(1, E4_MISS_SNAPS + 1):
        j = idx - k
        if j < 0:
            miss += 1
            continue
        snap = _read_snapshot(cfg, day, SLOTS[j])
        if snap is None or not snap.get("ok"):
            miss += 1
            continue
        if prev_i1 is None:
            for it in snap.get("indicators", []):
                if it.get("id") == "I1" and it.get("status") == "ok":
                    prev_i1 = int(it["value"])
                elif it.get("id") == "I2" and it.get("status") == "ok":
                    prev_i2 = float(it["value"])
            prev_ld = snap.get("limit_down")
        break
    return prev_i1, prev_i2, prev_ld, miss


def _prev_snapshot(cfg: Any, day: _dt.date, slot: str) -> dict[str, Any] | None:
    """最近一份**实际存在**的前序快照 (数据源停滞检测用).

    与 ``_prev_slot_values`` 的区别: 后者**跳过 ``ok=False`` 的快照**并按 E4 语义
    累积 miss, 而停滞检测要的恰恰是「上一份的 as_of 长什么样」—— 若沿用其
    「跳过不 ok」口径, 停更一旦开始就再也读不到前序 as_of, 判据会自我失明。

    **2026-09-21 修正**: 原实现只取紧邻那一个 ``SLOTS`` 槽位 (``SLOTS[idx-1]``),
    但快照**实际并非每 5 分钟必落**。生产实证 (09-21): 当日仅
    ``09:35 / 10:20 / 10:30 / 10:45`` 四份, ``10:25`` 槽位无文件 ⇒ 原实现取到
    ``None`` ⇒ ``data_stalled`` 恒 ``False``, 而 10:20 与 10:30 两份的 ``as_of``
    **同为 09:50** (数据停更 40 分钟) 却被漏判 —— 判据在最需要它的形态下失效。
    现改为**从当前槽位往前回溯, 取第一份实际存在**的快照, 使判据在「槽位稀疏 /
    漏跑」形态下仍然有效。

    无任何前序 / slot 非法 ⇒ ``None``; 调用方据此**保守不判停更**
    (防「缺基线」被误报成「停更」)。
    """
    idx = SLOTS.index(slot) if slot in SLOTS else -1
    if idx <= 0:
        return None
    for k in range(idx - 1, -1, -1):
        snap = _read_snapshot(cfg, day, SLOTS[k])
        if snap is not None:
            return snap
    return None


def run_intraday_snapshot(
    cfg: Any,
    *,
    now: _dt.datetime | None = None,
    xtdata: Any = None,
    day: _dt.date | None = None,
    slot: str | None = None,
) -> dict[str, Any]:
    """盘中快照: 采集 → 指标 → 评分 → 事件 → 落盘.

    返回落盘 payload; 覆盖不足 / 数据未刷新 → ok:false 诚实降级 (非故障,
    退出码仍 0; 数据面异常由 E4 事件承担, SPEC §6.2)。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.thermo_intraday_baseline import (
        _bars_of_day,
        _fetch_minute_frames,
        _load_daily_cache,
        _load_yest_amounts,
    )

    now = now or now_cn()
    today = day or now.date()
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    slot = slot or bucket_slot(now)
    t0 = now_cn().timestamp()

    try:
        codes = list(xtdata.get_stock_list_in_sector("沪深A股") or [])
    except Exception as e:
        logger.warning("股票列表获取失败: %r", e)
        codes = []
    universe = len(codes) or 1

    out: dict[str, Any] = {
        "date": today.isoformat(),
        "slot": slot,
        "schema_version": "1",
        "data_mode": "minute_batch",
        "indicators": [],
        "events": [],
        "limit_down": None,
        "score": None,
        "stage": None,
        "stage_status": "v1",
        "data_quality": {"coverage": 0, "universe": universe, "stale_secs": 0, "fetch_secs": 0},
        "ok": False,
        # schema 一致性: 正常路径在 as_of 之后写入真正的停滞判定; 本早退路径
        # (1d 覆盖不足等) 恒 False, 使消费方读 .get("data_stalled") 恒有值。
        "data_stalled": False,
        "message": "",
    }
    ind = out["indicators"]

    def _mark(cid: str, name: str, value: Any, status: str = "ok") -> None:
        ind.append({"id": cid, "name": name, "value": value, "status": status})

    try:
        closes_by_code, _daily_last_day = _load_daily_cache(cfg, xtdata, codes, today)
    except Exception as e:
        logger.exception("收盘历史加载失败, 快照降级: %r", e)
        closes_by_code, _daily_last_day = {}, None
    if len(closes_by_code) < 500:
        out["message"] = f"1d 收盘覆盖 {len(closes_by_code)} < 500, 读数不可信"
        _persist(cfg, today, slot, out)
        return out
    # 上一交易日 = trading_session.previous_trading_day 权威日历 (2026-09-08 #4856
    # P1 修复口径, authority_sources 唯一源); _load_daily_cache 的 last_day 仅作
    # daily_closes 缓存数据信号, 不作交易日历权威源。周一/节后自动跳到上一
    # 交易日, 修 I5(分时量能比)/K4(竞价量能) 恒 no_data (2026-09-07 周一生产
    # 快照实证)。接线钉子 test_intraday_yday_uses_previous_trading_day 断言本行形态。
    from my_trader_pkg.market.trading_session import previous_trading_day

    yday = previous_trading_day(today)
    try:
        t_frames = _fetch_minute_frames(xtdata, codes, *_day_start_end(today))
    except Exception as e:
        logger.exception("1m 采集异常: %r", e)
        t_frames = {}
    # 昨日量能聚合日静态 → 日缓存 (fetch 时延减半, stale_secs=E4 假告警面收窄)
    try:
        yest_amount, yest_first_amt = _load_yest_amounts(cfg, xtdata, codes, yday)
    except Exception as e:
        logger.exception("昨日量能加载异常 (I5/K4 本轮降级): %r", e)
        yest_amount, yest_first_amt = {}, {}

    # 按标的解析: 现价/昨收、首根 open、触板集合、当日累计额
    # (昨日累计额/首根额已由 _load_yest_amounts 日缓存给出)
    last_bar_ts: _dt.datetime | None = None  # R3-04: 全帧末根时间 (数据年龄锚)
    cur: dict[str, tuple[float, float]] = {}
    first_opens: dict[str, float] = {}
    touched: set[str] = set()
    today_amount: dict[str, float] = {}
    today_first_amt: dict[str, float] = {}
    index_ret: float | None = None
    coverage = 0
    for code, f in t_frames.items():
        try:
            sub = _bars_of_day(f, today)
            if sub is None or len(sub) < 1:
                continue
            # R3-04: 帧末根时间 = 数据真实年龄的锚 (在下方折算 data_age_secs)。
            _bar_ts = _parse_bar_ts(sub.index[-1])
            if _bar_ts is not None and (last_bar_ts is None or _bar_ts > last_bar_ts):
                last_bar_ts = _bar_ts
            closes = [float(x) for x in sub["close"].tolist()]
            opens = [float(x) for x in sub["open"].tolist()]
            highs = [float(x) for x in sub["high"].tolist()]
            amounts = [float(x) for x in sub["amount"].tolist()]
            if "preClose" in sub.columns and sub["preClose"].iloc[0]:
                prev = float(sub["preClose"].iloc[0])
            else:
                hist = closes_by_code.get(code) or []
                prev = hist[-1] if hist else 0.0
            if not (math.isfinite(prev) and prev > 0):
                continue
            if code not in closes_by_code or len(closes_by_code[code]) < 2:
                continue
            p = closes[-1]
            cur[code] = (p, prev)
            first_opens[code] = opens[0]
            today_amount[code] = sum(a for a in amounts if math.isfinite(a) and a > 0)
            fa = amounts[0]
            if math.isfinite(fa) and fa > 0:
                today_first_amt[code] = fa
            if any(h >= _limit_price(prev, _limit_pct(code)) for h in highs if math.isfinite(h)):
                touched.add(code)
            coverage += 1
        except (TypeError, ValueError, IndexError, KeyError) as e:
            logger.debug("1m 帧解析失败, 跳过 %s: %r", code, e)
            continue
    # 上证指数 1m (E3 研究项; 指数代码形态未实测 → 双候选诚实探测)
    try:
        for idx_code in ("1.000001", "000001.SH"):
            try:
                # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
                # 本处仅传 1 码 ⇒ 并集=自身日历（实测 True/False 等价）；显式 False 与 baseline 本地路径 (D-1) 同口径。
                idx_raw = xtdata.get_market_data_ex(
                    ["close"],
                    [idx_code],
                    period="1m",
                    start_time=_day_start_end(today)[0],
                    end_time="",
                    fill_data=False,
                )
            except Exception as e:
                logger.debug("指数 1m 候选 %s 获取失败, 试下一候选: %r", idx_code, e)
                idx_raw = None
            f = (idx_raw or {}).get(idx_code)
            if f is not None and len(f) >= 2:
                sub = _bars_of_day(f, today)
                if sub is not None and len(sub) >= 2:
                    cs = [float(x) for x in sub["close"].tolist()]
                    if cs[-2] > 0 and math.isfinite(cs[-1]) and math.isfinite(cs[-2]):
                        index_ret = cs[-1] / cs[-2] - 1.0
                        break
    except Exception as e:
        logger.debug("指数 1m 获取失败 (E3 研究项降级): %r", e)

    # 收盘历史限今日有盘的标的 (停牌/无今日帧的标的退出当日判定)
    closes_by_code = {c: v for c, v in closes_by_code.items() if c in cur}
    yest_nh = yest_new_high_set(closes_by_code)
    yest_lu = yest_limit_up_set(closes_by_code)
    yest_first_board = {c for c in yest_lu if trailing_limit_ups(closes_by_code[c], c) == 1}
    cur_prices = {c: p for c, (p, _y) in cur.items()}

    # 指标 I1-I6
    i1 = limit_up_count_frame(cur)
    _mark("I1", "实时涨停家数", i1)
    at_limit = {c for c, (p, y) in cur.items() if limit_up(p, y, c)}
    i2 = blowup_rate(touched, at_limit)
    _mark("I2", "炸板率", i2, "ok" if i2 is not None else "insufficient")
    _mark("I3", "连板高度", consecutive_height(closes_by_code, cur))
    b2 = board2_advance_rate(yest_first_board, cur)
    _mark("I3b", "二板晋级率", b2, "ok" if b2 is not None else "insufficient")
    nh, nl = new_high_low_diff(closes_by_code, cur_prices)
    _mark("I4", "实时新高新低差", nh - nl)
    vr = (
        volume_ratio(sum(today_amount.values()), sum(yest_amount.values()))
        if today_amount and yest_amount
        else None
    )
    _mark("I5", "分时量能比", vr, "ok" if vr is not None else "no_data")
    me = money_effect_realtime(yest_nh, closes_by_code, cur_prices)
    _mark("I6", "昨日新高股实时收益", me, "ok" if me is not None else "insufficient")
    # 竞价 K1-K3 (首根 open = 官方开盘价); K4 竞价量能近似版 (SPEC §4.3 M2):
    # 首根 1m amount 含集合竞价撮合+首分钟成交 (近似误差, tick 流期精确版替换)
    k1 = auction_premium(yest_lu, first_opens, closes_by_code)
    _mark("K1", "昨日涨停竞价溢价", k1, "ok" if k1 is not None else "insufficient")
    _mark("K2", "竞价涨停开家数", auction_limit_open_count(cur, first_opens))
    k3 = high_low_open_ratio(first_opens, closes_by_code)
    _mark("K3", "竞价高低开比", k3, "ok" if k3 is not None else "insufficient")
    k4 = (
        volume_ratio(sum(today_first_amt.values()), sum(yest_first_amt.values()))
        if today_first_amt and yest_first_amt
        else None
    )
    _mark("K4", "竞价量能(首根近似)", k4, "ok" if k4 is not None else "no_data")
    ld_count = limit_down_count(cur)
    out["limit_down"] = ld_count

    # 评分 (基线缺失 → score=null 诚实降级; 覆盖不足同理 —— 子集 universe 的
    # 绝对家数分量 I1/I4 对全市场基线失真, SPEC §1.2 诚实降级纪律)
    stats = _load_baseline(cfg).get("buckets", {}).get(slot, {})
    cover_frac = coverage / universe if universe else 0.0
    zs = {
        "I1": zscore(i1, stats.get("I1")),
        "I2": zscore(i2, stats.get("I2")),
        "I4": zscore(nh - nl, stats.get("I4")),
        "I5": zscore(vr, stats.get("I5")),
        "I6": zscore(me, stats.get("I6")),
    }
    score, stage = None, None
    if cover_frac >= E4_COVER_PCT:
        score, stage, _ = intraday_score(zs)
        for it in ind:
            z = zs.get(it["id"])
            if z is not None:
                it["z"] = round(z, 4)
    out["score"] = score
    out["stage"] = stage
    if score is not None:
        out["score_note"] = "v1 等权合成 (断点沿用日频标定口径; 战术层独立标定研究承接)"
    elif cover_frac < E4_COVER_PCT:
        out["score_note"] = (
            f"覆盖 {cover_frac:.0%} < {E4_COVER_PCT:.0%}, 分位不可信不评分 (诚实降级)"
        )
    else:
        out["score_note"] = "基线表缺失, 分位不可得"

    # 事件 E1-E6（读前序快照得 5 分钟前值）
    # R3-04 修复 (2026-09-14, 三轮审计 S2): 原 ``stale_secs`` 量的是**本进程取数
    # 时长** (now - t0), 不是数据年龄 —— 「数据停更」与「市场不动」因此不可区分
    # (实证: 40 份快照的指标向量逐位相同, 而 stale_secs 在 39.8–230.7 间波动)。
    # 现从 1m 帧末根时间算**真实数据年龄**并作为 E4 陈旧判据材料; 进程时长保留为
    # fetch_secs(诊断面)。帧时间不可解析时回落旧口径(保守, 不新造假告警)。
    fetch_secs = round(now_cn().timestamp() - t0, 1)
    data_age_secs: float | None = None
    if last_bar_ts is not None:
        # ``now`` 生产恒为 now_cn()(带 CN 时区); naive 只出现在调用方/测试桩 ——
        # 按 CN 时区补全, 避免 aware/naive 相减 TypeError。
        _ref = now if now.tzinfo is not None else now.replace(tzinfo=CN_TZ)
        data_age_secs = round((_ref - last_bar_ts).total_seconds(), 1)
    stale_secs = data_age_secs if data_age_secs is not None else fetch_secs
    prev_i1, prev_i2, prev_ld, miss_snaps = _prev_slot_values(cfg, today, slot)
    dragon = _dragon(touched, cur, closes_by_code)
    events = detect_events(
        now_iso=now.isoformat(timespec="seconds"),
        i1=i1,
        i2=i2,
        ld_count=ld_count,
        index_ret=index_ret,
        coverage=coverage,
        universe=universe,
        stale_secs=stale_secs,
        miss_snaps=miss_snaps,
        prev_i1=prev_i1,
        prev_i2=prev_i2,
        prev_ld=prev_ld,
        dragon_code=dragon["code"] if dragon else None,
        dragon_height=dragon["height"] if dragon else 0,
        dragon_blown=dragon["blown"] if dragon else False,
        ledger=_read_events(cfg, today),
    )
    new_events = _append_events(cfg, today, events)
    # R3-03: 触顶事件(_add 打 suppressed 标记)只落台账、不进投递面 (SPEC §6.4)。
    delivered = [e for e in new_events if not e.get("suppressed")]
    out["events"] = [e["id"] for e in delivered]
    if delivered:
        _update_evidence(cfg, today, delivered)

    out["data_quality"] = {
        "coverage": coverage,
        "universe": universe,
        "coverage_pct": round(coverage / universe, 4),
        "stale_secs": stale_secs,
        "fetch_secs": fetch_secs,
        "data_age_secs": data_age_secs,
    }
    # R3-04: 产物带 as-of —— 消费方事后可识别「这份快照的数据到几点」, 原产物
    # 只有 date/slot, 冻结值被展示成当前状态时无从察觉 (Web /api/thermo/intra 直出)。
    out["as_of"] = last_bar_ts.isoformat(timespec="seconds") if last_bar_ts is not None else None
    # 数据源停滞检测 (2026-09-19): 「快照能落盘」≠「数据在前进」。
    # 实证 (2026-09-19): 09-18 **全天** as_of 停在 09:58、09-17 停在 11:30 ——
    # 覆盖率照常达标, 故 R3-03 的「仅判 cover_frac」恒置 ok=True, 消费方
    # (Web /api/thermo/intra 直出) 把数小时前的冻结值当当前状态 —— 与本函数
    # docstring 明文「覆盖不足 / **数据未刷新** → ok:false 诚实降级」相悖,
    # 即实现从未兑现自身契约。
    # 判据取「as_of 是否前进」而非 data_age_secs 绝对值: 实测 39 份带该字段的
    # 快照中 79.5% age>60min, 且随 slot 单调增长 (10:00=379s → 15:00=18061s),
    # 09:35 那两份还是负值 (-1255/-1330, bar 时间戳晚于 now) —— 绝对值受
    # 快照节拍 / 时段 / 边界符号三重影响, 判不准; 「as_of 不再前进」才是停更本质。
    _prev_snap = _prev_snapshot(cfg, today, slot)
    data_stalled = (
        _prev_snap is not None
        and out["as_of"] is not None
        and _prev_snap.get("as_of") == out["as_of"]
    )
    out["data_stalled"] = data_stalled
    # R3-03 修复 (2026-09-14, 三轮审计 S2): ``ok`` 的语义是「数据正常」而非
    # 「本轮跑完」—— 原实现恒置 True, 使覆盖率 0% 的全面失联被心跳/watcher 当
    # 正常 (`main` 据此写 mode="snapshot"), 与本函数 docstring「覆盖不足 →
    # ok:false 诚实降级」及 SPEC §1.2 相悖。改按覆盖率判据 (与评分闸同源)。
    # 2026-09-19 补: 覆盖率只覆盖「面」,"数据未刷新" 这一半契约由 data_stalled 承担。
    out["ok"] = cover_frac >= E4_COVER_PCT and not data_stalled
    out["message"] = (
        f"温度 {score:+g} ({stage}) / 覆盖 {coverage}"
        if score is not None
        else f"温度 n/a / 覆盖 {coverage} ({cover_frac:.0%})"
    )
    _persist(cfg, today, slot, out)
    return out


# ───────────────────────── 心跳与入口 ─────────────────────────


def _write_heartbeat(
    cfg: Any, now: _dt.datetime, mode: str, *, today: _dt.date | None = None, **kw: Any
) -> None:
    """写 thermo_intra 心跳.

    D-4 (2026-09-17 巡检, 与 live_scan D-1 同型): 心跳 ``ts`` 必须取**写入
    时刻**, 不得复用进程启动时刻 ``now`` —— 本函数在整条快照链 (xtdata 取数
    → 48 桶基线比对 → 事件判定) **之后**才被调用, 复用启动时刻会让 ``ts``
    携带链路耗时。而 watchdog 判据 ``_AGE_OVERRIDES["thermo_intra"] = 0.2``
    (=12min, 注释: "每 5 分钟快照, 超 12 分钟即停滞") 只允许 12min 龄; 实测
    ``thermometer_intra/`` 172 个快照的 slot→落盘延迟 p90=30.0min、延迟
    >=12min 占 19.8% (34/172), 即约 1/5 轮次心跳一写下即"出生已超阈", 必然
    假停滞告警, 且真停滞 (进程挂死) 与慢轮**不可区分**。

    传 ``ts=None`` 让 write_heartbeat 取当前时刻 (其文档口径: "ts/date 缺省时
    取当前时刻", 同仓 ``run_batch.py`` 批级心跳亦用 ``ts=_now_ts()`` 写入
    时刻)。业务判定仍用启动时刻 ``now`` (采样窗/槽位语义不变), 启动时刻另存
    ``started_at`` 供排障区分"慢轮"与"挂死"。历史回补的 ``today`` 只用于批键，
    心跳 ``date`` 仍保留运行日，避免把历史业务日误读为当日未运行。
    """
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields, business_day

    write_heartbeat(
        "thermo_intra",
        data_dir=cfg.data_dir,
        date=now.date(),
        mode=mode,
        started_at=now.isoformat(),
        **batch_key_fields("thermo_intra", cfg.data_dir, today=business_day(today, now=now)),
        **kw,
    )


def _in_trading_window(now: _dt.datetime) -> bool:
    """采样窗: ``[09:31, 15:01)`` 且**扣除午休** ``(11:30, 13:00)`` —— SPEC §3.1.

    R3-17 修复 (2026-09-14, 三轮审计 S2): 原实现只判 09:31–15:01 这段**连续**
    区间, 午餐时段照常采样 —— 11:35/12:00/12:55 三个时刻经 ``bucket_slot`` 原样
    输出非法 slot (不在 ``SLOTS`` 48 桶内), 与 SPEC §3.1「午休 11:30–13:00
    **不采样不判定**, 11:30 末快照保留」及 ``bucket_slot`` 自述「午休归 13:05」
    两处契约都相反。后果: 每日多出 ~17 轮全市场 1m 重取(实测 51–139s/轮纯空转)
    + 无效快照堆积 + 午休轮的 E4 占用日上限额度。

    11:30 是**合法 SLOT**(见 ``SLOTS``: …11:30, 13:05…), 故只扣开区间
    ``(11:30, 13:00)``: 11:30 那轮照跑(「11:30 末快照保留」), 11:35–12:55 自退。
    """
    t = now.time()
    if not (_TRADING_START <= t < _TRADING_END):
        return False
    return not (_LUNCH_OPEN < t < _LUNCH_CLOSE)


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    from my_trader_pkg.intel.thermo_intraday_baseline import BASELINE_DAYS

    parser = argparse.ArgumentParser(description="盘中温度计（战术层, SPEC 20260907）")
    parser.add_argument("--date", default="", help="YYYYMMDD (历史补跑; 须与 --slot 同给)")
    parser.add_argument("--slot", default="", help="HHMM (历史槽位补跑, 须 ∈ SLOTS)")
    parser.add_argument(
        "--build-baseline", action="store_true", help="离线构建同时段分位基线 (SPEC M1)"
    )
    parser.add_argument("--days", type=int, default=BASELINE_DAYS, help="基线交易日窗口 (默认 250)")
    parser.add_argument(
        "--through",
        default="",
        help="基线回放末日 YYYYMMDD (默认=昨日; 1m 长期史停更日之后由覆盖闸自动跳过)",
    )
    parser.add_argument("--confirm", default="", help="证据建议人工确认: <hint_id>")
    parser.add_argument("--confirm-action", default="confirm", choices=("confirm", "dismiss"))
    parser.add_argument("--by", default="", help="确认人 (台账审计)")
    parser.add_argument("--gate-state", action="store_true", help="只输出开仓节奏闸门状态")
    args = parser.parse_args(argv)
    from my_trader_pkg.common.logging_setup import ensure_basic_logging, _INTEL_BATCH_LOG_FORMAT

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.market.trading_session import is_trading_day

    now = now_cn()
    if args.gate_state:
        print(json.dumps(open_gate_state(cfg, now=now), ensure_ascii=False, allow_nan=False))
        return 0
    if args.confirm:
        ok = confirm_hint(cfg, args.confirm, args.confirm_action, args.by or "cli", now=now)
        print(f"confirm {args.confirm} -> {'OK' if ok else 'MISS'}")
        return 0 if ok else 1
    if args.build_baseline:
        from my_trader_pkg.intel.thermo_intraday_baseline import build_bucket_stats
        from xtquant import xtdata as _xt

        through = (
            _dt.datetime.strptime(args.through, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            if args.through
            else None
        )
        stats = build_bucket_stats(cfg, days=args.days, xtdata=_xt, through=through)
        out_path = cfg.thermo_intra_dir / "baseline" / "bucket_stats_v1.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(stats, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        print(
            f"baseline built: days={stats.get('days')} buckets={len(stats.get('buckets', {}))} → {out_path}"
        )
        return 0
    if args.date:
        slot_arg = (
            args.slot
            if ":" in args.slot
            else (f"{args.slot[:2]}:{args.slot[2:]}" if len(args.slot) == 4 else args.slot)
        )
        if slot_arg not in SLOTS:
            print(f"--slot 必须为有效桶: {args.slot} (见 SLOTS)")
            return 1
        day = _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if day >= now.date():
            print("--date 只接受历史日 (当日补跑不传 --date)")
            return 1
        from xtquant import xtdata as _xt

        out = run_intraday_snapshot(cfg, now=now, xtdata=_xt, day=day, slot=slot_arg)
        _write_heartbeat(cfg, now, "backfill", today=day, slot=out.get("slot"))
        logger.info("盘中温度计回补: %s", out.get("message", ""))
        return 0
    # 非交易时段自退 (live_scan 同款): skip 心跳 + 0 退出 (哨兵视为成功)
    if not is_trading_day(now):
        _write_heartbeat(cfg, now, "skip", reason="non_trading_day")
        logger.info("非交易日, 跳过")
        return 0
    if not _in_trading_window(now):
        _write_heartbeat(cfg, now, "skip", reason="outside_window")
        logger.info("非交易时段, 跳过")
        return 0
    xt_unavailable = False
    try:
        from xtquant import xtdata as _xt
    except ModuleNotFoundError:
        # MiniQMT/xtquant is deliberately optional for offline installations.
        # Preserve a fresh heartbeat so the watchdog can distinguish a
        # degraded run from a dead scheduler, then leave successfully.
        xt_unavailable = True

    if xt_unavailable:
        _write_heartbeat(cfg, now, "degraded", reason="xtquant_unavailable")
        logger.warning("xtquant 不可用，盘中温度计降级跳过")
        return 0

    out = run_intraday_snapshot(cfg, now=now, xtdata=_xt)
    _write_heartbeat(cfg, now, "snapshot" if out.get("ok") else "degraded", slot=out.get("slot"))
    logger.info("盘中温度计: %s", out.get("message", ""))
    return 0


__all__ = [
    "ACTION_HINTS",
    "SLOTS",
    "STAGES",
    "auction_limit_open_count",
    "auction_premium",
    "blowup_rate",
    "board2_advance_rate",
    "bucket_slot",
    "confirm_hint",
    "consecutive_height",
    "detect_events",
    "high_low_open_ratio",
    "intraday_score",
    "limit_down_hit",
    "limit_up",
    "limit_up_count_frame",
    "main",
    "money_effect_realtime",
    "new_high_low_diff",
    "open_gate_state",
    "run_intraday_snapshot",
    "trailing_limit_ups",
    "volume_ratio",
    "yest_limit_up_set",
    "yest_new_high_set",
    "zscore",
]


if __name__ == "__main__":
    raise SystemExit(main())
