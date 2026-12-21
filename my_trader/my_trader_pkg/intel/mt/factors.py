"""中线池因子提取 (SPEC 20260908 §3.3/§4.1/§6.1/§7.1 数据面).

- 动量因子 (新增, 纯行情可算): 12-1 动量 / 250 日 RPS 全市场横截面分位 /
  距 52 周高点回撤与 12 个月新高 / 米勒维尼趋势模板 8 条达标位图 / 底部
  盘整月数粗算 / 基率环境闸输入 (滚动 12 个月翻倍占比).
- 财务加速因子: 直接复用 ``lt.factors.financial_factors`` (np_yoy/np_accel
  已在其中, 披露日 PIT 口径), 本模块只补中线增量派生 (EPS 3 年连增 /
  单季扭亏 / 最近披露日).
- PEAD 零外部依赖代理 (§14-4 裁决口径): 业绩预告/快报发布日 (财务 8 表
  ann_time) 后 3 日累计超额收益 = 个股 3 日收益 − 同期市场 3 日收益
  (全市场等权或沪深300代理); 不可得 → None 诚实降级.
- 龙虎榜因子: 不换手机构专用净买入 (20 日窗口) —— 席位级数据面当前未
  落地 (fetchers_phase2.fetch_zt_lhb 只落榜单级 documents, 无席位明细),
  本因子对席位表 (lhb_seats) 探测式读取, 表缺失 → None 诚实降级; 过滤
  口径: 席位名含机构专用/深股通/沪股通标记算机构, 其余视为游资/量化.
- 行情加载复用 ``lt.factors.load_price_series`` (禁止复制粘贴重写); 批量
  按批 continue, 单票异常不炸全批 (与 lt 同纪律).
- 诚实降级: 任一因子不可得 → None (评分侧记 missing), 禁止编造.

本模块只负责「取数与粗算」; 0-1 评分函数在 ``mt.scoring`` (纯函数, 可测).
"""

from __future__ import annotations

import bisect
import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.intel.fin_ttm import (
    finite_value,
    previous_report_period,
    rows_by_period,
    single_period_value,
)
from my_trader_pkg.intel.source_registry import business_day

# 财务加载/基础因子复用长线泳道权威实现 (披露日 PIT 口径, 禁止重写)
from my_trader_pkg.intel.lt.factors import (
    financial_factors,
    load_financial_history,
    load_price_series,
    load_price_series_meta,
)

logger = logging.getLogger("intel.mt.factors")

# 因子窗口常量 (1d 交易日口径)
_MOM_12_1_SKIP = 21  # 12-1 动量剔除最近 1 个月 (21 交易日)
_MOM_12_1_LOOKBACK = 252  # 12-1 动量回看 12 个月
_RPS_LOOKBACK = 250  # RPS 250 日
_W52_BARS = 250  # 52 周窗口
_MIN_MA200 = 221  # 200 日线上行判定需回看 1 个月 (21 交易日) + 200 日窗口
_PEAD_DAYS = 3  # PEAD 公告后 3 日窗口

# 机构席位标记 (§3.3 过滤口径: 换手机构/量化席位剔除, 仅记机构专用+沪深股通)
_INST_SEAT_MARKS = ("机构专用", "深股通", "沪股通")


def momentum_12_1(closes: list[float]) -> float | None:
    """12-1 动量 (J&T 1993, SPEC §4.3): 近 12 个月收益剔除最近 1 个月.

    = closes[-22] / closes[-273] − 1 (21 交易日剔除 + 252 交易日回看).
    序列不足 (len < 274) 或含非有限值 → None (诚实降级).
    分位由全市场横截面统一处理 (见 cross_section_pctile), 本函数只给原始值.
    """
    if len(closes) < _MOM_12_1_SKIP + _MOM_12_1_LOOKBACK + 1:
        return None
    ref = closes[-(_MOM_12_1_SKIP + _MOM_12_1_LOOKBACK)]
    base = closes[-(_MOM_12_1_SKIP + 1)]
    if not (math.isfinite(ref) and math.isfinite(base)) or ref <= 0:
        return None
    return round(base / ref - 1.0, 4)


def cross_section_pctile(values: dict[str, float]) -> dict[str, float]:
    """全市场横截面分位 (0-100): 值越大分位越高 (最高者 = 100). 供 12-1 动量
    与 RPS 250 共用; 空值已由调用方剔除, 不在本函数内过滤."""
    if not values:
        return {}
    n = len(values)
    # LM-10 (股票池审计 20261124): 原逐码全表计数为 O(n²) (全市场 ~5000 码 ≈ 2500 万次
    # 比较); 改排序 + 二分 O(n log n)。「≤ v 的个数」= bisect_right; NaN 与任何值比较
    # 均为假, 不进有序表、自身计 0 个 (与原逐项比较逐值等价)。
    ordered = sorted(x for x in values.values() if not math.isnan(x))
    out: dict[str, float] = {}
    for code, v in values.items():
        below = 0 if math.isnan(v) else bisect.bisect_right(ordered, v)
        out[code] = round(below / n * 100.0, 4)
    return out


def rps_250(codes: list[str], closes_map: dict[str, list[float]]) -> dict[str, float]:
    """250 日 RPS (欧奈尔相对强度, SPEC §3.3): 全市场横截面分位 (0-100).

    = closes[-1] / closes[-251] − 1 的截面分位; 序列不足 251 根 → 该 code 缺席
    (诚实降级, 不补 0). ≥87 满档 / ≥70 起评由 scoring 侧落地.
    """
    rets: dict[str, float] = {}
    for code in codes:
        closes = closes_map.get(code) or []
        if len(closes) < _RPS_LOOKBACK + 1:
            continue
        ref = closes[-(_RPS_LOOKBACK + 1)]
        price = closes[-1]
        if not (math.isfinite(ref) and math.isfinite(price)) or ref <= 0:
            continue
        rets[code] = price / ref - 1.0
    return cross_section_pctile(rets)


def dd_52w_pct(closes: list[float]) -> float | None:
    """距 52 周高点回撤 (0-1): (52 周高点 − 现价) / 52 周高点. 序列 <250 → None."""
    if len(closes) < _W52_BARS:
        return None
    window = closes[-_W52_BARS:]
    high = max(window)
    price = closes[-1]
    if not math.isfinite(high) or high <= 0:
        return None
    return round((high - price) / high, 4)


def new_high_12m(closes: list[float]) -> bool | None:
    """近 12 个月创新高 (52 周新高效应, George & Hwang 2004, SPEC §3.3):
    现价 ≥ 前 250 交易日收盘最高. 序列 <251 → None."""
    if len(closes) < _W52_BARS + 1:
        return None
    prior_high = max(closes[-(_W52_BARS + 1) : -1])
    return closes[-1] >= prior_high


def template_8(closes: list[float]) -> str | None:
    """米勒维尼趋势模板 8 条达标位图 (SPEC §3.3/§4.1/§6.1 口径), 8 位 0/1:

    1. 价 > 150 日均线
    2. 价 > 200 日均线
    3. 150 日均线 > 200 日均线
    4. 200 日均线上行 ≥1 个月 (今值 > 21 交易日前值)
    5. 50 日均线 > 150 日均线
    6. 50 日均线 > 200 日均线
    7. 价 > 50 日均线
    8. 价距 52 周低点 ≥25% 且距 52 周高点 ≤25%
    序列 <250 → None (诚实); 全部达标 = "11111111".
    """
    if len(closes) < _W52_BARS:
        return None
    if any(not math.isfinite(c) for c in closes[-_W52_BARS:]):
        return None
    price = closes[-1]
    ma50 = sum(closes[-50:]) / 50.0
    ma150 = sum(closes[-150:]) / 150.0
    ma200 = sum(closes[-200:]) / 200.0
    ma200_prev = sum(closes[-221:-21]) / 200.0
    low52 = min(closes[-_W52_BARS:])
    high52 = max(closes[-_W52_BARS:])
    bits = (
        "1" if price > ma150 else "0",
        "1" if price > ma200 else "0",
        "1" if ma150 > ma200 else "0",
        "1" if ma200 > ma200_prev else "0",
        "1" if ma50 > ma150 else "0",
        "1" if ma50 > ma200 else "0",
        "1" if price > ma50 else "0",
        "1" if price >= low52 * 1.25 and price >= high52 * 0.75 else "0",
    )
    return "".join(bits)


def bottom_months(closes: list[float]) -> float | None:
    """起爆前底部盘整月数粗算 (SPEC §3.2: 底部时长 3-12 个月加分, 低可信度
    口径仅作加分不设门槛).

    口径: 取 52 周区间最低点, 自低点起向前数价格未突破「低点 ×1.25 横盘带」
    的连续交易日数, 折算 21 交易日/月. 序列 <250 → None.
    """
    if len(closes) < _W52_BARS:
        return None
    window = closes[-_W52_BARS:]
    low = min(window)
    if not math.isfinite(low) or low <= 0:
        return None
    low_idx = len(window) - 1 - window[::-1].index(low)
    band = low * 1.25
    bars = 0
    for c in window[low_idx + 1 :]:
        if c <= band:
            bars += 1
        else:
            break
    return round(bars / 21.0, 2)


def latest_ann_date(rows: list[dict[str, Any]]) -> str | None:
    """财务历史序列 → 最近一条披露日 (m_anntime, 业绩预告/快报/正式报发布日
    代理, SPEC §6.1 PEAD 口径). 序列为空或披露日缺失 → None."""
    if not rows:
        return None
    latest = rows[-1].get("ann_time")
    return str(latest).strip() or None


def _bar_index_for_date(
    ann_date: str,
    *,
    bar_dates: list[str] | None,
    n_bars: int,
    as_of: _dt.date | None = None,
) -> int | None:
    """披露日 → 收盘序列下标 (公告按收盘后口径, P0 = 当日收盘).

    bar_dates 齐备 (与 closes 等长的 YYYYMMDD) → 首个 bar_date ≥ ann_date 的
    下标; 缺省 → 自序列末尾 (as_of 业务日，未传则今日) 按工作日回数
    (跳过周末, 假期近似)
    (代理口径: 假期错位会在 PEAD 窗口上引入偏移, 属已知近似, §14-4 零外部
    依赖口径的既定代价). 无可用下标 → None.
    """
    if bar_dates is not None:
        for i, d in enumerate(bar_dates):
            if str(d) >= ann_date:
                return i
        return None
    try:
        ann = _dt.date(int(ann_date[:4]), int(ann_date[4:6]), int(ann_date[6:8]))
    except (ValueError, IndexError):
        return None
    today = business_day(as_of)
    elapsed = 0
    cur = today  # 局部日期游标 (避免与上方 bar_dates 循环变量 d 类型冲突)
    while cur > ann and elapsed <= n_bars:
        if cur.weekday() < 5:
            elapsed += 1
        cur -= _dt.timedelta(days=1)
    idx = n_bars - 1 - elapsed
    if idx < 0:
        return None
    return idx


def pead_proxy(
    closes: list[float],
    ann_dates: list[str] | str | None,
    *,
    market_closes: list[float] | None = None,
    bar_dates: list[str] | None = None,
    as_of: _dt.date | None = None,
) -> dict[str, Any] | None:
    """PEAD 零外部依赖代理 (§14-4 裁决口径): 公告后 3 日累计超额收益.

    abnormal3 = 个股 3 日收益 − 同期市场 3 日收益 (全市场等权或沪深300代理,
    market_closes 与 closes 同末对齐); 个股 3 日收益不可得 → 整个因子 None;
    市场缺失 → abnormal3=None (诚实), ret3 保留. 返回:
    {"ann_date", "ret3", "mkt_ret3", "abnormal3"} (小数口径).
    """
    anns = [ann_dates] if isinstance(ann_dates, str) else [a for a in (ann_dates or []) if a]
    if not anns:
        return None
    ann_date = str(sorted(anns)[-1])
    idx = _bar_index_for_date(ann_date, bar_dates=bar_dates, n_bars=len(closes), as_of=as_of)
    if idx is None or idx + _PEAD_DAYS >= len(closes):
        return None
    p0 = closes[idx]
    p3 = closes[idx + _PEAD_DAYS]
    if not (math.isfinite(p0) and math.isfinite(p3)) or p0 <= 0:
        return None
    ret3 = round(p3 / p0 - 1.0, 4)
    mkt_ret3: float | None = None
    # 等长守卫 (2026-09-12, #5058 回归修复): docstring 称 market_closes「与
    # closes 同末对齐」, 但实现是按 idx **绝对下标**取 —— 仅当两序列等长才成立。
    # #5058 前能入 closes_map 的标的几乎都是满窗 (头 NaN 整段剔), 侥幸同长;
    # 截首尾保留有效段后, 短史标的 (正是新纳入那批) 长度 < 市场序列 → idx 落到
    # 市场序列的陈旧区段 (实测 60 根 vs 300 根: 市场端取到约三年前窗口, mkt_ret3
    # 0.0118 vs 真值 0.0061) → abnormal3 失真, 污染 score_earnings 的 PEAD 项与
    # pead_confirm 信号。不等长 → 市场腿诚实 None (abnormal3=None), ret3 保留。
    if (
        market_closes is not None
        and len(market_closes) == len(closes)
        and idx + _PEAD_DAYS < len(market_closes)
    ):
        m0 = market_closes[idx]
        m3 = market_closes[idx + _PEAD_DAYS]
        if math.isfinite(m0) and math.isfinite(m3) and m0 > 0:
            mkt_ret3 = round(m3 / m0 - 1.0, 4)
    abnormal3 = round(ret3 - mkt_ret3, 4) if mkt_ret3 is not None else None
    return {"ann_date": ann_date, "ret3": ret3, "mkt_ret3": mkt_ret3, "abnormal3": abnormal3}


def eps_3y_up(rows: list[dict[str, Any]]) -> bool | None:
    """近 3 年年度 EPS 连续增长，要求最近 4 个连续报告年度有有效 EPS。

    输入已按业务日截断且按披露日升序，同期采用最后一次可见披露。
    """
    by_period = rows_by_period(rows)
    annual_periods = sorted(period for period in by_period if period.endswith("1231"))[-4:]
    if len(annual_periods) < 4 or int(annual_periods[-1][:4]) - int(annual_periods[0][:4]) != 3:
        return None
    eps_of = finite_value("eps")
    annual_eps: list[float] = []
    for period in annual_periods:
        eps = eps_of(by_period[period])
        if eps is None:
            return None
        annual_eps.append(eps)
    y0, y1, y2, y3 = annual_eps
    return y0 < y1 < y2 < y3


def single_q_turn(rows: list[dict[str, Any]]) -> bool | None:
    """§6.2 单季净利扭亏须由最近两个连续单季证实，证据不齐返回 None."""
    by_tt = rows_by_period(rows)
    latest = max(by_tt, default="")
    if not latest:
        return None
    value_of = finite_value("net_profit")
    current = single_period_value(by_tt, latest, value_of)
    previous = single_period_value(by_tt, previous_report_period(latest), value_of)
    return previous <= 0 < current if previous is not None and current is not None else None


def year_double_ratio(closes_map: dict[str, list[float]]) -> float | None:
    """滚动 12 个月翻倍股占比估计 (%, 基率环境闸输入 §3.1/§6.4).

    口径注: 以供给截面 (mt_scan 可投域) 为全市场代理, 250 日累计收益 ≥100%
    占比.

    无有效样本 → ``None`` (诚实无值): 「没有可用行情」与「有样本但零翻倍」
    必须可区分, 不得静默降 0.0 冒充真实基率
    (``upstream_parse_zero_guard``; LM-V2-P3-05, 2026-11-29)。消费侧
    ``scoring.env_coeff`` 对 None / 非有限一律按最低档处理, 未知不抬仓位。
    """
    valid = 0
    doubled = 0
    for closes in closes_map.values():
        if len(closes) < _RPS_LOOKBACK + 2:
            continue
        ref = closes[-(_RPS_LOOKBACK + 1)]
        price = closes[-1]
        if not (math.isfinite(ref) and math.isfinite(price)) or ref <= 0:
            continue
        valid += 1
        if price / ref - 1.0 >= 1.0:
            doubled += 1
    if not valid:
        return None
    return round(doubled / valid * 100.0, 4)


def lhb_seat_rows(
    st: Any, code: str, *, since_days: int = 20, as_of: _dt.date | None = None
) -> list[dict[str, Any]]:
    """席位行探测 → IntelStore.lhb_seat_rows (架构收敛 C-15, 2026-09-13).

    原白盒直连 (st 私有连接) 探测迁入 store 公开访问器 (单一权威); 本函数保留旧
    签名 (调用方/测试不迁移), 仅作兼容转发. 非 store 对象 (None/fake) → [].
    """
    if st is None:
        return []
    try:
        if as_of is None:
            return st.lhb_seat_rows(code, since_days=since_days)
        return st.lhb_seat_rows(code, since_days=since_days, as_of=as_of)
    except AttributeError:
        return []


def lhb_inst_net_buy(
    code: str, *, days: int = 20, store: Any = None, as_of: _dt.date | None = None
) -> float | None:
    """龙虎榜不换手机构专用净买入合计 (万元, SPEC §3.3/§6.1 Flow 维因子).

    过滤口径: 席位名含机构专用/深股通/沪股通标记算机构, 其余视为游资/量化
    席位不计 (开源证券金工口径, 换手量化机构剔除). 席位级数据面未落地或
    无机构行 → None (诚实降级, 不记 0).

    **单位**: lhb_seats.net_amt 落库为**元** (采集原值), 本函数 /1e4 归一为
    **万元** (2026-09-14 席位表首接真数暴露的单位错位修复; 与 ms/catalyst
    lhb_rows 榜单级 /10000 归一同款纪律 —— 落库元、消费万元)。
    """
    if store is None:
        return None
    if as_of is None:
        rows = lhb_seat_rows(store, code, since_days=days)
    else:
        rows = lhb_seat_rows(store, code, since_days=days, as_of=as_of)
    if not rows:
        return None
    total = 0.0
    has_inst = False
    for r in rows:
        seat = str(r.get("seat_name") or "")
        if any(mark in seat for mark in _INST_SEAT_MARKS):
            has_inst = True
            total += float(r.get("net_amt") or 0.0) / 1e4  # 元 → 万元 (落库元纪律)
    if not has_inst:
        return None
    return round(total, 4)


__all__ = [
    "bottom_months",
    "cross_section_pctile",
    "dd_52w_pct",
    "eps_3y_up",
    "financial_factors",
    "latest_ann_date",
    "lhb_inst_net_buy",
    "lhb_seat_rows",
    "load_financial_history",
    "load_price_series",
    "load_price_series_meta",
    "momentum_12_1",
    "new_high_12m",
    "pead_proxy",
    "rps_250",
    "single_q_turn",
    "year_double_ratio",
]
