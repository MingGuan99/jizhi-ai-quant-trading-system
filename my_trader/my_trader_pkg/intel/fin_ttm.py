"""累计口径财务值的报告期归一 (TTM 滚动四季 / 年化) —— intel 层共享纯函数.

A 股定期报告的利润类与每股类指标是**年内累计口径** (一季报 = 3 个月、中报 =
6 个月、三季报 = 9 个月、年报 = 12 个月)。直接拿累计值算 PE / 比 ROE 门槛,
同一只股票在一季报季的 EPS 只有年报季的约 1/4, PE 被放大约 4 倍, 截面排序随
披露季节漂移 (股票池审计 20261124 LM-03)。本模块是归一口径的唯一实现:

- **年报期** (报告期 MMDD=1231): 当期值即全年值, 口径 ``annual``;
- **非年报期**: TTM = 当期累计 + 上年年报 − 上年同期累计 (滚动四季; 每股口径
  直加, 股本变动存在近似偏差, 诚实标注), 口径 ``ttm``;
- 推不动 TTM (缺上年年报或上年同期) 时按月份线性年化 ``累计 × 12 / 月数``,
  口径 ``annualized`` (季节性行业有偏差, 显式标注, 不冒充 TTM);
- 报告期缺失/非法 → 不可归一, 原值保留并标 ``unknown`` (由调用方决定是否消费)。

单点归一用 ``rows_by_period`` 选择调用方当时可见的各期版本；历史序列用
``ttm_series`` 逐披露日更新可见版本。
"""

from __future__ import annotations

import math
from typing import Any, Callable

BASIS_ANNUAL = "annual"
BASIS_TTM = "ttm"
BASIS_ANNUALIZED = "annualized"
BASIS_UNKNOWN = "unknown"
BASIS_INSUFFICIENT_PROFIT = "insufficient_profit"
BASIS_INSUFFICIENT_EQUITY = "insufficient_equity"

# 报告期末 MMDD → 累计月数 (A 股四类定期报告)
_PERIOD_MONTHS = {"0331": 3, "0630": 6, "0930": 9, "1231": 12}
_PERIOD_ENDS = tuple(_PERIOD_MONTHS)

ValueOf = Callable[[dict[str, Any]], float | None]


def finite_value(field: str) -> ValueOf:
    """取 ``row[field]`` 的有限浮点值; 缺失 / 非数 / 非有限 → None."""

    def _get(row: dict[str, Any]) -> float | None:
        v = row.get(field)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return None
        f = float(v)
        return f if math.isfinite(f) else None

    return _get


def valid_period(tt: Any) -> str:
    """报告期规范化: 合法 ``YYYYMMDD`` 且为四类定期报告期末之一 → 原串, 否则 ''."""
    s = str(tt or "").strip()
    if len(s) == 8 and s.isdigit() and s[4:] in _PERIOD_MONTHS:
        return s
    return ""


def rows_by_period(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """{报告期: 行}; 同期多行取后者 (rows 按披露日升序 ⇒ 后者 = 披露更晚的修正)."""
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        tt = valid_period(r.get("timetag"))
        if tt:
            out[tt] = r
    return out


def previous_report_period(period: str) -> str:
    """已规范化的报告期对应的上一个季度报告期."""
    quarter = _PERIOD_ENDS.index(period[4:])
    year = int(period[:4]) - (quarter == 0)
    return f"{year:04d}{_PERIOD_ENDS[quarter - 1]}"


def single_period_value(
    by_tt: dict[str, dict[str, Any]], period: str, value_of: ValueOf
) -> float | None:
    """累计值换算单季值，非首季须有同年上一季度的累计值."""
    row = by_tt.get(period)
    value = value_of(row) if row is not None else None
    if value is None or period.endswith("0331"):
        return value
    prior = by_tt.get(previous_report_period(period))
    previous = value_of(prior) if prior is not None else None
    return value - previous if previous is not None else None


def normalize_period_value(
    by_tt: dict[str, dict[str, Any]], tt: str, value_of: ValueOf
) -> tuple[float | None, str]:
    """报告期 ``tt`` 的累计值 → (全年口径值, 口径标注). 当期值缺失 → (None, 口径)."""
    period = valid_period(tt)
    row = by_tt.get(period) if period else None
    if row is None:
        return None, BASIS_UNKNOWN
    cur = value_of(row)
    if cur is None:
        return None, BASIS_UNKNOWN
    mmdd = period[4:]
    if mmdd == "1231":
        return cur, BASIS_ANNUAL
    prev_year = int(period[:4]) - 1
    prev_annual = by_tt.get(f"{prev_year}1231")
    prev_same = by_tt.get(f"{prev_year}{mmdd}")
    annual_v = value_of(prev_annual) if prev_annual is not None else None
    same_v = value_of(prev_same) if prev_same is not None else None
    if annual_v is not None and same_v is not None:
        return cur + annual_v - same_v, BASIS_TTM
    return cur * 12.0 / _PERIOD_MONTHS[mmdd], BASIS_ANNUALIZED


def ttm_roe(by_tt: dict[str, dict[str, Any]], tt: str) -> tuple[float | None, str]:
    """报告期 ``tt`` 的真 TTM ROE (%) = TTM 归母净利润 ÷ 平均股东权益 × 100。

    A 股 ``net_roe`` 是**比率**, 不能直接丢进 ``normalize_period_value`` (累计量
    归一器会把比率当累计量加减/×月数, 得到数学上无效的 TTM/年化 ROE —— 股票池
    审计 20261209 L-06)。真 TTM ROE 只能从累计口径的归母净利润与股东权益重算:

    - 净利润经 ``normalize_period_value`` 归一为全年口径 (annual/ttm/annualized,
      与 EPS 同一权威);
    - 平均净资产优先用**归母股东权益** (tot_shrhldr_eqy_excl_min_int), 缺失时回退
      股东权益合计 (total_equity, 含少数股东权益) 并标 ``_incl_minority`` —— 归母
      净利 ÷ 含少数权益的分母会系统性低估 ROE;
    - 平均 = (本期期末 + 上年同报告期期末)/2, 缺上年同期 → 用本期期末并标 ``_single_equity``;
    - 净利润或股东权益任一不可得 → (None, 诚实 basis: ``insufficient_profit`` /
      ``insufficient_equity``), 报告期缺失/非法 → ``unknown``; 禁止用占位数字
      冒充 (SPEC §7.1 PIT + §6.1 质量维)。
    """
    period = valid_period(tt)
    if not period:
        return None, BASIS_UNKNOWN
    np_value, np_basis = normalize_period_value(by_tt, period, finite_value("net_profit"))
    if np_value is None:
        return None, BASIS_INSUFFICIENT_PROFIT
    cur_row = by_tt.get(period)
    prev_row = by_tt.get(f"{int(period[:4]) - 1}{period[4:]}")
    cur_eq, prev_eq, eq_suffix = _equity_pair(cur_row, prev_row)
    if cur_eq is None or cur_eq <= 0:
        return None, BASIS_INSUFFICIENT_EQUITY
    if prev_eq is not None and prev_eq > 0:
        avg_eq = (cur_eq + prev_eq) / 2.0
    else:
        avg_eq = cur_eq
        eq_suffix += "_single_equity"
    return np_value / avg_eq * 100.0, np_basis + eq_suffix


def _equity_pair(
    cur_row: dict[str, Any] | None, prev_row: dict[str, Any] | None
) -> tuple[float | None, float | None, str]:
    """(本期净资产, 上年同期净资产, basis 后缀): 归母优先, 回退合计并标 _incl_minority。"""
    for key, suffix in (("parent_equity", ""), ("total_equity", "_incl_minority")):
        value_of = finite_value(key)
        cur = value_of(cur_row) if cur_row is not None else None
        if cur is not None and cur > 0:
            prev = value_of(prev_row) if prev_row is not None else None
            return cur, prev, suffix
    return None, None, ""


def ttm_series(rows: list[dict[str, Any]], value_of: ValueOf) -> list[tuple[str, float | None]]:
    """按披露日升序返回最新可计算报告期的严格 TTM 变动点。

    同日公告统一生效。旧报告期的修订可以影响当前 TTM 的计算，但其影响从
    修订披露日起生效。只收 ``annual`` 与 ``ttm`` 两种口径；若修订后所有
    可见报告期均不可计算，以 None 记录旧值失效。已产出过变动点的最新报告期是
    回退下限：它因修订失去严格可算后不得退回已被取代的更早报告期，记 None。
    """
    disclosures: dict[str, dict[str, dict[str, Any]]] = {}
    for row in rows:
        period = valid_period(row.get("timetag"))
        ann = str(row.get("ann_time") or "")
        if period and len(ann) == 8 and ann.isdigit():
            disclosures.setdefault(ann, {})[period] = row

    visible: dict[str, dict[str, Any]] = {}
    last_point: tuple[str, float] | None = None
    floor = ""
    out: list[tuple[str, float | None]] = []
    for ann, updates in sorted(disclosures.items()):
        visible.update(updates)
        point: tuple[str, float] | None = None
        for period in sorted(visible, reverse=True):
            if period < floor:
                break
            value, basis = normalize_period_value(visible, period, value_of)
            if value is not None and basis in (BASIS_ANNUAL, BASIS_TTM):
                point = (period, value)
                break
        if point is not None:
            floor = max(floor, point[0])
        if point != last_point:
            out.append((ann, point[1] if point is not None else None))
            last_point = point
    return out


__all__ = [
    "BASIS_ANNUAL",
    "BASIS_ANNUALIZED",
    "BASIS_INSUFFICIENT_EQUITY",
    "BASIS_INSUFFICIENT_PROFIT",
    "BASIS_TTM",
    "BASIS_UNKNOWN",
    "finite_value",
    "normalize_period_value",
    "previous_report_period",
    "rows_by_period",
    "single_period_value",
    "ttm_roe",
    "ttm_series",
    "valid_period",
]
