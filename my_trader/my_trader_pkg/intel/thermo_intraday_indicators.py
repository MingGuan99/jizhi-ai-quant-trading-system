"""盘中温度计（战术层）指标族纯计算层 —— 限价判定 / I1-I6 / K1-K4 / 分位 z / 温度分合成.

2026-09-19 拆分 (python_large_files 棘轮清偿): ``thermo_intraday.py`` 超 1000
行, 本自洽函数簇独立成模块。**按此缝切的理由**: 本簇全部是「输入显式、无
I/O、无 cfg 依赖」的纯函数 (给定同一输入必得同一输出), 与其唯一消费阈值
(``_MIN_SAMPLE`` / ``_NH_WINDOW`` / ``Z_CAP`` / ``SCORE_BOUNDS`` / ``STAGES``)
一起构成「指标计算」这一完整关切口; 而 thermo_intraday.py 留下的是采样时钟 /
快照装配 / 事件闸 / 落盘 / 入口 (有 I/O、吃 cfg、带全局状态) —— 两侧无交叉
调用, 缝是现成的。

``thermo_intraday`` 保留全部同名公共符号 (``from ... import`` re-export),
既有 ``from my_trader_pkg.intel.thermo_intraday import limit_up`` 等调用路径,
以及 ``thermo_intraday_baseline`` 的模块级依赖 (_MIN_SAMPLE / _NH_WINDOW /
_limit_pct / _limit_price / limit_up) 全部不变, **零行为变更**。

常量随其唯一消费方同行 (§6.2/§9 阈值集中纪律), 值不变。
"""

from __future__ import annotations

import math
import statistics
from typing import Any

# 指标分母样本下限 / 新高窗口 (自 thermo_intraday 常量大区随消费方迁入, 值不变)
_NH_WINDOW = 20
_MIN_SAMPLE = 5  # 样本不足阈值 (I2 分母 / I6 / K1/K3 同款)

# 四段断点 (v1 沿用日频 891 日标定口径; 战术层独立标定研究承接):
STAGES = ("瓦解", "分歧修复", "一致", "高潮")
SCORE_BOUNDS = (-5, 0, 4)
Z_CAP = 3.0


# ───────────────────────── 纯计算层（输入显式, 测试友好） ─────────────────────────


def _limit_pct(code: str) -> float:
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    return limit_pct_for(code, "")  # 与 thermometer.limit_up_count 同口径


def limit_up(close: float | None, prev_close: float | None, code: str) -> bool:
    """收盘 ≥ 涨停价-0.005 即封板 (复用 momentum_entry 权威口径)."""
    if close is None or prev_close is None:
        return False
    if not (math.isfinite(close) and math.isfinite(prev_close)) or close <= 0 or prev_close <= 0:
        return False
    return close >= _limit_price(prev_close, _limit_pct(code)) - 0.005


def limit_down_hit(close: float | None, prev_close: float | None, code: str) -> bool:
    """收盘 ≤ 跌停价+0.005 (跌停价口径复用 momentum_entry 权威扩展)."""
    if close is None or prev_close is None:
        return False
    if not (math.isfinite(close) and math.isfinite(prev_close)) or close <= 0 or prev_close <= 0:
        return False
    return close <= _limit_down_price(prev_close, _limit_pct(code)) + 0.005


def _limit_price(prev_close: float, pct: float) -> float:
    from my_trader_pkg.intel.momentum_entry import limit_price

    return limit_price(prev_close, pct)


def _limit_down_price(prev_close: float, pct: float) -> float:
    from my_trader_pkg.intel.momentum_entry import limit_down_price

    return limit_down_price(prev_close, pct)


def limit_up_count_frame(cur: dict[str, tuple[float, float]]) -> int:
    """I1: 实时涨停家数. 输入 {code: (现价, 昨收)}."""
    return sum(1 for c, (p, y) in cur.items() if limit_up(p, y, c))


def limit_down_count(cur: dict[str, tuple[float, float]]) -> int:
    """E5 材料: 实时跌停家数."""
    return sum(1 for c, (p, y) in cur.items() if limit_down_hit(p, y, c))


def blowup_rate(touched: set[str], at_limit: set[str]) -> float | None:
    """I2: 炸板率 = 炸板 ÷ (现涨停 + 炸板); 分母 < _MIN_SAMPLE → None."""
    blown = touched - at_limit
    denom = len(blown) + len(at_limit)
    if denom < _MIN_SAMPLE:
        return None
    return len(blown) / denom


def trailing_limit_ups(closes: list[float], code: str) -> int:
    """连板层数 (截至序列末值): 逐日判封板."""
    n = 0
    for i in range(len(closes) - 1, 0, -1):
        if limit_up(closes[i], closes[i - 1], code):
            n += 1
        else:
            break
    return n


def consecutive_height(
    closes_by_code: dict[str, list[float]], cur: dict[str, tuple[float, float]]
) -> int:
    """I3: 连板高度 = max(截至昨日的连板层数 + 今日封板层)."""
    best = 0
    for code, closes in closes_by_code.items():
        if len(closes) < 2:
            continue
        t = trailing_limit_ups(closes, code)
        pair = cur.get(code)
        if pair and limit_up(pair[0], pair[1], code):
            t += 1
        if t > best:
            best = t
    return best


def board2_advance_rate(
    yest_first_board: set[str], cur: dict[str, tuple[float, float]]
) -> float | None:
    """I3b: 二板晋级率 = 昨日首板今日仍封板 ÷ 昨日首板; 分母 < 5 → None."""
    if len(yest_first_board) < _MIN_SAMPLE:
        return None
    hit = sum(1 for c in yest_first_board if c in cur and limit_up(cur[c][0], cur[c][1], c))
    return hit / len(yest_first_board)


def new_high_low_diff(
    closes_by_code: dict[str, list[float]], cur_prices: dict[str, float]
) -> tuple[int, int]:
    """I4: 实时 20 日新高数 − 新低数 (窗口截至昨日, 现价对昨窗判定)."""
    nh = nl = 0
    for code, closes in closes_by_code.items():
        if len(closes) < _NH_WINDOW + 1:
            continue
        p = cur_prices.get(code)
        if p is None or not math.isfinite(p):
            continue
        win = closes[-_NH_WINDOW:]
        if p >= max(win):
            nh += 1
        elif p <= min(win):
            nl += 1
    return nh, nl


def yest_new_high_set(closes_by_code: dict[str, list[float]]) -> set[str]:
    """昨日创 20 日新高标的 (昨收 ≥ 前 20 日窗口 max)."""
    out: set[str] = set()
    for code, closes in closes_by_code.items():
        if len(closes) < _NH_WINDOW + 1:
            continue
        y, win = closes[-1], closes[-_NH_WINDOW - 1 : -1]
        if y >= max(win):
            out.add(code)
    return out


def yest_limit_up_set(closes_by_code: dict[str, list[float]]) -> set[str]:
    """昨日涨停标的集合 (昨收 ≥ 涨停价-0.005)."""
    out: set[str] = set()
    for code, closes in closes_by_code.items():
        if len(closes) < 2:
            continue
        if limit_up(closes[-1], closes[-2], code):
            out.add(code)
    return out


def volume_ratio(today_amount: float, yest_amount: float) -> float | None:
    """I5: 分时量能比 = 今日累计额 ÷ 昨日同时刻累计额."""
    if not (math.isfinite(today_amount) and math.isfinite(yest_amount)):
        return None
    if yest_amount <= 0 or today_amount <= 0:
        return None
    return today_amount / yest_amount


def money_effect_realtime(
    yest_nh: set[str], closes_by_code: dict[str, list[float]], cur_prices: dict[str, float]
) -> float | None:
    """I6: 昨日 20 日新高股今日实时平均收益; < 5 只 → None."""
    rets: list[float] = []
    for c in yest_nh:
        y = closes_by_code[c][-1] if c in closes_by_code else 0.0
        p = cur_prices.get(c)
        if y > 0 and p is not None and p > 0 and math.isfinite(p) and math.isfinite(y):
            rets.append(p / y - 1.0)
    if len(rets) < _MIN_SAMPLE:
        return None
    return sum(rets) / len(rets)


def auction_premium(
    yest_limit_up: set[str], first_opens: dict[str, float], closes_by_code: dict[str, list[float]]
) -> float | None:
    """K1: 昨日涨停股今日竞价溢价中位数 (首根 1m open = 官方开盘价)."""
    rets = []
    for c in yest_limit_up:
        o = first_opens.get(c)
        y = closes_by_code[c][-1] if c in closes_by_code else 0.0
        if o is None or y <= 0 or not (math.isfinite(o) and math.isfinite(y)):
            continue
        rets.append(o / y - 1.0)
    if len(rets) < _MIN_SAMPLE:
        return None
    return statistics.median(rets)


def auction_limit_open_count(
    cur: dict[str, tuple[float, float]], first_opens: dict[str, float]
) -> int:
    """K2: 竞价涨停开家数 (开盘价 ≥ 涨停价)."""
    return sum(
        1
        for c, o in first_opens.items()
        if o is not None and c in cur and limit_up(o, cur[c][1], c)
    )


def high_low_open_ratio(
    first_opens: dict[str, float], closes_by_code: dict[str, list[float]]
) -> float | None:
    """K3: 竞价高开 >5% 家数 ÷ 低开 <−5% 家数; 低开为零 → None."""
    hi = lo = 0
    for c, o in first_opens.items():
        y = closes_by_code[c][-1] if c in closes_by_code else 0.0
        if o is None or y <= 0 or not (math.isfinite(o) and math.isfinite(y)):
            continue
        r = o / y - 1.0
        if r > 0.05:
            hi += 1
        elif r < -0.05:
            lo += 1
    if lo == 0:
        return None
    return hi / lo


def zscore(value: float | None, stats: dict[str, float] | None) -> float | None:
    """同时段分位 z: (v − μ)/σ, cap ±Z_CAP; 基线缺 σ/σ=0 → None."""
    if value is None or stats is None:
        return None
    mean, std = stats.get("mean"), stats.get("std")
    if mean is None or not std:
        return None
    z = (value - mean) / std
    return max(-Z_CAP, min(Z_CAP, z))


def intraday_score(
    zs: dict[str, float | None],
) -> tuple[float | None, str | None, list[dict[str, Any]]]:
    """温度分合成: 各分量 z 等权 (v1; 权重标定研究承接) → [-10,10] + 四段."""
    detail: list[dict[str, Any]] = [
        {"indicator": k, "z": v} for k, v in sorted(zs.items()) if v is not None
    ]
    vals = [float(d["z"]) for d in detail]
    if not vals:
        return None, None, detail
    mean_z = sum(vals) / len(vals)
    score = round(10.0 * mean_z / Z_CAP, 2)
    if score <= SCORE_BOUNDS[0]:
        stage = STAGES[0]
    elif score <= SCORE_BOUNDS[1]:
        stage = STAGES[1]
    elif score <= SCORE_BOUNDS[2]:
        stage = STAGES[2]
    else:
        stage = STAGES[3]
    return score, stage, detail
