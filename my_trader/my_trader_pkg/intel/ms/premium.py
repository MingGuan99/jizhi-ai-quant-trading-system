"""涨停溢价三指标 (SPEC 20260909 §3.1/§6.4: 东财「昨日涨停池」口径).

以「昨日涨停池今日表现」机械日更, ms 情绪闸第一层输入 (§6.4「分歧修复」段内
再切冰点/启动发酵两档的机械判据). 纯函数无 IO, 输入显式 (测试友好).

口径 (§3.1):
- 接力率 relay_rate   昨日涨停今日「收涨」占比 (close_D > close_D-1), 强势参考 ≥60%.
- 晋级率 promotion_rate 昨日涨停今日「再涨停」占比, <10% 打板客收手 (退潮).
- 平均溢价 avg_premium  昨日涨停今日收益均值 (close_D/close_D-1 - 1), ≥+3% 强势 / <0 退潮.
- 中位数溢价 median_premium, 与均值背离 (差 >1 个百分点 = 被少数妖股垄断的虚火).

诚实降级: 可算样本 <5 只 → 全 None (情绪闸侧 fail-closed 按冰点档).
"""

from __future__ import annotations

import math
import statistics
from typing import Any

_MIN_SAMPLES = 5


def premium_indicators(
    *,
    prev_limit_codes: list[str],
    prev_close: dict[str, float],
    today_close: dict[str, float],
    today_limit_codes: set[str],
) -> dict[str, Any]:
    """昨日涨停池 → 今日表现三指标 (分母统一 = 昨日涨停码可算样本).

    ``prev_limit_codes`` = 昨日(D-1)涨停码集合; ``prev_close``/``today_close``
    = 各码 D-1/D 收盘; ``today_limit_codes`` = D 涨停码集合. 任一收盘缺失或
    非法 → 该码剔除 (不编造). 样本 <5 只 → 指标全 None (诚实降级).
    """
    rets: list[float] = []
    up_n = 0
    promoted = 0
    valid = 0
    for code in prev_limit_codes:
        pc = prev_close.get(code)
        tc = today_close.get(code)
        if pc is None or tc is None:
            continue
        if not (math.isfinite(pc) and math.isfinite(tc)) or pc <= 0 or tc <= 0:
            continue
        valid += 1
        ret = tc / pc - 1.0
        rets.append(ret)
        if ret > 0:
            up_n += 1
        if code in today_limit_codes:
            promoted += 1

    if valid < _MIN_SAMPLES:
        return {
            "relay_rate": None,
            "promotion_rate": None,
            "avg_premium": None,
            "median_premium": None,
            "divergence": None,
            "samples": valid,
        }
    avg = sum(rets) / valid
    median = statistics.median(rets)
    return {
        "relay_rate": up_n / valid,
        "promotion_rate": promoted / valid,
        "avg_premium": avg,
        "median_premium": median,
        "divergence": avg - median,
        "samples": valid,
    }


__all__ = ["premium_indicators"]
