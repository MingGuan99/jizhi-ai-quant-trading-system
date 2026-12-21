"""bc 选股层因子 (SPEC 20260912 §6.1 辨识度六因子 / §6.2 副属性六加分)。

纯函数无 IO（§6.8 实现纪律）：行情/榜单/财务/公告读数全部由 ``bc.pools``
装载后传入，故 PIT 回放与日批共用同一份算法。

缺数据纪律（§5.4 原则）：**降级置 0 并可追溯** —— 任一因子读数不可得即置 0，
同时在 detail 的 ``missing`` 里点名，绝不估算/编造补位；唯人气因子按 §6.9-27
用登记的中性值 0.5（无历史回补时的回放口径，**禁用成交额等代理反推伪造榜单**，
§3.4-B11 特殊条款）。因子覆盖率 ``coverage`` = 可算因子权重和，供批侧留痕。
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.params import BcParams

#: 副属性受控枚举（§6.2 六类，命中即加分）
BONUS_KEYS = ("new_listing", "low_price", "oversold", "new_high", "bonus_share", "equity")


def _clip01(value: float | None) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return max(0.0, min(float(value), 1.0))


def recognizability(
    p: BcParams,
    *,
    board_count: int,
    market_max_board: int,
    amount: float | None,
    universe_amounts: Sequence[float],
    close: float | None,
    universe_closes: Sequence[float],
    bars: Sequence[bcbars.Bar] = (),
    seat_hit: bool = False,
    popularity_rank: int | None = None,
    popularity_universe: int | None = None,
) -> tuple[float, dict[str, Any]]:
    """辨识度总分 + 明细（§6.1 六因子，权重取参数表；0~1）。

    因子口径：
    - 高度 ``f_height`` = 连板数 / max(市场最高连板数, 1)（§6.8 原式）；
    - 大成交量 ``f_amt`` = 成交额全市场分位 与 20 日急拉急跌频次归一 的均值；
    - 低价 ``f_price`` = 1 − 价格分位（低价得分高；<``price_full_score_yuan`` 元满分带）；
    - 反包 ``f_reversal`` = 近 ``reversal_days`` 日反包/天地板次数 / ``reversal_cap``（封顶 1）；
    - 席位 ``f_seat`` = 知名席位命中标记（**机构专用席位口径**：上一交易日龙虎榜「机构买入净额 > 0」，
      2026-09-13 激活；营业部维度未消费 —— `lhb_rows` 未透出该字段）；
    - 人气 ``f_pop`` = 榜内前 ``top_n`` 名的排位分位（1 = 榜首）；缺数据 → 中性值（§6.9-27）。
    """
    detail: dict[str, Any] = {}
    missing: list[str] = []

    # board_count / max(market_max_board,1) 恒为有限非负数 → _clip01 不会返回 None，
    # 故此处无「不可算」分支（原 `if height is None` 为不可达死枝，2026-09-13 深检清理）
    height = _clip01(board_count / max(int(market_max_board), 1)) or 0.0
    detail["height"] = round(height, 4)
    detail["board_count"] = int(board_count)
    detail["market_max_board"] = int(market_max_board)

    rank_amt = bcbars.pct_rank(amount, universe_amounts)
    spike = bcbars.spike_freq(bars, int(p.recog_spike_days))
    spike_norm = _clip01(spike / p.recog_spike_max) if p.recog_spike_max > 0 else 0.0
    if rank_amt is None:
        missing.append("amount")
        amount_score = 0.0
    else:
        amount_score = _clip01((rank_amt + float(spike_norm or 0.0)) / 2.0) or 0.0
    detail["amount"] = round(amount_score, 4)
    detail["amount_rank"] = None if rank_amt is None else round(rank_amt, 4)
    detail["spike_freq"] = spike

    price_rank = bcbars.pct_rank(close, universe_closes)
    if price_rank is None or close is None:
        missing.append("price")
        price_score = 0.0
    elif close <= p.recog_price_full_yuan:
        price_score = 1.0
    else:
        price_score = _clip01(1.0 - price_rank) or 0.0
    detail["price"] = round(price_score, 4)
    detail["price_rank"] = None if price_rank is None else round(price_rank, 4)

    reversals = bcbars.count_reversals(bars, int(p.pat_reversal_days))
    reversal_score = (
        _clip01(reversals / p.pat_reversal_cap) if p.pat_reversal_cap > 0 else 0.0
    ) or 0.0
    detail["reversal"] = round(reversal_score, 4)
    detail["reversal_count"] = reversals

    seat_score = 1.0 if seat_hit else 0.0
    detail["seat"] = seat_score
    detail["seat_source"] = "lhb" if seat_hit else "inactive"

    if popularity_rank is not None and popularity_universe and popularity_universe > 0:
        rank = max(1, min(int(popularity_rank), int(popularity_universe)))
        top_n = max(1, int(p.popularity_top_n))
        pop_score = (
            1.0
            if rank <= top_n
            else 1.0 - min(rank, popularity_universe) / (popularity_universe + 1)
        )
        detail["popularity_source"] = "hot_rank"
    else:
        # §6.9-27：无历史回补时置中性，禁代理伪造（§3.4-B11 特殊条款）
        pop_score = float(p.popularity_neutral_value)
        detail["popularity_source"] = "neutral"
    pop_score = _clip01(pop_score) or 0.0
    detail["popularity"] = round(pop_score, 4)

    factors = {
        "height": height,
        "amount": amount_score,
        "price": price_score,
        "reversal": reversal_score,
        "seat": seat_score,
        "popularity": pop_score,
    }
    weights = dict(
        zip(
            ("height", "amount", "price", "reversal", "seat", "popularity"),
            p.recog_weights,
            strict=True,
        )
    )
    score = sum(weights[k] * float(v or 0.0) for k, v in factors.items())
    # 常量降级项（seat 未命中 / popularity 缺读数或榜外）不是「可算因子」：这些路径上该分量
    # 恒取常量、不随数据变化，计入 coverage 会把「0.16 权重硬编码 0」伪装成已覆盖
    # （2026-09-13 深检）。**逐码判定**：席位/人气命中时该腿转活、退出本清单。
    constant_downgrades = [
        k
        for k in ("seat", "popularity")
        if k not in missing and detail.get(f"{k}_source") in ("inactive", "neutral")
    ]
    available_w = sum(
        w for k, w in weights.items() if k not in missing and k not in constant_downgrades
    )
    detail["missing"] = sorted(missing)
    detail["constant_downgrades"] = sorted(constant_downgrades)
    detail["coverage"] = round(available_w, 4)
    return round(score, 6), detail


def bonus_attrs(
    p: BcParams,
    *,
    bars: Sequence[bcbars.Bar],
    close: float | None,
    list_days_ago: int | None = None,
    drawdown_pct_rank: float | None = None,
    jgjj: float | None = None,
    small_cap: bool | None = None,
    sr_window: bool | None = None,
    equity_event: bool | None = None,
) -> tuple[float, dict[str, Any]]:
    """副属性加分（§6.2）：次新/低价/超跌/新高/送转/股权 每项 +1，封顶 +4；
    超跌 + 低价 同中额外 +0.5（全典 §6.4 配对规律）。

    读数不可得的项**不加分**并进 ``missing``（不估算补位）；``close``/``bars``
    缺失时低价与新高不可判，同样计入 missing。
    """
    detail: dict[str, Any] = {}
    hits: list[str] = []
    missing: list[str] = []

    if list_days_ago is None:
        missing.append("new_listing")
    elif list_days_ago < p.bonus_new_listing_days:
        hits.append("new_listing")

    if close is None or not math.isfinite(close):
        missing.append("low_price")
        low_price = False
    else:
        low_price = close < p.recog_price_full_yuan
        if low_price:
            hits.append("low_price")

    if drawdown_pct_rank is None or not math.isfinite(drawdown_pct_rank):
        missing.append("oversold")
        oversold = False
    else:
        oversold = drawdown_pct_rank * 100.0 > p.bonus_oversold_pct
        if oversold:
            hits.append("oversold")

    highs = [b.close for b in bars[-int(p.bonus_new_high_days) :] if b.valid]
    if close is None or not highs:
        missing.append("new_high")
    elif close >= max(highs):
        hits.append("new_high")

    if jgjj is None or small_cap is None or sr_window is None:
        missing.append("bonus_share")
    elif jgjj > p.bonus_jgjj_min_yuan and small_cap and sr_window:
        hits.append("bonus_share")

    if equity_event is None:
        missing.append("equity")
    elif equity_event:
        hits.append("equity")

    raw = p.bonus_each * len(hits)
    extra = p.bonus_oversold_lowprice_extra if ("oversold" in hits and low_price) else 0.0
    score = min(raw + extra, p.bonus_cap)
    detail.update(
        {
            "hits": hits,
            "extra_pair": round(extra, 4),
            "raw": round(raw, 4),
            "missing": sorted(missing),
            "count": len(hits),
        }
    )
    return round(score, 6), detail


__all__ = ["BONUS_KEYS", "bonus_attrs", "recognizability"]
