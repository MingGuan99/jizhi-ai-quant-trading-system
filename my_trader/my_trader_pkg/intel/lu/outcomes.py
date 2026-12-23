"""打板泳道纸面结算（SPEC 20261218 §5.8、§7.2 ``lu_outcomes``；纯函数，无 IO，不产生任何订单）.

信号日 T 的成员在 D2（T 的次一交易日）按两种买法纸面成交，D3 起按两种卖法纸面卖出：

- E-A 竞价买：报价 = 昨收 ×（1 + 报价上限），开盘价不高于报价且开盘未封涨停，按开盘价成交；
- E-B1 低挂·昨收锚：挂单价 = round(昨收 ×（1 − k），2)；开盘价不高于挂单价按开盘价成交，
  否则盘中最低须跌穿挂单价 0.2% 才记成交；挂单价低于跌停价不挂（严格口径，同研究 entry_modes.py）；
- X1 连板续持：D3 起收涨停续持，否则当日收盘卖；收跌停（含一字跌停）卖不掉顺延次日开盘；
  D2 记持有第 1 日，第 15 日即使收涨停也收盘卖；
- X3 次日收盘卖：D3 收盘卖；D3 停牌记 ``void_suspended`` 收口；
- D2 停牌整行记 ``void_suspended`` 收口；D3 隔日收益 ``ret_close_d3`` 落定（或 D3 停牌）前
  整行保持未结清，两种买法都未成交的成员同样补齐 D3 收益（SPEC §7.2）。

E-B2、E-C 要用 09:25 后的分钟行情，本期不结算（SPEC §5.8）。低挂只用日线最低价核成交，
记 ``fill_basis = daily``（偏乐观，SPEC §7.3）。跨日收益用前收链（除权安全），扣往返成本。
持有期遇停牌：研究脚本剔除该样本；本实现照常等复牌续算并打 ``suspended_in_hold`` 标记，
统计时可按标记剔除。
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass, field
from typing import Any

#: 涨跌停价判定容差（与研究脚本 EPS = 0.0051 同量级；共享层 is_limit_up_bar 用 0.005）
_LIMIT_EPS = 0.005
_DOWN_EPS = 0.006
BUY_AUCTION = "E-A"
BUY_LOW_HANG = "E-B1"
SELL_HOLD = "X1"
SELL_NEXT_CLOSE = "X3"
STATE_OPEN = "open"
STATE_CLOSED = "closed"
STATE_NOT_FILLED = "not_filled"
#: 应有 bar 的交易日停牌：该卖法 / 该样本作废并收口（研究脚本剔除此类样本），统计按此剔除
STATE_VOID = "void_suspended"


@dataclass(frozen=True)
class DayBar:
    """结算用日线（前收链口径）；``limit_up`` / ``limit_down`` 为当日按档位复算的涨跌停价。"""

    day: _dt.date
    open: float
    high: float
    low: float
    close: float
    pre_close: float
    limit_up: float
    limit_down: float

    @property
    def valid(self) -> bool:
        vals = (self.open, self.high, self.low, self.close, self.pre_close)
        return all(math.isfinite(v) and v > 0 for v in vals)

    @property
    def closed_limit_up(self) -> bool:
        return self.close >= self.limit_up - _LIMIT_EPS

    @property
    def opened_limit_up(self) -> bool:
        return self.open >= self.limit_up - _LIMIT_EPS

    @property
    def touched_limit_up(self) -> bool:
        return self.high >= self.limit_up - _LIMIT_EPS

    @property
    def closed_limit_down(self) -> bool:
        return abs(self.close - self.limit_down) < _DOWN_EPS

    @property
    def one_word_up(self) -> bool:
        return self.closed_limit_up and self.low >= self.limit_up - _LIMIT_EPS


@dataclass(frozen=True)
class SettleParams:
    """结算参数（初值见 configs/lu_params.toml ``[paper]``）。"""

    quote_cap: float = 0.04
    low_hang_k: float = 0.03
    cost: float = 0.002
    hold_max: int = 15
    strict_fill_ratio: float = 0.998


@dataclass
class Outcome:
    """单成员结算结果；``to_row`` 转成 ``lu_outcomes`` 行。"""

    d2_date: str | None = None
    promoted: bool | None = None
    one_word_d2: bool | None = None
    open_sealed: bool | None = None
    touched_d2: bool | None = None
    open_gap: float | None = None
    ret_close_d2: float | None = None
    ret_close_d3: float | None = None
    fills: dict[str, dict[str, Any]] = field(default_factory=dict)
    exits: dict[str, dict[str, Any]] = field(default_factory=dict)
    status: str = "pending_d2"
    suspended_in_hold: bool = False
    void_reason: str | None = None


def _round2(value: float) -> float:
    return math.floor(value * 100 + 0.5 + 1e-6) / 100


def paper_fills(d2: DayBar, params: SettleParams) -> dict[str, dict[str, Any]]:
    """D2 两种买法的纸面成交：``{买法: {filled, price, quote, fill_basis}}``。"""
    quote = _round2(d2.pre_close * (1 + params.quote_cap))
    auction_ok = (not d2.opened_limit_up) and d2.open <= quote + 1e-9
    hang = _round2(d2.pre_close * (1 - params.low_hang_k))
    hang_ok = hang >= d2.limit_down - 1e-9 and (
        d2.open <= hang + 1e-9 or d2.low <= hang * params.strict_fill_ratio
    )
    return {
        BUY_AUCTION: {
            "filled": auction_ok,
            "price": d2.open if auction_ok else None,
            "quote": quote,
            "fill_basis": "daily",
        },
        BUY_LOW_HANG: {
            "filled": hang_ok,
            "price": (min(hang, d2.open) if hang_ok else None),
            "quote": hang,
            "fill_basis": "daily",
        },
    }


def _exit_hold(
    after: list[DayBar], expected_days: list[_dt.date], params: SettleParams
) -> tuple[dict[str, Any], bool]:
    """X1：返回 ({state, sell_date, sell_price, factor, hold_days}, 是否持有期遇停牌)。

    ``factor`` = 卖出价 / D2 收盘（前收链）；``after`` 是 D3 起按日的 bar（缺停牌日）。
    """
    by_day = {b.day: b for b in after}
    factor, hold, carry, suspended = 1.0, 1, False, False
    for day in expected_days:
        bar = by_day.get(day)
        if bar is None or not bar.valid:
            suspended = True
            continue
        if carry:
            factor *= bar.open / bar.pre_close
            return (
                {
                    "state": STATE_CLOSED,
                    "sell_date": day.isoformat(),
                    "sell_price": bar.open,
                    "factor": factor,
                    "hold_days": hold + 1,
                },
                suspended,
            )
        factor *= bar.close / bar.pre_close
        hold += 1
        one_word_down = (bar.high - bar.low) < 1e-6 and bar.closed_limit_down
        if one_word_down or (not bar.closed_limit_up and bar.closed_limit_down):
            carry = True
            continue
        if bar.closed_limit_up and hold < params.hold_max:
            continue
        return (
            {
                "state": STATE_CLOSED,
                "sell_date": day.isoformat(),
                "sell_price": bar.close,
                "factor": factor,
                "hold_days": hold,
            },
            suspended,
        )
    return {"state": STATE_OPEN, "factor": factor, "hold_days": hold}, suspended


def _exit_next_close(after: list[DayBar], d3: _dt.date | None) -> dict[str, Any]:
    """X3：D3 收盘卖；D3 未到保持 open。D3 无 bar 且其后已有有效 bar（复牌交易了）才记
    ``void_suspended``；其后也无 bar 时可能只是数据缺口，保持 open 待下批重算。"""
    if d3 is None:
        return {"state": STATE_OPEN}
    bar = next((b for b in after if b.day == d3 and b.valid), None)
    if bar is None:
        resumed = any(b.day > d3 and b.valid for b in after)
        return {"state": STATE_VOID if resumed else STATE_OPEN}
    return {
        "state": STATE_CLOSED,
        "sell_date": bar.day.isoformat(),
        "sell_price": bar.close,
        "factor": bar.close / bar.pre_close,
        "hold_days": 2,
    }


def settle(
    d2: DayBar | None,
    after: list[DayBar],
    trading_days_after_d2: list[_dt.date],
    params: SettleParams,
    *,
    d2_due: bool = False,
) -> Outcome:
    """单成员结算；``trading_days_after_d2`` 为 D3 起到结算日（含）的交易日历。

    D2 未到 → ``pending_d2``；D2 已到（``d2_due``）却无 bar（停牌）→ 收口为 ``void_suspended``。
    同输入同输出（重跑一致）。
    """
    out = Outcome()
    if d2 is None or not d2.valid:
        if d2_due:
            out.status = STATE_CLOSED
            out.void_reason = "d2_suspended"
        return out
    out.d2_date = d2.day.isoformat()
    out.promoted = d2.closed_limit_up
    out.one_word_d2 = d2.one_word_up
    out.open_sealed = d2.opened_limit_up
    out.touched_d2 = d2.touched_limit_up
    out.open_gap = d2.open / d2.pre_close - 1.0
    out.ret_close_d2 = d2.close / d2.pre_close - 1.0
    d3 = trading_days_after_d2[0] if trading_days_after_d2 else None
    d3_bar = next((b for b in after if d3 is not None and b.day == d3 and b.valid), None)
    out.ret_close_d3 = d3_bar.close / d3_bar.pre_close - 1.0 if d3_bar is not None else None
    out.fills = paper_fills(d2, params)
    hold_exit, suspended = _exit_hold(after, trading_days_after_d2, params)
    out.suspended_in_hold = suspended
    sells = {SELL_HOLD: hold_exit, SELL_NEXT_CLOSE: _exit_next_close(after, d3)}
    open_any = False
    for buy, fill in out.fills.items():
        for sell, ex in sells.items():
            key = f"{buy}+{sell}"
            if not fill["filled"]:
                out.exits[key] = {"state": STATE_NOT_FILLED}
                continue
            item = {k: v for k, v in ex.items() if k != "factor"}
            if ex["state"] == STATE_CLOSED:
                base = d2.close / float(fill["price"])
                item["ret"] = base * float(ex["factor"]) - 1.0 - params.cost
            elif ex["state"] == STATE_OPEN:
                open_any = True
            out.exits[key] = item
    # 两种买法都未成交时也须等 D3 收益落定（或 D3 停牌且其后已复牌）才收口
    d3_settled = d3_bar is not None or any(d3 is not None and b.day > d3 and b.valid for b in after)
    out.status = "open" if open_any or not d3_settled else STATE_CLOSED
    return out


__all__ = [
    "BUY_AUCTION",
    "BUY_LOW_HANG",
    "SELL_HOLD",
    "SELL_NEXT_CLOSE",
    "STATE_VOID",
    "DayBar",
    "Outcome",
    "SettleParams",
    "paper_fills",
    "settle",
]
