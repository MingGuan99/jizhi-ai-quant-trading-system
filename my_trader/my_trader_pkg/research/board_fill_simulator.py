"""连板型回测撮合模拟器 (SPEC 20260909 §14.5 裁决「回测域实现撮合扩展」).

NT BacktestEngine 的 ``bar_execution`` (next_open) 是框架级**概率**撮合
(``FillModel.prob_fill_on_limit`` / ``prob_slippage``), 无法表达 A 股连板型
的**确定性**流动性约束 (一字板不可成交 / 跌停顺延卖)。故 §14.5 的撮合规则在
回测域独立落地: 本模块对「连板型策略信号序列 + 1d 行情」做确定性撮合回放,
输出成交记录 (fill 标记 + 成交价 + 顺延天数), 供 ms 连板型回测 (P4 仿真验证)
消费; 撮合规则复用 ``intel.board_liquidity`` 纯函数 (权威单实现, 不重造)。

撮合口径 (§14.5 裁决, v1 仅 1d):
- 决策日 T (bar close), 成交日 T+1 (open).
- 买入: T+1 一字开 (open == 涨停价, 涨停价 = T 日收盘 × (1+分档)) → 当日不可
  成交; 否则 open × (1 + 0.3% 滑点).
- 卖出: T+1 跌停开 → 顺延至首个非跌停日开盘价成交 (顺延损失由消费方计入 A 杀
  统计); 否则 open × (1 − 0.3% 滑点); 顺延窗口 ``max_defer_days`` (默认 5) 内
  全跌停 → 未成交 (A 杀极端段).
- 涨跌停分档复用 ``momentum_entry.limit_pct_for`` (ST 5% / 主板 10% / 创 20%).

验收用例 (规则级, tests/test_intel_ms_board_fill_simulator.py): 锋龙 16 连板
一字板段 / 天普 7 周腰斩跌停顺延段 / 恒尚 12 天 11 板非一字板段。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass

import pandas as pd

from my_trader_pkg.intel.momentum_entry import limit_pct_for
from my_trader_pkg.intel import board_liquidity as liquidity

_SLIPPAGE = 0.003
_MAX_DEFER_DAYS = 5


@dataclass(frozen=True)
class BoardOrder:
    """连板型策略订单 (T 日 bar close 决策, T+1 open 撮合)."""

    code: str
    decision_date: _dt.date
    side: str  # "buy" / "sell"


@dataclass(frozen=True)
class BoardFill:
    """连板型撮合成交记录 (回放成交标记)."""

    code: str
    decision_date: _dt.date
    side: str
    fillable: bool
    fill_date: _dt.date | None  # 实际成交日 (卖出跌停顺延时为顺延日)
    fill_price: float | None  # 含滑点成交价 (四舍五入到分)
    defer_days: int  # 卖出跌停顺延天数 (买入恒 0)
    reason: str  # filled / one_side_limit / limit_down_defer_exhausted / no_bar


def _date_index(df: pd.DataFrame) -> list[_dt.date]:
    """df.index → date 列表, **与 df 行逐位对齐** (兼容 DatetimeIndex / 字符串 / date 对象).

    对齐是硬契约: 调用方用 ``dates.index(decision_date)`` 得到的位置直接喂
    ``df.iloc[pos]`` 取前收/开盘 (见 simulate_board_fills)。因此不可解析/缺失的
    索引值**必须占位** (用 ``date.min`` 哨兵, 不匹配任何真实决策日), 一旦 ``continue``
    丢弃, 其后所有位置与 df 错位 → 静默取错行情行 (前收/开盘价全错且无异常)。
    """
    out: list[_dt.date] = []
    for x in list(df.index):
        parsed = pd.to_datetime(x, errors="coerce")
        out.append(_dt.date.min if pd.isna(parsed) else parsed.date())
    return out


def _close_of(df: pd.DataFrame, pos: int) -> float:
    return float(df.iloc[pos]["close"])


def _open_of(df: pd.DataFrame, pos: int) -> float:
    return float(df.iloc[pos]["open"])


def simulate_board_fills(
    orders: list[BoardOrder],
    bars_by_code: dict[str, pd.DataFrame],
    *,
    names: dict[str, str] | None = None,
    slippage: float = _SLIPPAGE,
    max_defer_days: int = _MAX_DEFER_DAYS,
) -> list[BoardFill]:
    """连板型撮合回放: 对每条订单在 T+1 开盘按 §14.5 规则撮合.

    ``bars_by_code``: {code: 1d DataFrame}, 索引 = 交易日 (升序), 列须含
    ``open``/``close`` (前收 = 前一日 close, A 股涨停价基准). ``names``:
    {code: 证券简称} 供 ST 5% 档识别 (缺失按 10cm 档). 返回与 ``orders``
    同序的成交记录列表.
    """
    names = names or {}
    fills: list[BoardFill] = []
    for order in orders:
        code = order.code
        side = str(order.side).strip().lower()
        df = bars_by_code.get(code)
        if df is None or len(df) == 0:
            fills.append(
                BoardFill(code, order.decision_date, order.side, False, None, None, 0, "no_bar")
            )
            continue
        if side not in {"buy", "sell"}:
            fills.append(
                BoardFill(
                    code,
                    order.decision_date,
                    order.side,
                    False,
                    None,
                    None,
                    0,
                    "invalid_side",
                )
            )
            continue
        dates = _date_index(df)
        try:
            i = dates.index(order.decision_date)
        except ValueError:
            fills.append(
                BoardFill(code, order.decision_date, order.side, False, None, None, 0, "no_bar")
            )
            continue
        if i + 1 >= len(dates):
            fills.append(
                BoardFill(code, order.decision_date, order.side, False, None, None, 0, "no_bar")
            )
            continue
        # 档位按**成交日** (T+1 bar) 取 —— 档位随 板块 × 风险警示 × 日期 变化
        # (主板 ST 2026-07-06 起 5%→10%), 按现档取会把历史 ST 段算错.
        pct = limit_pct_for(code, names.get(code, ""), dates[i + 1])
        prev_close = _close_of(df, i)  # T 日收盘 = T+1 前收 (涨停价基准)
        nxt_open = _open_of(df, i + 1)
        if side == "buy":
            buy_f = liquidity.buy_fill(nxt_open, prev_close, pct, slippage=slippage)
            if buy_f.fillable:
                fills.append(
                    BoardFill(
                        code,
                        order.decision_date,
                        "buy",
                        True,
                        dates[i + 1],
                        buy_f.fill_price,
                        0,
                        "filled",
                    )
                )
            else:
                fills.append(
                    BoardFill(code, order.decision_date, "buy", False, None, None, 0, buy_f.reason)
                )
        else:  # sell
            sell_f = liquidity.sell_fill(nxt_open, prev_close, pct, slippage=slippage)
            if sell_f.fillable:
                fills.append(
                    BoardFill(
                        code,
                        order.decision_date,
                        "sell",
                        True,
                        dates[i + 1],
                        sell_f.fill_price,
                        0,
                        "filled",
                    )
                )
                continue
            # 跌停顺延: 从 T+1 起逐日找首个非跌停日 (每日前收 = 前一日 close)
            window = min(i + 1 + max_defer_days, len(dates))
            days: list[tuple[_dt.date, float, float, float]] = []
            for j in range(i + 1, window):
                days.append((dates[j], _open_of(df, j), _close_of(df, j - 1), pct))
            f2, defer = liquidity.deferred_sell_fill(days, slippage=slippage)
            if f2 is not None:
                fills.append(
                    BoardFill(
                        code,
                        order.decision_date,
                        "sell",
                        True,
                        dates[i + 1 + defer],
                        f2.fill_price,
                        defer,
                        "filled",
                    )
                )
            else:
                fills.append(
                    BoardFill(
                        code,
                        order.decision_date,
                        "sell",
                        False,
                        None,
                        None,
                        defer,
                        "limit_down_defer_exhausted",
                    )
                )
    return fills


__all__ = ["BoardFill", "BoardOrder", "simulate_board_fills"]
