"""连板型回测流动性建模 (SPEC 20260909 §14.5 裁决, P4 门禁前必须落地).

「连板型验证链的地基」：没有一字板不可成交 / 跌停顺延卖的撮合建模，§10.1 的
晋级命中率、A 杀规避率、路径错配代价全部不可信（v1.2 已把连板型定调为
core 稀疏、watch 观察仓为主战场）。

v1 规则（仅 1d 数据即可实现, §14.5 裁决正文）:
- **买入侧**: 开盘价 == 涨停价（一字开）→ 当日不可成交; 开盘非涨停 →
  开盘价 + 滑点成交.
- **卖出侧**: 开盘价 == 跌停价 → 顺延至首个非跌停日开盘价成交, 顺延损失
  计入 A 杀统计; 开盘非跌停 → 开盘价 − 滑点成交.
- **连板型双边滑点 0.3% 初值** (标定域).

涨跌停价口径复用 ``momentum_entry.limit_price`` / ``limit_down_price``
(权威单源, 禁重造); 一字板/跌停判定用 0.005 元容差 (与 ``board_series``
涨停判定 ``_LIMIT_EPS`` 同口径, 吸收 float roundtrip 误差).

本模块只负责「规则判定与成交价计算」纯函数 (可测、无 IO); 撮合扩展在回测域
(pool_backtest / portfolio_simulator) 消费本模块, 持仓/资金/逐日顺延的账本
记账不在此实现。验收用例见 tests/test_intel_ms_liquidity.py.
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass

from my_trader_pkg.intel.momentum_entry import limit_down_price, limit_price

# 一字板/跌停判定容差 (元): 与 board_series._LIMIT_EPS 同口径, 吸收浮点误差
_LIMIT_EPS = 0.005
# 连板型双边滑点 0.3% (SPEC §14.5 裁决初值, 标定域)
_BOARD_SLIPPAGE = 0.003
# A 股最小价格档位 (元): 成交价四舍五入到分
_PRICE_TICK = 0.01


@dataclass(frozen=True)
class BuyFill:
    """买入撮合结果 (§14.5 买入侧)."""

    fillable: bool
    fill_price: float | None  # 含滑点成交价 (四舍五入到分)
    reason: str  # "one_side_limit" (一字板不可成交) / "filled" / "invalid_price"


@dataclass(frozen=True)
class SellFill:
    """卖出撮合结果 (§14.5 卖出侧)."""

    fillable: bool
    fill_price: float | None  # 含滑点成交价 (四舍五入到分)
    reason: str  # "limit_down_defer" (跌停顺延) / "filled" / "invalid_price"


def _valid(open_price: float, prev_close: float, limit_pct: float) -> bool:
    return (
        all(math.isfinite(x) for x in (open_price, prev_close, limit_pct))
        and prev_close > 0
        and open_price > 0
        and limit_pct > 0
    )


def one_side_limit_open(
    open_price: float,
    prev_close: float,
    limit_pct: float,
    *,
    eps: float = _LIMIT_EPS,
) -> bool:
    """开盘是否一字涨停 (open ≥ 涨停价 − eps). 价格非法 → False (不置位)."""
    if not _valid(open_price, prev_close, limit_pct):
        return False
    return open_price >= limit_price(prev_close, limit_pct) - eps


def limit_down_open(
    open_price: float,
    prev_close: float,
    limit_pct: float,
    *,
    eps: float = _LIMIT_EPS,
) -> bool:
    """开盘是否跌停 (open ≤ 跌停价 + eps). 价格非法 → False (不置位)."""
    if not _valid(open_price, prev_close, limit_pct):
        return False
    return open_price <= limit_down_price(prev_close, limit_pct) + eps


def buy_fill(
    open_price: float,
    prev_close: float,
    limit_pct: float,
    *,
    slippage: float = _BOARD_SLIPPAGE,
) -> BuyFill:
    """买入撮合 (§14.5): 一字板不可成交; 否则开盘价 + 滑点, 四舍五入到分."""
    if not _valid(open_price, prev_close, limit_pct):
        return BuyFill(False, None, "invalid_price")
    if one_side_limit_open(open_price, prev_close, limit_pct):
        return BuyFill(False, None, "one_side_limit")
    price = round(open_price * (1.0 + slippage) / _PRICE_TICK) * _PRICE_TICK
    return BuyFill(True, price, "filled")


def sell_fill(
    open_price: float,
    prev_close: float,
    limit_pct: float,
    *,
    slippage: float = _BOARD_SLIPPAGE,
) -> SellFill:
    """卖出撮合 (§14.5): 跌停顺延; 否则开盘价 − 滑点, 四舍五入到分."""
    if not _valid(open_price, prev_close, limit_pct):
        return SellFill(False, None, "invalid_price")
    if limit_down_open(open_price, prev_close, limit_pct):
        return SellFill(False, None, "limit_down_defer")
    price = round(open_price * (1.0 - slippage) / _PRICE_TICK) * _PRICE_TICK
    return SellFill(True, price, "filled")


def deferred_sell_fill(
    days: list[tuple[_dt.date, float, float, float]],
    *,
    slippage: float = _BOARD_SLIPPAGE,
) -> tuple[SellFill | None, int]:
    """跌停顺延卖 (§14.5 卖出侧): 从 ``days`` 升序首日起, 逐日找首个「开盘
    非跌停」日成交 (开盘价 − 滑点); 若 ``days`` 内全部跌停开盘 → 顺延到头
    未成交 (返回 (None, 顺延天数)).

    ``days`` 每项 = (交易日, 开盘价, 昨收, 涨跌停分档). 调用方 (回测域) 负责
    提供足够长的前向窗口 (v1 默认 5 个交易日, 超出仍跌停视为 A 杀极端段,
    顺延损失由回测域计入 A 杀统计, 不在此实现).

    返回 (fill, defer_days): fill=None 表示未成交; defer_days = 首个非跌停日
    的下标 (0 起) 或 len(days).
    """
    if not days:
        return None, 0
    for i, (_, op, pc, pct) in enumerate(days):
        if not _valid(op, pc, pct):
            continue
        if not limit_down_open(op, pc, pct):
            price = round(op * (1.0 - slippage) / _PRICE_TICK) * _PRICE_TICK
            return SellFill(True, price, "filled"), i
    return None, len(days)


__all__ = [
    "BuyFill",
    "SellFill",
    "buy_fill",
    "deferred_sell_fill",
    "limit_down_open",
    "one_side_limit_open",
    "sell_fill",
]
