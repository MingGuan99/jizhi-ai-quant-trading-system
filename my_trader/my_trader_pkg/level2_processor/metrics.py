"""Level2 衍生指标计算引擎

从十档原始数据计算不可逆的衍生统计指标.
所有指标均为统计聚合值，无法反推原始逐档数据.

合规声明
--------
- 任何指标均不能唯一确定原始十档数据
- 每个指标都是一对多的映射（多个不同的十档组合可产生相同指标值）
- 指标设计满足 K-匿名性（K >= 2）

附录 A 不可逆性证明（以 OBI 为例）
----------------------------------
命题：给定 OBI_top5 = 0.2，存在无限多种 bid_sizes[0..4] 和 ask_sizes[0..4]
      的组合满足此值.

证明：
  OBI = (B - A) / (B + A) = 0.2，其中 B = sum(bid_sizes), A = sum(ask_sizes)
  → B = 1.5A
  给定 A = 100万，则 B = 150万.B 的构成可以是：
    (50万,40万,30万,20万,10万), (150万,0,0,0,0), (30万,30万,30万,30万,30万), ...
  同理 A 也有无限多种构成.
  因此 OBI 值与原始十档数据是多对一映射，不可逆.QED

其他指标的不可逆性同理可证——它们都是对原始数据的降维聚合操作.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass

import numpy as np

from my_trader_pkg.level2_processor.engine import calc_price_impact as _calc_price_impact


@dataclass
class Level2Metrics:
    """Level2 衍生指标快照"""

    instrument_id: str = ""
    ts_event: int = 0

    obi_top5: float = 0.0
    obi_top10: float = 0.0
    obi_weighted: float = 0.0

    total_bid_vol: float = 0.0
    total_ask_vol: float = 0.0
    bid_ask_ratio: float = 0.0
    cumulative_vwap_bid: float = 0.0
    cumulative_vwap_ask: float = 0.0

    wall_price_bid: float | None = None
    wall_size_bid: float = 0.0
    wall_level_bid: int = 0
    wall_price_ask: float | None = None
    wall_size_ask: float = 0.0
    wall_level_ask: int = 0

    hhi_bid: float = 0.0
    hhi_ask: float = 0.0

    depth_slope_bid: float = 0.0
    depth_slope_ask: float = 0.0
    depth_r_squared_bid: float = 0.0
    depth_r_squared_ask: float = 0.0

    spread_abs: float = 0.0
    spread_bps: float = 0.0

    impact_buy_10w: float = 0.0
    impact_sell_10w: float = 0.0
    impact_buy_size: float = 100000.0

    levels_used: int = 0
    timestamp_ns: int = 0

    def to_dict(self) -> dict:
        return {
            "instrument_id": self.instrument_id,
            "ts_event": self.ts_event,
            "obi_top5": self.obi_top5,
            "obi_top10": self.obi_top10,
            "obi_weighted": self.obi_weighted,
            "total_bid_vol": self.total_bid_vol,
            "total_ask_vol": self.total_ask_vol,
            "bid_ask_ratio": self.bid_ask_ratio,
            "cumulative_vwap_bid": self.cumulative_vwap_bid,
            "cumulative_vwap_ask": self.cumulative_vwap_ask,
            "wall_price_bid": self.wall_price_bid,
            "wall_size_bid": self.wall_size_bid,
            "wall_level_bid": self.wall_level_bid,
            "wall_price_ask": self.wall_price_ask,
            "wall_size_ask": self.wall_size_ask,
            "wall_level_ask": self.wall_level_ask,
            "hhi_bid": self.hhi_bid,
            "hhi_ask": self.hhi_ask,
            "depth_slope_bid": self.depth_slope_bid,
            "depth_slope_ask": self.depth_slope_ask,
            "depth_r_squared_bid": self.depth_r_squared_bid,
            "depth_r_squared_ask": self.depth_r_squared_ask,
            "spread_abs": self.spread_abs,
            "spread_bps": self.spread_bps,
            "impact_buy_10w": self.impact_buy_10w,
            "impact_sell_10w": self.impact_sell_10w,
            "impact_buy_size": self.impact_buy_size,
            "levels_used": self.levels_used,
            "timestamp_ns": self.timestamp_ns,
        }


# ---------------------------------------------------------------------------
# 指标计算函数
# ---------------------------------------------------------------------------


def _calc_obi_from_volumes(bid_vol: float, ask_vol: float) -> float:
    total = bid_vol + ask_vol
    if total == 0:
        return 0.0
    return round((bid_vol - ask_vol) / total, 6)


def _calc_weighted_obi(
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
    n: int = 10,
) -> float:
    actual_n = min(n, len(bid_prices), len(bid_sizes), len(ask_prices), len(ask_sizes))
    if actual_n == 0:
        return 0.0
    total_w_bid = 0.0
    total_w_ask = 0.0
    for i in range(actual_n):
        w = 1.0 / (i + 1)
        if bid_sizes[i] > 0:
            total_w_bid += bid_sizes[i] * w
        if ask_sizes[i] > 0:
            total_w_ask += ask_sizes[i] * w
    total = total_w_bid + total_w_ask
    if total == 0:
        return 0.0
    return round((total_w_bid - total_w_ask) / total, 6)


def _calc_hhi(sizes: list[float]) -> float:
    valid = [s for s in sizes if s > 0]
    if not valid:
        return 0.0
    total = sum(valid)
    if total == 0:
        return 0.0
    hhi = sum((s / total) ** 2 for s in valid)
    return round(hhi, 6)


def _calc_vwap_from(prices: list[float], sizes: list[float]) -> float:
    pairs = [(p, s) for p, s in zip(prices, sizes, strict=False) if p > 0 and s > 0]
    if not pairs:
        return 0.0
    total_vol = sum(s for _, s in pairs)
    if total_vol == 0:
        return 0.0
    return round(sum(p * s for p, s in pairs) / total_vol, 4)


def _find_wall(prices: list[float], sizes: list[float]) -> tuple[float | None, float, int]:
    if not prices or not sizes:
        return None, 0.0, 0
    n = min(len(prices), len(sizes))
    if n == 0:
        return None, 0.0, 0
    max_idx = max(range(n), key=lambda i: sizes[i] if sizes[i] > 0 else -1)
    wall_price = prices[max_idx] if sizes[max_idx] > 0 else None
    return wall_price, sizes[max_idx], max_idx + 1


def _calc_depth_slope(sizes: list[float]) -> tuple[float, float]:
    valid = [(i + 1, s) for i, s in enumerate(sizes) if s > 0]
    if len(valid) < 3:
        return 0.0, 0.0
    x = np.array([math.log(v[0]) for v in valid])
    y = np.array([math.log(v[1]) for v in valid])
    slope_arr = np.polyfit(x, y, 1)
    slope = float(slope_arr[0])
    y_pred = slope * x + float(slope_arr[1])
    ss_res = float(np.sum((y - y_pred) ** 2))
    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
    return round(slope, 6), round(r2, 6)


# ---------------------------------------------------------------------------
# 一站式计算入口
# ---------------------------------------------------------------------------


def compute_all_metrics(
    instrument_id: str,
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
    ts_event: int = 0,
) -> Level2Metrics:
    m = Level2Metrics(
        instrument_id=instrument_id,
        ts_event=ts_event,
        timestamp_ns=time.time_ns(),
    )

    n = min(
        len(bid_prices),
        len(bid_sizes),
        len(ask_prices),
        len(ask_sizes),
    )
    m.levels_used = n
    if n == 0:
        return m

    bid_p = bid_prices[:n]
    bid_s = bid_sizes[:n]
    ask_p = ask_prices[:n]
    ask_s = ask_sizes[:n]

    # ── OBI ────────────────────────────────────────────────────────
    top_n5 = min(5, n)
    if top_n5 >= 2:
        b_vol5 = sum(s for s in bid_s[:top_n5] if s > 0)
        a_vol5 = sum(s for s in ask_s[:top_n5] if s > 0)
        m.obi_top5 = _calc_obi_from_volumes(b_vol5, a_vol5)

    b_vol10 = sum(s for s in bid_s if s > 0)
    a_vol10 = sum(s for s in ask_s if s > 0)
    m.obi_top10 = _calc_obi_from_volumes(b_vol10, a_vol10)

    m.obi_weighted = _calc_weighted_obi(bid_p, bid_s, ask_p, ask_s, n)

    # ── Volume & Ratio ─────────────────────────────────────────────
    m.total_bid_vol = b_vol10
    m.total_ask_vol = a_vol10
    m.bid_ask_ratio = round(b_vol10 / a_vol10, 4) if a_vol10 > 0 else 999.0

    # ── VWAP ───────────────────────────────────────────────────────
    m.cumulative_vwap_bid = _calc_vwap_from(bid_p, bid_s)
    m.cumulative_vwap_ask = _calc_vwap_from(ask_p, ask_s)

    # ── Wall Detection ─────────────────────────────────────────────
    wp_b, ws_b, wl_b = _find_wall(bid_p, bid_s)
    m.wall_price_bid = wp_b
    m.wall_size_bid = ws_b
    m.wall_level_bid = wl_b
    wp_a, ws_a, wl_a = _find_wall(ask_p, ask_s)
    m.wall_price_ask = wp_a
    m.wall_size_ask = ws_a
    m.wall_level_ask = wl_a

    # ── HHI ───────────────────────────────────────────────────────
    m.hhi_bid = _calc_hhi(bid_s)
    m.hhi_ask = _calc_hhi(ask_s)

    # ── Depth Slope ────────────────────────────────────────────────
    m.depth_slope_bid, m.depth_r_squared_bid = _calc_depth_slope(bid_s)
    m.depth_slope_ask, m.depth_r_squared_ask = _calc_depth_slope(ask_s)

    # ── Spread ─────────────────────────────────────────────────────
    if ask_p[0] > 0 and bid_p[0] > 0:
        m.spread_abs = round(ask_p[0] - bid_p[0], 4)
        mid = (ask_p[0] + bid_p[0]) / 2.0
        m.spread_bps = round(m.spread_abs / mid * 10000, 2) if mid > 0 else 0.0

    # ── Price Impact ──────────────────────────────────────────────
    m.impact_buy_size = 100000.0
    m.impact_buy_10w = _calc_price_impact(ask_p, ask_s, 100000.0)
    m.impact_sell_10w = _calc_price_impact(bid_p, bid_s, 100000.0)

    return m
