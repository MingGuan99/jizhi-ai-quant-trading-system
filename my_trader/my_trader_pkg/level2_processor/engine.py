"""统一市场微观结构分析引擎.

**状态：dormant（2026-09-20 R5-08 裁决②）** —— 本引擎唯一生产输入是冻结区
``HuaxinLevel2Data``（华鑫 tora 2026-08-21 起开发冻结），全仓生产实例化为零
（仅 ``probe_engine_smoke.py`` 冒烟，原名 test_engine_smoke.py 20260922 改名）。R5-08 裁决记录：同日对 xtquant 主通道做
L2 可用性只读验证（``xtdata_history.get_l2_transaction_data_via_xtdata`` /
``get_l2_order_data_via_xtdata``，600519.SH @2026-09-18），两函数均**返回 0 行**
——当前发行环境无 L2 逐笔数据源，链路接不通。裁决：本包标注 dormant 保留
（勿删，若未来 xtquant L2 数据权限开通或冻结区解冻，接 ``xtdata_history``
已封装的两函数即活）；R5-09（tick/逐笔落库）随本裁决合并判为**非目标**
（无源则落库无义），lakehouse 维持 quotes/bars_1m 粒度。

整合原有 microstructure.py 与 metrics.py 的全部能力，并新增
队列动力学 (queue_dynamics) 和价差模式识别 (spread_patterns) 模块.

输入: HuaxinLevel2Data 或原始 price/size 数组
输出: MicrostructureSnapshot (每 tick 一份)
"""

from __future__ import annotations

import logging
import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.level2_processor.queue_dynamics import QueueDynamicsAnalyzer
from my_trader_pkg.level2_processor.spread_patterns import SpreadPatternAnalyzer

logger = logging.getLogger(__name__)


def calc_price_impact(prices: list[float], sizes: list[float], notional: float) -> float:
    remaining = notional
    cost = 0.0
    total_size = 0.0
    for p, s in zip(prices, sizes, strict=False):
        if p <= 0 or s <= 0:
            continue
        vol_at_level = p * s
        if vol_at_level >= remaining:
            cost += remaining
            total_size += remaining / p
            break
        cost += vol_at_level
        total_size += s
        remaining -= vol_at_level
    if total_size == 0:
        return 0.0
    avg_price = cost / total_size
    ref = prices[0] if prices and prices[0] > 0 else avg_price
    if ref == 0:
        return 0.0
    return round((avg_price - ref) / ref * 10000, 2)


@dataclass
class MicrostructureSnapshot:
    """单个 tick 的微观结构全量分析结果."""

    timestamp_ns: int = 0
    instrument_id: str = ""

    # ── 基础价格 ──
    mid_price: float = 0.0

    # ── OFI 系列 ──
    obi_top1: float = 0.0
    obi_top5: float = 0.0
    obi_top10: float = 0.0
    obi_weighted: float = 0.0

    # ── 成交量 ──
    total_bid_vol: float = 0.0
    total_ask_vol: float = 0.0
    bid_ask_vol_ratio: float = 0.0

    # ── VWAP ──
    vwap_bid: float = 0.0
    vwap_ask: float = 0.0

    # ── 挂单墙 ──
    wall_price_bid: float | None = None
    wall_size_bid: float = 0.0
    wall_level_bid: int = 0
    wall_price_ask: float | None = None
    wall_size_ask: float = 0.0
    wall_level_ask: int = 0

    # ── 集中度 (HHI) ──
    hhi_bid: float = 0.0
    hhi_ask: float = 0.0

    # ── 深度斜率 (log-log) ──
    depth_slope_bid: float = 0.0
    depth_r2_bid: float = 0.0
    depth_slope_ask: float = 0.0
    depth_r2_ask: float = 0.0

    # ── 价差 ──
    spread_abs: float = 0.0
    spread_bps: float = 0.0

    # ── 价格冲击 ──
    impact_buy_10w: float = 0.0
    impact_sell_10w: float = 0.0

    # ── 大单 / Iceberg ──
    large_bid: bool = False
    large_ask: bool = False
    iceberg_warning: bool = False

    # ── 队列动力学 ──
    queue_arrival_bid: float = 0.0
    queue_arrival_ask: float = 0.0
    queue_cancel_bid: float = 0.0
    queue_cancel_ask: float = 0.0
    queue_imbalance_ratio: float = 0.0

    # ── 价差模式 ──
    spread_regime: str = ""
    spread_percentile: float = 0.0
    spread_jump_detected: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp_ns": self.timestamp_ns,
            "instrument_id": self.instrument_id,
            "mid_price": self.mid_price,
            "obi_top1": self.obi_top1,
            "obi_top5": self.obi_top5,
            "obi_top10": self.obi_top10,
            "obi_weighted": self.obi_weighted,
            "total_bid_vol": self.total_bid_vol,
            "total_ask_vol": self.total_ask_vol,
            "bid_ask_vol_ratio": self.bid_ask_vol_ratio,
            "vwap_bid": self.vwap_bid,
            "vwap_ask": self.vwap_ask,
            "wall_price_bid": self.wall_price_bid,
            "wall_size_bid": self.wall_size_bid,
            "wall_level_bid": self.wall_level_bid,
            "wall_price_ask": self.wall_price_ask,
            "wall_size_ask": self.wall_size_ask,
            "wall_level_ask": self.wall_level_ask,
            "hhi_bid": self.hhi_bid,
            "hhi_ask": self.hhi_ask,
            "depth_slope_bid": self.depth_slope_bid,
            "depth_r2_bid": self.depth_r2_bid,
            "depth_slope_ask": self.depth_slope_ask,
            "depth_r2_ask": self.depth_r2_ask,
            "spread_abs": self.spread_abs,
            "spread_bps": self.spread_bps,
            "impact_buy_10w": self.impact_buy_10w,
            "impact_sell_10w": self.impact_sell_10w,
            "large_bid": self.large_bid,
            "large_ask": self.large_ask,
            "iceberg_warning": self.iceberg_warning,
            "queue_arrival_bid": self.queue_arrival_bid,
            "queue_arrival_ask": self.queue_arrival_ask,
            "queue_cancel_bid": self.queue_cancel_bid,
            "queue_cancel_ask": self.queue_cancel_ask,
            "queue_imbalance_ratio": self.queue_imbalance_ratio,
            "spread_regime": self.spread_regime,
            "spread_percentile": self.spread_percentile,
            "spread_jump_detected": self.spread_jump_detected,
        }


@dataclass
class MicrostructureEngine:
    """Level2 微观结构实时分析引擎.

    维护滑动窗口历史，以增量方式更新全量微观结构指标.
    整合原有的 MicrostructureAnalyzer 和 compute_all_metrics 逻辑，
    消除重复计算，并新增队列动力学和价差模式识别.
    """

    window_size: int = 200
    large_order_z_threshold: float = 3.0
    iceberg_min_refill_ratio: float = 0.7
    impact_notional: float = 100_000.0
    spread_percentile_window: int = 600

    _history: deque[MicrostructureSnapshot] = field(default_factory=lambda: deque(maxlen=200))
    _queue_dyn: QueueDynamicsAnalyzer = field(default_factory=QueueDynamicsAnalyzer)
    _spread_pat: SpreadPatternAnalyzer = field(default_factory=SpreadPatternAnalyzer)

    def __post_init__(self: Any) -> None:
        self._history = deque(maxlen=self.window_size)
        self._queue_dyn = QueueDynamicsAnalyzer(window_size=self.window_size)
        self._spread_pat = SpreadPatternAnalyzer(percentile_window=self.spread_percentile_window)

    def analyze_from_arrays(
        self,
        instrument_id: str,
        bid_prices: list[float],
        bid_sizes: list[float],
        ask_prices: list[float],
        ask_sizes: list[float],
        ts_event: int = 0,
        bid_orders: list[int] | None = None,
        ask_orders: list[int] | None = None,
    ) -> MicrostructureSnapshot | None:
        """从原始数组分析一个 tick."""
        n = min(len(bid_prices), len(bid_sizes), len(ask_prices), len(ask_sizes))
        if n < 2:
            return None

        snap = MicrostructureSnapshot(
            timestamp_ns=ts_event or time.time_ns(),
            instrument_id=instrument_id,
        )

        bid_p = bid_prices[:n]
        bid_s = bid_sizes[:n]
        ask_p = ask_prices[:n]
        ask_s = ask_sizes[:n]

        snap.mid_price = (bid_p[0] + ask_p[0]) / 2.0 if bid_p[0] > 0 and ask_p[0] > 0 else 0.0

        self._compute_obi(snap, bid_s, ask_s, n)
        self._compute_volumes(snap, bid_s, ask_s, n)
        self._compute_vwap(snap, bid_p, bid_s, ask_p, ask_s)
        self._compute_wall(snap, bid_p, bid_s, ask_p, ask_s)
        self._compute_hhi(snap, bid_s, ask_s)
        self._compute_depth_slope(snap, bid_s, ask_s)
        self._compute_spread(snap, bid_p, ask_p)
        self._compute_price_impact(snap, ask_p, ask_s, bid_p, bid_s)
        self._compute_large_orders(snap, bid_s, bid_orders, ask_s, ask_orders)
        self._compute_iceberg(snap, bid_s, bid_orders, ask_s, ask_orders)

        self._queue_dyn.update(snap, bid_s, ask_s, bid_orders, ask_orders)
        self._spread_pat.update(snap)

        self._history.append(snap)
        return snap

    def analyze_from_level2(self, level2_data: Any) -> MicrostructureSnapshot | None:
        """从 HuaxinLevel2Data 对象分析."""
        try:
            bid_prices = (
                level2_data.get_bid_prices()
                if hasattr(level2_data, "get_bid_prices")
                else level2_data.get("bid_prices", [])
            )
            ask_prices = (
                level2_data.get_ask_prices()
                if hasattr(level2_data, "get_ask_prices")
                else level2_data.get("ask_prices", [])
            )
            bid_sizes = (
                level2_data.get_bid_sizes()
                if hasattr(level2_data, "get_bid_sizes")
                else level2_data.get("bid_sizes", [])
            )
            ask_sizes = (
                level2_data.get_ask_sizes()
                if hasattr(level2_data, "get_ask_sizes")
                else level2_data.get("ask_sizes", [])
            )
            bid_orders = (
                level2_data.get("bid_orders", None) if hasattr(level2_data, "get") else None
            ) or []
            ask_orders = (
                level2_data.get("ask_orders", None) if hasattr(level2_data, "get") else None
            ) or []
            ts_event = (
                level2_data.ts_event
                if hasattr(level2_data, "ts_event")
                else level2_data.get("ts_event", 0)
            )
            instrument_id = (
                level2_data.instrument_id
                if hasattr(level2_data, "instrument_id")
                else level2_data.get("instrument_id", "")
            )

            return self.analyze_from_arrays(
                instrument_id=str(instrument_id),
                bid_prices=list(bid_prices or []),
                bid_sizes=list(bid_sizes or []),
                ask_prices=list(ask_prices or []),
                ask_sizes=list(ask_sizes or []),
                ts_event=int(ts_event or 0),
                bid_orders=list(bid_orders or []),
                ask_orders=list(ask_orders or []),
            )
        except (TypeError, ValueError, KeyError, AttributeError) as e:
            # AttributeError：``analyze_from_level2(None)`` / 缺字段对象会触发
            # ``None.get(...)`` 抛 AttributeError，与 TypeError/KeyError 同类
            # 视为"输入异常 → 返回 None"，不污染调用方.
            logger.warning("构造 MicrostructureSnapshot 数据异常: %s", e)
            return None

    # ── 各指标计算方法 ──────────────────────────────────────────

    @staticmethod
    def _compute_obi(
        snap: MicrostructureSnapshot,
        bid_s: list[float],
        ask_s: list[float],
        n: int,
    ) -> None:
        def _obi(b_vol: float, a_vol: float) -> float:
            total = b_vol + a_vol
            return round((b_vol - a_vol) / total, 6) if total > 0 else 0.0

        if n >= 1:
            snap.obi_top1 = _obi(bid_s[0], ask_s[0])

        top_n5 = min(5, n)
        b5 = sum(s for s in bid_s[:top_n5] if s > 0)
        a5 = sum(s for s in ask_s[:top_n5] if s > 0)
        snap.obi_top5 = _obi(b5, a5)

        b10 = sum(s for s in bid_s if s > 0)
        a10 = sum(s for s in ask_s if s > 0)
        snap.obi_top10 = _obi(b10, a10)

        w_bid = sum(bid_s[i] / (i + 1) for i in range(n) if bid_s[i] > 0)
        w_ask = sum(ask_s[i] / (i + 1) for i in range(n) if ask_s[i] > 0)
        snap.obi_weighted = _obi(w_bid, w_ask)

    @staticmethod
    def _compute_volumes(
        snap: MicrostructureSnapshot,
        bid_s: list[float],
        ask_s: list[float],
        n: int,
    ) -> None:
        snap.total_bid_vol = sum(s for s in bid_s if s > 0)
        snap.total_ask_vol = sum(s for s in ask_s if s > 0)
        if snap.total_ask_vol > 0:
            snap.bid_ask_vol_ratio = round(snap.total_bid_vol / snap.total_ask_vol, 4)

    @staticmethod
    def _compute_vwap(
        snap: MicrostructureSnapshot,
        bid_p: list[float],
        bid_s: list[float],
        ask_p: list[float],
        ask_s: list[float],
    ) -> None:
        def _vwap(prices: list[float], sizes: list[float]) -> float:
            pairs = [(p, s) for p, s in zip(prices, sizes, strict=False) if p > 0 and s > 0]
            if not pairs:
                return 0.0
            total_vol = sum(s for _, s in pairs)
            if total_vol == 0:
                return 0.0
            return round(sum(p * s for p, s in pairs) / total_vol, 4)

        snap.vwap_bid = _vwap(bid_p, bid_s)
        snap.vwap_ask = _vwap(ask_p, ask_s)

    @staticmethod
    def _compute_wall(
        snap: MicrostructureSnapshot,
        bid_p: list[float],
        bid_s: list[float],
        ask_p: list[float],
        ask_s: list[float],
    ) -> None:
        def _find(prices: list[float], sizes: list[float]) -> Any:
            if not prices or not sizes:
                return None, 0.0, 0
            n_w = min(len(prices), len(sizes))
            if n_w == 0:
                return None, 0.0, 0
            max_idx = max(range(n_w), key=lambda i: sizes[i] if sizes[i] > 0 else -1.0)
            if sizes[max_idx] <= 0:
                return None, 0.0, 0
            return prices[max_idx], sizes[max_idx], max_idx + 1

        snap.wall_price_bid, snap.wall_size_bid, snap.wall_level_bid = _find(bid_p, bid_s)
        snap.wall_price_ask, snap.wall_size_ask, snap.wall_level_ask = _find(ask_p, ask_s)

    @staticmethod
    def _compute_hhi(snap: MicrostructureSnapshot, bid_s: list[float], ask_s: list[float]) -> None:
        def _hhi(sizes: list[float]) -> float:
            valid = [s for s in sizes if s > 0]
            if not valid:
                return 0.0
            total = sum(valid)
            if total == 0:
                return 0.0
            return round(sum((s / total) ** 2 for s in valid), 6)

        snap.hhi_bid = _hhi(bid_s)
        snap.hhi_ask = _hhi(ask_s)

    @staticmethod
    def _compute_depth_slope(
        snap: MicrostructureSnapshot, bid_s: list[float], ask_s: list[float]
    ) -> None:
        """log-log 深度斜率 + R²。

        M-09 优化：闭式 OLS 替代 np.polyfit（SVD）+ np.array/sum 调用，
        热路径仅做一次 list comprehension + 6 个累加器。实测降低约 15-25µs。

        slope = (n·Σxy - Σx·Σy) / (n·Σx² - (Σx)²)
        intercept = (Σy - slope·Σx) / n
        R²       = 1 - SS_res / SS_tot
        """

        def _slope(sizes: list[float]) -> tuple[float, float]:
            sum_x = sum_y = sum_xx = sum_xy = 0.0
            n = 0
            for i, s in enumerate(sizes):
                if s > 0:
                    x = math.log(i + 1)
                    y = math.log(s)
                    sum_x += x
                    sum_y += y
                    sum_xx += x * x
                    sum_xy += x * y
                    n += 1
            if n < 3:
                return 0.0, 0.0
            denom = n * sum_xx - sum_x * sum_x
            if denom == 0.0:
                return 0.0, 0.0
            slope = (n * sum_xy - sum_x * sum_y) / denom
            intercept = (sum_y - slope * sum_x) / n

            # R² —— 第二轮遍历，只算 ss_res / ss_tot
            mean_y = sum_y / n
            ss_res = 0.0
            ss_tot = 0.0
            for i, s in enumerate(sizes):
                if s > 0:
                    x = math.log(i + 1)
                    y = math.log(s)
                    pred = slope * x + intercept
                    ss_res += (y - pred) * (y - pred)
                    ss_tot += (y - mean_y) * (y - mean_y)
            r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
            return round(slope, 6), round(r2, 6)

        snap.depth_slope_bid, snap.depth_r2_bid = _slope(bid_s)
        snap.depth_slope_ask, snap.depth_r2_ask = _slope(ask_s)

    @staticmethod
    def _compute_spread(
        snap: MicrostructureSnapshot,
        bid_p: list[float],
        ask_p: list[float],
    ) -> None:
        if ask_p[0] > 0 and bid_p[0] > 0:
            snap.spread_abs = round(ask_p[0] - bid_p[0], 4)
            mid = (ask_p[0] + bid_p[0]) / 2.0
            snap.spread_bps = round(snap.spread_abs / mid * 10000, 2) if mid > 0 else 0.0

    def _compute_price_impact(
        self,
        snap: MicrostructureSnapshot,
        ask_p: list[float],
        ask_s: list[float],
        bid_p: list[float],
        bid_s: list[float],
    ) -> None:

        snap.impact_buy_10w = calc_price_impact(ask_p, ask_s, self.impact_notional)
        snap.impact_sell_10w = calc_price_impact(bid_p, bid_s, self.impact_notional)

    def _compute_large_orders(
        self,
        snap: MicrostructureSnapshot,
        bid_s: list[float],
        bid_orders: list[int] | None,
        ask_s: list[float],
        ask_orders: list[int] | None,
    ) -> None:
        if bid_orders and len(bid_orders) >= 1:
            snap.large_bid = self._detect_large_order(bid_s, bid_orders)
        if ask_orders and len(ask_orders) >= 1:
            snap.large_ask = self._detect_large_order(ask_s, ask_orders)

    def _detect_large_order(self, sizes: list[float], orders: list[int]) -> bool:
        """L-05：基于 MAD（绝对中位差）的 Z-score 检测大单。

        旧实现 ``v > mean * (1 + max(1, z_threshold))`` 是均值倍数判定，
        与字段名 ``large_order_z_threshold`` 不符 + 受异常值拉高均值后失灵。
        新实现用 median + MAD（更鲁棒），Z = |v - median| / (1.4826 * MAD)。
        ``large_order_z_threshold`` 真正起 z-score 阈值作用。
        """
        per_order: list[float] = []
        for sz, od in zip(sizes, orders, strict=False):
            sz_f = float(sz or 0)
            od_i = int(od or 1)
            if od_i > 0 and sz_f > 0:
                per_order.append(sz_f / od_i)
        n = len(per_order)
        if n == 0:
            return False
        # 中位数
        srt = sorted(per_order)
        median = srt[n // 2] if n % 2 else 0.5 * (srt[n // 2 - 1] + srt[n // 2])
        if median <= 0:
            return False
        # MAD（绝对中位差）
        abs_dev = sorted(abs(v - median) for v in per_order)
        mad = abs_dev[n // 2] if n % 2 else 0.5 * (abs_dev[n // 2 - 1] + abs_dev[n // 2])
        # MAD 退化为 0（所有值相同）→ 无离群点
        if mad <= 0:
            return False
        # Modified Z-score = 0.6745 * (v - median) / MAD ≈ |v - median| / (1.4826*MAD)
        threshold = max(1.0, float(self.large_order_z_threshold))
        for v in per_order:
            z = abs(v - median) / (1.4826 * mad)
            if z > threshold:
                return True
        return False

    def _compute_iceberg(
        self,
        snap: MicrostructureSnapshot,
        bid_s: list[float],
        bid_orders: list[int] | None,
        ask_s: list[float],
        ask_orders: list[int] | None,
    ) -> None:
        if len(self._history) < 3:
            return
        if not bid_orders or not ask_orders:
            return
        try:
            for i in range(min(3, len(bid_s))):
                bid_sz = float(bid_s[i] or 0)
                bid_od = int(bid_orders[i] if i < len(bid_orders) else 1)
                if bid_od > 0 and bid_sz / bid_od > 10000:
                    prev_snaps = list(self._history)[-3:]
                    bid_total_prev = [s.total_bid_vol for s in prev_snaps]
                    if (
                        len(bid_total_prev) >= 3
                        and bid_total_prev[-1] > bid_total_prev[0] * self.iceberg_min_refill_ratio
                    ):
                        snap.iceberg_warning = True
                        return

            for i in range(min(3, len(ask_s))):
                ask_sz = float(ask_s[i] or 0)
                ask_od = int(ask_orders[i] if i < len(ask_orders) else 1)
                if ask_od > 0 and ask_sz / ask_od > 10000:
                    prev_snaps = list(self._history)[-3:]
                    ask_total_prev = [s.total_ask_vol for s in prev_snaps]
                    if (
                        len(ask_total_prev) >= 3
                        and ask_total_prev[-1] > ask_total_prev[0] * self.iceberg_min_refill_ratio
                    ):
                        snap.iceberg_warning = True
                        return
        except (TypeError, ValueError, IndexError, ZeroDivisionError) as e:
            logger.debug("冰山检测计算异常: %s", e)
            return

    # ── 查询方法 ────────────────────────────────────────────────

    def get_latest(self) -> MicrostructureSnapshot | None:
        return self._history[-1] if self._history else None

    def get_history(self) -> list[MicrostructureSnapshot]:
        return list(self._history)

    def get_obi_series(self) -> list[float]:
        return [s.obi_top10 for s in self._history]

    def get_spread_series(self) -> list[float]:
        return [s.spread_bps for s in self._history]
