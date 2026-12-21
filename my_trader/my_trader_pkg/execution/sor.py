"""智能订单路由 (Smart Order Routing)

在多账户/多股东号场景下，根据延迟、手续费、成交概率等策略选择最优执行场所.

核心能力
--------
1. **多执行场所注册** — 每个账户/股东号是一个 venue
2. **评分路由** — 综合延迟权重、填充率、手续费打分，选最优
3. **故障转移** — 主 venue 故障时自动切到备选
4. **算法订单拆分** — 大单按比例拆分到多个 venue
5. **动态权重更新** — 随实时执行质量反馈自动调整


架构
----
::

              ┌─────────────────────┐
              │     SORRouter       │
              │  (路由决策核心)      │
              └──────┬──────────────┘
                     │
        ┌────────────┼────────────┐
        ▼            ▼             ▼
  Venue-A       Venue-B       Venue-C
  (主账户)      (备账户)       (分流账户)

每条 Venue 有独立的质量评分：
  - fill_rate: 历史填充率 (0-1)
  - avg_latency_us: 平均往返延迟
  - fee_rate: 万分比手续费率
  - max_position: 该场所剩余可用仓位

环境变量
--------
- ``MT_SOR_ENABLED`` : 启用 SOR（默认 "0"；SOR 无生产接线，须显式开启）
- ``MT_SOR_STRATEGY`` : 路由策略（"best_price" / "lowest_latency" / "balanced"）
"""

from __future__ import annotations

import logging
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)


class VenueQuality(NamedTuple):
    """Venue 执行质量指标."""

    fill_rate: float = 1.0
    avg_latency_us: float = 500.0
    fee_bps: float = 2.5
    available_slots: int = 10000
    last_heartbeat: float = 0.0
    error_count: int = 0


@dataclass
class VenueConfig:
    """单个执行场所的配置."""

    venue_id: str
    account_id: str
    enable_auto: bool = True
    max_order_qty: int = 100000
    priority: int = 1
    lot_size: int = 100  # S-P3-3: 最小交易单位，A股主板100，科创板1

    quality: VenueQuality = field(default_factory=VenueQuality)


@dataclass
class SORDecision:
    """路由决策结果."""

    venue_id: str
    account_id: str
    quantity: int
    score: float
    reason: str
    # B3 (2026-09-15): 因 max_order_qty 截断而未路由的量 —— 旧实现静默截断,
    # 调用方无从得知欠量; 现显式暴露, 由上游决定余量处置(补发/放弃)。
    unfilled: int = 0

    def is_split(self) -> bool:
        return False


@dataclass
class SORSplitDecision:
    """拆分路由决定."""

    allocations: list[SORDecision]
    # C20 (2026-09-15): 拆分后因容量/整手不足被丢弃的尾量 —— 旧实现静默 break
    # 丢弃, 决策对象无从反映欠量; 现显式暴露 (与 B3 的单决策 unfilled 同口径)。
    unfilled: int = 0


_STRATEGY_WEIGHTS = {
    "best_price": {"fill_rate": 0.3, "latency": 0.1, "fee": 0.5, "capacity": 0.1},
    "lowest_latency": {"fill_rate": 0.1, "latency": 0.6, "fee": 0.1, "capacity": 0.2},
    "balanced": {"fill_rate": 0.3, "latency": 0.3, "fee": 0.2, "capacity": 0.2},
}


class SORRouter:
    """智能订单路由器.

    管理多个执行场所的质量指标，根据当前策略选择最优执行地点.

    Usage
    -----
    >>> router = SORRouter(strategy="balanced")
    >>> router.register_venue("prime", "account_01", VenueQuality(fill_rate=0.95))
    >>> decision = router.route("600000.SH", 1000, side="BUY")
    >>> print(f"路由到 {decision.venue_id}, {decision.quantity} 股")
    """

    def __init__(
        self,
        *,
        strategy: str = "balanced",
        min_fill_rate: float = 0.3,
        max_latency_us: float = 10000.0,
        split_threshold_qty: int = 50000,
    ) -> None:
        self._lock = threading.Lock()
        self._venues: dict[str, VenueConfig] = {}
        self._venue_order_history: dict[str, deque[float]] = defaultdict(lambda: deque(maxlen=100))

        if max_latency_us <= 0:
            raise ValueError(f"max_latency_us must be > 0, got {max_latency_us}")
        self.strategy = strategy
        self._weights = _STRATEGY_WEIGHTS.get(strategy, _STRATEGY_WEIGHTS["balanced"])
        self._min_fill_rate = min_fill_rate
        self._max_latency_us = max_latency_us
        self._split_threshold_qty = split_threshold_qty

        self._disabled_venues: set[str] = set()
        self._disabled_until: dict[str, float] = {}

        logger.info(
            "SORRouter 已就绪 | strategy=%s min_fill_rate=%.2f max_latency=%.0fus split_qty=%d",
            strategy,
            min_fill_rate,
            max_latency_us,
            split_threshold_qty,
        )

    def register_venue(
        self,
        venue_id: str,
        account_id: str,
        quality: VenueQuality | None = None,
        *,
        max_order_qty: int = 100000,
        priority: int = 1,
    ) -> None:
        with self._lock:
            cfg = VenueConfig(
                venue_id=venue_id,
                account_id=account_id,
                max_order_qty=max_order_qty,
                priority=priority,
                quality=quality or VenueQuality(),
            )
            self._venues[venue_id] = cfg
        logger.info("SOR: venue 已注册 %s → %s (priority=%d)", venue_id, account_id, priority)

    def unregister_venue(self, venue_id: str) -> None:
        with self._lock:
            self._venues.pop(venue_id, None)
            self._disabled_venues.discard(venue_id)
            self._disabled_until.pop(venue_id, None)
        logger.info("SOR: venue 已注销 %s", venue_id)

    def update_quality(self, venue_id: str, **kwargs: float) -> None:
        with self._lock:
            cfg = self._venues.get(venue_id)
            if cfg is None:
                return
            q = cfg.quality
            updates: dict[str, Any] = {
                "fill_rate": kwargs.get("fill_rate", q.fill_rate),
                "avg_latency_us": kwargs.get("avg_latency_us", q.avg_latency_us),
                "fee_bps": kwargs.get("fee_bps", q.fee_bps),
                "available_slots": kwargs.get("available_slots", q.available_slots),
                "last_heartbeat": kwargs.get("last_heartbeat", q.last_heartbeat),
                "error_count": kwargs.get("error_count", q.error_count),
            }
            cfg.quality = VenueQuality(**updates)

    def report_fill(self, venue_id: str, latency_us: float) -> None:
        # _venue_order_history 是 defaultdict；锁外 [venue_id] 触发首访自动建
        # deque 时与并发线程的 [venue_id] 之间存在 races（双方可能各 new 一份
        # 然后互相覆盖，导致已 append 的样本被丢）.把 history 操作完整放入锁内.
        with self._lock:
            cfg = self._venues.get(venue_id)
            if cfg is None:
                return
            history = self._venue_order_history[venue_id]
            history.append(latency_us)
            if history:
                new_avg = sum(history) / len(history)
                new_fill = min(1.0, cfg.quality.fill_rate + 0.01)
                q = cfg.quality
                cfg.quality = VenueQuality(
                    fill_rate=new_fill,
                    avg_latency_us=new_avg,
                    fee_bps=q.fee_bps,
                    available_slots=q.available_slots,
                    last_heartbeat=clock.wall_sec(),
                    error_count=q.error_count,
                )

    def report_error(self, venue_id: str) -> None:
        should_disable = False
        with self._lock:
            cfg = self._venues.get(venue_id)
            if cfg is None:
                return
            q = cfg.quality
            new_count = q.error_count + 1
            cfg.quality = VenueQuality(
                fill_rate=q.fill_rate,
                avg_latency_us=q.avg_latency_us,
                fee_bps=q.fee_bps,
                available_slots=q.available_slots,
                last_heartbeat=q.last_heartbeat,
                error_count=new_count,
            )
            if new_count >= 5:
                should_disable = True
        if should_disable:
            self.disable_venue(venue_id, duration_s=30.0)

    def disable_venue(self, venue_id: str, duration_s: float = 30.0) -> None:
        with self._lock:
            self._disabled_venues.add(venue_id)
            self._disabled_until[venue_id] = clock.wall_sec() + duration_s
        logger.warning("SOR: venue %s 已被禁用 %.0fs (连续错误)", venue_id, duration_s)

    def enable_venue(self, venue_id: str) -> None:
        with self._lock:
            self._disabled_venues.discard(venue_id)
            self._disabled_until.pop(venue_id, None)
        logger.info("SOR: venue %s 已恢复", venue_id)

    def _is_venue_available(self, venue_id: str) -> bool:
        if venue_id in self._disabled_venues:
            until = self._disabled_until.get(venue_id, 0)
            if clock.wall_sec() < until:
                return False
            self._disabled_venues.discard(venue_id)
            self._disabled_until.pop(venue_id, None)
        cfg = self._venues.get(venue_id)
        if cfg is None:
            return False
        if not cfg.enable_auto:
            return False
        if cfg.quality.fill_rate < self._min_fill_rate:
            return False
        return not cfg.quality.avg_latency_us > self._max_latency_us

    def _score_venue(self, venue_id: str) -> float:
        """计算 venue 的综合评分（越高越好）."""
        cfg = self._venues[venue_id]
        q = cfg.quality
        w = self._weights

        fill_score = q.fill_rate

        if q.avg_latency_us > 0:
            latency_score = max(0.0, 1.0 - q.avg_latency_us / self._max_latency_us)
        else:
            latency_score = 1.0

        fee_score = max(0.0, 1.0 - q.fee_bps / 10.0) if q.fee_bps > 0 else 1.0

        capacity_score = min(1.0, q.available_slots / 10000.0) if q.available_slots > 0 else 0.0

        score = (
            w["fill_rate"] * fill_score
            + w["latency"] * latency_score
            + w["fee"] * fee_score
            + w["capacity"] * capacity_score
        )

        priority_bonus = 0.05 * (4 - cfg.priority)
        score += priority_bonus

        return score

    def route(
        self,
        instrument_id: str,
        quantity: int,
        *,
        side: str = "BUY",
        force_venue: str | None = None,
    ) -> SORDecision | SORSplitDecision:
        """路由订单到最优执行场所.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        quantity : int
            下单数量.
        side : str
            买卖方向.
        force_venue : str, optional
            强制指定 venue（绕过评分）.

        Returns
        -------
        SORDecision | SORSplitDecision
        """
        with self._lock:
            self._expire_disabled()

            if force_venue:
                cfg = self._venues.get(force_venue)
                if cfg is None:
                    raise ValueError(f"未知 venue: {force_venue}")
                return SORDecision(
                    venue_id=force_venue,
                    account_id=cfg.account_id,
                    quantity=quantity,
                    score=1.0,
                    reason=f"强制指定 {force_venue}",
                )

            available = [vid for vid in self._venues if self._is_venue_available(vid)]

            if not available:
                raise RuntimeError(
                    f"SOR: 无可用的执行场所 (instrument={instrument_id}, qty={quantity})"
                )

            scored = [(self._score_venue(vid), vid) for vid in available]
            scored.sort(key=lambda x: (-x[0], x[1]))

            if quantity > self._split_threshold_qty and len(scored) >= 2:
                return self._split_route(scored, quantity, instrument_id)

            best_score, best_venue = scored[0]
            cfg = self._venues[best_venue]
            actual_qty = min(quantity, cfg.max_order_qty)
            return SORDecision(
                venue_id=best_venue,
                account_id=cfg.account_id,
                quantity=actual_qty,
                score=best_score,
                reason=f"最优评分 {best_score:.3f}",
                # B3: max_order_qty 截断的欠量显式暴露, 不再静默吞掉
                unfilled=quantity - actual_qty,
            )

    def _split_route(
        self,
        scored: list[tuple[float, str]],
        quantity: int,
        instrument_id: str,
    ) -> SORSplitDecision:
        """大单拆分：按评分权重分配给多个 venue."""
        total_score = sum(s for s, _ in scored)
        if total_score <= 0:
            total_score = 1.0

        allocations: list[SORDecision] = []
        remaining = quantity

        # P1-1 修复 (2026-06-21): 多轮分配，确保分配总量 == 请求总量。
        # 当所有 venue 的 max_order_qty 之和 < 请求总量时，单轮分配会静默欠分配。
        while remaining > 0:
            prev_remaining = remaining
            for score, vid in scored:
                if remaining <= 0:
                    break
                cfg = self._venues[vid]

                alloc_qty = min(remaining, cfg.max_order_qty)

                # lot_size 向下对齐.
                # CAND-02 修复 (#1227 复归, 2026-06-21): 不回补截断余量.
                # lost(截断余量)自然留在 remaining 中 —— 下方仅 `remaining -= alloc_qty`
                # 减去对齐后的量, 未减对齐前的原始量, 故 lost 自动滞留供后续 venue/轮次
                # 分配; 不足一手的尾量由下方"不足一手跳过"(continue) + 本轮末死循环守卫
                # (remaining 不减则 break)安全丢弃. 原 `remaining += truncated - alloc_qty`
                # 在 continue 路径净增尾量, 多轮后导致超分配(请求 5050 → 下单 5100),
                # 是 #1287 重写 _split_route 时误引入、回退了 #1227 的 BUG-002 修复.
                if cfg.lot_size > 0:
                    alloc_qty = (alloc_qty // cfg.lot_size) * cfg.lot_size

                # 不足一手时跳过
                if cfg.lot_size > 0 and alloc_qty < cfg.lot_size:
                    continue

                alloc_qty = min(alloc_qty, remaining)
                if alloc_qty <= 0:
                    continue

                remaining -= alloc_qty
                allocations.append(
                    SORDecision(
                        venue_id=vid,
                        account_id=cfg.account_id,
                        quantity=alloc_qty,
                        score=score,
                        reason=f"大单拆分 {alloc_qty}/{quantity}",
                    )
                )

            # 如果本轮没有减少 remaining，退出（避免死循环）
            if remaining >= prev_remaining:
                break

        logger.info(
            "SOR: 大单拆分 %s %d 股 → %d venues: %s (unfilled=%d)",
            instrument_id,
            quantity,
            len(allocations),
            ", ".join(f"{a.venue_id}({a.quantity})" for a in allocations),
            remaining,
        )

        # C20: 整手/容量不足被丢弃的尾量以 unfilled 显式返回, 不再静默丢弃
        return SORSplitDecision(allocations=allocations, unfilled=remaining)

    def _expire_disabled(self) -> None:
        now = clock.wall_sec()
        expired = [vid for vid, until in self._disabled_until.items() if now >= until]
        for vid in expired:
            self._disabled_venues.discard(vid)
            self._disabled_until.pop(vid, None)
            q = self._venues.get(vid)
            if q:
                q.quality = VenueQuality(
                    fill_rate=q.quality.fill_rate,
                    avg_latency_us=q.quality.avg_latency_us,
                    fee_bps=q.quality.fee_bps,
                    available_slots=q.quality.available_slots,
                    last_heartbeat=clock.wall_sec(),
                    error_count=0,
                )
            logger.info("SOR: venue %s 冷却时间已过，恢复可用", vid)

    def get_stats(self) -> dict[str, Any]:
        """获取 SOR 状态快照（供 Prometheus / Web Dashboard 读取）."""
        with self._lock:
            venues_stats: dict[str, dict[str, Any]] = {}
            for vid, cfg in self._venues.items():
                q = cfg.quality
                score = self._score_venue(vid)
                venues_stats[vid] = {
                    "account_id": cfg.account_id,
                    "available": self._is_venue_available(vid),
                    "score": round(score, 4),
                    "fill_rate": round(q.fill_rate, 4),
                    "avg_latency_us": round(q.avg_latency_us, 1),
                    "fee_bps": q.fee_bps,
                    "available_slots": q.available_slots,
                    "error_count": q.error_count,
                    "priority": cfg.priority,
                }
            return {
                "strategy": self.strategy,
                # C21 (2026-09-15): 修正拼写 veneus → venues (全仓消费方仅测试文件, 两侧同改)
                "venues": venues_stats,
                "disabled": sorted(self._disabled_venues),
            }


_GLOBAL_SOR: SORRouter | None = None
_SOR_LOCK = threading.Lock()


def get_sor_router() -> SORRouter:
    global _GLOBAL_SOR
    if _GLOBAL_SOR is None:
        with _SOR_LOCK:
            if _GLOBAL_SOR is None:
                from my_trader_pkg.configs import get_config  # C-19 修复：使用 configs 权威源

                strategy = get_config().get_str("sor.strategy", "balanced")
                _GLOBAL_SOR = SORRouter(strategy=strategy)
    return _GLOBAL_SOR
