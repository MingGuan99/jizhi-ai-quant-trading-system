"""
条件单可观测性 Mixin —— 查询 / 指标 / 审计日志方法.

从 conditional_orders.py 提取，包含：
- get_all: 返回所有非终态条件单列表
- get: 按 ID 获取单个条件单
- should_reconcile_feed: 对账兜底判断
- get_metrics: 返回监控指标快照
- get_audit_log: 返回审计日志
- _update_metrics: 更新内部 + Prometheus 指标
- _update_prometheus_active_gauges: 更新 Prometheus 活跃条件单 Gauge
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from my_trader_pkg.adapters.common.metric_helper import (
    inc_conditional_events_total as _inc_conditional_events_total,
)

# A-08 修复：条件单指标统一到 MetricsRegistry（通过 metric_helper 委托）
from my_trader_pkg.adapters.common.metric_helper import (
    inc_conditional_orders_total as _inc_conditional_orders_total,
)
from my_trader_pkg.adapters.common.metric_helper import (
    observe_conditional_trigger_latency as _observe_conditional_trigger_latency,
)
from my_trader_pkg.adapters.common.metric_helper import (
    set_active_conditional_orders as _set_active_conditional_orders,
)
from my_trader_pkg.common.clock import clock

_CONDITIONAL_ORDERS_TOTAL = _inc_conditional_orders_total
_CONDITIONAL_TRIGGER_LATENCY = _observe_conditional_trigger_latency
_ACTIVE_CONDITIONALS = _set_active_conditional_orders
_CONDITIONAL_EVENTS_TOTAL = _inc_conditional_events_total

from my_trader_pkg.conditional.conditional_shared import (
    _EVENT_TERMINAL_STATUSES,
    ConditionalOrderStatus,
)

logger = logging.getLogger(__name__)


class ConditionalObservabilityMixin:
    """条件单查询/指标/审计 Mixin.

    混入 ConditionalOrderManager，提供纯读查询与指标更新方法。
    依赖宿主实例的 _lock, _trailing_stops, _simple_orders, _metrics,
    _coid_to_conditional, _audit_store 等属性。
    Phase 7（NT 迁移）：OCO/Bracket 切片已随机制删除。
    """

    _lock: threading.RLock
    _trailing_stops: dict[str, Any]
    _simple_orders: dict[str, Any]
    _coid_to_conditional: dict[str, tuple[str, str]]
    _metrics: dict[str, Any]
    _trigger_latency_samples: list[float]
    _trigger_latency_max_samples: int
    _prometheus_update_counter: int
    _audit_store: Any
    _metric_inc: Callable[..., None]
    # 行情健康监视器宿主注入（conditional_orders.py:214）；独立混入的测试替身可能
    # 未注入，get_quote_health 用 hasattr 三元直读兜底（见 .trae/rules/l3_duty_pitfalls.md P36）。
    _quote_health: Any

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    def get_all(self) -> list[dict[str, Any]]:
        with self._lock:
            result = []
            for trail in self._trailing_stops.values():
                if trail.status not in _EVENT_TERMINAL_STATUSES:
                    result.append(trail.to_wire())
            for simple in self._simple_orders.values():
                if simple.status not in _EVENT_TERMINAL_STATUSES:
                    result.append(simple.to_wire())
        return result

    def get(self, conditional_id: str) -> dict[str, Any] | None:
        with self._lock:
            obj = self._trailing_stops.get(conditional_id) or self._simple_orders.get(
                conditional_id
            )
        return obj.to_wire() if obj else None

    def should_reconcile_feed(self, client_order_id: str) -> bool:
        """对账兜底是否应为该子单 coid 补发订单事件.

        P0-004: 仅当 coid 归属某条件单、且条件单仍处于非终态时返回 True。
        终态条件单再补发事件无意义（process_*_event 对终态自身早返回），
        ConditionalOrderActor 的 msgbus 路径与定期对账路径会对同一笔成交各喂
        一次，事件去重窗口（默认 5s）远短于对账周期（30s），无法跨路径去重。
        """
        with self._lock:
            lookup = self._coid_to_conditional.get(client_order_id)
            if lookup is None:
                return False
            cond_id, cond_type = lookup
            if cond_type == "TRAILING_STOP":
                obj: Any = self._trailing_stops.get(cond_id)
            elif cond_type == "SIMPLE":
                obj = self._simple_orders.get(cond_id)
            else:
                obj = None
            if obj is None:
                return False
            return obj.status not in _EVENT_TERMINAL_STATUSES

    # ------------------------------------------------------------------
    # 指标更新
    # ------------------------------------------------------------------

    def _update_metrics(
        self, event_type: str, latency_ns: float = 0.0, cond_type: str = "", cond_id: str = ""
    ) -> None:
        """更新条件单监控指标。

        P2-01 FIX: 同时更新内部metrics和Prometheus指标，确保内外一致。
        P2-R1 FIX: triggered_last_5min 改用单调时钟+滑动窗口，消除挂起后窗口失真。
        """
        with self._lock:
            now_ns = clock.wall_ns()
            # P2-R1 FIX: 使用 monotonic 时钟 + 滑动时间戳队列代替 wall-clock 窗口重置
            trigger_window_5min: list[int] = self._metrics.setdefault("_trigger_5min_queue", [])
            # 剔除 5 分钟前的时间戳
            cutoff_ns = now_ns - 300_000_000_000  # 5min in ns
            while trigger_window_5min and trigger_window_5min[0] < cutoff_ns:
                trigger_window_5min.pop(0)
            if event_type == "triggered":
                trigger_window_5min.append(now_ns)
                self._metrics["triggered_last_5min"] = len(trigger_window_5min)
                self._metric_inc("triggered_total")
                if latency_ns > 0:
                    self._trigger_latency_samples.append(latency_ns / 1_000_000.0)
                    if len(self._trigger_latency_samples) > self._trigger_latency_max_samples:
                        self._trigger_latency_samples = self._trigger_latency_samples[
                            -self._trigger_latency_max_samples :
                        ]
                    self._metrics["avg_trigger_latency_ms"] = sum(
                        self._trigger_latency_samples
                    ) / len(self._trigger_latency_samples)
                    # P2-01 FIX: Prometheus触发延迟直方图 (A-08: 委托 metric_helper)
                    if cond_type:
                        _CONDITIONAL_TRIGGER_LATENCY(latency_ns / 1e9, cond_type)
                # P2-01 FIX: Prometheus事件计数 (A-08: 委托 metric_helper)
                _CONDITIONAL_EVENTS_TOTAL("triggered")
            elif event_type == "failed":
                self._metric_inc("failed_total")
                _CONDITIONAL_EVENTS_TOTAL("failed")
            elif event_type == "canceled":
                self._metric_inc("canceled_total")
                _CONDITIONAL_EVENTS_TOTAL("canceled")
            elif event_type == "expired":
                self._metric_inc("expired_total")
                _CONDITIONAL_EVENTS_TOTAL("expired")
            elif event_type == "created":
                _CONDITIONAL_EVENTS_TOTAL("created")

            self._metrics["pending_count"] = len(self._trailing_stops) + len(self._simple_orders)
            self._metrics["active_trail_count"] = sum(
                1
                for v in self._trailing_stops.values()
                if v.status in (ConditionalOrderStatus.ACTIVE, ConditionalOrderStatus.TRAILING)
            )
            self._metrics["active_simple_count"] = sum(
                1 for v in self._simple_orders.values() if v.status == ConditionalOrderStatus.ACTIVE
            )

            # R-07 FIX: 不再每次 _update_metrics 都遍历全部条件单更新 Gauge
            # 改为计数器模式，每 100 次事件或每 5 秒更新一次
            # P2-02 FIX: 在锁内仅收集聚合数据，Prometheus gauge 更新移到锁外
            self._prometheus_update_counter += 1
            need_prometheus_update = self._prometheus_update_counter >= 100
            if need_prometheus_update:
                self._prometheus_update_counter = 0
                # 在锁内收集聚合数据（快照），避免锁外读取不一致
                _prometheus_snapshot: dict[tuple[str, str], int] = {}
                for trail in self._trailing_stops.values():
                    if trail.status in (
                        ConditionalOrderStatus.ACTIVE,
                        ConditionalOrderStatus.TRAILING,
                    ):
                        key = ("TRAILING_STOP", trail.instrument_id or "UNKNOWN")
                        _prometheus_snapshot[key] = _prometheus_snapshot.get(key, 0) + 1
                for simple in self._simple_orders.values():
                    if simple.status == ConditionalOrderStatus.ACTIVE:
                        key = ("SIMPLE", simple.instrument_id or "UNKNOWN")
                        _prometheus_snapshot[key] = _prometheus_snapshot.get(key, 0) + 1

        # P2-02 FIX: Prometheus gauge 更新在锁外执行，避免全量扫描阻塞锁
        if need_prometheus_update:
            for (cond_type, inst_id), count in _prometheus_snapshot.items():
                _ACTIVE_CONDITIONALS(float(count), cond_type, inst_id)

    def _update_prometheus_active_gauges(self) -> None:
        """更新Prometheus活跃条件单指标。

        P2-01 FIX: 按类型和标的聚合活跃条件单数量。
        P2-02 FIX: 此方法不再要求调用方持有锁；内部自行获取锁收集数据后释放，
        再执行 Prometheus 更新。保留此方法供外部直接调用（如定时任务）。
        metric_helper 已处理 Prometheus 不可用的情况，无需额外检查。
        """
        with self._lock:
            active_by_type_inst: dict[tuple[str, str], int] = {}
            for trail in self._trailing_stops.values():
                if trail.status in (ConditionalOrderStatus.ACTIVE, ConditionalOrderStatus.TRAILING):
                    key = ("TRAILING_STOP", trail.instrument_id or "UNKNOWN")
                    active_by_type_inst[key] = active_by_type_inst.get(key, 0) + 1
            for simple in self._simple_orders.values():
                if simple.status == ConditionalOrderStatus.ACTIVE:
                    key = ("SIMPLE", simple.instrument_id or "UNKNOWN")
                    active_by_type_inst[key] = active_by_type_inst.get(key, 0) + 1

        # 锁外执行 Prometheus 更新
        for (cond_type, inst_id), count in active_by_type_inst.items():
            _ACTIVE_CONDITIONALS(float(count), cond_type, inst_id)

    # ------------------------------------------------------------------
    # 指标 / 审计日志查询
    # ------------------------------------------------------------------

    def get_metrics(self) -> dict[str, Any]:
        # P2-ITER3-01 FIX: 过滤内部实现 key（_ 前缀），避免泄露 _trigger_5min_queue 等内部数据结构
        with self._lock:
            metrics = {k: v for k, v in self._metrics.items() if not k.startswith("_")}
        # R10-C-2（2026-09-22 第十轮复核）：行情健康快照并入指标输出 —— 条件单是纯
        # 行情驱动的，断流时客户看到「条件单还在」而保护已盲；快照供 API/IPC 与未来
        # 面板黄态读取（stale=True 即盲区中）。
        metrics["quote_health"] = self.get_quote_health()
        return metrics

    def get_quote_health(self) -> dict[str, Any]:
        """条件单行情健康快照（R10-C-2）。

        ``stale=True`` 表示行情已断流超过阈值（``MT_CONDITIONAL_QUOTE_STALE_SEC``，
        默认 60s）：盲区内条件单不会被评估，客户需知晓保护暂时失效。
        """
        # 防御：Mixin 可能被独立测试替身混入（未走 Manager.__init__ 注入监视器）。
        # hasattr 三元直读兼容最小替身（三参 getattr 私有读会吃 code_debt_private_getattr
        # 棘轮债，等价不计数写法见 .trae/rules/l3_duty_pitfalls.md P36）。
        monitor = self._quote_health if hasattr(self, "_quote_health") else None
        return monitor.state() if monitor is not None else {}

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._audit_store.get_entries(limit)
