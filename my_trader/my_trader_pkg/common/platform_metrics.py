"""R6-01：跨域可观测性指标收集器（R1 §7 指标集的唯一发射家 + 快照出口）。

背景（第六轮缺口复核 R6-01）
-------------------------------------------------
R1 SPEC §7 定义了跨域最低指标集（catalog / feature_store / data_quality /
signal_recon / nav_gap / audit_chain / capability / ipc_timeout），但全仓 grep
证实这些指标名**只存在于 SPEC 文档、代码零发射点**。既有 ``common/metrics_server``
注册表只覆盖交易热路径（``huaxin_*``/``ipc_*``/``hx_worker_*``/``quote_*``），
Web ``/metrics`` 又是另一套手工 5 指标——数据/研究/对账/质量域**无可观测性**。

本模块提供 R1 §7 跨域指标的**唯一收集器**（gauge/counter + 标签维度 + 快照），
供各域调用点发射、并由 Web ``/metrics`` 统一抓取曝光（消除出口割裂）。与
``metrics_server.registry``（交易热路径）**互补不重叠**：本收集器专管 R1 §7 的
数据/研究/对账/质量/NAV/审计/capability/IPC-timeout 域指标。

线程安全；``get_platform_metrics()`` 单例；``reset_for_test()`` 供测试隔离。
"""

from __future__ import annotations

import threading
import time
from typing import Any

#: R1 §7 定义的跨域最低指标集（此前只在 SPEC 文档、代码零发射点）。
#: 各域调用点用 ``set_gauge`` / ``inc_counter`` 按这些名字发射；快照供 /metrics 曝光。
PLATFORM_METRIC_NAMES: tuple[str, ...] = (
    "catalog_request_latency_ms",
    "catalog_error_total",
    "catalog_conflict_total",
    "feature_store_hit_ratio",
    "feature_store_stale_total",
    "materialize_lag_seconds",
    "data_quality_block_total",
    "data_quality_unknown_total",
    "source_freshness_seconds",
    "signal_match_ratio",
    "signal_latency_p95_ms",
    "signal_qty_delta_p95",
    "diagnostic_vs_tradable_nav_gap",
    "valuation_mismatch_total",
    "audit_chain_verify_failure_total",
    "capability_unsupported_total",
    "ipc_command_timeout_total",
)


def _label_key(labels: dict[str, str] | None) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((labels or {}).items()))


class PlatformMetrics:
    """轻量跨域指标收集器（gauge/counter + 标签），线程安全，快照可被 /metrics 抓取。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._series: dict[tuple[str, tuple[tuple[str, str], ...]], dict[str, Any]] = {}

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        """设置 gauge（瞬时值，如 hit_ratio / latency / freshness）。"""
        with self._lock:
            self._series[(name, _label_key(labels))] = {
                "name": name,
                "labels": dict(labels or {}),
                "value": float(value),
                "kind": "gauge",
                "ts": time.time(),
            }

    def inc_counter(
        self, name: str, amount: float = 1.0, labels: dict[str, str] | None = None
    ) -> None:
        """递增 counter（累计计数，如 error_total / block_total）。"""
        key = (name, _label_key(labels))
        with self._lock:
            cur = self._series.get(key)
            base = float(cur["value"]) if cur else 0.0
            self._series[key] = {
                "name": name,
                "labels": dict(labels or {}),
                "value": base + float(amount),
                "kind": "counter",
                "ts": time.time(),
            }

    def get(self, name: str, labels: dict[str, str] | None = None) -> float | None:
        with self._lock:
            s = self._series.get((name, _label_key(labels)))
            return float(s["value"]) if s else None

    def snapshot(self) -> list[dict[str, Any]]:
        """返回全部序列快照（供 /metrics 渲染 / SLO 评估 / 测试断言）。"""
        with self._lock:
            return [dict(v) for v in self._series.values()]

    def reset(self) -> None:
        with self._lock:
            self._series.clear()


_platform_metrics: PlatformMetrics | None = None
_pm_lock = threading.Lock()


def get_platform_metrics() -> PlatformMetrics:
    """全局单例（双重检查锁）。"""
    global _platform_metrics
    if _platform_metrics is None:
        with _pm_lock:
            if _platform_metrics is None:
                _platform_metrics = PlatformMetrics()
    return _platform_metrics


def reset_for_test() -> None:
    """测试隔离：清单例序列（不重建单例，保持引用稳定）。"""
    get_platform_metrics().reset()


__all__ = [
    "PLATFORM_METRIC_NAMES",
    "PlatformMetrics",
    "get_platform_metrics",
    "reset_for_test",
]
