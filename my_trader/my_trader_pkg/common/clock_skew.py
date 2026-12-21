"""柜台时间戳与系统时钟偏差监控

共享 Linux 服务器上其他租户切换时区或 NTP 漂移会让所有时序分析失真.本模块
维护一个全局 EWMA：每条带 SDK 时间戳的事件（行情 / 订单回报）调一次
``observe(sdk_ts_ns)``，运维侧通过 ``hx_clock_skew_seconds`` Prometheus gauge
就能感知.

设计：
- **零阻塞**：所有更新走 ``threading.Lock``（极短临界区）+ 单浮点运算；
  EWMA 平滑系数 0.05 让 200 个样本以内就基本收敛，又不被瞬时抖动带跑.
- **采样**：每 100 条 quote 采一次（行情 100Hz × 1500 标的 = 150kHz，全采太浪费），
  每条订单回报全采（频率低、要求精确）.
- **正负语义**：``skew = sdk_ts - system_ts``.正 = 柜台比本地快；负 = 柜台慢.
- **触发告警**：``MT_MONITORING_CLOCK_SKEW_WARN_NS`` 默认 2_000_000_000（2 秒）.
"""

from __future__ import annotations

import logging
import math
import threading
from typing import TypedDict

from .clock import clock

# D-16 收敛 (2026-05-09): warn_ns 改用 ConfigManager (schema: monitoring.clock_skew_warn_ns)
# 而非 env_utils 直读, 让 yaml hot reload 可生效.
from my_trader_pkg.configs import get_config

logger = logging.getLogger(__name__)

_DEFAULT_WARN_NS = 2_000_000_000  # 2 秒
_EWMA_ALPHA = 0.05


class ClockSkewSnapshot(TypedDict):
    ewma_seconds: float | None
    samples: int
    threshold_seconds: float | None
    status: str
    reason: str
    last_sample_age_seconds: float | None
    max_sample_age_seconds: float | None


class _ClockSkewTracker:
    """全局单例.线程安全."""

    __slots__ = (
        "_count",
        "_ewma_ns",
        "_last_sample_ns",
        "_last_sample_monotonic_ns",
        "_last_warn_ts",
        "_lock",
        "_warn_ns",
        "_max_age_seconds",
    )

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ewma_ns: float = 0.0
        self._count: int = 0
        self._warn_ns: int = get_config().get_int("monitoring.clock_skew_warn_ns", _DEFAULT_WARN_NS)
        self._last_warn_ts: float = 0.0
        self._last_sample_ns: int = 0
        self._last_sample_monotonic_ns: int | None = None
        self._max_age_seconds = get_config().get_float(
            "monitoring.clock_skew_max_age_seconds", 120.0
        )

    def observe(self, sdk_ts_ns: int, source: str = "quote") -> None:
        try:
            sys_ns = clock.wall_ns()
        except OSError:
            return
        if sdk_ts_ns <= 0:
            return
        try:
            skew = sdk_ts_ns - sys_ns
            # TTL 只认单调钟；NTP 调整不能让陈旧采样重新变新。
            sample_monotonic_ns = clock.monotonic_ns()
            if not math.isfinite(skew):
                return
            with self._lock:
                if self._count == 0:
                    self._ewma_ns = float(skew)
                else:
                    self._ewma_ns = (1 - _EWMA_ALPHA) * self._ewma_ns + _EWMA_ALPHA * skew
                self._count += 1
                self._last_sample_ns = sys_ns
                self._last_sample_monotonic_ns = sample_monotonic_ns
                ewma_now = self._ewma_ns
                warn_ns = self._warn_ns
                last_warn = self._last_warn_ts
            if abs(ewma_now) > warn_ns and (clock.wall_sec() - last_warn) > 60:
                with self._lock:
                    self._last_warn_ts = clock.wall_sec()
                logger.warning(
                    f"[clock_skew] EWMA 偏差 {ewma_now / 1e9:.3f}s 超过阈值 "
                    f"{warn_ns / 1e9:.1f}s（source={source}）—— 检查 NTP / 柜台时区"
                )
        except Exception as e:
            logger.debug("[clock_skew] 观测异常: %s", e)

    def snapshot(self) -> ClockSkewSnapshot:
        with self._lock:
            ewma_seconds = self._ewma_ns / 1e9
            threshold_seconds = self._warn_ns / 1e9
            max_age = self._max_age_seconds
            age = (
                (clock.monotonic_ns() - self._last_sample_monotonic_ns) / 1e9
                if self._last_sample_monotonic_ns is not None
                else None
            )
            if (
                not all(
                    math.isfinite(value) for value in (ewma_seconds, threshold_seconds, max_age)
                )
                or threshold_seconds <= 0
                or max_age <= 0
            ):
                status, reason = "unhealthy", "invalid_clock_config_or_state"
            elif self._count == 0 or age is None:
                status, reason = "unknown", "no_samples"
            elif not math.isfinite(age) or age < 0:
                status, reason = "unknown", "invalid_sample_age"
            elif age >= max_age:
                status, reason = "stale", "sample_expired"
            elif abs(ewma_seconds) > threshold_seconds:
                status, reason = "unhealthy", "skew_exceeded"
            else:
                status, reason = "healthy", "fresh_sample_within_threshold"
            return {
                "ewma_seconds": ewma_seconds if math.isfinite(ewma_seconds) else None,
                "samples": self._count,
                "threshold_seconds": threshold_seconds
                if math.isfinite(threshold_seconds)
                else None,
                "status": status,
                "reason": reason,
                "last_sample_age_seconds": age
                if age is not None and math.isfinite(age) and age >= 0
                else None,
                "max_sample_age_seconds": max_age if math.isfinite(max_age) else None,
            }

    def is_safe(self) -> bool:
        """仅新鲜且偏差合规的采样可放行；未知/过期一律拒绝。"""
        snap = self.snapshot()
        return snap["status"] == "healthy"

    def require_safe(self) -> None:
        if not self.is_safe():
            snap = self.snapshot()
            raise RuntimeError(
                f"CLOCK_SKEW_UNSAFE: status={snap['status']} reason={snap['reason']} "
                f"ewma={snap['ewma_seconds']}s threshold={snap['threshold_seconds']}s"
            )


tracker = _ClockSkewTracker()


__all__ = ["tracker"]
