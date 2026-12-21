"""B19 告警治理模块.

在 dyn_audit emitter 与各消费端之间提供告警治理层：
- 去重：相同 (category, event, key) 在窗口期内只保留一条
- 频率限制：全局/分类每分钟最大告警数
- 严重度升级：同一 key 短时间内重复触发 → 自动升级 severity

设计原则：
- 作为 emitter 的可选前置过滤器
- 不丢弃 CRITICAL 级别告警（永远透传）
- 线程安全
- fail-safe：内部异常时透传告警（宁可多不可少）
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from typing import Any

logger = logging.getLogger("hx.alert_aggregator")

# ── 常量 ─────────────────────────────────────────────────────────────────────

DEFAULT_DEDUP_WINDOW_SEC = 60.0  # 去重窗口
DEFAULT_RATE_LIMIT_PER_MIN = 30  # 全局每分钟最大告警数
DEFAULT_CATEGORY_RATE_LIMIT = 10  # 每分类每分钟最大告警数
DEFAULT_ESCALATION_COUNT = 5  # 连续 N 次同 key → 升级
DEFAULT_ESCALATION_WINDOW_SEC = 300.0  # 升级计数窗口


class AlertAggregator:
    """告警治理聚合器.

    Parameters
    ----------
    dedup_window_sec : float
        去重窗口（秒）.
    rate_limit_per_min : int
        全局每分钟最大告警数.
    category_rate_limit : int
        每分类每分钟最大告警数.
    escalation_count : int
        同 key 连续触发 N 次后升级 severity.
    escalation_window_sec : float
        升级计数窗口.
    emitter : object | None
        下游 dyn_audit emitter（治理后转发目标）.
    """

    def __init__(
        self,
        dedup_window_sec: float = DEFAULT_DEDUP_WINDOW_SEC,
        rate_limit_per_min: int = DEFAULT_RATE_LIMIT_PER_MIN,
        category_rate_limit: int = DEFAULT_CATEGORY_RATE_LIMIT,
        escalation_count: int = DEFAULT_ESCALATION_COUNT,
        escalation_window_sec: float = DEFAULT_ESCALATION_WINDOW_SEC,
        emitter: Any | None = None,
    ) -> None:
        self._dedup_window = dedup_window_sec
        self._rate_limit = rate_limit_per_min
        self._category_limit = category_rate_limit
        self._escalation_count = escalation_count
        self._escalation_window = escalation_window_sec
        self._emitter = emitter

        self._lock = threading.Lock()
        # 去重: {dedup_key: last_emit_ts}
        self._dedup_map: dict[str, float] = {}
        # 全局频率: 最近 60s 的告警时间戳
        self._global_ts: deque[float] = deque(maxlen=200)
        # 分类频率: {category: deque[ts]}
        self._category_ts: dict[str, deque[float]] = {}
        # 升级计数: {escalation_key: [timestamps]}
        self._escalation_counts: dict[str, deque[float]] = {}
        # 统计
        self._total_received: int = 0
        self._total_emitted: int = 0
        self._total_deduped: int = 0
        self._total_rate_limited: int = 0
        self._total_escalated: int = 0

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def total_received(self) -> int:
        return self._total_received

    @property
    def total_emitted(self) -> int:
        return self._total_emitted

    @property
    def total_deduped(self) -> int:
        return self._total_deduped

    @property
    def total_rate_limited(self) -> int:
        return self._total_rate_limited

    @property
    def total_escalated(self) -> int:
        return self._total_escalated

    # ── 核心入口 ─────────────────────────────────────────────────

    def process(
        self,
        category: str,
        event: str,
        severity: str,
        payload: dict[str, Any] | None = None,
        dedup_key: str | None = None,
    ) -> bool:
        """处理一条告警. 返回 True 表示已转发到下游.

        Parameters
        ----------
        category : str
            事件分类.
        event : str
            事件名.
        severity : str
            严重级别.
        payload : dict | None
            事件载荷.
        dedup_key : str | None
            自定义去重键，None 则用 category+event.

        Returns
        -------
        bool
            是否转发.
        """
        try:
            self._total_received += 1
            now = time.time()

            # CRITICAL 永远透传
            if severity == "CRITICAL":
                self._emit(category, event, severity, payload or {})
                return True

            key = dedup_key or f"{category}:{event}"

            with self._lock:
                # 1. 去重
                last_ts = self._dedup_map.get(key, 0.0)
                if now - last_ts < self._dedup_window:
                    self._total_deduped += 1
                    # 去重期间仍累计升级计数
                    self._track_escalation(key, now)
                    return False
                self._dedup_map[key] = now

                # 2. 全局频率限制
                self._global_ts.append(now)
                recent_global = sum(1 for t in self._global_ts if now - t < 60)
                if recent_global > self._rate_limit:
                    self._total_rate_limited += 1
                    return False

                # 3. 分类频率限制
                cat_dq = self._category_ts.setdefault(category, deque(maxlen=100))
                cat_dq.append(now)
                recent_cat = sum(1 for t in cat_dq if now - t < 60)
                if recent_cat > self._category_limit:
                    self._total_rate_limited += 1
                    return False

                # 4. 严重度升级
                final_severity = self._check_escalation(key, severity, now)

            self._emit(category, event, final_severity, payload or {})
            return True
        except Exception:
            # fail-safe: 异常时透传
            logger.debug("alert_aggregator process error, passthrough", exc_info=True)
            self._emit(category, event, severity, payload or {})
            return True

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回治理统计快照."""
        with self._lock:
            return {
                "total_received": self._total_received,
                "total_emitted": self._total_emitted,
                "total_deduped": self._total_deduped,
                "total_rate_limited": self._total_rate_limited,
                "total_escalated": self._total_escalated,
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _track_escalation(self, key: str, now: float) -> None:
        """累计升级计数（调用方已持锁）."""
        dq = self._escalation_counts.setdefault(key, deque(maxlen=50))
        dq.append(now)

    def _check_escalation(self, key: str, severity: str, now: float) -> str:
        """检查是否需要升级 severity（调用方已持锁）."""
        self._track_escalation(key, now)
        dq = self._escalation_counts[key]
        window_start = now - self._escalation_window
        recent = sum(1 for t in dq if t >= window_start)

        if recent >= self._escalation_count and severity == "WARN":
            self._total_escalated += 1
            return "ERROR"
        if recent >= self._escalation_count * 2 and severity == "ERROR":
            self._total_escalated += 1
            return "CRITICAL"
        return severity

    def _emit(self, category: str, event: str, severity: str, payload: dict) -> None:
        """转发到下游 emitter."""
        self._total_emitted += 1
        try:
            emitter = self._emitter
            if emitter is None:
                from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter

                emitter = get_dyn_audit_emitter()
                self._emitter = emitter
            emitter.emit(category=category, event=event, severity=severity, payload=payload)
        except Exception:
            logger.debug("alert_aggregator emit failed", exc_info=True)

    def cleanup(self, max_age_sec: float = 600.0) -> None:
        """清理过期的去重/升级记录（由定时任务调用）."""
        now = time.time()
        with self._lock:
            expired = [k for k, ts in self._dedup_map.items() if now - ts > max_age_sec]
            for k in expired:
                del self._dedup_map[k]
            expired_esc = [
                k
                for k, dq in self._escalation_counts.items()
                if not dq or now - dq[-1] > max_age_sec
            ]
            for k in expired_esc:
                del self._escalation_counts[k]


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_aggregator: AlertAggregator | None = None
_global_lock = threading.Lock()


def get_alert_aggregator(**kwargs: Any) -> AlertAggregator:
    """获取全局 AlertAggregator 单例."""
    global _global_aggregator
    if _global_aggregator is None:
        with _global_lock:
            if _global_aggregator is None:
                _global_aggregator = AlertAggregator(**kwargs)
    return _global_aggregator


def reset_alert_aggregator_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_aggregator
    with _global_lock:
        _global_aggregator = None


__all__ = [
    "AlertAggregator",
    "get_alert_aggregator",
    "reset_alert_aggregator_for_tests",
]
