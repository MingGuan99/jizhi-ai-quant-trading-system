"""条件单行情健康监视（R10-C-2，2026-09-22 第十轮复核）。

危害
----
条件单（``TrailingStop`` / ``SimpleConditionalOrder(TIME_AT)``）是**纯行情驱动**的：
断流期间没有任何 quote 到达，触发逻辑自然不发生，前端也没有任何「暂停」态 ——
客户看到「条件单还在」，实际止损/止盈保护已在盲区。恢复后第一个 tick 以缺口价
集中触发，客户事前毫不知情（``conditional/`` 全目录 ``stale|quote_age`` 零命中）。

本模块提供**行情健康单一事实源**（进程内单例，与 ``nav_estimator`` 同款模式）：

- 行情到达侧：``ConditionalOrderManager.on_quote`` 每次投递调用 :meth:`note_quote`
  （纯计数，无 I/O，热路径安全）；
- 定时侧：引擎 ``conditional_quote_health_loop`` 周期调用 :meth:`evaluate` 做**状态
  跳变检测**——关键点是「没有行情」这件事只能由定时器发现，不可能由回调发现
  （没有回调可等）；
- 跳变出口：``stale``（进入盲区）/ ``recovered``（恢复，带盲区时长）由上层转成
  WARNING 日志 + AlertNotifier 告警，恢复事件额外提示「盲区内可能已穿越触发价，
  请核对持仓」。

阈值：``MT_CONDITIONAL_QUOTE_STALE_SEC``（默认 60s；``<=0`` 关闭监视，
``state()`` 恒报 ``stale=False`` 且 ``armed=False``）。首笔行情到达前 ``armed=False``
—— 引擎冷启动/非交易时段不产生「假断流」告警。
"""

from __future__ import annotations

import logging
import threading
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

DEFAULT_STALE_SEC = 60.0

#: 盲区恢复事件的判定与缓存上限（避免长时间断流后重连风暴累积事件）。
_MAX_TRACKED_INSTRUMENTS = 4096


def _resolve_stale_threshold() -> float:
    """读 ``MT_CONDITIONAL_QUOTE_STALE_SEC``（非法/缺省回落默认阈值）。"""
    raw = env_str_raw("MT_CONDITIONAL_QUOTE_STALE_SEC", "").strip()
    if not raw:
        return DEFAULT_STALE_SEC
    try:
        return float(raw)
    except ValueError:
        logger.warning(
            "MT_CONDITIONAL_QUOTE_STALE_SEC=%r 非法，回落默认 %ss", raw, DEFAULT_STALE_SEC
        )
        return DEFAULT_STALE_SEC


class QuoteHealthMonitor:
    """条件单行情健康监视（线程安全；纯内存，无 I/O）。"""

    def __init__(self, stale_sec: float | None = None) -> None:
        self._lock = threading.Lock()
        self._stale_sec = float(stale_sec) if stale_sec is not None else _resolve_stale_threshold()
        self._armed = False
        self._last_quote_wall = 0.0
        self._stale = False
        self._stale_since_wall = 0.0
        self._instruments: dict[str, float] = {}
        self._pending_recovery_sec: float | None = None
        self._stale_events = 0
        self._recovered_events = 0

    # ── 行情到达侧 ──────────────────────────────────────────────────────────

    def note_quote(self, instrument_id: str, *, now: float | None = None) -> None:
        """记录一次行情到达（热路径调用：仅取钟 + 写字段）。"""
        ts = clock.wall_sec() if now is None else float(now)
        with self._lock:
            self._armed = True
            self._last_quote_wall = ts
            if (
                len(self._instruments) < _MAX_TRACKED_INSTRUMENTS
                or instrument_id in self._instruments
            ):
                self._instruments[instrument_id] = ts
            if self._stale:
                # 行情回来了 ⇒ 结束盲区并登记恢复事件（带盲区时长，供上层提示
                # 「盲区内可能已穿越触发价」）。
                self._stale = False
                self._recovered_events += 1
                self._pending_recovery_sec = max(0.0, ts - self._stale_since_wall)
                self._stale_since_wall = 0.0

    # ── 定时侧 ─────────────────────────────────────────────────────────────

    def evaluate(self, *, now: float | None = None) -> tuple[str, float] | None:
        """状态跳变检测：返回 ``("stale", age_sec)`` / ``("recovered", outage_sec)`` / ``None``。

        没有行情这件事只能由定时器发现（无回调可等），这是本方法的唯一职责。
        每次调用至多返回一个事件（恢复事件优先消费）。
        """
        ts = clock.wall_sec() if now is None else float(now)
        with self._lock:
            if self._pending_recovery_sec is not None:
                outage = self._pending_recovery_sec
                self._pending_recovery_sec = None
                return ("recovered", outage)
            if not self._armed or self._stale_sec <= 0:
                return None
            age = max(0.0, ts - self._last_quote_wall)
            if not self._stale and age > self._stale_sec:
                self._stale = True
                self._stale_since_wall = self._last_quote_wall
                self._stale_events += 1
                return ("stale", age)
            return None

    # ── 状态查询（API / 面板 / 测试用） ──────────────────────────────────────

    def state(self, *, now: float | None = None) -> dict[str, Any]:
        """条件单行情健康快照（给管理器的 ``get_quote_health`` / 未来 UI 黄态）。"""
        ts = clock.wall_sec() if now is None else float(now)
        with self._lock:
            if not self._armed:
                age = None
                stale = False
            else:
                age = max(0.0, ts - self._last_quote_wall)
                stale = self._stale_sec > 0 and age > self._stale_sec
            return {
                "armed": self._armed,
                "stale": stale,
                "age_sec": None if age is None else round(age, 3),
                "threshold_sec": self._stale_sec,
                "last_quote_wall_sec": self._last_quote_wall or None,
                "stale_since_wall_sec": self._stale_since_wall or None,
                "instrument_count": len(self._instruments),
                "stale_events": self._stale_events,
                "recovered_events": self._recovered_events,
            }

    def reset(self) -> None:
        """清空全部状态（测试隔离用）。"""
        with self._lock:
            self._armed = False
            self._last_quote_wall = 0.0
            self._stale = False
            self._stale_since_wall = 0.0
            self._instruments.clear()
            self._pending_recovery_sec = None
            self._stale_events = 0
            self._recovered_events = 0


_monitor: QuoteHealthMonitor | None = None
_monitor_lock = threading.Lock()


def get_quote_health() -> QuoteHealthMonitor:
    """进程内单例（条件单管理器写入、引擎健康循环与 API 读取）。"""
    global _monitor
    with _monitor_lock:
        if _monitor is None:
            _monitor = QuoteHealthMonitor()
        return _monitor


def reset_quote_health_for_tests() -> None:
    """测试隔离：丢弃单例（下次 ``get_quote_health`` 重建，重读 env 阈值）。"""
    global _monitor
    with _monitor_lock:
        _monitor = None
