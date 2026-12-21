"""策略健康监控模块.

监控所有运行中策略的信号生成质量，当策略长期无信号、信号频率
异常偏离历史基线时发出告警，帮助识别参数失效、市场风格切换等问题.

告警触发条件
-----------
- **信号枯竭**: 连续 N 根 bar 无任何信号输出
- **信号频率异常**: 信号频率超过历史均值 ± N 倍标准差
- **参数可能失效**: 超过 MAX_PARAM_SILENCE_BARS 根 bar 无信号

用法
----
::

    from strategy_health_monitor import StrategyHealthMonitor

    monitor = StrategyHealthMonitor(silence_bar_threshold=100)
    monitor.on_bar("my_strategy", bar_ts_ns)
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common import singleton

logger = logging.getLogger("hx.strategy_health")


def _health_alert_dedup_key(strategy_id: str, alert: str) -> str:
    """按告警类型去重，不把递增 bar 计数编进 key。"""
    if "信号枯竭" in alert:
        return f"{strategy_id}:silence"
    if "近期零信号" in alert:
        return f"{strategy_id}:recent_zero"
    return f"{strategy_id}:{hash(alert)}"


@dataclass
class StrategySignalStats:
    strategy_id: str = ""
    total_signals: int = 0
    bars_since_last_signal: int = 0
    signal_history: deque[tuple[int, int]] = field(default_factory=lambda: deque(maxlen=1000))
    silence_bars_threshold: int = 100
    frequency_alert_enabled: bool = True

    def record_signal(self, bar_index: int) -> None:
        self.total_signals += 1
        self.bars_since_last_signal = 0
        self.signal_history.append((bar_index, 1))

    def tick_bar(self, bar_index: int) -> list[str]:
        self.bars_since_last_signal += 1
        self.signal_history.append((bar_index, 0))
        alerts: list[str] = []

        if self.bars_since_last_signal > self.silence_bars_threshold:
            alerts.append(
                f"策略 {self.strategy_id} 信号枯竭: "
                f"连续 {self.bars_since_last_signal} 根 bar 无信号，"
                f"参数可能失效或市场风格已切换"
            )

        if self.frequency_alert_enabled and len(self.signal_history) >= 200:
            recent = list(self.signal_history)[-100:]
            signal_count = sum(v for _, v in recent)
            expected = len(recent) * 0.01
            if expected > 0 and signal_count == 0:
                alerts.append(f"策略 {self.strategy_id} 近期零信号: 近 100 bar 信号数=0")

        return alerts


class StrategyHealthMonitor:
    """策略健康监控器.

    可配置的 silence bar 阈值，默认 100（约 100 分钟）.
    """

    def __init__(self, silence_bar_threshold: int = 100) -> None:
        self._stats: dict[str, StrategySignalStats] = {}
        self._silence_threshold = silence_bar_threshold
        self._bar_counter: dict[str, int] = {}
        self._alerts_emitted: set[str] = set()
        self._lock = threading.Lock()

    def get_or_create(self, strategy_id: str) -> StrategySignalStats:
        with self._lock:
            s = self._stats.get(strategy_id)
            if s is None:
                s = StrategySignalStats(
                    strategy_id=strategy_id,
                    silence_bars_threshold=self._silence_threshold,
                )
                self._stats[strategy_id] = s
            return s

    def on_bar(self, strategy_id: str, bar_ts_ns: int) -> list[str]:
        with self._lock:
            bar_idx = self._bar_counter.get(strategy_id, 0) + 1
            self._bar_counter[strategy_id] = bar_idx
            stats = self._get_or_create_unlocked(strategy_id)
            return stats.tick_bar(bar_idx)

    def on_signal(self, strategy_id: str, bar_ts_ns: int = 0) -> list[str]:
        with self._lock:
            bar_idx = self._bar_counter.get(strategy_id, 0)
            stats = self._get_or_create_unlocked(strategy_id)
            stats.record_signal(bar_idx)
            alerts: list[str] = []
            # BUG-002 修复 (GLM-5.2 审计 2026-06-19): on_signal 恢复时清除该策略所有告警 key。
            # 旧实现用 "silence_resolved" key, 但 check_alerts 写入的是 "{hash(alert)}" key,
            # 两者永不匹配 → 告警永不清除 → 再次枯竭时静默漏告警。
            prefix = f"{strategy_id}:"
            stale_keys = [k for k in self._alerts_emitted if k.startswith(prefix)]
            for k in stale_keys:
                self._alerts_emitted.discard(k)
            if stale_keys:
                logger.info("策略 %s 信号恢复正常", strategy_id)
            return alerts

    def check_alerts(self, strategy_id: str) -> list[str]:
        with self._lock:
            stats = self._get_or_create_unlocked(strategy_id)
            # BUG-001 修复 (GLM-5.1 审计 2026-06-15): check_alerts 应为只读操作，
            # 不应调用 tick_bar（会递增 bars_since_last_signal 和追加 signal_history 伪记录）。
            # 改为直接检查阈值条件。
            alerts: list[str] = []
            if stats.bars_since_last_signal > stats.silence_bars_threshold:
                alerts.append(
                    f"策略 {stats.strategy_id} 信号枯竭: "
                    f"连续 {stats.bars_since_last_signal} 根 bar 无信号，"
                    f"参数可能失效或市场风格已切换"
                )
            if stats.frequency_alert_enabled and len(stats.signal_history) >= 200:
                recent = list(stats.signal_history)[-100:]
                signal_count = sum(v for _, v in recent)
                expected = len(recent) * 0.01
                if expected > 0 and signal_count == 0:
                    alerts.append(f"策略 {stats.strategy_id} 近期零信号: 近 100 bar 信号数=0")
            for alert in alerts:
                alert_key = _health_alert_dedup_key(strategy_id, alert)
                if alert_key not in self._alerts_emitted:
                    self._alerts_emitted.add(alert_key)
                    logger.warning(alert)
            return alerts

    def emit_alerts(self, strategy_id: str, alerts: list[str]) -> None:
        """消费喂数路径产出的告警并发出（F-003, 2026-08-16）。

        tick_bar/on_signal 返回的告警此前无任何消费方（check_alerts 全仓零
        生产调用方）—— 健康告警链路只有计算没有出口，G-M-01 只闭环了喂数
        半边。本方法与 check_alerts 共用 ``_alerts_emitted`` 去重口径，
        供 attach_strategy_monitors 包装器调用，同一告警只 warning 一次，
        信号恢复时由 on_signal 清除 key 允许再次告警。
        """
        if not alerts:
            return
        fresh: list[str] = []
        with self._lock:
            for alert in alerts:
                alert_key = _health_alert_dedup_key(strategy_id, alert)
                if alert_key not in self._alerts_emitted:
                    self._alerts_emitted.add(alert_key)
                    fresh.append(alert)
        for alert in fresh:
            logger.warning(alert)

    def reset(self, strategy_id: str = "") -> None:
        with self._lock:
            if strategy_id:
                self._stats.pop(strategy_id, None)
                self._bar_counter.pop(strategy_id, None)
            else:
                self._stats.clear()
                self._bar_counter.clear()
                self._alerts_emitted.clear()

    def _get_or_create_unlocked(self, strategy_id: str) -> StrategySignalStats:
        """内部方法：调用前必须持有 ``self._lock``."""
        s = self._stats.get(strategy_id)
        if s is None:
            s = StrategySignalStats(
                strategy_id=strategy_id,
                silence_bars_threshold=self._silence_threshold,
            )
            self._stats[strategy_id] = s
        return s


# 架构 deferred B-3 (2026-08-15 闭环): 全局 getter 改权威单例工厂
# common.singleton —— 双检锁 + 单实例语义，不重复造轮子。用
# threadsafe_lazy_with_shutdown 暴露 reset 通道（PR#3385 审计 F-006, 2026-08-16）:
# 旧「mod._global_monitor = None」复位姿势已随属性删除失效, 闭包单例跨测试
# 进程不可复位会静默泄漏内部状态; 测试现在统一调 reset_for_tests。
(
    get_strategy_health_monitor,
    reset_strategy_health_monitor_for_tests,
) = singleton.threadsafe_lazy_with_shutdown(StrategyHealthMonitor)


def attach_strategy_monitors(strategy: Any) -> Any:
    """给策略实例挂载健康/漂移监控（G-M-01 生产接线）。

    包装实例的 ``on_bar`` / ``on_signal``（仅当策略类自己定义了 on_signal 时）：
    - 每根 bar → health 记 tick（信号枯竭告警的计杆依据）+ 消费产出的告警
    - 每个信号 → health 记 signal + drift 记信号时间戳（频率漂移基线依据）

    F-004 (2026-08-16): sid 惰性解析 —— 挂载发生在策略注册前（生产挂载点
    ``run_hft_engine._build_hft_strategy_configs`` 先于 engine.add_strategy），
    此刻 ``strategy.id.value`` 是占位值 ``'<类名>-None'``；首回调时策略已
    注册，闭包内届时才解析真实 id，同类多实例不再混叠同一占位键。
    监控异常不扩散（fail-safe，只 debug 日志）；原回调返回值原样透传。
    挂载点：``run_hft_engine._build_hft_strategy_configs``（进程内策略统一咽喉）。
    """
    health = get_strategy_health_monitor()
    from my_trader_pkg.strategy_support.strategy_drift_monitor import get_strategy_drift_monitor

    drift = get_strategy_drift_monitor()
    sid_box: list[str] = []

    def _sid() -> str:
        if not sid_box:
            v = getattr(getattr(strategy, "id", None), "value", "") or type(strategy).__name__
            sid_box.append(v)
        return sid_box[0]

    orig_on_bar = getattr(strategy, "on_bar", None)
    if callable(orig_on_bar):

        def _on_bar(bar: Any) -> Any:
            try:
                alerts = health.on_bar(_sid(), int(bar.ts_event))
                health.emit_alerts(_sid(), alerts)
            except Exception:
                logger.debug("strategy_health on_bar 喂数失败 %s", _sid(), exc_info=True)
            return orig_on_bar(bar)

        strategy.on_bar = _on_bar

    # 仅包装策略类自定义的 on_signal（NT 基类默认实现是无意义转发）
    if "on_signal" in type(strategy).__dict__:
        orig_on_signal = strategy.on_signal

        def _on_signal(signal: Any) -> Any:
            try:
                health.emit_alerts(_sid(), health.on_signal(_sid()))
            except Exception:
                logger.debug("strategy_health on_signal 喂数失败 %s", _sid(), exc_info=True)
            try:
                drift.on_signal(_sid())
            except Exception:
                logger.debug("strategy_drift on_signal 喂数失败 %s", _sid(), exc_info=True)
            return orig_on_signal(signal)

        strategy.on_signal = _on_signal

    return strategy


__all__ = [
    "StrategyHealthMonitor",
    "StrategySignalStats",
    "attach_strategy_monitors",
    "get_strategy_health_monitor",
    "reset_strategy_health_monitor_for_tests",
]
