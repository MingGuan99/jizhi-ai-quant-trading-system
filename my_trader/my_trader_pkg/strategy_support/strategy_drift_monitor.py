"""B18 策略漂移实时检测模块.

监控策略运行时的行为偏移：
- 信号频率偏移：单位时间信号数偏离基线
- PnL 偏离：日内累计盈亏偏离预期范围
- 持仓集中度：单标的持仓占比超阈值

超阈值时通过 dyn_audit emitter 发射 AI_DECISION / SIGNAL 告警事件。

设计原则：
- 非热路径，由定时任务周期调用
- 基线可动态更新（滑动窗口均值）
- fail-safe：内部异常不扩散
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from typing import Any

logger = logging.getLogger("hx.strategy_drift")

# ── 常量 ─────────────────────────────────────────────────────────────────────

DEFAULT_SIGNAL_WINDOW_SEC = 300.0  # 信号频率统计窗口 (5min)
DEFAULT_SIGNAL_DRIFT_RATIO = 3.0  # 频率偏移告警倍数（相对基线）
DEFAULT_PNL_ALERT_LOSS = -5000.0  # 日内亏损告警阈值（元）
DEFAULT_CONCENTRATION_PCT = 50.0  # 单标的持仓占比告警阈值 (%)
DEFAULT_BASELINE_SAMPLES = 20  # 基线滑动窗口样本数
DEFAULT_ALERT_COOLDOWN_SEC = 120.0  # 告警冷却


class StrategyDriftMonitor:
    """策略漂移实时监控器.

    Parameters
    ----------
    signal_window_sec : float
        信号频率统计窗口.
    signal_drift_ratio : float
        频率偏移告警倍数.
    pnl_alert_loss : float
        日内亏损告警阈值（负数）.
    concentration_pct : float
        单标的持仓占比告警阈值.
    baseline_samples : int
        基线滑动窗口样本数.
    alert_cooldown_sec : float
        告警冷却时间.
    emitter : object | None
        dyn_audit emitter.
    """

    def __init__(
        self,
        signal_window_sec: float = DEFAULT_SIGNAL_WINDOW_SEC,
        signal_drift_ratio: float = DEFAULT_SIGNAL_DRIFT_RATIO,
        pnl_alert_loss: float = DEFAULT_PNL_ALERT_LOSS,
        concentration_pct: float = DEFAULT_CONCENTRATION_PCT,
        baseline_samples: int = DEFAULT_BASELINE_SAMPLES,
        alert_cooldown_sec: float = DEFAULT_ALERT_COOLDOWN_SEC,
        emitter: Any | None = None,
    ) -> None:
        self._signal_window = signal_window_sec
        self._drift_ratio = signal_drift_ratio
        self._pnl_alert_loss = pnl_alert_loss
        self._concentration_pct = concentration_pct
        self._baseline_samples = baseline_samples
        self._alert_cooldown = alert_cooldown_sec
        self._emitter = emitter

        self._lock = threading.Lock()
        # 空 strategy_id 默认桶（存量 killer 直接断言本 deque）
        self._signal_ts: deque[float] = deque(maxlen=1000)
        self._baseline_history: deque[float] = deque(maxlen=baseline_samples)
        # 具名策略分桶：生产 attach_strategy_monitors 传入 strategy_id
        self._signal_ts_by_sid: dict[str, deque[float]] = {}
        self._baseline_history_by_sid: dict[str, deque[float]] = {}
        # 日内 PnL
        self._daily_pnl: float = 0.0
        # 持仓 {inst: market_value}
        self._positions: dict[str, float] = {}
        # 告警冷却
        self._last_alert_ts: dict[str, float] = {}
        # 统计
        self._drift_alert_count: int = 0
        self._pnl_alert_count: int = 0
        self._concentration_alert_count: int = 0

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def drift_alert_count(self) -> int:
        return self._drift_alert_count

    @property
    def pnl_alert_count(self) -> int:
        return self._pnl_alert_count

    @property
    def concentration_alert_count(self) -> int:
        return self._concentration_alert_count

    # ── 回调接口 ─────────────────────────────────────────────────

    def _norm_sid(self, strategy_id: str) -> str:
        return strategy_id.strip() if isinstance(strategy_id, str) else ""

    def _signal_bucket(self, strategy_id: str) -> deque[float]:
        sid = self._norm_sid(strategy_id)
        if not sid:
            return self._signal_ts
        bucket = self._signal_ts_by_sid.get(sid)
        if bucket is None:
            bucket = deque(maxlen=1000)
            self._signal_ts_by_sid[sid] = bucket
        return bucket

    def _baseline_bucket(self, strategy_id: str) -> deque[float]:
        sid = self._norm_sid(strategy_id)
        if not sid:
            return self._baseline_history
        bucket = self._baseline_history_by_sid.get(sid)
        if bucket is None:
            bucket = deque(maxlen=self._baseline_samples)
            self._baseline_history_by_sid[sid] = bucket
        return bucket

    def on_signal(self, strategy_id: str = "", ts: float | None = None) -> None:
        """策略信号回调. 具名 strategy_id 写入分桶，空 id 写入默认 ``_signal_ts``."""
        try:
            now = ts if ts is not None else time.time()
            with self._lock:
                self._signal_bucket(strategy_id).append(now)
        except Exception:
            logger.debug("strategy_drift on_signal error", exc_info=True)

    def on_pnl_update(self, pnl: float) -> None:
        """日内 PnL 更新（由引擎周期调用）."""
        try:
            with self._lock:
                self._daily_pnl = pnl
                if pnl < self._pnl_alert_loss:
                    self._pnl_alert_count += 1
                    self._maybe_alert(
                        "PNL_DRIFT",
                        "ERROR",
                        {"daily_pnl": round(pnl, 2), "threshold": self._pnl_alert_loss},
                    )
        except Exception:
            logger.debug("strategy_drift on_pnl_update error", exc_info=True)

    def on_positions_update(self, positions: dict[str, float]) -> None:
        """持仓更新 {instrument_id: market_value}."""
        try:
            with self._lock:
                self._positions = dict(positions)
            self._check_concentration()
        except Exception:
            logger.debug("strategy_drift on_positions_update error", exc_info=True)

    # ── 周期检查 ─────────────────────────────────────────────────

    def _eval_signal_drift_locked(self, now: float, strategy_id: str) -> bool:
        """评估单桶频率漂移. 调用方须已持 ``_lock``."""
        ts_q = self._signal_bucket(strategy_id)
        hist = self._baseline_bucket(strategy_id)
        window_start = now - self._signal_window
        recent_count = sum(1 for t in ts_q if t >= window_start)
        hist.append(float(recent_count))
        # SB9-F3: 基线均值只取正信号样本 —— 旧实现含大量 0(冷启动空窗口)充
        # 分母, 连续空窗后首个信号 ratio 爆炸(0.25 vs 1 → 4>3)必发假漂移告警。
        positive = [x for x in hist if x > 0]
        if len(positive) < 3:
            return False
        baseline_avg = sum(positive) / len(positive)
        if baseline_avg <= 0:
            return False
        ratio = recent_count / baseline_avg
        if ratio > self._drift_ratio:
            self._drift_alert_count += 1
            payload: dict[str, Any] = {
                "recent_count": recent_count,
                "baseline_avg": round(baseline_avg, 1),
                "ratio": round(ratio, 2),
                "threshold_ratio": self._drift_ratio,
                "window_sec": self._signal_window,
            }
            sid = self._norm_sid(strategy_id)
            if sid:
                payload["strategy_id"] = sid
            self._maybe_alert("SIGNAL_FREQ_DRIFT", "WARN", payload, strategy_id=sid)
            return True
        return False

    def check_signal_drift(self) -> bool:
        """检查信号频率漂移. 返回 True 表示至少一桶触发告警.

        默认空 id 桶保持旧语义（存量测试直接喂 ``_signal_ts``）；
        具名策略各自成桶，互不稀释。
        """
        try:
            now = time.time()
            any_alert = False
            with self._lock:
                sids = [""]
                sids.extend(self._signal_ts_by_sid.keys())
                for sid in sids:
                    if self._eval_signal_drift_locked(now, sid):
                        any_alert = True
            return any_alert
        except Exception:
            logger.debug("strategy_drift check_signal_drift error", exc_info=True)
            return False

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回状态快照. 信号/基线计数含默认桶与具名分桶."""
        with self._lock:
            signal_count = len(self._signal_ts) + sum(
                len(q) for q in self._signal_ts_by_sid.values()
            )
            baseline_samples = len(self._baseline_history) + sum(
                len(q) for q in self._baseline_history_by_sid.values()
            )
            return {
                "daily_pnl": round(self._daily_pnl, 2),
                "signal_count_window": signal_count,
                "baseline_samples": baseline_samples,
                "positions_count": len(self._positions),
                "drift_alerts": self._drift_alert_count,
                "pnl_alerts": self._pnl_alert_count,
                "concentration_alerts": self._concentration_alert_count,
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _check_concentration(self) -> None:
        """检查持仓集中度."""
        with self._lock:
            total = sum(abs(v) for v in self._positions.values())
            if total <= 0:
                return
            # 只告最严重的一个 = pct 最大的标的 (T3 审计 2026-09-15: 旧实现按
            # dict 插入序首个超阈即 break, 首命中非最大时更集中的标的永不被告)
            best_inst: str | None = None
            best_pct = 0.0
            for inst, mv in self._positions.items():
                pct = abs(mv) / total * 100
                if best_inst is None or pct > best_pct:
                    best_inst, best_pct = inst, pct
            if best_inst is not None and best_pct > self._concentration_pct:
                self._concentration_alert_count += 1
                self._maybe_alert(
                    "POSITION_CONCENTRATION",
                    "WARN",
                    {
                        "instrument_id": best_inst,
                        "concentration_pct": round(best_pct, 1),
                        "threshold_pct": self._concentration_pct,
                        "total_value": round(total, 0),
                    },
                )

    def _maybe_alert(
        self,
        event: str,
        severity: str,
        payload: dict,
        strategy_id: str = "",
    ) -> None:
        """带冷却的告警发射. 具名策略按 event+sid 冷却，避免互相吞告警.

        T3 审计 (2026-09-15) 两修: ①emit 失败不占冷却 (旧实现冷却时间戳先于
        emit 写入, emitter 故障期告警彻底丢失且 120s 内不重试); ②WARN/ERROR
        同时落 logger.warning (对齐 PIM _emit 的 R2F-401 三通道口径 —— emitter
        JSONL 无消费方不构成可观测性)。
        """
        now = time.time()
        sid = self._norm_sid(strategy_id)
        key = f"{event}:{sid}" if sid else event
        last = self._last_alert_ts.get(key, 0.0)
        if now - last < self._alert_cooldown:
            return

        emitted = False
        try:
            emitter = self._emitter
            if emitter is None:
                from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter

                emitter = get_dyn_audit_emitter()
                self._emitter = emitter

            from my_trader_pkg.common.dyn_audit import CAT_AI_DECISION

            emitter.emit(category=CAT_AI_DECISION, event=event, severity=severity, payload=payload)
            emitted = True
        except Exception:
            logger.debug("strategy_drift alert emit failed", exc_info=True)
        # logger 兜底通道: WARN/ERROR 在默认日志级别可见 (emit 成败都打)
        if severity in ("WARN", "ERROR", "CRITICAL"):
            logger.warning("strategy_drift %s [%s]: %s", event, severity, payload)
        if emitted:
            self._last_alert_ts[key] = now


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_monitor: StrategyDriftMonitor | None = None
_global_lock = threading.Lock()


def get_strategy_drift_monitor(**kwargs: Any) -> StrategyDriftMonitor:
    """获取全局 StrategyDriftMonitor 单例."""
    global _global_monitor
    if _global_monitor is None:
        with _global_lock:
            if _global_monitor is None:
                _global_monitor = StrategyDriftMonitor(**kwargs)
    return _global_monitor


def reset_strategy_drift_monitor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_monitor
    with _global_lock:
        _global_monitor = None


__all__ = [
    "StrategyDriftMonitor",
    "get_strategy_drift_monitor",
    "reset_strategy_drift_monitor_for_tests",
]
