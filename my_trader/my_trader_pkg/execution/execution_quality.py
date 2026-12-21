"""B15 执行质量实时化模块

在 fill 回调中实时计算：
- 滑点 EWMA（指数加权移动平均，单位 bps）
- 撤单率滑动窗口（最近 N 笔订单中撤单占比）

超阈值时通过 dyn_audit emitter 发射 EXEC_QUALITY 告警事件。

设计原则：
- 无锁设计（单线程回调场景）/ 轻量锁（多线程安全）
- 不阻塞交易热路径
- fail-safe：内部异常不导致回调中断
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from typing import Any

logger = logging.getLogger("hx.execution_quality")

# ── 常量 ─────────────────────────────────────────────────────────────────────

DEFAULT_EWMA_ALPHA = 0.3  # EWMA 衰减因子
DEFAULT_SLIPPAGE_ALERT_BPS = 50.0  # 滑点告警阈值 (bps)
DEFAULT_CANCEL_WINDOW = 50  # 撤单率滑动窗口大小
DEFAULT_CANCEL_RATE_ALERT = 0.3  # 撤单率告警阈值 (30%)


class ExecutionQualityMonitor:
    """执行质量实时监控器.

    Parameters
    ----------
    ewma_alpha : float
        EWMA 衰减因子，越大越敏感.
    slippage_alert_bps : float
        滑点告警阈值（bps）.
    cancel_window : int
        撤单率滑动窗口大小（最近 N 笔订单）.
    cancel_rate_alert : float
        撤单率告警阈值（0-1）.
    emitter : object | None
        dyn_audit emitter 实例，None 时自动获取全局单例.
    """

    def __init__(
        self,
        ewma_alpha: float = DEFAULT_EWMA_ALPHA,
        slippage_alert_bps: float = DEFAULT_SLIPPAGE_ALERT_BPS,
        cancel_window: int = DEFAULT_CANCEL_WINDOW,
        cancel_rate_alert: float = DEFAULT_CANCEL_RATE_ALERT,
        emitter: Any | None = None,
    ) -> None:
        self._alpha = ewma_alpha
        self._slippage_alert_bps = slippage_alert_bps
        self._cancel_window = cancel_window
        self._cancel_rate_alert = cancel_rate_alert
        self._emitter = emitter

        # 状态
        self._lock = threading.Lock()
        self._slippage_ewma_bps: float = 0.0
        self._slippage_samples: int = 0  # 有效滑点样本数（EWMA 初始化判据）
        self._fill_count: int = 0
        self._order_outcomes: deque[bool] = deque(
            maxlen=cancel_window
        )  # True=filled, False=cancelled
        self._last_alert_ts: float = 0.0
        self._alert_cooldown_sec: float = 60.0  # 告警冷却

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def slippage_ewma_bps(self) -> float:
        """当前滑点 EWMA（bps）."""
        with self._lock:
            return self._slippage_ewma_bps

    @property
    def cancel_rate(self) -> float:
        """当前撤单率（0-1）."""
        with self._lock:
            if not self._order_outcomes:
                return 0.0
            cancelled = sum(1 for x in self._order_outcomes if not x)
            return cancelled / len(self._order_outcomes)

    @property
    def fill_count(self) -> int:
        """累计成交笔数."""
        with self._lock:
            return self._fill_count

    # ── 回调接口 ─────────────────────────────────────────────────

    def on_fill(
        self,
        instrument_id: str,
        side: str,
        limit_price: float,
        fill_price: float,
        quantity: int,
    ) -> None:
        """成交回调：计算滑点并更新 EWMA.

        Parameters
        ----------
        instrument_id : str
            标的 ID.
        side : str
            BUY / SELL.
        limit_price : float
            委托限价（市价单传 0 表示跳过滑点计算）.
        fill_price : float
            实际成交价.
        quantity : int
            成交数量.
        """
        try:
            # R8-G4-K-RELIAB-02：limit_price<=0（市价单/回调未传限价）的成交
            # **不参与** EWMA —— 原实现以 0.0 参与衰减，把真实滑点样本系统性
            # 摊薄（实盘回调恒传 0 时监控恒绿）。跳过 = 不更新 EWMA，只计数。
            slippage_bps: float | None = None
            if limit_price > 0 and fill_price > 0:
                if side.upper() == "BUY":
                    slippage_bps = (fill_price - limit_price) / limit_price * 10000
                else:
                    slippage_bps = (limit_price - fill_price) / limit_price * 10000

            with self._lock:
                self._fill_count += 1
                self._order_outcomes.append(True)
                if slippage_bps is not None:
                    if self._slippage_samples == 0:
                        self._slippage_ewma_bps = slippage_bps
                    else:
                        self._slippage_ewma_bps = (
                            self._alpha * slippage_bps + (1 - self._alpha) * self._slippage_ewma_bps
                        )
                    self._slippage_samples += 1
                current_ewma = self._slippage_ewma_bps

            # 超阈值告警
            if current_ewma > self._slippage_alert_bps:
                self._maybe_alert(
                    "SLIPPAGE_EWMA_HIGH",
                    "WARN",
                    {
                        "instrument_id": instrument_id,
                        "side": side,
                        "slippage_bps": round(slippage_bps, 2) if slippage_bps is not None else 0.0,
                        "ewma_bps": round(current_ewma, 2),
                        "threshold_bps": self._slippage_alert_bps,
                        "fill_count": self._fill_count,
                    },
                )
        except Exception:
            logger.debug("execution_quality on_fill error", exc_info=True)

    def on_cancel(self, instrument_id: str, reason: str = "") -> None:
        """撤单回调：更新撤单率滑动窗口.

        Parameters
        ----------
        instrument_id : str
            标的 ID.
        reason : str
            撤单原因.
        """
        try:
            with self._lock:
                self._order_outcomes.append(False)
                total = len(self._order_outcomes)
                cancelled = sum(1 for x in self._order_outcomes if not x)
                rate = cancelled / total if total > 0 else 0.0

            # 窗口满后才告警（避免启动初期误报）
            if total >= self._cancel_window and rate > self._cancel_rate_alert:
                self._maybe_alert(
                    "CANCEL_RATE_HIGH",
                    "WARN",
                    {
                        "instrument_id": instrument_id,
                        "cancel_rate": round(rate, 4),
                        "threshold": self._cancel_rate_alert,
                        "window": total,
                        "reason": reason[:100],
                    },
                )
        except Exception:
            logger.debug("execution_quality on_cancel error", exc_info=True)

    def on_submit(self, instrument_id: str) -> None:
        """下单回调（可选）：目前仅做计数预留."""

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回当前状态快照（供 metrics/IPC 使用）."""
        with self._lock:
            total = len(self._order_outcomes)
            cancelled = sum(1 for x in self._order_outcomes if not x)
            return {
                "slippage_ewma_bps": round(self._slippage_ewma_bps, 2),
                # B-20 清偿 (2026-09-14): 暴露有效滑点样本数 —— 实盘回调恒传
                # limit_price=0（市价单）时 EWMA 恒 0.0，消费方若无样本数
                # 无法区分「无样本」与「零滑点」，会把恒 0 误读成执行质量优秀。
                # 回滚判据: 删除本键后 test_snapshot_exposes_slippage_samples 必红。
                "slippage_samples": self._slippage_samples,
                "fill_count": self._fill_count,
                "cancel_rate": round(cancelled / total, 4) if total > 0 else 0.0,
                "window_size": total,
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _maybe_alert(self, event: str, severity: str, payload: dict) -> None:
        """带冷却的告警发射."""
        now = time.time()
        with self._lock:
            if now - self._last_alert_ts < self._alert_cooldown_sec:
                return
            self._last_alert_ts = now

        try:
            emitter = self._emitter
            if emitter is None:
                from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter

                emitter = get_dyn_audit_emitter()
                self._emitter = emitter

            from my_trader_pkg.common.dyn_audit import CAT_EXEC_QUALITY

            emitter.emit(category=CAT_EXEC_QUALITY, event=event, severity=severity, payload=payload)
        except Exception:
            logger.debug("execution_quality alert emit failed", exc_info=True)


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_monitor: ExecutionQualityMonitor | None = None
_global_lock = threading.Lock()


def get_execution_quality_monitor(**kwargs: Any) -> ExecutionQualityMonitor:
    """获取全局 ExecutionQualityMonitor 单例."""
    global _global_monitor
    if _global_monitor is None:
        with _global_lock:
            if _global_monitor is None:
                _global_monitor = ExecutionQualityMonitor(**kwargs)
    return _global_monitor


def reset_execution_quality_monitor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_monitor
    with _global_lock:
        _global_monitor = None


__all__ = [
    "DEFAULT_CANCEL_RATE_ALERT",
    "DEFAULT_CANCEL_WINDOW",
    "DEFAULT_EWMA_ALPHA",
    "DEFAULT_SLIPPAGE_ALERT_BPS",
    "ExecutionQualityMonitor",
    "get_execution_quality_monitor",
    "reset_execution_quality_monitor_for_tests",
]
