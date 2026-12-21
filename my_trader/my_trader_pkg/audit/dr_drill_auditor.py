"""B23 灾备演练审计模块.

记录灾备/故障恢复事件并发射 CAT_DR_DRILL 审计事件：
- 主备切换（failover）
- IPC 断连与重连
- 数据恢复（WAL replay / backup restore）
- 恢复时间度量（RTO 跟踪）

设计原则：
- 事件对模式：begin_event() → end_event()，自动计算恢复耗时
- 超时未关闭的事件自动标记为 TIMEOUT
- fail-safe：emit 异常仅 debug 日志
- 支持并发多个恢复事件（以 event_id 区分）
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from typing import Any

logger = logging.getLogger("hx.dr_drill_audit")

# 默认参数
_DEFAULT_RTO_WARN_SEC = 30.0  # RTO 超此值告警
_DEFAULT_RTO_CRITICAL_SEC = 120.0  # RTO 超此值 CRITICAL


class DRDrillAuditor:
    """灾备演练审计器.

    Parameters
    ----------
    emitter : object | None
        DynAuditEmitter 实例.
    rto_warn_sec : float
        RTO 警告阈值（秒）.
    rto_critical_sec : float
        RTO 严重阈值（秒）.
    """

    def __init__(
        self,
        emitter: Any | None = None,
        *,
        rto_warn_sec: float = _DEFAULT_RTO_WARN_SEC,
        rto_critical_sec: float = _DEFAULT_RTO_CRITICAL_SEC,
    ) -> None:
        self._emitter = emitter
        self._rto_warn = rto_warn_sec
        self._rto_critical = rto_critical_sec

        self._lock = threading.Lock()
        self._active_events: dict[str, dict[str, Any]] = {}
        self._completed_count: int = 0
        self._timeout_count: int = 0
        self._total_recovery_sec: float = 0.0

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def completed_count(self) -> int:
        """累计完成的恢复事件数."""
        return self._completed_count

    @property
    def timeout_count(self) -> int:
        """累计超时未关闭（被收割为 TIMEOUT）的事件数（AUD-07）."""
        return self._timeout_count

    @property
    def active_count(self) -> int:
        """当前进行中的恢复事件数."""
        with self._lock:
            return len(self._active_events)

    @property
    def avg_recovery_sec(self) -> float:
        """平均恢复时间（秒）."""
        with self._lock:
            if self._completed_count == 0:
                return 0.0
            return self._total_recovery_sec / self._completed_count

    # ── 事件对接口 ───────────────────────────────────────────────

    def begin_event(self, event_type: str, detail: str = "") -> str:
        """开始一个恢复事件.

        Parameters
        ----------
        event_type : str
            事件类型（failover / ipc_reconnect / data_restore / dr_drill）.
        detail : str
            附加描述.

        Returns
        -------
        str
            event_id，用于 end_event 配对.
        """
        event_id = uuid.uuid4().hex[:12]
        start_ts = time.time()

        with self._lock:
            self._active_events[event_id] = {
                "event_type": event_type,
                "detail": detail,
                "start_ts": start_ts,
            }

        self._emit(
            "RECOVERY_BEGIN",
            "WARN",
            {
                "event_id": event_id,
                "event_type": event_type,
                "detail": detail,
            },
        )
        return event_id

    def end_event(self, event_id: str, success: bool = True, detail: str = "") -> float | None:
        """结束一个恢复事件.

        Parameters
        ----------
        event_id : str
            begin_event 返回的 ID.
        success : bool
            恢复是否成功.
        detail : str
            结果描述.

        Returns
        -------
        float | None
            恢复耗时（秒），event_id 无效时返回 None.
        """
        with self._lock:
            info = self._active_events.pop(event_id, None)
            if info is None:
                return None
            self._completed_count += 1
            elapsed = time.time() - info["start_ts"]
            self._total_recovery_sec += elapsed

        # 根据耗时和成功与否决定严重度
        if not success or elapsed > self._rto_critical:
            severity = "CRITICAL"
        elif elapsed > self._rto_warn:
            severity = "ERROR"
        else:
            severity = "INFO"

        self._emit(
            "RECOVERY_END",
            severity,
            {
                "event_id": event_id,
                "event_type": info["event_type"],
                "success": success,
                "recovery_sec": round(elapsed, 2),
                "rto_warn_sec": self._rto_warn,
                "rto_critical_sec": self._rto_critical,
                "detail": detail,
            },
        )
        return elapsed

    # ── 快捷方法 ─────────────────────────────────────────────────

    def record_failover(self, from_node: str = "", to_node: str = "", success: bool = True) -> None:
        """记录一次主备切换（即时事件，非事件对）."""
        self._emit(
            "FAILOVER",
            "INFO" if success else "CRITICAL",
            {"from_node": from_node, "to_node": to_node, "success": success},
        )

    def record_ipc_reconnect(
        self, peer: str = "", downtime_sec: float = 0.0, success: bool = True
    ) -> None:
        """记录 IPC 重连事件."""
        severity = "INFO" if success and downtime_sec < self._rto_warn else "ERROR"
        self._emit(
            "IPC_RECONNECT",
            severity,
            {"peer": peer, "downtime_sec": round(downtime_sec, 2), "success": success},
        )

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回状态快照（顺带收割超时事件，见 ``reap_timeouts``）。"""
        timed_out = self.reap_timeouts()
        with self._lock:
            avg = (
                self._total_recovery_sec / self._completed_count
                if self._completed_count > 0
                else 0.0
            )
            return {
                "completed_count": self._completed_count,
                "timeout_count": self._timeout_count,
                "active_count": len(self._active_events),
                "avg_recovery_sec": round(avg, 2),
                "rto_warn_sec": self._rto_warn,
                "rto_critical_sec": self._rto_critical,
                "reaped_timeouts": len(timed_out),
            }

    def reap_timeouts(self) -> list[dict[str, Any]]:
        """AUD-07：把滞留超过 ``rto_critical`` 的未关闭事件收割为 TIMEOUT。

        docstring 自模块建立即承诺「超时未关闭的事件自动标记为 TIMEOUT」但从未
        实现 —— begin 后永不 end 的事件永久滞留 ``_active_events``（内存缓慢
        泄漏 + RTO 漏报）。收割：发射 ``RECOVERY_TIMEOUT``（CRITICAL）后移出
        活动表；调用点 = ``snapshot()``（观测即收割）。

        IND-05 (独立审计 #6874)：超时**只**计 ``timeout_count``，不进
        ``completed_count``、也不进 ``_total_recovery_sec`` —— 超时不是「完成」，
        双计会让 DR 报告的完成数虚高，而把 ≥rto_critical 的滞留时长混进
        ``avg_recovery_sec`` 会让核心 RTO 指标被最坏样本系统性拉高。
        滞留时长随收割载荷的 ``open_sec`` 单独留痕，归因不丢。
        """
        now = time.time()
        with self._lock:
            expired_ids = [
                eid
                for eid, info in self._active_events.items()
                if now - info["start_ts"] > self._rto_critical
            ]
            reaped: list[dict[str, Any]] = []
            for eid in expired_ids:
                info = self._active_events.pop(eid)
                self._timeout_count += 1
                elapsed = now - info["start_ts"]
                reaped.append(
                    {
                        "event_id": eid,
                        "event_type": info["event_type"],
                        "detail": info["detail"],
                        "open_sec": round(elapsed, 2),
                        "rto_critical_sec": self._rto_critical,
                    }
                )
        # 锁外发射（与 begin/end 同型；emit 不回入本对象锁）
        for payload in reaped:
            self._emit("RECOVERY_TIMEOUT", "CRITICAL", payload)
        return reaped

    # ── 内部 ─────────────────────────────────────────────────────

    def _emit(self, event: str, severity: str, payload: dict) -> None:
        """发射 DR 事件（fail-safe）."""
        if self._emitter is not None:
            try:
                self._emitter.emit(
                    category="DR_DRILL",
                    event=event,
                    severity=severity,
                    payload=payload,
                )
            except Exception:
                logger.debug("dr_drill_audit emit error", exc_info=True)


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_auditor: DRDrillAuditor | None = None
_global_lock = threading.Lock()


def get_dr_drill_auditor(**kwargs: Any) -> DRDrillAuditor:
    """获取全局 DRDrillAuditor 单例."""
    global _global_auditor
    if _global_auditor is None:
        with _global_lock:
            if _global_auditor is None:
                _global_auditor = DRDrillAuditor(**kwargs)
    return _global_auditor


def reset_dr_drill_auditor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_auditor
    with _global_lock:
        _global_auditor = None


__all__ = [
    "DRDrillAuditor",
    "get_dr_drill_auditor",
    "reset_dr_drill_auditor_for_tests",
]
