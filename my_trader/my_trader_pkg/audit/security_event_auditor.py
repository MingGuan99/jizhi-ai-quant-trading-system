"""B22 安全事件审计模块.

统一收集安全相关事件并发射 CAT_SECURITY 审计事件：
- 认证失败（登录密码错误、JWT 过期/无效）
- IPC 越权访问（peer_auth 拒绝）
- 非白名单进程接入
- 权限提升尝试
- 暴力破解检测（短时间多次认证失败）

设计原则：
- 被动接收式（各模块调用 report_* 方法），不主动探测
- 暴力破解检测：滑动窗口计数，超阈值升级为 CRITICAL
- fail-safe：emit 异常仅 debug 日志
- 脱敏：不记录密码/token 原文
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from typing import Any

logger = logging.getLogger("hx.security_audit")

# 默认参数
_DEFAULT_BRUTE_FORCE_WINDOW_SEC = 60.0
_DEFAULT_BRUTE_FORCE_THRESHOLD = 5


class SecurityEventAuditor:
    """安全事件审计器.

    Parameters
    ----------
    emitter : object | None
        DynAuditEmitter 实例.
    brute_force_window_sec : float
        暴力破解检测窗口（秒）.
    brute_force_threshold : int
        窗口内认证失败次数阈值.
    """

    def __init__(
        self,
        emitter: Any | None = None,
        *,
        brute_force_window_sec: float = _DEFAULT_BRUTE_FORCE_WINDOW_SEC,
        brute_force_threshold: int = _DEFAULT_BRUTE_FORCE_THRESHOLD,
    ) -> None:
        self._emitter = emitter
        self._bf_window = brute_force_window_sec
        self._bf_threshold = brute_force_threshold

        self._lock = threading.Lock()
        self._auth_failures: deque[float] = deque(maxlen=100)
        self._event_count: int = 0
        self._brute_force_alerted: bool = False

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def event_count(self) -> int:
        """累计安全事件数."""
        return self._event_count

    # ── 报告接口 ─────────────────────────────────────────────────

    def report_auth_failure(self, source: str = "", username: str = "", reason: str = "") -> None:
        """报告认证失败事件.

        Parameters
        ----------
        source : str
            来源（web_login / ipc / api）.
        username : str
            尝试的用户名.
        reason : str
            失败原因.
        """
        with self._lock:
            self._event_count += 1
            now = time.time()
            self._auth_failures.append(now)
            # 暴力破解检测
            self._check_brute_force(now)

        self._emit(
            "AUTH_FAILURE",
            "WARN",
            {"source": source, "username": username, "reason": reason},
        )

    def report_jwt_event(
        self, event_type: str = "expired", username: str = "", detail: str = ""
    ) -> None:
        """报告 JWT 相关事件.

        Parameters
        ----------
        event_type : str
            事件类型（expired / invalid / revoked）.
        username : str
            关联用户.
        detail : str
            详情.
        """
        with self._lock:
            self._event_count += 1

        severity = "WARN" if event_type == "expired" else "ERROR"
        self._emit(
            "JWT_EVENT",
            severity,
            {"event_type": event_type, "username": username, "detail": detail},
        )

    def report_ipc_violation(self, peer: str = "", command: str = "", reason: str = "") -> None:
        """报告 IPC 越权访问.

        Parameters
        ----------
        peer : str
            对端标识.
        command : str
            被拒绝的命令.
        reason : str
            拒绝原因.
        """
        with self._lock:
            self._event_count += 1

        self._emit(
            "IPC_VIOLATION",
            "ERROR",
            {"peer": peer, "command": command, "reason": reason},
        )

    def report_unauthorized_access(
        self, resource: str = "", accessor: str = "", detail: str = ""
    ) -> None:
        """报告非授权访问尝试.

        Parameters
        ----------
        resource : str
            被访问的资源.
        accessor : str
            访问者标识.
        detail : str
            详情.
        """
        with self._lock:
            self._event_count += 1

        self._emit(
            "UNAUTHORIZED_ACCESS",
            "ERROR",
            {"resource": resource, "accessor": accessor, "detail": detail},
        )

    def report_live_trade_submit(
        self,
        instrument: str = "",
        side: str = "",
        qty: int = 0,
        price: float = 0.0,
        detail: str = "",
    ) -> None:
        """报告真实资金下单发生（R5-01, 2026-09-20）.

        仅在 ``MT_LIVE_TRADING_ALLOW``/``XTQUANT_ALLOW_LIVE_TRADING`` 闸开启的
        真实提交路径调用；dry-run（闸关闭）是日常链路，不上报（防噪声洪水）。
        severity=INFO：动作本身在授权内，留痕目的是「真实资金动作可追溯」。

        Parameters
        ----------
        instrument : str
            标的 ID.
        side : str
            BUY / SELL.
        qty : int
            委托数量.
        price : float
            委托价格（市价为 0.0）.
        detail : str
            附加详情.
        """
        with self._lock:
            self._event_count += 1

        self._emit(
            "LIVE_TRADE_SUBMIT",
            "INFO",
            {
                "instrument": instrument,
                "side": side,
                "qty": qty,
                "price": price,
                "detail": detail,
            },
        )

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回状态快照."""
        with self._lock:
            now = time.time()
            recent = sum(1 for t in self._auth_failures if now - t < self._bf_window)
            return {
                "event_count": self._event_count,
                "recent_auth_failures": recent,
                "brute_force_threshold": self._bf_threshold,
                "brute_force_alerted": self._brute_force_alerted,
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _check_brute_force(self, now: float) -> None:
        """检测暴力破解（调用方必须持有 _lock）."""
        window_start = now - self._bf_window
        recent = sum(1 for t in self._auth_failures if t >= window_start)
        if recent >= self._bf_threshold and not self._brute_force_alerted:
            self._brute_force_alerted = True
            self._emit(
                "BRUTE_FORCE_DETECTED",
                "CRITICAL",
                {
                    "failure_count": recent,
                    "window_sec": self._bf_window,
                    "threshold": self._bf_threshold,
                },
            )
        elif recent < self._bf_threshold:
            self._brute_force_alerted = False

    def _emit(self, event: str, severity: str, payload: dict) -> None:
        """发射安全事件（fail-safe）."""
        if self._emitter is not None:
            try:
                self._emitter.emit(
                    category="SECURITY",
                    event=event,
                    severity=severity,
                    payload=payload,
                )
            except Exception:
                logger.debug("security_audit emit error", exc_info=True)


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_auditor: SecurityEventAuditor | None = None
_global_lock = threading.Lock()


def get_security_event_auditor(**kwargs: Any) -> SecurityEventAuditor:
    """获取全局 SecurityEventAuditor 单例."""
    global _global_auditor
    if _global_auditor is None:
        with _global_lock:
            if _global_auditor is None:
                _global_auditor = SecurityEventAuditor(**kwargs)
    return _global_auditor


def reset_security_event_auditor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_auditor
    with _global_lock:
        _global_auditor = None


__all__ = [
    "SecurityEventAuditor",
    "get_security_event_auditor",
    "reset_security_event_auditor_for_tests",
]
