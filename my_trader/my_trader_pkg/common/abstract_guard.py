"""风控守卫抽象基类（D-05 收敛, 2026-05-07；C-19 修复, 2026-05-08）

封装 ``daily_loss_guard.py`` / ``sector_exposure_guard.py`` /
``restricted_list.py`` 等风控模块的通用模式：

  - 线程安全 (``threading.Lock``)
  - 统一日志 (``logging.getLogger("hx.<guard_name>")``)
  - 配置订阅 (``ConfigManager.subscribe``)
  - 审计记录样板 (``_audit``)
  - 标准化检查接口 (``check`` → ``GuardResult``)

子类只需实现 ``_do_check()`` 返回 ``GuardResult``.

.. versionchanged:: 2026-05-08 C-19
    导入路径从 ``config_manager`` 改为 ``configs``，遵循权威源规范。
"""

from __future__ import annotations

import logging
import threading
import time
from abc import ABC, abstractmethod
from typing import Any

# C-19 修复：使用 configs 权威源而非 config_manager 兼容层
# B-13 修复 (2026-06-10): 改为惰性导入, 消除 common → configs → common 循环依赖
# (原为顶层 `from configs import get_config`; 现于 __init__ 内按需导入).
from my_trader_pkg.common.guard_result import GuardResult

# 守卫审计共享 InMemoryAuditLog 单例:每次 _audit 新建实例会在函数返回后被 GC,
# 内存环形记录与"持久化"宣称双双落空(审计修复 2026-06-11)。
_guard_audit_log: Any = None
_guard_audit_log_lock = threading.Lock()


def _get_guard_audit_log() -> Any:
    global _guard_audit_log
    if _guard_audit_log is None:
        with _guard_audit_log_lock:
            if _guard_audit_log is None:
                from my_trader_pkg.common.audit import InMemoryAuditLog

                _guard_audit_log = InMemoryAuditLog()
    return _guard_audit_log


class AbstractGuard(ABC):
    """风控守卫抽象基类.

    Attributes
    ----------
    _guard_name : str
        守卫名称，用于日志/审计/GuardResult.guard_name.
    _cfg : ConfigManager
        配置管理器单例引用.
    _lock : threading.RLock
        线程安全锁，子类共享此锁.

    Notes
    -----
    D-12 收敛 (2026-05-09): _lock 改为 RLock — 继承类的 _do_check 常需要
    复用既有的 ``with self._lock`` 受保护方法（如 ``check_can_open``,
    ``_compute_metrics``）；普通 Lock 在 ``check() → _do_check() → 受保护
    方法`` 链路中会死锁。RLock 同线程可重入, Lock 行为是 RLock 的子集，
    对仅作互斥用途的现有 sub-guard 无副作用。
    """

    _guard_name: str = "AbstractGuard"

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # B-13 修复 (2026-06-10): 惰性导入消除 common → configs → common 循环依赖.
        from my_trader_pkg.configs import get_config as _get_config

        self._cfg = _get_config()
        self._logger = logging.getLogger(f"hx.{self._guard_name}")

    # ── 标准检查接口 ─────────────────────────────────────────────

    def check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """线程安全的风控检查入口.

        自动加锁，委托 ``_do_check``，保证并发安全.
        """
        with self._lock:
            return self._do_check(*args, **kwargs)

    @abstractmethod
    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """由子类实现的检查逻辑.调用时已持有 ``self._lock``."""
        ...

    # ── 审计 ─────────────────────────────────────────────────────

    def _audit(self, action: str, details: dict[str, Any] | None = None) -> None:
        """写入风控守卫审计日志 (INFO level) 并持久化到 InMemoryAuditLog.

        Parameters
        ----------
        action : str
            操作描述.
        details : dict, optional
            附加上下文信息.
        """
        extra: dict[str, Any] = {
            "guard": self._guard_name,
            "ts": time.time(),
        }
        if details:
            extra.update(details)
        self._logger.info("AUDIT: %s | %s", action, extra)

        # 记录到模块级共享 InMemoryAuditLog(内存环形可查;MT_AUDIT_RISK_AUDIT_PERSIST=1 时落盘)
        try:
            _get_guard_audit_log().record(
                level="INFO",
                instrument_id=extra.get("instrument_id", ""),
                messages=[f"AUDIT: {action}"],
                **{k: v for k, v in extra.items() if k != "instrument_id"},
            )
        except Exception:
            self._logger.warning("审计日志写入失败: action=%s", action, exc_info=True)

        # B4 动态审计双写：同步发 dyn_audit GUARD_AUDIT 事件（断点 9 修复）
        try:
            from my_trader_pkg.common.dyn_audit import CAT_RISK, SEV_WARN, get_dyn_audit_emitter

            get_dyn_audit_emitter().emit(
                category=CAT_RISK,
                event="GUARD_AUDIT",
                severity=SEV_WARN
                if "VIOLATION" in action.upper() or "BREACH" in action.upper()
                else "INFO",
                payload={"guard": self._guard_name, "action": action, **(details or {})},
            )
        except Exception:
            # dyn_audit 故障不阻塞守卫主路径 —— 语义不变, 但**必须留痕**:
            # 第三批(2026-09-18): 原为 `pass`(零留痕), 而本函数上方同类失败
            # (:123 审计日志写入) 已是 warning ⇒ 留痕不一致。dyn_audit 断链意味着
            # 守卫动作未进动态审计流, 运维需知晓。
            self._logger.warning(
                "dyn_audit GUARD_AUDIT 双写失败(不阻塞主路径): action=%s",
                action,
                exc_info=True,
            )

    # ── 配置订阅助手 ─────────────────────────────────────────────

    def _subscribe_config(self, key: str, on_change: Any) -> None:
        """订阅配置变更，自动注册回调.

        等价于 ``self._cfg.subscribe(key, on_change)``.
        """
        self._cfg.subscribe(key, on_change)

    # ── 便捷工厂 ─────────────────────────────────────────────────

    @staticmethod
    def _allow(guard_name: str = "", details: dict[str, Any] | None = None) -> GuardResult:
        return GuardResult.allow(guard_name=guard_name, details=details)

    @staticmethod
    def _deny(
        reason: str,
        guard_name: str = "",
        severity: str = "violation",
        details: dict[str, Any] | None = None,
    ) -> GuardResult:
        return GuardResult.deny(
            reason=reason, guard_name=guard_name, severity=severity, details=details
        )

    @staticmethod
    def _warn(
        reason: str, guard_name: str = "", details: dict[str, Any] | None = None
    ) -> GuardResult:
        return GuardResult.warn(reason=reason, guard_name=guard_name, details=details)


__all__ = ["AbstractGuard"]
