"""进程级交易急停标志 (B-3, 2026-06-19).

紧急停止(``ipc_handlers.risk_handler.on_emergency_stop`` / 日亏·回撤熔断
``_trigger_emergency_stop``)触发后置位; 下单热路径读取并 **fail-closed 拒绝新单** ——
在"撤单 + 停策略"之外提供一道**常驻拦截**, 防止急停后仍有路径(未停的策略 /
恢复流程 / 带外脚本)把新单发到柜台.

设计要点
--------
- **与 ``kill_switch_enabled`` 配置项严格区分**: 后者默认 ``True`` 表示"急停功能
  *已启用*"(非"已击杀"), **不可**直读作拦截条件(否则默认拦死所有真单).
  本模块是运行时 *状态* 标志, **默认 ``False``(未急停)**.
- **进程级、非持久化**: 标志存于进程内存, 引擎重启自动清零(恢复可交易)——
  与"急停后运维确认根因再重启"的运维流程一致, 不会因标志残留永久卡死.
- 线程安全(``threading.Lock``), 供 NT 事件 loop 线程 / SPI 回调线程并发读写.
- 手动恢复: ``resume_trading()`` 供运维确认后清除急停态.
"""

from __future__ import annotations

import logging
import threading

logger = logging.getLogger(__name__)

_lock = threading.Lock()
_halted = False
_reason = ""


def halt_trading(reason: str = "emergency_stop") -> None:
    """置位急停: 之后下单热路径一律拒绝新单.

    幂等; 多次调用以最新 reason 为准.
    """
    global _halted, _reason
    with _lock:
        already = _halted
        _halted = True
        _reason = reason or "emergency_stop"
        resolved_reason = _reason
    if not already:
        # ENG-210：打解析后的 fallback reason, 而非原始入参（halt_trading("") 时
        # 存储值为 "emergency_stop" 但旧实现日志打空 reason, 审计溯源误导）。
        logger.warning(
            "[trading_halt] 交易已急停, 新单将被 fail-closed 拒绝: reason=%s", resolved_reason
        )


def resume_trading() -> None:
    """清除急停态(运维确认根因已解决后调用)."""
    global _halted, _reason
    with _lock:
        was = _halted
        _halted = False
        _reason = ""
    if was:
        logger.warning("[trading_halt] 交易急停已解除, 恢复正常下单")


def resume_trading_if_reason(expected_reason: str) -> bool:
    """条件式清除急停态（CAS）：锁内比较原因后清除。

    BS-F03 复核轮（20260929）：在线恢复通道的「读急停态 → 校验确认 → 清除」必须
    原子。旧实现在 handler 里分两步（``is_trading_halted`` 与 ``resume_trading``），
    两步之间若落地**新的**急停（日亏/回撤自动熔断、另一路急停、SPI 回调线程），
    旧恢复会把新急停静默清掉 —— 违反 SPEC BS-I10「旧恢复任务不得覆盖其开始后
    产生的新急停」。本函数读-比较-清除全程持同一把锁，原因已变则**不动**急停态。

    Returns
    -------
    bool
        True = 本次清除成功；False = 当前未急停，或急停原因已变（急停态保持不动）。
    """
    global _halted, _reason
    wanted = (expected_reason or "").strip()
    with _lock:
        if not _halted or _reason.strip() != wanted:
            return False
        _halted = False
        _reason = ""
    logger.warning("[trading_halt] 交易急停已解除, 恢复正常下单")
    return True


def is_trading_halted() -> tuple[bool, str]:
    """返回 ``(是否急停, 原因)``. 下单热路径调用; 急停时拒单."""
    with _lock:
        return _halted, _reason


__all__ = ["halt_trading", "is_trading_halted", "resume_trading", "resume_trading_if_reason"]
