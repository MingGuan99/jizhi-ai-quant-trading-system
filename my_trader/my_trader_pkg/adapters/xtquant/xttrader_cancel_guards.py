"""xtquant 撤单前置守卫（P0 移植，2026-08-11）.

对齐华鑫 ``adapters/huaxin/cancel_phases.cancel_pre_checks`` 与
``execution_sender.acquire_cancel_slot / revert_cancel_slot`` 的安全语义：

  live 门控（_cancel_order 既有）→ uncertain 拦截 → 撤单时段（N-05 fail-closed）
  → 集合竞价禁撤（9:20-9:25）→ 熔断器 → 撤单频率/日限额原子预扣 → 连接（既有）

设计约束：
- 总开关 ``_cancel_guard_enabled``（生产 ``XtQuantLiveExecClient.__init__`` 置
  True）；stub/测试客户端缺省 False，避免把「交易时段」等真实时钟依赖引入
  既有测试语义。
- 限速预扣语义与华鑫一致：同一临界区内 check + 预扣；柜台拒绝/超时/异常时
  ``revert_xtquant_cancel_slot`` 回退，监管口径与柜台视角一致。
- 所有子检查均防御式 getattr：组件缺失时按华鑫对应路径的 fail-closed 语义处理，
  绝不因新守卫把存量 stub 客户端打成 deny。
  例外（有意为之）：``acquire_xtquant_cancel_slot`` 的限速锁缺失时返回 0.0 哨兵
  （放行不计数），供未跑 __init__ 的 stub 客户端走通既有测试语义 —— 生产
  ``XtQuantLiveExecClient.__init__`` 恒置锁，该分支只出现在测试桩。
"""

from __future__ import annotations

import contextlib
import logging
from typing import Any

logger = logging.getLogger(__name__)


def _cn_day_of(wall_sec: float) -> str:
    """epoch 秒 → CN 日历日 YYYYMMDD（XT-20 日限重置判据）.

    异常时不得用 ``wall_sec`` 原值当当日键（每秒变化会把日限额重置掉，
    KRELIAB-12）。回退到 UTC 日桶；连 wall_sec 都不可用则用稳定哨兵，
    限额继续累计、不重置。
    """
    try:
        from datetime import datetime as _dt

        from my_trader_pkg.common.tz_utils import CN_TZ

        return _dt.fromtimestamp(float(wall_sec), tz=CN_TZ).strftime("%Y%m%d")
    except Exception:
        try:
            return f"utc-{int(float(wall_sec)) // 86400}"
        except Exception:
            return "tz-unavailable"


def acquire_xtquant_cancel_slot(client: Any) -> float | None:
    """撤单 check + 预扣原子化（对齐华鑫 N-01/R-01/BUG-001 修复）.

    返回预扣时间戳（用于精确回退）；None 表示限流/限额拒绝。
    未初始化（测试桩无 ``_cancel_rate_lock``）→ 放行且不计数（0.0 哨兵）。
    """
    from my_trader_pkg.common.clock import clock

    lock = getattr(client, "_cancel_rate_lock", None)
    if lock is None:
        return 0.0
    now = clock.monotonic_sec()
    with lock:
        # 跨日重置（XT-20 2026-08-16：按 CN 日历日重置，非滚动 86400s 窗口 ——
        # 旧实现 T 日 15:30 后启动的进程 reset_ts=T15:30，T+1 全天交易时段 < 24h
        # 不重置，日限已达时整天 fail-closed 拒撤，与「日」限额自然语义不符）。
        _today = _cn_day_of(clock.wall_sec())
        if _today != getattr(client, "_daily_cancel_reset_day", ""):
            client._daily_cancel_count = 0
            client._daily_cancel_reset_ts = clock.wall_sec()
            client._daily_cancel_reset_day = _today
        # 日限额硬控
        if client._daily_cancel_count >= client._daily_cancel_limit:
            logger.error(
                "[N-01] xtquant 撤单日限额已达: %s/%s, 拒绝撤单",
                client._daily_cancel_count,
                client._daily_cancel_limit,
            )
            return None
        # 滑窗清理 + rate 限额 + 最小间隔
        while (
            client._cancel_timestamps
            and now - client._cancel_timestamps[0] > client._cancel_rate_window
        ):
            client._cancel_timestamps.popleft()
        if len(client._cancel_timestamps) >= client._cancel_rate_limit:
            return None
        if (
            client._last_cancel_time > 0
            and now - client._last_cancel_time < client._cancel_min_interval
        ):
            return None
        client._cancel_timestamps.append(now)
        client._last_cancel_time = now
        client._daily_cancel_count += 1
        return now


def revert_xtquant_cancel_slot(
    client: Any,
    reason: str,
    *,
    acquired_ts: float | None = None,
) -> None:
    """撤单失败时回退预扣计数（对齐华鑫 revert_cancel_slot）."""
    lock = getattr(client, "_cancel_rate_lock", None)
    if lock is None or acquired_ts is None:
        return
    with lock:
        try:
            client._cancel_timestamps.remove(acquired_ts)
        except ValueError:
            logger.debug(
                "[N-01] revert_xtquant_cancel_slot: 时间戳 %.6f 不在队列中（可能已被滑窗清理）",
                acquired_ts,
            )
        if client._daily_cancel_count > 0:
            client._daily_cancel_count -= 1
    logger.warning("[N-01] xtquant 撤单失败，回退 cancel_slot 预扣: %s", reason)


def xtquant_is_auction_no_cancel(instrument_id: Any) -> bool:
    """集合竞价不可撤单时段判定（venue-agnostic，9:20-9:25 监管硬规则）."""
    from my_trader_pkg.market.trading_session import SessionPhase, current_phase

    try:
        if current_phase() == SessionPhase.OPEN_FREEZE:
            return True
    except Exception as _phase_e:
        logger.debug("xtquant 竞价禁撤 current_phase 不可用, 回退时钟窗口: %s", _phase_e)
    from my_trader_pkg.common.clock import clock

    try:
        ns = clock.wall_ns()
    except Exception:
        # DQ-2 (SED 移交缺陷 2026-08-17): 时钟不可读时 fail-closed 禁撤 —— 旧实现
        # return False 放行（fail-open），本函数经 __all__ 公开导出，独立调用时
        # 竞价禁撤守卫形同虚设。
        logger.warning("xtquant 竞价禁撤守卫时钟不可读, fail-closed 禁撤")
        return True
    day_seconds: int = ((ns // 1_000_000_000) + 8 * 3600) % 86400
    return 9 * 3600 + 20 * 60 <= day_seconds < 9 * 3600 + 25 * 60


def xtquant_cancel_pre_checks(
    client: Any,
    *,
    client_order_id: Any,
    strategy_id: Any,
    instrument_id: Any,
    ts_init: int,
    consume_circuit: bool = True,
) -> tuple[bool, str]:
    """撤单前置守卫链（对齐华鑫 cancel_pre_checks 的 uncertain/时段/竞价/熔断）.

    返回 ``(True, "")`` 通过；``(False, reason)`` 已拦截（调用方应发
    ``generate_order_cancel_rejected`` 并 return）。限速不在此处预扣，
    由调用方在 SDK RPC 前 ``acquire_xtquant_cancel_slot``（失败可精确回退）。
    """
    # 1. uncertain 状态拦截（S-08 配套）
    # R2-R1-KBUG-01：与下单门控同口径先 TTL 逐出，过期占位不得永久锁死撤单。
    # 未过期条目仍 fail-closed 拒撤（映射存在也不放行，由表征测试钉死）。
    reg = getattr(client, "_uncertain_orders", None)
    if reg is not None:
        try:
            evict = getattr(reg, "evict_expired", None)
            if callable(evict):
                from my_trader_pkg.common.clock import clock

                evict(clock.wall_ns())
        except Exception as _ev_e:
            logger.debug("xtquant uncertain TTL 逐出异常（继续做 membership 判定）: %s", _ev_e)
        try:
            if str(client_order_id) in reg:
                return False, "订单状态未对账（uncertain），暂不可撤单"
        except Exception as _uc_e:
            # XT-22 (2026-08-16): 检查异常必须 fail-closed 拒撤 —— 对齐下单侧
            # uncertain gate 口径（查询异常返回 (True, reason) 拒新单）；撤单虽是
            # 降险操作，但状态未知时撤单可能与恢复流程竞态。
            logger.warning("xtquant uncertain 拦截检查异常，fail-closed 拒撤: %s", _uc_e)
            return False, f"uncertain 登记簿查询异常 (fail-closed 拒撤): {_uc_e}"

    # 2. 撤单时段（N-05 fail-closed）
    try:
        from my_trader_pkg.adapters.common.order_validators import validate_cancel_session

        passed, reason = validate_cancel_session()
    except Exception as e:
        logger.critical("xtquant validate_cancel_session 异常 (N-05 fail-closed): %s", e)
        return False, f"撤单时段校验不可用 (N-05): {e}"
    if not passed:
        return False, str(reason)

    # 3. 集合竞价不可撤单（9:20-9:25 监管硬规则）
    if instrument_id is not None and xtquant_is_auction_no_cancel(instrument_id):
        return False, (f"集合竞价不可撤单时段 (9:20-9:25)，标的 {instrument_id} 处于竞价阶段")

    # 4. 熔断器：默认 consume=True（便捷路径旧契约 try_acquire）；
    # NT _cancel_order 传 False 只窥视，配额改到发 RPC 前 acquire_xtquant_cancel_circuit。
    blocked, cb_reason = _xtquant_cancel_cb_check(client, batch=False, consume=consume_circuit)
    if blocked:
        return False, cb_reason
    return True, ""


def _xtquant_cancel_cb_check(client: Any, *, batch: bool, consume: bool) -> tuple[bool, str]:
    """撤单守卫熔断检查.

    ``consume=True``：走 ``try_acquire``（默认，保持便捷撤单/改单旧门槛）。
    ``consume=False``：真实 ``CircuitBreaker`` 只 ``is_open()`` 窥视，不取探测配额。
    """
    cb = getattr(client, "_circuit_breaker", None)
    if cb is None:
        return False, ""
    action = "拒绝批量撤单" if batch else "拒绝撤单"
    try:
        if consume:
            if not cb.try_acquire():
                return True, f"熔断器开启(state={getattr(cb, 'state', 'UNKNOWN')})，{action}"
            return False, ""
        from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker

        if isinstance(cb, CircuitBreaker):
            if cb.is_open():
                return True, f"熔断器开启(state={cb.state})，{action}"
            return False, ""
        # duck-type 熔断器 (非 CircuitBreaker 子类): peek 只用 is_open() 窥视,
        # 不得 try_acquire 消耗探测配额 (24h 审计 20260825) —— 否则每次撤单
        # peek+acquire 双扣, half_open_max_attempts 两次撤单即耗尽。无 is_open
        # 可窥视时放行 peek: 真正的消耗闸在 acquire_xtquant_cancel_circuit,
        # RPC 前仍会被兜底拦截。
        is_open = getattr(cb, "is_open", None)
        if callable(is_open) and is_open():
            return True, f"熔断器开启(state={getattr(cb, 'state', 'UNKNOWN')})，{action}"
        return False, ""
    except Exception as e:
        logger.critical("xtquant 撤单熔断器检查异常 (fail-closed): %s", e)
        return True, f"熔断器检查异常，{action}: {e}"


def acquire_xtquant_cancel_circuit(client: Any) -> tuple[bool, str]:
    """发柜台撤单 RPC 前取熔断探测名额（与 peek 成对）.

    返回 ``(True, "")`` 放行；``(False, reason)`` 应拒撤并回退 cancel_slot。
    """
    cb = getattr(client, "_circuit_breaker", None)
    if cb is None:
        return True, ""
    try:
        if not cb.try_acquire():
            return False, f"熔断器开启(state={getattr(cb, 'state', 'UNKNOWN')})，拒绝撤单"
    except Exception as e:
        logger.critical("xtquant 撤单熔断器 try_acquire 异常 (fail-closed): %s", e)
        return False, f"熔断器检查异常，拒绝撤单: {e}"
    return True, ""


def xtquant_cancel_batch_precheck(client: Any, *, consume_circuit: bool = True) -> tuple[bool, str]:
    """``cancel_all_pending`` 批量前置检查（时段/竞价/熔断，不做 per-order uncertain）.

    默认 ``consume_circuit=True``，避免便捷全撤在 HALF_OPEN 配额耗尽后绕过熔断。
    """
    try:
        from my_trader_pkg.adapters.common.order_validators import validate_cancel_session

        passed, reason = validate_cancel_session()
    except Exception as e:
        return False, f"撤单时段校验不可用 (N-05): {e}"
    if not passed:
        return False, str(reason)
    if xtquant_is_auction_no_cancel(""):
        return False, "集合竞价不可撤单时段 (9:20-9:25)，拒绝批量撤单"
    blocked, cb_reason = _xtquant_cancel_cb_check(client, batch=True, consume=consume_circuit)
    if blocked:
        return False, cb_reason
    return True, ""


def schedule_immediate_reconcile(client: Any) -> None:
    """P3-B2 (2026-08-11): 撤单超时/异常后触发一次即时对账.

    后台 task 不阻塞调用方（急停/撤单热路径），去重旗标防风暴；
    客户端缺 ``_run_periodic_reconciliation``（测试桩）时静默跳过.
    独立成模块：convenience/orders 两侧 call-time 导入，兼容 killers 套件
    对 xttrader_orders 的桩替换.
    """
    import asyncio as _asyncio

    if getattr(client, "_immediate_reconcile_scheduled", False):
        return
    runner = getattr(client, "_run_periodic_reconciliation", None)
    if not callable(runner):
        return
    try:
        loop = _asyncio.get_running_loop()
    except RuntimeError:
        return
    client._immediate_reconcile_scheduled = True
    # XT-25 (2026-08-16): task 持引用 —— 丢弃返回值时 runner 异常只能在事件循环
    # GC 时以 "Task exception was never retrieved" 暴露，留痕不及时。
    if not isinstance(getattr(client, "_immediate_reconcile_tasks", None), set):
        client._immediate_reconcile_tasks = set()

    async def _run() -> None:
        try:
            await runner()
        except Exception:
            logger.exception("xtquant 即时对账执行异常 (已留痕)")
        finally:
            client._immediate_reconcile_scheduled = False
            with contextlib.suppress(Exception):
                client._immediate_reconcile_tasks.discard(_task_ref[0])

    _task = loop.create_task(_run())
    _task_ref = [_task]
    client._immediate_reconcile_tasks.add(_task)


__all__ = [
    "acquire_xtquant_cancel_circuit",
    "acquire_xtquant_cancel_slot",
    "revert_xtquant_cancel_slot",
    "schedule_immediate_reconcile",
    "xtquant_cancel_batch_precheck",
    "xtquant_cancel_pre_checks",
    "xtquant_is_auction_no_cancel",
]
