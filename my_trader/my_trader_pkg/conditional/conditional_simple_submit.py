"""华鑫条件单简单单提交/重试 — 从 conditional_order_eval.py 抽出（G-5 拆分, 2026-07-25）.

包含 SimpleConditionalOrder 触发后提交、限价/市价统一入口、通用提交重试与失败处理。
均以"裸函数 + manager(mgr) 透传"风格实现; ``conditional_order_eval.py`` re-export
这些名字, 保持测试 monkeypatch 锚点与调用方零改动。
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any, cast

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex

from my_trader_pkg.conditional.conditional_shared import (
    _SIMPLE_ACTION_LIMIT,
    _SIMPLE_ACTION_MARKET,
    _TERMINAL_STATUSES,
    ConditionalOrderStatus,
    TrailingStop,
    refetch_owner,
    transition_status,
)

logger = logging.getLogger(__name__)


def _eval_module() -> Any:
    """延迟导入 eval 模块, 使 monkeypatch 打在 consumer 命名空间仍生效.

    必须走 ``conditional.conditional_order_eval``（实现权威），不得再经
    ``adapters.huaxin`` stub —— 单通道发行包会整删华鑫目录。
    """
    from my_trader_pkg.conditional import conditional_order_eval as ev

    return ev


def _trigger_simple_order(mgr: Any, order: Any) -> None:
    """触发 SimpleConditionalOrder.

    Phase 7（NT 迁移）：仅剩 TIME_AT 触发路径（check_simple_time_triggers），
    风控拒绝后直接 FAILED（触发时机已过，无法重试）；原 PRICE 触发的
    「回退 ACTIVE 等待行情重新触发」分支随 simple-PRICE 机制删除。
    """

    # P0-09 FIX: triggered_at_ns 已在 check_simple_time_triggers 锁内赋值
    # P3-ITER4-01 FIX: 移除冗余 updated_at_ns 赋值，transition_status 已在锁内完成
    logger.info(
        "SimpleConditionalOrder %s: 触发！inst=%s trigger=%s action=%s/%s qty=%d",
        order.id,
        order.instrument_id,
        order.trigger_type,
        order.action,
        order.side,
        order.quantity,
    )
    with mgr._lock:
        if order.status != ConditionalOrderStatus.TRIGGERING:
            logger.warning(
                "SimpleConditionalOrder %s: 触发期间状态已变更(%s)，跳过提交",
                order.id,
                order.status.value,
            )
            return
        # P0-15 FIX / P1-03 FIX: 触发后不清除 trigger_time —— status 已非 ACTIVE
        # 不会重复触发; 清除会令崩溃恢复时 _validate_simple_order 拒载 (trigger_time=None),
        # DB 残留数据永久丢失。status 守卫已足够。

    # MS-B-08：同 TrailingStop —— exec_client 未接线但 plain_submit 钩子已接线时
    # 不得假绿 TRIGGERED（无腿发出却报触发成功 + 打 triggered 指标），fail-closed
    # 置 FAILED；纯 DRY-RUN 状态机（无任何提交通道）保持既有 TRIGGERED 模拟语义。
    plain = mgr.plain_submit if hasattr(mgr, "plain_submit") else None
    plain_wired = callable(plain) and not type(plain).__module__.startswith("unittest.mock")

    if mgr._exec_client is None and plain_wired:
        with mgr._lock:
            if transition_status(
                order, ConditionalOrderStatus.FAILED, order.id, "simple_no_exec_client"
            ):
                order.error_message = "执行客户端未接线（dry-run），出腿被拒绝"
                mgr._publish_update(order)
        mgr._audit(
            "SUBMIT_SKIPPED_NO_CLIENT",
            order.id,
            order.type.value,
            order.instrument_id,
            order.strategy_id,
        )
        mgr._update_metrics("failed")
        logger.warning(
            "SimpleConditionalOrder %s: 执行客户端未接线，出腿被拒绝（FAILED，无腿发出）",
            order.id,
        )
        return

    mgr._audit("TRIGGERED", order.id, order.type.value, order.instrument_id, order.strategy_id)

    if mgr._exec_client is None:
        logger.debug("SimpleConditionalOrder %s: DRY-RUN 模式，跳过下单", order.id)
        with mgr._lock:
            if transition_status(
                order, ConditionalOrderStatus.TRIGGERED, order.id, "simple_dryrun_triggered"
            ):
                mgr._publish_update(order)
                latency_ns = clock.wall_ns() - max(order.triggered_at_ns, order.created_at_ns)
                mgr._update_metrics("triggered", latency_ns=max(latency_ns, 0))
        return

    order_context = {
        "instrument_id": order.instrument_id,
        "side": order.side,
        "quantity": order.quantity,
        "price": order.price,
        "action": order.action,
        "strategy_id": order.strategy_id,
        "__conditional_id": order.id,
        "__conditional_type": order.type.value,
    }

    ev = _eval_module()
    if not ev.pre_trade_risk_check(mgr, order_context):
        with mgr._lock:
            if transition_status(
                order, ConditionalOrderStatus.FAILED, order.id, "simple_risk_rejected_time_at"
            ):
                order.error_message = "事前风控拦截(TIME_AT已过,无法重试)"
                mgr._publish_update(order)
        logger.warning(
            "SimpleConditionalOrder %s: TIME_AT 风控拒绝（触发时机已过），标记为 FAILED",
            order.id,
        )
        return

    _submit_simple_with_retry(mgr, order)


def _completed_future() -> Any:
    """给重试回调一个已完成 Future（``_plain_submit`` 同步返回时用）."""
    from concurrent.futures import Future

    fut: Future[None] = Future()
    fut.set_result(None)
    return fut


def _submit_simple_order(mgr: Any, order: Any, is_limit: bool) -> Any:
    """提交 SimpleConditionalOrder 的委托（限价/市价统一入口）."""
    ev = _eval_module()
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price, Quantity

    inst_id = InstrumentId.from_str(order.instrument_id)
    qty = Quantity.from_str(str(order.quantity))
    side_enum = OrderSide.BUY if order.side == "BUY" else OrderSide.SELL
    price = Price.from_str(str(order.price)) if is_limit else None

    coid_str = f"{order.id}-{uuid_hex()[:16]}"
    nt_order = ev._build_nt_order(inst_id, side_enum, qty, is_limit, price, coid_str)

    coid_str = str(nt_order.client_order_id)
    with mgr._lock:
        order.client_order_id = coid_str

    mgr._coid_index_add(coid_str, order.id, "SIMPLE")

    # P4：有普通单钩子时只出 NT 普通单（经桥 / Gate 0），禁止直连 exec_client。
    # MagicMock 会自动生成可调用属性，不能当成已接线。
    plain = mgr.plain_submit if hasattr(mgr, "plain_submit") else None
    if callable(plain) and not type(plain).__module__.startswith("unittest.mock"):
        plain(nt_order)
        order_type_label = "限价单" if is_limit else "市价单"
        logger.info(
            "SimpleConditionalOrder %s: %s已提交(plain) coid=%s",
            order.id,
            order_type_label,
            coid_str,
        )
        return _completed_future()

    raise RuntimeError("条件单未接线已注册 Strategy 的 plain_submit，拒绝直连执行客户端")


def _submit_with_retry(
    mgr: Any,
    order_spec: dict[str, Any],
    owner: Any,
    label: str,
    success_status: Any,
    failed_status: Any,
    attempt: int = 0,
    on_success: Any = None,
    on_failure: Any = None,
) -> None:
    """带重试的委托提交（裸函数 + manager 透传）."""
    ev = _eval_module()
    try:
        future = None
        if order_spec.get("price"):
            future = ev.submit_limit_order(mgr, order_spec, owner, label)
        else:
            future = ev.submit_market_order(mgr, order_spec, owner, label)

        if future is not None:
            _owner_id = owner.id
            _owner_type = type(owner).__name__
            _order_spec = order_spec
            _label = label
            _on_success = on_success
            _on_failure = on_failure

            def _refetch_owner() -> Any | None:
                """从 manager 字典重新查找 owner，避免闭包操作过期引用。"""
                return refetch_owner(mgr, _owner_type, _owner_id)

            def _on_submit_done(f: asyncio.Future) -> None:
                current_owner = _refetch_owner()
                if current_owner is None:
                    logger.warning("%s: 条件单已不存在，跳过回调", _owner_id)
                    return
                if f.cancelled():
                    logger.warning("%s: 提交 Future 被取消", _owner_id)
                    with mgr._lock:
                        if transition_status(
                            current_owner, failed_status, _owner_id, "submit_cancelled"
                        ):
                            current_owner.error_message = "提交被取消"
                            # R-05 FIX (2026-05-10): 清理 TrailingStop 的
                            # _PENDING_COID_SENTINEL，防止 sentinel 永久残留
                            if isinstance(current_owner, TrailingStop):
                                current_owner.stop_client_order_id = None
                            mgr._publish_update(current_owner)
                    mgr._update_metrics("failed")
                    return
                exc = f.exception()
                if exc is not None:
                    if not isinstance(exc, Exception):
                        exc = RuntimeError(str(exc))
                    logger.error("%s: 提交 Future 异常: %s", _owner_id, exc)
                    _handle_submit_failure(
                        mgr,
                        current_owner,
                        attempt,
                        exc,
                        failed_status=failed_status,
                        cleanup_trailing_sentinel=True,
                        on_failure=_on_failure,
                        _retry_func=lambda _mgr, _owner, _next_attempt: _submit_with_retry(
                            _mgr,
                            _order_spec,
                            _owner,
                            _label,
                            success_status,
                            failed_status,
                            _next_attempt,
                            on_success=_on_success,
                            on_failure=_on_failure,
                        ),
                    )
                    return
                with mgr._lock:
                    if (
                        current_owner.status == ConditionalOrderStatus.TRIGGERING
                        and transition_status(
                            current_owner, success_status, _owner_id, "submit_success"
                        )
                    ):
                        mgr._publish_update(current_owner)
                latency_ns = (
                    clock.wall_ns() - getattr(current_owner, "triggered_at_ns", 0)
                    if hasattr(current_owner, "triggered_at_ns")
                    and getattr(current_owner, "triggered_at_ns", 0) > 0
                    else 0.0
                )
                mgr._update_metrics("triggered", latency_ns=max(latency_ns, 0.0))
                if _on_success is not None:
                    try:
                        _on_success()
                    except Exception as cb_e:
                        logger.error("%s: on_success 回调异常: %s", _owner_id, cb_e)

            future.add_done_callback(_on_submit_done)
        else:
            with mgr._lock:
                transition_status(owner, success_status, owner.id, "submit_no_future")
            mgr._publish_update(owner)
            latency_ns = (
                clock.wall_ns() - getattr(owner, "triggered_at_ns", 0)
                if hasattr(owner, "triggered_at_ns") and getattr(owner, "triggered_at_ns", 0) > 0
                else 0.0
            )
            mgr._update_metrics("triggered", latency_ns=max(latency_ns, 0.0))
            if on_success is not None:
                try:
                    on_success()
                except Exception as cb_e:
                    logger.error("%s: on_success 回调异常: %s", owner.id, cb_e)

    except Exception as e:
        _handle_submit_failure(
            mgr,
            owner,
            attempt,
            e,
            failed_status=failed_status,
            cleanup_trailing_sentinel=True,
            on_failure=on_failure,
            _retry_func=lambda _mgr, _owner, _next_attempt: _submit_with_retry(
                _mgr,
                order_spec,
                _owner,
                label,
                success_status,
                failed_status,
                _next_attempt,
                on_success=on_success,
                on_failure=on_failure,
            ),
        )


def _handle_submit_failure(
    mgr: Any,
    owner: Any,
    attempt: int,
    exc: Exception,
    *,
    failed_status: Any,
    log_prefix: str = "",
    cleanup_trailing_sentinel: bool = False,
    on_failure: Any = None,
    _retry_func: Any = None,
) -> None:
    """统一处理委托提交失败（裸函数 + manager 透传）.

    合并了原 _handle_submit_failure (OCO/Bracket/TrailingStop) 和
    _handle_simple_submit_failure (SimpleConditionalOrder)，消除 ~85% 重复代码。
    _retry_func 签名为 (mgr, refetched_owner, next_attempt) -> None，
    由调用方通过闭包捕获所需上下文。
    """
    prefix = f"{log_prefix}" if log_prefix else ""
    logger.error(
        "%s%s: 委托提交失败 (attempt=%d/%d): %s",
        prefix,
        owner.id,
        attempt + 1,
        mgr._max_retries + 1,
        exc,
    )
    if attempt < mgr._max_retries:
        delay = mgr._retry_policy.delay_for_attempt(attempt + 1)
        logger.info("%s%s: %.1fs 后重试...", prefix, owner.id, delay)
        _owner_id = owner.id
        _owner_type = type(owner).__name__

        def _retry() -> None:
            current_owner = refetch_owner(mgr, _owner_type, _owner_id)
            if current_owner is None:
                logger.warning("%s: 条件单已不存在，跳过重试", _owner_id)
                return
            with mgr._lock:
                if current_owner.status in _TERMINAL_STATUSES:
                    logger.info(
                        "%s: 重试取消，条件单已处于终态 %s",
                        _owner_id,
                        current_owner.status.value,
                    )
                    mgr._retry_timers.pop(_owner_id, None)
                    return
            _retry_func(mgr, current_owner, attempt + 1)

        mgr._cancel_retry_timer(owner.id)
        t = threading.Timer(delay, _retry)
        t.daemon = True
        t.name = f"cond-retry-{owner.id}"
        t.start()
        with mgr._lock:
            mgr._retry_timers[owner.id] = t
    else:
        logger.error("%s%s: 重试耗尽，置为失败", prefix, owner.id)
        with mgr._lock:
            if transition_status(owner, failed_status, owner.id, "submit_failure_exhausted"):
                owner.error_message = str(exc)[:500]
                if cleanup_trailing_sentinel and isinstance(owner, TrailingStop):
                    owner.stop_client_order_id = None
                mgr._publish_update(owner)
        mgr._update_metrics("failed")
        if on_failure is not None:
            try:
                on_failure()
            except Exception as cb_e:
                logger.error("%s: on_failure 回调异常: %s", owner.id, cb_e)


def _submit_simple_with_retry(mgr: Any, order: Any, attempt: int = 0) -> None:
    """SimpleConditionalOrder 带重试的提交.

    P0-01 FIX: 首次调用时 refetch + 状态二次守卫，消除 _trigger_simple_order
    锁释放到本函数之间的 TOCTOU 窗口（并发取消可能将状态改为 CANCELLING）。
    """

    # P0-01 FIX: 尝试首次调用前 refetch + 状态二次守卫
    if attempt == 0:
        _owner_type = type(order).__name__
        _owner_id = order.id
        current = refetch_owner(mgr, _owner_type, _owner_id)
        if current is None:
            logger.warning("SimpleConditionalOrder %s: 条件单已被删除，跳过提交", _owner_id)
            return
        if current.status != ConditionalOrderStatus.TRIGGERING:
            logger.warning(
                "SimpleConditionalOrder %s: 提交前状态已变更(%s)，跳过提交",
                _owner_id,
                current.status.value,
            )
            return
        order = current

    try:
        future = None
        if order.action == _SIMPLE_ACTION_LIMIT:
            future = _submit_simple_order(mgr, order, is_limit=True)
        elif order.action == _SIMPLE_ACTION_MARKET:
            future = _submit_simple_order(mgr, order, is_limit=False)

        if future is not None:
            _owner_id = order.id
            _owner_type = type(order).__name__

            def _on_simple_submit_done(f: asyncio.Future) -> None:
                current_order = refetch_owner(mgr, _owner_type, _owner_id)
                if current_order is None:
                    logger.warning("SimpleConditionalOrder %s: 条件单已不存在，跳过回调", _owner_id)
                    return
                if f.cancelled():
                    logger.warning("SimpleConditionalOrder %s: 提交被取消", _owner_id)
                    with mgr._lock:
                        if transition_status(
                            current_order,
                            ConditionalOrderStatus.FAILED,
                            _owner_id,
                            "simple_submit_cancelled",
                        ):
                            current_order.error_message = "提交被取消"
                            mgr._publish_update(current_order)
                    mgr._update_metrics("failed")
                    return
                exc = f.exception()
                if exc is not None:
                    if not isinstance(exc, Exception):
                        exc = RuntimeError(str(exc))
                    logger.error("SimpleConditionalOrder %s: 提交异常: %s", _owner_id, exc)
                    _handle_submit_failure(
                        mgr,
                        current_order,
                        attempt,
                        exc,
                        failed_status=ConditionalOrderStatus.FAILED,
                        log_prefix="SimpleConditionalOrder ",
                        _retry_func=lambda _mgr, _owner, _next: _submit_simple_with_retry(
                            _mgr, _owner, _next
                        ),
                    )
                    return
                with mgr._lock:
                    if (
                        current_order.status == ConditionalOrderStatus.TRIGGERING
                        and transition_status(
                            current_order,
                            ConditionalOrderStatus.TRIGGERED,
                            _owner_id,
                            "simple_submit_success",
                        )
                    ):
                        mgr._publish_update(current_order)
                mgr._update_metrics("triggered")

            future.add_done_callback(_on_simple_submit_done)
        else:
            with mgr._lock:
                transition_status(
                    order, ConditionalOrderStatus.TRIGGERED, order.id, "simple_submit_no_future"
                )
            mgr._publish_update(order)
            mgr._update_metrics("triggered")

    except Exception as e:
        _handle_submit_failure(
            mgr,
            order,
            attempt,
            e,
            failed_status=ConditionalOrderStatus.FAILED,
            log_prefix="SimpleConditionalOrder ",
            _retry_func=lambda _mgr, _owner, _next: _submit_simple_with_retry(_mgr, _owner, _next),
        )
