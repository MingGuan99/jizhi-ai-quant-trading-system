"""条件单评估逻辑 — 从 conditional_orders.py 抽出（C-05 第 1 步拆分）

包含 ConditionalOrderManager 的行情驱动和事件驱动评估方法，
以裸函数 + manager 透传风格实现（不搬移状态字段定义、不引入新锁）。

Phase 7（NT 迁移，2026-08-21）：OCO / Bracket 事件处理
（process_oco_event / process_bracket_event）、Bracket 提交族
（_submit_entry_order / _place_tp_sl）与 simple-PRICE 行情触发
（process_simple_quote / check_simple_price_trigger）已删除，仅保留
TrailingStop 与 SimpleConditionalOrder(TIME_AT) 链。

抽取的方法:
  - on_quote / on_order_event (行情/事件入口)
  - _process_trail_event / _process_simple_event / _process_trailing_stop
  - _trigger_trailing_stop / _trigger_simple_order
  - _check_simple_time_triggers
  - _is_activated / _calc_trail_distance
  - _cancel_trailing / _cancel_simple
  - _submit_conditional_order → submit_limit_order / submit_market_order (薄 wrapper)
  - pre_trade_risk_check
  - _build_nt_order / _log_future_exception (re-export)
  - 撤单家族 → conditional_cancel.py (G-5 拆分, re-export)
  - 简单时间/交易日触发族 → conditional_time_triggers.py (G-5 拆分, re-export)
  - 简单单提交/重试族 → conditional_simple_submit.py (G-5 拆分, re-export)
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from datetime import datetime
from typing import Any, cast

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.market.trading_session import is_trading_day_strict

from my_trader_pkg.conditional.conditional_shared import (
    _CANCELED_EVENTS,
    _FILLED_EVENTS,
    _PENDING_COID_SENTINEL,
    _REJECTED_EVENTS,
    _TERMINAL_STATUSES,
    TrailingStop,
    calc_trail_distance,
    # 保持本模块公共面与所有调用方（conditional_orders.py / 测试 / 内部）零改动。
    # Phase 7：check_simple_price_trigger 随 simple-PRICE 机制删除；
    # ConditionalOrderStatus / transition_status 的模块级 re-export
    # 随 OCO/Bracket 消费方删除（各 process_* 函数仍局部导入）。
    is_activated,
    log_future_exception,
    # 2026-08-21 恢复（Phase 7 收口）: refetch_owner 属 TrailingStop/Simple 提交
    # 重试链路的 monkeypatch 锚点（tests/test_conditional_gap.py 等 13 处以
    # ``setattr(ev, "refetch_owner", ...)`` 字符串形式打桩，静态引用图证伪不到），
    # 随 OCO/Bracket 一并删除属过度删除，恢复之。
    refetch_owner,
    # 2026-08-14 恢复 (#3296 误删): conditional_time_triggers 经 _eval_module()
    # 动态属性访问 ev._is_in_trading_hours() 做盘中时段判定 —— 静态引用图证伪不到
    # 该动态消费, 删除后时间触发路径运行时 AttributeError。
    _is_in_trading_hours,
)

# G-5 拆分 (2026-07-26): _log_future_exception 迁入 conditional_shared, 此处 re-export 别名
# 保持 conditional_orders.py / conditional_simple_submit.py / 测试 monkeypatch 锚点零改动。
_log_future_exception = log_future_exception

# G-5 拆分 (2026-06-19): 撤单家族（cancel_*_by_id / _generic_cancel_conditional /
# cancel_*）迁入 conditional_cancel.py，此处 re-export 保持本模块公共面与所有
# 调用方（conditional_orders.py / 测试）零改动。
# Phase 7（NT 迁移）：cancel_oco / cancel_bracket 及 *_by_id 随 OCO/Bracket 机制删除。
from my_trader_pkg.conditional.conditional_cancel import (
    cancel_simple,
    cancel_simple_by_id,
    cancel_trailing,
    cancel_trailing_by_id,
)

# G-5 拆分 (2026-07-25): 简单单提交/重试族迁入 conditional_simple_submit.py,
# 此处 re-export 保持本模块公共面与所有调用方（conditional_orders.py / 测试）零改动。
from my_trader_pkg.conditional.conditional_simple_submit import (
    _handle_submit_failure,
    _submit_simple_order,
    _submit_simple_with_retry,
    _submit_with_retry,
    _trigger_simple_order,
)

# G-5 拆分 (2026-07-25): 简单时间/交易日触发族迁入 conditional_time_triggers.py,
# 此处 re-export 保持本模块公共面与所有调用方（conditional_orders.py / 测试）零改动。
# 交易日历进程级缓存仍留本模块, 供 monkeypatch 测试锚点兼容。
# arch-b7: _is_trading_day 保留本模块定义并委托 trading_session.is_trading_day (re-export),
# 供 ast 扫描与 monkeypatch 锚点; conditional_time_triggers 经 ev._is_trading_day 调用。
# 2026-08-14 恢复 (#3296 误删): conditional_time_triggers 经 _eval_module()
# 动态属性访问 ev._get_trading_calendar() / ev._is_in_trading_hours() 做非交易日
# 顺延与盘中时段判定 —— 静态引用图证伪不到该动态消费, 删除后时间触发路径运行时
# AttributeError。re-export 保持本模块公共面与 monkeypatch 锚点零改动。
from my_trader_pkg.conditional.conditional_time_triggers import (
    _get_trading_calendar,  # re-export (动态消费 + monkeypatch 锚点)
    check_simple_time_triggers,
)

logger = logging.getLogger(__name__)

# P2-02 FIX: 交易日历缓存（惰性加载）— 测试 monkeypatch 锚点, 由 conditional_time_triggers 读写
# AUDIT-04 FIX: 使用线程锁保护初始化
_trading_calendar_cache: Any = None
_trading_calendar_lock = threading.Lock()


def _is_trading_day(dt: datetime) -> bool:
    """检查是否为交易日。

    P2-02 FIX: 使用交易日历判断是否为交易日（处理节假日、调休）。
    L11 INTERNAL-DUP 收敛 (2026-07-14): 委托 ``trading_session`` 权威源
    (exchange_calendars XSHG)。
    BUG-XTC-404（XTC 一轮 / XTCS-047 衍生，2026-08-18）：fail-open →
    ``is_trading_day_strict`` fail-closed —— ``trading_session`` 权威源
    docstring 明示 strict 适用于「条件单触发等宁可错杀不可漏放」场景；
    旧 fail-open 在日历不可用时条件单可在非交易日触发下单链。

    注: 顺延逻辑 ``calendar.next_open`` 仍用 ``_get_trading_calendar``, 属"下一交易日
    日期计算"功能, 非交易日判定同语义双实现, 不在本次收敛范围.
    """
    return is_trading_day_strict(dt)


def pre_trade_risk_check(mgr: Any, order_context: dict[str, Any]) -> bool:
    """事前风控检查（裸函数 + manager 透传）.

    I-01 FIX (2026-05-10): 跳过熔断器 try_acquire（传 skip_circuit_breaker=True）。
    条件单触发后的子订单通过 ``_submit_conditional_order`` → ``client.submit_order()``
    → ``_submit_order`` 走完整下单链路，其 Phase 0 ``phase0_acquire_circuit_breaker``
    会统一完成 try_acquire。此处预检再做 try_acquire 会导致 HALF_OPEN 状态试探配额
    被多消耗一次（条件单路径累计 3 次 vs 普通路径 2 次），违背风控一致性。
    本函数继续承担 pipeline guards 检查（仓位/亏损/敞口等）与重连状态门控。

    预扣落点勘误（Tier 增量审计 2026-09-17）: 真实下单链路的 EPG 预扣落点是
    **xtquant Gate 3**（``adapters/xtquant/xttrader_submit.py`` 的
    ``_pre_trade_risk_check``，未传 ``reserve_position`` → 缺省 True，在紧随其后的
    ``order_stock`` 之前生效；释放侧是同文件的 ``_release_epg_on_local_reject``，
    多个本地拒单出口各有调用）。Gate 0 是 live 白名单；华鑫
    ``submit_phases.phase0_acquire_circuit_breaker`` 只取熔断器 —— 两者都**不碰 EPG**。
    ⚠️ 此处**刻意不写行号**：跨文件行号会随改动漂移，正是本勘误要治的病（写死行号
    会让下一个审计者按错行检索）。请用上面的**函数名**检索。
    旧注释把 Gate 3 与华鑫 Phase 0 并列成预扣落点（把 Phase 0 误列为其一），会让
    按 Phase 0 检索的审计者落空，进而误判「真实提交不预扣 → 预检本不该 check-only」
    并回滚本修复。
    """
    instrument_id = str(order_context.get("instrument_id", ""))
    side = str(order_context.get("side", ""))
    quantity = int(order_context.get("quantity", 0))
    if quantity <= 0:
        logger.warning("条件单风控: quantity=%d 无效，拒绝", quantity)
        return False
    price = order_context.get("price")
    # AUDIT-FIX-20260810-01: 防御 bool 类型蠕变（bool 是 int 子类，float(True)==1.0）。
    # handler 层已有 bool 拦截，此处为内部防御层，确保不会把市价单误判为限价 1.0 元。
    if isinstance(price, bool):
        limit_price = 0.0
    else:
        try:
            limit_price = float(price) if price else 0.0
        except (TypeError, ValueError):
            limit_price = 0.0
    cond_id = str(order_context.get("__conditional_id", ""))
    cond_type = str(order_context.get("__conditional_type", ""))
    strategy_id = str(order_context.get("strategy_id", ""))

    order_type = "MARKET"
    if price is not None and not isinstance(price, bool):
        try:
            if float(price) > 0:
                order_type = "LIMIT"
        except (TypeError, ValueError):
            logger.debug("条件单价格比较失败按市价单类型继续: price=%r", price, exc_info=True)
            pass

    client_order_id = uuid_hex()[:16]

    from my_trader_pkg.adapters.common.risk_pipeline import (
        pre_trade_risk_check as _pipeline_risk_check,
    )

    passed, reason = _pipeline_risk_check(
        client=mgr._exec_client,
        instrument_id_str=instrument_id,
        side=side,
        qty_int=quantity,
        limit_price=limit_price,
        order_type_str=order_type,
        client_order_id=client_order_id,
        strategy_id=strategy_id,
        skip_circuit_breaker=True,
        # H1 FIX (2026-09-17，共享适配层审计 H1 / P1 域外移交收口):
        # 本处是**检查点**而非下单点 —— 用一次性 `uuid_hex()[:16]` 当 coid 调 pipeline，
        # 若按缺省 `epg_reserve=True`，EPG 会预扣 `_pending_sell_qty[iid][coid]`（或
        # `_pending_buy_qty`）**却无终态配对**：conditional 模块不持有该占位 coid 的
        # release 引用（`_release_epg_reserve` 四终态回调只在真实下单链路上），
        # 只能等 60s TTL 清扫 —— 期间同标的的**卖出量 > 持仓一半**的止损/止盈条件单
        # 会被自己这份预检残留 `check_can_sell_and_reserve` 拒掉（under-reserve 方向的
        # 误拒）。真实提交走 `_submit_conditional_order` → 客户端下单链路做完整
        # EPG 预扣（**预扣落点见本函数 docstring 的「预扣落点勘误」**），故预检此处
        # 必须 EPG check-only。
        # 与 xtquant 便捷下单入口（无 NT order + 占位 coid）同一口径，见
        # `risk_pipeline.pre_trade_risk_check` 的 `epg_reserve` 参数 docstring。
        epg_reserve=False,
    )
    if not passed:
        logger.warning("条件单风控拦截: cond_id=%s reason=%s", cond_id, reason)
        mgr._audit(
            "RISK_REJECTED",
            cond_id,
            cond_type,
            instrument_id,
            strategy_id,
            extra={"reason": reason},
        )
        # R-05 FIX: 改用 _metric_inc 原子递增
        mgr._metric_inc("rejected_by_risk")
        return False

    return True


def _build_nt_order(
    inst_id: Any,
    side: Any,
    qty: Any,
    is_limit: bool,
    price: Any,
    coid_str: str,
    trader_id: Any = None,
    strategy_id: Any = None,
) -> Any:
    """构造 NT 子单 (LimitOrder / MarketOrder) 的纯构造段.

    NT_REUSE_REDUNDANCY_AUDIT_2026-06-26 L10: 抽取自 _submit_conditional_order
    与 _submit_simple_order 的重复构造段。仅负责对象构造，不含任何输入校验、
    状态机变更、锁或提交逻辑——调用方保留校验与 coid 生成权，行为零变更。
    """
    import time

    from nautilus_trader.core import UUID4
    from nautilus_trader.model import TimeInForce
    from nautilus_trader.model import ClientOrderId, StrategyId, TraderId
    from nautilus_trader.model import LimitOrder, MarketOrder

    client_order_id = ClientOrderId(coid_str)
    # NT LimitOrder/MarketOrder 必需 trader_id, strategy_id, init_id, ts_init
    tid = trader_id if trader_id is not None else TraderId("COND-001")
    sid = strategy_id if strategy_id is not None else StrategyId("COND-STRAT")
    init_id = UUID4()
    ts_init = int(time.time() * 1e9)

    if is_limit:
        return LimitOrder(
            trader_id=tid,
            strategy_id=sid,
            instrument_id=inst_id,
            client_order_id=client_order_id,
            order_side=side,
            quantity=qty,
            price=price,
            time_in_force=TimeInForce.GTC,
            # rc7 必填参数（1.231 有默认值），补等价默认。
            post_only=False,
            reduce_only=False,
            quote_quantity=False,
            init_id=init_id,
            ts_init=ts_init,
        )
    return MarketOrder(
        trader_id=tid,
        strategy_id=sid,
        instrument_id=inst_id,
        client_order_id=client_order_id,
        order_side=side,
        quantity=qty,
        time_in_force=TimeInForce.GTC,
        # rc7 必填参数（1.231 有默认值），补等价默认。
        reduce_only=False,
        quote_quantity=False,
        init_id=init_id,
        ts_init=ts_init,
    )


def _submit_conditional_order(
    mgr: Any, order_spec: dict[str, Any], owner: Any, label: str, is_limit: bool
) -> Any:
    """提交条件单委托（限价/市价统一入口，裸函数 + manager 透传）."""
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price, Quantity

    inst_id = InstrumentId.from_str(order_spec["instrument_id"])
    raw_qty = order_spec.get("quantity")
    if raw_qty is None:
        raise ValueError(f"order_spec 缺少 quantity: {order_spec}")
    try:
        qty_int = int(raw_qty)
    except (TypeError, ValueError) as e:
        raise ValueError(f"order_spec quantity 转换失败: {e}") from e
    if qty_int <= 0:
        raise ValueError(f"order_spec quantity 非法(<=0): {raw_qty}")
    qty = Quantity.from_str(str(raw_qty))
    side_str = order_spec.get("side", "BUY").upper()
    side = OrderSide.BUY if side_str == "BUY" else OrderSide.SELL

    if is_limit:
        raw_price = order_spec.get("price")
        if raw_price is None:
            raise ValueError(f"order_spec 缺少 price: {order_spec}")
        try:
            price_float = float(raw_price)
        except (TypeError, ValueError) as e:
            raise ValueError(f"order_spec price 转换失败: {e}") from e
        if not math.isfinite(price_float) or price_float <= 0:
            raise ValueError(f"order_spec price 非法(<=0/NaN/Inf): {raw_price}")
        price = Price.from_str(str(raw_price))
    else:
        price = None

    coid_str = f"{owner.id}-{label}-{uuid_hex()[:16]}"
    order = _build_nt_order(inst_id, side, qty, is_limit, price, coid_str)

    coid_str = str(order.client_order_id)
    with mgr._lock:
        # P1 ESCALATION-20260520-04 FIX: TrailingStop 触发窗口内 (TRIGGERING +
        # stop_client_order_id="<PENDING>") 若被并发撤单, owner 状态会被转到
        # CANCELLING (cancel_trailing → _generic_cancel_conditional). 此时虽然
        # 撤单路径已修复不会把哨兵当 coid 发, 但 _trigger_trailing_stop 仍可能继续
        # 走完风控提交真实单, 导致「条件单已 CANCELLING / CANCELED 但真实单已下
        # 柜台无人撤」. 在锁内提交前二次校验状态: 非 TRIGGERING (TrailingStop) /
        # 非 PENDING (其它类型) 时放弃提交并报 ValueError 让 _submit_with_retry
        # 走异常清理路径.
        from .conditional_shared import ConditionalOrderStatus

        _cur_status = getattr(owner, "status", None)
        if isinstance(owner, TrailingStop) and _cur_status != ConditionalOrderStatus.TRIGGERING:
            raise ValueError(
                f"TrailingStop {owner.id} 状态已变 ({_cur_status}), 跳过提交避免遗留单"
            )
        if label == "stop" and isinstance(owner, TrailingStop):
            owner.stop_client_order_id = coid_str

    # AUDIT-FIX-20260810-02: coid_index_add 必须在锁内完成，消除
    # "coid 注册到索引前 on_order_event 到达 → O(N) 全量扫描回退" 的窗口。
    # _coid_index_add 内部已获取 self._lock（RLock 允许嵌套）。
    cond_type = type(owner).__name__
    type_map = {"TrailingStop": "TRAILING_STOP"}
    with mgr._lock:
        mgr._coid_index_add(coid_str, owner.id, type_map.get(cond_type, cond_type))

    # P4：有普通单钩子时只出 NT 普通单（经桥 / Gate 0），禁止直连 exec_client。
    # MagicMock 会自动生成可调用属性，不能当成已接线。
    plain = mgr.plain_submit if hasattr(mgr, "plain_submit") else None
    if callable(plain) and not type(plain).__module__.startswith("unittest.mock"):
        plain(order)
        order_type_label = "限价单" if is_limit else "市价单"
        logger.info("%s: %s %s已提交(plain): coid=%s", owner.id, label, order_type_label, coid_str)
        from concurrent.futures import Future

        done: Future[None] = Future()
        done.set_result(None)
        return done

    raise RuntimeError("条件单未接线已注册 Strategy 的 plain_submit，拒绝直连执行客户端")


def submit_limit_order(mgr: Any, order_spec: dict[str, Any], owner: Any, label: str) -> Any:
    """提交限价单（委托 _submit_conditional_order）."""
    return _submit_conditional_order(mgr, order_spec, owner, label, is_limit=True)


def submit_market_order(mgr: Any, order_spec: dict[str, Any], owner: Any, label: str) -> Any:
    """提交市价单（委托 _submit_conditional_order）."""
    return _submit_conditional_order(mgr, order_spec, owner, label, is_limit=False)


def process_trail_event(
    mgr: Any, trail: Any, coid: str, event_type: str, event: dict[str, Any]
) -> None:
    """处理 TrailingStop 条件单的订单事件.

    C-02 FIX: 将 _publish_update 移到锁外执行。
    P3 FIX: 使用 transition_status() 替代手动赋值。
    """
    from my_trader_pkg.conditional.conditional_shared import (
        _CANCELED_EVENTS,
        _FILLED_EVENTS,
        _REJECTED_EVENTS,
        ConditionalOrderStatus,
        transition_status,
    )

    should_publish = False
    should_remove = False
    should_cleanup_completed = False

    with mgr._lock:
        if trail.id not in mgr._trailing_stops:
            return
        if coid != trail.stop_client_order_id:
            return

        if trail.status == ConditionalOrderStatus.CANCELLING:
            if event_type in _CANCELED_EVENTS:
                if transition_status(
                    trail, ConditionalOrderStatus.CANCELED, trail.id, "trail_cancelling_canceled"
                ):
                    logger.info("TrailingStop %s: CANCELLING → CANCELED", trail.id)
                    should_publish = True
                    should_remove = True
            elif event_type in _FILLED_EVENTS:
                logger.warning(
                    "TrailingStop %s: CANCELLING 状态下收到成交事件，保持 CANCELLING",
                    trail.id,
                )
        elif trail.status == ConditionalOrderStatus.TRIGGERED:
            if event_type in _FILLED_EVENTS:
                if transition_status(
                    trail, ConditionalOrderStatus.COMPLETED, trail.id, "trail_filled"
                ):
                    logger.info("TrailingStop %s: 止损单已成交", trail.id)
                    should_publish = True
                    should_cleanup_completed = True
            elif event_type in _REJECTED_EVENTS:
                if transition_status(
                    trail, ConditionalOrderStatus.FAILED, trail.id, "trail_rejected"
                ):
                    trail.error_message = event.get("reason", "止损单被拒")
                    logger.warning("TrailingStop %s: 止损单被拒", trail.id)
                    should_publish = True
            elif event_type in _CANCELED_EVENTS and transition_status(
                trail, ConditionalOrderStatus.CANCELED, trail.id, "trail_canceled"
            ):
                logger.info("TrailingStop %s: 止损单被撤销", trail.id)
                should_publish = True

    if should_publish:
        mgr._publish_update(trail)
    if should_remove or should_cleanup_completed:
        with mgr._lock:
            mgr._trailing_stops.pop(trail.id, None)
            mgr._index_remove_trail(trail.id, trail.instrument_id)
            mgr._coid_index_remove_conditional(trail.id)


def process_simple_event(
    mgr: Any, order: Any, coid: str, event_type: str, event: dict[str, Any]
) -> None:
    """处理 SimpleConditionalOrder 的订单事件.

    C-02 FIX: 将 _publish_update 移到锁外执行。
    P3 FIX: 使用 transition_status() 替代手动赋值。
    """
    from my_trader_pkg.conditional.conditional_shared import (
        ConditionalOrderStatus,
        transition_status,
    )

    should_publish = False
    should_remove = False
    should_cleanup_completed = False

    with mgr._lock:
        if order.id not in mgr._simple_orders:
            return
        if coid != order.client_order_id:
            return

        if order.status == ConditionalOrderStatus.CANCELLING:
            if event_type in _CANCELED_EVENTS:
                if transition_status(
                    order, ConditionalOrderStatus.CANCELED, order.id, "simple_cancelling_canceled"
                ):
                    logger.info("SimpleConditionalOrder %s: CANCELLING → CANCELED", order.id)
                    should_publish = True
                    should_remove = True
            elif event_type in _FILLED_EVENTS:
                logger.warning(
                    "SimpleConditionalOrder %s: CANCELLING 状态下收到成交事件，保持 CANCELLING",
                    order.id,
                )
        elif order.status == ConditionalOrderStatus.TRIGGERED:
            if event_type in _FILLED_EVENTS:
                if transition_status(
                    order, ConditionalOrderStatus.COMPLETED, order.id, "simple_filled"
                ):
                    logger.info("SimpleConditionalOrder %s: 已成交", order.id)
                    should_publish = True
                    should_cleanup_completed = True
            elif event_type in _REJECTED_EVENTS:
                if transition_status(
                    order, ConditionalOrderStatus.FAILED, order.id, "simple_rejected"
                ):
                    order.error_message = event.get("reason", "订单被拒")
                    logger.warning(
                        "SimpleConditionalOrder %s: 被拒: %s", order.id, order.error_message
                    )
                    should_publish = True
            elif event_type in _CANCELED_EVENTS and transition_status(
                order, ConditionalOrderStatus.CANCELED, order.id, "simple_canceled"
            ):
                logger.info("SimpleConditionalOrder %s: 被撤销", order.id)
                should_publish = True

    if should_publish:
        mgr._publish_update(order)
    if should_remove or should_cleanup_completed:
        with mgr._lock:
            mgr._simple_orders.pop(order.id, None)
            mgr._index_remove_simple(order.id, order.instrument_id)
            mgr._coid_index_remove_conditional(order.id)


def process_trailing_stop(mgr: Any, trail: Any, price: float) -> None:
    """处理 TrailingStop 的行情驱动逻辑.

    C-01 FIX: 使用版本号校验消除锁外 should_trigger 变量竞态。
    C-02 FIX: _publish_update 和 _trigger_trailing_stop 在锁外执行。
    """
    from my_trader_pkg.conditional.conditional_shared import (
        ConditionalOrderStatus,
        transition_status,
    )

    trigger_version: int | None = None
    should_publish = False

    with mgr._lock:
        if trail.status in _TERMINAL_STATUSES:
            return
        if trail.status in (ConditionalOrderStatus.TRIGGERED, ConditionalOrderStatus.TRIGGERING):
            return

        if not is_activated(trail, price):
            return

        if trail.status == ConditionalOrderStatus.ACTIVE:
            if transition_status(
                trail, ConditionalOrderStatus.TRAILING, trail.id, "trail_activated"
            ):
                trail.extreme_price = price
                distance = calc_trail_distance(trail, price)
                if trail.side == "LONG":
                    trail.current_stop_price = price - distance
                else:
                    trail.current_stop_price = price + distance
                should_publish = True
                logger.info(
                    "TrailingStop %s: 已激活, price=%s, stop=%s, distance=%s",
                    trail.id,
                    price,
                    trail.current_stop_price,
                    distance,
                )
            return

        if trail.status == ConditionalOrderStatus.TRAILING:
            if trail.side == "LONG":
                # AUDIT-FIX-20260810-04: extreme_price or price 在 extreme_price==0
                # 时会错误回退到 price。虽然正常路径不会设 0 值，但 DB 恢复路径
                # 可能引入，改为显式 None 检查。
                if price > (trail.extreme_price if trail.extreme_price is not None else price):
                    trail.extreme_price = price
                    distance = calc_trail_distance(trail, price)
                    new_stop = price - distance
                    if new_stop > (
                        trail.current_stop_price if trail.current_stop_price is not None else 0
                    ):
                        trail.current_stop_price = new_stop
                        should_publish = True
                        logger.debug(
                            "TrailingStop %s: 止损上移至 %.4f, price=%.4f, extreme=%.4f",
                            trail.id,
                            new_stop,
                            price,
                            trail.extreme_price,
                        )
                if (
                    trail.current_stop_price is not None
                    and price <= trail.current_stop_price
                    and transition_status(
                        trail, ConditionalOrderStatus.TRIGGERING, trail.id, "trail_stop_hit_long"
                    )
                ):
                    trigger_version = trail._version
                    should_publish = True
            else:
                # AUDIT-FIX-20260810-04 (SHORT 侧): 同 LONG 侧修复，显式 None 检查
                # 防止 extreme_price==0 或 current_stop_price==0 因 "or" 短路而误回退。
                if price < (trail.extreme_price if trail.extreme_price is not None else price):
                    trail.extreme_price = price
                    distance = calc_trail_distance(trail, price)
                    new_stop = price + distance
                    if new_stop < (
                        trail.current_stop_price
                        if trail.current_stop_price is not None
                        else float("inf")
                    ):
                        trail.current_stop_price = new_stop
                        should_publish = True
                        logger.debug(
                            "TrailingStop %s: 止损下移至 %.4f, price=%.4f, extreme=%.4f",
                            trail.id,
                            new_stop,
                            price,
                            trail.extreme_price,
                        )
                if (
                    trail.current_stop_price is not None
                    and price >= trail.current_stop_price
                    and transition_status(
                        trail, ConditionalOrderStatus.TRIGGERING, trail.id, "trail_stop_hit_short"
                    )
                ):
                    trigger_version = trail._version
                    should_publish = True

    if should_publish:
        mgr._publish_update(trail)

    if trigger_version is not None:
        # R-03 FIX (2026-05-10): 改用 _metric_inc 原子递增，消除锁外 read-modify-write 竞态
        mgr._metric_inc("trigger_attempts")
        # P2-NEW-01: 记录触发延迟指标
        try:
            from my_trader_pkg.adapters.common.metric_helper import (
                observe_conditional_trigger_latency,
            )

            latency_ns = clock.wall_ns() - getattr(trail, "created_at_ns", 0)
            if latency_ns > 0:
                observe_conditional_trigger_latency(latency_ns / 1e9, "TRAILING_STOP")
        except Exception as metric_err:
            # AUDIT-07 FIX: 记录指标异常而非静默吞掉
            logger.debug("条件单触发延迟指标记录失败: %s", metric_err)
        _trigger_trailing_stop(mgr, trail, price, expected_version=trigger_version)


# ---------------------------------------------------------------------------
# 内部辅助（submit / trigger）
# ---------------------------------------------------------------------------


def _trigger_trailing_stop(
    mgr: Any, trail: Any, price: float, expected_version: int | None = None
) -> None:
    """触发 TrailingStop 止损单.

    C-01 FIX: 通过 expected_version 参数接收锁内捕获的版本号，
    在二次校验时比对，确保锁外调用期间状态未被并发修改。
    """
    from my_trader_pkg.conditional.conditional_shared import (
        ConditionalOrderStatus,
        transition_status,
    )

    logger.info(
        "TrailingStop %s: 止损触发! price=%.4f, stop=%s, extreme=%s",
        trail.id,
        price,
        trail.current_stop_price,
        trail.extreme_price,
    )

    with mgr._lock:
        if trail.status != ConditionalOrderStatus.TRIGGERING:
            logger.warning(
                "TrailingStop %s: 触发时状态已变为 %s，跳过", trail.id, trail.status.value
            )
            return
        if expected_version is not None and getattr(trail, "_version", 0) != expected_version:
            logger.warning(
                "TrailingStop %s: 版本号不匹配 (expected=%d, actual=%d)，跳过触发",
                trail.id,
                expected_version,
                getattr(trail, "_version", 0),
            )
            return
        # 检查 stop_client_order_id 是否已被并发调用抢占。
        # 先检查再原子设置 sentinel，确保同一时刻只有一个调用者能"认领"此槽位。
        # 注意：仅检查不设值存在 TOCTOU 竞态窗口 ——两个线程可能都读到 None，都通过检查，
        # 然后分别在 submit_limit_order 中覆写对方已提交的真实 coid，导致重复下单。
        if trail.stop_client_order_id:
            logger.warning(
                "TrailingStop %s: stop_client_order_id 已被设置 (%s)，并发触发已被拦截，跳过",
                trail.id,
                trail.stop_client_order_id,
            )
            return
        trail.stop_client_order_id = _PENDING_COID_SENTINEL

    # MS-B-08：exec_client 未接线时区分两种形态 —— 已接线 plain_submit 钩子的
    # 运行（服务已把出腿桥到提交通道）不得假绿 TRIGGERED：fail-closed 置 FAILED
    # 并让失败可见；纯 DRY-RUN 状态机（无任何提交通道）保持既有 TRIGGERED
    # 模拟语义（ConditionalOrderManager docstring 文档化设计）。
    plain = mgr.plain_submit if hasattr(mgr, "plain_submit") else None
    plain_wired = callable(plain) and not type(plain).__module__.startswith("unittest.mock")

    if mgr._exec_client is None and plain_wired:
        with mgr._lock:
            if transition_status(
                trail, ConditionalOrderStatus.FAILED, trail.id, "trail_no_exec_client"
            ):
                trail.stop_client_order_id = None
                trail.error_message = "执行客户端未接线（dry-run），出腿被拒绝"
                mgr._publish_update(trail)
        mgr._audit(
            "SUBMIT_SKIPPED_NO_CLIENT",
            trail.id,
            trail.type.value,
            trail.instrument_id,
            trail.strategy_id,
        )
        mgr._update_metrics("failed")
        logger.warning(
            "TrailingStop %s: 执行客户端未接线，止损出腿被拒绝（FAILED，无腿发出）", trail.id
        )
        return

    mgr._audit("TRIGGERED", trail.id, trail.type.value, trail.instrument_id, trail.strategy_id)

    if mgr._exec_client is None:
        logger.debug("TrailingStop %s: DRY-RUN 模式，跳过止损单", trail.id)
        with mgr._lock:
            if not transition_status(
                trail, ConditionalOrderStatus.TRIGGERED, trail.id, "trail_dryrun_triggered"
            ):
                trail.stop_client_order_id = None
                return
        mgr._publish_update(trail)
        mgr._update_metrics("triggered")
        return

    stop_order = {
        "instrument_id": trail.instrument_id,
        "price": trail.current_stop_price,
        "quantity": trail.quantity,
        "side": "SELL" if trail.side == "LONG" else "BUY",
        "strategy_id": trail.strategy_id,
        "time_in_force": "GTC",
        "__conditional_id": trail.id,
        "__conditional_type": trail.type.value,
    }

    if not pre_trade_risk_check(mgr, stop_order):
        # P0-03 FIX: 风控拒绝不应进入 FAILED 终态 —— 它是暂时性条件
        # （如 DailyLossGuard 下一交易日恢复），应回退到 TRAILING 状态
        # 保留触发原因，下次行情到达时重新评估
        with mgr._lock:
            if transition_status(
                trail, ConditionalOrderStatus.TRAILING, trail.id, "trail_risk_rejected_retry"
            ):
                trail.error_message = "事前风控拦截(暂缓，等待行情重新触发)"
                mgr._publish_update(trail)
            trail.stop_client_order_id = None
        logger.warning(
            "TrailingStop %s: 风控拒绝，回退到 TRAILING 等待重新触发",
            trail.id,
        )
        return

    _submit_with_retry(
        mgr,
        stop_order,
        trail,
        "stop",
        success_status=ConditionalOrderStatus.TRIGGERED,
        failed_status=ConditionalOrderStatus.FAILED,
    )
