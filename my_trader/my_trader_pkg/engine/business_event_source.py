"""官方公开事件回调与缓存历史的统一项目交付源。"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from pathlib import Path
from typing import Any

from nautilus_trader.common import DataActor

from my_trader_pkg.adapters.nautilus_to_wire import nt_order_event_to_wire
from my_trader_pkg.engine.business_event_delivery import BusinessEventDelivery, DeliveryIncomplete

logger = logging.getLogger(__name__)


class EventDeliveryActor(DataActor):
    """策略停机不停止本源；最终排空必须在策略停机之后、缓存销毁之前。"""

    def __new__(cls, *args: Any, **kwargs: Any) -> EventDeliveryActor:
        return super().__new__(cls)

    def __init__(self, path: str | Path, *, simulation: bool = False) -> None:
        super().__init__()
        self.delivery = BusinessEventDelivery(path)
        self.delivery.source = self
        self._source_cache: Any = None
        self._async_task: asyncio.Task | None = None
        self.drained = False
        self.last_error: str | None = None
        self.simulation = simulation
        # 生产交付失败必须立即收紧交易闸；不能仅记录日志后继续接受新单。
        self._delivery_failed = False
        self._delivery_failure_reason: str | None = None
        self._bar_types: set[Any] = set()
        self._catch_up_timer_registered = False
        self._analytics_bound = False
        # 重放中因状态机无法重建而被跳过的订单事件计数（2026-12-02 现场：重放过期订单
        # 事件曾把整条 web-orders 交付打成「不可下单」，改为跳过 + 计数 + 告警）。
        self.skipped_replay_events = 0

    @property
    def delivery_healthy(self) -> bool:
        """返回业务事实交付是否仍可证明。

        回测/仿真保留原有可测试语义；生产路径一旦出现未确认收据或持久化
        异常即永久阻断本进程新单，直到进程重启并重新完成装配。
        """
        return not self._delivery_failed

    def _mark_delivery_failure(self, operation: str, exc: BaseException) -> None:
        self.last_error = f"{type(exc).__name__}: {exc}"
        self._delivery_failed = True
        self._delivery_failure_reason = f"{operation}: {self.last_error}"
        if not self.simulation:
            from my_trader_pkg.risk.trading_halt import halt_trading

            halt_trading(f"business_event_delivery:{operation}:{type(exc).__name__}")
        logger.exception("业务事实交付失败，已进入不可下单状态: %s", operation)

    def _on_async_delivery_done(self, task: asyncio.Task) -> None:
        if task.cancelled():
            self._mark_delivery_failure("refresh-async", DeliveryIncomplete("异步交付任务被取消"))
            return
        try:
            failure = task.exception()
        except asyncio.CancelledError:
            return
        if failure is not None:
            self._mark_delivery_failure("refresh-async", failure)

    def observe_bars(self, bar_types: Any) -> None:
        self._bar_types.update(bar_types)

    def set_cache(self, cache: Any) -> None:
        self._source_cache = cache

    def bind_event_bridge(self, bridge: Any) -> None:
        """分析消费者独立确认，显示发送失败不令分析重复计算。"""
        if self._analytics_bound:
            return
        from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot
        from my_trader_pkg.execution.tca import engine as tca
        from my_trader_pkg.strategy_support.attribution import engine as attribution

        snapshot = get_engine_snapshot()
        tca.configure_recovery(snapshot)
        attribution.configure_recovery(snapshot)

        def tca_order(event: Any) -> None:
            wire = self.order_wire(event)
            if wire is not None:
                tca.on_order_event(wire)

        def attribute_order(event: Any) -> None:
            wire = self.order_wire(event)
            if wire is not None:
                attribution.on_order_event(wire)

        self.delivery.subscribe("tca", tca_order)
        self.delivery.subscribe("attribution-orders", attribute_order)
        self.delivery.subscribe_positions("attribution-positions", attribution.on_position_update)
        tca.set_publish(bridge.publish_tca)
        attribution.set_publish(bridge.publish_attribution)
        self._analytics_bound = True

    def bind_strategy(self, strategy: Any) -> Any:
        strategy._business_event_source = self
        config = getattr(strategy, "config", None)
        bar_type = getattr(config, "bar_type", None)
        if bar_type is not None:
            self._bar_types.add(bar_type)
        self._bar_types.update(getattr(config, "bar_types", ()))
        return strategy

    def on_start(self) -> None:
        if self._source_cache is None:
            self.set_cache(self.cache)
        if self.simulation:
            for bar_type in self._bar_types:
                self.subscribe_bars(bar_type)
            if not self._bar_types:
                self.clock.set_timer(
                    name="business-fact-catch-up",
                    interval=timedelta(milliseconds=50),
                    callback=self.on_time_event,
                )
                self._catch_up_timer_registered = True
        else:
            self.clock.set_timer(
                name="business-fact-catch-up",
                interval=timedelta(milliseconds=50),
                callback=self.on_time_event,
            )
            self._catch_up_timer_registered = True
        self._refresh()

    def on_bar(self, bar: Any) -> None:
        self._refresh()

    def on_time_event(self, event: Any) -> None:
        self._refresh()

    def _refresh(self) -> None:
        self.drained = False
        failures: list[str] = []
        for operation in (
            lambda: self.delivery.catch_up(self._source_cache),
            self._capture_positions,
            self.delivery.deliver,
        ):
            try:
                operation()
            except Exception as exc:
                failures.append(f"{type(exc).__name__}: {exc}")
                self._mark_delivery_failure("refresh", exc)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is not None and (self._async_task is None or self._async_task.done()):
            if self._async_task is not None:
                try:
                    self._async_task.result()
                except Exception as exc:
                    failures.append(f"{type(exc).__name__}: {exc}")
                    self._mark_delivery_failure("refresh-async", exc)
            self._async_task = loop.create_task(self.delivery.deliver_async())
            self._async_task.add_done_callback(self._on_async_delivery_done)
        self.last_error = "; ".join(failures) if failures else None

    def on_order_event(self, event: Any) -> None:
        self.drained = False
        try:
            order = None
            if self._source_cache is not None:
                order = self._source_cache.order(event.client_order_id)
            if order is not None:
                self.delivery.capture_order(order, replayed=False)
            else:
                self.delivery.record(event, replayed=False)
            self.delivery.deliver()
        except Exception as exc:
            self._mark_delivery_failure("order", exc)

    def on_position_event(self, event: Any) -> None:
        # 原始持仓回调仅触发读取当前权威对象，不制造历史PositionEvent。
        self.drained = False
        try:
            self._capture_positions()
            self.delivery.deliver()
        except Exception as exc:
            self._mark_delivery_failure("position", exc)

    def _capture_positions(self) -> None:
        if self._source_cache is None:
            return
        for position in self._source_cache.positions():
            self.delivery.update_position(self.position_to_wire(position))

    def position_to_wire(self, position: Any) -> dict[str, Any]:
        """只转换传入对象；展示查询由PortfolioAccess提供完整代次。"""
        realized = position.realized_pnl
        unrealized: float | None = None
        if self._source_cache is not None:
            quote = self._source_cache.quote(position.instrument_id)
            if quote is not None:
                mark = quote.bid_price if position.is_long else quote.ask_price
                unrealized = position.unrealized_pnl(mark).as_double()
        if position.is_closed:
            unrealized = 0.0
        return {
            "position_id": str(position.id),
            "instrument_id": str(position.instrument_id),
            "strategy_id": str(position.strategy_id),
            "account_id": str(position.account_id),
            "side": "LONG" if position.entry.name == "BUY" else "SHORT",
            "quantity": abs(float(position.signed_qty)),
            "signed_qty": float(position.signed_qty),
            "avg_entry_price": float(position.avg_px_open),
            "avg_px_open": float(position.avg_px_open),
            "realized_pnl": realized.as_double() if realized is not None else 0.0,
            "unrealized_pnl": unrealized,
            "valuation_available": unrealized is not None,
            "margin_used": 0.0,
            "timestamp_ns": int(position.ts_last),
        }

    def positions_snapshot(self) -> list[dict[str, Any]]:
        return list(self.delivery.list_state("positions").values())

    def order_wire(self, event: Any) -> dict[str, Any] | None:
        """使用官方Order重建该事件当时的累计值，不能借最终状态伪造中间态。"""
        payload = type(event).to_dict(event)
        order = self._source_cache.order(event.client_order_id) if self._source_cache else None
        history = order.events() if order is not None else []
        historical = bool(history and history[-1].event_id != event.event_id)
        if self.delivery.is_replaying or order is None or historical:
            spec = self.delivery.load_state("order-specs", str(event.client_order_id))
            init_event = self.delivery.load_state("order-init-events", str(event.client_order_id))
            if spec is None:
                raise DeliveryIncomplete(f"订单初始化资料缺失: {event.client_order_id}")
            from nautilus_trader import model

            type_names = {
                "MARKET": "MarketOrder",
                "LIMIT": "LimitOrder",
                "STOP_MARKET": "StopMarketOrder",
                "STOP_LIMIT": "StopLimitOrder",
                "MARKET_TO_LIMIT": "MarketToLimitOrder",
                "MARKET_IF_TOUCHED": "MarketIfTouchedOrder",
                "LIMIT_IF_TOUCHED": "LimitIfTouchedOrder",
                "TRAILING_STOP_MARKET": "TrailingStopMarketOrder",
                "TRAILING_STOP_LIMIT": "TrailingStopLimitOrder",
            }
            cls = getattr(model, type_names[str(spec["type"])])
            if init_event is not None:
                spec = dict(spec)
                spec["quantity"] = init_event["quantity"]
                spec["side"] = init_event["order_side"]
                if init_event.get("price") is not None:
                    spec["price"] = init_event["price"]
            order = cls.from_dict(spec)
            originals = self.delivery.order_events(str(event.client_order_id), str(event.event_id))
            if history:
                # 当前缓存订单可能已被本次启动对账按同一 client_order_id 重新物化，事件号与
                # 上一进程落盘的耐久事实不同（2026-12-02 实盘：补交旧事实时这里的无默认值
                # next() 抛 StopIteration，被当成致命交付失败并急停引擎）。只有缓存确实含该
                # 事件时才用缓存前缀；否则按耐久事实投影，事实缺失由 order_events() 抛
                # DeliveryIncomplete 保留失败可见性，不得冒充成功。
                index = next(
                    (i for i, value in enumerate(history) if value.event_id == event.event_id),
                    None,
                )
                if index is None:
                    logger.warning(
                        "订单当前缓存未含待交付事件号，按耐久事实投影: order=%s event=%s",
                        event.client_order_id,
                        event.event_id,
                    )
                else:
                    originals = history[: index + 1]
            replay_skipped = False
            for original in originals:
                if type(original).__name__ == "OrderInitialized":
                    continue
                # 2026-12-02 现场：重放过期订单事件时 apply() 会抛
                # ``RuntimeError: Invalid order state transition``（快照/历史缺口导致
                # 状态机不回放），异常冒到交付层即``业务事实交付失败``——
                # 整条 ``web-orders`` 管线被打成不可下单（fail-closed 方向对，代价过大）。
                # 重放属于**补写历史**，单条历史不可重建不该毒化实时交付：
                # 跳过该条 + 计数 + 告警，让队列继续排空；实时（非重放）路径保持严格。
                try:
                    order.apply(original)
                except RuntimeError as exc:
                    if not self.delivery.is_replaying:
                        raise
                    self.skipped_replay_events += 1
                    logger.warning(
                        "重放订单事件无法重建状态转移，已跳过（不毒化交付管线）: "
                        "client_order_id=%s event_id=%s 原因=%s",
                        event.client_order_id,
                        event.event_id,
                        exc,
                    )
                    replay_skipped = True
                    break
            if replay_skipped:
                return None
        wire = nt_order_event_to_wire(payload, order=order)
        if wire is not None:
            if order is not None:
                wire["quantity"] = float(order.quantity)
                wire["side"] = order.side.name
                wire["order_type"] = order.order_type.name
                wire["commission"] = sum(
                    value.commission.as_double()
                    for value in order.events()
                    if type(value).__name__ == "OrderFilled" and value.commission is not None
                )
            wire["event_id"] = str(event.event_id)
            wire["replayed"] = self.delivery.is_replaying
        return wire

    def orders_snapshot(self) -> list[dict[str, Any]]:
        if self._source_cache is None:
            raise DeliveryIncomplete("订单缓存尚未绑定")
        result: list[dict[str, Any]] = []
        for order in self._source_cache.orders():
            history = order.events()
            for event in reversed(history):
                wire = nt_order_event_to_wire(type(event).to_dict(event), order=order)
                if wire is not None:
                    result.append(wire)
                    break
        return result

    def drain(self) -> None:
        self.drained = False
        if self._source_cache is None:
            raise DeliveryIncomplete("未绑定缓存，无法证明排空")
        if self._async_task is not None:
            if not self._async_task.done():
                raise DeliveryIncomplete("异步消费仍在运行")
            self._async_task.result()
        self.delivery.catch_up(self._source_cache)
        self._capture_positions()
        self.delivery.deliver()
        self.delivery.assert_drained()
        self.drained = True

    def on_stop(self) -> None:
        if self._catch_up_timer_registered:
            self.clock.cancel_timer("business-fact-catch-up")
            self._catch_up_timer_registered = False
        self.drain()

    def close(self) -> None:
        try:
            if not self.drained:
                raise DeliveryIncomplete("缓存销毁前尚未证明最终排空")
        finally:
            self.delivery.close()


def install_business_event_source(
    node: Any, *, path: str | Path | None = None
) -> EventDeliveryActor:
    if path is None:
        from my_trader_pkg.engine.persistence import resolved_state_db_path

        path = resolved_state_db_path()
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    from nautilus_trader.backtest import BacktestEngine

    # 测试/插桩可能临时把 ``nautilus_trader.backtest.BacktestEngine`` 替换为
    # MagicMock；此时它不是 ``isinstance`` 的第二参数，不能让业务事件源
    # 在安装阶段因类型探测抛出 TypeError。真实 wheel 仍按官方类型判定。
    backtest_type = BacktestEngine if isinstance(BacktestEngine, type) else None
    source = EventDeliveryActor(
        path,
        simulation=backtest_type is not None and isinstance(node, backtest_type),
    )
    node.add_actor(source)
    return source
