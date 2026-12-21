"""华鑫条件单 NautilusTrader Actor 包装 — 从 conditional_orders.py 抽出（G-5 第五刀, 2026-06-20）.

``ConditionalOrderActor`` 把 ``ConditionalOrderManager`` 接入 NautilusTrader
MessageBus: 订阅 ``data.quotes.*`` / ``events.order.*`` 驱动 Manager 状态机, 并跑
时间监控循环检测 SimpleConditionalOrder 的 TIME_AT 触发与 expire 过期。Actor 与
Manager 是组合关系（构造期传入 manager, 不构造 / 不 isinstance Manager）, 故整体
下沉为独立模块, conditional_orders.py 只剩纯引擎 Manager。

循环导入处理: ``manager`` 类型注解在 ``from __future__ import annotations`` 下是
惰性字符串, 运行期不求值, 仅 ``TYPE_CHECKING`` 时从 conditional_orders import;
conditional_orders.py 在文件底部（Manager 定义之后）re-export
``ConditionalOrderActor`` 给 engine_assembly / 测试, 破环。类体逐字搬移, 行为不变。
"""

from __future__ import annotations

from datetime import timedelta
import logging
from typing import TYPE_CHECKING, Any

from .conditional_actor_wire import _enrich_wire_with_limit_fields, _event_to_dict
from .conditional_shared import NAUTILUS_AVAILABLE

if TYPE_CHECKING:
    from .conditional_orders import ConditionalOrderManager

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# NautilusTrader Actor 包装
# ---------------------------------------------------------------------------

if TYPE_CHECKING:
    from nautilus_trader.common import DataActor as _NTActor
else:
    try:
        from nautilus_trader.common import DataActor as _NTActor
    except ImportError:  # 无 NT 运行时占位基类（本 Actor 仅在 NT 可用时实例化）
        globals().update(_NTActor=object)


class ConditionalOrderActor(_NTActor):
    """NautilusTrader Actor 包装，将条件单管理器接入 MessageBus.

    订阅 ``data.quotes.*`` 获取行情，订阅 ``events.order.*`` 获取订单事件，
    驱动 ConditionalOrderManager 的状态机.同时运行时间监控循环检测
    SimpleConditionalOrder 的 TIME_AT 触发和 expire_at 过期.

    Parameters
    ----------
    manager : ConditionalOrderManager
        条件单管理器实例.
    """

    _SIMPLE_MONITOR_INTERVAL = 1.0

    def __new__(cls, manager: ConditionalOrderManager) -> ConditionalOrderActor:
        return super().__new__(cls)

    def __init__(self, manager: ConditionalOrderManager) -> None:
        if NAUTILUS_AVAILABLE:
            super().__init__()
        self._manager = manager
        self._time_monitor_active = False
        # R4-05 FIX: 缓存 MarketDataView 引用，避免每次 _on_quote 重复查找 singleton
        self._mdv: Any = None
        self._business_events: Any = None
        self._quote_instruments: set[Any] = set()

    def set_business_events(self, delivery: Any) -> None:
        self._business_events = delivery

    def on_start(self) -> None:
        if not NAUTILUS_AVAILABLE:
            return
        if self._business_events is None:
            raise RuntimeError("条件单 Actor 缺少业务交付入口")
        self._business_events.subscribe("simple-conditional-orders", self._on_order)
        from nautilus_trader.model import InstrumentId

        for cached in self.cache.instruments():
            instrument = InstrumentId.from_str(str(cached.id))
            self.subscribe_quotes(instrument)
            self._quote_instruments.add(instrument)
        self.clock.set_timer(
            name="conditional-time-monitor",
            interval=timedelta(seconds=self._SIMPLE_MONITOR_INTERVAL),
            callback=self.on_time_event,
        )
        self._time_monitor_active = True

    def on_quote(self, quote: Any) -> None:
        self._on_quote(quote)

    def on_stop(self) -> None:
        if self._time_monitor_active:
            self.clock.cancel_timer("conditional-time-monitor")
            self._time_monitor_active = False
        if self._business_events is not None:
            self._business_events.unsubscribe("simple-conditional-orders")
        for instrument in self._quote_instruments:
            self.unsubscribe_quotes(instrument)
        self._quote_instruments.clear()
        self._mdv = None

    def on_time_event(self, event: Any) -> None:
        """由正式 NT 时钟驱动，回测和实盘使用各自节点时钟。"""
        self._manager._check_simple_time_triggers()

    def _on_quote(self, event: Any) -> None:  # pragma: no cover
        wire = _event_to_dict(event)
        if wire:
            if self._mdv is None:
                try:
                    from my_trader_pkg.market.market_data_view import get_market_data_view

                    self._mdv = get_market_data_view()
                except Exception:
                    self._mdv = False  # sentinel: unavailable
            _enrich_wire_with_limit_fields(wire, self._mdv)
            self._manager.on_quote(wire)

    def _on_order(self, event: Any) -> None:
        # P0-004 FIX: 直接喂 NT 事件 dict —— nt_event_to_dict 产出的 dict 带
        # "type"=NT 事件类名（OrderFilled / OrderRejected / OrderCanceled），
        # 正好命中 conditional_shared._FILLED_EVENTS 等白名单。
        # 原实现先过 nt_order_event_to_wire（面向 Web wire 格式，剥掉 "type"、
        # 改放 "status"）→ on_order_event 的 event.get("type") 取到空串 →
        # TrailingStop/SimpleConditionalOrder 子单回报永不被识别、止损撤单
        # 与完成状态永不落地（Phase 7 前同因 OCO/Bracket 双成交风险）。
        nt_dict = _event_to_dict(event)
        if nt_dict:
            self._manager.on_order_event(nt_dict)

    def set_execution_client(self, client: Any) -> None:
        self._manager.set_execution_client(client)

    def set_event_bridge(self, bridge: Any) -> None:
        self._manager.set_event_bridge(bridge)

    def set_risk_engine(self, engine: Any) -> None:
        self._manager.set_risk_engine(engine)

    def set_circuit_breaker(self, cb: Any) -> None:
        self._manager.set_circuit_breaker(cb)

    def set_daily_loss_guard(self, guard: Any) -> None:
        self._manager.set_daily_loss_guard(guard)

    def set_position_guard(self, guard: Any) -> None:
        self._manager.set_position_guard(guard)

    def get_metrics(self) -> dict[str, Any]:
        return self._manager.get_metrics()

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._manager.get_audit_log(limit)
