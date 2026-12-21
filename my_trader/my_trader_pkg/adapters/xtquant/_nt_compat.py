"""xtquant 适配器 NautilusTrader 2.0.0rc7 符号单源（rc7 静态导入）.

P1-b 原子候选起本项目只运行 rc7：模型/枚举/标识符/对象全部由
``nautilus_trader.model`` 顶层导出，``Cache/Clock/MessageBus`` 在
``nautilus_trader.common``，``InstrumentProvider`` 在
``nautilus_trader.live.providers``，执行客户端配置为
``nautilus_trader.config.ExecutionClientConfig``，执行命令为
``nautilus_trader.live.SubmitOrder/SubmitOrderList``。

1.231 的 ``model.data/enums/identifiers/objects/book``、``cache.cache``、
``common.component/providers``、``live.config`` 子模块双栈回退**及**动态
``model_type(name)`` 解析/``LiveClock`` 旧名别名均已删除（用户裁决：过渡/
兼容代码彻底删除）；符号缺失时静态导入直接 ``ImportError``（fail-closed）。
"""

from __future__ import annotations

from nautilus_trader.common import Cache, Clock, MessageBus
from nautilus_trader.config import ExecutionClientConfig
from nautilus_trader.live import SubmitOrder, SubmitOrderList
from nautilus_trader.live.providers import InstrumentProvider
from nautilus_trader.model import AccountBalance, AccountId, AccountType
from nautilus_trader.model import AggressorSide, BookAction, BookOrder, BookType
from nautilus_trader.model import ClientId, ClientOrderId, Currency, CustomData
from nautilus_trader.model import DataType, InstrumentId, InstrumentStatus
from nautilus_trader.model import LiquiditySide, MarketStatusAction, Money
from nautilus_trader.model import OmsType, OrderBook, OrderBookDelta
from nautilus_trader.model import OrderBookDeltas, OrderBookDepth, OrderSide
from nautilus_trader.model import OrderStatus, OrderType, PositionSide, Price
from nautilus_trader.model import Quantity, QuoteTick, RecordFlag, StrategyId
from nautilus_trader.model import TimeInForce, TradeId, TradeTick, TraderId
from nautilus_trader.model import Venue, VenueOrderId

#: rc7 无 ``model.currencies.CNY`` 常量，按 rc7 公共 API 构造。
CNY = Currency.from_str("CNY")

__all__ = [
    "AccountBalance",
    "AccountId",
    "AccountType",
    "AggressorSide",
    "BookAction",
    "BookOrder",
    "BookType",
    "CNY",
    "Cache",
    "ClientId",
    "ClientOrderId",
    "Clock",
    "Currency",
    "CustomData",
    "DataType",
    "ExecutionClientConfig",
    "InstrumentId",
    "InstrumentProvider",
    "InstrumentStatus",
    "LiquiditySide",
    "MarketStatusAction",
    "MessageBus",
    "Money",
    "OmsType",
    "OrderBook",
    "OrderBookDelta",
    "OrderBookDeltas",
    "OrderBookDepth",
    "OrderSide",
    "OrderStatus",
    "OrderType",
    "PositionSide",
    "Price",
    "Quantity",
    "QuoteTick",
    "RecordFlag",
    "StrategyId",
    "SubmitOrder",
    "SubmitOrderList",
    "TimeInForce",
    "TradeId",
    "TradeTick",
    "TraderId",
    "Venue",
    "VenueOrderId",
]
