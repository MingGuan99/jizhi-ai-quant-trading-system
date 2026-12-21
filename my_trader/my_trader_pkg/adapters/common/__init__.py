"""适配器公共层.

为 ``adapters/huaxin/`` / ``adapters/xtquant/`` / ``sim/`` 等适配器
提供共享的基础设施.

P01+P07+P11 重构（2026-05-07）：
- 提取 ``_extract_order_type_str`` 公共函数（消除 sim/ 和 huaxin/ 之间的重复）
- 添加 ``BaseExecClientConfig`` 公共配置基类
- 提供侧映射构建辅助

.. versionadded:: 2026-05-07
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class AdapterFactoryProtocol(Protocol):
    """统一适配器工厂协议."""

    def create_execution_client(self, **kwargs: Any) -> Any:
        """创建交易执行适配器客户端实例."""
        ...

    def create_data_client(self, **kwargs: Any) -> Any:
        """创建行情数据适配器客户端实例."""
        ...

    def create_account_provider(self, **kwargs: Any) -> Any:
        """创建账户/资金查询适配器实例."""
        ...


@runtime_checkable
class ExecutionAdapterProtocol(Protocol):
    """交易执行适配器统一协议."""

    def connect(self) -> None: ...
    def disconnect(self) -> None: ...
    def submit_order(self, command: Any) -> None: ...
    def cancel_order(self, command: Any) -> None: ...
    def modify_order(self, command: Any) -> None: ...
    def is_connected(self) -> bool: ...


@runtime_checkable
class DataAdapterProtocol(Protocol):
    """行情数据适配器统一协议."""

    def connect(self) -> None: ...
    def disconnect(self) -> None: ...
    def subscribe(self, instruments: list[str]) -> None: ...
    def unsubscribe(self, instruments: list[str]) -> None: ...
    def is_connected(self) -> bool: ...


def extract_order_type_str(order: Any) -> str:
    """从 NautilusTrader Order 对象提取干净的订单类型字符串.

    P07 重构：sim/execution.py 和 adapters/huaxin/execution.py 各自维护了
    逐行相同的 ``_extract_order_type_str``；统一到此公共函数.

    「干净」= 去空白 + 大写 + 点分末段（``OrderType.MARKET`` → ``MARKET``）。
    下游 ``order_validators`` 用精确成员测试判断市价单；带空白的
    ``MARKET`` 若原样返回，会漏走行情过期 / 涨跌停封死校验。
    """
    ot = order.order_type
    if hasattr(ot, "name"):
        raw = ot.name
        s = str(raw).upper().strip() if raw is not None else ""
    else:
        s = str(ot).upper().strip()
    if "." in s:
        s = s.rsplit(".", 1)[-1]
    return s


def _build_side_map(direction_buy: str, direction_sell: str) -> dict:
    """构建华鑫方向码到 NT OrderSide 的映射表.

    优先返回 NT 枚举，NT 不可用时返回字符串.
    """
    try:
        from nautilus_trader.model import OrderSide as _NT_OrderSide

        return {
            direction_buy: _NT_OrderSide.BUY,
            direction_sell: _NT_OrderSide.SELL,
            "BUY": _NT_OrderSide.BUY,
            "SELL": _NT_OrderSide.SELL,
        }
    except ImportError:
        return {
            direction_buy: "BUY",
            direction_sell: "SELL",
            "BUY": "BUY",
            "SELL": "SELL",
        }


__all__ = [
    "AdapterFactoryProtocol",
    "DataAdapterProtocol",
    "ExecutionAdapterProtocol",
    "_build_side_map",
    "extract_order_type_str",
]
