"""业务快照装配：读取明确注入的权威视图，不把未接线或查询失败当作空仓。"""

from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from typing import Any


def snapshot_not_ready() -> dict[str, Any]:
    """节点尚未提供真实业务读取能力时，REQ_SNAPSHOT 必须返回失败。"""
    raise RuntimeError("业务快照尚未接线或恢复尚未完成")


def _read_rows(provider: Callable[[], list[dict[str, Any]]], label: str) -> list[dict[str, Any]]:
    rows = provider()
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise TypeError(f"{label}快照必须是完整的对象列表")
    return deepcopy(rows)


def portfolio_position_snapshot(
    portfolio_access: Any, converter: Callable[[Any], dict[str, Any]]
) -> list[dict[str, Any]]:
    """经已有仓位权威读取完整对象，再做只读 wire 转换；不另维护状态。"""
    positions = portfolio_access.get_complete_position_objects()
    if positions is None:
        raise RuntimeError("完整持仓快照尚未就绪")
    result = []
    for position in positions:
        row = converter(position)
        if not isinstance(row, dict):
            raise TypeError("持仓 wire 转换失败，拒绝发布部分快照")
        result.append(row)
    return result


def bind_business_snapshot_provider(
    dispatcher: Any,
    strategies_by_name: dict[str, Any],
    *,
    order_snapshot_provider: Callable[[], list[dict[str, Any]]],
    position_snapshot_provider: Callable[[], list[dict[str, Any]]],
    strategy_status_provider: Callable[[Any], str] | None = None,
) -> None:
    """在节点完成权威源接线后绑定；provider 在同一事件循环同步读回。

    订单 provider 读取当前订单视图；持仓 provider 必须来自 PortfolioAccess /
    既有持仓权威读取接口。此处不扫描诊断快照，也不以累计成交猜测当前持仓。
    同步执行期间无 await，不能在两个列表之间插入本循环内的交易更新。
    """

    def provide() -> dict[str, Any]:
        orders = _read_rows(order_snapshot_provider, "订单")
        positions = _read_rows(position_snapshot_provider, "持仓")
        status_provider = strategy_status_provider
        if status_provider is None:
            from my_trader_pkg.engine.engine_assembly import _strategy_status_str

            status_provider = _strategy_status_str
        strategies = [
            {"strategy_id": key, "status": status_provider(strategy)}
            for key, strategy in strategies_by_name.items()
        ]
        return {
            "strategies": strategies,
            "orders": orders,
            "positions": positions,
            "snapshot_complete": True,
        }

    dispatcher.set_snapshot_provider(provide)
