"""持仓管理模块 (Position Management)

本目录汇聚所有持仓相关组件，提供统一的持仓读写、成本跟踪与事件分发。

核心组件
--------
**持仓权威源 (Single Source of Truth)**:
- ``PositionStore``          : 全局持仓唯一权威源（内存缓存, 线程安全）
- ``PositionSnapshot``      : 持仓快照 dataclass
- ``SourceOfTruth``         : 数据来源标记枚举

**成本跟踪**:
- ``PositionCostLedger``    : 线程安全 FIFO 持仓成本账本（long/short 双账本）
- ``record_buy()``          : 记录 BUY 成本到 FIFO 队列
- ``record_sell()``         : SELL 按 FIFO 出队匹配, 返回 PnL 增量
- ``mtm_single()``          : 单标的未实现盈亏
- ``mtm_all()``             : 所有持仓未实现盈亏合计
- ``adjust_for_corporate_action()``: 公司行为调整（分红送股/配股/转股）

**事件分发**:
- ``PositionFeed``          : 统一持仓事件分发总线（PositionStore 唯一写入方）
- ``TradeCallback``         : 成交回调类型
- ``PositionUpdateCallback``: 仓位更新回调类型

**辅助**:
- ``get_avg_cost()``        : 获取标的平均成本（来源 = PositionStore;原 fund_query "柜台优先"分支为从未生效的死代码,已于 audit/opus48-20260615 删除)
- ``get_position_store()``  : 获取全局 PositionStore 单例
- ``get_position_cost_ledger()``: 获取全局 PositionCostLedger 单例
- ``force_sync_from_store()``   : 强制 PositionCostLedger 与 PositionStore 对齐

用法::

    from position import (
        PositionStore, get_position_store,
        PositionCostLedger, get_position_cost_ledger,
        PositionFeed,
        record_buy, record_sell, mtm_all,
    )

    store = get_position_store()
    pos = store.get("600000.SH")
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

# 惰性导出，避免 ``import position.xxx`` 先跑完全部门面再经根层 shim 绕回。
_EXPORTS: dict[str, tuple[str, str]] = {
    "AllPositionsProvider": (".position_feed", "AllPositionsProvider"),
    "PositionCostLedger": (".position_tracker", "PositionCostLedger"),
    "PositionDiff": (".position_converter", "PositionDiff"),
    "PositionFeed": (".position_feed", "PositionFeed"),
    "PositionProvider": (".position_feed", "PositionProvider"),
    "PositionSnapshot": (".position_source_of_truth", "PositionSnapshot"),
    "PositionStore": (".position_source_of_truth", "PositionStore"),
    "PositionUpdateCallback": (".position_feed", "PositionUpdateCallback"),
    "SourceOfTruth": (".position_source_of_truth", "SourceOfTruth"),
    "TradeCallback": (".position_feed", "TradeCallback"),
    "adjust_for_corporate_action": (".position_tracker", "adjust_for_corporate_action"),
    "CorporateActionEvent": (".corporate_actions", "CorporateActionEvent"),
    "CorporateActionService": (".corporate_actions", "CorporateActionService"),
    "apply_xtdata_factors": (".corporate_actions", "apply_xtdata_factors"),
    "compare_positions": (".position_converter", "compare_positions"),
    "force_sync_from_store": (".position_tracker", "force_sync_from_store"),
    "fund_positions_to_snapshots": (".position_converter", "fund_positions_to_snapshots"),
    "get_avg_cost": (".position_tracker", "get_avg_cost"),
    "get_position_cost_ledger": (".position_tracker", "get_position_cost_ledger"),
    "get_position_store": (".position_source_of_truth", "get_position_store"),
    "mtm_all": (".position_tracker", "mtm_all"),
    "mtm_single": (".position_tracker", "mtm_single"),
    "record_buy": (".position_tracker", "record_buy"),
    "record_sell": (".position_tracker", "record_sell"),
    "reset_position_cost_ledger": (".position_tracker", "reset_position_cost_ledger"),
    "reset_position_store": (".position_source_of_truth", "reset_position_store"),
    "restore_costs_into": (".position_tracker", "restore_costs_into"),
    "serialize_costs": (".position_tracker", "serialize_costs"),
    "snapshot_to_counterparty_dict": (".position_converter", "snapshot_to_counterparty_dict"),
}


def __getattr__(name: str) -> Any:
    spec = _EXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr = spec
    value = getattr(import_module(mod_name, __name__), attr)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "AllPositionsProvider",
    # Cost Ledger
    "PositionCostLedger",
    "PositionDiff",
    # Event Feed
    "PositionFeed",
    "PositionProvider",
    # Source of Truth
    "PositionSnapshot",
    "PositionStore",
    "PositionUpdateCallback",
    "SourceOfTruth",
    "TradeCallback",
    "adjust_for_corporate_action",
    "CorporateActionEvent",
    "CorporateActionService",
    "apply_xtdata_factors",
    "compare_positions",
    "force_sync_from_store",
    # Broker Position Converter (B-05)
    "fund_positions_to_snapshots",
    "get_avg_cost",
    "get_position_cost_ledger",
    "get_position_store",
    "mtm_all",
    "mtm_single",
    "record_buy",
    "record_sell",
    "reset_position_cost_ledger",
    "reset_position_store",
    "restore_costs_into",
    "serialize_costs",
    "snapshot_to_counterparty_dict",
]
