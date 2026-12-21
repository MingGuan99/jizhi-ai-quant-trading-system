"""对账模块 (Reconciliation)

本目录汇聚所有对账相关组件，覆盖信号对账、日终对账与基础设施。

核心组件
--------
**信号对账**:
- ``SignalReconciler``     : 实盘与回测信号对账器（方向、时间窗、延迟、数量偏离和事件交易日分桶）
- ``ReconSignal``          : 对账信号 dataclass
- ``ReconReport``          : 对账报告 dataclass
- ``get_signal_reconciler()``: 全局信号对账器单例

**日终对账**:
- ``EodReconciler``        : 日终对账器（持仓/成交/资金 vs 柜台, 生成报告）
- ``DailyTradeJournal``    : 日内成交日志（实时记录 + SQLite 持久化, 午盘复盘用）
- ``get_daily_journal()``  : 获取全局 DailyTradeJournal 单例

**基础设施** (imported from common.reconciliation_base):
- ``ReconThreshold``       : 对账阈值配置 dataclass
- ``DEFAULT_THRESHOLD``    : 默认阈值
- ``save_json_report()``   : 统一 JSON 报告持久化
- ``format_md_table()``    : Markdown 表格生成
- ``load_json_report()``   : JSON 报告加载

用法::

    from reconciliation import (
        SignalReconciler, get_signal_reconciler,
        EodReconciler, DailyTradeJournal, get_daily_journal,
        ReconThreshold, save_json_report,
    )

    # 信号对账
    sr = get_signal_reconciler()
    sr.record_live_signal("strat_a", "600000.SH", "BUY", ts=1234567890)
    report = sr.daily_report("strat_a", "2024-01-15")

    # 日终对账
    journal = get_daily_journal()
    eod = EodReconciler(journal)
    report = eod.generate_report()
    eod.save_report(report)
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

# 惰性导出，避免 ``import reconciliation.xxx`` 先跑完全部门面再经根层 shim 绕回。
_EXPORTS: dict[str, tuple[str, str]] = {
    "DEFAULT_THRESHOLD": ("my_trader_pkg.common.reconciliation_base", "DEFAULT_THRESHOLD"),
    "DailyTradeJournal": (".eod_reconciliation", "DailyTradeJournal"),
    "EodReconciler": (".eod_reconciliation", "EodReconciler"),
    "ReconReport": (".signal_reconciliation", "ReconReport"),
    "ExecutionOutcome": (".signal_reconciliation", "ExecutionOutcome"),
    "ReconSignal": (".signal_reconciliation", "ReconSignal"),
    "ReconThreshold": ("my_trader_pkg.common.reconciliation_base", "ReconThreshold"),
    "SignalReconciler": (".signal_reconciliation", "SignalReconciler"),
    "format_md_table": ("my_trader_pkg.common.reconciliation_base", "format_md_table"),
    "get_daily_journal": (".eod_reconciliation", "get_daily_journal"),
    "get_signal_reconciler": (".signal_reconciliation", "get_signal_reconciler"),
    "load_json_report": ("my_trader_pkg.common.reconciliation_base", "load_json_report"),
    "save_json_report": ("my_trader_pkg.common.reconciliation_base", "save_json_report"),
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
    "DEFAULT_THRESHOLD",
    # EOD Reconciliation
    "DailyTradeJournal",
    "EodReconciler",
    "ReconReport",
    "ExecutionOutcome",
    # Signal Reconciliation
    "ReconSignal",
    # Infrastructure
    "ReconThreshold",
    "SignalReconciler",
    "format_md_table",
    "get_daily_journal",
    "get_signal_reconciler",
    "load_json_report",
    "save_json_report",
]
