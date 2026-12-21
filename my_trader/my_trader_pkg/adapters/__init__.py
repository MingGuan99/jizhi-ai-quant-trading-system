"""
适配器包

包含华鑫证券行情和交易适配器，以及标准化的策略回测框架.

回测框架
--------
- ``backtest_config``   : 标准化配置与结果模型
- ``backtest_api``      : 统一公共 API（单次/批量回测、基线对比）
- ``backtest_runner``   : Engine 侧执行器（Web 命令驱动）
- ``backtest_baseline`` : 基线管理（保存/加载/对比/汇总）
- ``backtest_report``   : 报告生成（Markdown / JSON / 批量汇总）

用法::

    from my_trader_pkg.adapters import (
        BacktestConfig, BacktestResult, StrategyBenchmark,
        run_single_backtest, run_batch_backtests,
        compare_with_baseline,
    )

    config = BacktestConfig(strategy_id="my_ema_cross", symbol="600000.XSHG")
    result = run_single_backtest(config)

回测符号一律惰性导出：``from my_trader_pkg.adapters.common.fund_query import …`` 等
共享层路径不得在 import ``my_trader_pkg.adapters`` 包时把 NautilusTrader 拉进进程
（AI Service R1 隔离：heavy E2E 实证 ``adapters.__init__`` 顶层
``from .backtest_api`` → ``nt_available()`` → ``import nautilus_trader``）。
"""

from __future__ import annotations

from typing import Any

# 公开回测符号 → (相对模块, 属性名)。访问时才 import，避免污染 AI 进程。
_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DEFAULT_METRIC_THRESHOLDS": (".backtest_config", "DEFAULT_METRIC_THRESHOLDS"),
    "RESEARCH_BACKTEST_INITIAL_CASH": (".backtest_config", "RESEARCH_BACKTEST_INITIAL_CASH"),
    "backtest_trader_id": (".backtest_config", "backtest_trader_id"),
    "BacktestConfig": (".backtest_config", "BacktestConfig"),
    "BacktestResult": (".backtest_config", "BacktestResult"),
    "MetricThreshold": (".backtest_config", "MetricThreshold"),
    "StrategyBenchmark": (".backtest_config", "StrategyBenchmark"),
    "build_batch_summary_report": (".backtest_report", "build_batch_summary_report"),
    "build_report_from_result": (".backtest_report", "build_report_from_result"),
    "build_summary_table": (".backtest_baseline", "build_summary_table"),
    "cancel_backtest": (".backtest_runner", "cancel_backtest"),
    "compare_result_with_baseline": (".backtest_baseline", "compare_result_with_baseline"),
    "compare_with_baseline": (".backtest_api", "compare_with_baseline"),
    "create_backtest_callbacks": (".backtest_runner", "create_backtest_callbacks"),
    "delete_baseline": (".backtest_baseline", "delete_baseline"),
    "export_summary_csv": (".backtest_baseline", "export_summary_csv"),
    "generate_all_baselines": (".backtest_baseline", "generate_all_baselines"),
    "generate_json_report": (".backtest_report", "generate_json_report"),
    "generate_report": (".backtest_report", "generate_report"),
    "get_result_by_job_id": (".backtest_runner", "get_result_by_job_id"),
    "load_all_baselines": (".backtest_baseline", "load_all_baselines"),
    "load_baseline": (".backtest_baseline", "load_baseline"),
    "run_backtest": (".backtest_runner", "run_backtest"),
    "run_backtest_from_config": (".backtest_runner", "run_backtest_from_config"),
    "run_batch_backtests": (".backtest_api", "run_batch_backtests"),
    "run_single_backtest": (".backtest_api", "run_single_backtest"),
    "run_sync_backtest": (".backtest_runner", "run_sync_backtest"),
    "save_backtest_result": (".backtest_api", "save_backtest_result"),
    "save_baseline": (".backtest_baseline", "save_baseline"),
    "save_baseline_from_result": (".backtest_baseline", "save_baseline_from_result"),
    "thresholds_from_template_backtest_reference": (
        ".backtest_report",
        "thresholds_from_template_backtest_reference",
    ),
}

# 惰性子包：重 / 闭源 / 仅访问时才 import。
# common 一并列入，避免 ``getattr(adapters, "common")`` 在干净包上 AttributeError。
_LAZY_SUBPACKAGES = ("huaxin", "xtquant", "alert_notifier", "common")


def get_available_strategies() -> list[dict[str, str]]:
    from .backtest_api import get_available_strategies as _get_bt_strategies

    return _get_bt_strategies()


def get_saved_results(limit: int = 50) -> list[dict[str, Any]]:
    from .backtest_api import get_saved_results as _get_bt_saved_results

    return _get_bt_saved_results(limit)


__all__ = [
    "DEFAULT_METRIC_THRESHOLDS",
    "RESEARCH_BACKTEST_INITIAL_CASH",
    "BacktestConfig",
    "BacktestResult",
    "HuaxinExecutionClient",
    "MetricThreshold",
    "StrategyBenchmark",
    "backtest_trader_id",
    "build_batch_summary_report",
    "build_report_from_result",
    "build_summary_table",
    "cancel_backtest",
    "compare_result_with_baseline",
    "compare_with_baseline",
    "create_backtest_callbacks",
    "delete_baseline",
    "export_summary_csv",
    "generate_all_baselines",
    "generate_json_report",
    "generate_report",
    "get_available_strategies",
    "get_result_by_job_id",
    "get_saved_results",
    "load_all_baselines",
    "load_baseline",
    "run_backtest",
    "run_backtest_from_config",
    "run_batch_backtests",
    "run_single_backtest",
    "run_sync_backtest",
    "save_backtest_result",
    "save_baseline",
    "save_baseline_from_result",
    "thresholds_from_template_backtest_reference",
]


def __getattr__(name: str) -> Any:
    if name == "HuaxinExecutionClient":
        from .huaxin.execution import HuaxinExecutionClient as _cls

        return _cls
    spec = _LAZY_EXPORTS.get(name)
    if spec is not None:
        import importlib

        value = getattr(importlib.import_module(spec[0], __name__), spec[1])
        globals()[name] = value
        return value
    # 惰性挂载子包：这些子包重且自带闭源 SDK 依赖，仅在真正被访问时才 import。
    # pytest ``monkeypatch.setattr("adapters.<sub>.xxx")`` 走
    # ``getattr(adapters, "<sub>")`` 解析路径，若无此分支会抛 AttributeError
    # 导致大量 s1/s2 门禁测试 collection 失败。
    # 与 tests/_w2_stub_common.py 的 _AdaptersStub._LAZY_SUBPACKAGES 保持同步
    # （真实包语义=重依赖；桩另含 common 因无条件重装）。
    if name in _LAZY_SUBPACKAGES:
        import importlib

        return importlib.import_module(f".{name}", __name__)
    # 其余本包子模块（如 quote_extras_cache）同样按需 import 并固化到包属性 ——
    # 自愈双身份断绑：tests/_w2_stub_common.install_adapters 会把 sys.modules 的
    # 本包指针换成带 __path__ 的桩，此后经 import 系统发生的子模块属性绑定落在
    # 桩上，而消费方（pytest 字符串 monkeypatch 解析等）经父属性链拿到的仍是
    # 本包；若此处直接抛 AttributeError，绑定永远无法在属性链侧自愈
    # （2026-09-07 L3 5g 批 virtual_sell 4 红根因）。import 失败仍按 PEP 562
    # 契约抛 AttributeError，typo 防护语义不变。
    import importlib

    try:
        value = importlib.import_module(f".{name}", __name__)
    except ImportError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__) | set(_LAZY_SUBPACKAGES))
