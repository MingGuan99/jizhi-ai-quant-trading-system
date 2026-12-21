"""Counterfactual Simulator — 反事实模拟器 (Phase 4 S4.3, 2026-05-15).

定位 (对齐 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.5)
=====================================================
"任意订单可回放 / 反事实" — 把过往一笔决策的输入快照取出来, 替换某些维度
(价格 / 模型 / 仓位 / 风控阈值), 重跑出新结果, 与原结果并排对比.

不在本模块范围
==============
- 不重放 NT BacktestEngine (那是 ``python/_backtest_helpers.py`` 的活,
  量级是日 / 周, 反事实关注的是单笔决策秒级前后).
- 不重训模型 (那是 ``research/`` 的活).

包结构
======
- :mod:`types`     —— ``CFScenario`` / ``CFMutation`` / ``CFRunResult``
- :mod:`mutators`  —— 5 类内置突变器 (price_shift / model_swap /
                      position_scale / risk_threshold / latency_inject)
- :mod:`simulator` —— ``CFSimulator``: 注入 mutation 后跑 predictor / 复算 PnL
- :mod:`registry`  —— scenario 库 (JSON-backed CRUD, 同 ab_live 模式)
- :mod:`journal`   —— append-only ``logs/cf_scenarios.jsonl``
- :mod:`report`    —— per-scenario / per-mutation 聚合
- :mod:`cli`       —— `python -m counterfactual.cli ...`

调用模式
========
::

    from counterfactual import CFSimulator, PriceShiftMutator
    sim = CFSimulator()
    sim.register_predictor("trader_v1", lambda state: ...)
    result = sim.run(
        scenario_id="order_2026-05-15_001",
        baseline_state={"price": 10.0, "position": 1000, ...},
        baseline_outcome={"pnl": 250.0, "fill_price": 10.05},
        mutation=PriceShiftMutator(delta_pct=-0.5),
        predictor_id="trader_v1",
    )
    print(result.delta_pnl, result.summary())

红线
====
- 模拟器纯函数 — 不写真实下单接口, 不发出 IPC 命令 (R1).
- ``MT_CF_ENABLED`` 默认 ``1`` (Sprint 3-C 起翻面);
  ``MT_CF_AUTOWRITE_ENABLED`` 默认 ``0`` (1 周 dry-run 后再 flip).
- ``predictor`` 任何异常被吞回 result.error, 永不反噬调用方 (R1).
"""

from __future__ import annotations

from .journal import CFJournal, CFJournalSink, reset_cf_writer
from .mutators import (
    BaseMutator,
    LatencyInjectMutator,
    ModelSwapMutator,
    PositionScaleMutator,
    PriceShiftMutator,
    RiskThresholdMutator,
    apply_mutations,
    parse_mutation,
)
from .registry import CFScenarioRegistry, get_default_cf_registry, reset_default_cf_registry
from .report import CFReport, CFReportBuilder
from .simulator import CFSimulator, get_default_simulator, reset_default_simulator
from .types import (
    CFMutation,
    CFRunResult,
    CFScenario,
    CFScenarioStatus,
    new_run_id,
    new_scenario_id,
)

__all__ = [
    "BaseMutator",
    "CFJournal",
    "CFJournalSink",
    "CFMutation",
    "CFReport",
    "CFReportBuilder",
    "CFRunResult",
    "CFScenario",
    "CFScenarioRegistry",
    "CFScenarioStatus",
    "CFSimulator",
    "LatencyInjectMutator",
    "ModelSwapMutator",
    "PositionScaleMutator",
    "PriceShiftMutator",
    "RiskThresholdMutator",
    "apply_mutations",
    "get_default_cf_registry",
    "get_default_simulator",
    "new_run_id",
    "new_scenario_id",
    "parse_mutation",
    "reset_cf_writer",
    "reset_default_cf_registry",
    "reset_default_simulator",
]
