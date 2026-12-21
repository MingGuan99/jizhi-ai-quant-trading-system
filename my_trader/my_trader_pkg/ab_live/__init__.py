"""A/B Live Framework — 实时灰度发单 / 流量切分 (Phase 4 S4.2, 2026-05-15).

定位 (对齐 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.5)
=====================================================
S4.1 影子模型与冠军并行**只观测**, S4.2 在此基础上让**部分流量真发单到候选**.
典型场景: 新 Trader Agent / 新策略变体 / 新风控阈值想灰度上线, 不能一次切全量.

核心要素
========
- :class:`ABExperiment` —— 灰度实验配置 (champion + candidate, traffic_pct 0-100)
- :class:`ABExperimentRegistry` —— JSON-backed CRUD; 并发契约与
  ``common/json_registry.py`` 基座一致: **跨进程无全局锁** —— mtime 热重载 +
  写前热重载 + 原子替换 (``os.replace``) 尽力而为; 同进程内 threading.Lock
  (ABL-N5, 2026-09-30 钱侧收口: 原宣称跨进程文件锁与实现相悖, 勘误)
- :class:`ABRouter` —— 按 ``key`` 哈希 (确定性 sticky) 或纯随机分配 variant
- :class:`ABDecision` / :class:`ABOutcome` —— 决策与回报两段, 决策 id 串联
- :class:`ABJournal` —— append-only 写 ``logs/ab_decisions.jsonl`` (HMAC 链)
- :class:`ABReportBuilder` —— 每日聚合每变体的 PnL/胜率/延迟/错误率

调用模式 (Trader Agent 内联)
============================
::

    router = get_default_router()
    decision = router.route(experiment_id="trader_canary_v1", key=account_id)
    try:
        if decision.variant == "champion":
            result = current_trader.execute(order)
        else:
            result = new_trader.execute(order)
        router.record_outcome(decision.decision_id, success=True, pnl=result.pnl)
    except Exception as e:
        router.record_outcome(decision.decision_id, success=False, error=str(e))
        raise

红线
====
- 默认 ``MT_ABLIVE_ENABLED=0`` → 所有 ``route()`` 强制返回 champion (与 S1 守则一致).
- Registry 写盘失败 → ``record_outcome`` 路径绝不抛 (`R1`).
- Router 无法解析配置 (registry 不存在 / 实验不存在) → 默认 champion + 记 warning,
  避免因 A/B 配置错误反噬主交易路径.
- 与 backtest 的 ``my_trader_pkg/strategy_support/ab_test.py`` 命名空间完全隔离 — 后者是离线策略对比器.
"""

from __future__ import annotations

from .journal import ABJournal, ABJournalSink
from .registry import ABExperimentRegistry, get_default_registry, reset_default_registry
from .report import (
    ABDayBucket,
    ABReport,
    ABReportBuilder,
    ABVariantStats,
)
from .report_format import format_markdown, format_slo_summary
from .router import ABRouter, get_default_router, reset_default_router
from .types import (
    VARIANT_CANDIDATE,
    VARIANT_CHAMPION,
    ABDecision,
    ABExperiment,
    ABExperimentStatus,
    ABOutcome,
    ABVariant,
)

__all__ = [
    "VARIANT_CANDIDATE",
    "VARIANT_CHAMPION",
    "ABDayBucket",
    "ABDecision",
    "ABExperiment",
    "ABExperimentRegistry",
    "ABExperimentStatus",
    "ABJournal",
    "ABJournalSink",
    "ABOutcome",
    "ABReport",
    "ABReportBuilder",
    "ABRouter",
    "ABVariant",
    "ABVariantStats",
    "format_markdown",
    "format_slo_summary",
    "get_default_registry",
    "get_default_router",
    "reset_default_registry",
    "reset_default_router",
]
