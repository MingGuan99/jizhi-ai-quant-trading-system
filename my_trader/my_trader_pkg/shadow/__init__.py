"""Shadow Model Framework — 影子模型框架 (Phase 4 S4.1, 2026-05-15).

定位 (对齐 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.5)
=====================================================
影子模型与冠军模型对同一份输入并行推理, **影子结果只观测、不发单**.
每条对照写入 ``logs/shadow_predictions.jsonl`` (复用 ``common.audit`` 的
HMAC 链 + 轮转), 由 :class:`ShadowReportBuilder` 在 T+1 出"影子模型每日
报告" — 一致率 / 平均偏差 / 延迟分布 / 影子错误率.

包结构
======
- :mod:`shadow.journal` —— ``ShadowRecord`` + ``ShadowJournal`` 写入器
- :mod:`shadow.runner`  —— ``ShadowRunner`` 编排器 (champion + N×shadow 并行)
- :mod:`shadow.report`  —— ``DailyShadowReport`` + ``ShadowReportBuilder``

红线
====
- 影子链路任何异常 (适配器抛错 / 超时 / 注册失败) **绝对不能** 反噬冠军推理.
  ``ShadowRunner.predict`` 总返回冠军输出, 影子失败记 ``error`` 字段后继续.
- Sprint 1-C 默认翻面 (2026-05-19): 默认 ``MT_SHADOW_ENABLED=1``, 影子并行推理
  默认开启. R1 红线仍然成立 — Shadow 只在 AI Service 进程内并行, 不进 HFT 进程.
  三态优先级 instance_override > runtime_override > env > default(True);
  ``set_runtime_override(False)`` / ``MT_SHADOW_ENABLED=0`` / REST
  ``POST /api/shadow/toggle`` 任一可热关.
- 不在 HFT 进程 (``run_hft_engine.py``) 引入. Phase 2 InferenceGateway 红线
  仍然成立 — Shadow 仅在 AI Service 进程内启用.
"""

from __future__ import annotations

from .journal import ShadowJournal, ShadowJournalSink, ShadowRecord
from .report import (
    DailyShadowReport,
    ShadowReportBuilder,
    ShadowVersionReport,
)
from .runner import (
    ShadowResult,
    ShadowRunner,
    get_default_runner,
    get_runtime_override,
    reset_default_runner,
    set_default_runner,
    set_runtime_override,
    shadow_enabled_source,
)

__all__ = [
    "DailyShadowReport",
    "ShadowJournal",
    "ShadowJournalSink",
    "ShadowRecord",
    "ShadowReportBuilder",
    "ShadowResult",
    "ShadowRunner",
    "ShadowVersionReport",
    "get_default_runner",
    "get_runtime_override",
    "reset_default_runner",
    "set_default_runner",
    "set_runtime_override",
    "shadow_enabled_source",
]
