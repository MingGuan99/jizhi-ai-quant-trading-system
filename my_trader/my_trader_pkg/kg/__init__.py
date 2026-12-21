"""Knowledge Graph — 公司 / 行业 / 事件知识图谱 (Phase 4 S4.5, 2026-05-15).

定位 (对齐 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.5；2026-09-20 R5-16 裁决追认)
=====================================================
**R5-16 裁决（2026-09-20）：KG 定位 = AI 辅助检索资产（RAG/Agent 背景知识），
不进入泳道决策链**（st/ms/lt/mt/bc 打分与因子不消费 KG——当前消费面仅
``ai_tools/tools/kg.py`` 与 ``knowledge/rag_retriever.py``，经全仓引用审计确认）。
维护性演进（数据更新/查询增强）继续；**禁止**在未另立 SPEC 前把 KG 接入
泳道打分/因子计算（防「半吊子消费面」持续膨胀）。

为 RAG / Agent 提供"结构化背景知识" — 公司在哪个行业、行业在哪个板块、
谁是上下游、最近什么事件影响了它. 命中率目标 +15% (RAG retriever 把 KG
邻居一并塞进上下文, 召回更全).

设计取舍
========
- 三元组 (subject, predicate, object) 存储, 不上 Neo4j; in-memory dict +
  JSON 持久化, 单机十万级实体足够 (上限再升 Phase 5)
- 三类实体: ``Company`` / ``Industry`` / ``Event``
- 五类核心谓词: ``belongs_to`` / ``parent_industry`` / ``related_to`` /
  ``has_event`` / ``upstream_of``
- 查询: 按 type 找节点、邻居遍历、最短路径 (BFS)
- RAG hookup: :func:`enrich_query` 给 retriever 喂"实体 + 一跳邻居" 文本块

包结构
======
- :mod:`types`    —— ``KGEntity`` / ``KGTriple`` / ``EntityType``
- :mod:`store`    —— ``KGStore`` (in-memory + JSON 持久化)
- :mod:`query`    —— ``KGQuery`` 高阶查询接口
- :mod:`rag`      —— RAG enricher
- :mod:`cli`      —— CRUD CLI

红线
====
- 默认空图; 不在导入时拉外部数据 (避免启动期网络 IO 阻塞 R1).
- 谓词词表是开放集合, 但查询时只在已知词表上做语义推断 (e.g. ``parent_industry``
  自动反向推 ``children``). 未知谓词不抛.
"""

from __future__ import annotations

from .query import KGQuery
from .rag import enrich_query
from .store import KGStore, get_default_kg_store, reset_default_kg_store
from .types import (
    ENTITY_COMPANY,
    ENTITY_EVENT,
    ENTITY_INDUSTRY,
    PRED_BELONGS_TO,
    PRED_HAS_EVENT,
    PRED_PARENT_INDUSTRY,
    PRED_RELATED_TO,
    PRED_UPSTREAM_OF,
    EntityType,
    KGEntity,
    KGTriple,
)

__all__ = [
    "ENTITY_COMPANY",
    "ENTITY_EVENT",
    "ENTITY_INDUSTRY",
    "PRED_BELONGS_TO",
    "PRED_HAS_EVENT",
    "PRED_PARENT_INDUSTRY",
    "PRED_RELATED_TO",
    "PRED_UPSTREAM_OF",
    "EntityType",
    "KGEntity",
    "KGQuery",
    "KGStore",
    "KGTriple",
    "enrich_query",
    "get_default_kg_store",
    "reset_default_kg_store",
]
