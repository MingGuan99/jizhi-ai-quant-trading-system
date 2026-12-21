"""KG Ingest — 多源回灌入口 (Sprint 3-A, 2026-05-19, §5.1 A 线).

定位
====
把外部数据源映射成 KG (Entity + Triple) 灌进 :class:`kg.KGStore`. 四条独立子线:

- :mod:`kg.ingest.xtquant_universe` — Company 节点 (xtquant universe + 知名公司 fixture
  + 占位填充补足 ≥ 5000)
- :mod:`kg.ingest.sw_industry`      — Industry 节点 + ``parent_industry`` 边
  (申万一级 / 二级 / 三级 + 概念股 fixture, ≥ 200 节点)
- :mod:`kg.ingest.announcement_event` — Event 节点 + ``has_event`` 边
  (从 :class:`knowledge.ingestion.AnnouncementIngestor` 抽取业绩 / 财报 / 高管变动)
- :mod:`kg.ingest.chain_map` — 产业链题材 + 公司 ``belongs_to`` 边
  (P3 3.2, intel 知识库 chain_map.v1.json 灌入, 题材 = ind:{题材名})

调用入口
========
::

    from kg.ingest import (
        ingest_chain_map,
        ingest_event,
        ingest_industry,
        ingest_universe,
    )
    from kg import get_default_kg_store

    store = get_default_kg_store()
    ingest_universe(store)        # 5000+ Company
    ingest_industry(store)        # 200+ Industry + 边
    ingest_event(store, since=...) # 公告事件滚动入库
    ingest_chain_map(store)       # 题材知识库 (幂等 upsert)

CLI: ``python -m kg.cli ingest --source={universe|industry|event|chain_map|all}``

红线 (R1)
=========
- 不 import HFT 域. universe 子线虽走 ``universes`` / ``universes_xt``, 那两个模块
  本身只接 xtquant lazy import, 失败优雅退化, 不会拉 HFT.
- 失败优雅: xtquant 不可用 / fixture 缺失 / announcement ETL 报错 都不应阻断 ingest,
  只跑能跑的子源, log.warning 提示.
"""

from __future__ import annotations

from .announcement_event import ingest_event
from .chain_map import ingest_chain_map
from .sw_industry import ingest_industry
from .xtquant_universe import ingest_universe

__all__ = ["ingest_chain_map", "ingest_event", "ingest_industry", "ingest_universe"]
