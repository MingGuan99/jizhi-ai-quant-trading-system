"""Knowledge Ingestion — 研报/新闻/公告 ETL (Phase 2 S2.7, 2026-05-19, Sprint 2-B).

定位
====
路线图 §4.2 B 线: 把研报 / 新闻 / 公告三源真实数据 抓取 → 去重 → chunk → embed →
入 Vector Store, 让 ``rag_retriever.search("600519")`` 返回真实片段.

三个 ingestor 各暴露 ``fetch_since(date) -> list[Document]`` 同一接口:

- ``ResearchReportIngestor`` : 同花顺 / 巨潮研报
- ``NewsFeedIngestor``        : 财联社 / 新浪财经
- ``AnnouncementIngestor``    : 巨潮公告

MVP 阶段抓取层先走 fixture (``ingestion/fixtures/*.json``), 真实 HTTP 抓取留
followup PR — 重点把端到端 pipeline 通, 不是把爬虫做完美.

去重
====
``SqliteDedupStore`` 落 ``(source, url_hash)`` 唯一键, 重复 fetch 返回空增量.
url_hash = sha256(url) 取前 16 字节 hex.

红线
====
- ``knowledge/`` 不在 HFT import 链路 (R1 守护)
- ingestor 必须**幂等**: 重复跑同一天不重复入库
"""

from __future__ import annotations

from my_trader_pkg.knowledge.ingestion.announcement import AnnouncementIngestor
from my_trader_pkg.knowledge.ingestion.base import Document, Ingestor
from my_trader_pkg.knowledge.ingestion.news_feed import NewsFeedIngestor
from my_trader_pkg.knowledge.ingestion.research_report import ResearchReportIngestor

__all__ = [
    "AnnouncementIngestor",
    "Document",
    "Ingestor",
    "NewsFeedIngestor",
    "ResearchReportIngestor",
]
