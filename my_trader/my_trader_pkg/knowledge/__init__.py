"""Knowledge & RAG — 知识库与检索增强 (Phase 2 S2.7, 2026-05-15).

定位 (架构文档 §2.3 L2 数据 & 知识层 / L3 模型 & 推理层)
========================================================
研报 / 新闻 / 公告 / 招股书 → 嵌入向量 → 向量库 → 检索 → 拼进 Agent prompt.

- ``vector_store``  : VectorStore Protocol + InMemoryVectorStore (cosine 精确)
- ``qdrant_store``  : QdrantVectorStore (Sprint 2-B, 可选依赖)
- ``embedder``      : HashEmbedder / MockEmbedder / SentenceTransformerEmbedder
                       / GatewayEmbedder (Sprint 2-B 生产路径)
- ``rag_retriever`` : RAGRetriever, 端到端 query → docs
- ``chunker``       : 文本切片 (按字符/段落, 带 overlap, chunk-level metadata)
- ``ingestion/``    : 研报 / 新闻 / 公告 ETL (Sprint 2-B 三源接入)
- ``dedup``         : SqliteDedupStore (URL hash 去重)
- ``cli``           : ``python -m knowledge.cli ingest --since=...``

Sprint 2-B (2026-05-19) — §4.2 B 线落地
=========================================
- 3 源 ETL 接口 + fixture mock 抓取
- Qdrant adapter + 退化链 (qdrant → memory)
- 生产 embedder 链 (OpenAI / DashScope → ST → Hash)
- CLI 三个子命令: ingest / stats / verify

红线
====
- ``knowledge/`` 不在 HFT 进程 import 链路 (R1 守护). Embedding 计算可能
  耗 GPU 秒级, 显然不能进 HFT.
"""

from __future__ import annotations

from my_trader_pkg.knowledge.chunker import TextChunk, TextChunker, chunk_text
from my_trader_pkg.knowledge.dedup import DedupStore, SqliteDedupStore
from my_trader_pkg.knowledge.embedder import (
    DashScopeEmbeddingProvider,
    Embedder,
    EmbeddingProvider,
    GatewayEmbedder,
    HashEmbedder,
    MockEmbedder,
    OpenAIEmbeddingProvider,
    SentenceTransformerEmbedder,
    build_default_embedder,
)
from my_trader_pkg.knowledge.rag_retriever import (
    RAGRetriever,
    RetrievedDoc,
    enrich_query,
    get_default_retriever,
    reset_default_retriever,
    search,
    set_default_retriever,
)
from my_trader_pkg.knowledge.vector_store import (
    InMemoryVectorStore,
    VectorRecord,
    VectorSearchResult,
    VectorStore,
)

__all__ = [
    # embedder
    "DashScopeEmbeddingProvider",
    # dedup
    "DedupStore",
    "Embedder",
    "EmbeddingProvider",
    "GatewayEmbedder",
    "HashEmbedder",
    "InMemoryVectorStore",
    "MockEmbedder",
    "OpenAIEmbeddingProvider",
    # rag
    "RAGRetriever",
    "RetrievedDoc",
    "SentenceTransformerEmbedder",
    "SqliteDedupStore",
    # chunker
    "TextChunk",
    "TextChunker",
    "VectorRecord",
    "VectorSearchResult",
    # vector store
    "VectorStore",
    "build_default_embedder",
    "chunk_text",
    "enrich_query",
    "get_default_retriever",
    "reset_default_retriever",
    "search",
    "set_default_retriever",
]
