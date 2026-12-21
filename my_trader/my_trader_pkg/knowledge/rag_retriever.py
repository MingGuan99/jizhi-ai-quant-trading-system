"""RAG Retriever — 检索增强生成 MVP (Phase 2 S2.7, 2026-05-15).

定位
====
研报 / 新闻 / 公告 / 招股书 索引到 VectorStore 后, ``RAGRetriever`` 提供:

- ``index_document``    : 切片 + 嵌入 + 写入向量库 (单文档)
- ``index_documents``   : 批量索引
- ``query``             : 文本 → 嵌入 → top-k 检索 → 拼装 RetrievedDoc
- ``query_for_prompt``  : 把 top-k 拼成 LLM prompt 片段 (带来源标注)
- ``delete_document``   : 按 document_id 删 (清掉它所有 chunks)

数据模型
========
::

    document_id (用户给的逻辑文档 ID)
        ↓ chunk
    chunk_id = f"{document_id}#{chunk_index}"  (VectorRecord.id)
        ↓ embed
    VectorRecord(vector, content=chunk_text, metadata={
        "document_id": ..., "chunk_index": ...,
        "source": ..., "title": ..., "timestamp": ...,
        ...(用户附加)
    })

红线
====
- 不在 HFT 路径
- 调用方一般是 Research Agent / Explainer Agent, 走 AI Service 进程
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.knowledge.chunker import TextChunk, TextChunker
from my_trader_pkg.knowledge.embedder import Embedder, HashEmbedder
from my_trader_pkg.knowledge.vector_store import (
    InMemoryVectorStore,
    VectorRecord,
    VectorSearchResult,
    VectorStore,
)

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────────────────────
# 检索返回结构
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class RetrievedDoc:
    """查询命中的一个 chunk 切片."""

    chunk_id: str
    document_id: str
    chunk_index: int
    content: str
    score: float
    metadata: dict[str, Any] = field(default_factory=dict)

    def citation_tag(self) -> str:
        """格式化引用标签, 给 LLM prompt 用. 例: ``[doc1#3 | source=research]``"""
        src = self.metadata.get("source")
        if src:
            return f"[{self.document_id}#{self.chunk_index} | source={src}]"
        return f"[{self.document_id}#{self.chunk_index}]"


# ──────────────────────────────────────────────────────────────────────────────
# RAGRetriever
# ──────────────────────────────────────────────────────────────────────────────


class RAGRetriever:
    """端到端 RAG 入口.

    Parameters
    ----------
    embedder : Embedder, optional
        缺省: ``HashEmbedder(dim=256)`` — 离线可用, 单测足够
    vector_store : VectorStore, optional
        缺省: 新建 ``InMemoryVectorStore``
    chunker : TextChunker, optional
        缺省: 512 字符 / 64 重叠
    """

    def __init__(
        self,
        *,
        embedder: Embedder | None = None,
        vector_store: VectorStore | None = None,
        chunker: TextChunker | None = None,
    ) -> None:
        self._embedder = embedder or HashEmbedder(dim=256)
        # 给 store 设 dim, 强校验后续 upsert
        if vector_store is None:
            vector_store = InMemoryVectorStore(dim=self._embedder.dim)
        self._store = vector_store
        self._chunker = chunker or TextChunker()
        # document_id → 写入时的 chunk_id 列表 (用于 delete_document)
        self._doc_chunks: dict[str, list[str]] = {}
        # KB-B-05 (2026-09-30 首审): 删旧 chunks 失败的累计计数 — 该失败态下
        # doc 处于「新旧混杂」(高序号旧 chunk 残留且同权被检索), verify/对账
        # 工具读本计数即可发现, 不再是零观测的静默污染。
        self.stale_delete_failures = 0

    @property
    def embedder(self) -> Embedder:
        return self._embedder

    @property
    def vector_store(self) -> VectorStore:
        return self._store

    @property
    def chunker(self) -> TextChunker:
        return self._chunker

    # ──────────────────────────────────────────────────────────────────
    # 索引
    # ──────────────────────────────────────────────────────────────────

    def index_document(
        self,
        document_id: str,
        text: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> int:
        """切片 + 嵌入 + upsert. 返回 chunk 数."""
        if not document_id:
            raise ValueError("document_id 不能为空")
        chunks = self._chunker.chunk(text)
        if not chunks:
            return 0
        return self._index_chunks(document_id, chunks, metadata=metadata or {})

    def index_documents(
        self,
        documents: Iterable[tuple[str, str] | tuple[str, str, dict[str, Any]]],
    ) -> int:
        """批量索引. 每个 doc 是 ``(id, text)`` 或 ``(id, text, metadata)``."""
        total = 0
        for tup in documents:
            if len(tup) == 2:
                did, text = tup
                meta: dict[str, Any] = {}
            else:
                did, text, meta = tup
            total += self.index_document(did, text, metadata=meta)
        return total

    def _index_chunks(
        self,
        document_id: str,
        chunks: Sequence[TextChunk],
        *,
        metadata: dict[str, Any],
    ) -> int:
        # 按 ``document_id`` 实现 "upsert document" 语义 = **先写新集 → 只清
        # 不属于新集的旧切片**。
        # H-007 修复：清理不依赖进程内存 _doc_chunks（重启后为空 → 同 doc_id
        # 重索引残留高序号旧 chunk 与新版本同权被检索）——按 store 内
        # metadata.document_id 匹配删除。
        # 2026-08-17 审计修复：原实现扫 all_records，但该方法只有
        # InMemoryVectorStore 实现，生产持久后端 QdrantVectorStore 没有——
        # 重启后重索引对 Qdrant 完全无效（原缺陷在唯一需要它的后端上原样
        # 存在）。优先走 store.delete_by_document_id（Qdrant filter 删除），
        # all_records 扫描仅作无该能力后端的兜底。
        # 债-33 (2026-09-14): 旧实现先删旧 chunks 再 embed+upsert —— embedding
        # 网络失败 / upsert 报错时旧版已删、新版未写(Qdrant 无本地备份) →
        # 文档整体丢失。改「先写后删」: upsert 成功后再清旧。zip 改
        # strict=True(embed_many 少返回向量即抛, 不再静默截断丢 chunk)。
        # ★ 2026-10-15 修复（清理中断窗口）：债-55 曾对具备
        # delete_by_document_id 的后端改为「无差别删该 doc 全部点 → 重写新集」。
        # 该删除会把**刚 upsert 成功的新切片一并删掉**，删除与重写之间进程退出
        # （SystemExit / SIGKILL / 掉电）即整篇文档变空（实测 40 切片 → 0），
        # 且重跑前检索恒为空 —— 普通异常重试覆盖不了进程退出。
        # 现改为：把本次新 chunk_id 集作为**排除集**（keep_ids）传给 store，
        # 一次调用只删「不在新集内」的旧切片，不存在「删空 → 重写」窗口。
        # 失败/中断的最坏结果是**旧高序号切片残留**（有 stale_delete_failures
        # 计数 + error 日志，且重跑幂等收敛），不再是文档变空。
        # 边界（不夸大）：这只封住「清理动作自身删空文档」这一窗口，不等于跨后端
        # 事务原子性；并发同文档更新的语义见 delete_by_document_id 的 keep_ids 契约。
        texts = [c.text for c in chunks]
        vectors = self._embedder.embed_many(texts)
        records: list[VectorRecord] = []
        chunk_ids: list[str] = []
        for c, v in zip(chunks, vectors, strict=True):  # 债-33: 向量数不足即抛
            chunk_id = f"{document_id}#{c.index}"
            chunk_ids.append(chunk_id)
            full_meta = dict(metadata)
            full_meta.update(
                {
                    "document_id": document_id,
                    "chunk_index": c.index,
                    "chunk_offset": c.offset,
                }
            )
            records.append(
                VectorRecord(
                    id=chunk_id,
                    vector=tuple(v),
                    content=c.text,
                    metadata=full_meta,
                )
            )
        # 先写：初次写入失败即抛，库内旧切片原样保留（无任何删除发生）。
        n = self._store.upsert(records)
        new_ids_set = set(chunk_ids)
        delete_by_doc = getattr(self._store, "delete_by_document_id", None)
        if callable(delete_by_doc):
            # 有 store 级 filter 删能力(重启安全): 只删排除集之外(即旧)的切片
            try:
                delete_by_doc(document_id, keep_ids=new_ids_set)
            except Exception as exc:
                # KB-B-05 (2026-09-30 首审): 删旧失败 ≠ 可静默 —— 该 doc 处于
                # 新旧混杂态, 高序号旧 chunk 将残留且与新版本同权被检索。
                # 升级 error + 实例计数 (verify/对账可查); 失败不阻断主流程
                # (新集已写入且**不会被清理删除**, 重跑同 doc 即幂等收敛)。
                # TypeError 单独提示后端仍是旧签名(无 keep_ids 排除集) ——
                # **不得**退回「无差别删该 doc 全部点」, 那正是本次修复的缺陷本体。
                self.stale_delete_failures += 1
                logger.error(
                    "RAGRetriever: 删旧 chunks 失败%s — 该 doc 新旧混杂态, 高序号旧"
                    " chunk 将残留并同权被检索 (doc=%s, 本实例累计=%d)",
                    " (后端 delete_by_document_id 不接受 keep_ids 排除集)"
                    if isinstance(exc, TypeError)
                    else "",
                    document_id,
                    self.stale_delete_failures,
                )
        else:
            # 无该能力的后端: 同进程差集删。重启后 _doc_chunks 为空 → 无法清残留,
            # 缩量重索引的高序号残留由「持久后端须实现 keep_ids 排除集能力」收口。
            stale = [i for i in self._doc_chunks.get(document_id, []) if i not in new_ids_set]
            if stale:
                try:
                    self._store.delete(stale)
                except Exception:  # pragma: no cover
                    logger.warning("RAGRetriever: 删除旧 chunk 失败: %s", document_id)
        self._doc_chunks[document_id] = chunk_ids
        logger.debug("RAGRetriever: indexed document_id=%s chunks=%d", document_id, n)
        return n

    def delete_document(self, document_id: str) -> int:
        """按文档删. 返回删掉的 chunk 数.

        2026-08-17 审计修复：原实现仅依赖进程内 _doc_chunks——重启后为空 →
        恒返回 0 且不删任何点（Qdrant 旧 chunk 全残留，与 _index_chunks 的
        H-007 同源缺陷）。内存索引 + store 级 delete_by_document_id 双通道。
        """
        ids = self._doc_chunks.pop(document_id, None)
        n = self._store.delete(ids) if ids else 0
        delete_by_doc = getattr(self._store, "delete_by_document_id", None)
        if callable(delete_by_doc):
            removed = delete_by_doc(document_id)
            if removed and removed > 0:
                n = max(n, removed)
        return n

    def count_documents(self) -> int:
        return len(self._doc_chunks)

    def count_chunks(self) -> int:
        return self._store.count()

    # ──────────────────────────────────────────────────────────────────
    # 查询
    # ──────────────────────────────────────────────────────────────────

    def query(
        self,
        text: str,
        *,
        top_k: int = 10,
        filter: dict[str, Any] | None = None,
        min_score: float | None = None,
    ) -> list[RetrievedDoc]:
        """查询. 返回 top-k 文档片段, 按 score 降序.

        ``min_score`` 缺省 None 表示不阈值过滤; 设了就把 < 该值的丢弃.
        ``filter`` 支持 eq/in/contains_any/contains_all，字段之间为 AND。
        后端未声明集合能力时返回 filter_unsupported，不降级查询。
        """
        if not text:
            return []
        from my_trader_pkg.knowledge.vector_store import FilterUnsupported, normalize_filter

        supported = getattr(self._store, "filter_operators", {"eq"})
        for key, operator, _ in normalize_filter(filter):
            if operator not in supported:
                raise FilterUnsupported(key, f"后端未声明 {operator} 能力")
        qv = self._embedder.embed_one(text)
        results = self._store.search(qv, top_k=top_k, filter=filter)
        out: list[RetrievedDoc] = []
        for r in results:
            if min_score is not None and r.score < min_score:
                continue
            out.append(self._to_retrieved_doc(r))
        return out

    def query_for_prompt(
        self,
        text: str,
        *,
        top_k: int = 5,
        filter: dict[str, Any] | None = None,
        min_score: float | None = None,
        max_chars_per_doc: int = 400,
    ) -> tuple[str, list[RetrievedDoc]]:
        """拼成 LLM prompt 片段, 含来源标签. 返回 (prompt_text, raw_docs).

        每个 doc 截到 ``max_chars_per_doc`` 字符防 prompt 爆炸.
        """
        docs = self.query(text, top_k=top_k, filter=filter, min_score=min_score)
        if not docs:
            return "", docs
        parts: list[str] = []
        for d in docs:
            # H-008 修复：snippet 单行化——外部可控文本含换行可伪造 citation 结构
            # 或注入指令（RAG 间接提示注入面），拼 prompt 前统一净化。
            snippet = " ".join(d.content[:max_chars_per_doc].split())
            parts.append(f"{d.citation_tag()}\n{snippet}")
        prompt = "\n\n".join(parts)
        return prompt, docs

    @staticmethod
    def _to_retrieved_doc(r: VectorSearchResult) -> RetrievedDoc:
        m = dict(r.record.metadata)
        return RetrievedDoc(
            chunk_id=r.record.id,
            document_id=m.get("document_id", r.record.id),
            chunk_index=int(m.get("chunk_index", 0)),
            content=r.record.content,
            score=r.score,
            metadata=m,
        )


# ──────────────────────────────────────────────────────────────────────────────
# 模块级默认 retriever + search() shortcut (Sprint 2-B, 2026-05-19)
# ──────────────────────────────────────────────────────────────────────────────
#
# 路线图 §4.2 验收措辞: `rag_retriever.search("600519")` 返回 top-10 真实片段.
# 模块级 search() 把 query() 包了一层 + 单例 retriever 懒构造.
#
# 注意:
# - 默认 retriever 用 ``InMemoryVectorStore`` + ``HashEmbedder``, 没数据时 search
#   返回 ``[]``. 真实场景应通过 set_default_retriever() 注入一个已经 ingest 的实例.
# - 生产 Qdrant retriever 由 ``ai_tools/tools/rag.py`` 懒注入 (DSH 迁移后,
#   原 run_ai_service 启动期注入点已退役).


import threading

_default_retriever: RAGRetriever | None = None
_default_lock = threading.Lock()
#: 默认单例的**来源**: ``unset``(从未设置) / ``lazy``(get_default_retriever 懒构造的
#: 空库兜底) / ``external``(外部装配点 set_default_retriever 注入)。2026-10-15 加入:
#: ``ai_tools.tools.rag`` 需要区分「有效外部注入」(必须尊重) 与「懒构造兜底」
#: (可被生产注入替换) —— 二者在 ``_default_retriever`` 上同为非 None, 只看对象
#: 判不出来, 必须留来源。
_default_origin = "unset"


def default_retriever_origin() -> str:
    """返回默认单例来源 (``unset`` / ``lazy`` / ``external``).

    供 ``ai_tools.tools.rag`` 的懒注入判定「外部装配点是否已注入有效 retriever」:
    该判定**不得**只看 ``_default_retriever is not None``, 否则会把懒构造的空库
    兜底误判成外部注入, 从而永久放弃注入生产向量库。
    """
    with _default_lock:
        return _default_origin


def get_default_retriever() -> RAGRetriever:
    """默认 RAGRetriever 单例 (懒构造). 适合作业脚本 / CLI."""
    global _default_retriever, _default_origin
    with _default_lock:
        if _default_retriever is None:
            _default_retriever = RAGRetriever()
            _default_origin = "lazy"
    return _default_retriever


def set_default_retriever(retriever: RAGRetriever) -> None:
    """注入真实 retriever (生产启动 / 单测覆盖). 调一次, 后续 ``search()`` 走它."""
    global _default_retriever, _default_origin
    with _default_lock:
        _default_retriever = retriever
        _default_origin = "external"


def reset_default_retriever() -> None:
    """清空单例 (单测用)."""
    global _default_retriever, _default_origin
    with _default_lock:
        _default_retriever = None
        _default_origin = "unset"


def search(
    text: str,
    *,
    top_k: int = 10,
    filter: dict[str, Any] | None = None,
    min_score: float | None = None,
) -> list[RetrievedDoc]:
    """``rag_retriever.search("600519")`` 入口. 走默认单例.

    使用前应:
    1) 通过 ``set_default_retriever(...)`` 注入已 ingest 的实例 (生产), 或
    2) 通过 ``knowledge.cli ingest`` 跑过一遍 (持久化 backend 才行)

    Examples
    --------
    >>> from knowledge import RAGRetriever, set_default_retriever, search
    >>> r = RAGRetriever()
    >>> r.index_document("doc1", "贵州茅台 600519 ...", metadata={"symbol": "600519"})
    1
    >>> set_default_retriever(r)
    >>> hits = search("600519", top_k=5)
    >>> len(hits) >= 1
    True
    """
    return get_default_retriever().query(text, top_k=top_k, filter=filter, min_score=min_score)


# ──────────────────────────────────────────────────────────────────────────────
# KG enrich_query 钩子 (Sprint 3-A, 2026-05-19)
# ──────────────────────────────────────────────────────────────────────────────


def enrich_query(
    query: str,
    *,
    top_k: int = 10,
    filter: dict[str, Any] | None = None,
    min_score: float | None = None,
    max_kg_entities: int = 3,
    max_kg_neighbors: int = 5,
    include_kg_chunks: bool = True,
) -> dict[str, Any]:
    """KG 邻居增强检索: 先抓 KG 实体, 把邻居词扩到 query 里再做向量检索.

    路线图 §5.1 A 线第 4 项验收: "rag_retriever.enrich_query() 自动 KG 邻居增强,
    检索精度提升可量化". 实现策略:

    1. 从 ``query`` 字面切出关键词, 命中 KG 实体 → 取它的"所属行业 / 相关事件 /
       下游"等邻居名称, 拼成扩展 query.
    2. 用扩展 query 走 :func:`search` 拿 top-k chunks (recall ↑).
    3. 把 KG 实体邻居本身也作为额外 chunks 一并返回 (``include_kg_chunks=True``),
       这样 LLM 既能看到向量召回的研报片段, 也能看到结构化的实体上下文.

    Returns
    -------
    ``{"chunks": list[dict], "expanded_query": str, "kg_entities": list[str],
       "kg_neighbor_terms": list[str], "vector_hits": int, "kg_chunks": int}``

    Notes
    -----
    - KG store 未加载 / 无命中时函数仍可用, 退化为普通 ``search()`` (kg_entities=[],
      expanded_query=query).
    - ``chunks`` 元素形状: ``{"text": str, "metadata": dict, "score"?: float}``;
      KG chunks 的 score 字段缺省, vector chunks 带 cosine score.
    """
    if not query:
        return {
            "chunks": [],
            "expanded_query": "",
            "kg_entities": [],
            "kg_neighbor_terms": [],
            "vector_hits": 0,
            "kg_chunks": 0,
        }

    kg_entities, neighbor_terms, kg_chunks = _kg_enrich(
        query, max_kg_entities=max_kg_entities, max_kg_neighbors=max_kg_neighbors
    )

    expanded = query
    if neighbor_terms:
        # 把邻居词拼到 query 末尾 (空格分隔), 让向量召回扩散
        expanded = query + " " + " ".join(neighbor_terms)

    raw_hits = search(expanded, top_k=top_k, filter=filter, min_score=min_score)
    chunks: list[dict[str, Any]] = []
    for r in raw_hits:
        chunks.append(
            {
                "text": r.content,
                "metadata": dict(r.metadata),
                "score": r.score,
            }
        )
    if include_kg_chunks:
        # KG chunks 放在末尾, 不挤占 top-k 配额
        chunks.extend(kg_chunks)

    return {
        "chunks": chunks,
        "expanded_query": expanded,
        "kg_entities": kg_entities,
        "kg_neighbor_terms": neighbor_terms,
        "vector_hits": len(raw_hits),
        "kg_chunks": len(kg_chunks),
    }


def _kg_enrich(
    query: str,
    *,
    max_kg_entities: int,
    max_kg_neighbors: int,
) -> tuple[list[str], list[str], list[dict[str, Any]]]:
    """从默认 KG store 拿命中实体 + 邻居名 + 渲染好的 chunks.

    KG 模块不可导入 / 空 store 时优雅返回三空值, 不抛.
    """
    try:
        from my_trader_pkg.kg import enrich_query as kg_enrich_chunks
        from my_trader_pkg.kg import get_default_kg_store
        from my_trader_pkg.kg.query import KGQuery
        from my_trader_pkg.kg.types import (
            PRED_BELONGS_TO,
            PRED_HAS_EVENT,
            PRED_PARENT_INDUSTRY,
            PRED_RELATED_TO,
            PRED_UPSTREAM_OF,
        )
    except ImportError:
        return [], [], []
    try:
        store = get_default_kg_store()
    except Exception:
        return [], [], []

    chunks = kg_enrich_chunks(
        query, store=store, max_entities=max_kg_entities, max_neighbors_per_entity=max_kg_neighbors
    )
    if not chunks:
        return [], [], []
    entities = [c["metadata"]["entity_id"] for c in chunks if c.get("metadata")]
    # 收邻居名 (跨多种谓词), 作为扩展词
    q = KGQuery(store)
    terms: list[str] = []
    seen: set[str] = set()
    for eid in entities:
        for pred in (
            PRED_BELONGS_TO,
            PRED_PARENT_INDUSTRY,
            PRED_HAS_EVENT,
            PRED_RELATED_TO,
            PRED_UPSTREAM_OF,
        ):
            for neighbor_id in q.find_by_predicate(eid, pred):
                if neighbor_id in seen:
                    continue
                ent = store.get_entity(neighbor_id)
                # ind:xxx 这种 prefix id 去掉前缀; 别名也加进来
                if ent and ent.name and ent.name not in seen:
                    seen.add(ent.name)
                    terms.append(ent.name)
                if neighbor_id not in seen:
                    seen.add(neighbor_id)
        if len(terms) >= max_kg_neighbors * max_kg_entities:
            break
    return entities, terms[: max_kg_neighbors * max_kg_entities], chunks


__all__ = [
    "RAGRetriever",
    "RetrievedDoc",
    "default_retriever_origin",
    "enrich_query",
    "get_default_retriever",
    "reset_default_retriever",
    "search",
    "set_default_retriever",
]
