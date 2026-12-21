"""KG → RAG enricher (Phase 4 S4.5, 2026-05-15).

把 KG 邻居拼成文本块, 喂给 ``knowledge/rag_retriever`` 提升召回. 不直接依赖
RAG 模块 — 输出 ``list[dict]`` 文本块, 调用方决定怎么塞.

调用模式
========
::

    from kg import enrich_query, get_default_kg_store
    extras = enrich_query("工商银行 2024 年报", store=get_default_kg_store())
    # extras: [{"text": "工商银行 (601398.SH) 属于 国有大型银行 ...", ...}]
    rag_chunks.extend(extras)
"""

from __future__ import annotations

from typing import Any

from .query import KGQuery
from .store import KGStore
from .types import (
    PRED_BELONGS_TO,
    PRED_HAS_EVENT,
    PRED_RELATED_TO,
    PRED_UPSTREAM_OF,
    KGEntity,
)


def enrich_query(
    query: str,
    *,
    store: KGStore,
    max_entities: int = 3,
    max_neighbors_per_entity: int = 5,
) -> list[dict[str, Any]]:
    """从查询字符串提取候选实体, 把它们 + 邻居拼成 RAG chunk.

    Returns
    -------
    list[dict]
        每个元素 ``{"text": str, "metadata": {"entity_id": ..., "source": "kg"}}``.
    """
    if not query or not store:
        return []
    keywords = _extract_keywords(query)
    matched: list[KGEntity] = []
    seen_ids: set[str] = set()
    first_hit: dict[str, int] = {}
    for kw_idx, kw in enumerate(keywords):
        for entity in store.search_entities(kw):
            if entity.entity_id in seen_ids:
                continue
            matched.append(entity)
            seen_ids.add(entity.entity_id)
            first_hit[entity.entity_id] = kw_idx
        # 凑满即停（外层 break）——中文 query 的 n-gram 展开后关键词可达十余个，
        # 5000 实体图上全量扫描是 O(K·N)，凑满后继续扫只是浪费。
        if len(matched) >= max_entities:
            break
    # H-210 修复（2026-08-17 审计再修）：原排序键 (name, entity_id)——数字开头的
    # 事件名（"2024 降息"）ASCII 序恒排在一切 CJK 之前，查询主实体（通常由首个
    # 关键词命中）被字典序挤出 max_entities（实测查「工商银行 2024 年报」结果
    # 不含工商银行）。改为「首个命中关键词的序号」为主键（主实体优先），
    # (name, entity_id) 仅作同序内的确定性次键（保住 H-210 可复现的目标——
    # 不依赖 store 加载序）。
    matched.sort(key=lambda e: (first_hit[e.entity_id], e.name or "", e.entity_id))
    matched = matched[:max_entities]

    q = KGQuery(store)
    chunks: list[dict[str, Any]] = []
    for entity in matched:
        text = _render_entity_chunk(entity, store, q, max_neighbors_per_entity)
        # H-201 修复：chunk metadata 透出实体级 source——下游可区分
        # fixture/占位假数据与真实数据（此前只标 "kg" 无从分型）。
        chunks.append(
            {
                "text": text,
                "metadata": {
                    "entity_id": entity.entity_id,
                    "source": "kg",
                    "entity_source": str((entity.properties or {}).get("source") or ""),
                },
            }
        )
    return chunks


def _extract_keywords(query: str) -> list[str]:
    """按空格 / 中文标点切; 中文 token 长度 ≥ 4 时再展开 2/3-char 滑窗 N-gram,
    避免 "茅台业绩" 这种合成词无法命中 "贵州茅台" 的情况 (Sprint 3-A 修)."""
    import re

    tokens = re.split(r"[\s,，.。;；:：!！?？\-–—()（）\[\]【】]+", query)
    keywords: list[str] = []
    seen: set[str] = set()
    for t in tokens:
        if len(t) >= 2 and t not in seen:
            seen.add(t)
            keywords.append(t)
        if len(t) >= 4 and _is_mostly_cjk(t):
            # 2-char + 3-char N-gram 回退, 让 store.search_entities 走 substring
            for n in (2, 3):
                for i in range(len(t) - n + 1):
                    sub = t[i : i + n]
                    if sub not in seen:
                        seen.add(sub)
                        keywords.append(sub)
    return keywords


def _is_mostly_cjk(s: str) -> bool:
    """超过一半字符在 CJK Unicode 区间内."""
    if not s:
        return False
    n_cjk = sum(1 for c in s if "一" <= c <= "鿿")
    return n_cjk * 2 >= len(s)


def _render_entity_chunk(
    entity: KGEntity,
    store: KGStore,
    q: KGQuery,
    max_neighbors: int,
) -> str:
    parts: list[str] = []
    head = f"{entity.name or entity.entity_id} ({entity.entity_id}) [{entity.entity_type}]"
    if entity.description:
        head += f": {entity.description}"
    parts.append(head)

    # belongs_to / parent_industry
    industries = q.find_by_predicate(entity.entity_id, PRED_BELONGS_TO)
    if industries:
        names = []
        for iid in industries[:max_neighbors]:
            e = store.get_entity(iid)
            names.append(e.name if e and e.name else iid)
        parts.append(f"  所属行业: {', '.join(names)}")

    # has_event
    events = q.find_by_predicate(entity.entity_id, PRED_HAS_EVENT)
    if events:
        names = []
        for eid in events[:max_neighbors]:
            e = store.get_entity(eid)
            if e and e.name:
                # H-203 修复：事件渲染带 publish_date——过期公告（如三年前减持）
                # 与今日事件同权进 prompt 是「时间有效性」最低限度要求。
                # H-201 修复：source 标注（fixture 假事件 vs announcement_etl 真事件）。
                pd = str((e.properties or {}).get("publish_date") or "")
                src = str((e.properties or {}).get("source") or "")
                label = e.name + (f"({pd})" if pd else "") + (f"[{src}]" if src else "")
                names.append(label)
            else:
                names.append(eid)
        parts.append(f"  相关事件: {', '.join(names)}")

    # related_to
    related = q.find_by_predicate(entity.entity_id, PRED_RELATED_TO)
    if related:
        names = []
        for rid in related[:max_neighbors]:
            e = store.get_entity(rid)
            names.append(e.name if e and e.name else rid)
        parts.append(f"  相关实体: {', '.join(names)}")

    # upstream_of
    upstream = q.find_by_predicate(entity.entity_id, PRED_UPSTREAM_OF)
    if upstream:
        names = []
        for uid in upstream[:max_neighbors]:
            e = store.get_entity(uid)
            names.append(e.name if e and e.name else uid)
        parts.append(f"  下游: {', '.join(names)}")

    # parent_industry chain
    if entity.entity_type == "Industry":
        chain = q.industry_ancestors(entity.entity_id)
        if len(chain) > 1:
            names = []
            for cid in chain:
                e = store.get_entity(cid)
                names.append(e.name if e and e.name else cid)
            parts.append(f"  行业上溯: {' → '.join(names)}")

    return "\n".join(parts)


__all__ = ["enrich_query"]
