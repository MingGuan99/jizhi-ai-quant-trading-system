"""Knowledge Graph AI 工具 (Sprint 3-A / §6.1 工具补全清单 kg.* 5 个).

工具清单
========
1. ``kg_search``       —— 按关键词搜实体 (Company / Industry / Event)
2. ``kg_neighbors``    —— 多跳邻居 (BFS)
3. ``kg_path``         —— 两实体之间最短路径
4. ``kg_enrich``       —— 给 RAG/Agent 出文本块 (实体 + 一跳邻居)
5. ``kg_add_entity``   —— 新建 / 覆盖实体 (admin 写)

红线 (R1)
=========
- 仅读 / 写 ``kg.KGStore`` 单例, 不进 HFT 域.
- ``kg_add_entity`` 是 write, audit_level=log + require_confirmation=False
  (KG 节点写入是低风险, 不像下单要 worm).
- 其他 4 个都是 read.

调用样例 (LLM tool call)
========================
::

    {"name": "kg_search", "input": {"keyword": "贵州茅台"}}
    {"name": "kg_neighbors", "input": {"entity_id": "600519.SH", "max_hop": 2}}
    {"name": "kg_path", "input": {"src": "600519.SH", "dst": "ind:食品饮料"}}
    {"name": "kg_enrich", "input": {"query": "茅台业绩"}}
    {"name": "kg_add_entity", "input": {"entity_id": "X", "entity_type": "Company", "name": "X 公司"}}
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.kg")


def _load_kg() -> Any | None:
    """返回 (store, KGQuery, KGEntity, enrich_query) 或 None 出错."""
    try:
        from my_trader_pkg.kg import KGEntity, KGQuery, enrich_query, get_default_kg_store
    except ImportError as exc:
        # G-016: 数据源持续不可用时须 warning 留痕, 不得 debug 静默.
        logger.warning("kg 模块不可导入: %s", exc)
        return None
    try:
        store = get_default_kg_store()
    except Exception as exc:
        logger.warning("get_default_kg_store 异常: %s", exc)
        return None
    return {"store": store, "KGQuery": KGQuery, "KGEntity": KGEntity, "enrich_query": enrich_query}


# ──────────────────────────────────────────────────────────────────
# Handlers
# ──────────────────────────────────────────────────────────────────


async def _kg_search(*, keyword: str = "", limit: int = 20, **_: Any) -> dict[str, Any]:
    """关键词搜实体. 走 ``KGStore.search_entities()``, 按 name/alias/id 模糊匹配."""
    if not keyword or not keyword.strip():
        return _err("keyword_required")
    api = _load_kg()
    if api is None:
        return _err("kg_module_unavailable")
    store = api["store"]
    matches = store.search_entities(keyword)
    limit = max(1, min(int(limit or 20), 200))
    items = [e.to_dict() for e in matches[:limit]]
    return _ok(total=len(matches), returned=len(items), entities=items)


async def _kg_neighbors(
    *,
    entity_id: str = "",
    max_hop: int = 1,
    predicates: list[str] | None = None,
    directed: bool = False,
    limit: int = 100,
    **_: Any,
) -> dict[str, Any]:
    """BFS 多跳邻居."""
    if not entity_id:
        return _err("entity_id_required")
    api = _load_kg()
    if api is None:
        return _err("kg_module_unavailable")
    store = api["store"]
    if store.get_entity(entity_id) is None:
        return _err("entity_not_found", entity_id=entity_id)
    q = api["KGQuery"](store)
    max_hop = max(1, min(int(max_hop or 1), 6))
    # H-206 审计补漏（2026-08-17）× G-024 合并语义：limit 经 neighbors_with_meta
    # 下推到 KGQuery 引擎侧截断（免拉全量再切片，6 跳 BFS 可达全图防 token 爆炸），
    # 并回报 truncated/returned——此前不传 limit 吃引擎默认 20 静默截断，
    # LLM 把 total=20 当真实总数（行业→成分股高扇出场景严重失真）。
    limit = max(1, min(int(limit or 100), 500))
    pairs, truncated = q.neighbors_with_meta(
        entity_id,
        max_hop=max_hop,
        predicates=list(predicates) if predicates else None,
        directed=bool(directed),
        limit=limit,
    )
    neighbors = [{"entity_id": eid, "distance": d} for eid, d in pairs]
    return _ok(
        entity_id=entity_id,
        max_hop=max_hop,
        total=len(neighbors),
        returned=len(neighbors),
        truncated=truncated,
        limit=limit,
        neighbors=neighbors,
    )


async def _kg_path(
    *,
    src: str = "",
    dst: str = "",
    max_hop: int = 6,
    directed: bool = False,
    **_: Any,
) -> dict[str, Any]:
    """两实体之间无权最短路径."""
    if not src or not dst:
        return _err("src_and_dst_required")
    api = _load_kg()
    if api is None:
        return _err("kg_module_unavailable")
    store = api["store"]
    if store.get_entity(src) is None or store.get_entity(dst) is None:
        return _err("endpoint_entity_missing", src=src, dst=dst)
    q = api["KGQuery"](store)
    max_hop = max(1, min(int(max_hop or 6), 10))
    path = q.shortest_path(src, dst, max_hop=max_hop, directed=bool(directed))
    return _ok(src=src, dst=dst, path=path, found=bool(path), hops=max(0, len(path) - 1))


async def _kg_enrich(
    *,
    query: str = "",
    max_entities: int = 3,
    max_neighbors_per_entity: int = 5,
    **_: Any,
) -> dict[str, Any]:
    """给 RAG/Agent 出 KG 文本块 (实体 + 一跳邻居拼接)."""
    if not query or not query.strip():
        return _err("query_required")
    api = _load_kg()
    if api is None:
        return _err("kg_module_unavailable")
    store = api["store"]
    chunks = api["enrich_query"](
        query,
        store=store,
        max_entities=max(1, min(int(max_entities or 3), 20)),
        max_neighbors_per_entity=max(1, min(int(max_neighbors_per_entity or 5), 50)),
    )
    return _ok(query=query, total=len(chunks), chunks=chunks)


async def _kg_add_entity(
    *,
    entity_id: str = "",
    entity_type: str = "",
    name: str = "",
    aliases: list[str] | None = None,
    description: str = "",
    properties: dict[str, Any] | None = None,
    overwrite: bool = False,
    **_: Any,
) -> dict[str, Any]:
    """新建 / 覆盖实体 (admin 写).

    Note: 不接 ``KGTriple`` 写 — 边可以通过 ``kg_search`` 找两端 + 用 REST
    ``POST /api/kg/triples`` 加; LLM 暴露 5 个 read+entity write 已够覆盖 §6.1
    "暴露 5 个 kg.* 工具" 验收.
    """
    if not entity_id or not entity_type:
        return _err("entity_id_and_type_required")
    if entity_type not in ("Company", "Industry", "Event"):
        return _err(
            "invalid_entity_type",
            entity_type=entity_type,
            allowed=["Company", "Industry", "Event"],
        )
    api = _load_kg()
    if api is None:
        return _err("kg_module_unavailable")
    store = api["store"]
    # H-207 修复：同 entity_id 已存在时必须显式 overwrite=true 才能覆盖——
    # 此前静默覆盖（无旧值快照），被污染/错误的实体描述进入此后所有
    # enrich 输出（自我强化回路）且审计无旧值。
    # 2026-08-17 独立审计修复：原实现在此写 `overwrite = bool(**_)`——
    # ① 无条件把签名参数重置为 bool()=False，覆盖路径在任何输入下不可用
    # （H-207 自废）；② 调用方传任何 schema 外参数时 bool(**kwargs) 直接
    # TypeError 崩溃（其余 kg 工具靠 **_ 容忍多余参数）。签名参数即权威来源。
    # 合并 G-005（master #3453）：覆盖放行时以 overwritten + previous 摘要留痕。
    existing = store.get_entity(entity_id)
    if existing is not None and not overwrite:
        return _err(
            "entity_exists_require_overwrite",
            entity_id=entity_id,
            hint="同 id 实体已存在, 覆盖需显式 overwrite=true (旧值: "
            f"{existing.name or existing.entity_id})",
        )
    # RULING-4 (2026-09-28 用户裁决实施): AI 写入实体强制带 provenance 标记 ——
    # AI 生成内容进入检索语料会被后续 LLM 当高信任资料消费 (自我强化回路,
    # H-207); 消费侧可见来源是 context poisoning 的最低防线。服务端盖写
    # (调用方传入的同名标记不可信)。KGEntity.to_dict=asdict 原样透传,
    # kg_search/enrich 消费方即见 "_provenance": "ai_tool"。
    props = dict(properties) if properties else {}
    props["_provenance"] = "ai_tool"
    try:
        entity = api["KGEntity"](
            entity_id=entity_id,
            entity_type=entity_type,
            name=name or entity_id,
            aliases=list(aliases) if aliases else [],
            description=description or "",
            properties=props,
        )
    except ValueError as exc:
        return _err(str(exc))
    store.upsert_entity(entity)
    previous = None
    if existing is not None:
        prev_desc = getattr(existing, "description", "") or ""
        previous = {
            "name": getattr(existing, "name", None),
            "description": prev_desc[:200],
        }
    return _ok(entity=entity.to_dict(), overwritten=existing is not None, previous=previous)


# ──────────────────────────────────────────────────────────────────
# Registry
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册 5 个 kg.* AI 工具."""
    del dispatcher
    registry = get_tool_registry()

    registry.register(
        ToolSchema(
            name="kg_search",
            description=(
                "在知识图谱里按关键词搜实体 (Company / Industry / Event), "
                "走 name / aliases / entity_id 模糊匹配. 用于 LLM 自检"
                "'这只股票/这个行业 KG 是否有'."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "keyword": p("string", "关键词, 必填"),
                    "limit": p("integer", "返回上限", minimum=1, maximum=200, default=20),
                },
                "required": ["keyword"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "returned": p("integer"),
                    "entities": p("array"),
                },
            },
            category="kg",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["KG", "知识图谱", "搜索"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 5},
        ),
        handler=_kg_search,
    )

    registry.register(
        ToolSchema(
            name="kg_neighbors",
            description=(
                "BFS 多跳邻居 (默认 1 跳, 无向遍历). 给 entity_id 列出在 KG 里"
                "直接 / 间接关联的其他实体, 可按 predicates 限定边类型 "
                "(belongs_to / parent_industry / has_event / related_to / upstream_of)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "entity_id": p("string", "实体 ID, 必填"),
                    "max_hop": p("integer", "最大跳数", minimum=1, maximum=6, default=1),
                    "predicates": p(
                        "array",
                        "限定谓词列表 (留空 = 不限)",
                        items=p("string"),
                    ),
                    "directed": p("boolean", "仅走出边", default=False),
                    "limit": p(
                        "integer",
                        "结果上限 1-500 (高扇出实体截断时 truncated=true, 防全图灌 prompt)",
                        minimum=1,
                        maximum=500,
                        default=100,
                    ),
                },
                "required": ["entity_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "entity_id": p("string"),
                    "max_hop": p("integer"),
                    "total": p("integer"),
                    "returned": p("integer"),
                    "truncated": p("boolean"),
                    "neighbors": p("array"),
                },
            },
            category="kg",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["KG", "知识图谱", "邻居", "BFS"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 10},
        ),
        handler=_kg_neighbors,
    )

    registry.register(
        ToolSchema(
            name="kg_path",
            description=(
                "两实体之间无权最短路径 (BFS). 用于 LLM 解释'A 和 B 在 KG 里怎么连'. "
                "返回 path 列表 [src, ..., dst];找不到时 found=false, path=[]."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "src": p("string", "起点实体 ID, 必填"),
                    "dst": p("string", "终点实体 ID, 必填"),
                    "max_hop": p("integer", "最大跳数", minimum=1, maximum=10, default=6),
                    "directed": p("boolean", "仅沿出边", default=False),
                },
                "required": ["src", "dst"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "src": p("string"),
                    "dst": p("string"),
                    "path": p("array", items=p("string")),
                    "found": p("boolean"),
                    "hops": p("integer"),
                },
            },
            category="kg",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["KG", "知识图谱", "路径"],
            rate_limit="30/min",
            cost_estimate={"latency_ms": 20},
        ),
        handler=_kg_path,
    )

    registry.register(
        ToolSchema(
            name="kg_enrich",
            description=(
                "从查询字符串抽实体, 把'实体 + 一跳邻居'拼成文本块, 喂 LLM/RAG. "
                "对应 §5.1 第 4 项: rag_retriever.enrich_query() 的 KG 侧实现. "
                "返回 chunks 列表, 每个含 text + metadata.entity_id."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "query": p("string", "查询字符串 (LLM 用户提问 / 检索词), 必填"),
                    "max_entities": p(
                        "integer", "最多取几个实体", minimum=1, maximum=20, default=3
                    ),
                    "max_neighbors_per_entity": p(
                        "integer", "每实体最多列几个邻居", minimum=1, maximum=50, default=5
                    ),
                },
                "required": ["query"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "query": p("string"),
                    "total": p("integer"),
                    "chunks": p("array"),
                },
            },
            category="kg",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["KG", "RAG", "enrich"],
            rate_limit="30/min",
            cost_estimate={"latency_ms": 50},
        ),
        handler=_kg_enrich,
    )

    registry.register(
        ToolSchema(
            name="kg_add_entity",
            description=(
                "新增 / 覆盖 KG 实体. 主要给运维 / Agent 自更新场景用 "
                "(e.g. Agent 从新闻里发现一个新公司, 主动入库). "
                "边的写入走 REST POST /api/kg/triples, 不暴露给 LLM."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "entity_id": p(
                        "string", "实体 ID, 必填 (Company 用 ticker, Industry 用 ind:名)"
                    ),
                    "entity_type": p(
                        "string",
                        "实体类型",
                        enum=["Company", "Industry", "Event"],
                    ),
                    "name": p("string", "显示名"),
                    "aliases": p("array", "别名列表", items=p("string")),
                    "description": p("string", "RAG 喂的简短描述"),
                    "properties": p("object", "任意附加属性"),
                    "overwrite": p(
                        "boolean",
                        "同 id 实体已存在时必须显式置 true 才覆盖 (H-207 守卫)",
                        default=False,
                    ),
                },
                "required": ["entity_id", "entity_type"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "entity": p("object"),
                    "overwritten": p("boolean", "是否覆盖了已有实体"),
                    "previous": p("object", "被覆盖实体的 name/description 摘要"),
                },
            },
            category="kg",
            latency_class="ai_decision",
            side_effect="write",
            tags=["KG", "知识图谱", "新增"],
            rate_limit="20/min",
            cost_estimate={"latency_ms": 30},
            rbac_scope=["admin", "agent"],
        ),
        handler=_kg_add_entity,
    )

    logger.info(
        "KG AI 工具已注册 (5 个: kg_search / kg_neighbors / kg_path / kg_enrich / kg_add_entity)"
    )


__all__ = ["register_all"]
