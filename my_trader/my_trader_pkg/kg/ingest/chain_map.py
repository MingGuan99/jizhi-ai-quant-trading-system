"""产业链知识库 → KG (P3 3.2: 知识库灌入 kg_* 图谱).

数据源
======
intel.sqlite 的 themes/theme_members (题材库 SQLite 权威, SPEC 2026-08-24
G1; 默认路径经 IntelConfig.from_env().db_path 解析, 显式 db_path 参数可覆盖).

映射约定
========
- 题材 → Industry 实体 ``ind:{题材名}`` (与 sw_industry 概念股同型,
  属性 theme_id/keywords/source=chain_map; aliases = theme_id + keywords,
  供 kg_search 关键词直查);
- 公司 → Company 实体 (id = code), 属性 segment/chain_role/relevance/
  business_pct/verified/weight. **与 universe 灌入的公司合并属性**: 以上
  字段以本线为准 (同键覆盖), 其余键保留既有值; aliases/name/description
  只增不覆 (保 universe 数据不丢);
- 边: ``Company --belongs_to--> 题材`` (confidence = verified?1.0:0.5,
  source=chain_map).

失败优雅
========
库缺失 / 空库 / 读取失败 → log.warning 返回空结果, 不阻断其他 ingest
子线 (同 :mod:`kg.ingest` 红线 R1).

Returns
-------
``{"new_entities": int, "new_triples": int, "themes": int, "nodes": int,
"duration_sec": float}``
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.kg.store import KGStore
from my_trader_pkg.kg.types import (
    ENTITY_COMPANY,
    ENTITY_INDUSTRY,
    PRED_BELONGS_TO,
    KGEntity,
    KGTriple,
)

logger = logging.getLogger(__name__)


def _resolve_db_path(explicit: str | None) -> Path | None:
    # 注意: 不读 os.environ (code_debt env 绕行棘轮, 新文件 ceiling=0);
    # 路径只走显式参数 / IntelConfig 默认, 测试可用显式参数覆盖。
    if explicit:
        return Path(explicit)
    try:
        from my_trader_pkg.intel.config import IntelConfig

        return IntelConfig.from_env().db_path
    except Exception:  # intel 域不可用: 优雅跳过 (空结果)
        return None


def _load_themes(db_path: Path | None) -> list[dict[str, Any]]:
    if db_path is None or not db_path.exists():
        return []
    try:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(db_path)
        try:
            return st.theme_dicts()
        finally:
            st.close()
    except Exception as exc:  # 库损坏/不可读: 优雅跳过
        logger.warning("intel 库不可读 %s: %s", db_path, exc)
        return []


def _theme_entity(theme: dict[str, Any]) -> KGEntity | None:
    name = str(theme.get("name") or "").strip()
    tid = str(theme.get("theme_id") or "").strip()
    if not name or not tid:
        return None
    keywords = [str(k).strip() for k in (theme.get("keywords") or []) if str(k).strip()]
    return KGEntity(
        entity_id=f"ind:{name}",
        entity_type=ENTITY_INDUSTRY,
        name=name,
        aliases=[tid, *keywords],
        properties={"theme_id": tid, "keywords": keywords, "source": "chain_map"},
        description=f"产业链题材 {name} (chain_map theme_id={tid}, 关键词: {', '.join(keywords)})",
    )


def _company_props(node: dict[str, Any]) -> dict[str, Any]:
    keys = ("segment", "chain_role", "relevance", "business_pct", "verified", "weight")
    props = {k: node[k] for k in keys if k in node and node[k] is not None}
    # R2-B9 (KG-F9): 新建实体补 source 键 (H-201/H-212 分型对该路径失效)
    props.setdefault("source", "chain_map")
    return props


def ingest_chain_map(store: KGStore, db_path: str | None = None) -> dict[str, Any]:
    """把题材库 (intel.sqlite) 灌入 KG. 幂等 (upsert 语义, 可重复跑)."""
    start = time.monotonic()
    src = _resolve_db_path(db_path)
    themes = _load_themes(src)
    if src is None or not themes:
        logger.warning("题材库不可用 (db=%s), chain_map 灌入跳过", src)
        return {
            "new_entities": 0,
            "new_triples": 0,
            "themes": 0,
            "nodes": 0,
            "duration_sec": round(time.monotonic() - start, 3),
            "skipped": True,
        }

    new_entities = 0
    new_triples = 0
    nodes_total = 0
    theme_n = 0
    # B9-K8 (2026-08-28): 直调路径（非 kg.cli）自带 batch（announcement_event.py
    # H-213 先例）——否则逐实体全量 JSON 写盘 O(N²)。嵌套安全: cli 层已包时
    # 内层退出不提前落盘。
    with store.batch():
        for theme in themes:
            te = _theme_entity(theme)
            if te is None:
                continue
            theme_n += 1
            existing = store.get_entity(te.entity_id)
            if existing is None:
                new_entities += 1
            else:
                # R2-B9 (KG-F4): 同名 ind:{名称} 跨源覆写 —— sw_code/level 会被
                # 题材实体整体替换 (教育/半导体设备等实际重名); 合并保留旧键
                merged = dict(existing.properties or {})
                merged.update(te.properties or {})
                # 债-32: 对齐公司分支 —— 题材合并也保留旧 description/created_at
                # (旧实现漏传 → 合并即抹掉描述与建时戳, 与「只增不覆」承诺矛盾)
                te = KGEntity(
                    entity_id=te.entity_id,
                    entity_type=te.entity_type,
                    name=te.name,
                    aliases=te.aliases,
                    properties=merged,
                    description=existing.description or te.description,
                    created_at=existing.created_at or te.created_at,
                )
            store.upsert_entity(te)
            for node in theme.get("nodes") or []:
                if not isinstance(node, dict):
                    continue
                code = str(node.get("code") or "").strip()
                if not code:
                    continue
                # H-202 同族收口（2026-09-28）：题材成员落库是**6 位裸码**
                # （intel/store.py:upsert_member 归一，2026-09-16 F-1 裁决），
                # 而 KG 公司节点与边一律用**带交易所后缀**的标准 ID。不复用同一
                # 转换就会重演 announcement_event H-202「建了 600519.SH 节点、
                # 边却挂在 600519」的孤儿边问题 —— 本次实证：
                # `in_edges(ind:CPO/光模块)` 收到 `('300502', 'belongs_to')`，
                # 于是 `neighbors("300502.SZ")` 恒为空（动线测试红）。
                # 权威转换只有一处（禁双实现），故直接复用。
                from my_trader_pkg.kg.ingest.announcement_event import _normalize_company_id

                code = _normalize_company_id(code)
                nodes_total += 1
                props = _company_props(node)
                existing = store.get_entity(code)
                if existing is None:
                    new_entities += 1
                    store.upsert_entity(
                        KGEntity(
                            entity_id=code,
                            entity_type=ENTITY_COMPANY,
                            name=str(node.get("name") or ""),
                            aliases=[str(node.get("name"))] if node.get("name") else [],
                            properties=props,
                            description=f"chain_map 产业链节点 ({te.name})",
                        )
                    )
                else:
                    # 合并属性, 不覆盖 universe 灌入的既有数据
                    merged_props = {**existing.properties, **props}
                    aliases = list(existing.aliases)
                    nm = str(node.get("name") or "")
                    if nm and nm not in aliases:
                        aliases.append(nm)
                    # KG-A-09 (2026-09-30 首审): filler 占位允许被真实名愈合 ——
                    # 对齐 xtquant_universe 的 H-204/R2-B9-KG-F3 口径。旧实现
                    # name=existing.name or nm 保住占位名, 真实名只进 aliases,
                    # RAG chunk 头行永远是「占位股票601127」。愈合后占位名退入
                    # aliases 保留检索。
                    is_filler = bool((existing.properties or {}).get("is_filler"))
                    new_name = existing.name or nm
                    if is_filler and nm:
                        new_name = nm
                        if existing.name and existing.name != nm and existing.name not in aliases:
                            aliases.append(existing.name)
                    store.upsert_entity(
                        KGEntity(
                            entity_id=existing.entity_id,
                            entity_type=existing.entity_type,
                            name=new_name,
                            aliases=aliases,
                            properties=merged_props,
                            description=existing.description or f"chain_map 产业链节点 ({te.name})",
                            created_at=existing.created_at,
                        )
                    )
                conf = 1.0 if props.get("verified") else 0.5
                had_edge = (PRED_BELONGS_TO, te.entity_id) in store.out_edges(code)
                store.add_triple(
                    KGTriple(
                        code, PRED_BELONGS_TO, te.entity_id, confidence=conf, source="chain_map"
                    )
                )
                if not had_edge:
                    new_triples += 1
    return {
        "new_entities": new_entities,
        "new_triples": new_triples,
        "themes": theme_n,
        "nodes": nodes_total,
        "duration_sec": round(time.monotonic() - start, 3),
    }
