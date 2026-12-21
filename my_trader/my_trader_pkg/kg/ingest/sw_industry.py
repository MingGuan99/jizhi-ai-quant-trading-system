"""申万行业树 → KG Industry 节点 + ``parent_industry`` 边 (Sprint 3-A).

数据源
======
fixture ``sw_industries.json`` 含申万一级 (28) + 二级 (~120) + 三级 (~20) +
概念股 (~40), 合计 ≥ 200 Industry 节点. 真实接 wind / 申万官方实时下载列入
followup.

实体 ID 约定
============
- 申万 SW 标准行业:  ``ind:{中文名}``  (与 :mod:`xtquant_universe` 的
  ``belongs_to`` 边对应, 公司能一跳走到行业)
- 概念股:           ``ind:{概念名}``  (节点 type 仍是 Industry, 通过
  ``parent_industry`` 边挂到对应一级行业下)

边
==
- ``Industry  --parent_industry-->  Industry``  (子级 → 父级)

Returns
-------
``ingest_industry()`` 返回 ``{"new_entities": int, "new_triples": int,
"levels": {"l1": int, "l2": int, "l3": int, "concept": int},
"duration_sec": float}``.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.kg.store import KGStore
from my_trader_pkg.kg.types import (
    ENTITY_INDUSTRY,
    PRED_PARENT_INDUSTRY,
    KGEntity,
    KGTriple,
)

logger = logging.getLogger(__name__)

_FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "sw_industries.json"


def industry_entity_id(name: str) -> str:
    """统一 industry id 命名 (与 xtquant_universe.belongs_to 边对齐)."""
    return f"ind:{name.strip()}"


def ingest_industry(
    store: KGStore,
    *,
    fixture_path: Path | None = None,
    source_tag: str = "sw_industry",
) -> dict[str, Any]:
    """灌申万行业树 + 概念股 → KG Industry 节点 + ``parent_industry`` 边."""
    start = clock.perf_sec()
    path = fixture_path or _FIXTURE_PATH
    if not path.exists():
        logger.warning("[kg.ingest.industry] fixture 缺失: %s", path)
        return {
            "new_entities": 0,
            "new_triples": 0,
            "levels": {"l1": 0, "l2": 0, "l3": 0, "concept": 0},
            "duration_sec": 0.0,
        }
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("[kg.ingest.industry] fixture 读取失败: %s", exc)
        return {
            "new_entities": 0,
            "new_triples": 0,
            "levels": {"l1": 0, "l2": 0, "l3": 0, "concept": 0},
            "duration_sec": 0.0,
        }

    levels = {"l1": 0, "l2": 0, "l3": 0, "concept": 0}
    new_entities = 0
    new_triples = 0

    # B9-K8 (2026-08-28): 直调路径（非 kg.cli）自带 batch（announcement_event.py
    # H-213 先例）——否则每次 upsert/add_triple 都全量 JSON 写盘 O(N²)。
    # 嵌套安全: cli 层已包时内层退出不提前落盘。
    with store.batch():
        # code → name 映射, 用于 二级 / 三级 parent 解析
        code_to_name: dict[str, str] = {}

        for item in raw.get("industries", []) or []:
            if not isinstance(item, dict):
                continue
            code = str(item.get("code") or "").strip()
            name = str(item.get("name") or "").strip()
            level = int(item.get("level") or 0)
            if not name or level not in (1, 2, 3):
                continue
            if code:
                code_to_name[code] = name
            eid = industry_entity_id(name)
            # 债-32 (2026-09-14): 整条替换抹掉 chain_map 写入的 aliases/description/
            # created_at(同名 ind:{名称} 跨源覆写, 与 KG-F4 反向) → 合并旧实体
            # 的 aliases/properties/description(sw_code 等新键优先)。
            existing = store.get_entity(eid)
            try:
                merged_props = dict(existing.properties or {}) if existing else {}
                merged_props.update({"sw_code": code, "level": level, "source": "fixture"})
                entity = KGEntity(
                    entity_id=eid,
                    entity_type=ENTITY_INDUSTRY,
                    name=name,
                    aliases=list(existing.aliases) if existing else [],
                    properties=merged_props,
                    description=existing.description if existing else "",
                    created_at=existing.created_at if existing else time.time(),
                )
            except ValueError as exc:
                logger.debug("[kg.ingest.industry] 跳过非法 industry: %s (%s)", name, exc)
                continue
            store.upsert_entity(entity)
            # KG-A-07 (2026-09-30 首审): new_* 只计真正新增 (对齐 chain_map 的
            # had_edge/existed 口径) —— 旧实现无条件 +1, 重跑计数虚增不幂等。
            if existing is None:
                new_entities += 1
            if level == 1:
                levels["l1"] += 1
            elif level == 2:
                levels["l2"] += 1
            else:
                levels["l3"] += 1
            parent_code = str(item.get("parent_code") or "").strip()
            if parent_code:
                parent_name = code_to_name.get(parent_code)
                if parent_name:
                    parent_eid = industry_entity_id(parent_name)
                    had_edge = (PRED_PARENT_INDUSTRY, parent_eid) in store.out_edges(eid)
                    try:
                        triple = KGTriple(
                            subject=eid,
                            predicate=PRED_PARENT_INDUSTRY,
                            object=parent_eid,
                            source=source_tag,
                        )
                        if not had_edge and store.add_triple(triple):
                            new_triples += 1
                    except ValueError as exc:
                        logger.debug("[kg.ingest.industry] 跳过非法 parent_industry: %s", exc)

        # 概念股: 挂到对应一级行业下
        for concept in raw.get("concept_industries", []) or []:
            if not isinstance(concept, dict):
                continue
            name = str(concept.get("name") or "").strip()
            parent_name = str(concept.get("parent_industry") or "").strip()
            if not name:
                continue
            eid = industry_entity_id(name)
            existing = store.get_entity(eid)
            try:
                # KG-A-02 (2026-09-30 首审): concept 循环套用 industries 循环的
                # 债-32 合并纪律 —— 旧实现 properties={"is_concept": True,
                # "source": "fixture"} 全量 upsert, 整体替换掉 chain_map 同名
                # ind:{题材} 实体的 aliases/properties/description (债-32 修了
                # industries 与 chain_map 两个方向, concept 是漏掉的第三方向)。
                merged_props = dict(existing.properties or {}) if existing else {}
                merged_props.update({"is_concept": True, "source": "fixture"})
                entity = KGEntity(
                    entity_id=eid,
                    entity_type=ENTITY_INDUSTRY,
                    name=name,
                    aliases=list(existing.aliases) if existing else [],
                    properties=merged_props,
                    description=existing.description if existing else "",
                    created_at=existing.created_at if existing else time.time(),
                )
            except ValueError as exc:
                logger.debug("[kg.ingest.industry] 跳过非法概念: %s (%s)", name, exc)
                continue
            store.upsert_entity(entity)
            # KG-A-07: 只计真正新增
            if existing is None:
                new_entities += 1
            levels["concept"] += 1
            if parent_name:
                parent_eid = industry_entity_id(parent_name)
                had_edge = (PRED_PARENT_INDUSTRY, parent_eid) in store.out_edges(eid)
                try:
                    triple = KGTriple(
                        subject=eid,
                        predicate=PRED_PARENT_INDUSTRY,
                        object=parent_eid,
                        source=source_tag,
                    )
                    if not had_edge and store.add_triple(triple):
                        new_triples += 1
                except ValueError as exc:
                    logger.debug("[kg.ingest.industry] 跳过非法 concept parent: %s", exc)

    duration = clock.perf_sec() - start
    logger.info(
        "[kg.ingest.industry] 入库 entities=%d triples=%d levels=%s in %.2fs",
        new_entities,
        new_triples,
        levels,
        duration,
    )
    return {
        "new_entities": new_entities,
        "new_triples": new_triples,
        "levels": levels,
        "duration_sec": round(duration, 3),
    }


__all__ = ["industry_entity_id", "ingest_industry"]
