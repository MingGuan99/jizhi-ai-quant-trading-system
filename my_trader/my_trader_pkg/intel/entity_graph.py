"""产业链知识图谱 (信息源扩容 SPEC §9.11, M3) — entity_rel 关系资产.

供应商/客户/竞争/控股 链: 新闻→标的多一跳的传导捕获 (例: 字节新闻 →
上游算力 → 光模块, 未必在 ai-video 成分内). 三阶来源:
- prospectus/manual: 人工/种子确认 (conf=1.0, 主库);
- research: 研报提取 (conf=0.8, 主库);
- llm: 模型提取 (conf<0.8 → 不进主库, 只入 attribution_review
  'graph_candidate' 队列, 周人工抽检通过后经 add_rel 确认入库, K11).

归因接线: AttributionEngine.attribute 的 L2 未命中时, 经 neighbors
一跳传导 → 低置信 peripheral 关联 (conf 打 8 折), evidence 写明传导链.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.entity_graph")

_RELS = frozenset({"supplier_of", "customer_of", "competitor_of", "holds"})

_MAIN_CONF = {"manual": 1.0, "prospectus": 0.95, "research": 0.8}


def add_rel(
    st: IntelStore,
    src_code: str,
    rel: str,
    dst_code: str,
    *,
    source: str,
    conf: float | None = None,
    biz_date: str,
) -> None:
    """主库关系写入 (人工/种子/研报级). llm 来源走 suggest_rel."""
    if rel not in _RELS:
        raise ValueError(f"非法关系类型 {rel!r} (受控枚举 {sorted(_RELS)})")
    conf = _MAIN_CONF.get(source, 0.8) if conf is None else float(conf)
    st.entity_rel_upsert(src_code, rel, dst_code, source=source, conf=conf, biz_date=biz_date)


def suggest_rel(st: IntelStore, src_code: str, rel: str, dst_code: str, *, evidence: str) -> int:
    """LLM 候选: 不进主库, 入复核队列 (周人工抽检通过后 add_rel)."""
    if rel not in _RELS:
        return 0
    return st.attribution_review_add(
        "",
        "graph_candidate",
        json.dumps(
            {"src": src_code, "rel": rel, "dst": dst_code, "evidence": evidence[:200]},
            ensure_ascii=False,
            allow_nan=False,
        ),
    )


def neighbors(st: IntelStore, code: str, *, min_conf: float = 0.8) -> list[dict[str, Any]]:
    """一跳邻居 (主库级 conf≥min_conf); 归因传导消费."""
    return [r for r in st.entity_rel_neighbors(code) if float(r.get("conf") or 0) >= min_conf]


def seed_from_path(st: IntelStore, path: Path, biz_date: str) -> int:
    """手工种子 JSON: {"rels":[{"src","rel","dst","source","conf"}]}."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning("entity_rel 种子读取失败: %s", e)
        return 0
    n = 0
    for x in data.get("rels", []):
        if not isinstance(x, dict):
            continue
        try:
            add_rel(
                st,
                str(x["src"]),
                str(x["rel"]),
                str(x["dst"]),
                source=str(x.get("source") or "manual"),
                conf=float(x.get("conf") or 0) or None,
                biz_date=biz_date,
            )
            n += 1
        except (KeyError, ValueError) as e:
            logger.warning("entity_rel 种子条目跳过: %s", e)
    return n


__all__ = ["add_rel", "suggest_rel", "neighbors", "seed_from_path"]
