"""Knowledge Graph 数据模型 (Phase 4 S4.5, 2026-05-15)."""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

EntityType = Literal["Company", "Industry", "Event"]

ENTITY_COMPANY: EntityType = "Company"
ENTITY_INDUSTRY: EntityType = "Industry"
ENTITY_EVENT: EntityType = "Event"


# 核心谓词常量 (开放集合, 但常用的提前声明)
PRED_BELONGS_TO = "belongs_to"
"""Company → Industry"""

PRED_PARENT_INDUSTRY = "parent_industry"
"""Industry → Industry"""

PRED_RELATED_TO = "related_to"
"""通用关联, 双向语义."""

PRED_HAS_EVENT = "has_event"
"""Company / Industry → Event"""

PRED_UPSTREAM_OF = "upstream_of"
"""Company → Company (供应商关系, 有向)."""


# ──────────────────────────────────────────────────────────────────────────────
# Entity
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class KGEntity:
    """图节点 (实体).

    Fields
    ------
    entity_id : str
        唯一 id, 推荐用 ticker (e.g. ``"600000.SH"``) 或 normalized name.
    entity_type : EntityType
    name : str
        显示名 (中文 / 英文皆可).
    aliases : list[str]
        别名, 用于关键词匹配.
    properties : dict
        任意附加属性, e.g. ``{"market_cap": 12e9, "ipo_date": "2009-01-01"}``.
    description : str
        给 RAG 喂的简短描述.
    """

    entity_id: str
    entity_type: EntityType
    name: str = ""
    aliases: list[str] = field(default_factory=list)
    properties: dict[str, Any] = field(default_factory=dict)
    description: str = ""
    created_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if not isinstance(self.entity_id, str) or not self.entity_id.strip():
            raise ValueError("entity_id 必填")
        self.entity_id = self.entity_id.strip()
        if self.entity_type not in ("Company", "Industry", "Event"):
            raise ValueError(f"非法 entity_type: {self.entity_type!r}")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> KGEntity:
        return cls(
            entity_id=d["entity_id"],
            entity_type=d["entity_type"],
            name=d.get("name", ""),
            aliases=list(d.get("aliases") or []),
            properties=dict(d.get("properties") or {}),
            description=d.get("description", ""),
            created_at=float(d.get("created_at", time.time())),
        )

    def matches_keyword(self, kw: str) -> bool:
        """简单关键词匹配 (用于 RAG enrich): 名称 / 别名 / id 含 kw."""
        kw = kw.lower()
        if not kw:
            return False
        if kw in self.name.lower() or kw in self.entity_id.lower():
            return True
        return any(kw in a.lower() for a in self.aliases)


# ──────────────────────────────────────────────────────────────────────────────
# Triple
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class KGTriple:
    """有向边 (subject, predicate, object)."""

    subject: str
    predicate: str
    object: str
    confidence: float = 1.0
    """边的置信度, 0-1; e.g. NLP 抽出的边可能 <1.0."""
    source: str = ""
    """edge 来源 (e.g. ``"manual"`` / ``"news_ner"`` / ``"wind_industry"``)."""
    properties: dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        for k in ("subject", "predicate", "object"):
            v = getattr(self, k)
            if not isinstance(v, str) or not v.strip():
                raise ValueError(f"{k} 必填")
            setattr(self, k, v.strip())
        if not (0.0 <= self.confidence <= 1.0):
            raise ValueError(f"confidence 必须 [0,1], got {self.confidence}")

    @property
    def key(self) -> tuple[str, str, str]:
        """三元组的 dedup key."""
        return (self.subject, self.predicate, self.object)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> KGTriple:
        return cls(
            subject=d["subject"],
            predicate=d["predicate"],
            object=d["object"],
            confidence=float(d.get("confidence", 1.0)),
            source=d.get("source", ""),
            properties=dict(d.get("properties") or {}),
            created_at=float(d.get("created_at", time.time())),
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
    "KGTriple",
]
