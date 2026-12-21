"""题材雷达的概念行/规范化/合并原语 (2026-12-09).

从 ``theme_radar`` 拆出, 控制单文件体积; 只含纯数据与确定性合并, 不碰 DB/网络。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: 来源优先级 (driver_event / 候选排序); 稳定顺序, 不随抓取轮次变化。
SOURCE_ORDER = ("ths_summary", "em_flow", "ths_list", "ths_flow", "em_change")


@dataclass(frozen=True)
class ConceptRow:
    """单源一行概念 (raw_name + 可选催化/热度元数据)."""

    raw_name: str
    driver_event: str = ""
    leader: str = ""
    member_count: int = 0
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class MergedConcept:
    """跨源规范化合并后的一个概念."""

    norm_name: str
    raw_names: tuple[str, ...]
    driver_event: str
    sources: tuple[str, ...]
    leader: str
    member_count: int
    meta: dict[str, Any]


def norm_name(name: str) -> str:
    """概念名规范化: 空白/全角括号/尾缀/ASCII 大小写 (不做拼音或模糊归并)."""
    text = "".join(str(name or "").split())
    if not text:
        return ""
    table = str.maketrans(
        {
            "（": "(",
            "）": ")",
            "【": "[",
            "】": "]",
            "“": '"',
            "”": '"',
            "‘": "'",
            "’": "'",
        }
    )
    text = text.translate(table)
    for suffix in ("概念指数", "概念", "板块", "指数"):
        if len(text) > len(suffix) + 1 and text.endswith(suffix):
            text = text[: -len(suffix)]
            break
    return text.lower()


def to_float(value: Any) -> float | None:
    num: float | None = None
    try:
        num = float(value)
    except (TypeError, ValueError):
        num = None
    if num is None or num != num or abs(num) == float("inf"):
        return None
    return num


def to_int(value: Any) -> int:
    num = to_float(value)
    return int(num) if num is not None else 0


def merge_sources(fetched: dict[str, list[ConceptRow]]) -> tuple[list[MergedConcept], int]:
    """多源行 → 规范化合并列表 + 被折叠的重复行数 (确定性, 不做模糊归并)."""
    acc: dict[str, dict[str, Any]] = {}
    total = 0
    priority = {source: idx for idx, source in enumerate(SOURCE_ORDER)}
    for source in SOURCE_ORDER:
        for row in fetched.get(source, []):
            norm = norm_name(row.raw_name)
            if not norm:
                continue
            total += 1
            slot = acc.setdefault(
                norm,
                {
                    "norm_name": norm,
                    "raw_names": [],
                    "driver_event": "",
                    "driver_source": "",
                    "sources": [],
                    "leader": "",
                    "member_count": 0,
                    "meta": {},
                },
            )
            if row.raw_name not in slot["raw_names"]:
                slot["raw_names"].append(row.raw_name)
            if source not in slot["sources"]:
                slot["sources"].append(source)
            if row.driver_event and (
                not slot["driver_event"]
                or priority[source] < priority.get(slot["driver_source"], 99)
            ):
                slot["driver_event"] = row.driver_event
                slot["driver_source"] = source
            if row.leader and not slot["leader"]:
                slot["leader"] = row.leader
            if row.member_count and not slot["member_count"]:
                slot["member_count"] = row.member_count
            slot["meta"].update({k: v for k, v in row.meta.items() if v is not None})
    merged = [
        MergedConcept(
            norm_name=slot["norm_name"],
            raw_names=tuple(slot["raw_names"]),
            driver_event=str(slot["driver_event"]),
            sources=tuple(slot["sources"]),
            leader=str(slot["leader"]),
            member_count=int(slot["member_count"]),
            meta=dict(slot["meta"]),
        )
        for slot in acc.values()
    ]
    return merged, max(0, total - len(merged))


__all__ = [
    "SOURCE_ORDER",
    "ConceptRow",
    "MergedConcept",
    "merge_sources",
    "norm_name",
    "to_float",
    "to_int",
]
