"""限售解禁类型的业务归一词表 (2026-11-22).

为什么需要单独一份
==================
解禁日历的 ``限售股类型`` 是东财**厂商原始词表**: 同一业务含义有多种写法, 且复合批次
用逗号把多个类型串起来 (实测 ``股权激励期权行权,公开发行原股东限售股份``)。落库侧
(``intel.fetchers_c3``) 与查询侧 (``ai_tools.tools.intel_research``) 若各写一份映射,
「网下配售解禁」就会出现两套口径 —— 同语义双实现禁止, 故本模块是**唯一权威**:
两侧只 import, 不复制词表。

用户裁决 (2026-11-22)
=====================
- **网下配售解禁 = ``首发机构配售股份``** (IPO 网下/机构配售股份);
- **战略配售单独算** (``首发战略配售股份`` / ``公开发行战略配售股份``), 不并入网下配售。

未知与缺失
==========
- 空值/缺列/NaN → 空元组: **不产出任何类别**, 不得把「类型未知」冒充成「其他解禁」;
- 词表外原值 → ``未分类``, 原值可经 :func:`unmapped_release_types` 取回留痕
  (``upstream_parse_zero_guard.md``: 未知不得静默归入已知类别);
- 厂商显式 ``其他类型`` → ``其他解禁``, 与「词表外未知」区分开。
"""

from __future__ import annotations

import re as _re
from typing import Any

#: 业务类别受控枚举 (稳定顺序同时决定 :func:`classify_release_types` 的输出顺序).
RELEASE_CATEGORIES: tuple[str, ...] = (
    "定增解禁",
    "网下配售解禁",
    "战略配售解禁",
    "首发原股东解禁",
    "股权激励解禁",
    "股权分置解禁",
    "追加承诺解禁",
    "其他解禁",
    "未分类",
)

_CATEGORY_INDEX: dict[str, int] = {name: idx for idx, name in enumerate(RELEASE_CATEGORIES)}

#: 东财 ``FREE_SHARES_TYPE`` 原始值 → 业务类别.
#: 只收**实测出现过**的原值; 新原值先补这里再发布, 未补者按「未分类」留痕。
_RELEASE_TYPE_CATEGORY: dict[str, str] = {
    # 定增: 定向增发机构配售股份
    "定向增发机构配售股份": "定增解禁",
    # 网下配售: 2026-11-22 用户裁决「首发机构配售股份 = 网下配售」
    "首发机构配售股份": "网下配售解禁",
    # 战略配售: 用户裁决单独算, 不与网下配售合并
    "首发战略配售股份": "战略配售解禁",
    "公开发行战略配售股份": "战略配售解禁",
    # IPO 前原股东: 主板写「首发」, 注册制/北交所写「公开发行」, 业务同义
    "首发原股东限售股份": "首发原股东解禁",
    "公开发行原股东限售股份": "首发原股东解禁",
    # 股权激励 (含期权行权与一般股份, 均为激励计划行权/解锁)
    "股权激励限售股份": "股权激励解禁",
    "股权激励期权行权": "股权激励解禁",
    "股权激励一般股份": "股权激励解禁",
    # 历史遗留与承诺锁定
    "股权分置限售股份": "股权分置解禁",
    "追加承诺限售股份上市流通": "追加承诺解禁",
    # 厂商显式「其他」; 与词表外未知 (未分类) 区分
    "其他类型": "其他解禁",
}

#: 复合类型分隔符: 实测半角逗号, 全角与顿号按同义防御.
_SEPARATOR_RE = _re.compile(r"[,，、]")

#: 文本形态的空值标记 (akshare 偶把缺失渲染成这些字面量).
_MISSING_TEXT: frozenset[str] = frozenset({"nan", "none", "nat", "<na>"})


def _clean_text(raw: Any) -> str:
    """任意值 → 去空白文本; None/NaN/NaT/pd.NA 由 :func:`split_release_types` 统一判缺."""
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw.strip()
    if isinstance(raw, float) and raw != raw:  # NaN (含 numpy.float64)
        return ""
    return str(raw).strip()


def split_release_types(raw: Any) -> tuple[str, ...]:
    """原始类型串 → 去重后的类型片段 (保持原序).

    复合批次 ``"股权激励期权行权,公开发行原股东限售股份"`` → 两个片段。
    空值/缺列/纯空白 → ``()``。
    """
    text = _clean_text(raw)
    if not text or text.lower() in _MISSING_TEXT:
        return ()
    parts: list[str] = []
    for chunk in _SEPARATOR_RE.split(text):
        part = chunk.strip()
        if part and part not in parts:
            parts.append(part)
    return tuple(parts)


def classify_release_types(raw: Any) -> tuple[str, ...]:
    """原始类型串 → 业务类别元组 (按 :data:`RELEASE_CATEGORIES` 顺序去重).

    任一未识别片段都会并入 ``未分类`` —— 混合批次同时保留已知类别与未知标记,
    不因一个未知片段丢掉其余已知信息。
    """
    parts = split_release_types(raw)
    if not parts:
        return ()
    categories: set[str] = set()
    has_unmapped = False
    for part in parts:
        category = _RELEASE_TYPE_CATEGORY.get(part)
        if category is None:
            has_unmapped = True
        else:
            categories.add(category)
    if has_unmapped:
        categories.add("未分类")
    return tuple(sorted(categories, key=_CATEGORY_INDEX.__getitem__))


def unmapped_release_types(raw: Any) -> tuple[str, ...]:
    """原始类型串里未命中词表的片段 (供告警/留痕); 全部命中 → ``()``."""
    return tuple(part for part in split_release_types(raw) if part not in _RELEASE_TYPE_CATEGORY)


def release_categories_text(raw: Any) -> str:
    """原始类型串 → 逗号分隔的业务类别串 (落库/展示用); 空值 → ``""``."""
    return ",".join(classify_release_types(raw))


__all__ = [
    "RELEASE_CATEGORIES",
    "classify_release_types",
    "release_categories_text",
    "split_release_types",
    "unmapped_release_types",
]
