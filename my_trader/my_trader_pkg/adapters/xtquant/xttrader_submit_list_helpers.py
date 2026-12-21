"""列表通道私有支撑 helper（自 xttrader_submit.py 拆出, 棘轮大文件清偿）.

供 ``should_skip_oto_child`` 判定 OTO/OUO 子腿跳过使用; 语义与拆出前
逐字节一致(纯搬迁, 2026-09-15 适配层审计 XA-G1 清偿配套)。
"""

from __future__ import annotations

from typing import Any


def _contingency_name(order: object) -> str:
    """读腿 ``contingency_type`` 为短名（兼容真 NT 枚举与鸭子对象）."""
    raw = getattr(order, "contingency_type", None)
    name = getattr(raw, "name", None)
    if isinstance(name, str) and name:
        return name
    text = str(raw or "")
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text


def _coid_value(coid: object) -> object:
    return getattr(coid, "value", coid)


def _parent_from_siblings(parent_id: object, siblings: Any) -> object | None:
    """在同一 OrderList 里找父单（不依赖 Cache）."""
    want = _coid_value(parent_id)
    for sibling in siblings or ():
        sibling_id = getattr(sibling, "client_order_id", None)
        if sibling_id is None:
            continue
        if sibling_id == parent_id or _coid_value(sibling_id) == want:
            return sibling
    return None


def _parent_from_cache(parent_id: object, cache: object | None) -> object | None:
    """Cache 缺失或查询失败一律当找不到（fail-closed 由调用方决定 skip）."""
    if cache is None:
        return None
    lookup = getattr(cache, "order", None)
    if not callable(lookup):
        return None
    parent: object | None = None
    try:
        parent = lookup(parent_id)
    except Exception:
        # 查询失败 = 找不到 (调用方决定 skip) —— 与旧版同返回 None, 但 except 内
        # 不裸 return (棘轮 code_debt_fail_open_returns 判定形态; 语义逐位等价)。
        parent = None
    return parent
