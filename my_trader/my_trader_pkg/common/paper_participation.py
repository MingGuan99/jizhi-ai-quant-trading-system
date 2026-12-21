"""paper journal参与事实的纯校验；SQL写权唯一留在DailyTradeJournal。"""

from __future__ import annotations
from decimal import Decimal, InvalidOperation
from typing import Any
import json
import uuid


def cash_value(raw: str) -> Decimal:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("初始本金必须是精确字符串")
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError("初始本金不可解析") from exc
    if not value.is_finite() or value < 0:
        raise ValueError("初始本金必须有限且非负")
    return value


def declared_inputs(declared_venues: Any, initial_cash: Any) -> tuple[list[str], dict[str, str]]:
    venues = list(dict.fromkeys(str(venue) for venue in declared_venues))
    if not venues or any(v not in {"SH", "SZ", "BJ"} for v in venues):
        raise ValueError("参与所必须是本轮真实声明的SH/SZ/BJ非空集合")
    cash = (
        {v: initial_cash for v in venues} if isinstance(initial_cash, str) else dict(initial_cash)
    )
    if set(cash) != set(venues):
        raise ValueError("本金声明与本轮参与所不一致")
    for value in cash.values():
        cash_value(value)
    return venues, cash


def decode_scope(row: Any) -> dict[str, Any]:
    try:
        journal_id, version, venues_raw, cash_raw = row
        if type(version) is not int or version != 1:
            raise ValueError("参与版本未知")
        uuid.UUID(journal_id)
        venues = json.loads(venues_raw)
        cash = json.loads(cash_raw)
        if (
            not isinstance(venues, list)
            or len(set(venues)) != len(venues)
            or not isinstance(cash, dict)
        ):
            raise ValueError("参与字段形状非法")
        declared_inputs(venues, cash)
        return dict(
            journal_id=journal_id,
            schema_version=version,
            declared_venues=venues,
            initial_cash_by_venue=cash,
            newly_initialized=[],
        )
    except Exception as exc:
        raise RuntimeError("PARTICIPATION_UNKNOWN: 参与事实损坏或版本未知") from exc
