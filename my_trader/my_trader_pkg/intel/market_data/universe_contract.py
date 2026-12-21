"""Universe 双 provider 的统一字段合同与业务哈希。"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any

from .errors import MarketInputError

UNIVERSE_FIELDS = (
    "symbol",
    "venue",
    "name",
    "listed_date",
    "delisted_date",
    "adv_20d",
    "is_st",
    "is_suspended",
    "investable",
    "excluded_reasons",
)


def _rows(value: Any, name: str) -> list[Mapping[str, Any]]:
    if isinstance(value, Mapping):
        value = value.get("rows", value.get("data", value))
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise MarketInputError(f"universe {name} 必须是 rows 数组")
    rows = [row for row in value if isinstance(row, Mapping)]
    if len(rows) != len(value):
        raise MarketInputError(f"universe {name} 含非对象行")
    return rows


def normalize_universe_rows(
    *,
    stock_daily: Any,
    instrument_detail: Any,
    sector_members: Any,
    calendar: Any,
) -> list[dict[str, Any]]:
    """将 MiniQuote/BigQMT pack 的行归一化为唯一 universe 业务形状。"""

    bars = {
        str(row.get("symbol") or row.get("code") or ""): row
        for row in _rows(stock_daily, "stock_daily")
    }
    details = {
        str(row.get("symbol") or row.get("code") or ""): row
        for row in _rows(instrument_detail, "instrument_detail")
    }
    members = {
        str(row.get("symbol") or row.get("code") or "")
        for row in _rows(sector_members, "sector_members")
    }
    if not bars:
        raise MarketInputError("universe stock_daily 为空")
    if not _rows(calendar, "calendar"):
        raise MarketInputError("universe calendar 为空")
    result: list[dict[str, Any]] = []
    for symbol in sorted(bars):
        if not symbol:
            raise MarketInputError("universe symbol 不能为空")
        detail = details.get(symbol, {})
        row = {
            "symbol": symbol,
            "venue": str(detail.get("venue") or symbol.rsplit(".", 1)[-1]).upper(),
            "name": str(detail.get("name") or ""),
            "listed_date": detail.get("listed_date"),
            "delisted_date": detail.get("delisted_date"),
            "adv_20d": float(
                bars[symbol].get("adv_20d", bars[symbol].get("amount_20d", 0.0)) or 0.0
            ),
            "is_st": bool(detail.get("is_st", False)),
            "is_suspended": bool(bars[symbol].get("is_suspended", False)),
            "investable": symbol in members and not bool(detail.get("is_st", False)),
            "excluded_reasons": sorted(
                str(reason) for reason in (detail.get("excluded_reasons") or [])
            ),
        }
        result.append(row)
    return result


def universe_business_hash(rows: Sequence[Mapping[str, Any]]) -> str:
    payload = [
        {field: row.get(field) for field in UNIVERSE_FIELDS}
        for row in sorted(rows, key=lambda item: str(item.get("symbol", "")))
    ]
    raw = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


__all__ = ["UNIVERSE_FIELDS", "normalize_universe_rows", "universe_business_hash"]
