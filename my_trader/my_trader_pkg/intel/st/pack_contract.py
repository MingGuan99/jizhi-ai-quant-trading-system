"""ST pack 字段合同与 provider 无关业务载荷。

未接线说明（2026-12-03 深度审计 S-8）: 当前**无生产调用方**, 仅被离线合同测试
(``tests/test_st_pack_contract.py`` / ``tests/test_pool_st_v2_p3_02_20261126.py``)
引用; 运行期 ST pack 走 ``pool_market_loader.py``。接线或退役待裁决, 暂按研究域
只读 Tier2 登记核心清单 (``configs/gate_core_manifest.toml``), 本次不改逻辑。
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date
from typing import Any

from my_trader_pkg.intel.market_data.business_hash import business_payload_hash
from my_trader_pkg.intel.market_data.errors import MarketInputError

ST_ROW_FIELDS = (
    "symbol",
    "biz_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume",
    "amount",
    "limit_up",
    "limit_down",
    "touched_limit",
)


_NON_NEGATIVE_FIELDS = frozenset({"volume", "amount"})
_NUMERIC_FIELDS = tuple(
    field for field in ST_ROW_FIELDS if field not in {"symbol", "biz_date", "touched_limit"}
)


def _check_values(row: Mapping[str, Any]) -> None:
    """离线等价证据的字段值合法性：类型、有限性与量额非负；价格口径不在此裁决。"""
    symbol = row["symbol"]
    if not isinstance(symbol, str) or not symbol.strip():
        raise MarketInputError("st_scan stock_daily symbol 非法")
    biz_date = row["biz_date"]
    try:
        if not isinstance(biz_date, str | date):
            raise TypeError("biz_date类型")
        if isinstance(biz_date, str):
            date.fromisoformat(biz_date)
    except (TypeError, ValueError) as exc:
        raise MarketInputError("st_scan stock_daily biz_date 非法") from exc
    for field in _NUMERIC_FIELDS:
        number = row[field]
        if (
            isinstance(number, bool)
            or not isinstance(number, int | float)
            or not math.isfinite(number)
            or (field in _NON_NEGATIVE_FIELDS and number < 0)
        ):
            raise MarketInputError(f"st_scan stock_daily {field} 非法")
    touched = row["touched_limit"]
    if not (isinstance(touched, bool) or (isinstance(touched, int) and touched in (0, 1))):
        raise MarketInputError("st_scan stock_daily touched_limit 非法")


def _rows(pack: Any) -> list[dict[str, Any]]:
    payload = pack.payload if hasattr(pack, "payload") else pack
    datasets = payload.get("datasets", {}) if isinstance(payload, Mapping) else {}
    item = datasets.get("stock_daily") if isinstance(datasets, Mapping) else None
    if not isinstance(item, Mapping):
        raise MarketInputError("st_scan 缺少 stock_daily")
    rows = item.get("inline_rows")
    if not isinstance(rows, list) or not rows:
        raise MarketInputError("st_scan stock_daily 必须提供 inline_rows")
    normalized: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping) or any(field not in row for field in ST_ROW_FIELDS):
            raise MarketInputError("st_scan stock_daily 字段不完整")
        value = {field: row[field] for field in ST_ROW_FIELDS}
        _check_values(value)
        value["symbol"] = str(value["symbol"])
        value["biz_date"] = str(value["biz_date"])
        normalized.append(value)
    identities = [(row["symbol"], row["biz_date"]) for row in normalized]
    if len(set(identities)) != len(identities):
        raise MarketInputError("st_scan stock_daily symbol/biz_date 重复")
    return sorted(normalized, key=lambda row: (row["biz_date"], row["symbol"]))


def st_business_payload(pack: Any, *, business_day: date) -> dict[str, Any]:
    rows = _rows(pack)
    day = business_day.isoformat()
    if any(row["biz_date"] != day for row in rows):
        raise MarketInputError("st_scan stock_daily 业务日不一致")
    payload = {"business_day": day, "rows": rows}
    payload["business_payload_hash"] = business_payload_hash(payload)
    return payload


__all__ = ["ST_ROW_FIELDS", "st_business_payload"]
