"""将已封存行情包转换为可投域机械筛选器的只读行情接口。"""

from __future__ import annotations

import json
import hashlib
import datetime as dt
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pandas as pd

from my_trader_pkg.intel.market_data import validate_provider_binding
from my_trader_pkg.common.tz_utils import CN_TZ


def _symbol(row: Mapping[str, Any]) -> str:
    return str(row.get("symbol") or row.get("code") or "").strip()


def read_pack_rows(
    payload: Mapping[str, Any], name: str, *, required: bool = True
) -> list[dict[str, Any]]:
    """读取包内 JSON 行数据集（测试包读 ``inline_rows``，生产包按 reference 摘要读原件）。

    universe 与 lt 行情特征都需要同一套「显式日期 + 包身份」的数据集读取；把
    reference 摘要校验收在一处，避免第二份读取实现绕过来源验证。
    """
    datasets = payload.get("datasets")
    item = datasets.get(name) if isinstance(datasets, Mapping) else None
    if not isinstance(item, Mapping):
        if not required:
            return []
        raise ValueError(f"universe pack 缺少 dataset: {name}")
    inline = item.get("inline_rows")
    if payload.get("purpose") == "test" and isinstance(inline, list):
        value = inline
    else:
        reference = item.get("reference")
        if not isinstance(reference, Mapping):
            raise ValueError(f"universe {name} 缺少 reference")
        path, digest = reference.get("path"), reference.get("sha256")
        if not isinstance(path, str) or not Path(path).is_absolute() or not isinstance(digest, str):
            raise ValueError(f"universe {name} reference 无效")
        raw = Path(path).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest.lower():
            raise ValueError(f"universe {name} reference 摘要不符")
        value = json.loads(raw)
    if not isinstance(value, list) or any(not isinstance(row, Mapping) for row in value):
        raise ValueError(f"universe {name} 必须是 JSON 对象行数组")
    return [dict(row) for row in value]


def _day(value: Any) -> pd.Timestamp:
    if value is None or not str(value).strip():
        raise ValueError("universe 日线必须带明确日期")
    parsed = pd.Timestamp(str(value))
    if pd.isna(parsed):
        raise ValueError("universe 日线日期无效")
    return pd.Timestamp(parsed.date())


class UniversePackAdapter:
    """只适配原始代码、日线帧与合约信息；筛选判定仍由原机械入口负责。"""

    def __init__(self, pack: Any) -> None:
        payload = getattr(pack, "payload", pack)
        if not isinstance(payload, Mapping) or not isinstance(payload.get("datasets"), Mapping):
            raise ValueError("universe pack 缺少 datasets 对象")
        self._payload = payload
        datasets = payload["datasets"]
        for name, item in datasets.items():
            try:
                validate_provider_binding(item)
            except Exception as exc:
                raise ValueError(f"universe dataset {name} provider 绑定拒绝: {exc}") from exc
        daily = self._rows("stock_daily")
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in daily:
            symbol = _symbol(row)
            if not symbol:
                raise ValueError("universe 日线缺少 symbol/code")
            day = _day(
                row.get("date") or row.get("trade_date") or row.get("day") or row.get("datetime")
            )
            grouped.setdefault(symbol, []).append({**row, "date": day})
        self._bars: dict[str, pd.DataFrame] = {}
        for symbol, rows in grouped.items():
            frame = pd.DataFrame(rows).set_index("date").sort_index()
            if frame.index.has_duplicates:
                raise ValueError(f"universe 日线同股同日重复: {symbol}")
            self._bars[symbol] = frame
        full_symbols = {symbol.split(".")[0]: symbol for symbol in grouped}

        def declared_symbol(row: Mapping[str, Any]) -> str:
            symbol = _symbol(row)
            return full_symbols.get(symbol, symbol)

        self._codes = sorted(
            {declared_symbol(row) for row in self._rows("sector_members") if _symbol(row)}
        )
        self._details = {
            declared_symbol(row): row
            for row in self._rows("instrument_detail", required=False)
            if _symbol(row)
        }

    def _rows(self, name: str, *, required: bool = True) -> list[dict[str, Any]]:
        return read_pack_rows(self._payload, name, required=required)

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        del sector
        return list(self._codes)

    def get_market_data_ex(
        self, fields: list[str], symbols: list[str], **kwargs: Any
    ) -> dict[str, pd.DataFrame]:
        if kwargs.get("period") != "1d" or kwargs.get("fill_data") is not False:
            raise ValueError("universe adapter 仅提供显式 fill_data=False 的日线")
        start, end = _day(kwargs.get("start_time")), _day(kwargs.get("end_time"))
        result = {}
        for symbol in symbols:
            if symbol not in self._bars:
                continue
            frame = self._bars[symbol]
            selected = frame.loc[(frame.index >= start) & (frame.index <= end)]
            result[symbol] = selected.loc[:, fields].copy() if fields else selected.copy()
        return result

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        row = self._details.get(symbol)
        if row is None:
            return {}
        name = row.get("InstrumentName") or row.get("name") or ""
        opened = row.get("OpenDate") or row.get("listing_date") or row.get("list_date") or ""
        if opened:
            opened = _day(opened).strftime("%Y%m%d")
        return {"InstrumentName": name, "OpenDate": opened}

    def get_trading_dates(
        self, market: str, start_time: str = "", end_time: str = "", count: int = -1
    ) -> list[int]:
        """从同包官方日历投影 SDK 毫秒时间戳，不从价格帧补日历。"""
        days = []
        seen: set[dt.date] = set()
        for row in self._rows("calendar"):
            if row.get("market") != market:
                continue
            if type(row.get("is_open")) is not bool:
                raise ValueError(f"universe {market} 官方日历缺少明确 is_open")
            day = _day(row.get("date")).date()
            if day in seen:
                raise ValueError(f"universe {market} 官方日历重复或开闭状态冲突")
            seen.add(day)
            if row["is_open"]:
                days.append(day)
        start = _day(start_time).date() if start_time else None
        end = _day(end_time).date() if end_time else None
        selected = [
            day
            for day in sorted(days)
            if (start is None or day >= start) and (end is None or day <= end)
        ]
        if count >= 0:
            selected = selected[-count:] if count else []
        return [
            int(dt.datetime.combine(day, dt.time()).replace(tzinfo=CN_TZ).timestamp() * 1000)
            for day in selected
        ]
