"""把 MarketInputPack 的显式日线数据适配为 thermometer 只读帧接口。"""

from __future__ import annotations

import datetime as _dt
import json
from collections import defaultdict
from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from my_trader_pkg.intel.market_data import (
    MarketInputError,
    file_sha256,
    validate_pack_for_batch,
    validate_provider_binding,
)


def _rows(item: Mapping[str, Any], name: str) -> list[dict[str, Any]]:
    ref = item.get("reference")
    if not isinstance(ref, Mapping) or not isinstance(ref.get("path"), str):
        raise MarketInputError(f"{name}.reference 缺失")
    path = Path(ref["path"])
    digest = ref.get("sha256")
    if not path.is_absolute() or not isinstance(digest, str) or file_sha256(path) != digest.lower():
        raise MarketInputError(f"{name}.reference 摘要不符")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list) or not all(isinstance(row, Mapping) for row in payload):
        raise MarketInputError(f"{name} 必须是 JSON 行数组")
    return [dict(row) for row in payload]


def _as_day(value: Any) -> _dt.date:
    text = str(value).strip()
    try:
        # 3.11+ 的 fromisoformat 同时接受 YYYYMMDD 与 YYYY-MM-DD；带时刻只取日期部分。
        return _dt.date.fromisoformat(text if len(text) == 8 else text[:10])
    except ValueError as exc:
        raise MarketInputError(f"thermometer 日线日期无效: {value!r}") from exc


def _row_label(row: Mapping[str, Any]) -> Any:
    return row.get("date") or row.get("trade_date") or row.get("datetime")


def _row_day(row: Mapping[str, Any]) -> _dt.date:
    value = _row_label(row)
    if value is None or not str(value).strip():
        raise MarketInputError("thermometer 日线缺少 date")
    return _as_day(value)


class ThermometerPackAdapter:
    """显式注入的 pack 适配器；不导入 xtquant，也不下载数据。

    ``historical_date`` 必须与 ``run_thermometer`` 收到的是同一天：适配器在构造
    时复用同一 ``validate_pack_for_batch`` 闸，``purpose=backfill`` 包若缺历史日
    会被 contract 拒绝。缺省时只从包自身 ``business_day`` 取（包身份已由
    ``validate_pack`` 校验）；编排/批入口仍应显式传入，便于审计对齐。
    """

    def __init__(self, pack: Any, *, historical_date: _dt.date | None = None) -> None:
        payload = getattr(pack, "payload", pack)
        if not isinstance(payload, Mapping):
            raise MarketInputError("thermometer pack 必须是对象")
        if historical_date is None and payload.get("purpose") == "backfill":
            declared = payload.get("business_day")
            if isinstance(declared, str) and declared:
                historical_date = _dt.date.fromisoformat(declared)
        validate_pack_for_batch(
            payload,
            "thermometer",
            verify_references=True,
            historical_date=historical_date,
        )
        datasets = payload["datasets"]
        # run_batch 已在 resolver 边界复核 provider；适配器也可能由研究/回放
        # 入口直接构造，因此在读帧前复用同一闸，拒绝无健康证据的 BigQMT。
        for name, item in datasets.items():
            if isinstance(item, Mapping):
                try:
                    validate_provider_binding(item)
                except Exception as exc:
                    raise MarketInputError(
                        f"thermometer dataset {name} provider 绑定拒绝: {exc}"
                    ) from exc
        by_symbol: dict[str, list[tuple[_dt.date, dict[str, Any]]]] = defaultdict(list)
        for row in _rows(datasets["stock_daily"], "stock_daily"):
            symbol = str(row.get("symbol") or row.get("code") or "")
            if symbol:
                by_symbol[symbol].append((_row_day(row), row))
        # 每码按日期升序：不依赖包内行序 (UP-09)。
        self._bars = {
            symbol: sorted(values, key=lambda item: item[0]) for symbol, values in by_symbol.items()
        }
        self._symbols = sorted(self._bars)
        # 包内真实交易日 (升序)：count 截取与窗口深度断言的唯一依据。
        self._days = sorted({day for values in self._bars.values() for day, _row in values})

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        del sector
        return list(self._symbols)

    def get_market_data_ex(
        self, fields: list[str], symbols: list[str], **kwargs: Any
    ) -> dict[str, pd.DataFrame]:
        """按 xtdata 语义取 [start_time, end_time] 内最近 ``count`` 个交易日的日线。

        正确性不再依赖包恰好装 22 根、行序恰好升序 (UP-09)：包内交易日不足
        ``count`` 时显式拒绝，不把短窗冒充完整窗口。
        """
        if kwargs.get("period", "1d") != "1d" or kwargs.get("fill_data", False) is not False:
            raise MarketInputError("thermometer adapter 仅提供 period=1d、fill_data=False 的日线")
        start_raw, end_raw = kwargs.get("start_time") or "", kwargs.get("end_time") or ""
        start = _as_day(start_raw) if start_raw else _dt.date.min
        end = _as_day(end_raw) if end_raw else _dt.date.max
        count = int(kwargs.get("count", -1))
        days = [day for day in self._days if start <= day <= end]
        if count > 0:
            if len(days) < count:
                raise MarketInputError(
                    f"thermometer pack 窗口交易日 {len(days)} 不足请求 count={count}"
                )
            days = days[-count:]
        window = set(days)
        out: dict[str, pd.DataFrame] = {}
        for symbol in dict.fromkeys(symbols):
            frame_rows = [
                {**{field: row[field] for field in fields if field in row}, "date": _row_label(row)}
                for day, row in self._bars.get(symbol, ())
                if day in window
            ]
            if frame_rows:
                out[symbol] = pd.DataFrame(frame_rows).set_index("date")
        return out


def build_thermometer_pack_adapter(
    pack: Any, *, historical_date: _dt.date | None = None
) -> ThermometerPackAdapter:
    return ThermometerPackAdapter(pack, historical_date=historical_date)


__all__ = ["ThermometerPackAdapter", "build_thermometer_pack_adapter"]
