"""按表的固定快照逐股逐日核查；日历缺柱与真实停牌证据分开保留。"""

from __future__ import annotations

import datetime as dt
import calendar as calendar_module
from collections import defaultdict
from typing import Any

from my_trader_pkg.lakehouse.sources.iceberg_source import open_reader


def valid_date(value: Any) -> dt.date | None:
    """严格拒绝 SDK 非法日期和上市占位值，由调用方决定业务范围。"""
    value = str(value)
    if len(value) != 8 or not value.isascii() or not value.isdigit():
        return None
    year, month, day = int(value[:4]), int(value[4:6]), int(value[6:])
    if not (1 <= year <= 9999 and 1 <= month <= 12):
        return None
    if not 1 <= day <= calendar_module.monthrange(year, month)[1]:
        return None
    return dt.date(year, month, day)


def audit_table(
    table: Any,
    *,
    symbols: list[str],
    metadata: dict[str, Any],
    calendars: dict[str, Any],
    cutoff: dt.date,
) -> dict[str, Any]:
    """不以区间端点冒充连续性；未知上市、缺日历或坏元信息不得绿洗。"""
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ValueError("日线表无快照，不能验收")
    seen: dict[str, set[dt.date]] = defaultdict(set)
    suspended: dict[str, set[dt.date]] = defaultdict(set)
    count = 0
    with open_reader(
        table,
        columns=["instrument_id", "business_date", "suspendFlag"],
        snapshot_id=snapshot.snapshot_id,
    ) as reader:
        for batch in reader:
            for code, day, flag in zip(
                *(batch.column(n).to_pylist() for n in batch.schema.names), strict=True
            ):
                if day in seen[code]:
                    raise ValueError(f"私有行情库主键重复: {code}/{day}")
                seen[code].add(day)
                count += 1
                if flag == 1:
                    suspended[code].add(day)
    records = []
    total_missing = 0
    anomaly_count = 0
    for code in sorted(set(symbols) | set(seen)):
        md = metadata.get(code) or {}
        opening = valid_date(md.get("OpenDate"))
        expiration_raw = str(md.get("ExpireDate", ""))
        expiration = valid_date(expiration_raw)
        days = calendars.get(code.rsplit(".", 1)[-1], {}).get("dates", [])
        calendar = [valid_date(x) for x in days]
        anomalies = []
        missing = None
        if not opening or opening < dt.date(1990, 1, 1) or opening > cutoff:
            anomalies.append("UNKNOWN_LISTING_DATE")
        elif not calendar or any(x is None for x in calendar):
            anomalies.append("UNKNOWN_TRADING_CALENDAR")
        else:
            last = cutoff
            if expiration_raw not in ("", "0", "00000000", "99999999"):
                if expiration is None or expiration < opening:
                    anomalies.append("INVALID_EXPIRATION_NOT_USED")
                else:
                    last = min(expiration, cutoff)
            known_days = {x for x in calendar if x is not None}
            if opening < min(known_days):
                anomalies.append("CALENDAR_STARTS_AFTER_LISTING")
            expected = {x for x in known_days if opening <= x <= last}
            missing = sorted(x.strftime("%Y%m%d") for x in expected - seen[code])
            total_missing += len(missing)
        anomaly_count += bool(anomalies)
        dates = seen[code]
        records.append(
            {
                "code": code,
                "name": md.get("InstrumentName"),
                "actual_days": len(dates),
                "first": min(dates).isoformat() if dates else None,
                "last": max(dates).isoformat() if dates else None,
                "missing_dates": missing,
                "metadata_anomalies": anomalies,
                "official_suspend_dates": sorted(x.strftime("%Y%m%d") for x in suspended[code]),
            }
        )
    return {
        "snapshot_id": snapshot.snapshot_id,
        "rows": count,
        "stocks": len(records),
        "cutoff": cutoff.isoformat(),
        "unexplained_calendar_gaps": total_missing,
        "metadata_anomaly_codes": anomaly_count,
        "fill_data": False,
        "status": "NOT_PROVEN"
        if total_missing or anomaly_count
        else "CALENDAR_DATES_PRESENT_SCOPE_ONLY",
        "scope": "当前官方清单与已入库代码；历史退市清单和缺柱的历史停牌原因未证明",
        "stocks_detail": records,
    }
