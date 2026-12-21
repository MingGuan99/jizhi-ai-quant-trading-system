"""离线诊断旁表：不访问行情库，不修改原报告，不作生产准入。"""

import datetime as dt
import hashlib
import json
from typing import Any


def _day(value: Any, compact: bool = False) -> dt.date:
    if not isinstance(value, str):
        raise ValueError("日期类型不明")
    if compact:
        if len(value) != 8 or not value.isascii() or not value.isdigit():
            raise ValueError("日期格式非法")
        value = value[:4] + "-" + value[4:6] + "-" + value[6:]
    result = dt.date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("日期格式不唯一")
    return result


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def classify(raw: bytes) -> dict[str, Any]:
    if not isinstance(raw, bytes):
        raise ValueError("须提供原报告字节以保全摘要")
    source = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)
    required = {"unexplained_calendar_gaps", "stocks_detail", "snapshot_id", "status", "cutoff"}
    if not isinstance(source, dict) or not required.issubset(source):
        raise ValueError("incomplete source schema")
    if type(source["snapshot_id"]) is not int or source["snapshot_id"] < 0:
        raise ValueError("invalid snapshot identity")
    if source["status"] not in ("NOT_PROVEN", "CALENDAR_DATES_PRESENT_SCOPE_ONLY"):
        raise ValueError("unknown source status")
    cutoff = _day(source["cutoff"])
    total = source["unexplained_calendar_gaps"]
    if type(total) is not int or total < 0:
        raise ValueError("原总数非法")
    details = source["stocks_detail"]
    if not isinstance(details, list):
        raise ValueError("原明细缺失")
    counts = dict.fromkeys(
        ("leading", "historical_internal", "tail", "no_rows", "uncertain_metadata"), 0
    )
    classified: list[dict[str, Any]] = []
    unknown = []
    reasons = {}
    codes = set()
    summed = 0
    for row in details:
        if not isinstance(row, dict) or not {
            "code",
            "actual_days",
            "first",
            "last",
            "missing_dates",
            "metadata_anomalies",
        }.issubset(row):
            raise ValueError("incomplete row schema")
        code = row["code"]
        actual = row["actual_days"]
        missing = row["missing_dates"]
        anomalies = row["metadata_anomalies"]
        if not isinstance(code, str) or not code or code in codes:
            raise ValueError("证券标识缺失或重复")
        codes.add(code)
        if type(actual) is not int or actual < 0:
            raise ValueError("实际行数不明")
        if not isinstance(anomalies, list) or any(
            not isinstance(x, str) or not x for x in anomalies
        ):
            raise ValueError("异常字段非法")
        if anomalies:
            reasons[code] = list(anomalies)
        first = last = None
        if actual:
            first = _day(row["first"])
            last = _day(row["last"])
            if first > last:
                raise ValueError("观测日期逆序")
        elif row["first"] is not None or row["last"] is not None:
            raise ValueError("无行与观测端点矛盾")
        if missing is None:
            unknown.append(code)
            classified.append(
                {
                    "code": code,
                    "original_missing_count": None,
                    "classification": "UNKNOWN_UNQUANTIFIED",
                    "metadata_anomalies": list(anomalies),
                }
            )
            continue
        if not isinstance(missing, list):
            raise ValueError("缺日列表非法")
        dates = [_day(day, True) for day in missing]
        if len(set(dates)) != len(dates):
            raise ValueError("缺日重复")
        if any(day > cutoff for day in dates):
            raise ValueError("missing day beyond cutoff")
        if actual and any(day in (first, last) for day in dates):
            raise ValueError("missing day contradicts observed endpoints")
        buckets: dict[str, list[str]] = {key: [] for key in counts}
        for original, day in zip(missing, dates, strict=True):
            if anomalies:
                kind = "uncertain_metadata"
            elif not actual:
                kind = "no_rows"
            elif first is None or last is None:
                raise ValueError("observed endpoints missing")
            elif day < first:
                kind = "leading"
            elif day > last:
                kind = "tail"
            elif day in (first, last):
                raise ValueError("缺日与实际端点矛盾")
            else:
                kind = "historical_internal"
            buckets[kind].append(original)
            counts[kind] += 1
        summed += len(missing)
        classified.append(
            {
                "code": code,
                "original_missing_count": len(missing),
                "buckets": buckets,
                "metadata_anomalies": list(anomalies),
            }
        )
    if summed != total or sum(counts.values()) != total:
        raise ValueError("原总数与明细不一致，不生成误导分类")
    return {
        "source_sha256": hashlib.sha256(raw).hexdigest(),
        "source_snapshot_id": source["snapshot_id"],
        "source_status": source["status"],
        "source_cutoff": source["cutoff"],
        "original_total": total,
        "counts": counts,
        "unknown_count_records": unknown,
        "unknown_reasons": reasons,
        "records": classified,
        "production_eligibility_changed": False,
        "scope": "仅重分原报告已枚举缺日；空缺日期计数未知不等于零；不解释停牌、不修行情、不放宽门禁",
    }
