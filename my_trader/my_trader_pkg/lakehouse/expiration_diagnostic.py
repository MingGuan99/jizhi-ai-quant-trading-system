"""Pure offline diagnostics; never a supplier-semantic or production authorization."""

import contextlib
import datetime as dt
import hashlib
import json
from collections import Counter
from typing import Any


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _invalid_constant(value: str) -> None:
    raise ValueError("non-finite JSON constant")


def _date(value: Any) -> dt.date | None:
    if type(value) is not str or len(value) != 8 or not value.isascii() or not value.isdigit():
        return None
    parsed: dt.date | None = None
    with contextlib.suppress(ValueError):
        parsed = dt.date(int(value[:4]), int(value[4:6]), int(value[6:]))
    return parsed


def diagnose(raw: bytes) -> dict[str, Any]:
    if type(raw) is not bytes:
        raise ValueError("original bytes required")
    source = json.loads(
        raw.decode("utf-8-sig"), object_pairs_hook=_unique, parse_constant=_invalid_constant
    )
    if not isinstance(source, dict) or not isinstance(source.get("data"), dict):
        raise ValueError("metadata data mapping required")
    records = []
    counts: Counter[str] = Counter()
    for code, metadata in source["data"].items():
        if not code.strip() or not isinstance(metadata, dict):
            raise ValueError("invalid security metadata")
        present = "ExpireDate" in metadata
        value = metadata.get("ExpireDate")
        opening_raw = metadata.get("OpenDate")
        opening, expiration = _date(opening_raw), _date(value)
        if not present:
            category = "MISSING_EXPIRATION"
        elif type(value) is not str:
            category = "INVALID_TYPE"
        elif value in ("", "0", "00000000", "99999999"):
            category = "UNVERIFIED_SENTINEL"
        elif expiration is None:
            category = "INVALID_DATE"
        elif opening is None or opening < dt.date(1990, 1, 1):
            category = "UNKNOWN_LISTING"
        elif expiration < opening:
            category = "BEFORE_LISTING"
        else:
            category = "VALID_DATE_UNVERIFIED"
        counts[category] += 1
        records.append(
            {
                "code": code,
                "expiration_present": present,
                "raw_expiration": value,
                "opening_present": "OpenDate" in metadata,
                "raw_opening": opening_raw,
                "classification": category,
                "authority_status": "UNKNOWN",
            }
        )
    return {
        "source_sha256": hashlib.sha256(raw).hexdigest(),
        "records": records,
        "record_count": len(records),
        "counts": dict(counts),
        "production_eligibility_changed": False,
        "scope": "syntax/order diagnostics only; no verified supplier semantics or lifecycle authority",
    }
