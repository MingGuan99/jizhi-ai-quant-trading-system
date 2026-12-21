"""双 provider 真实收据对拍闸。"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from .business_hash import business_payload_hash


def compare_provider_receipts(
    left: Mapping[str, Any],
    right: Mapping[str, Any],
    *,
    required_fields: Iterable[str] = (),
    min_coverage_pct: float = 100.0,
) -> dict[str, Any]:
    """比较同一业务日的两个 provider 收据，返回 READY 或 BLOCKED。

    收据中的 provider/source/质量/路径字段不参与业务哈希；两侧必须共享
    business_day、字段集合、覆盖率地板和业务 payload hash。
    """

    reasons: list[str] = []
    for side, receipt in (("left", left), ("right", right)):
        if not isinstance(receipt, Mapping):
            reasons.append(f"{side}:receipt_invalid")
            continue
        if not isinstance(receipt.get("business_day"), str):
            reasons.append(f"{side}:business_day_missing")
        coverage = receipt.get("coverage")
        if not isinstance(coverage, Mapping):
            reasons.append(f"{side}:coverage_missing")
        else:
            try:
                pct = float(str(coverage.get("pct")))
            except (TypeError, ValueError):
                reasons.append(f"{side}:coverage_invalid")
            else:
                if pct < min_coverage_pct:
                    reasons.append(f"{side}:coverage_below_floor")
        missing = sorted(set(required_fields) - set(receipt.get("fields", ())))
        if missing:
            reasons.append(f"{side}:fields_missing:{','.join(missing)}")
        if "business_payload" not in receipt:
            reasons.append(f"{side}:business_payload_missing")

    left_day = left.get("business_day") if isinstance(left, Mapping) else None
    right_day = right.get("business_day") if isinstance(right, Mapping) else None
    if left_day != right_day:
        reasons.append("business_day_mismatch")

    left_hash = (
        business_payload_hash(left["business_payload"])
        if isinstance(left, Mapping) and "business_payload" in left
        else None
    )
    right_hash = (
        business_payload_hash(right["business_payload"])
        if isinstance(right, Mapping) and "business_payload" in right
        else None
    )
    if left_hash and right_hash and left_hash != right_hash:
        reasons.append("business_hash_mismatch")
    status = "READY" if not reasons else "BLOCKED"
    return {
        "status": status,
        "rc": 0 if status == "READY" else 2,
        "publish_allowed": status == "READY",
        "preserve_previous": status != "READY",
        "business_day": left_day if left_day == right_day else None,
        "left_business_hash": left_hash,
        "right_business_hash": right_hash,
        "reasons": reasons,
    }


__all__ = ["compare_provider_receipts"]
