"""跨 provider 业务载荷哈希和 READY 对拍闸。"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from typing import Any

from .models import _canonical

_NON_BUSINESS_KEYS = frozenset(
    {
        "provider_id",
        "provider_instance_id",
        "source_kind",
        "provenance",
        "captured_at",
        "created_at",
        "updated_at",
        "trace_id",
        "snapshot_id",
        "reference",
        "capability_evidence",
        "quality_evidence",
    }
)


def business_payload(value: Any) -> Any:
    """移除运行时/血缘字段，保留可对拍的业务字段并稳定排序。"""

    if isinstance(value, Mapping):
        return {
            str(key): business_payload(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
            if str(key) not in _NON_BUSINESS_KEYS
        }
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        normalized = [business_payload(item) for item in value]
        return sorted(normalized, key=lambda item: _canonical(item))
    return value


def business_payload_hash(value: Any) -> str:
    """返回 provider-independent 的业务载荷 SHA-256。"""

    return hashlib.sha256(_canonical(business_payload(value))).hexdigest()


def compare_business_payloads(left: Any, right: Any) -> dict[str, Any]:
    left_hash = business_payload_hash(left)
    right_hash = business_payload_hash(right)
    return {
        "ready": left_hash == right_hash,
        "left_hash": left_hash,
        "right_hash": right_hash,
        "reason": "BUSINESS_HASH_MATCH" if left_hash == right_hash else "BUSINESS_HASH_MISMATCH",
    }


__all__ = ["business_payload", "business_payload_hash", "compare_business_payloads"]
