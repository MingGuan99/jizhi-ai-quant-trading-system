"""ms 人工审批护栏 (A4-04/A4-06): 当日候选域校验 + 覆盖台账装配."""

from __future__ import annotations

import datetime as _dt
import json
from typing import Any

# 覆盖签名时必须留痕的旧签/新签字段。
SIGNATURE_KEYS = (
    "actor",
    "approved_at",
    "review_date",
    "position_cap",
    "score_hash",
    "hypothesis_hash",
    "dual_sign",
)


def scan_candidate_codes(cfg: Any, biz_date: _dt.date) -> set[str]:
    """当日 ms.scan 候选域 (A4-06); 产物缺失/不可读返回空集, 调用方 fail-closed."""
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path

    path = ms_pool_file_path(cfg, "ms.scan", biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    if not isinstance(payload, dict):
        return set()
    if payload.get("date") not in (biz_date.isoformat(), biz_date.strftime("%Y%m%d")):
        return set()
    entries = payload.get("entries")
    if not isinstance(entries, list):
        return set()
    return {
        str(entry["code"]).strip().split(".")[0]
        for entry in entries
        if isinstance(entry, dict) and entry.get("code")
    }


def active_entry(entries: list[dict[str, Any]], code: str) -> dict[str, Any] | None:
    """同层活跃条目 (A4-04 覆盖判定)."""
    return next((e for e in entries if e["code"] == code), None)


def scan_candidate_rejection(cfg: Any, biz_date: _dt.date, code: str) -> str | None:
    """A4-06: 返回拒绝原因; 候选域内返回 None."""
    candidates = scan_candidate_codes(cfg, biz_date)
    if not candidates:
        return "scan_candidates_unavailable"
    if str(code).strip().split(".")[0] not in candidates:
        return "code_not_in_scan_candidates"
    return None


def admission_rows_for_approve(
    *,
    existing: dict[str, Any] | None,
    force: bool,
    biz_date: _dt.date,
    layer: str,
    code: str,
    signed_payload: dict[str, Any],
) -> list[tuple[str, str, str, str, str, str]] | None:
    """成员写与准入台账同事务的行 (A4-04 --force 覆盖时必须留旧签/新签)."""
    if existing is None:
        return [
            (
                biz_date.isoformat(),
                f"ms_{layer}",
                code,
                "admitted",
                "human_and_review",
                json.dumps(signed_payload, ensure_ascii=False, allow_nan=False),
            )
        ]
    if not force:
        return None
    override_payload = {
        "override": True,
        "operator": signed_payload["actor"],
        "previous": {key: (existing.get("payload") or {}).get(key) for key in SIGNATURE_KEYS},
        "signed": {key: signed_payload.get(key) for key in SIGNATURE_KEYS},
    }
    return [
        (
            biz_date.isoformat(),
            f"ms_{layer}",
            code,
            "admitted",
            "human_and_review_override",
            json.dumps(override_payload, ensure_ascii=False, allow_nan=False),
        )
    ]


__all__ = ["SIGNATURE_KEYS", "admission_rows_for_approve", "scan_candidate_codes"]
