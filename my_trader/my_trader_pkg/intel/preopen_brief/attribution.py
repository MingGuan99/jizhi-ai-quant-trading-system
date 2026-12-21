"""在冻结时点绑定已有事件归因，供本地研判引用。"""

import hashlib
import json
import logging
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.pool_universe_provider import code_to_instrument
from my_trader_pkg.intel.store import read_only_rows

from .contracts import EvidenceBundle

log = logging.getLogger(__name__)
_SOURCE = "doc_attribution"
_KINDS = frozenset({"dict", "theme", "llm", "manual"})


def _aware(raw: str) -> datetime:
    result = datetime.fromisoformat(raw)
    if result.utcoffset() is None:
        raise ValueError("归因时间缺少明确时区")
    return result.astimezone(CN_TZ)


def _verified_time(
    row: sqlite3.Row, event: dict[str, Any], cutoff: datetime
) -> datetime | None | Unknown:
    try:
        instant = _aware(row["created_at"])
        published = _aware(event["published_at"])
        confidence = float(row["confidence"])
    except (TypeError, ValueError):
        return Unknown("归因时间或置信度不可核验")
    if row["attr_kind"] in _KINDS and 0.8 <= confidence <= 1.0 and published <= instant <= cutoff:
        return instant
    return None


def _proof(
    row: sqlite3.Row, observed: datetime, theme: str, symbol: str | None, evidence_id: str
) -> dict[str, Any]:
    facts = [
        {
            "fact_id": f"{evidence_id}.{key}",
            "label": label,
            "value": value,
            "unit": "文本",
            "basis": "冻结时点前的已有事件归因",
        }
        for key, label, value in (("theme", "关联题材", theme), ("security", "关联证券", symbol))
        if value
    ]
    return {
        "evidence_id": evidence_id,
        "source_id": _SOURCE,
        "record_id": str(row["doc_id"]),
        "business_date": observed.date().isoformat(),
        "observed_at": observed.isoformat(),
        "available_at": observed.isoformat(),
        "url": None,
        "facts": facts,
    }


def bind_event_attribution(db_path: Path, bundle: EvidenceBundle) -> None:
    """读取已入围事件的高置信关联，归因证据保留在本地。"""
    events = {item["event_id"]: item for item in bundle.events["items"]}
    if not events:
        return
    try:
        rows = read_only_rows(
            db_path,
            "SELECT doc_id,attr_kind,theme_id,code,confidence,created_at FROM doc_attribution "
            "WHERE doc_id IN(SELECT value FROM json_each(?)) "
            "ORDER BY doc_id,theme_id,code,attr_kind",
            (json.dumps(list(events), ensure_ascii=False, allow_nan=False),),
        )
    except (sqlite3.Error, OSError) as exc:
        log.warning("盘前简报归因来源不可读: %s", type(exc).__name__)
        rows = []

    covered_securities = {
        item["security_id"]
        for item in bundle.inputs.get("securities", ())
        if item.get("return_ratio") is not None
    }
    themes: dict[str, list[str]] = bundle.inputs["theme_catalysts"]
    securities: dict[str, list[str]] = {}
    observations: list[datetime] = []
    for row in rows:
        event = events[row["doc_id"]]
        instant = _verified_time(row, event, bundle.cutoff_at)
        if instant is None or is_unknown(instant):
            continue
        theme = str(row["theme_id"] or "").strip()
        symbol = code_to_instrument(row["code"]) if row["code"] else None
        if not theme and symbol not in covered_securities:
            continue
        identity = json.dumps(
            [row["doc_id"], row["attr_kind"], row["code"], theme, symbol, instant.isoformat()],
            ensure_ascii=False,
            allow_nan=False,
        )
        evidence_id = f"attr-{hashlib.sha256(identity.encode()).hexdigest()}"
        bundle.evidence.append(_proof(row, instant, theme, symbol, evidence_id))
        references = [*event["evidence_ids"], evidence_id]
        if theme:
            themes.setdefault(theme, []).extend(references)
        if symbol is not None and symbol in covered_securities:
            securities.setdefault(symbol, []).extend(references)
        observations.append(instant)

    for theme_id, references in themes.items():
        themes[theme_id] = list(dict.fromkeys(references))
    bundle.inputs["event_securities"].extend(
        {"security_id": security, "evidence_ids": list(dict.fromkeys(references))}
        for security, references in sorted(securities.items())
    )
    bundle.sources.append(
        {
            "source_id": _SOURCE,
            "label": "事件归因",
            "status": "partial" if observations else "missing",
            "business_date": bundle.trading_date.isoformat(),
            "coverage_start": None,
            "coverage_end": None,
            "observed_at": max(observations).isoformat() if observations else None,
            "reason_code": "incomplete_coverage" if observations else "missing_source",
        }
    )
