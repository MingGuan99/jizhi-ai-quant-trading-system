"""按比较作业绑定的封存来源读取完整日柱，隔离历史图表与实时报价。"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time
from hashlib import sha256
from pathlib import Path
from typing import Any

from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.common.tz_utils import CN_TZ

_DAILY_CLOSE = time(15)
_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_MAX_SEALED_BYTES = 64 * 1024 * 1024
_PRICE_KEYS = ("open", "high", "low", "close", "volume")


@dataclass(frozen=True, slots=True)
class PublishedDailySource:
    """服务端按同一成功发布固定的身份，业务日可早于所选决策日。"""

    state_dir: Path
    business_day: date
    publication_sha256: str
    pack_sha256: str
    manifest_sha256: str


@dataclass(frozen=True, slots=True)
class FrozenChartSource:
    """隔离合成夹具的已登记字节与摘要。正式行情采用发布授权。"""

    data: bytes
    sha256: str


type StrictChartSource = PublishedDailySource | FrozenChartSource


class _Unavailable(ValueError):
    """历史证据不存在、不符或晚到。"""


def _instant(value: datetime | str) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime) or parsed.utcoffset() is None:
        raise ValueError("时间必须附带时区")
    return parsed.astimezone(CN_TZ)


def _close(day: date) -> datetime:
    return datetime.combine(day, _DAILY_CLOSE, CN_TZ)


def _trade_day(value: str) -> date:
    day = date.fromisoformat(value)
    if value not in (day.isoformat(), day.strftime("%Y%m%d")):
        raise ValueError("日柱日期非法")
    return day


def _read_file(root: Path, reference: Mapping[str, str]) -> bytes:
    path = Path(reference["path"])
    if not path.is_absolute() or not path.is_relative_to(root) or path.resolve() != path:
        raise _Unavailable("source_path_outside_lock")
    with path.open("rb") as handle:
        raw = handle.read(_MAX_SEALED_BYTES + 1)
    if len(raw) > _MAX_SEALED_BYTES:
        raise _Unavailable("source_exceeds_read_limit")
    if sha256(raw).hexdigest() != reference["sha256"]:
        raise _Unavailable("reference_sha256_mismatch")
    return raw


def _published_rows(
    source: PublishedDailySource, decision: datetime, symbol: str
) -> list[tuple[date, datetime, dict[str, Any]]] | None:
    from my_trader_pkg.intel.market_data.caller import iter_authorized_publications
    from my_trader_pkg.intel.market_data.errors import MarketInputError
    from my_trader_pkg.intel.market_data.pack import MarketInputPack
    from my_trader_pkg.research.dataset_manifest import validate_manifest

    root = source.state_dir
    if not root.is_absolute() or root.resolve() != root:
        raise _Unavailable("source_path_outside_lock")
    if not all(
        _SHA256.fullmatch(digest)
        for digest in (source.publication_sha256, source.pack_sha256, source.manifest_sha256)
    ):
        raise _Unavailable("invalid_source_lock")
    if source.business_day > decision.date():
        raise _Unavailable("source_business_day_after_cutoff")
    try:
        publication = next(
            (
                row
                for _, row, digest in iter_authorized_publications(
                    root, business_day=source.business_day, allow_historical=True
                )
                if digest == source.publication_sha256
            ),
            None,
        )
    except (MarketInputError, OSError) as exc:
        raise _Unavailable("publication_unavailable") from exc
    if publication is None:
        raise _Unavailable("publication_unavailable")
    if (publication.get("new_pack_sha256") or publication.get("pack_sha256")) != source.pack_sha256:
        raise _Unavailable("pack_sha256_mismatch")
    released = _instant(publication["timestamp"])
    if released.date() != source.business_day or released < _close(source.business_day):
        raise _Unavailable("invalid_publication_time")
    if released > decision:
        raise _Unavailable("source_after_cutoff")
    stage_ref = publication.get("stage_reference")
    if stage_ref is not None:
        stage = json.loads(_read_file(root, stage_ref))
        if stage["status"] != "SEALED" or any(
            stage[k] != publication[k] for k in ("target_path", "new_pack_sha256", "business_day")
        ):
            raise _Unavailable("publication_stage_mismatch")

    try:
        pack = MarketInputPack.read(
            publication["target_path"], expected_sha256=source.pack_sha256, verify_references=True
        )
    except MarketInputError as exc:
        raise _Unavailable("invalid_published_pack") from exc
    if (
        pack.payload["purpose"] != "production"
        or pack.payload["business_day"] != source.business_day.isoformat()
        or pack.payload["cutoff_id"] != "afterclose"
    ):
        raise _Unavailable("publication_business_day_mismatch")
    item = pack.payload["datasets"].get("stock_daily")
    if item is None:
        raise _Unavailable("stock_daily_missing")
    if item.get("fill_data") is not False or item.get("price_basis") != "none":
        raise _Unavailable("unsupported_daily_source_basis")
    manifest_ref = item["provenance"]["manifest_ref"]
    if manifest_ref["sha256"] != source.manifest_sha256:
        raise _Unavailable("manifest_sha256_mismatch")
    manifest = validate_manifest(
        json.loads(_read_file(root, manifest_ref)), verify_content_hash=True
    )
    if (
        manifest.schema_version != 2
        or manifest.dataset_id != "stock_daily"
        or manifest.quality_state != "valid"
        or manifest.adjustment_policy != "none"
        or len(manifest.partitions) != 1
        or manifest.capture_run_id != publication["producer_run_id"]
        or manifest.partitions[0]["sha256"] != item["reference"]["sha256"]
    ):
        raise _Unavailable("invalid_daily_manifest")
    observed = _instant(manifest.source_observed_at)
    if observed.date() != source.business_day or observed > released:
        raise _Unavailable("invalid_observation_time")
    available = max(released, _instant(manifest.available_at), _instant(manifest.as_of))
    if available > decision:
        raise _Unavailable("source_after_cutoff")
    payload = json.loads(_read_file(root, item["reference"]))
    if not isinstance(payload, list) or len(payload) != manifest.partitions[0]["rows"]:
        raise _Unavailable("invalid_daily_partition")
    rows = []
    for row in payload:
        if row["symbol"] == symbol:
            day = _trade_day(row["date"])
            if day > source.business_day or _close(day) > observed:
                raise _Unavailable("unclosed_day_in_source")
            rows.append((day, available, row))
    return rows or None


def _synthetic_rows(
    source: FrozenChartSource, symbol: str
) -> list[tuple[date, datetime, dict[str, Any]]] | None:
    if len(source.data) > _MAX_SEALED_BYTES:
        raise _Unavailable("source_exceeds_read_limit")
    if sha256(source.data).hexdigest() != source.sha256:
        raise _Unavailable("manifest_sha256_mismatch")
    payload = json.loads(source.data)
    if payload["schema_version"] != 1 or payload["source_kind"] != "synthetic":
        raise _Unavailable("invalid_synthetic_source")
    records = payload["bars"].get(symbol)
    if records is None:
        return None
    return [(_trade_day(r["trade_date"]), _instant(r["available_at"]), r) for r in records]


def _project_bar(day: date, row: Mapping[str, Any]) -> dict[str, float | int]:
    values = [row[key] for key in _PRICE_KEYS]
    if not all(type(value) in (int, float) and math.isfinite(value) for value in values):
        raise _Unavailable("invalid_ohlcv")
    opening, high, low, closing, volume = values
    if not (0 < low <= min(opening, closing) <= max(opening, closing) <= high) or volume < 0:
        raise _Unavailable("invalid_ohlcv")
    return {
        "t": int(_close(day).timestamp() * 1000),
        "o": opening,
        "h": high,
        "l": low,
        "c": closing,
        "v": volume,
    }


def read_strict_chart(
    authorization: StrictChartSource | None,
    *,
    decision_at: datetime,
    instrument_id: str,
    period: str = "1d",
    fq: str = "none",
    before_ts: int | None = None,
    limit: int = 480,
) -> dict[str, Any]:
    """读取授权日线。比较、尝试、臂、业务日和标的的验权由调用者完成。"""
    result: dict[str, Any] = {
        "mode": "strict_pit",
        "bars": [],
        "count": 0,
        "instrument_id": instrument_id,
        "period": period,
        "fq": fq,
        "decision_at": None,
        "manifest_sha256": None,
        "missing_reason": None,
    }
    try:
        decision = _instant(decision_at)
    except (OverflowError, ValueError):
        return {**result, "missing_reason": "invalid_decision_at"}
    result["decision_at"] = decision.isoformat()
    if (
        not _SYMBOL.fullmatch(instrument_id)
        or route_plain_to_xt_symbol(instrument_id) != instrument_id
        or type(limit) is not int
        or not 1 <= limit <= 5000
        or (before_ts is not None and (type(before_ts) is not int or before_ts <= 0))
    ):
        return {**result, "missing_reason": "invalid_chart_query"}
    if period != "1d":
        return {**result, "missing_reason": "unsupported_period"}
    if fq != "none":
        return {**result, "missing_reason": "unsupported_adjustment"}
    if authorization is None:
        return {**result, "missing_reason": "missing_sealed_source"}
    try:
        rows = (
            _published_rows(authorization, decision, instrument_id)
            if isinstance(authorization, PublishedDailySource)
            else _synthetic_rows(authorization, instrument_id)
        )
        result["manifest_sha256"] = (
            authorization.manifest_sha256
            if isinstance(authorization, PublishedDailySource)
            else authorization.sha256
        )
        if rows is None:
            return {**result, "missing_reason": "instrument_not_in_source"}
        seen: set[date] = set()
        bars = []
        for day, available, row in rows:
            if day in seen:
                raise _Unavailable("duplicate_trade_day")
            seen.add(day)
            end = _close(day)
            if available < end:
                raise _Unavailable("unclosed_day_in_source")
            if end <= decision and available <= decision:
                bars.append(_project_bar(day, row))
        if not bars:
            return {**result, "missing_reason": "no_visible_bars"}
        older = [bar for bar in bars if before_ts is None or bar["t"] < before_ts]
        selected = sorted(older, key=lambda bar: bar["t"])[-limit:]
        return {
            **result,
            "bars": selected,
            "count": len(selected),
            "missing_reason": None if selected else "no_older_bars",
        }
    except _Unavailable as exc:
        return {**result, "missing_reason": str(exc)}
    except (AttributeError, KeyError, OSError, TypeError, ValueError, OverflowError):
        return {**result, "missing_reason": "invalid_sealed_source"}
