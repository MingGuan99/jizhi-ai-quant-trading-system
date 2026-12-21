"""用已获授权的晚到日线封存可独立读取的市场温度研究版本。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections.abc import Mapping
from contextlib import suppress
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.market_data import MarketInputError
from my_trader_pkg.intel.market_state import temperature

_SHA256 = re.compile(r"[0-9a-f]{64}")
_VERSION_MODE = "research_late"
_SCHEMA = "market_state.temperature_research.v1"


class _ReceiptState(Enum):
    # 只有收据确实缺失时才允许首次归档，其他读取错误继续上抛。
    MISSING = "research_receipt_missing"


def _version_root(state_dir: Path, day: dt.date, pack_sha256: str) -> Path:
    if not _SHA256.fullmatch(pack_sha256):
        raise MarketInputError("研究版本必须使用完整行情包 SHA-256")
    return state_dir / "research" / f"{day:%Y%m%d}-{pack_sha256[:16]}"


def _checksum(body: Mapping[str, Any]) -> str:
    raw = json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _read_snapshot(root: Path, day: dt.date, pack_sha256: str) -> dict[str, Any] | _ReceiptState:
    try:
        raw = (root / "receipt.json").read_bytes()
    except FileNotFoundError:
        return _ReceiptState.MISSING
    receipt = json.loads(raw)
    body = receipt["snapshot"]
    summary = body["layers"]["momentum"]
    source = summary["source"]
    if (
        receipt["sha256"] != _checksum(body)
        or body["schema"] != _SCHEMA
        or body["mode"] != _VERSION_MODE
        or body["date"] != day.isoformat()
        or body["formal_cutoff"]
        != dt.datetime.combine(day, temperature.FORMAL_MOMENTUM_CUTOFF).isoformat()
        or body["research_version"] != pack_sha256
        or source["pack_sha256"] != pack_sha256
        or not _SHA256.fullmatch(source["publication_receipt_sha256"])
    ):
        raise MarketInputError("市场温度研究收据的业务身份或摘要不符")
    _check_publication_time(day, source["published_at"], summary["available_at"])
    return body


def _check_publication_time(day: dt.date, published_at: str, available_at: str) -> dt.datetime:
    cutoff = dt.datetime.combine(day, temperature.FORMAL_MOMENTUM_CUTOFF)
    published = dt.datetime.fromisoformat(published_at)
    available = dt.datetime.fromisoformat(available_at)
    if (
        published.utcoffset() is None
        or available.utcoffset() is None
        or published.astimezone(CN_TZ).date() != day
        or not cutoff < published <= available
    ):
        raise MarketInputError("研究版本需要正式截点之后的同日授权，且不得早于授权产出")
    return published


def read_late_temperature_research(
    state_dir: Path,
    day: dt.date,
    pack_sha256: str,
    *,
    kind: str = "",
    qualified_id: str = "",
) -> dict[str, Any] | None:
    """只读固定研究版本，复核产物后返回版本摘要或逐对象读数。"""
    root = _version_root(state_dir, day, pack_sha256)
    snapshot = _read_snapshot(root, day, pack_sha256)
    if isinstance(snapshot, _ReceiptState):
        return None
    if not kind:
        if temperature.read_momentum_payload(root, snapshot) is None:
            raise MarketInputError("市场温度研究版缺明细原件")
        return snapshot
    detail = temperature.read_momentum_detail(root, snapshot, kind, qualified_id)
    return {
        "mode": _VERSION_MODE,
        "research_version": pack_sha256,
        "formal_cutoff": snapshot["formal_cutoff"],
        **(
            detail
            if detail is not None
            else {
                "available": False,
                "reason": "reading_unavailable",
                "source_date": day.isoformat(),
                "kind": kind,
                "qualified_id": qualified_id,
            }
        ),
    }


def archive_late_temperature(cfg: Any, day: dt.date, pack_sha256: str) -> dict[str, Any]:
    """重做同一版本时复用首次收据。正式层和行为消费无需读取本目录。"""
    state_dir = Path(cfg.market_state_dir)
    root = _version_root(state_dir, day, pack_sha256)
    existing = read_late_temperature_research(state_dir, day, pack_sha256)
    if existing is not None:
        return existing

    formal_cutoff = dt.datetime.combine(day, temperature.FORMAL_MOMENTUM_CUTOFF)
    observation = now_cn()
    market = temperature.load_temperature_market_input(
        day,
        observation,
        required_pack_sha256=pack_sha256,
        published_after=formal_cutoff,
    )
    source = market["source"]
    if source["pack_sha256"] != pack_sha256 or not _SHA256.fullmatch(
        source["publication_receipt_sha256"]
    ):
        raise MarketInputError("研究输入缺指定包和原授权收据的完整身份")
    published = _check_publication_time(day, source["published_at"], observation.isoformat())
    summary = temperature.publish_momentum_readings(
        SimpleNamespace(market_state_dir=root),
        day,
        market,
        published,
        clock=now_cn,
    )
    snapshot = {
        "schema": _SCHEMA,
        "mode": _VERSION_MODE,
        "date": day.isoformat(),
        "formal_cutoff": formal_cutoff.isoformat(),
        "research_version": pack_sha256,
        "layers": {"momentum": summary},
    }
    with suppress(FileExistsError):
        atomic_write_json(
            root / "receipt.json",
            {"snapshot": snapshot, "sha256": _checksum(snapshot)},
            durable=True,
            overwrite=False,
        )
    committed = read_late_temperature_research(state_dir, day, pack_sha256)
    if committed is None:
        raise MarketInputError("市场温度研究收据提交后不可读")
    return committed
