"""原槽首版及同日分层补发的不可变读写契约。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.market_data import MarketInputError
from my_trader_pkg.intel.market_data.pack import canonical_json_bytes
from my_trader_pkg.intel.market_data_sync import INDEX_DAILY_NAMES
from my_trader_pkg.intel.market_state.board import BOARD_IDS
from my_trader_pkg.intel.market_state.store import commit_marker_stat, first_snapshot_marker
from my_trader_pkg.intel.market_state.temperature import (
    read_momentum_detail,
    read_momentum_payload,
    verified_momentum_summary,
)

RECOVERY_SCHEMA = "market-state-recovery-v2"
RECOVERY_TIME = dt.time(19, 30, tzinfo=CN_TZ)
MARKET_STATE_TASK = "mynautilustrader_intel_market_state"
MARKET_PRODUCERS = (
    "mynautilustrader_intel_market_data_sync",
    "mynautilustrader_intel_market_data_sync_retry",
)
DIMENSIONS = frozenset(
    [
        "stock",
        *(f"index:{code}" for code in INDEX_DAILY_NAMES),
        *(f"board:{code}" for code in BOARD_IDS.values()),
    ]
)


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def instant(value: str) -> dt.datetime:
    moment = dt.datetime.fromisoformat(value)
    if moment.utcoffset() is None:
        raise MarketInputError("市场状态时点必须携带时区")
    return moment


def dimension_rows(summary: dict[str, Any]) -> dict[str, Any]:
    rows = {
        f"index:{row['qualified_id']}": row
        for row in (summary.get("index") or {}).get("readings", [])
    }
    rows.update({f"board:{key}": row for key, row in (summary.get("boards") or {}).items()})
    if "stock" in summary:
        rows["stock"] = summary["stock"]
    return rows


def _eligible(summary: dict[str, Any]) -> frozenset[str]:
    return frozenset(
        key for key, row in dimension_rows(summary).items() if row.get("status") == "ok"
    )


def _recovery_dir(directory: Path, day: str) -> Path:
    return directory / "official_recovery" / dt.date.fromisoformat(day).strftime("%Y%m%d")


@dataclass
class FormalView:
    first: dict[str, Any]
    first_sha256: str
    base_momentum: dict[str, Any]
    version: str
    sequence: int = 0
    latest: dict[str, Any] | None = None
    dimensions: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def missing_dimensions(self) -> frozenset[str]:
        return DIMENSIONS - _eligible(self.base_momentum) - frozenset(self.dimensions)

    def snapshot(self) -> dict[str, Any]:
        snapshot = self.first.copy()
        if snapshot.get("availability_evidence") == "kernel_creation_marker_v1":
            snapshot["availability_precision"] = "conservative_second"
        raw_layers = snapshot.get("layers")
        layers = dict(raw_layers) if isinstance(raw_layers, Mapping) else {}
        if "momentum" in layers or self.base_momentum:
            layers["momentum"] = self.base_momentum.copy()
        if self.dimensions:
            momentum = layers["momentum"]
            rows = dimension_rows(momentum)
            source = momentum.get("source")
            if source:
                rows = {key: {"source": source, **row} for key, row in rows.items()}
            for key, receipt in self.dimensions.items():
                item = receipt["dimensions"][key]
                rows[key] = {
                    **dimension_rows(receipt["momentum"])[key],
                    "dimension_version": item["version"],
                    "available_at": receipt["available_at"],
                    "source": receipt["momentum"]["source"],
                }
            indexes = [
                rows[f"index:{code}"] for code in INDEX_DAILY_NAMES if f"index:{code}" in rows
            ]
            if indexes:
                count = sum(row["status"] == "ok" for row in indexes)
                momentum["index"] = {
                    "status": "ok" if count else "insufficient",
                    "valid_n": count,
                    "expected_n": len(INDEX_DAILY_NAMES),
                    "readings": indexes,
                }
            if "stock" in rows:
                momentum["stock"] = rows["stock"]
            if boards := {
                code: rows[f"board:{code}"]
                for code in BOARD_IDS.values()
                if f"board:{code}" in rows
            }:
                momentum["boards"] = boards
            momentum["status"] = "ok"
            # 合成摘要的明细要按维度路由，首版单一文件引用不能代表合成版。
            momentum.pop("detail", None)
            if first_reason := momentum.pop("reason", None):
                momentum["first_issue"] = {
                    "reason": first_reason,
                    "detail_reason": momentum.pop("detail_reason", None),
                }
        if "layers" in snapshot or layers:
            snapshot["layers"] = layers
        # 旧快照若无实际可得时间，仍按原语义展示。
        if "available_at" in snapshot or self.latest:
            snapshot["market_state_version"] = self.version
        if self.latest:
            snapshot["first_available_at"] = self.first["available_at"]
            snapshot["available_at"] = self.latest["available_at"]
            snapshot["market_state_recovery"] = {
                key: self.latest[key] for key in ("available_at", "authorization", "dimensions")
            }
        return snapshot

    def detail(self, directory: Path, kind: str, qualified_id: str) -> dict[str, Any] | None:
        key = "stock" if kind == "stock" else f"{kind}:{qualified_id}"
        receipt = self.dimensions.get(key)
        if receipt is None:
            return read_momentum_detail(directory, self.first, kind, qualified_id)
        result = read_momentum_detail(directory, _detail_snapshot(receipt), kind, qualified_id)
        if result is not None:
            result["dimension_version"] = receipt["dimensions"][key]["version"]
            result["available_at"] = receipt["available_at"]
        return result


def _detail_snapshot(receipt: dict[str, Any]) -> dict[str, Any]:
    return {"date": receipt["date"], "layers": {"momentum": receipt["momentum"]}}


def _dimension_refs(summary: dict[str, Any], keys: frozenset[str]) -> dict[str, Any]:
    refs = {}
    rows = dimension_rows(summary)
    for key in sorted(keys):
        identity = {
            "dimension": key,
            "input_sha256": summary["source"]["pack_sha256"],
            "publication_receipt_sha256": summary["source"]["publication_receipt_sha256"],
            "detail_sha256": summary["detail"]["sha256"],
            "summary_sha256": _digest(canonical_json_bytes(rows[key])),
        }
        refs[key] = {**identity, "version": _digest(canonical_json_bytes(identity))}
    return refs


def _validate_receipt(directory: Path, view: FormalView, receipt: dict[str, Any]) -> frozenset[str]:
    day = dt.date.fromisoformat(view.first["date"])
    published = instant(receipt["available_at"])
    summary = receipt["momentum"]
    authority = receipt["authorization"]
    source = summary["source"]
    producer = source["producer"]
    observed_source = instant(source["published_at"])
    expected_keys = frozenset(receipt["dimensions"])
    if (
        view.base_momentum.get("status") == "unreadable"
        or receipt["schema"] != RECOVERY_SCHEMA
        or receipt["date"] != day.isoformat()
        or receipt["first_sha256"] != view.first_sha256
        or receipt["previous_version"] != view.version
        or authority != view.first.get("market_state_invocation")
        or authority["task_id"] != MARKET_STATE_TASK
        or producer["task_id"] not in MARKET_PRODUCERS
        or producer["registration_id"] != authority["registration_id"]
        or instant(producer["slot"]).astimezone(CN_TZ).date() != day
        or not producer["invocation_id"]
        or not expected_keys
        or not expected_keys <= (view.missing_dimensions & _eligible(summary))
        or receipt["dimensions"] != _dimension_refs(summary, expected_keys)
        or not instant((view.latest or view.first)["available_at"]) <= published
        or not published
        <= min(
            dt.datetime.combine(day, RECOVERY_TIME),
            instant(authority["execution_deadline"]),
        )
        or observed_source.astimezone(CN_TZ).date() != day
        or observed_source > instant(summary["cutoff"])
        or not instant(producer["started_at"])
        <= observed_source
        <= instant(summary["available_at"])
        <= published
        or read_momentum_payload(directory, _detail_snapshot(receipt)) is None
    ):
        raise MarketInputError("市场状态补发业务身份、时点或维度不符")
    return expected_keys


def marker_available_at(path: Path) -> dt.datetime:
    """最终标记为独占新建空文件；新 inode 的内核创建时间就是可见边界。"""
    stat = commit_marker_stat(path)
    stamp = getattr(stat, "st_birthtime_ns", None) if os.name == "nt" else stat.st_ctime_ns
    if not isinstance(stamp, int) or stamp <= 0:
        raise MarketInputError("文件系统缺少可核验的创建时刻")
    # FS与应用时钟采样有亚毫秒误差；向上取整到秒，公开保守精度。
    return dt.datetime(1970, 1, 1, tzinfo=dt.UTC) + dt.timedelta(
        seconds=(stamp + 999_999_999) // 1_000_000_000
    )


def commit_first_snapshot(path: Path) -> None:
    raw = path.read_bytes()
    day = dt.date.fromisoformat(json.loads(raw)["date"])
    marker = first_snapshot_marker(path.parent, day, raw)
    marker.parent.mkdir(parents=True, exist_ok=True)
    if marker.exists():
        marker_available_at(marker)
        return
    fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)


def _object_path(directory: Path, digest: str) -> Path:
    return directory / "recovery_objects" / f"{digest}.json"


def read_formal_view(
    directory: Path,
    first: dict[str, Any],
    raw: bytes,
    *,
    as_of: dt.datetime | None = None,
    version: str = "",
) -> FormalView | None:
    first_sha256 = _digest(raw)
    base = verified_momentum_summary(directory, first) or {}
    day = dt.date.fromisoformat(first["date"])
    marker = first_snapshot_marker(directory, day, raw)
    if marker.exists():
        first = {
            **first,
            "available_at": max(
                instant(first["available_at"]), marker_available_at(marker)
            ).isoformat(),
        }
    elif as_of is not None or (
        first.get("availability_evidence") == "kernel_creation_marker_v1"
        and base.get("status") != "unreadable"
    ):
        # 历史首版缺独立可见证明，保留普通读取，精确PIT不猜落位时刻。
        return None
    if as_of is not None and instant(first["available_at"]) > as_of:
        return None
    view = FormalView(first, first_sha256, base, first_sha256)
    if version == first_sha256:
        return view
    day = first["date"]
    for seq, path in enumerate(sorted(_recovery_dir(directory, day).glob("*.commit")), 1):
        digest = path.stem.partition("-")[2]
        content = _object_path(directory, digest).read_bytes()
        receipt = json.loads(content)
        if path.name != f"{seq:02d}-{_digest(content)}.commit":
            raise MarketInputError("市场状态补发原件顺序或摘要不符")
        published = max(instant(receipt["available_at"]), marker_available_at(path))
        deadline = min(
            dt.datetime.combine(dt.date.fromisoformat(day), RECOVERY_TIME),
            instant(receipt["authorization"]["execution_deadline"]),
        )
        if published > deadline:
            # 独占建名本身过窗：这是未准入的准备件，不能毒化先前已提交链。
            break
        if as_of is not None and published > as_of:
            break
        receipt["available_at"] = published.isoformat()
        accepted = _validate_receipt(directory, view, receipt)
        view.version, view.sequence, view.latest = digest, seq, receipt
        view.dimensions.update({key: receipt for key in accepted})
        if version == digest:
            return view
    return None if version else view


def append_recovery(
    directory: Path,
    view: FormalView,
    summary: dict[str, Any],
    authority: dict[str, Any],
    available_at: dt.datetime,
    *,
    clock: Callable[[], dt.datetime],
    before_commit: Callable[[], None],
) -> frozenset[str]:
    """实物先封存；唯一可见标记是原槽首版链上的原子收据。调用方持当日写锁。"""
    accepted = view.missing_dimensions & _eligible(summary)
    if not accepted:
        return frozenset()
    received = {
        "schema": RECOVERY_SCHEMA,
        "date": view.first["date"],
        "first_sha256": view.first_sha256,
        "previous_version": view.version,
        "authorization": authority,
        "available_at": available_at.isoformat(),
        "dimensions": _dimension_refs(summary, accepted),
        "momentum": summary,
    }
    _validate_receipt(directory, view, received)
    # 大对象先持久化，但没有最终标记时读方完全忽略它。
    payload = canonical_json_bytes(received)
    digest = _digest(payload)
    object_path = _object_path(directory, digest)
    atomic_write_file(
        object_path, lambda temp: temp.write_bytes(payload), durable=True, overwrite=False
    )
    if _digest(object_path.read_bytes()) != digest:
        raise MarketInputError("市场状态补发准备原件摘要不符")
    path = _recovery_dir(directory, received["date"]) / f"{view.sequence + 1:02d}-{digest}.commit"
    path.parent.mkdir(parents=True, exist_ok=True)
    before_commit()
    if clock() < available_at:
        raise MarketInputError("市场状态补发持久化时间倒退")
    # 禁止临时文件rename/link：最终标记必须有属于本次建名的新inode创建时间。
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    published = max(available_at, marker_available_at(path))
    received["available_at"] = published.isoformat()
    _validate_receipt(directory, view, received)
    return accepted
