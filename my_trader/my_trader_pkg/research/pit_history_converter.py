"""PIT 历史竞价 JSON → ``watch_chain_snapshots`` 一次性转换器。

JSON 是只读输入；运行时 canonical 读写仍统一走 ``IntelStore.snapshot_watch`` /
``read_sealed_watch`` 与 ``snapshot_seals``。转换收据单独记录源文件哈希、业务日、
``as_of``、payload 哈希和逐条状态，重复运行幂等，冲突只入隔离记录并阻断本批。
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.runtime_paths import terminal_state_root
from my_trader_pkg.intel.store import (
    IntelStore,
    read_sealed_watch,
    snapshot_payload_hash,
    verify_watch_payload,
)
from my_trader_pkg.intel.time_axis import normalize_as_of

SCHEMA_VERSION = 1
STATUS_IMPORTED = "IMPORTED"
STATUS_CONFLICT = "CONFLICT"
STATUS_MISSING = "MISSING"
STATUS_QUARANTINED = "QUARANTINED"
STATUS_BLOCKED = "BLOCKED"

_FILENAME = re.compile(r"auction_watch_(?P<day>\d{8})_(?P<hhmm>\d{4})\.json\Z", re.I)


class PitHistoryConversionError(RuntimeError):
    """PIT 历史转换无法证明输入身份或写入安全。"""


@dataclass(frozen=True)
class SourceSnapshot:
    source_path: str
    source_sha256: str
    d: str | None
    as_of: str | None
    payload: dict[str, Any] | None
    payload_sha256: str | None
    status: str
    error: str | None = None
    source_revision: str | None = None


@dataclass(frozen=True)
class ConversionResult:
    run_id: str
    status: str
    output_db: Path
    receipt_path: Path
    counts: Mapping[str, int]
    source_files: tuple[Mapping[str, Any], ...]
    output_sha256: str

    @property
    def blocked(self) -> bool:
        return self.status == STATUS_BLOCKED


def _canonical_json(value: Any) -> str:
    try:
        return json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError) as exc:
        raise PitHistoryConversionError(f"JSON payload 不可规范化：{exc}") from exc


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _plain(path: Path, *, label: str) -> Path:
    resolved = path.resolve(strict=False)
    for item in (path, *path.parents):
        if item.is_symlink() or (hasattr(item, "is_junction") and item.is_junction()):
            raise PitHistoryConversionError(f"{label} 路径含链接：{item}")
    return resolved


def _under(path: Path, root: Path) -> bool:
    try:
        return path.resolve(strict=False).is_relative_to(root.resolve(strict=False))
    except ValueError as exc:
        # 非同一盘符/不可比较路径（路径不可解析）不得折叠成「不在授权状态根内」的确定空值，
        # 显式拒绝（fail-closed）。
        raise PitHistoryConversionError(f"路径不可解析：{path}: {exc}") from exc


def authorized_state_root(state_root: Path | str | None = None) -> Path:
    raw = Path(state_root) if state_root is not None else terminal_state_root()
    if not raw.is_absolute():
        raise PitHistoryConversionError("状态根必须是绝对路径")
    root = _plain(raw, label="状态根")
    if not root.exists() or not root.is_dir():
        raise PitHistoryConversionError(f"状态根不存在或不是目录：{root}")
    return root


def _read_stable_json(path: Path, state_root: Path) -> tuple[bytes, str]:
    if not _under(path, state_root):
        raise PitHistoryConversionError(f"JSON 不在授权状态根内：{path}")
    path = _plain(path, label="JSON")
    try:
        before = path.stat()
        if not path.is_file():
            raise PitHistoryConversionError(f"JSON 不是普通文件：{path}")
        raw = path.read_bytes()
        after = path.stat()
    except OSError as exc:
        raise PitHistoryConversionError(f"读取 JSON 失败：{path}: {exc}") from exc
    identity = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
    if identity(before) != identity(after):
        raise PitHistoryConversionError(f"JSON 读取期间发生漂移：{path}")
    return raw, _sha256_bytes(raw)


def _date_as_of(path: Path, payload: Mapping[str, Any]) -> tuple[str | None, str | None]:
    match = _FILENAME.fullmatch(path.name)
    raw_day = (
        match.group("day")
        if match
        else payload.get("d") or payload.get("date") or payload.get("biz_date")
    )
    raw_as_of = (
        match.group("hhmm") if match else payload.get("as_of") or payload.get("available_at")
    )
    if isinstance(raw_as_of, str) and re.fullmatch(r"\d{4}", raw_as_of):
        raw_as_of = f"{raw_as_of[:2]}:{raw_as_of[2:]}"
    if isinstance(raw_day, str) and re.fullmatch(r"\d{8}", raw_day):
        raw_day = f"{raw_day[:4]}-{raw_day[4:6]}-{raw_day[6:]}"
    try:
        day = date.fromisoformat(str(raw_day)) if raw_day else None
        as_of = normalize_as_of(str(raw_as_of)) if raw_as_of else None
    except (TypeError, ValueError):
        return None, None
    return (day.isoformat() if day else None), as_of


def _parse_source(path: Path, state_root: Path) -> SourceSnapshot:
    try:
        raw, source_sha = _read_stable_json(path, state_root)
    except PitHistoryConversionError as exc:
        return SourceSnapshot(str(path), "0" * 64, None, None, None, None, STATUS_BLOCKED, str(exc))
    try:
        decoded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return SourceSnapshot(
            str(path), source_sha, None, None, None, None, STATUS_BLOCKED, str(exc)
        )
    if not isinstance(decoded, dict):
        return SourceSnapshot(
            str(path), source_sha, None, None, None, None, STATUS_MISSING, "payload 必须是对象"
        )
    d, as_of = _date_as_of(path, decoded)
    if d is None or as_of is None:
        return SourceSnapshot(
            str(path), source_sha, d, as_of, decoded, None, STATUS_MISSING, "缺少合法 d/as_of"
        )
    payload = dict(decoded)
    payload.setdefault("snapshot_id", f"watch:{d}:{as_of}")
    try:
        digest = snapshot_payload_hash(payload)
        verify_watch_payload(payload, digest)
    except (TypeError, ValueError) as exc:
        return SourceSnapshot(
            str(path), source_sha, d, as_of, payload, None, STATUS_MISSING, str(exc)
        )
    revision = payload.get("source_revision") or payload.get("revision")
    return SourceSnapshot(
        str(path),
        source_sha,
        d,
        as_of,
        payload,
        digest,
        STATUS_IMPORTED,
        None,
        str(revision) if revision is not None else None,
    )


class PitSQLiteWriter:
    """SQLite canonical payload 的唯一写入口（委托 ``IntelStore.snapshot_watch``）。"""

    def __init__(self, output_db: Path):
        self.output_db = output_db
        self.output_db.parent.mkdir(parents=True, exist_ok=True)
        self.store = IntelStore(output_db)
        self._conn = self.store._conn
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS pit_conversion_records (
                run_id TEXT NOT NULL,
                source_path TEXT NOT NULL,
                source_sha256 TEXT NOT NULL,
                d TEXT,
                as_of TEXT,
                payload_sha256 TEXT,
                status TEXT NOT NULL,
                error TEXT,
                created_at TEXT NOT NULL,
                PRIMARY KEY (run_id, source_path)
            );
            CREATE TABLE IF NOT EXISTS pit_conversion_receipts (
                run_id TEXT PRIMARY KEY,
                schema_version INTEGER NOT NULL,
                status TEXT NOT NULL,
                state_root TEXT NOT NULL,
                source_root TEXT NOT NULL,
                output_db TEXT NOT NULL,
                counts_json TEXT NOT NULL,
                source_files_json TEXT NOT NULL,
                payload_manifest_sha256 TEXT NOT NULL,
                started_at TEXT NOT NULL,
                completed_at TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self.store.close()

    def write(self, snapshot: SourceSnapshot, *, run_id: str, now: str) -> str:
        if (
            snapshot.status != STATUS_IMPORTED
            or snapshot.d is None
            or snapshot.as_of is None
            or snapshot.payload is None
            or snapshot.payload_sha256 is None
        ):
            status = (
                snapshot.status
                if snapshot.status in {STATUS_MISSING, STATUS_BLOCKED}
                else STATUS_MISSING
            )
            self._conn.execute(
                "INSERT INTO pit_conversion_records VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    run_id,
                    snapshot.source_path,
                    snapshot.source_sha256,
                    snapshot.d,
                    snapshot.as_of,
                    snapshot.payload_sha256,
                    status,
                    snapshot.error or "missing",
                    now,
                ),
            )
            return status
        existing = self._conn.execute(
            "SELECT payload FROM watch_chain_snapshots WHERE d=? AND as_of=?",
            (snapshot.d, snapshot.as_of),
        ).fetchone()
        if existing is not None:
            current = json.loads(existing[0])
            current_hash = snapshot_payload_hash(current)
            if current_hash != snapshot.payload_sha256:
                self._conn.execute(
                    "INSERT INTO pit_conversion_records VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        run_id,
                        snapshot.source_path,
                        snapshot.source_sha256,
                        snapshot.d,
                        snapshot.as_of,
                        snapshot.payload_sha256,
                        STATUS_QUARANTINED,
                        "同一 d/as_of 已存在异 payload hash",
                        now,
                    ),
                )
                return STATUS_CONFLICT
            self._conn.execute(
                "INSERT INTO pit_conversion_records VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    run_id,
                    snapshot.source_path,
                    snapshot.source_sha256,
                    snapshot.d,
                    snapshot.as_of,
                    snapshot.payload_sha256,
                    STATUS_IMPORTED,
                    None,
                    now,
                ),
            )
            return STATUS_IMPORTED
        try:
            self.store.snapshot_watch(
                date.fromisoformat(snapshot.d), snapshot.as_of, snapshot.payload
            )
        except ValueError as exc:
            self._conn.execute(
                "INSERT INTO pit_conversion_records VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    run_id,
                    snapshot.source_path,
                    snapshot.source_sha256,
                    snapshot.d,
                    snapshot.as_of,
                    snapshot.payload_sha256,
                    STATUS_QUARANTINED,
                    str(exc),
                    now,
                ),
            )
            return STATUS_CONFLICT
        self._conn.execute(
            "INSERT INTO pit_conversion_records VALUES(?,?,?,?,?,?,?,?,?)",
            (
                run_id,
                snapshot.source_path,
                snapshot.source_sha256,
                snapshot.d,
                snapshot.as_of,
                snapshot.payload_sha256,
                STATUS_IMPORTED,
                None,
                now,
            ),
        )
        return STATUS_IMPORTED

    def receipt(
        self,
        *,
        run_id: str,
        status: str,
        state_root: Path,
        source_root: Path,
        snapshots: list[SourceSnapshot],
        counts: Counter[str],
        started_at: str,
    ) -> tuple[Path, str]:
        payload_rows = self._conn.execute(
            "SELECT d,as_of,payload FROM watch_chain_snapshots ORDER BY d,as_of"
        ).fetchall()
        manifest = _canonical_json(
            [(row[0], row[1], snapshot_payload_hash(json.loads(row[2]))) for row in payload_rows]
        )
        payload_digest = _sha256_bytes(manifest.encode("utf-8"))
        completed_at = datetime.now(UTC).isoformat()
        source_files = [
            {
                "path": item.source_path,
                "sha256": item.source_sha256,
                "d": item.d,
                "as_of": item.as_of,
                "payload_sha256": item.payload_sha256,
                "source_revision": item.source_revision,
                "status": item.status,
                "error": item.error,
            }
            for item in snapshots
        ]
        receipt = {
            "run_id": run_id,
            "schema_version": SCHEMA_VERSION,
            "status": status,
            "state_root": str(state_root),
            "source_root": str(source_root),
            "output_db": str(self.output_db),
            "counts": dict(counts),
            "source_files": source_files,
            "payload_manifest_sha256": payload_digest,
            "output_sha256": payload_digest,
            "started_at": started_at,
            "completed_at": completed_at,
        }
        self._conn.execute(
            "INSERT INTO pit_conversion_receipts VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                run_id,
                SCHEMA_VERSION,
                status,
                str(state_root),
                str(source_root),
                str(self.output_db),
                _canonical_json(dict(counts)),
                _canonical_json(source_files),
                payload_digest,
                started_at,
                completed_at,
            ),
        )
        self._conn.commit()
        receipt_path = self.output_db.with_name(
            f"{self.output_db.stem}.conversion-receipt-{run_id}.json"
        )
        _atomic_write_json(receipt_path, receipt)
        return receipt_path, payload_digest


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    encoded = (_canonical_json(payload) + "\n").encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_name)


def convert_pit_history(
    source_root: Path | str, output_db: Path | str, *, state_root: Path | str | None = None
) -> ConversionResult:
    root = authorized_state_root(state_root)
    source = _plain(Path(source_root), label="JSON 源根")
    output = _plain(Path(output_db), label="SQLite 输出")
    if not source.is_dir() or not _under(source, root):
        raise PitHistoryConversionError("JSON 源根必须是授权状态根内的目录")
    if not _under(output, root):
        raise PitHistoryConversionError("SQLite 输出必须位于授权状态根内")
    if output.suffix.lower() not in {".sqlite", ".sqlite3", ".db"}:
        raise PitHistoryConversionError("SQLite 输出扩展名必须是 .sqlite/.sqlite3/.db")
    all_json = tuple(p for p in source.rglob("*.json") if p.is_file())
    watch_json = tuple(p for p in all_json if _FILENAME.fullmatch(p.name))
    # 生产目录只摄取竞价历史文件；测试/离线小批若无标准文件名则保留全量 JSON
    # 以便缺失状态仍能进入收据，而转换收据自身不会在标准重跑中被误摄取。
    paths = tuple(sorted(watch_json or all_json, key=lambda p: str(p).casefold()))
    snapshots = [_parse_source(path, root) for path in paths]
    run_id = uuid.uuid4().hex
    started_at = datetime.now(UTC).isoformat()
    counts: Counter[str] = Counter()
    writer = PitSQLiteWriter(output)
    try:
        now = datetime.now(UTC).isoformat()
        for snapshot in snapshots:
            counts[writer.write(snapshot, run_id=run_id, now=now)] += 1
        status = (
            STATUS_BLOCKED
            if counts[STATUS_CONFLICT] or counts[STATUS_MISSING] or counts[STATUS_BLOCKED]
            else STATUS_IMPORTED
        )
        receipt_path, payload_digest = writer.receipt(
            run_id=run_id,
            status=status,
            state_root=root,
            source_root=source,
            snapshots=snapshots,
            counts=counts,
            started_at=started_at,
        )
    finally:
        writer.close()
    return ConversionResult(
        run_id,
        status,
        output,
        receipt_path,
        dict(counts),
        tuple(
            {
                "path": s.source_path,
                "sha256": s.source_sha256,
                "d": s.d,
                "as_of": s.as_of,
                "payload_sha256": s.payload_sha256,
                "source_revision": s.source_revision,
                "status": s.status,
                "error": s.error,
            }
            for s in snapshots
        ),
        payload_digest,
    )


def read_canonical_payload(output_db: Path | str, d: str, as_of: str) -> dict[str, Any] | None:
    """运行时只读已封存 SQLite；不回读历史 JSON。"""
    return read_sealed_watch(Path(output_db), date.fromisoformat(d), normalize_as_of(as_of))


def _cli() -> int:
    parser = argparse.ArgumentParser(
        description="PIT 历史 JSON → watch_chain_snapshots SQLite 一次性转换"
    )
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--output-db", type=Path, required=True)
    parser.add_argument("--state-root", type=Path, default=None)
    args = parser.parse_args()
    result = convert_pit_history(args.source_root, args.output_db, state_root=args.state_root)
    print(
        _canonical_json(
            {
                "run_id": result.run_id,
                "status": result.status,
                "output_db": str(result.output_db),
                "receipt": str(result.receipt_path),
                "counts": dict(result.counts),
                "payload_manifest_sha256": result.output_sha256,
            }
        )
    )
    return 2 if result.blocked else 0


if __name__ == "__main__":
    raise SystemExit(_cli())
