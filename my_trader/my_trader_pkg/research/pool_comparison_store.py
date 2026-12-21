"""历史股票池比较的私有持久队列及状态更新。"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.clock import clock
from my_trader_pkg.research.pool_comparison_inputs import Arm

_SCHEMA = """
CREATE TABLE IF NOT EXISTS preflights (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL, request_sha TEXT NOT NULL,
    input_sha TEXT NOT NULL, coverage TEXT NOT NULL, expires_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS comparisons (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL, idempotency_key TEXT NOT NULL,
    request TEXT NOT NULL, request_sha TEXT NOT NULL, input_sha TEXT NOT NULL,
    coverage TEXT NOT NULL, created_at INTEGER NOT NULL,
    initial_attempt TEXT NOT NULL, current_attempt TEXT NOT NULL,
    UNIQUE (owner, idempotency_key)
);
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY, comparison_id TEXT NOT NULL REFERENCES comparisons(id),
    ordinal INTEGER NOT NULL, parent_id TEXT REFERENCES attempts(id),
    state TEXT NOT NULL CHECK (state IN ('PENDING','RUNNING','DONE','FAILED','CANCELLED')),
    version INTEGER NOT NULL DEFAULT 0, lease_until INTEGER,
    cancel_requested INTEGER NOT NULL DEFAULT 0, reason TEXT,
    result_quality TEXT NOT NULL DEFAULT 'blocked',
    created_at INTEGER NOT NULL, finished_at INTEGER,
    UNIQUE (comparison_id, ordinal)
);
CREATE INDEX IF NOT EXISTS pool_comparison_attempt_queue ON attempts(state, created_at);
CREATE TABLE IF NOT EXISTS arms (
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    arm TEXT NOT NULL CHECK (arm IN ('baseline','variant')),
    receipt TEXT, reason TEXT, reused_from TEXT,
    PRIMARY KEY (attempt_id, arm)
);
CREATE TABLE IF NOT EXISTS nt_reports (
    attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
    sha256 TEXT NOT NULL, strict_comparable INTEGER NOT NULL CHECK (strict_comparable IN (0,1))
);
CREATE TABLE IF NOT EXISTS retries (
    comparison_id TEXT NOT NULL REFERENCES comparisons(id), operator TEXT NOT NULL,
    idempotency_key TEXT NOT NULL, source_attempt TEXT NOT NULL REFERENCES attempts(id),
    created_attempt TEXT NOT NULL REFERENCES attempts(id),
    PRIMARY KEY (comparison_id, operator, idempotency_key)
);
"""


class NotFound(LookupError):
    """资源不存在或调用主体不可见。"""


class Conflict(ValueError):
    """状态、幂等键或原件不允许本次变更。"""


@dataclass(frozen=True)
class Subject:
    username: str
    admin: bool = False


@dataclass(frozen=True)
class Lease:
    comparison_id: str
    attempt_id: str
    version: int
    request: str
    input_sha: str
    parent_id: str | None
    implementation_sha: str


class ComparisonStore:
    def __init__(self, path: Path, *, lease_seconds: int = 60) -> None:
        self.path = path
        self.lease_seconds = lease_seconds

    @contextmanager
    def _connection(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        if not self.path.is_file():
            if not write:
                raise NotFound("历史比较不存在")
            self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=15)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            if write:
                if conn.execute("PRAGMA user_version").fetchone()[0] == 0:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.executescript(
                        "BEGIN IMMEDIATE;\n" + _SCHEMA + "\nPRAGMA user_version=1;\nCOMMIT;"
                    )
                conn.execute("BEGIN IMMEDIATE")
            elif conn.execute("PRAGMA user_version").fetchone()[0] == 0:
                raise NotFound("历史比较不存在")
            with conn:
                yield conn

    @staticmethod
    def _visible(conn: sqlite3.Connection, subject: Subject, comparison_id: str) -> sqlite3.Row:
        result = conn.execute(
            "SELECT * FROM comparisons WHERE id=? AND (owner=? OR ?=1)",
            (comparison_id, subject.username, int(subject.admin)),
        ).fetchone()
        if result is None:
            raise NotFound("历史比较不存在")
        return result

    @staticmethod
    def _attempt(conn: sqlite3.Connection, comparison_id: str, attempt_id: str) -> dict[str, Any]:
        result = conn.execute(
            "SELECT attempts.*, nt_reports.sha256 AS nt_sha, nt_reports.strict_comparable "
            "FROM attempts LEFT JOIN nt_reports ON nt_reports.attempt_id=attempts.id "
            "WHERE attempts.comparison_id=? AND attempts.id=?",
            (comparison_id, attempt_id),
        ).fetchone()
        if result is None:
            raise NotFound("历史比较尝试不存在")
        return dict(result)

    def add_preflight(
        self, owner: str, request_sha: str, input_sha: str, coverage: str, ttl: int
    ) -> str:
        identity = uuid4().hex
        now = int(clock.wall_sec())
        with self._connection(write=True) as conn:
            conn.execute("DELETE FROM preflights WHERE expires_at<=?", (now,))
            conn.execute(
                "INSERT INTO preflights VALUES (?,?,?,?,?,?)",
                (identity, owner, request_sha, input_sha, coverage, now + ttl),
            )
        return identity

    def create(
        self,
        owner: str,
        key: str,
        request: str,
        request_sha: str,
        preview_id: str,
        input_sha: str,
        verify: Callable[[str], None],
    ) -> dict[str, Any]:
        with self._connection(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM comparisons WHERE owner=? AND idempotency_key=?", (owner, key)
            ).fetchone()
            if existing is not None:
                if existing["request_sha"] != request_sha or existing["input_sha"] != input_sha:
                    raise Conflict("同一幂等键已用于不同请求")
                return self._attempt(conn, existing["id"], existing["initial_attempt"])

            now = int(clock.wall_sec())
            preview = conn.execute(
                "SELECT * FROM preflights WHERE id=? AND owner=? AND expires_at>?",
                (preview_id, owner, now),
            ).fetchone()
            if (
                preview is None
                or preview["request_sha"] != request_sha
                or preview["input_sha"] != input_sha
            ):
                raise Conflict("预检已失效或与请求不符，请重新预检")
            verify(json.loads(preview["coverage"])["implementation_sha256"])
            identity, attempt = uuid4().hex, uuid4().hex
            conn.execute(
                "INSERT INTO comparisons VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    identity,
                    owner,
                    key,
                    request,
                    request_sha,
                    input_sha,
                    preview["coverage"],
                    now,
                    attempt,
                    attempt,
                ),
            )
            conn.execute(
                "INSERT INTO attempts (id, comparison_id, ordinal, state, created_at) "
                "VALUES (?,?,1,'PENDING',?)",
                (attempt, identity, now),
            )
            return self._attempt(conn, identity, attempt)

    def list_comparisons(
        self, subject: Subject, limit: int, offset: int
    ) -> list[tuple[dict[str, Any], dict[str, Any]]]:
        # 只有确认路径缺席才是首次访问；目录、断链和权限错误不能冒充空列表。
        missing = False
        try:
            self.path.lstat()
        except FileNotFoundError:
            missing = True
        if missing:
            return []
        with self._connection() as conn:
            rows = conn.execute(
                "SELECT * FROM comparisons WHERE owner=? OR ?=1 "
                "ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?",
                (subject.username, int(subject.admin), limit, offset),
            ).fetchall()
            return [
                (dict(row), self._attempt(conn, row["id"], row["current_attempt"])) for row in rows
            ]

    def detail(
        self,
        subject: Subject,
        comparison_id: str,
        attempt_id: str | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
        with self._connection() as conn:
            cmp = self._visible(conn, subject, comparison_id)
            attempt = self._attempt(conn, comparison_id, attempt_id or cmp["current_attempt"])
            arms = conn.execute("SELECT * FROM arms WHERE attempt_id=?", (attempt["id"],))
            return dict(cmp), attempt, [dict(row) for row in arms]

    def attempts(self, subject: Subject, comparison_id: str) -> list[dict[str, Any]]:
        with self._connection() as conn:
            self._visible(conn, subject, comparison_id)
            rows = conn.execute(
                "SELECT attempts.*, nt_reports.strict_comparable FROM attempts "
                "LEFT JOIN nt_reports ON nt_reports.attempt_id=attempts.id "
                "WHERE attempts.comparison_id=? ORDER BY attempts.ordinal",
                (comparison_id,),
            )
            return [dict(row) for row in rows]

    def cancel(self, subject: Subject, comparison_id: str) -> dict[str, Any]:
        with self._connection(write=True) as conn:
            cmp = self._visible(conn, subject, comparison_id)
            attempt = self._attempt(conn, comparison_id, cmp["current_attempt"])
            state = attempt["state"]
            if state == "CANCELLED":
                return attempt
            if state not in ("PENDING", "RUNNING"):
                raise Conflict("已经结束的比较不能取消")
            if state == "PENDING":
                conn.execute(
                    "UPDATE attempts SET state='CANCELLED', version=version+1, cancel_requested=1, "
                    "reason='cancelled_before_start', finished_at=? WHERE id=? AND state=? AND version=?",
                    (int(clock.wall_sec()), attempt["id"], state, attempt["version"]),
                )
            else:
                conn.execute(
                    "UPDATE attempts SET cancel_requested=1 WHERE id=? AND state=? AND version=?",
                    (attempt["id"], state, attempt["version"]),
                )
            return self._attempt(conn, comparison_id, attempt["id"])

    def retry(
        self, subject: Subject, comparison_id: str, key: str, previous: str
    ) -> dict[str, Any]:
        with self._connection(write=True) as conn:
            cmp = self._visible(conn, subject, comparison_id)
            existing = conn.execute(
                "SELECT * FROM retries WHERE comparison_id=? AND operator=? AND idempotency_key=?",
                (comparison_id, subject.username, key),
            ).fetchone()
            if existing is not None:
                if existing["source_attempt"] != previous:
                    raise Conflict("同一幂等键已用于另一轮重试")
                return self._attempt(conn, comparison_id, existing["created_attempt"])
            prior = self._attempt(conn, comparison_id, previous)
            if cmp["current_attempt"] != previous or prior["state"] not in ("FAILED", "CANCELLED"):
                raise Conflict("当前尝试未失败或已变更")
            if prior["reason"] == "sealed_input_unavailable":
                raise Conflict("补齐历史资料后请重新预检并创建比较")
            attempt = uuid4().hex
            conn.execute(
                "INSERT INTO attempts (id, comparison_id, ordinal, parent_id, state, created_at) "
                "VALUES (?,?,?,?,'PENDING',?)",
                (attempt, comparison_id, prior["ordinal"] + 1, previous, int(clock.wall_sec())),
            )
            conn.execute(
                "UPDATE comparisons SET current_attempt=? WHERE id=? AND current_attempt=?",
                (attempt, comparison_id, previous),
            )
            conn.execute(
                "INSERT INTO retries VALUES (?,?,?,?,?)",
                (comparison_id, subject.username, key, previous, attempt),
            )
            return self._attempt(conn, comparison_id, attempt)

    def claim(self) -> Lease | None:
        if not self.path.is_file():
            return None
        with self._connection(write=True) as conn:
            now = int(clock.wall_sec())
            conn.execute(
                "UPDATE attempts SET state=CASE WHEN cancel_requested=1 THEN 'CANCELLED' ELSE 'FAILED' END, "
                "version=version+1, finished_at=?, "
                "reason=CASE WHEN cancel_requested=1 THEN 'worker_stopped' ELSE 'worker_lease_expired' END, "
                "result_quality=CASE WHEN EXISTS (SELECT 1 FROM arms "
                "WHERE arms.attempt_id=attempts.id AND arms.receipt IS NOT NULL) "
                "THEN 'partial' ELSE 'blocked' END, "
                "lease_until=NULL WHERE state='RUNNING' AND lease_until<=?",
                (now, now),
            )
            pending = conn.execute(
                "SELECT attempts.*, comparisons.request, comparisons.input_sha, comparisons.coverage "
                "FROM attempts JOIN comparisons ON comparisons.current_attempt=attempts.id "
                "WHERE attempts.state='PENDING' ORDER BY attempts.created_at, attempts.id LIMIT 1"
            ).fetchone()
            if pending is None:
                return None
            version = pending["version"] + 1
            conn.execute(
                "UPDATE attempts SET state='RUNNING', version=?, lease_until=? "
                "WHERE id=? AND state='PENDING' AND version=?",
                (version, now + self.lease_seconds, pending["id"], pending["version"]),
            )
            return Lease(
                pending["comparison_id"],
                pending["id"],
                version,
                pending["request"],
                pending["input_sha"],
                pending["parent_id"],
                json.loads(pending["coverage"])["implementation_sha256"],
            )

    def renew(self, lease: Lease) -> bool:
        now = int(clock.wall_sec())
        with self._connection(write=True) as conn:
            updated = conn.execute(
                "UPDATE attempts SET lease_until=? WHERE id=? AND state='RUNNING' AND version=? AND lease_until>?",
                (now + self.lease_seconds, lease.attempt_id, lease.version, now),
            )
            return updated.rowcount == 1

    def active(self, lease: Lease) -> bool:
        with self._connection() as conn:
            a = self._attempt(conn, lease.comparison_id, lease.attempt_id)
        return bool(
            a["state"] == "RUNNING"
            and a["version"] == lease.version
            and a["lease_until"] > int(clock.wall_sec())
            and not a["cancel_requested"]
        )

    def arm(
        self,
        lease: Lease,
        arm: Arm,
        *,
        receipt: str | None,
        reason: str | None,
        reused_from: str | None = None,
    ) -> bool:
        with self._connection(write=True) as conn:
            inserted = conn.execute(
                "INSERT INTO arms SELECT ?,?,?,?,? WHERE EXISTS (SELECT 1 FROM attempts "
                "WHERE id=? AND state='RUNNING' AND version=? AND lease_until>? AND cancel_requested=0)",
                (
                    lease.attempt_id,
                    arm,
                    receipt,
                    reason,
                    reused_from,
                    lease.attempt_id,
                    lease.version,
                    int(clock.wall_sec()),
                ),
            )
            return inserted.rowcount == 1

    def parent_arm(self, lease: Lease, arm: Arm) -> dict[str, Any] | None:
        with self._connection() as conn:
            row = conn.execute(
                "SELECT * FROM arms WHERE attempt_id=? AND arm=?", (lease.parent_id, arm)
            ).fetchone()
            return dict(row) if row is not None else None

    def finish(
        self,
        lease: Lease,
        state: str,
        quality: str,
        reason: str | None,
        *,
        nt_sha: str | None = None,
        strict: bool = False,
    ) -> bool:
        now = int(clock.wall_sec())
        with self._connection(write=True) as conn:
            updated = conn.execute(
                "UPDATE attempts SET state=CASE WHEN cancel_requested=1 THEN 'CANCELLED' ELSE ? END, "
                "reason=CASE WHEN cancel_requested=1 THEN 'worker_stopped' ELSE ? END, "
                "result_quality=CASE WHEN cancel_requested=0 THEN ? WHEN EXISTS ("
                "SELECT 1 FROM arms WHERE arms.attempt_id=attempts.id AND arms.receipt IS NOT NULL"
                ") THEN 'partial' ELSE 'blocked' END, "
                "lease_until=NULL, version=version+1, finished_at=? "
                "WHERE id=? AND state='RUNNING' AND version=? AND lease_until>?",
                (state, reason, quality, now, lease.attempt_id, lease.version, now),
            )
            if updated.rowcount == 1 and nt_sha is not None:
                conn.execute(
                    "INSERT INTO nt_reports SELECT id,?,? FROM attempts "
                    "WHERE id=? AND state IN ('DONE','FAILED')",
                    (nt_sha, int(strict), lease.attempt_id),
                )
            return updated.rowcount == 1
