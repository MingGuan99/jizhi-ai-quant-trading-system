"""中线池版本化发布协议（scores/admissions/JSON 同代 + 持久 active pointer）.

设计边界（必须与实现一起阅读）
----------------------------
- SQLite 与文件系统不是跨资源原子：本模块提供的是进程崩溃可恢复的发布
  协议，不是断电级事务。顺序固定为
  pending intent 提交 → 不可变产物落盘并校验 → CAS 切换 active pointer；
  任一步崩溃，消费者仍按旧 pointer 读旧代（首次发布则读不到未完成代）。
- 评分/准入的权威副本是 mt_publication_batches 行内的规范化 JSON 快照，
  与 mt_publication_active 的 pointer 在同一次 SQLite 事务里绑定；
  JSON 文件是同一代的对外投影，路径含内容哈希，落盘后只读不覆盖。
- 只有一个 writer 能在同一 (pool, biz_date) 上持有 pending intent
  （部分唯一索引兜底）；后到 writer 得到 PublicationBusy。旧 writer
  恢复时若 active generation 已前移，CAS 失败并留 aborted，绝不会把
  旧代重新指回。
- 消费者必须用 read_active / IntelStore 的发布感知读方法，只按 pointer
  取同一 run_id 的 artifact、scores、admissions；文件哈希不符即
  fail-closed，禁止回退到同名旧文件或外来文件。

常量、异常、快照规范化与摘要见 publication_contract（从本模块拆出的纯函数层）；
表结构见 my_trader_pkg.intel.store_schema 的 mt_publication_*；协议说明
与接入清单见 my_trader/docs/mt_publication_consistency_protocol.md。
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text
from my_trader_pkg.intel.mt.publication_contract import (
    POOL_MT,
    STATUS_ABORTED,
    STATUS_PENDING,
    STATUS_PUBLISHED,
    CrashHook,
    PreparedBatch,
    PublicationBusy,
    PublicationCorrupt,
    PublicationError,
    PublicationSuperseded,
    PublicationValidationError,
    PublishedBatch,
    _abs_relpath,
    _artifact_relpath,
    _content_digest,
    _day_str,
    _decode_canonical,
    _now_iso,
    _pool_str,
    _relative_posix,
    _semantic_digest,
    build_run_id,
    canonical_json,
    normalize_admissions,
    normalize_artifact,
    normalize_scores,
    payload_hash,
    sha256_bytes,
    sha256_text,
)

logger = logging.getLogger("intel.mt.publication")


def _prepared_from_row(row: Any) -> PreparedBatch:
    return PreparedBatch(
        run_id=str(row["run_id"]),
        pool=str(row["pool"]),
        biz_date=str(row["biz_date"]),
        generation=int(row["generation"]),
        base_generation=int(row["base_generation"]),
        input_digest=str(row["input_digest"]),
        semantic_digest=str(row["semantic_digest"]),
        content_digest=str(row["content_digest"]),
        artifact_sha256=str(row["artifact_sha256"]),
        artifact_relpath=str(row["artifact_relpath"]),
        legacy_relpath=(str(row["legacy_relpath"]) if row["legacy_relpath"] else None),
        already_published=str(row["status"]) == STATUS_PUBLISHED,
    )


def _fetch_batch(store: Any, run_id: str) -> Any:
    rows = store.query_rows("SELECT * FROM mt_publication_batches WHERE run_id=?", (run_id,))
    return rows[0] if rows else None


def _fetch_active(store: Any, pool: str, biz_date: str) -> Any:
    rows = store.query_rows(
        "SELECT * FROM mt_publication_active WHERE pool=? AND biz_date=?",
        (pool, biz_date),
    )
    return rows[0] if rows else None


def _fetch_pending(store: Any, pool: str, biz_date: str) -> Any:
    rows = store.query_rows(
        "SELECT * FROM mt_publication_batches "
        "WHERE pool=? AND biz_date=? AND status=? ORDER BY generation DESC LIMIT 1",
        (pool, biz_date, STATUS_PENDING),
    )
    return rows[0] if rows else None


def _mark_aborted(conn: Any, run_id: str, reason: str) -> None:
    conn.execute(
        "UPDATE mt_publication_batches SET status=?, abort_reason=? WHERE run_id=? AND status=?",
        (STATUS_ABORTED, reason[:500], run_id, STATUS_PENDING),
    )


def _scores_doc(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"rows": rows}


def _admissions_doc(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"rows": rows}


def _parse_scores_doc(raw: Any, *, label: str) -> list[dict[str, Any]]:
    doc = _decode_canonical(raw, label=label)
    rows = doc.get("rows")
    if not isinstance(rows, list):
        raise PublicationCorrupt(f"{label} 缺少 rows 列表")
    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise PublicationCorrupt(f"{label}.rows[{index}] 不是对象")
        out.append(row)
    return out


def _parse_admissions_doc(raw: Any, *, label: str) -> list[dict[str, Any]]:
    doc = _decode_canonical(raw, label=label)
    rows = doc.get("rows")
    if not isinstance(rows, list):
        raise PublicationCorrupt(f"{label} 缺少 rows 列表")
    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise PublicationCorrupt(f"{label}.rows[{index}] 不是对象")
        out.append(row)
    return out


def _verify_row_digests(row: Any) -> None:
    artifact = _decode_canonical(row["artifact_json"], label="artifact_json")
    scores = _parse_scores_doc(row["scores_json"], label="scores_json")
    admissions = _parse_admissions_doc(row["admissions_json"], label="admissions_json")
    if sha256_text(canonical_json(artifact)) != str(row["artifact_sha256"]):
        raise PublicationCorrupt(f"artifact_sha256 不符: {row['run_id']}")
    if _content_digest(artifact, scores, admissions) != str(row["content_digest"]):
        raise PublicationCorrupt(f"content_digest 不符: {row['run_id']}")
    entries = artifact.get("entries")
    if isinstance(entries, list):
        computed = payload_hash(entries)
        if artifact.get("payload_hash") != computed:
            raise PublicationCorrupt(f"artifact.payload_hash 不符: {row['run_id']}")


def _materialize_artifact(store: Any, row: Any) -> Path:
    path = _abs_relpath(store, str(row["artifact_relpath"]))
    expected = str(row["artifact_sha256"])
    if path.exists():
        actual = sha256_bytes(path.read_bytes())
        if actual != expected:
            raise PublicationCorrupt(f"产物路径已被外来字节占用: {path}")
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, str(row["artifact_json"]), durable=True)
    actual = sha256_bytes(path.read_bytes())
    if actual != expected:
        raise PublicationCorrupt(f"产物 readback 哈希不符: {path}")
    return path


def prepare(
    store: Any,
    *,
    pool: str,
    biz_date: Any,
    artifact: Mapping[str, Any],
    scores: Iterable[Mapping[str, Any]],
    admissions: Iterable[Any],
    input_summary: Mapping[str, Any] | None = None,
    run_id: str | None = None,
    legacy_relpath: str | None = None,
    now: str | None = None,
) -> PreparedBatch:
    """第一步：在一个 SQLite 事务里提交 pending intent 与同代快照。

    此步不写文件、不切 pointer；崩溃后消费者仍读旧代。
    """
    pool_value = _pool_str(pool)
    day = _day_str(biz_date)
    stamp = now or _now_iso()
    artifact_value = normalize_artifact(artifact, biz_date=day)
    if artifact_value.get("payload_hash") is None:
        # 与 finish 的 _verify_row_digests 同口径：缺 payload_hash 的 intent 永远
        # 无法发布，必须在 prepare 拒绝，不能留下同日不同 run_id 永久 Busy 的 pending。
        raise PublicationValidationError("artifact.payload_hash 必填（与 finish 校验口径一致）")
    score_rows = normalize_scores(scores, biz_date=day, now=stamp)
    admission_rows = normalize_admissions(admissions, biz_date=day, now=stamp)
    payload_hash_value = str(
        artifact_value.get("payload_hash") or payload_hash(artifact_value["entries"])
    )
    input_json = canonical_json(dict(input_summary or {}))
    input_digest = sha256_text(input_json)
    semantic_digest = _semantic_digest(
        pool=pool_value,
        biz_date=day,
        input_digest=input_digest,
        payload_hash=payload_hash_value,
        scores=score_rows,
        admissions=admission_rows,
    )
    artifact_json = canonical_json(artifact_value)
    artifact_sha256 = sha256_text(artifact_json)
    content_digest = _content_digest(artifact_value, score_rows, admission_rows)
    if run_id is None:
        run_id = build_run_id(
            pool=pool_value,
            biz_date=day,
            input_digest=input_digest,
            payload_hash=payload_hash_value,
            scores=score_rows,
            admissions=admission_rows,
        )
    elif not isinstance(run_id, str) or not run_id.strip():
        raise PublicationValidationError("run_id 必须是非空字符串")
    legacy_value = _relative_posix(legacy_relpath, label="legacy_relpath")

    with store.mt_publication_transaction() as conn:
        active = _fetch_active(store, pool_value, day)
        existing = _fetch_batch(store, run_id)
        if existing is not None:
            if str(existing["pool"]) != pool_value or str(existing["biz_date"]) != day:
                raise PublicationValidationError("run_id 已绑定其他 pool/biz_date")
            if (
                str(existing["input_digest"]) != input_digest
                or str(existing["semantic_digest"]) != semantic_digest
            ):
                raise PublicationValidationError("run_id 已被不同内容占用")
            status = str(existing["status"])
            if status == STATUS_PUBLISHED:
                if active is not None and str(active["run_id"]) == run_id:
                    return _prepared_from_row(existing)
                raise PublicationSuperseded("该 run 已被更新代取代")
            if status == STATUS_PENDING:
                if legacy_value is not None and not existing["legacy_relpath"]:
                    conn.execute(
                        "UPDATE mt_publication_batches SET legacy_relpath=? WHERE run_id=?",
                        (legacy_value, run_id),
                    )
                return _prepared_from_row(_fetch_batch(store, run_id))
            if status != STATUS_ABORTED:
                raise PublicationCorrupt(f"未知 batch 状态: {status}")
        if active is not None and str(active["semantic_digest"]) == semantic_digest:
            active_batch = _fetch_batch(store, str(active["run_id"]))
            if active_batch is None:
                raise PublicationCorrupt("active pointer 指向不存在的 batch")
            return _prepared_from_row(active_batch)
        pending = _fetch_pending(store, pool_value, day)
        if pending is not None and str(pending["run_id"]) != run_id:
            raise PublicationBusy(f"({pool_value}, {day}) 已有 pending: {pending['run_id']}")
        max_row = conn.execute(
            "SELECT MAX(generation) AS max_generation FROM mt_publication_batches "
            "WHERE pool=? AND biz_date=?",
            (pool_value, day),
        ).fetchone()
        max_generation = int(max_row["max_generation"] or 0) if max_row is not None else 0
        base_generation = int(active["generation"]) if active is not None else 0
        generation = max(base_generation, max_generation) + 1
        artifact_relpath = _artifact_relpath(pool_value, day, generation, artifact_sha256)
        if existing is not None and str(existing["status"]) == STATUS_ABORTED:
            conn.execute(
                "UPDATE mt_publication_batches SET generation=?, base_generation=?, "
                "status=?, input_digest=?, semantic_digest=?, content_digest=?, "
                "input_json=?, artifact_sha256=?, artifact_relpath=?, artifact_json=?, "
                "scores_json=?, admissions_json=?, legacy_relpath=?, created_at=?, "
                "published_at=NULL, abort_reason='' WHERE run_id=?",
                (
                    generation,
                    base_generation,
                    STATUS_PENDING,
                    input_digest,
                    semantic_digest,
                    content_digest,
                    input_json,
                    artifact_sha256,
                    artifact_relpath,
                    artifact_json,
                    canonical_json(_scores_doc(score_rows)),
                    canonical_json(_admissions_doc(admission_rows)),
                    legacy_value,
                    stamp,
                    run_id,
                ),
            )
        else:
            conn.execute(
                "INSERT INTO mt_publication_batches("
                "run_id,pool,biz_date,generation,base_generation,status,input_digest,"
                "semantic_digest,content_digest,input_json,artifact_sha256,artifact_relpath,"
                "artifact_json,scores_json,admissions_json,legacy_relpath,created_at,"
                "published_at,abort_reason) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,'')",
                (
                    run_id,
                    pool_value,
                    day,
                    generation,
                    base_generation,
                    STATUS_PENDING,
                    input_digest,
                    semantic_digest,
                    content_digest,
                    input_json,
                    artifact_sha256,
                    artifact_relpath,
                    artifact_json,
                    canonical_json(_scores_doc(score_rows)),
                    canonical_json(_admissions_doc(admission_rows)),
                    legacy_value,
                    stamp,
                ),
            )
        return _prepared_from_row(_fetch_batch(store, run_id))


def _mirror_legacy(store: Any, row: Any) -> str | None:
    relpath = row["legacy_relpath"]
    if not relpath:
        return None
    path = _abs_relpath(store, str(relpath))
    artifact = _decode_canonical(row["artifact_json"], label="artifact_json")
    try:
        atomic_write_json(path, artifact, durable=True)
    except OSError as exc:
        logger.warning("旧路径镜像失败（不影响 pointer 代）: %s: %s", path, exc)
        return str(exc)
    return None


def finish(
    store: Any,
    prepared: PreparedBatch,
    *,
    crash_hook: CrashHook | None = None,
    mirror_legacy: bool = True,
) -> PublishedBatch:
    """第二步：落盘不可变产物 → CAS 切换 pointer；崩溃可重入。"""
    row = _fetch_batch(store, prepared.run_id)
    if row is None:
        raise PublicationValidationError(f"未知 run_id: {prepared.run_id}")
    if str(row["status"]) == STATUS_PUBLISHED:
        active = _fetch_active(store, str(row["pool"]), str(row["biz_date"]))
        if active is not None and str(active["run_id"]) == prepared.run_id:
            return _load_published(store, prepared.run_id, verify_artifact=True)
        raise PublicationSuperseded("该 run 已被更新代取代")
    if str(row["status"]) != STATUS_PENDING:
        raise PublicationSuperseded(f"run 状态不可发布: {row['status']}")
    _verify_row_digests(row)
    if crash_hook is not None:
        crash_hook("after_intent")
    _materialize_artifact(store, row)
    if crash_hook is not None:
        crash_hook("after_artifact")
    failure: PublicationError | None = None
    with store.mt_publication_transaction() as conn:
        current = _fetch_batch(store, prepared.run_id)
        if current is None or str(current["status"]) != STATUS_PENDING:
            failure = PublicationSuperseded("run 在 finish 期间被并发修改")
        else:
            active = _fetch_active(store, str(current["pool"]), str(current["biz_date"]))
            previous_active = dict(active) if active is not None else None
            active_generation = int(active["generation"]) if active is not None else 0
            if active_generation != int(current["base_generation"]):
                _mark_aborted(conn, prepared.run_id, "base_generation_changed")
                failure = PublicationSuperseded("active generation 已前移，旧 writer 的 CAS 被拒绝")
            else:
                path = _abs_relpath(store, str(current["artifact_relpath"]))
                if not path.exists() or sha256_bytes(path.read_bytes()) != str(
                    current["artifact_sha256"]
                ):
                    _mark_aborted(conn, prepared.run_id, "artifact_changed")
                    failure = PublicationCorrupt("产物在 pointer 切换前被改写")
                else:
                    activated = conn.execute(
                        "INSERT INTO mt_publication_active("
                        "pool,biz_date,run_id,generation,input_digest,semantic_digest,"
                        "content_digest,artifact_sha256,artifact_relpath,activated_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(pool,biz_date) DO UPDATE SET "
                        "run_id=excluded.run_id,generation=excluded.generation,"
                        "input_digest=excluded.input_digest,"
                        "semantic_digest=excluded.semantic_digest,"
                        "content_digest=excluded.content_digest,"
                        "artifact_sha256=excluded.artifact_sha256,"
                        "artifact_relpath=excluded.artifact_relpath,"
                        "activated_at=excluded.activated_at "
                        "WHERE excluded.generation > mt_publication_active.generation",
                        (
                            str(current["pool"]),
                            str(current["biz_date"]),
                            prepared.run_id,
                            int(current["generation"]),
                            str(current["input_digest"]),
                            str(current["semantic_digest"]),
                            str(current["content_digest"]),
                            str(current["artifact_sha256"]),
                            str(current["artifact_relpath"]),
                            _now_iso(),
                        ),
                    )
                    if activated.rowcount != 1:
                        failure = PublicationSuperseded("pointer CAS 失败")
                    else:
                        updated = conn.execute(
                            "UPDATE mt_publication_batches SET status=?, published_at=? "
                            "WHERE run_id=? AND status=?",
                            (STATUS_PUBLISHED, _now_iso(), prepared.run_id, STATUS_PENDING),
                        )
                        if updated.rowcount != 1:
                            conn.execute(
                                "DELETE FROM mt_publication_active WHERE pool=? AND biz_date=?",
                                (str(current["pool"]), str(current["biz_date"])),
                            )
                            if previous_active is not None:
                                conn.execute(
                                    "INSERT INTO mt_publication_active("
                                    "pool,biz_date,run_id,generation,input_digest,"
                                    "semantic_digest,content_digest,artifact_sha256,"
                                    "artifact_relpath,activated_at) "
                                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                                    (
                                        previous_active["pool"],
                                        previous_active["biz_date"],
                                        previous_active["run_id"],
                                        previous_active["generation"],
                                        previous_active["input_digest"],
                                        previous_active["semantic_digest"],
                                        previous_active["content_digest"],
                                        previous_active["artifact_sha256"],
                                        previous_active["artifact_relpath"],
                                        previous_active["activated_at"],
                                    ),
                                )
                            failure = PublicationSuperseded("batch 状态竞争")
    if failure is not None:
        raise failure
    if crash_hook is not None:
        crash_hook("after_pointer")
    published = _load_published(store, prepared.run_id, verify_artifact=True)
    row = _fetch_batch(store, prepared.run_id)
    mirror_error = _mirror_legacy(store, row) if mirror_legacy else None
    if mirror_error is None:
        return published
    return dataclasses.replace(published, mirror_error=mirror_error)


def publish(
    store: Any,
    *,
    pool: str,
    biz_date: Any,
    artifact: Mapping[str, Any],
    scores: Iterable[Mapping[str, Any]],
    admissions: Iterable[Any],
    input_summary: Mapping[str, Any] | None = None,
    run_id: str | None = None,
    legacy_relpath: str | None = None,
    crash_hook: CrashHook | None = None,
    mirror_legacy: bool = True,
    now: str | None = None,
) -> PublishedBatch:
    """pending intent + 文件 + pointer 的完整发布入口（可重入）。"""
    prepared = prepare(
        store,
        pool=pool,
        biz_date=biz_date,
        artifact=artifact,
        scores=scores,
        admissions=admissions,
        input_summary=input_summary,
        run_id=run_id,
        legacy_relpath=legacy_relpath,
        now=now,
    )
    if prepared.already_published:
        existing = _load_published(store, prepared.run_id, verify_artifact=True)
        if mirror_legacy:
            row = _fetch_batch(store, prepared.run_id)
            mirror_error = _mirror_legacy(store, row)
            if mirror_error is not None:
                return dataclasses.replace(existing, mirror_error=mirror_error)
        return existing
    return finish(
        store,
        prepared,
        crash_hook=crash_hook,
        mirror_legacy=mirror_legacy,
    )


def _load_published(store: Any, run_id: str, *, verify_artifact: bool) -> PublishedBatch:
    row = _fetch_batch(store, run_id)
    if row is None:
        raise PublicationCorrupt(f"batch 不存在: {run_id}")
    if str(row["status"]) != STATUS_PUBLISHED:
        raise PublicationCorrupt(f"batch 未发布: {run_id}")
    pool = str(row["pool"])
    day = str(row["biz_date"])
    active = _fetch_active(store, pool, day)
    if active is None or str(active["run_id"]) != run_id:
        raise PublicationSuperseded(f"batch 不是 active: {run_id}")
    for field in (
        "generation",
        "input_digest",
        "semantic_digest",
        "content_digest",
        "artifact_sha256",
        "artifact_relpath",
    ):
        if active[field] != row[field]:
            raise PublicationCorrupt(f"pointer 与 batch 不一致: {field}")
    _verify_row_digests(row)
    scores = _parse_scores_doc(row["scores_json"], label="scores_json")
    admissions = _parse_admissions_doc(row["admissions_json"], label="admissions_json")
    artifact = _decode_canonical(row["artifact_json"], label="artifact_json")
    input_summary = _decode_canonical(row["input_json"], label="input_json")
    if sha256_text(row["input_json"]) != row["input_digest"]:
        raise PublicationCorrupt(f"input_digest 不符: {run_id}")
    artifact_path = _abs_relpath(store, str(row["artifact_relpath"]))
    if verify_artifact:
        if not artifact_path.exists():
            raise PublicationCorrupt(f"产物文件缺失: {artifact_path}")
        if sha256_bytes(artifact_path.read_bytes()) != str(row["artifact_sha256"]):
            raise PublicationCorrupt(f"产物文件哈希不符: {artifact_path}")
    return PublishedBatch(
        run_id=run_id,
        pool=pool,
        biz_date=day,
        generation=int(row["generation"]),
        input_digest=str(row["input_digest"]),
        semantic_digest=str(row["semantic_digest"]),
        content_digest=str(row["content_digest"]),
        artifact_sha256=str(row["artifact_sha256"]),
        artifact_path=artifact_path,
        artifact=artifact,
        scores=tuple(scores),
        admissions=tuple(admissions),
        published_at=str(row["published_at"] or ""),
        input_summary=input_summary,
    )


def read_active(
    store: Any,
    *,
    pool: str,
    biz_date: Any,
    verify_artifact: bool = True,
) -> PublishedBatch | None:
    """按 active pointer 读取同一代；无 pointer 返回 None，绝不读同名旧文件。"""
    pool_value = _pool_str(pool)
    day = _day_str(biz_date)
    active = _fetch_active(store, pool_value, day)
    if active is None:
        return None
    return _load_published(store, str(active["run_id"]), verify_artifact=verify_artifact)


def recover_pending(
    store: Any,
    *,
    pool: str,
    biz_date: Any,
    crash_hook: CrashHook | None = None,
    mirror_legacy: bool = True,
) -> PublishedBatch | None:
    """完成该 (pool, day) 的 pending intent；无 pending 时返回当前 active。

    幂等：重复调用不产生新 generation；若 CAS 发现更新代已生效，则保留新代。
    """
    pool_value = _pool_str(pool)
    day = _day_str(biz_date)
    row = _fetch_pending(store, pool_value, day)
    if row is None:
        published = read_active(store, pool=pool_value, biz_date=day)
        if published is None or not mirror_legacy:
            return published
        batch = _fetch_batch(store, published.run_id)
        mirror_error = _mirror_legacy(store, batch) if batch is not None else None
        if mirror_error is None:
            return published
        return dataclasses.replace(published, mirror_error=mirror_error)
    prepared = _prepared_from_row(row)
    try:
        return finish(
            store,
            prepared,
            crash_hook=crash_hook,
            mirror_legacy=mirror_legacy,
        )
    except PublicationSuperseded as exc:
        logger.warning("pending 已过期，保留当前 active 代: %s", exc)
        return read_active(store, pool=pool_value, biz_date=day)
    except PublicationCorrupt as exc:
        # 坏 intent 以明确终态结束（可证明身份 = pending.run_id），避免同日不同
        # run_id 因孤儿 pending 永久 Busy；旧 active 代保持可读。
        aborted = abort_pending(store, prepared.run_id, reason=f"recover_corrupt: {exc}")
        logger.warning(
            "pending 不可发布，已显式中止 (run_id=%s, aborted=%s): %s",
            prepared.run_id,
            aborted,
            exc,
        )
        return read_active(store, pool=pool_value, biz_date=day)


def abort_pending(store: Any, run_id: str, *, reason: str = "") -> bool:
    """显式放弃 pending intent（仅供租约/运维使用；不会改变 active pointer）。"""
    if not isinstance(run_id, str) or not run_id.strip():
        raise PublicationValidationError("run_id 必须是非空字符串")
    with store.mt_publication_transaction() as conn:
        cur = conn.execute(
            "UPDATE mt_publication_batches SET status=?, abort_reason=? "
            "WHERE run_id=? AND status=?",
            (STATUS_ABORTED, str(reason)[:500], run_id, STATUS_PENDING),
        )
    return cur.rowcount == 1


def publication_state(store: Any, *, pool: str, biz_date: Any) -> dict[str, Any]:
    """诊断读数：当前 active 与 pending（不校验产物字节）。"""
    pool_value = _pool_str(pool)
    day = _day_str(biz_date)
    active = _fetch_active(store, pool_value, day)
    pending = _fetch_pending(store, pool_value, day)
    return {
        "active": _row_brief(active),
        "pending": _row_brief(pending),
    }


def _row_brief(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    keys = set(row.keys())
    return {
        "run_id": str(row["run_id"]),
        "generation": int(row["generation"]),
        "status": str(row["status"]) if "status" in keys else "active",
        "input_digest": str(row["input_digest"]),
        "content_digest": str(row["content_digest"]),
        "artifact_relpath": str(row["artifact_relpath"]),
        "created_at": str(row["created_at"]) if "created_at" in keys else "",
        "published_at": (
            str(row["published_at"] or "")
            if "published_at" in keys
            else str(row["activated_at"] or "")
        ),
    }


def list_active_dates(
    store: Any, *, pool: str = POOL_MT, before: Any = None, limit: int | None = None
) -> list[str]:
    """按日期倒序返回 active pointer 覆盖的业务日。"""
    sql = "SELECT biz_date FROM mt_publication_active WHERE pool=?"
    params: list[Any] = [_pool_str(pool)]
    if before is not None:
        sql += " AND biz_date<=?"
        params.append(_day_str(before, label="before"))
    sql += " ORDER BY biz_date DESC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(int(limit))
    return [str(row["biz_date"]) for row in store.query_rows(sql, tuple(params))]


def list_pending_only_dates(
    store: Any, *, pool: str = POOL_MT, before: Any = None, limit: int | None = None
) -> list[str]:
    """返回只有 pending、没有 active 的日期（这些日期没有一致代可读）。"""
    sql = (
        "SELECT b.biz_date FROM mt_publication_batches b "
        "WHERE b.pool=? AND b.status=? AND NOT EXISTS("
        "SELECT 1 FROM mt_publication_active a WHERE a.pool=b.pool AND a.biz_date=b.biz_date)"
    )
    params: list[Any] = [_pool_str(pool), STATUS_PENDING]
    if before is not None:
        sql += " AND b.biz_date<=?"
        params.append(_day_str(before, label="before"))
    sql += " ORDER BY b.biz_date DESC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(int(limit))
    return [str(row["biz_date"]) for row in store.query_rows(sql, tuple(params))]


def has_pending(store: Any, *, pool: str, biz_date: Any) -> bool:
    day = _day_str(biz_date)
    return _fetch_pending(store, _pool_str(pool), day) is not None


__all__ = [
    "POOL_MT",
    "PublicationBusy",
    "PublicationCorrupt",
    "PublicationError",
    "PublicationSuperseded",
    "PublicationValidationError",
    "PublishedBatch",
    "PreparedBatch",
    "abort_pending",
    "build_run_id",
    "canonical_json",
    "finish",
    "has_pending",
    "list_active_dates",
    "list_pending_only_dates",
    "normalize_admissions",
    "normalize_artifact",
    "normalize_scores",
    "payload_hash",
    "prepare",
    "publication_state",
    "publish",
    "read_active",
    "recover_pending",
    "sha256_text",
]
