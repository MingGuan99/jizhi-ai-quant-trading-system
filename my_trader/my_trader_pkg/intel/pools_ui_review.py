"""股票池成员人工复核台账与只读投影（2026-12-15）。

用户诉求：所有股票池成员表的「准入」列出现「待复核」时，页面没有任何人工复核入口。

语义边界（与池既有权威分账）：
- 本模块只记录**研究治理**的人工复核结论（通过/否决、理由、操作人、时间），
  结清该成员在研究视图上的「待复核」提示并把记录投影回成员；
- **不改** 成员/池的 ``admitted``（准入）、部署资格、执行边界或交易许可，
  也不回写任何池产物、快照、准入台账或既有二签记录；
- 复核记录按 ``(pool_id, code, scope)`` 生效：``scope`` 是成员可见证据的摘要，
  池/成员数据一旦变化，旧复核自动失效（以最新一条记录为准，历史记录保留）；
- 台账表由本模块独占（DDL 在本模块；不塞进 store_schema），写入只经 ``record_review``，
  读取只经 ``latest_reviews`` 的只读连接（GET 路径绝不建库建表）。
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.store import read_only_rows

logger = logging.getLogger("intel.pools_ui")

REVIEW_SCHEMA = """
CREATE TABLE IF NOT EXISTS pool_member_reviews (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    pool_id     TEXT NOT NULL,
    biz_date    TEXT NOT NULL,
    code        TEXT NOT NULL,
    scope       TEXT NOT NULL,
    decision    TEXT NOT NULL CHECK (decision IN ('approve', 'reject')),
    reason      TEXT NOT NULL,
    author      TEXT NOT NULL,
    reviewed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pool_member_reviews_lookup
    ON pool_member_reviews(pool_id, code, scope, id);
"""

DECISIONS: frozenset[str] = frozenset({"approve", "reject"})
DECISION_LABELS: dict[str, str] = {"approve": "通过", "reject": "否决"}
REASON_MAX = 200

#: 不参与版本指纹的字段：展示期附加物（行情/跨户/涨停原因）与上一次投影的复核信息。
_SCOPE_EXCLUDED_KEYS: frozenset[str] = frozenset(
    {
        "review_scope",
        "manual_review",
        "tradability",
        "holders",
        "holders_n",
        "zt_reason",
        "day_quote",
    }
)


class PoolReviewError(ValueError):
    """复核请求校验失败（文案可直接回给前端）。"""


def _clean_text(value: Any, label: str, *, required: bool = True) -> str:
    text = str(value or "").strip()
    if required and not text:
        raise PoolReviewError(f"{label}不能为空")
    return text


def validate_review(
    *, pool_id: Any, code: Any, decision: Any, reason: Any, scope: Any, author: Any
) -> dict[str, str]:
    """规范化并校验一条人工复核输入；非法一律 ``PoolReviewError``。"""
    pool = _clean_text(pool_id, "股票池标识")
    code_text = _clean_text(code, "股票代码")
    decision_text = str(decision or "").strip()
    if decision_text not in DECISIONS:
        raise PoolReviewError("复核结论只能是 approve 或 reject")
    reason_text = _clean_text(reason, "复核理由")
    if len(reason_text) > REASON_MAX:
        raise PoolReviewError(f"复核理由不能超过 {REASON_MAX} 字")
    scope_text = _clean_text(scope, "复核版本指纹")
    author_text = _clean_text(author, "复核人")
    return {
        "pool_id": pool,
        "code": code_text,
        "decision": decision_text,
        "reason": reason_text,
        "scope": scope_text,
        "author": author_text,
    }


def member_review_scope(pool_id: str, member: dict[str, Any]) -> str:
    """成员当前复核版本指纹：池 + 可见证据（剔除展示期附加字段）。"""
    canonical = {key: value for key, value in member.items() if key not in _SCOPE_EXCLUDED_KEYS}
    payload = {
        "pool_id": str(pool_id),
        "member": canonical,
    }
    raw = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
        allow_nan=False,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def ensure_review_schema(conn: sqlite3.Connection) -> None:
    """写路径唯一建表入口（GET 只读路径不调用）。"""
    conn.executescript(REVIEW_SCHEMA)
    conn.commit()


def record_review(
    conn: sqlite3.Connection,
    *,
    pool_id: str,
    biz_date: str,
    code: str,
    scope: str,
    decision: str,
    reason: str,
    author: str,
    reviewed_at: str,
) -> dict[str, Any]:
    """追加一条人工复核记录（同池同码同指纹的最新记录生效；同人同结论同理由幂等）。"""
    fields = validate_review(
        pool_id=pool_id,
        code=code,
        decision=decision,
        reason=reason,
        scope=scope,
        author=author,
    )
    stamp = _clean_text(reviewed_at, "复核时间")
    ensure_review_schema(conn)
    with conn:
        latest = conn.execute(
            "SELECT id, scope, decision, reason, author, reviewed_at FROM pool_member_reviews "
            "WHERE pool_id=? AND code=? ORDER BY id DESC LIMIT 1",
            (fields["pool_id"], fields["code"]),
        ).fetchone()
        if latest is not None and (
            latest["scope"] == fields["scope"]
            and latest["decision"] == fields["decision"]
            and latest["reason"] == fields["reason"]
            and latest["author"] == fields["author"]
        ):
            return {
                **fields,
                "id": int(latest["id"]),
                "biz_date": str(biz_date),
                "reviewed_at": str(latest["reviewed_at"]),
                "changed": False,
            }
        cur = conn.execute(
            "INSERT INTO pool_member_reviews"
            "(pool_id, biz_date, code, scope, decision, reason, author, reviewed_at) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (
                fields["pool_id"],
                str(biz_date),
                fields["code"],
                fields["scope"],
                fields["decision"],
                fields["reason"],
                fields["author"],
                stamp,
            ),
        )
        return {
            **fields,
            "id": int(cur.lastrowid or 0),
            "biz_date": str(biz_date),
            "reviewed_at": stamp,
            "changed": True,
        }


def latest_reviews(db_path: Path | str, pool_id: str) -> dict[str, dict[str, Any]]:
    """每只成员的最新一条复核记录（按 id 降序取首条）；库/表缺失 → 空表（不建库）。"""
    path = Path(db_path)
    if not path.is_file():
        return {}
    rows: list[sqlite3.Row] = []
    try:
        rows = read_only_rows(
            path,
            "SELECT id, pool_id, biz_date, code, scope, decision, reason, author, reviewed_at "
            "FROM pool_member_reviews WHERE pool_id=? ORDER BY id DESC",
            (str(pool_id),),
        )
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc).lower():
            logger.warning("人工复核记录读取失败，按无复核记录展示: %r", exc)
    except OSError as exc:
        logger.warning("人工复核记录读取失败，按无复核记录展示: %r", exc)
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        code = str(row["code"] or "")
        if code and code not in latest:
            latest[code] = {
                "id": int(row["id"]),
                "pool_id": str(row["pool_id"]),
                "biz_date": str(row["biz_date"]),
                "code": code,
                "scope": str(row["scope"]),
                "decision": str(row["decision"]),
                "decision_label": DECISION_LABELS.get(str(row["decision"]), str(row["decision"])),
                "reason": str(row["reason"]),
                "author": str(row["author"]),
                "reviewed_at": str(row["reviewed_at"]),
            }
    return latest


def _pending(row: dict[str, Any]) -> bool:
    final = row.get("final")
    return bool(row.get("needs_review")) or bool(
        isinstance(final, dict) and final.get("needs_review")
    )


def apply_pool_manual_reviews(cfg: Any, pool_id: str, rows: list[dict[str, Any]]) -> None:
    """把人工复核记录投影到成员：结清待复核标记并附 ``manual_review``。

    幂等：已有 ``review_scope`` 的行沿用原指纹（不因上一次投影把 needs_review 清掉而重算）。
    GET 路径只读；库/表缺失或无待复核行时不访问数据库。
    """
    pending = [row for row in rows if row.get("review_scope") or _pending(row)]
    if not pending:
        return
    if cfg is None:
        from my_trader_pkg.intel.config import IntelConfig

        cfg = IntelConfig.from_env()
    for row in pending:
        if not row.get("review_scope"):
            row["review_scope"] = member_review_scope(pool_id, row)
    latest = latest_reviews(cfg.db_path, pool_id)
    if not latest:
        return
    for row in pending:
        record = latest.get(str(row.get("code") or ""))
        if record is None or record["scope"] != row.get("review_scope"):
            continue
        row["manual_review"] = {
            "decision": record["decision"],
            "decision_label": record["decision_label"],
            "reason": record["reason"],
            "author": record["author"],
            "reviewed_at": record["reviewed_at"],
            "scope": record["scope"],
        }
        row["needs_review"] = False
        final = row.get("final")
        if isinstance(final, dict) and final.get("needs_review"):
            row["final"] = {**final, "needs_review": False}
