"""lt 人工第二签的派生状态与冲突判定 (LM-N16–N21 形态四).

用户裁决 (2026-11-29): 同一 hypothesis/segment 版本出现 reject 签署 → 旧 approve
置失效; 不同签署人 approve vs reject 非同版本或无法判定先后 → 不自动覆盖, 置
``pending_manual`` 待人工并留痕双方签署人/时间/版本。

状态机复用既有 ``lt_approvals`` 追加式台账 + 版本绑定, 不新增表/状态列、不新造
第二套: 签行保持不可变 (「已签即不可静默改写」), 「撤旧 approve」由派生状态表达
而不是改历史行。本模块只做纯判定, 连接与假设解析由 ``store_pool_lt`` 薄壳注入。
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from datetime import date
from typing import Any

from my_trader_pkg.intel.store_lt_hypothesis import lt_hypothesis_version

#: 第二签派生状态 (复用既有 approve/reject 受控枚举, 不新增审批表/状态列).
SECOND_SIGN_APPROVED = "approved"
SECOND_SIGN_REJECTED = "rejected"
SECOND_SIGN_PENDING = "pending_manual"
SECOND_SIGN_MISSING = "missing"
SECOND_SIGN_INVALID = "invalid"


def second_sign_out(row: sqlite3.Row) -> dict[str, Any]:
    """把一条第二签台账行压成可审计摘要 (签署人/决定/时间/绑定版本/原因)."""
    return {
        "signer": str(row["signer"] or ""),
        "decision": str(row["decision"] or ""),
        "created_at": str(row["created_at"] or ""),
        "hypothesis_version": str(row["hypothesis_version"] or ""),
        "note": str(row["note"] or ""),
    }


def second_signature_rows(
    conn: sqlite3.Connection,
    code: str,
    hypothesis_id: str,
    *,
    as_of: date | None = None,
) -> list[dict[str, Any]]:
    """取 (code, hypothesis_id) 的人工第二签台账行, 按登记先后排序.

    ``as_of`` 与 ``lt_second_signature_ok`` 的历史时点窗口同口径 (``created_at``
    日粒度上界)。``rowid`` 只作同一时点的稳定次序, 不冒充时间先后。
    """
    sql = (
        "SELECT signer,decision,created_at,hypothesis_version,note FROM lt_approvals "
        "WHERE code=? AND hypothesis_id=? AND stage='second'"
    )
    params: list[Any] = [code, hypothesis_id]
    if as_of is not None:
        sql += " AND substr(created_at,1,10) <= ?"
        params.append(as_of.isoformat())
    sql += " ORDER BY created_at, rowid"
    rows = [second_sign_out(row) for row in conn.execute(sql, params).fetchall()]
    # seq = 台账先后 (created_at 主序, rowid 同秒稳定序); 只作「后签」判定凭证,
    # 不用于同一秒内同版本反向决定的选边 (那种情形按「先后不可判定」置待人工)。
    for seq, item in enumerate(rows):
        item["seq"] = seq
    return rows


def second_signature_status(
    conn: sqlite3.Connection,
    hypothesis_getter: Callable[[str], dict[str, Any] | None],
    code: str,
    hypothesis_id: str,
    hypothesis_version: str | None = None,
    *,
    as_of: date | None = None,
) -> dict[str, Any]:
    """人工第二签的生效状态与冲突留痕 (LM-N16–N21 形态四, 用户裁决 2026-11-29).

    **同版本 reject 撤旧 approve; 异签署人冲突不自动覆盖, 置待人工.** 判定次序:

    1. 取 ``stage='second'`` 的签 (可选的 ``as_of`` 按登记日上界过滤), 确定
       目标版本 (显式给定, 否则按库内当前假设解析);
    2. 目标版本内决定一致 → 直接生效 (approve/reject); 混合决定按
       ``created_at`` 取最新 (后到的 reject 撤回旧 approve; 人员复审后重新
       approve 亦按最新生效); 同一秒且决定相反 → 无法判定先后 → 待人工;
    3. 目标版本与其它版本存在反向决定 (approve vs reject 非同版本) → 冲突,
       除非有台账中严格晚于对方冲突行的**同版本**签 (人工复审重新签署) 解除;
    4. 无目标版本签 / 参数非法 → ``missing`` / ``invalid`` (显式拒绝, 不放行)。

    返回 ``state`` ∈ approved/rejected/pending_manual/missing/invalid,
    ``ok`` = state == 'approved', 以及 ``signatures`` (全部相关签行) 和
    ``conflict`` (待人工时双方签署人/时间/版本/原因; 否则 None)。
    """
    out: dict[str, Any] = {
        "state": SECOND_SIGN_INVALID,
        "ok": False,
        "code": code if isinstance(code, str) else "",
        "hypothesis_id": hypothesis_id if isinstance(hypothesis_id, str) else "",
        "hypothesis_version": "",
        "signatures": [],
        "conflict": None,
    }
    if not isinstance(code, str) or not code.strip():
        return out
    if not isinstance(hypothesis_id, str) or not hypothesis_id.strip():
        return out
    version = hypothesis_version
    if version is None:
        hyp = hypothesis_getter(hypothesis_id)
        if hyp is None or str(hyp.get("code") or "") != code:
            return out
        version = lt_hypothesis_version(hyp)
    elif not isinstance(version, str):
        return out
    version = version.strip()
    if not version:
        return out
    out["hypothesis_version"] = version
    rows = second_signature_rows(conn, code, hypothesis_id, as_of=as_of)
    out["signatures"] = rows
    if not rows:
        out["state"] = SECOND_SIGN_MISSING
        return out
    same = [row for row in rows if row["hypothesis_version"] == version]
    other = [row for row in rows if row["hypothesis_version"] != version]
    if not same:
        out["state"] = SECOND_SIGN_MISSING
        return out
    decisions = {row["decision"] for row in same}
    if decisions - {"approve", "reject"}:
        # 受控枚举外的历史脏行不得当作有效签, 也不得猜它是不是撤回。
        out["state"] = SECOND_SIGN_INVALID
        return out
    if len(decisions) == 1:
        state = SECOND_SIGN_APPROVED if decisions == {"approve"} else SECOND_SIGN_REJECTED
    else:
        approve_rows = [row for row in same if row["decision"] == "approve"]
        reject_rows = [row for row in same if row["decision"] == "reject"]
        ambiguous = {row["created_at"] for row in approve_rows} & {
            row["created_at"] for row in reject_rows
        }
        if ambiguous:
            # 同版本反向决定同一秒登记: 时间先后不可判定, 不自动选边。
            out["state"] = SECOND_SIGN_PENDING
            out["conflict"] = {
                "reason": "same_version_order_undetermined",
                "approve": approve_rows,
                "reject": reject_rows,
            }
            return out
        state = SECOND_SIGN_APPROVED if same[-1]["decision"] == "approve" else SECOND_SIGN_REJECTED
    # 跨版本反向决定 = 异签署人冲突: 只有台账中严格后于对方冲突行的
    # 同版本同向签 (人工复审重新签署) 才解除。
    if state == SECOND_SIGN_APPROVED:
        opposition = [row for row in other if row["decision"] == "reject"]
        own_rows = [row for row in same if row["decision"] == "approve"]
        own_decision = "approve"
    else:
        opposition = [row for row in other if row["decision"] == "approve"]
        own_rows = [row for row in same if row["decision"] == "reject"]
        own_decision = "reject"
    if opposition:
        latest_opposition = max(row["seq"] for row in opposition)
        resolving = [row for row in own_rows if row["seq"] > latest_opposition]
        if not resolving:
            out["state"] = SECOND_SIGN_PENDING
            out["conflict"] = {
                "reason": "cross_version_conflict",
                "approve": opposition
                if own_decision == "reject"
                else [row for row in same if row["decision"] == "approve"],
                "reject": opposition
                if own_decision == "approve"
                else [row for row in same if row["decision"] == "reject"],
            }
            return out
    out["state"] = state
    out["ok"] = state == SECOND_SIGN_APPROVED
    return out
