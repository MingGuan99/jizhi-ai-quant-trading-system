"""打板泳道（lu）两张表的 DDL 与读写入口（SPEC 20261218 §7.2，P1）.

DDL 不放 ``store_schema._SCHEMA``：该文件已到 1000 行大文件线，沿用 store_policy_turn /
store_lhb_postmove 的分工 —— 表结构口径只在这里一处，由 ``IntelStore.__init__`` 在
``ensure_schema`` 之后同连接幂等建表。读写方法以 mixin 挂到 ``IntelStore``。

- ``lu_ladder``：当日板位表，PIT 键 = (信号日, 代码)。每只当日涨停股一行（含高度板与被硬闸剔除的），
  同日重跑整日替换（先删后插，同一事务）；去掉每轮不同的 ``scan_id`` 后与首跑逐字一致。
- ``lu_outcomes``：结算表，键 = (信号日, 代码)。D2 事实与各买法、卖法的纸面成交逐日补全，
  状态 ``pending_d2`` / ``open`` / ``closed``；全部字段可由日线机械复算，重跑覆盖同键行。
  结算只回看 40 个交易日：长停牌或持续缺帧、出窗仍未结的行停在 ``pending_d2`` / ``open``
  （或板位表有准入而本表无行），统计时一律视为作废；出窗收口终态为后续工单（审计 SB2R-1）。
  ``settled_through`` 是最后一次重算的结算日，不是事实结清日，统计勿按它切分。
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

LU_DDL = """
CREATE TABLE IF NOT EXISTS lu_ladder (
    biz_date TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    board_tier INTEGER NOT NULL,
    boards INTEGER NOT NULL,
    span_days INTEGER NOT NULL,
    has_gap INTEGER NOT NULL,
    board_class TEXT NOT NULL,
    shape TEXT NOT NULL,
    height_zone TEXT NOT NULL,
    decision TEXT NOT NULL,
    reject_reasons TEXT NOT NULL DEFAULT '[]',
    payload TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (biz_date, code)
);
CREATE INDEX IF NOT EXISTS idx_lu_ladder_tier ON lu_ladder(biz_date, board_tier, decision);
CREATE TABLE IF NOT EXISTS lu_outcomes (
    signal_date TEXT NOT NULL,
    code TEXT NOT NULL,
    pool_id TEXT NOT NULL,
    board_tier INTEGER NOT NULL,
    d2_date TEXT,
    status TEXT NOT NULL,
    promoted INTEGER,
    open_sealed INTEGER,
    payload TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (signal_date, code)
);
CREATE INDEX IF NOT EXISTS idx_lu_outcomes_status ON lu_outcomes(status, signal_date);
"""

#: 结算表状态受控枚举
OUTCOME_PENDING_D2 = "pending_d2"
OUTCOME_OPEN = "open"
OUTCOME_CLOSED = "closed"


def ensure_lu_schema(conn: sqlite3.Connection) -> None:
    """幂等建表（只增表不改既有表）。"""
    conn.executescript(LU_DDL)


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)


class StorePoolLuMixin:
    """``IntelStore`` 的打板泳道读写入口（``self._conn`` 由宿主提供）。"""

    _conn: sqlite3.Connection

    def replace_lu_ladder(
        self, biz_date: str, rows: list[dict[str, Any]], *, now: str, _commit: bool = True
    ) -> int:
        """整日替换板位表（先删后插）；``rows`` 为 ``lu.ladder.build_ladder_row`` 的输出加准入结论。"""
        self._conn.execute("DELETE FROM lu_ladder WHERE biz_date=?", (biz_date,))
        self._conn.executemany(
            "INSERT INTO lu_ladder(biz_date,code,name,board_tier,boards,span_days,has_gap,"
            "board_class,shape,height_zone,decision,reject_reasons,payload,updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (
                    biz_date,
                    str(r["code"]),
                    str(r.get("name") or ""),
                    int(r["board_tier"]),
                    int(r["boards"]),
                    int(r["span_days"]),
                    1 if r["has_gap"] else 0,
                    str(r["board_class"]),
                    str(r["shape"]),
                    str(r["height_zone"]),
                    str(r["decision"]),
                    _dumps(list(r.get("reject_reasons") or [])),
                    _dumps(r),
                    now,
                )
                for r in rows
            ],
        )
        if _commit:
            self._conn.commit()
        return len(rows)

    def lu_ladder_rows(self, biz_date: str, *, decision: str | None = None) -> list[dict[str, Any]]:
        """某信号日的板位表行（payload 解析为字典），按板位、代码排序。"""
        sql = "SELECT payload FROM lu_ladder WHERE biz_date=?"
        params: tuple[Any, ...] = (biz_date,)
        if decision is not None:
            sql += " AND decision=?"
            params = (*params, decision)
        sql += " ORDER BY board_tier, code"
        return [json.loads(r[0]) for r in self._conn.execute(sql, params).fetchall()]

    def upsert_lu_outcomes(
        self, rows: list[dict[str, Any]], *, now: str, _commit: bool = True
    ) -> int:
        """按 (信号日, 代码) 覆盖写结算行（同键重跑覆盖，结果可机械复算）。"""
        self._conn.executemany(
            "INSERT OR REPLACE INTO lu_outcomes(signal_date,code,pool_id,board_tier,d2_date,"
            "status,promoted,open_sealed,payload,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            [
                (
                    str(r["signal_date"]),
                    str(r["code"]),
                    str(r["pool_id"]),
                    int(r["board_tier"]),
                    r.get("d2_date"),
                    str(r["status"]),
                    None if r.get("promoted") is None else int(bool(r["promoted"])),
                    None if r.get("open_sealed") is None else int(bool(r["open_sealed"])),
                    _dumps(r),
                    now,
                )
                for r in rows
            ],
        )
        if _commit:
            self._conn.commit()
        return len(rows)

    def lu_outcomes_unsettled(self, since: str) -> list[dict[str, Any]]:
        """信号日 ≥ ``since`` 且未结清（``pending_d2`` / ``open``）的结算行。"""
        rows = self._conn.execute(
            "SELECT payload FROM lu_outcomes WHERE signal_date>=? AND status<>?"
            " ORDER BY signal_date, code",
            (since, OUTCOME_CLOSED),
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def lu_outcome_keys(self, since: str) -> set[tuple[str, str]]:
        """信号日 ≥ ``since`` 已入结算表的 ``(signal_date, code)`` 键（含已结清）。"""
        rows = self._conn.execute(
            "SELECT signal_date, code FROM lu_outcomes WHERE signal_date>=?", (since,)
        ).fetchall()
        return {(str(r[0]), str(r[1])) for r in rows}

    def lu_outcomes_on(self, signal_date: str) -> list[dict[str, Any]]:
        """某信号日的全部结算行。"""
        rows = self._conn.execute(
            "SELECT payload FROM lu_outcomes WHERE signal_date=? ORDER BY code", (signal_date,)
        ).fetchall()
        return [json.loads(r[0]) for r in rows]


__all__ = [
    "LU_DDL",
    "OUTCOME_CLOSED",
    "OUTCOME_OPEN",
    "OUTCOME_PENDING_D2",
    "StorePoolLuMixin",
    "ensure_lu_schema",
]
