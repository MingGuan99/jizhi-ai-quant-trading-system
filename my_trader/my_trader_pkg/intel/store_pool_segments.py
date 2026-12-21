"""lt / mt 池条目的「在池段」追加历史表: DDL、换段归档与 PIT 成员查询.

背景 (股票池审计 20261124 LM-08)
================================
``lt_pool_entries`` / ``mt_pool_entries`` 主键 ``(code, layer)``, 写入口是
``INSERT OR REPLACE``: 同一标的退池后再入池, 新行**覆盖**上一段的
``entered_at / exited_at / exit_reason``, 表里只剩最近一段生命周期。按时点
(``as_of``) 查历史成员时, 上一段在池期间的业务日查不到该标的 (探针实证
``as_of 2026-02-01 members: []``)。

口径
====
- 主表语义不变 (仍是每个 ``(code, layer)`` 的**当前段**), 既有读方零改动;
- 主表行被**另一段**替换前 (已退池的旧段, 或活跃段被显式的新 ``entered_at`` 顶替),
  旧段原样追加进 ``<lane>_pool_entry_segments`` (append-only, 只增不改);
  活跃段被顶替时以新段入池时点作为旧段终点, ``exit_reason='superseded'``;
- 同段内改写 (活跃且 ``entered_at`` 缺省或不变: 载荷 / 复核字段更新) 沿用旧入池时刻,
  不断段、不归档 —— 段只在「在池状态或入池时刻真的变了」时产生, 不随重写无界增长;
- ``as_of`` 时点查询 = 主表窗口 ∪ 历史段窗口 (同码同层以主表为准, 不重复)。

迁移与兼容
==========
DDL 为 ``CREATE TABLE IF NOT EXISTS``, 由 ``IntelStore.__init__`` 在
``ensure_schema`` 之后同连接幂等建表 (只增表不改既有表; DDL 不塞
``store_schema`` 以免越 1000 行大文件线, 先例 ``store_lhb_postmove``)。
存量库升级后历史表为空: 本修复之前已被覆盖的旧段在库内**已不可恢复**
(``pool_admission_log`` 是准入台账而非段边界, 不据此反推编造段), 存量行仍在主表、
照常可查; 自本版本起的换段全部留痕。
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date
from typing import Any

POOL_SEGMENT_DDL = """
CREATE TABLE IF NOT EXISTS lt_pool_entry_segments (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL,
    layer         TEXT NOT NULL,
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL,
    exited_at     TEXT NOT NULL,              -- 段终点 (退池时点或被顶替时点)
    exit_reason   TEXT,                       -- 原退出理由; 活跃段被顶替记 superseded
    next_review   TEXT,
    payload       TEXT NOT NULL DEFAULT '{}',
    archived_at   TEXT NOT NULL               -- 归档写入时点
);
CREATE INDEX IF NOT EXISTS idx_lt_pool_entry_segments_layer
    ON lt_pool_entry_segments(layer, code);
CREATE TABLE IF NOT EXISTS mt_pool_entry_segments (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL,
    layer         TEXT NOT NULL,
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL,
    entered_ts    TEXT NOT NULL DEFAULT '',   -- 该段实际写入时刻 (北京时间 ISO, 展示用)
    entry_price   REAL,
    exited_at     TEXT NOT NULL,
    exit_reason   TEXT,
    next_review   TEXT,
    payload       TEXT NOT NULL DEFAULT '{}',
    archived_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mt_pool_entry_segments_layer
    ON mt_pool_entry_segments(layer, code);
"""

#: 活跃段被新入池时点顶替时, 归档旧段的终点理由 (只出现在历史表)
EXIT_SUPERSEDED = "superseded"

# lane → (主表, 历史表, 段字段)。表名只来自本白名单, SQL 拼接不接外部输入。
_TABLES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "lt": (
        "lt_pool_entries",
        "lt_pool_entry_segments",
        ("code", "layer", "hypothesis_id", "entered_at", "next_review", "payload"),
    ),
    "mt": (
        "mt_pool_entries",
        "mt_pool_entry_segments",
        (
            "code",
            "layer",
            "hypothesis_id",
            "entered_at",
            "entered_ts",
            "entry_price",
            "next_review",
            "payload",
        ),
    ),
}


def ensure_pool_segment_schema(conn: sqlite3.Connection) -> None:
    """幂等建表; 由 IntelStore.__init__ 在 ensure_schema 之后调用 (同连接)."""
    conn.executescript(POOL_SEGMENT_DDL)


def begin_segment(
    conn: sqlite3.Connection,
    lane: str,
    code: str,
    layer: str,
    *,
    entered_at: str | None,
    now: str,
) -> str:
    """主表 ``(code, layer)`` 行将被写入前: 判定是否换段, 换段则先把旧段追加进历史表.

    返回本次写入应使用的 ``entered_at``。不提交事务 (与替换写同一事务)。

    - 无旧行 → ``entered_at`` 缺省取 ``now``, 不归档;
    - 旧行**活跃**且 ``entered_at`` 缺省或与旧值相同 → 同段内改写 (载荷/复核字段),
      沿用旧入池时刻, **不归档** (审计复核: 缺省取 now 会让每次重写都多一条段, 无界增长);
    - 旧行活跃但显式给了不同的 ``entered_at`` → 旧段以新入池时刻为终点归档 (superseded);
    - 旧行已退池 → 再入池: 旧段原样归档, 新段 ``entered_at`` 缺省取 ``now``。
    """
    main, seg, fields = _TABLES[lane]
    row = conn.execute(
        f"SELECT * FROM {main} WHERE code=? AND layer=?",  # nosec B608 —— 表名恒白名单
        (code, layer),
    ).fetchone()
    if row is None:
        return entered_at or now
    old = dict(row)
    active = old.get("exited_at") is None
    if active and entered_at in (None, old.get("entered_at")):
        return str(old.get("entered_at"))  # 同段内改写, 不断段
    new_entered = entered_at or now
    ended_at = old.get("exited_at") or new_entered
    reason = EXIT_SUPERSEDED if active else old.get("exit_reason")
    cols = (*fields, "exited_at", "exit_reason", "archived_at")
    conn.execute(
        f"INSERT INTO {seg}({','.join(cols)}) VALUES({','.join('?' * len(cols))})",  # nosec B608 —— 列名/表名恒白名单, 值全走 ? 绑定
        (*(old.get(f) for f in fields), ended_at, reason, now),
    )
    return new_entered


def resolve_entered_ts(
    existing: dict[str, Any] | None,
    entered_at: str | None,
    entered_ts: str | None,
    now: str,
) -> str:
    """本次写入应使用的 ``entered_ts`` (实际写入时刻, 北京时间 ISO).

    - 调用方显式给 ``entered_ts`` → 原样使用 (历史回补/重放可传证据时刻);
    - 活跃行且 ``entered_at`` 缺省或未变 → 沿用旧 ``entered_ts``, 不被重写覆盖;
    - 新行 / 退出后再入 / 活跃段被新 ``entered_at`` 顶替 → 取 ``now``。

    ``entered_ts`` 与 ``entered_at`` 语义分离：前者是**写入时刻**（展示），后者是
    **生效日**（PIT/tenure 键，只取日期前缀）。存量行无 ``entered_ts`` 时由迁移
    从准入台账回填；无法取证则保留空串，由前端明确显示「仅精确到日」。
    """
    if entered_ts:
        return entered_ts
    if existing is not None and existing.get("exited_at") is None:
        old_entered = str(existing.get("entered_at") or "")
        old_ts = str(existing.get("entered_ts") or "")
        if entered_at in (None, old_entered) and old_ts:
            return old_ts
    return now


def pool_segment_rows(
    conn: sqlite3.Connection, lane: str, *, layer: str | None = None
) -> list[dict[str, Any]]:
    """全部已归档的历史段 (不含主表当前段), 按归档顺序; 供全历史统计 / PIT 序列消费."""
    _main, seg, _fields = _TABLES[lane]
    # 只读打开旧库时不执行迁移，历史段缺席不影响主表成员。
    if not _segment_table_exists(conn, seg):
        return []
    sql = f"SELECT * FROM {seg}"  # nosec B608 —— 表名恒白名单
    params: list[Any] = []
    if layer:
        sql += " WHERE layer=?"
        params.append(layer)
    return [_decoded(r) for r in conn.execute(sql + " ORDER BY id", params).fetchall()]


def _segment_table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (table,)
        ).fetchone()
        is not None
    )


def _decoded(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    item.pop("id", None)
    item.pop("archived_at", None)
    try:
        item["payload"] = json.loads(item.get("payload") or "{}")
    except json.JSONDecodeError:
        item["payload"] = {}
    return item


def pool_entry_rows(
    conn: sqlite3.Connection,
    lane: str,
    *,
    layer: str | None,
    active_only: bool,
    as_of: date | None,
) -> list[dict[str, Any]]:
    """lt/mt 池条目查询 (``store.lt_pool_entries`` / ``mt_pool_entries`` 的共用体).

    ``as_of`` 给定: 时点窗口 ``entered_at <= as_of`` 且 (未退池 或 ``exited_at > as_of``),
    主表当前段 ∪ 历史段 (同码同层主表优先); 窗口语义取代 ``active_only``。
    不给 ``as_of``: 只读主表, ``active_only`` 过滤活跃行 (与历史版本逐字节一致)。
    entered_at/exited_at 为 ISO8601 字符串, 窗口比较取日期前缀。
    """
    main, seg, _fields = _TABLES[lane]
    where = ""
    params: list[Any] = []
    if layer:
        where += " AND layer=?"
        params.append(layer)
    if as_of is not None:
        day = as_of.isoformat()
        where += (
            " AND substr(entered_at,1,10) <= ?"
            " AND (exited_at IS NULL OR substr(exited_at,1,10) > ?)"
        )
        params.extend([day, day])
    elif active_only:
        where += " AND exited_at IS NULL"
    out = [
        _decoded(r)
        for r in conn.execute(
            f"SELECT * FROM {main} WHERE 1=1{where}",  # nosec B608 —— 子句恒白名单常量, 值全走 ? 绑定
            params,
        ).fetchall()
    ]
    if as_of is not None and _segment_table_exists(conn, seg):
        current = {(e["code"], e["layer"]) for e in out}
        for r in conn.execute(
            f"SELECT * FROM {seg} WHERE 1=1{where} ORDER BY id",  # nosec B608 —— 同上
            params,
        ).fetchall():
            item = _decoded(r)
            key = (item["code"], item["layer"])
            if key not in current:
                current.add(key)
                out.append(item)
    out.sort(key=lambda e: (str(e.get("layer") or ""), str(e.get("entered_at") or "")))
    return out


__all__ = [
    "EXIT_SUPERSEDED",
    "POOL_SEGMENT_DDL",
    "begin_segment",
    "ensure_pool_segment_schema",
    "pool_entry_rows",
    "pool_segment_rows",
    "resolve_entered_ts",
]
