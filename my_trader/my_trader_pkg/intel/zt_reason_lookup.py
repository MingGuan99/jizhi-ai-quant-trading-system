"""股票池「涨停原因」列：同花顺涨停原因 + 人工补充的统一读取口径（2026-12-11 用户需求）.

用户原话：「所有的股票池新增涨停原因这个列，数据用同花顺这个涨停原因的数据，也可以我们自己补充。」

数据来源
========
- 同花顺：``ths_zt_reason``（建表 ``theme_radar_schema``，写入方 ``theme_zt_reason``，
  本模块只读，不碰取数/归并逻辑）。
- 人工补充：``zt_reason_manual``（DDL 在本模块 ``MANUAL_SCHEMA``；``store_schema`` 已近行数上限，
  新表不进主 DDL）。写入只经 ``upsert_manual`` / ``delete_manual``，Web 写端点
  ``web_monitor/routers/zt_reason.py`` 是唯一调用方。

读取口径（唯一实现，各池接口禁止各写一份同语义查询）
====================================================
``lookup_zt_reasons(db_path, codes, as_of)``：对每只股票取 ``biz_date <= as_of`` 内最近一次
涨停记录（两源合并取最大日期；同一日两源都有时**人工优先**），返回原因、涨停日期与来源。

- PIT：只看 ``biz_date <= as_of``，历史日视图不会用到该日之后的涨停；
- 无记录 → 不出现在结果里（调用方展示「—」），不伪造；
- 库或表不存在（如同花顺表尚未建）→ 视为无记录，不报错；库存在但读失败照常抛出，由调用方降级。
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.store import read_only_rows

SOURCE_THS = "ths"
SOURCE_MANUAL = "manual"

MANUAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS zt_reason_manual (
    biz_date   TEXT NOT NULL,               -- 涨停交易日 YYYY-MM-DD
    code       TEXT NOT NULL,               -- 6 位裸码
    reason     TEXT NOT NULL,               -- 人工补充的涨停原因
    note       TEXT NOT NULL DEFAULT '',    -- 备注（可空）
    author     TEXT NOT NULL DEFAULT '',    -- 写入人（取调用者身份，禁请求体自报）
    updated_at TEXT NOT NULL,               -- 北京时间 ISO
    PRIMARY KEY (biz_date, code)
);
CREATE INDEX IF NOT EXISTS idx_zt_reason_manual_code ON zt_reason_manual(code, biz_date);
"""

REASON_MAX = 200
NOTE_MAX = 500
#: SQLite 默认参数上限 999；留余量给日期参数。
_CHUNK = 400
_CODE_RE = re.compile(r"^(\d{6})(?:\.(?:SH|SZ|BJ))?$")

_THS_LATEST_SQL = (
    "SELECT t.code, t.biz_date, t.reason, t.high_days FROM ths_zt_reason t "
    "JOIN (SELECT code, MAX(biz_date) AS d FROM ths_zt_reason "
    "WHERE biz_date<=? AND code IN ({ph}) GROUP BY code) m "
    "ON t.code=m.code AND t.biz_date=m.d"
)
_MANUAL_LATEST_SQL = (
    "SELECT t.code, t.biz_date, t.reason, t.note, t.author, t.updated_at FROM zt_reason_manual t "
    "JOIN (SELECT code, MAX(biz_date) AS d FROM zt_reason_manual "
    "WHERE biz_date<=? AND code IN ({ph}) GROUP BY code) m "
    "ON t.code=m.code AND t.biz_date=m.d"
)


def normalize_code6(raw: Any) -> str:
    """``600000`` / ``600000.SH`` → ``600000``；其余一律 ``ValueError``。"""
    s = str(raw or "").strip().upper()
    m = _CODE_RE.match(s)
    if not m:
        raise ValueError(f"非法股票代码: {raw!r}")
    return m.group(1)


def _tables(db_path: Path) -> set[str]:
    rows = read_only_rows(
        db_path,
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name IN ('ths_zt_reason','zt_reason_manual')",
    )
    return {str(r["name"]) for r in rows}


def _latest(db_path: Path, sql: str, codes: list[str], as_of: date) -> dict[str, sqlite3.Row]:
    out: dict[str, sqlite3.Row] = {}
    for i in range(0, len(codes), _CHUNK):
        chunk = codes[i : i + _CHUNK]
        ph = ",".join("?" * len(chunk))
        for row in read_only_rows(db_path, sql.format(ph=ph), (as_of.isoformat(), *chunk)):
            out[str(row["code"])] = row
    return out


def _clean_codes(codes: Iterable[Any]) -> list[str]:
    """去重保序；非法码（池里未解析的行）直接略过——它们本就查不到涨停记录。"""
    seen: dict[str, None] = {}
    for raw in codes:
        m = _CODE_RE.match(str(raw or "").strip().upper())
        if m:
            seen[m.group(1)] = None
    return list(seen)


def lookup_zt_reasons(
    db_path: Path | str, codes: Iterable[Any], as_of: date
) -> dict[str, dict[str, Any]]:
    """批量取每只股票 ``as_of`` 及之前最近一次涨停的原因（唯一读取口径，见模块文档）.

    返回 ``{6位码: {date, reason, source, high_days, ths_reason, note}}``；无记录的码不在结果里。
    """
    path = Path(db_path)
    wanted = _clean_codes(codes)
    if not wanted or not path.is_file():
        return {}
    tables = _tables(path)
    ths = _latest(path, _THS_LATEST_SQL, wanted, as_of) if "ths_zt_reason" in tables else {}
    manual = (
        _latest(path, _MANUAL_LATEST_SQL, wanted, as_of) if "zt_reason_manual" in tables else {}
    )
    out: dict[str, dict[str, Any]] = {}
    for code in wanted:
        t = ths.get(code)
        m = manual.get(code)
        if m is not None and (t is None or str(m["biz_date"]) >= str(t["biz_date"])):
            same_day = t is not None and str(t["biz_date"]) == str(m["biz_date"])
            out[code] = {
                "date": str(m["biz_date"]),
                "reason": str(m["reason"]),
                "source": SOURCE_MANUAL,
                "high_days": (str(t["high_days"] or "") or None) if same_day and t else None,
                "ths_reason": str(t["reason"]) if same_day and t else None,
                "note": str(m["note"] or "") or None,
            }
        elif t is not None:
            out[code] = {
                "date": str(t["biz_date"]),
                "reason": str(t["reason"]),
                "source": SOURCE_THS,
                "high_days": str(t["high_days"] or "") or None,
                "ths_reason": str(t["reason"]),
                "note": None,
            }
    return out


def attach_zt_reasons(
    rows: list[dict[str, Any]], as_of: date, db_path: Path | str
) -> list[dict[str, Any]]:
    """给池成分行就地加 ``zt_reason`` 字段（无记录为 ``None``）；返回同一列表。"""
    found = lookup_zt_reasons(db_path, [r.get("code") for r in rows], as_of)
    for row in rows:
        row["zt_reason"] = found.get(str(row.get("code") or ""))
    return rows


def zt_reason_history(
    db_path: Path | str, code: str, as_of: date, *, limit: int = 10
) -> dict[str, list[dict[str, Any]]]:
    """单只股票 ``as_of`` 及之前最近若干条两源原始记录（编辑弹窗对照用）."""
    path = Path(db_path)
    code6 = normalize_code6(code)
    out: dict[str, list[dict[str, Any]]] = {"ths": [], "manual": []}
    if not path.is_file():
        return out
    tables = _tables(path)
    params = (code6, as_of.isoformat(), int(limit))
    if "ths_zt_reason" in tables:
        out["ths"] = [
            dict(r)
            for r in read_only_rows(
                path,
                "SELECT biz_date, reason, high_days FROM ths_zt_reason "
                "WHERE code=? AND biz_date<=? ORDER BY biz_date DESC LIMIT ?",
                params,
            )
        ]
    if "zt_reason_manual" in tables:
        out["manual"] = [
            dict(r)
            for r in read_only_rows(
                path,
                "SELECT biz_date, reason, note, author, updated_at FROM zt_reason_manual "
                "WHERE code=? AND biz_date<=? ORDER BY biz_date DESC LIMIT ?",
                params,
            )
        ]
    return out


# ── 人工补充写入（唯一写口；调用方负责连接生命周期与鉴权） ─────────────────────


def ensure_manual_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(MANUAL_SCHEMA)
    conn.commit()


def validate_manual(biz_date: str, code: str, reason: str, note: str) -> tuple[str, str, str, str]:
    """校验并规范化人工补充字段；非法一律 ``ValueError``（文案可直接回给前端）."""
    try:
        day = date.fromisoformat(str(biz_date or "").strip())
    except ValueError as exc:
        raise ValueError(f"涨停日期格式应为 YYYY-MM-DD: {biz_date!r}") from exc
    code6 = normalize_code6(code)
    text = str(reason or "").strip()
    if not text:
        raise ValueError("涨停原因不能为空")
    if len(text) > REASON_MAX:
        raise ValueError(f"涨停原因超过 {REASON_MAX} 字")
    memo = str(note or "").strip()
    if len(memo) > NOTE_MAX:
        raise ValueError(f"备注超过 {NOTE_MAX} 字")
    return day.isoformat(), code6, text, memo


def upsert_manual(
    conn: sqlite3.Connection,
    *,
    biz_date: str,
    code: str,
    reason: str,
    note: str,
    author: str,
    updated_at: str,
) -> dict[str, str]:
    """写入/覆盖一条人工补充（按 ``(biz_date, code)`` 幂等）."""
    day, code6, text, memo = validate_manual(biz_date, code, reason, note)
    ensure_manual_schema(conn)
    with conn:
        conn.execute(
            "INSERT INTO zt_reason_manual(biz_date,code,reason,note,author,updated_at) "
            "VALUES(?,?,?,?,?,?) ON CONFLICT(biz_date,code) DO UPDATE SET "
            "reason=excluded.reason,note=excluded.note,author=excluded.author,"
            "updated_at=excluded.updated_at",
            (day, code6, text, memo, author, updated_at),
        )
    return {
        "biz_date": day,
        "code": code6,
        "reason": text,
        "note": memo,
        "author": author,
        "updated_at": updated_at,
    }


def delete_manual(conn: sqlite3.Connection, *, biz_date: str, code: str) -> bool:
    """删除一条人工补充；不存在返回 ``False``（同花顺原始行不受影响）."""
    try:
        day = date.fromisoformat(str(biz_date or "").strip()).isoformat()
    except ValueError as exc:
        raise ValueError(f"涨停日期格式应为 YYYY-MM-DD: {biz_date!r}") from exc
    code6 = normalize_code6(code)
    ensure_manual_schema(conn)
    with conn:
        cur = conn.execute("DELETE FROM zt_reason_manual WHERE biz_date=? AND code=?", (day, code6))
    return cur.rowcount > 0
