"""题材雷达自有表 (2026-12-09) —— 与 store_schema 大盘解耦, 避免 1000 行阈值.

只在题材雷达模块首次运行/测试建表 (``ensure_schema``), 均为 ``IF NOT EXISTS``
additive DDL, 旧库自动补建; 不迁移/不改既有表。
"""

from __future__ import annotations

import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS theme_radar_state (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS concept_obs (
    source_id     TEXT NOT NULL,
    norm_name     TEXT NOT NULL,
    raw_name      TEXT NOT NULL,
    meta          TEXT NOT NULL DEFAULT '{}',
    first_seen_at TEXT NOT NULL,
    last_seen_at  TEXT NOT NULL,
    PRIMARY KEY (source_id, norm_name)
);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()


__all__ = ["SCHEMA", "ensure_schema"]
