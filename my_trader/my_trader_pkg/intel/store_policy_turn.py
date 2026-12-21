"""重大政策转折点事件表的 DDL 与幂等建表 (2026-12-05 用户裁决).

DDL 不放 store_schema._SCHEMA: 该文件已到 1000 行大文件线, 沿用
store_lhb_postmove / theme_intensity_lineage 的分工 —— 表结构口径只在这里一处,
由 IntelStore.__init__ 在 ensure_schema 之后同连接幂等建表; 读写在 store。

表口径 (与 store.insert_policy_turn / pending_policy_turn_notifies /
mark_policy_turn_notify / read_policy_turn_rows 成对)
- event_key = ``{日}|{级别}|{主体}``: 同日同级同主体只算一个事件 (多家快讯转发同一
  条消息只报一次), INSERT OR IGNORE 幂等。识别规则见 intel/policy_turn.py。
- notify_state: pending 待投递 / delivered 已送达 / silent 非交易时段被静默
  (橙色终态) / gave_up 重试耗尽; notify_attempts 为已尝试次数。
"""

from __future__ import annotations

import sqlite3

#: 表 DDL (幂等: CREATE ... IF NOT EXISTS, 存量库首启自动补表)
POLICY_TURN_DDL = """
CREATE TABLE IF NOT EXISTS policy_turn_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_key TEXT NOT NULL UNIQUE,
    ts TEXT NOT NULL,
    level TEXT NOT NULL,
    body TEXT NOT NULL,
    signals TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    url TEXT NOT NULL DEFAULT '',
    source_id TEXT NOT NULL DEFAULT '',
    published_at TEXT NOT NULL DEFAULT '',
    notify_state TEXT NOT NULL DEFAULT 'pending',
    notify_attempts INTEGER NOT NULL DEFAULT 0,
    notify_detail TEXT NOT NULL DEFAULT ''
);
"""


def ensure_policy_turn_schema(conn: sqlite3.Connection) -> None:
    """幂等建表 (只增表不改既有表)。"""
    conn.executescript(POLICY_TURN_DDL)
