"""龙虎榜「后验涨幅」面板表的 DDL 与幂等建表 (2026-11-20).

为什么 DDL 不在 store_schema._SCHEMA
===================================
store_schema.py 已 993 行, 逼近防固化 SPEC §2.4 的 1000 行大文件线 (棘轮
python_large_files 只判「不新增」, 新大文件零豁免)。既有 theme_intensity_lineage
(WO-33) 已就此立过同款先例: DDL 独立放在特性模块, 由 IntelStore.__init__ 在
ensure_schema 之后同连接幂等建表。本模块沿用该分工: 表结构口径只在这里一处,
store 只负责调用与读写。

表口径 (与 store.upsert_lhb_postmove / store.lhb_postmove_rows 成对)
=====================================================================
- 职责: 只承载「上榜之后」的表现 (D1/D2/D5/D10/D20/D30 收盘后验涨跌幅)。当日榜单
  (上榜原因/净买额/机构买卖/营业部席位) 的唯一权威仍是 lhb 源写入的 documents
  doc_type=lhb, 两表按 (biz_date, code) 关联; 本源不重复取任何当日字段。
- 为什么是独立表而不是 documents: 后验窗口随交易日逐日到期, 同一
  (biz_date, code, reason, trade_id) 行的 d*_pct 会持续从 NULL 变实值 ⇒ 必须
  UPSERT 刷新; documents 的写入口是 INSERT OR IGNORE (首写即冻结), 会产出
  「上榜日写入、后验列永远 NULL」的静默缺陷。先例 = lhb_seats (同型 (日,码) 刷新表)。
- 单位口径: d*_pct / change_rate_pct 一律为百分比数值 (上游原值直存,
  -5.66210046 = -5.66210046%, 10.03 = 10.03%), 不做小数换算; 列名 _pct 后缀即口径声明。
- NULL 语义: window_state (JSON) 逐窗口三态 —— value 有值 / pending 窗口未到期
  (合法空) / missing 已到期但上游无值 (真缺测); 消费侧不得把后两者混为一谈。
- 主键: (biz_date, code, reason, trade_id)。同日同码可有多条上榜原因 (实测
  2026-11-20: 73 行 / 11 只同码多榜), trade_id 是上游行 ID, 兜住同一 (码,原因) 的
  唯一性。
"""

from __future__ import annotations

import sqlite3

#: 表 DDL (幂等: CREATE ... IF NOT EXISTS, 存量库首启自动补表)
LHB_POSTMOVE_DDL = """
-- 龙虎榜后验涨幅面板表 (2026-11-20): 只承载上榜后的 D1/D2/D5/D10/D20/D30 收盘涨跌幅,
-- 与 lhb 当日榜单 (documents doc_type=lhb) 按 (biz_date, code) 关联; 表型而非 documents
-- 的原因与口径 (百分比数值 / window_state 三态) 见 store_lhb_postmove 模块 docstring。
CREATE TABLE IF NOT EXISTS lhb_postmove (
    biz_date        TEXT NOT NULL,               -- 上榜交易日 YYYY-MM-DD
    code            TEXT NOT NULL,               -- 6 位代码 (含可转债, 如实收)
    reason          TEXT NOT NULL DEFAULT '',    -- 上榜原因 (同日同码多榜的区分键)
    trade_id        INTEGER NOT NULL,            -- 上游行 ID (同一(码,原因)唯一性兜底)
    name            TEXT NOT NULL DEFAULT '',
    change_rate_pct REAL,                        -- 上榜日涨跌幅 (百分比数值)
    close_price     REAL,                        -- 上榜日收盘价 (元)
    d1_pct          REAL,                        -- 后验 D1 涨跌幅 (百分比数值)
    d2_pct          REAL,
    d5_pct          REAL,
    d10_pct         REAL,
    d20_pct         REAL,
    d30_pct         REAL,
    window_state    TEXT NOT NULL DEFAULT '{}',  -- 逐窗口状态 JSON: value/pending/missing
    collected_at    TEXT NOT NULL,
    PRIMARY KEY (biz_date, code, reason, trade_id)
);
CREATE INDEX IF NOT EXISTS idx_lhb_postmove_code ON lhb_postmove(code, biz_date);
-- 每上榜日的完成/复查依据独立于数据水位。空事件的覆盖不能冒充已有数据。
CREATE TABLE IF NOT EXISTS lhb_postmove_scan (
    biz_date TEXT PRIMARY KEY,
    as_of_day TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('data','empty','failed')),
    next_refresh TEXT
);
CREATE INDEX IF NOT EXISTS idx_lhb_postmove_refresh ON lhb_postmove_scan(next_refresh);
-- Unregistered old scans have generation ""; do not invent history.
CREATE TABLE IF NOT EXISTS lhb_postmove_scan_generation (
    biz_date TEXT PRIMARY KEY,
    generation TEXT NOT NULL
);
"""


def ensure_lhb_postmove_schema(conn: sqlite3.Connection) -> None:
    """幂等建表; 由 IntelStore.__init__ 在 ensure_schema 之后调用 (同连接)."""
    conn.executescript(LHB_POSTMOVE_DDL)


__all__ = ["LHB_POSTMOVE_DDL", "ensure_lhb_postmove_schema"]
