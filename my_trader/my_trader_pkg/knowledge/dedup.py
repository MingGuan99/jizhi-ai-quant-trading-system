"""Dedup Store — SQLite 去重表 (Phase 2 S2.7, 2026-05-19).

定位
====
ingestor 重复跑同一天 (e.g. cron 重试) 不能让同一 url 重复进 Qdrant. 落一份
SQLite 索引, ``(source, url_hash)`` 唯一键, 首次见就插入并返回 True (新), 否
则返回 False (已存在).

为什么 SQLite 不是 Redis
========================
- 单机日批跑,不需要分布式协调
- 持久化天然, 重启不丢
- 无外部依赖, CI 可以直接跑
- 真要换 Redis / Postgres 后续替换实现即可 (DedupStore Protocol 留扩展点)

线程安全
========
SQLite ``check_same_thread=False`` + 模块级 ``threading.Lock``. ingest 并发量
不大 (每天三源 ~ 1k 条), 一把锁够用.
"""

from __future__ import annotations

import datetime as _dt
import sqlite3
import threading
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, Self, runtime_checkable

from my_trader_pkg.knowledge.ingestion.base import Document
from my_trader_pkg.common.tz_utils import (
    CN_TZ as _CN_TZ,
)  # 审计修复：单一权威源，不再本地复制（含测试钩子）


@dataclass(frozen=True)
class DedupRecord:
    source: str
    url_hash: str
    first_seen_iso: str  # ISO date when first seen
    doc_id: str


@runtime_checkable
class DedupStore(Protocol):
    """去重存储抽象. 实现需保证 ``mark_seen`` 原子."""

    def mark_seen(self, doc: Document) -> bool:  # pragma: no cover - Protocol
        """首次见返回 True, 已存在返回 False."""

    def is_seen(self, source: str, url_hash: str) -> bool: ...

    def count(self) -> int: ...

    def count_by_source(self) -> dict[str, int]: ...

    def close(self) -> None: ...


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dedup (
    source     TEXT NOT NULL,
    url_hash   TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    doc_id     TEXT NOT NULL,
    PRIMARY KEY (source, url_hash)
);
CREATE INDEX IF NOT EXISTS idx_dedup_first_seen ON dedup(first_seen);
"""


class SqliteDedupStore:
    """SQLite-backed dedup store. 单机版.

    Parameters
    ----------
    path : str | Path
        SQLite 文件路径. 用 ``":memory:"`` 走纯内存 (单测).
    """

    def __init__(self, path: str | Path = ":memory:") -> None:
        self._path = str(path)
        # parent dir 必须存在 (sqlite3 不会自动创建目录)
        if self._path != ":memory:":
            parent = Path(self._path).parent
            if parent and not parent.exists():
                parent.mkdir(parents=True, exist_ok=True)
        # R2-B9 (K6): WAL + busy_timeout —— AI Service 启动补库与 cron/手工
        # CLI 并发写同一 dedup 库时, 默认 5s 无重试直接 OperationalError 崩 CLI
        self._conn = sqlite3.connect(self._path, check_same_thread=False, timeout=30.0)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.executescript(_SCHEMA_SQL)
        self._conn.commit()
        self._lock = threading.Lock()

    @contextmanager
    def _cursor(self) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cur = self._conn.cursor()
            try:
                yield cur
                self._conn.commit()
            finally:
                cur.close()

    def mark_seen(self, doc: Document) -> bool:
        """首次见返回 True, 已存在返回 False. 原子操作 (UNIQUE 约束兜底)."""
        with self._cursor() as cur:
            cur.execute(
                "SELECT 1 FROM dedup WHERE source = ? AND url_hash = ?",
                (doc.source, doc.url_hash()),
            )
            if cur.fetchone() is not None:
                return False
            # H-009 修复：跨进程并发（AI Service 长驻 + CLI 手动）竞态窗口内
            # INSERT 撞 UNIQUE 必须转 False 而非崩溃（进程内锁管不到别的进程）。
            # H-018 修复：first_seen 用北京时区（与 fetchers 的 CN_TZ 口径一致）。
            try:
                cur.execute(
                    "INSERT INTO dedup (source, url_hash, first_seen, doc_id) VALUES (?, ?, ?, ?)",
                    (
                        doc.source,
                        doc.url_hash(),
                        _dt.datetime.now(_CN_TZ).date().isoformat(),
                        doc.doc_id,
                    ),
                )
            except sqlite3.IntegrityError:
                return False
        return True

    def is_seen(self, source: str, url_hash: str) -> bool:
        with self._cursor() as cur:
            cur.execute(
                "SELECT 1 FROM dedup WHERE source = ? AND url_hash = ?",
                (source, url_hash),
            )
            return cur.fetchone() is not None

    def count(self) -> int:
        with self._cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dedup")
            return int(cur.fetchone()[0])

    def count_by_source(self) -> dict[str, int]:
        with self._cursor() as cur:
            cur.execute("SELECT source, COUNT(*) FROM dedup GROUP BY source")
            return {row[0]: int(row[1]) for row in cur.fetchall()}

    def list_recent(self, *, limit: int = 50) -> list[DedupRecord]:
        """最近 N 条 dedup 记录 (调试 / verify 用)."""
        with self._cursor() as cur:
            cur.execute(
                "SELECT source, url_hash, first_seen, doc_id FROM dedup "
                "ORDER BY first_seen DESC LIMIT ?",
                (int(limit),),
            )
            rows = cur.fetchall()
        return [
            DedupRecord(source=r[0], url_hash=r[1], first_seen_iso=r[2], doc_id=r[3]) for r in rows
        ]

    def filter_new(self, docs: Iterable[Document]) -> list[Document]:
        """批量过滤: 只返回首次见的 docs. 已存在的丢弃 (不 mark).

        ⚠ KB-B-10 (2026-09-30 首审) 事故形态警告
        ------------------------------------------------
        本 API 对每个 doc **立即 ``mark_seen`` (持久化写库)**后才返回 —— 若调用方
        拿到返回值后入库失败 (如 embedding 网络错误), 该批已被判「已见」, 重跑被
        水位拦截 ⇒ **文档永久丢失**。这正是 H-004/R3-11 裁决淘汰的形态
        (水位 = 已进入最终库, 而非已见过)。

        仅当「入库由本调用同步完成、失败即进程退出」的场景可用。新代码请用
        正确模式 (见 knowledge/cli.py ingest 主路径): 先 ``is_seen`` 只读探测 →
        入库成功后再 ``mark_seen``。
        """
        out: list[Document] = []
        for d in docs:
            if self.mark_seen(d):
                out.append(d)
        return out

    def close(self) -> None:
        with self._lock, suppress(sqlite3.ProgrammingError):
            self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def default_dedup_path() -> Path:
    """默认 dedup DB 路径: 显式目录 > 派生落点 > 状态 data 根 > 代码根。

    去重水位是持久状态，必须与状态数据同源，不能跟随日志目录变化。解析顺序与
    「活动 runtime 安装在场即 fail-loud」的判据**全部**收敛到唯一权威
    ``knowledge.state_paths.resolve_knowledge_dir``（2026-10-15 Windows 侧接线）：

    1. ``MT_KNOWLEDGE_DIR`` 显式覆盖（最高优先，语义不变）；
    2. ``MT_INTEL_DATA_DIR`` + ``MT_WEB_LOG_DIR`` 同时在场 ⇒ ``<log_dir>/knowledge``
       （runtime 注入形态；生产实测水位就在 ``<STATE>/logs/knowledge``）；
    3. ``MT_STRATEGY_DATA_DIR`` ⇒ ``<data>/knowledge``（F-20 收敛后的兼容形态）；
    4. 三者皆缺 + 本机存在活动 runtime 安装 ⇒ ``RuntimeError``（不回落代码根）；
    5. 普通开发机 ⇒ ``<my_trader>/data/knowledge``（既有锚点，行为零变化）。

    仍然刻意**不**因为「只设了 ``MT_WEB_LOG_DIR``」而搬水位 —— F-20 裁决
    （``tests/test_knowledge_dedup_anchor_f20_20261004.py``）在本函数语义下原样成立：
    第 2 条要求两个输入键**同时**在场，单设日志键走第 3/5 条。
    """
    from my_trader_pkg.knowledge.state_paths import resolve_knowledge_dir

    return resolve_knowledge_dir(Path(__file__).resolve().parents[2]) / "dedup.sqlite"


__all__ = [
    "DedupRecord",
    "DedupStore",
    "SqliteDedupStore",
    "default_dedup_path",
]
