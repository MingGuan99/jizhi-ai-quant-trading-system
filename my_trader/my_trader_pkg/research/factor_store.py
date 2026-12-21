"""因子库元数据管理 —— SQLite 注册 + 版本追踪 + Parquet 快照

存储模型
--------
每个因子有唯一 ID，跟踪其生命周期：

.. code-block::

    factors
      ├─ id (TEXT PK)         —— UUID
      ├─ expression (TEXT)    —— 因子表达式字符串
      ├─ display_name (TEXT)  —— 可读名称
      ├─ category (TEXT)      —— 分类标签
      ├─ source (TEXT)        —— 来源（manual / auto_gen / imported）
      ├─ status (TEXT)        —— lifecycle (candidate / selected / active / retired)
      ├─ created_at / updated_at
      ├─ description (TEXT)
      └─ tags (TEXT)          —— JSON array

    factor_metrics
      ├─ factor_id (FK)
      ├─ eval_date (TEXT)
      ├─ ic / rank_ic / ic_ir
      ├─ mean_return / sharpe
      ├─ max_drawdown
      ├─ turnover
      ├─ universe (TEXT)
      └─ eval_notes (TEXT)

    factor_snapshots
      ├─ factor_id (FK)
      ├─ snapshot_date (TEXT)
      ├─ values_path (TEXT)   —— Parquet 路径
      ├─ universe (TEXT)
      └─ metadata_json (TEXT)

    evolution_runs
      ├─ run_id (TEXT PK)
      ├─ config_json (TEXT)
      ├─ best_expression / best_ic / best_rank_ic
      ├─ elapsed_s / n_generations
      └─ created_at

设计要点
--------
- 纯 stdlib sqlite3，零外部依赖
- 线程安全：check_same_thread=False + WAL 模式
- 可以存为 `data/factor_store.db`，也可内存 `:memory:` 用于测试
- 与 ``factor_expression`` / ``factor_generator`` / ``factor_pipeline`` 松耦合

P02 收敛 (2026-05-07):
  - 支持可选使用 persistence.get_pool() 统一连接池
  - 默认仍使用独立连接（research 模块相对独立）
"""

from __future__ import annotations

import json
import logging
import sqlite3
from typing import Any

from my_trader_pkg.common import uuid_hex

logger = logging.getLogger(__name__)

_SCHEMA_VERSION = 1

_DDL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS factors (
    id TEXT PRIMARY KEY,
    expression TEXT NOT NULL,
    display_name TEXT,
    category TEXT,
    source TEXT NOT NULL DEFAULT 'manual',
    status TEXT NOT NULL DEFAULT 'candidate'
        CHECK(status IN ('candidate','selected','active','retired','rejected')),
    description TEXT,
    tags TEXT DEFAULT '[]',
    metadata_json TEXT DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS factor_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id TEXT NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_date TEXT NOT NULL,
    ic REAL,
    rank_ic REAL,
    ic_ir REAL,
    mean_return REAL,
    sharpe REAL,
    max_drawdown REAL,
    turnover REAL,
    universe TEXT,
    horizon_days INTEGER DEFAULT 2,
    eval_notes TEXT,
    UNIQUE(factor_id, eval_date, universe, horizon_days)
);

CREATE INDEX IF NOT EXISTS idx_factor_metrics_fid ON factor_metrics(factor_id);

CREATE TABLE IF NOT EXISTS factor_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id TEXT NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    snapshot_date TEXT NOT NULL,
    values_path TEXT,
    universe TEXT,
    n_instruments INTEGER,
    n_dates INTEGER,
    metadata_json TEXT DEFAULT '{}',
    UNIQUE(factor_id, snapshot_date)
);

CREATE TABLE IF NOT EXISTS evolution_runs (
    run_id TEXT PRIMARY KEY,
    config_json TEXT NOT NULL DEFAULT '{}',
    best_expression TEXT,
    best_ic REAL,
    best_rank_ic REAL,
    best_fitness REAL,
    n_generations INTEGER,
    elapsed_s REAL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY
);
"""


def _now_iso() -> str:
    """D-12 收敛：委托到 ``research._utils.now_iso``（旧本地实现已抽取）."""
    from my_trader_pkg.research._utils import now_iso as _now_iso_impl

    return _now_iso_impl()


class FactorStore:
    """因子库持久化管理器.

    Parameters
    ----------
    db_path : ``:memory:`` 或文件路径.
    """

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._conn: sqlite3.Connection | None = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            # 存储层横切审计 (§7.5 连接面补齐): 建连原无 timeout 无 busy_timeout
            # (默认扛锁 0), web factor_research 路由直查 + factor 管线并发写同库
            # 时锁等待立即失败。补 connect timeout=30 + 显式 PRAGMA (WAL 已由
            # 上方 _DDL 的 PRAGMA journal_mode=WAL 覆盖, 此处不重复)。
            self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA busy_timeout=30000")
            self._conn.executescript(_DDL)
            # N-047: schema 版本校验 —— 版本不匹配显性报错, 不再静默"迁移"假象.
            row = self._conn.execute("SELECT version FROM schema_version LIMIT 1").fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT OR IGNORE INTO schema_version(version) VALUES(?)",
                    (_SCHEMA_VERSION,),
                )
            elif int(row["version"]) != _SCHEMA_VERSION:
                raise RuntimeError(
                    f"factor_store schema 版本不匹配: 库={row['version']} 代码={_SCHEMA_VERSION}"
                )
            self._conn.commit()
        return self._conn

    def close(self: Any) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    # ── CRUD: factors ─────────────────────────────────────────────────────

    def register_factor(
        self,
        *,
        expression: str,
        display_name: str | None = None,
        category: str | None = None,
        source: str = "manual",
        status: str = "candidate",
        description: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        """注册一个新因子，返回 factor_id."""
        # RSHA-09: factors 表无表达式唯一约束, 管线每次 run 对同一表达式重复
        # 注册新 UUID → 因子库膨胀 + top_by_ic 同表达式多行. 改 get_or_create
        # (与 metrics 的 INSERT OR REPLACE 幂等口径对称).
        existing = self.conn.execute(
            "SELECT id FROM factors WHERE expression = ? ORDER BY created_at LIMIT 1",
            (expression,),
        ).fetchone()
        if existing is not None:
            return str(existing["id"])
        fid = uuid_hex()[:12]
        now = _now_iso()
        self.conn.execute(
            """INSERT INTO factors (id, expression, display_name, category, source, status,
               description, tags, metadata_json, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (
                fid,
                expression,
                display_name,
                category,
                source,
                status,
                description,
                json.dumps(tags or [], ensure_ascii=False, allow_nan=False),
                json.dumps(metadata or {}, ensure_ascii=False, allow_nan=False),
                now,
                now,
            ),
        )
        self.conn.commit()
        logger.info("factor registered: id=%s expr=%s", fid, expression[:60])
        return fid

    def get_factor(self, factor_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM factors WHERE id=?", (factor_id,)).fetchone()
        if row is None:
            return None
        return dict(row)

    def update_factor_status(self: Any, factor_id: str, status: str) -> None:
        self.conn.execute(
            "UPDATE factors SET status=?, updated_at=? WHERE id=?",
            (status, _now_iso(), factor_id),
        )
        self.conn.commit()

    def update_factor(self: Any, factor_id: str, **kwargs: Any) -> None:
        allowed = {"display_name", "category", "description", "status"}
        updates = {k: v for k, v in kwargs.items() if k in allowed}
        if not updates:
            return
        updates["updated_at"] = _now_iso()
        set_clause = ", ".join(f"{k}=?" for k in updates)
        values = list(updates.values()) + [factor_id]
        self.conn.execute(f"UPDATE factors SET {set_clause} WHERE id=?", values)
        self.conn.commit()

    def list_factors(
        self,
        *,
        status: str | None = None,
        category: str | None = None,
        source: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        where = []
        params: list[Any] = []
        if status:
            where.append("status=?")
            params.append(status)
        if category:
            where.append("category=?")
            params.append(category)
        if source:
            where.append("source=?")
            params.append(source)
        sql = "SELECT * FROM factors"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def delete_factor(self, factor_id: str) -> bool:
        cur = self.conn.execute("DELETE FROM factors WHERE id=?", (factor_id,))
        self.conn.commit()
        return cur.rowcount > 0

    # ── 指标 ──────────────────────────────────────────────────────────────

    def record_metrics(
        self: Any,
        factor_id: str,
        *,
        ic: float | None = None,
        rank_ic: float | None = None,
        ic_ir: float | None = None,
        mean_return: float | None = None,
        sharpe: float | None = None,
        max_drawdown: float | None = None,
        turnover: float | None = None,
        universe: str | None = None,
        horizon_days: int = 2,
        eval_date: str | None = None,
        eval_notes: str | None = None,
    ) -> None:
        # 债-39 (2026-09-14): eval_date 默认 UTC 日期 vs 同文件 record_snapshot 用
        # today_str()(CN, N-051) —— 京时 00:00-07:59 两表日期差一天, N-051 漏迁
        # metrics 侧; 统一 CN(与 UNIQUE(factor_id,eval_date,...) 键语义一致)。
        from my_trader_pkg.research._utils import today_str as _today_str

        # RSHA-08: universe=None 时 SQLite UNIQUE 含 NULL 不判重 → INSERT OR
        # REPLACE 失效, 同日重复写插多行 (幂等重跑契约破坏). 缺省归一 "all".
        if universe is None:
            universe = "all"
        ed = eval_date or _today_str()
        self.conn.execute(
            """INSERT OR REPLACE INTO factor_metrics
               (factor_id, eval_date, ic, rank_ic, ic_ir, mean_return, sharpe,
                max_drawdown, turnover, universe, horizon_days, eval_notes)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                factor_id,
                ed,
                ic,
                rank_ic,
                ic_ir,
                mean_return,
                sharpe,
                max_drawdown,
                turnover,
                universe,
                horizon_days,
                eval_notes,
            ),
        )
        self.conn.commit()

    def get_metrics(self, factor_id: str) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self.conn.execute(
                "SELECT * FROM factor_metrics WHERE factor_id=? ORDER BY eval_date DESC",
                (factor_id,),
            ).fetchall()
        ]

    # ── 快照 ──────────────────────────────────────────────────────────────

    def record_snapshot(
        self: Any,
        factor_id: str,
        *,
        values_path: str | None = None,
        universe: str | None = None,
        n_instruments: int | None = None,
        n_dates: int | None = None,
        snapshot_date: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        # N-047 (2026-08-16): 原默认写完整 ISO 时间戳, 与 snapshot_date 列
        # 的日期语义及 UNIQUE(factor_id, snapshot_date) 冲突 (同日两次快照
        # 不 REPLACE). 改为纯日期 (与 eval_date 口径一致).
        from my_trader_pkg.research._utils import today_str as _today_str

        sd = snapshot_date or _today_str()
        self.conn.execute(
            """INSERT OR REPLACE INTO factor_snapshots
               (factor_id, snapshot_date, values_path, universe, n_instruments, n_dates, metadata_json)
               VALUES (?,?,?,?,?,?,?)""",
            (
                factor_id,
                sd,
                values_path,
                universe,
                n_instruments,
                n_dates,
                json.dumps(metadata or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        self.conn.commit()

    def get_snapshots(self, factor_id: str) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self.conn.execute(
                "SELECT * FROM factor_snapshots WHERE factor_id=? ORDER BY snapshot_date DESC",
                (factor_id,),
            ).fetchall()
        ]

    # ── 演化运行 ──────────────────────────────────────────────────────────

    def record_evolution_run(
        self,
        *,
        run_id: str | None = None,
        config: dict[str, Any],
        best_expression: str | None = None,
        best_ic: float | None = None,
        best_rank_ic: float | None = None,
        best_fitness: float | None = None,
        n_generations: int | None = None,
        elapsed_s: float | None = None,
    ) -> str:
        rid = run_id or uuid_hex()[:12]
        self.conn.execute(
            """INSERT INTO evolution_runs
               (run_id, config_json, best_expression, best_ic, best_rank_ic,
                best_fitness, n_generations, elapsed_s, created_at)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            (
                rid,
                json.dumps(config, ensure_ascii=False, allow_nan=False),
                best_expression,
                best_ic,
                best_rank_ic,
                best_fitness,
                n_generations,
                elapsed_s,
                _now_iso(),
            ),
        )
        self.conn.commit()
        return rid

    def get_evolution_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self.conn.execute(
                "SELECT * FROM evolution_runs ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        ]

    # ── 查询 ──────────────────────────────────────────────────────────────

    def top_by_ic(
        self,
        *,
        limit: int = 20,
        universe: str | None = None,
        min_ic: float = 0.01,
    ) -> list[dict[str, Any]]:
        where = "WHERE m.ic > ?"
        params: list[Any] = [min_ic]
        if universe:
            where += " AND m.universe = ?"
            params.append(universe)
        return [
            dict(r)
            for r in self.conn.execute(
                f"""SELECT f.id, f.expression, f.display_name, f.status,
                           m.ic, m.rank_ic, m.sharpe, m.eval_date, m.universe
                    FROM factors f
                    JOIN factor_metrics m ON f.id = m.factor_id
                    {where}
                    ORDER BY abs(m.ic) DESC
                    LIMIT ?""",
                params + [limit],
            ).fetchall()
        ]

    def search_by_expression(self, pattern: str, limit: int = 50) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self.conn.execute(
                "SELECT * FROM factors WHERE expression LIKE ? ORDER BY created_at DESC LIMIT ?",
                (f"%{pattern}%", limit),
            ).fetchall()
        ]

    # ── 统计 ──────────────────────────────────────────────────────────────

    def stats(self) -> dict[str, Any]:
        total = self.conn.execute("SELECT COUNT(*) as n FROM factors").fetchone()["n"]
        by_status = {
            r["status"]: r["n"]
            for r in self.conn.execute(
                "SELECT status, COUNT(*) as n FROM factors GROUP BY status"
            ).fetchall()
        }
        by_source = {
            r["source"]: r["n"]
            for r in self.conn.execute(
                "SELECT source, COUNT(*) as n FROM factors GROUP BY source"
            ).fetchall()
        }
        n_runs = self.conn.execute("SELECT COUNT(*) as n FROM evolution_runs").fetchone()["n"]
        n_metrics = self.conn.execute("SELECT COUNT(*) as n FROM factor_metrics").fetchone()["n"]
        return {
            "total_factors": total,
            "by_status": by_status,
            "by_source": by_source,
            "total_evolution_runs": n_runs,
            "total_metric_records": n_metrics,
        }


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> Any:
    import argparse

    p = argparse.ArgumentParser("factor_store")
    sub = p.add_subparsers(dest="cmd")

    sub_init = sub.add_parser("init", help="创建数据库文件")
    sub_init.add_argument("--db", default="data/factor_store.db")

    sub_list = sub.add_parser("list", help="列出因子")
    sub_list.add_argument("--db", default="data/factor_store.db")
    sub_list.add_argument("--status")
    sub_list.add_argument("--category")

    sub_top = sub.add_parser("top", help="按 IC 排序")
    sub_top.add_argument("--db", default="data/factor_store.db")
    sub_top.add_argument("--limit", type=int, default=20)
    sub_top.add_argument("--min-ic", type=float, default=0.01)

    sub_stats = sub.add_parser("stats", help="库统计")
    sub_stats.add_argument("--db", default="data/factor_store.db")

    return p.parse_args()


def main() -> int:
    args = _parse_args()
    store = FactorStore(args.db)

    if args.cmd == "init":
        _ = store.conn  # 有意属性访问触发 DB lazy 初始化(init 子命令)
        logger.info("数据库已初始化: %s", args.db)
        return 0

    if args.cmd == "list":
        factors = store.list_factors(status=args.status, category=args.category)
        for f in factors:
            print(f"{f['id']:12s} {f['status']:10s} {f['expression'][:60]}")
        print(f"\n共 {len(factors)} 个")
        return 0

    if args.cmd == "top":
        top = store.top_by_ic(limit=args.limit, min_ic=args.min_ic)
        for t in top:
            print(f"IC={t['ic']:+.4f}  R_IC={t['rank_ic']:+.4f}  {t['expression'][:70]}")
        return 0

    if args.cmd == "stats":
        s = store.stats()
        print(json.dumps(s, ensure_ascii=False, indent=2, allow_nan=False))
        return 0

    return 0


__all__ = ["FactorStore"]

if __name__ == "__main__":
    raise SystemExit(main())
