"""agent 活动台账 (Agent 体系建设 SPEC §10.2) — 记账/查询/周报三命令.

一行 = 一次 goal/批任务运行 (agent_runs 表, DDL 单一权威源在 store._SCHEMA)。
记账纪律:
- 调用方一律 try/except 包裹, 记账失败只告警不炸主链 (原则 4);
- 幂等: run_id = {role}-{biz_date}-{hash8}, 同 key 重跑 INSERT OR REPLACE 覆盖
  (ebb minute_mode 逐分钟重跑只留最后一行的审计快照);
- CLI 供 PowerShell/DSH 任务在批外记账 (headless ps1 gate 步骤后调用)。

用法:
    python -m my_trader_pkg.intel.agent_ledger record --role R2-deep --engine dsh-goal \
        --task mid_pool_review --model-tier flagship --status ok \
        --artifacts data/intel/mid_pool/mid_pool_20260825.json
    python -m my_trader_pkg.intel.agent_ledger query --role R2-fast --date 2026-08-25
    python -m my_trader_pkg.intel.agent_ledger weekly-summary --date 2026-08-25
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

_STATUSES = ("ok", "degraded", "failed", "gate_failed")


def default_db_path() -> str:
    """默认账本库: IntelConfig.from_env 同口径 (含 MT_INTEL_DATA_DIR)."""
    from my_trader_pkg.intel.config import IntelConfig

    return str(IntelConfig.from_env().db_path)


def _ensure_schema(conn: sqlite3.Connection) -> None:
    from my_trader_pkg.intel.store import ensure_schema

    ensure_schema(conn)


def record(
    db_path: str | Path,
    *,
    role: str,
    engine: str,
    task: str = "",
    model_tier: str = "flash",
    status: str = "ok",
    cost_yuan: float | None = None,
    n_calls: int | None = None,
    n_outputs: int | None = None,
    artifacts: list[str] | None = None,
    evidence_ids: list[str] | None = None,
    gate: str = "",
    biz_date: str | None = None,
) -> str:
    """落一行 agent_runs (幂等覆盖). 返回 run_id. 参数异常抛 ValueError."""
    if status not in _STATUSES:
        raise ValueError(f"status 必须是 {_STATUSES} 之一: {status!r}")
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.source_registry import business_day

    bd = biz_date or business_day().isoformat()
    arts = json.dumps(list(artifacts or []), ensure_ascii=False, allow_nan=False)
    ev = json.dumps(list(evidence_ids or []), ensure_ascii=False, allow_nan=False)
    key = hashlib.sha256(f"{role}|{bd}|{task}|{arts}".encode()).hexdigest()[:8]
    run_id = f"{role}-{bd}-{key}"
    now = now_cn().isoformat()
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)  # 首跑前目录可能不存在
    conn = sqlite3.connect(str(db_path))
    # 存储层横切审计 (§7.5 连接面补齐): 本模块是绕过 IntelStore 的 intel.sqlite
    # 直连点, 而 ensure_schema 是纯 DDL (不设 PRAGMA), 故原状只剩 connect 隐式
    # 映射的 5s 扛锁 (同 IntelStore.__init__ R2-B1 所述风险)。显式对齐 §7.5/#5640
    # 口径 30s, 防盘后多写方并发窗下记账写直接抛 database is locked。
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        _ensure_schema(conn)
        conn.execute(
            "INSERT OR REPLACE INTO agent_runs"
            "(run_id,biz_date,role,engine,task,model_tier,status,cost_yuan,n_calls,"
            "n_outputs,artifacts,evidence_ids,gate,started_at,updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                run_id,
                bd,
                role,
                engine,
                task,
                model_tier,
                status,
                cost_yuan,
                n_calls,
                n_outputs,
                arts,
                ev,
                gate,
                now,
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    return run_id


def query(
    db_path: str | Path,
    *,
    role: str | None = None,
    biz_date: str | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA busy_timeout=30000")  # §7.5 口径: intel.sqlite 直连点显式扛锁
    try:
        conn.row_factory = sqlite3.Row
        _ensure_schema(conn)
        sql = "SELECT * FROM agent_runs WHERE 1=1"
        params: list[Any] = []
        if role:
            sql += " AND role=?"
            params.append(role)
        if biz_date:
            sql += " AND biz_date=?"
            params.append(biz_date)
        sql += " ORDER BY updated_at DESC LIMIT ?"
        params.append(int(limit))
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def weekly_summary(db_path: str | Path, biz_date: str | None = None) -> dict[str, Any]:
    """周报段: 近 7 自然日 (或指定日) 次数/状态分布/成本/按角色分组."""
    from my_trader_pkg.intel.source_registry import business_day

    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA busy_timeout=30000")  # §7.5 口径: intel.sqlite 直连点显式扛锁
    try:
        conn.row_factory = sqlite3.Row
        _ensure_schema(conn)
        until = biz_date or business_day().isoformat()
        since = (_dt.date.fromisoformat(until) - _dt.timedelta(days=6)).isoformat()
        rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM agent_runs WHERE biz_date BETWEEN ? AND ?",
                (since, until),
            ).fetchall()
        ]
    finally:
        conn.close()
    by_status: dict[str, int] = {}
    by_role: dict[str, int] = {}
    total_cost = 0.0
    for r in rows:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
        by_role[r["role"]] = by_role.get(r["role"], 0) + 1
        if r["cost_yuan"]:
            total_cost += float(r["cost_yuan"])
    return {
        "window": (since, until),
        "n_runs": len(rows),
        "by_status": by_status,
        "by_role": by_role,
        "total_cost_yuan": round(total_cost, 2),
    }


def _norm_date(s: str) -> str:
    """YYYYMMDD → YYYY-MM-DD (ps1 口径), 其他原样由 sqlite 存原值."""
    s = s.strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    return s


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agent_ledger")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("record")
    p.add_argument("--db", default="", help="SQLite 路径 (默认 intel.sqlite)")
    p.add_argument("--role", required=True)
    p.add_argument("--engine", required=True)
    p.add_argument("--task", default="")
    p.add_argument("--model-tier", default="flash")
    p.add_argument("--status", default="ok")
    p.add_argument("--cost-yuan", type=float, default=None)
    p.add_argument("--n-calls", type=int, default=None)
    p.add_argument("--n-outputs", type=int, default=None)
    p.add_argument("--artifacts", default="", help="逗号分隔产物路径")
    p.add_argument("--evidence-ids", default="", help="逗号分隔工具调用 ID")
    p.add_argument("--gate", default="")
    p.add_argument("--date", default="", help="业务日 YYYY-MM-DD (默认今日)")

    q = sub.add_parser("query")
    q.add_argument("--db", default="")
    q.add_argument("--role", default=None)
    q.add_argument("--date", default=None)
    q.add_argument("--limit", type=int, default=100)

    s = sub.add_parser("weekly-summary")
    s.add_argument("--db", default="")
    s.add_argument("--date", default=None)

    args = parser.parse_args(argv)
    db = args.db or default_db_path()
    if args.cmd == "record":
        run_id = record(
            db,
            role=args.role,
            engine=args.engine,
            task=args.task,
            model_tier=args.model_tier,
            status=args.status,
            cost_yuan=args.cost_yuan,
            n_calls=args.n_calls,
            n_outputs=args.n_outputs,
            artifacts=[a for a in args.artifacts.split(",") if a.strip()] or None,
            evidence_ids=[e for e in args.evidence_ids.split(",") if e.strip()] or None,
            gate=args.gate,
            biz_date=_norm_date(args.date) if args.date else None,
        )
        print(run_id)
        return 0
    if args.cmd == "query":
        for row in query(
            db,
            role=args.role,
            biz_date=_norm_date(args.date) if args.date else None,
            limit=args.limit,
        ):
            print(json.dumps(row, ensure_ascii=False, allow_nan=False))
        return 0
    # R2-B7 (B7-5): 日期归一 —— record/query 已容忍 YYYYMMDD, 本分支原样
    # 传 fromisoformat("20260908") 会 ValueError 崩 CLI
    print(
        json.dumps(
            weekly_summary(db, biz_date=_norm_date(args.date) if args.date else None),
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(_main())


__all__ = ["record", "query", "weekly_summary", "default_db_path"]
