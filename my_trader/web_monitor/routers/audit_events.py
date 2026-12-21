"""B24 审计事件查询 REST API.

提供审计事件的分页查询、过滤、聚合统计接口，
供前端审计面板和报告生成器消费。

端点：
- GET /api/audit/events      分页查询事件（支持 category/severity/时间范围过滤）
- GET /api/audit/stats       聚合统计（按 category/severity 分组计数）
- GET /api/audit/metrics     查询 audit_daily_metrics 表
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from web_monitor.public_error import internal_http

try:
    from ..auth import User, require_admin_or_open_read
except ImportError:
    from web_monitor.auth import User, require_admin_or_open_read

logger = logging.getLogger("hx.audit_api")

audit_router = APIRouter(prefix="/api/audit", tags=["audit"])


# ── 响应模型（response_model_debt 清偿 2026-10-18 B-2 批）────────────────────
# 逐站按处理器真实返回键集建模；行结构逐列对齐 persistence.py 的 audit_events /
# audit_daily_metrics DDL（两表所有列均 NOT NULL，故无 nullable 行字段）。


class AuditEventRowOut(BaseModel):
    """来源：audit_events 表行（9 列）。"""

    seq: int
    ts_ns: int
    process: str
    trace_id: str
    category: str
    event: str
    severity: str
    payload: str = Field(description="审计载荷 JSON 文本（写入侧序列化结果）")
    created_at_ms: int


class AuditEventsOut(BaseModel):
    """来源：GET /api/audit/events（4 键，分页查询）。"""

    total: int
    limit: int
    offset: int
    events: list[AuditEventRowOut]


class AuditStatsOut(BaseModel):
    """来源：GET /api/audit/stats（4 键，聚合计数）。"""

    hours: int
    total: int
    by_category: dict[str, int]
    by_severity: dict[str, int]


class AuditMetricRowOut(BaseModel):
    """来源：audit_daily_metrics 表行（11 列）。"""

    trade_date: str
    category: str
    event_count: int
    warn_count: int
    error_count: int
    critical_count: int
    cancel_rate: float
    slippage_ewma_bps: float
    reconcile_mismatch_count: int
    guard_breach_count: int
    updated_at_ms: int


class AuditMetricsOut(BaseModel):
    """来源：GET /api/audit/metrics（3 键，上限 1000 行）。"""

    count: int
    metrics: list[AuditMetricRowOut]
    limit: int


def _get_conn() -> Any:
    """获取 SQLite 连接（延迟导入，fail-safe）."""
    from my_trader_pkg.engine.persistence import get_pool

    return get_pool().get()


# ── GET /api/audit/events ────────────────────────────────────────────────────


@audit_router.get("/events", response_model=AuditEventsOut)
async def query_audit_events(
    category: str | None = Query(None, description="按 category 过滤"),
    severity: str | None = Query(None, description="按 severity 过滤"),
    event: str | None = Query(None, description="按 event 名称过滤"),
    start_ts: int | None = Query(None, description="起始时间戳(ns)"),
    end_ts: int | None = Query(None, description="结束时间戳(ns)"),
    limit: int = Query(50, ge=1, le=500, description="每页条数"),
    offset: int = Query(0, ge=0, description="偏移量"),
    user: User = Depends(require_admin_or_open_read),
) -> dict[str, Any]:
    """分页查询审计事件.

    J4-05 (2026-09-22): COUNT(*) + 分页双查询同步 SQLite 直跑事件循环
    (D-9 家族漏网文件) —— 下沉工作线程, 不再冻结事件循环。
    B8-05 (2026-10-25): payload 列是审计原文（订单参数/IP/操作者），
    收敛到 require_admin_or_open_read —— 开发无鉴权姿态放行不变，
    鉴权开启时 admin-only（events/stats/metrics 三端点同批）。
    """

    def _query() -> dict[str, Any]:
        conn = _get_conn()
        conditions: list[str] = []
        params: list[Any] = []

        if category:
            conditions.append("category = ?")
            params.append(category)
        if severity:
            conditions.append("severity = ?")
            params.append(severity)
        if event:
            conditions.append("event = ?")
            params.append(event)
        if start_ts is not None:
            conditions.append("ts_ns >= ?")
            params.append(start_ts)
        if end_ts is not None:
            conditions.append("ts_ns <= ?")
            params.append(end_ts)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        # 总数
        count_row = conn.execute(f"SELECT COUNT(*) FROM audit_events {where}", params).fetchone()
        total = count_row[0] if count_row else 0

        # 分页数据
        rows = conn.execute(
            f"SELECT seq, ts_ns, process, trace_id, category, event, severity, payload, created_at_ms "
            f"FROM audit_events {where} ORDER BY seq DESC LIMIT ? OFFSET ?",
            [*params, limit, offset],
        ).fetchall()

        events = [
            {
                "seq": r[0],
                "ts_ns": r[1],
                "process": r[2],
                "trace_id": r[3],
                "category": r[4],
                "event": r[5],
                "severity": r[6],
                "payload": r[7],
                "created_at_ms": r[8],
            }
            for r in rows
        ]

        return {"total": total, "limit": limit, "offset": offset, "events": events}

    try:
        return await asyncio.to_thread(_query)
    except Exception as e:
        logger.warning("audit events query failed: %s", e)
        raise internal_http(500, "audit_query_failed", e, logger) from e


# ── GET /api/audit/stats ─────────────────────────────────────────────────────


@audit_router.get("/stats", response_model=AuditStatsOut)
async def audit_stats(
    hours: int = Query(24, ge=1, le=720, description="统计最近 N 小时"),
    user: User = Depends(require_admin_or_open_read),
) -> dict[str, Any]:
    """按 category/severity 聚合统计 (J4-05: 同 events, 下沉工作线程)."""

    def _stats() -> dict[str, Any]:
        conn = _get_conn()
        cutoff_ns = (time.time() - hours * 3600) * 1e9

        # 按 category 统计
        cat_rows = conn.execute(
            "SELECT category, COUNT(*) as cnt FROM audit_events "
            "WHERE ts_ns >= ? GROUP BY category ORDER BY cnt DESC",
            (int(cutoff_ns),),
        ).fetchall()

        # 按 severity 统计
        sev_rows = conn.execute(
            "SELECT severity, COUNT(*) as cnt FROM audit_events "
            "WHERE ts_ns >= ? GROUP BY severity ORDER BY cnt DESC",
            (int(cutoff_ns),),
        ).fetchall()

        # 总数
        total_row = conn.execute(
            "SELECT COUNT(*) FROM audit_events WHERE ts_ns >= ?",
            (int(cutoff_ns),),
        ).fetchone()

        return {
            "hours": hours,
            "total": total_row[0] if total_row else 0,
            "by_category": {r[0]: r[1] for r in cat_rows},
            "by_severity": {r[0]: r[1] for r in sev_rows},
        }

    try:
        return await asyncio.to_thread(_stats)
    except Exception as e:
        logger.warning("audit stats query failed: %s", e)
        raise internal_http(500, "audit_query_failed", e, logger) from e


# ── GET /api/audit/metrics ───────────────────────────────────────────────────


@audit_router.get("/metrics", response_model=AuditMetricsOut)
async def audit_metrics(
    trade_date: str | None = Query(None, description="交易日 YYYY-MM-DD"),
    category: str | None = Query(None, description="按 category 过滤"),
    user: User = Depends(require_admin_or_open_read),
) -> dict[str, Any]:
    """查询 audit_daily_metrics 聚合指标 (J4-05: 同 events, 下沉工作线程)."""

    def _metrics() -> dict[str, Any]:
        conn = _get_conn()
        conditions: list[str] = []
        params: list[Any] = []

        if trade_date:
            conditions.append("trade_date = ?")
            params.append(trade_date)
        if category:
            conditions.append("category = ?")
            params.append(category)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        # P3 修复 (2026-08-16): 全表无界返回随历史增长, 钳上界。
        limit = 1000
        rows = conn.execute(
            f"SELECT trade_date, category, event_count, warn_count, error_count, "
            f"critical_count, cancel_rate, slippage_ewma_bps, "
            f"reconcile_mismatch_count, guard_breach_count, updated_at_ms "
            f"FROM audit_daily_metrics {where} ORDER BY trade_date DESC, category LIMIT ?",
            [*params, limit],
        ).fetchall()

        metrics = [
            {
                "trade_date": r[0],
                "category": r[1],
                "event_count": r[2],
                "warn_count": r[3],
                "error_count": r[4],
                "critical_count": r[5],
                "cancel_rate": r[6],
                "slippage_ewma_bps": r[7],
                "reconcile_mismatch_count": r[8],
                "guard_breach_count": r[9],
                "updated_at_ms": r[10],
            }
            for r in rows
        ]

        return {"count": len(metrics), "metrics": metrics, "limit": limit}

    try:
        return await asyncio.to_thread(_metrics)
    except Exception as e:
        logger.warning("audit metrics query failed: %s", e)
        raise internal_http(500, "audit_query_failed", e, logger) from e
