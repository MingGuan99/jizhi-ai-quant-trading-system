"""B26 审计日报自动生成器.

从 audit_events + audit_daily_metrics 表自动生成 Markdown 格式日报，
包含：事件统计、告警趋势、Top 事件、执行质量指标、RTO 汇总。

用法：
- 按需调用 generate_daily_report()（AUD-10 勘误 2026-10-01：原「引擎定时任务调用」
  无生产接线，属文档漂移）
- 模块内无 CLI 入口（原 `python -m scripts.audit_report_generator` 指向不存在的
  scripts/ 路径）；以库函数形态被测试与工具消费
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any, Callable, Mapping

from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day

logger = logging.getLogger("hx.audit_report")


def generate_daily_report(
    trade_date: str | None = None,
    pool: Any | None = None,
    engine: Any | None = None,
    snapshot_provider: Callable[[], Mapping[str, Any]] | None = None,
) -> str:
    """生成指定交易日的审计日报（Markdown 格式）.

    Parameters
    ----------
    trade_date : str | None
        交易日 YYYY-MM-DD，None 取当天.
    pool : object | None
        SQLite 连接池，None 时走全局 get_pool().
    engine : object | None
        可选的引擎状态对象。若未显式提供 ``snapshot_provider``，将调用其
        ``snapshot()`` / ``health_snapshot()`` 方法，把运行时状态写入日报。
    snapshot_provider : callable | None
        可选的无参引擎快照函数，便于 Engine/IPC 适配层注入而不让审计模块
        依赖具体引擎实现。

    Returns
    -------
    str
        Markdown 格式日报内容.
    """
    td = trade_date or cn_trading_day().strftime("%Y-%m-%d")
    conn = _get_conn(pool)

    sections: list[str] = []
    sections.append(f"# 动态审计日报 — {td}\n")
    sections.append(f"> 生成时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}\n")

    # ── 1. 事件总览 ──────────────────────────────────────────────
    sections.append("## 1. 事件总览\n")
    try:
        # 当天 0 点到次日 0 点的 ns 范围
        day_start = _date_to_ns(td)
        day_end = day_start + 86400 * 10**9

        total_row = conn.execute(
            "SELECT COUNT(*) FROM audit_events WHERE ts_ns >= ? AND ts_ns < ?",
            (day_start, day_end),
        ).fetchone()
        total = total_row[0] if total_row else 0

        sev_rows = conn.execute(
            "SELECT severity, COUNT(*) FROM audit_events "
            "WHERE ts_ns >= ? AND ts_ns < ? GROUP BY severity",
            (day_start, day_end),
        ).fetchall()
        sev_map = {r[0]: r[1] for r in sev_rows}

        sections.append("| 指标 | 值 |\n|---|---|\n")
        sections.append(f"| 事件总数 | {total} |\n")
        sections.append(f"| INFO | {sev_map.get('INFO', 0)} |\n")
        sections.append(f"| WARN | {sev_map.get('WARN', 0)} |\n")
        sections.append(f"| ERROR | {sev_map.get('ERROR', 0)} |\n")
        sections.append(f"| CRITICAL | {sev_map.get('CRITICAL', 0)} |\n")
    except Exception as e:
        sections.append(f"*查询失败: {e}*\n")

    # ── 5.1 引擎运行快照（可选） ────────────────────────────────
    if snapshot_provider is None and engine is not None:
        for method_name in ("snapshot", "health_snapshot", "get_snapshot"):
            candidate = getattr(engine, method_name, None)
            if callable(candidate):
                snapshot_provider = candidate
                break
    if snapshot_provider is not None:
        sections.append("\n## 5.1 引擎运行快照\n")
        try:
            snapshot = snapshot_provider()
            if not isinstance(snapshot, Mapping):
                raise TypeError("snapshot_provider 必须返回 Mapping")
            sections.append("| 字段 | 值 |\n|---|---|\n")
            for key, value in snapshot.items():
                sections.append(f"| {key} | {value} |\n")
        except Exception as e:
            sections.append(f"*引擎快照查询失败: {e}*\n")

    # ── 2. 分类统计 ──────────────────────────────────────────────
    sections.append("\n## 2. 分类统计\n")
    try:
        cat_rows = conn.execute(
            "SELECT category, COUNT(*) FROM audit_events "
            "WHERE ts_ns >= ? AND ts_ns < ? GROUP BY category ORDER BY COUNT(*) DESC",
            (day_start, day_end),
        ).fetchall()
        if cat_rows:
            sections.append("| Category | 事件数 |\n|---|---|\n")
            for r in cat_rows:
                sections.append(f"| {r[0]} | {r[1]} |\n")
        else:
            sections.append("*当日无事件*\n")
    except Exception as e:
        sections.append(f"*查询失败: {e}*\n")

    # ── 3. Top 告警事件 ──────────────────────────────────────────
    sections.append("\n## 3. Top 告警事件（ERROR/CRITICAL）\n")
    try:
        top_rows = conn.execute(
            "SELECT event, category, severity, COUNT(*) as cnt FROM audit_events "
            "WHERE ts_ns >= ? AND ts_ns < ? AND severity IN ('ERROR', 'CRITICAL') "
            "GROUP BY event, category, severity ORDER BY cnt DESC LIMIT 10",
            (day_start, day_end),
        ).fetchall()
        if top_rows:
            sections.append("| 事件 | Category | Severity | 次数 |\n|---|---|---|---|\n")
            for r in top_rows:
                sections.append(f"| {r[0]} | {r[1]} | {r[2]} | {r[3]} |\n")
        else:
            sections.append("*当日无 ERROR/CRITICAL 事件* ✅\n")
    except Exception as e:
        sections.append(f"*查询失败: {e}*\n")

    # ── 4. 执行质量指标 ──────────────────────────────────────────
    sections.append("\n## 4. 执行质量指标\n")
    try:
        metrics_rows = conn.execute(
            "SELECT category, cancel_rate, slippage_ewma_bps, "
            "reconcile_mismatch_count, guard_breach_count "
            "FROM audit_daily_metrics WHERE trade_date = ?",
            (td,),
        ).fetchall()
        if metrics_rows:
            sections.append(
                "| Category | 撤单率 | 滑点EWMA(bps) | 对账偏差 | 风控触发 |\n"
                "|---|---|---|---|---|\n"
            )
            for r in metrics_rows:
                sections.append(f"| {r[0]} | {r[1]:.4f} | {r[2]:.2f} | {r[3]} | {r[4]} |\n")
        else:
            sections.append("*当日无执行质量数据*\n")
    except Exception as e:
        sections.append(f"*查询失败: {e}*\n")

    # ── 5. 健康评估 ──────────────────────────────────────────────
    sections.append("\n## 5. 健康评估\n")
    critical_count = sev_map.get("CRITICAL", 0) if "sev_map" in dir() else 0
    error_count = sev_map.get("ERROR", 0) if "sev_map" in dir() else 0
    if critical_count > 0:
        sections.append(f"⚠️ **当日有 {critical_count} 条 CRITICAL 事件，需人工复核。**\n")
    elif error_count > 10:
        sections.append(f"⚡ 当日 ERROR 事件较多（{error_count} 条），建议排查。\n")
    else:
        sections.append("✅ 系统运行正常，无重大异常。\n")

    return "".join(sections)


# ── 内部工具 ─────────────────────────────────────────────────────────────────


def _get_conn(pool: Any | None = None) -> Any:
    if pool is not None:
        return pool.get()
    from my_trader_pkg.engine.persistence import get_pool

    return get_pool().get()


def _date_to_ns(date_str: str) -> int:
    """将中国民用日 ``YYYY-MM-DD`` 转为该日零点的纳秒时间戳。

    审计事件的 ``ts_ns`` 是 Unix 时间戳，日归属必须以 A 股 ``CN_TZ`` 为准；
    旧实现按 UTC 零点切日，在 UTC+8 主机上会把 00:00–07:59 的事件归到前一日。
    """
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    return int(dt.timestamp() * 1e9)


__all__ = ["generate_daily_report"]
