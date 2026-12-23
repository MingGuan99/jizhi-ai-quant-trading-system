"""冰川观察池收盘后刷新即生成**下一交易日**盘前作战清单（2026-12-12 用户裁决）。

SPEC 20261130 §5.1/§12.3：D 日 17:40 ``bc_research`` 刷新 ``bc.watch`` → T+1 日 08:20
``bc_review`` 消费。用户裁决「上游池刷新，下游作战清单跟着刷新，适用所有股票池」，
编排统一走 :mod:`my_trader_pkg.intel.next_session_publish`；本模块只提供 bc 的发布函数：
以**同一来源**（active ``bc.watch`` + D 日研究报告）跑既有只读 ``run_bc_review(T+1)``。

- 清单写 ``bc_review_<T+1>.json``，不回写池；当日 ``bc_review_<D>.json`` 不动 ——
  它消费 D-1 研究，已在 D 日 09:25 被使用；
- T+1 08:20 正式 ``bc_review`` 照常重跑：内容不同按 ``version_archive`` 先归档晚间版
  再替换（C1 快照不可变），相同则幂等；隔夜风险面以 08:20 版为准；
- 日期闸与失败边界见 ``next_session_publish``（窗口外跳过；失败不拖垮观察池）。
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Callable

from my_trader_pkg.intel.next_session_publish import attach_next_session, session_gate

ReviewRunner = Callable[..., dict[str, Any]]


def with_next_day_review(ctx: Any, result: dict[str, Any]) -> dict[str, Any]:
    """``bc_research`` 结果后置：成功且非 dry-run 时立刻生成次一交易日作战清单。"""
    return attach_next_session(
        ctx,
        result,
        batch="bc_research",
        stats_key="next_day_review",
        label="次日作战清单",
        publisher=publish_next_day_review,
        skip_degraded=False,  # 研究降级（如二签待定）同样改了 watch；清单自带降级标注
    )


def publish_next_day_review(
    cfg: Any,
    day: date,
    *,
    runner: ReviewRunner | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """``day`` 观察池刷新后，按同一来源生成 ``day`` 之后首个交易日的作战清单。"""
    target, base = session_gate(day, now=now)
    if target is None:
        return base
    if runner is None:
        from my_trader_pkg.intel.bc.review import run_bc_review

        runner = run_bc_review
    result = runner(cfg, today=target)
    raw_stats = result.get("stats")
    stats: dict[str, Any] = raw_stats if isinstance(raw_stats, dict) else {}
    status = (
        "review_failed"
        if not result.get("ok")
        else "published_degraded"
        if result.get("degraded")
        else "published"
    )
    return {
        **base,
        "ok": bool(result.get("ok")),
        "status": status,
        "rows_n": stats.get("rows_n"),
        "source_kind": stats.get("source_kind"),
        "path": str(stats.get("path") or ""),
        "archived_previous": str(stats.get("archived_previous") or ""),
        "message": str(result.get("message") or "")[:300],
    }


__all__ = ["publish_next_day_review", "with_next_day_review"]
