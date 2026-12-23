"""上游池盘后刷新 → 立即发布次一交易日盘前作战清单：全泳道统一编排。

用户裁决（2026-12-12）：收盘后观察池 / 上游池刷新时，下游盘前作战清单跟着刷新，
**适用于所有股票池**。各泳道只提供「给定业务日 D，生成 D 之后首个交易日清单」的
发布函数；成功判定、dry-run、业务日解析、会话窗口日期闸、异常隔离与留痕只在本模块
实现一次，不在泳道里各写一份。

当前接入（池契约 ``pools_ui_registry`` 中「作战清单」类产物只有这两条）：

- st：``st_review``（观察池）→ ``st.next_day.publish_next_day_core``（``st_core_<T+1>``）；
  盘前 07:20 刷新重写收盘扫描后 ``preopen_pool_refresh.rebind_st_first_sign`` 同路重发；
- bc：``bc_research``（观察池）→ ``bc.next_day.publish_next_day_review``（``bc_review_<T+1>``）。

**日期闸**（``session_gate``）：只在 D 的会话窗口内发布 —— D 日 15:00 起、D 之后首个
交易日 09:15 前（``next_session.session_window``，池契约 §6 / SCH-N28 的唯一权威）。
窗口外（晚到补跑、历史 ``--date``）与日历不可核一律跳过，不放宽跨日补录截止。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

from my_trader_pkg.common.next_session import CalendarUnknown, session_window
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("intel.next_session_publish")

#: 泳道发布函数：``(cfg, D) -> 状态 dict``（至少含 ``status``）。
Publisher = Callable[[Any, date], dict[str, Any]]


def session_gate(day: date, *, now: datetime | None = None) -> tuple[date | None, dict[str, Any]]:
    """D 的会话窗口闸：窗口内返回 ``(T+1, 基础留痕)``，否则 ``(None, 跳过状态)``。"""
    try:
        window = session_window(day)
    except CalendarUnknown as exc:
        return None, {
            "ok": False,
            "status": "skip_no_session_window",
            "day": day.isoformat(),
            "reason": str(exc)[:200],
        }
    clock = now or now_cn()
    base = {"day": day.isoformat(), "target_day": window.cutoff.date().isoformat()}
    if not (window.start <= clock < window.cutoff):
        # 跨日补录窗口在次一交易日 09:15 关闭；窗口外不改写次日清单（已/将被盘前消费）。
        return None, {
            **base,
            "ok": False,
            "status": "skip_outside_session_window",
            "now": clock.isoformat(),
            "cutoff": window.cutoff.isoformat(),
        }
    return window.cutoff.date(), {**base, "generated_at": clock.isoformat()}


def _ctx_business_day(ctx: Any) -> date | None:
    raw_day = str(getattr(ctx.args, "date", "") or "").strip()
    if raw_day:
        return date(int(raw_day[:4]), int(raw_day[4:6]), int(raw_day[6:]))
    day = getattr(ctx, "heartbeat_today", None)
    return day if isinstance(day, date) else None


def attach_next_session(
    ctx: Any,
    result: dict[str, Any],
    *,
    batch: str,
    stats_key: str,
    label: str,
    publisher: Publisher,
    skip_degraded: bool,
) -> dict[str, Any]:
    """上游批结果后置：成功（按需排除降级）且非 dry-run 时发布次一交易日清单。

    清单失败或异常只记入 ``stats[stats_key]`` 与 message，不改上游批 ok/degraded。
    """
    if not result.get("ok") or getattr(ctx.args, "dry_run", False):
        return result
    if skip_degraded and result.get("degraded"):
        return result
    day: date | None = None
    try:
        day = _ctx_business_day(ctx)
        extra = (
            publisher(ctx.cfg, day)
            if day is not None
            else {"ok": False, "status": "skip_no_business_day"}
        )
    except Exception as exc:  # 次日清单失败不拖垮已完成的上游池
        logger.warning("%s 次日清单发布异常 (day=%s): %r", batch, day, exc)
        extra = {"ok": False, "status": "exception", "error": repr(exc)[:300]}
    result.setdefault("stats", {})[stats_key] = extra
    base_message = result.get("message") or f"{batch}: {result.get('reason') or ''}"
    result["message"] = f"{base_message}; {label}=" + str(
        extra.get("status") or extra.get("error") or "unknown"
    )
    return result


__all__ = ["Publisher", "attach_next_session", "session_gate"]
