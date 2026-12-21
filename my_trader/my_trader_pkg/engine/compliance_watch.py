"""R6-02：程序化交易合规报备自检接线（把孤儿 ``ComplianceFilingManager`` 接进运行时）。

背景（第六轮缺口复核 R6-02）
-------------------------------------------------
``risk/compliance_filing.py`` 的 ``ComplianceFilingManager`` 已实现
``startup_check`` / ``check_reminders`` / ``get_filings``，但生产启动链零调用——
「本终端是否已向交易所报备、报备是否临期/过期」从未在启动或运行期被检查。

本模块提供**可测的接线编排**（不改 ``compliance_filing.py`` 本体）：

- :func:`classify_blocking`：把报备记录分类为「阻断级问题」（未报备 / 已过期 /
  到期日格式异常）与「非阻断提醒」（即将到期）。
- :func:`run_startup_compliance_check`：引擎启动时执行一次；默认**非阻断**
  （dry-run/dev 终端无报备不应起不来），仅告警；``HX_COMPLIANCE_FILING_ENFORCE=1``
  且存在阻断级问题时 ``fail-closed`` 抛 :class:`ComplianceFilingBlocked`。
- :func:`compliance_reminder_loop`：周期任务，运行期持续巡检并对阻断级问题告警。

告警出口以 ``emit(category, message)`` 回调注入（解耦 ``alert_notifier``，便于测试）；
引擎侧接线传入真实告警发射器。所有对外部单例/环境的读取都可被 monkeypatch。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import date
from typing import Any

from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.env_utils import env_bool
from my_trader_pkg.risk.compliance_filing import get_compliance_filing_manager

logger = logging.getLogger("hx.compliance_watch")

#: 告警发射回调签名：``emit(category, message)``。
EmitFn = Callable[[str, str], None]


class ComplianceFilingBlocked(RuntimeError):
    """``HX_COMPLIANCE_FILING_ENFORCE=1`` 且报备缺失/过期时 fail-closed。"""


def _enforce_enabled() -> bool:
    """是否启用 fail-closed（默认关：dry-run/dev 终端无报备不应阻断启动）。"""
    return env_bool("HX_COMPLIANCE_FILING_ENFORCE", False)


def classify_blocking(filings: list[Any], *, today: date | None = None) -> list[str]:
    """把报备记录分类为**阻断级问题**（未报备 / 已过期 / 到期日非法）。

    与 ``ComplianceFilingManager.check_reminders`` 的区别：后者返回含「即将到期」的
    混合提醒串；本函数只挑**必须处置**的硬问题，供 enforce 闸与运行期告警使用。
    无任何记录时视为阻断级（终端完全未报备）。
    """
    ref_day = today or cn_trading_day()
    blocking: list[str] = []
    if not filings:
        blocking.append("未配置任何程序化交易报备记录（沪深《程序化交易管理实施细则》要求先报备）")
        return blocking
    for r in filings:
        status = getattr(r, "filing_status", "")
        exchange = getattr(r, "exchange", "")
        software = getattr(r, "software_name", "")
        if status == "NOT_FILED":
            blocking.append(f"待报备: {exchange} {software} 尚未完成报备")
        elif status == "FILED":
            due = getattr(r, "renewal_due_date", "") or ""
            if due:
                try:
                    if (date.fromisoformat(due) - ref_day).days <= 0:
                        blocking.append(
                            f"报备已过期: {exchange} {software} 到期日 {due}，需立即更新"
                        )
                except ValueError:
                    blocking.append(f"报备到期日格式异常: {exchange} renewal_due_date={due}")
    return blocking


def run_startup_compliance_check(*, emit: EmitFn | None = None) -> dict[str, Any]:
    """引擎启动时执行一次合规报备自检。

    步骤：① 调既有 ``startup_check()``（记录告警日志，复用权威实现）；
    ② ``check_reminders()`` 取全量提醒；③ ``classify_blocking`` 取阻断级问题；
    ④ 阻断级问题经 ``emit`` 告警；⑤ ``HX_COMPLIANCE_FILING_ENFORCE=1`` 且有阻断级
    问题时 fail-closed 抛 :class:`ComplianceFilingBlocked`。

    Returns
    -------
    dict
        ``{"reminders": [...], "blocking": [...], "enforced": bool}``——供调用方留痕/断言。
    """
    mgr = get_compliance_filing_manager()
    mgr.startup_check()  # 复用权威实现：记录 warning/info 日志
    reminders = list(mgr.check_reminders())
    blocking = classify_blocking(mgr.get_filings())
    enforced = _enforce_enabled()
    if blocking and emit is not None:
        for msg in blocking:
            emit("compliance_filing", msg)
    logger.info(
        "合规报备自检: reminders=%d blocking=%d enforced=%s",
        len(reminders),
        len(blocking),
        enforced,
    )
    if enforced and blocking:
        raise ComplianceFilingBlocked("; ".join(blocking))
    return {"reminders": reminders, "blocking": blocking, "enforced": enforced}


async def compliance_reminder_loop(
    *,
    interval_seconds: float = 3600.0,
    emit: EmitFn | None = None,
    stop_event: asyncio.Event | None = None,
    initial_blocking: list[str] | None = None,
) -> None:
    """运行期周期巡检报备状态，对**新增**阻断级问题告警（状态迁移告警）。

    与 ``run_startup_compliance_check`` 不同：运行期**只告警不阻断**（不能因报备临期
    把已运行的引擎掀翻）；enforce 语义只在启动闸生效。异常吞掉记 warning，绝不掀循环。
    ``stop_event`` 供测试/优雅停机注入。

    告警节流（2026-09-21 独立审计修复）：同一 blocking 条目**只在首次出现时 emit**，
    不再每小时重复轰炸（恒红告警会淹没真告警——AlertNotifier 的 dedup 窗仅 300s，
    拦不住 3600s 周期的重复条目）；条目消失后从已发集移除（复发可再报）。
    ``initial_blocking`` 传启动自检已 emit 过的条目（避免启动 + 首轮双发）。
    """
    emitted: set[str] = set(initial_blocking or [])
    while True:
        try:
            mgr = get_compliance_filing_manager()
            blocking = classify_blocking(mgr.get_filings())
            if emit is not None:
                for msg in blocking:
                    if msg not in emitted:
                        emitted.add(msg)
                        emit("compliance_filing", msg)
                emitted &= set(blocking)
        except Exception:  # 巡检失败不得掀翻引擎（BLE001 已在 ruff ignore 列表）
            logger.warning("compliance_reminder_loop 巡检异常（非致命）", exc_info=True)
        if stop_event is not None and stop_event.is_set():
            return
        try:
            await asyncio.wait_for(
                stop_event.wait() if stop_event is not None else asyncio.sleep(interval_seconds),
                timeout=interval_seconds,
            )
        except TimeoutError:
            logger.debug("compliance_reminder_loop 周期到点，继续巡检")
        if stop_event is not None and stop_event.is_set():
            return


__all__ = [
    "ComplianceFilingBlocked",
    "classify_blocking",
    "compliance_reminder_loop",
    "run_startup_compliance_check",
]
