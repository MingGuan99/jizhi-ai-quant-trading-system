"""当日涨停池「健康行就绪」唯一判据（冰川池审计 B-02 步骤 4，按 R14 建议裁决（已由用户采纳））。

同一判据两处使用，禁第二实现：

1. 扫描批派发就绪（:func:`scan_zt_pool_gate`）：只闸 ``bc_scan``（含 ``bc_scan_retry``，
   readiness 已归一为 ``bc_scan``），只在「当日涨停池健康行就绪（任意来源）」或「已过 16:50
   兜底」时放行；此前 16:35 不核涨停池，afterclose 迟到或被杀的日子扫描必然走
   ``zt_document_missing`` 降级。

   ``st_scan`` **不闸**（独立审计 F2 裁决）：工单 B-02 步骤 4 在 bc 语境下；st_scan 若纳入，
   涨停池未就绪日会被推迟过 16:45，而下游 ``market_state``（catchup_deadline 16:45、无补跑）
   届时读到的是前一日的 stale ``st_env``。st_scan 缺涨停池时照旧在批内按降级留痕。
2. ``zt_pool_refresh`` 当日腿「已采即跳过」（``run_batch._run_zt_pool_backfill_with_heal``）。

健康行就绪 = 库内有当日涨停池**文档** 且 有 ``zt_pool`` ``ok=1`` 健康行，``run_kind`` 不限
（afterclose 首采与 zt_pool_refresh 补采的 ``backfill`` 行同等有效）。两条纪律：

- 只认文档表：行情包复算的涨停行不能顶包文档就绪（与 ``bc.scan_helpers.scan_source_gate``
  的 ``zt_documents`` 同口径）；
- 只认 ``ok=1``：补采空返回由 ``backfill.run_backfill`` 记 ``ok=0``，不会被当成「当日无涨停」
  放行；``ok=1`` 却零文档同样不算就绪。

16:50 兜底：zt_pool_refresh 末个当日补采槽 16:20（单槽 300+60 秒）之后再等只会把扫描拖过
研究批窗口；过点即按原业务入口闸照常派发（降级由扫描批内照实留痕）。

交易日涨停池真为 0 家时**不算就绪**：此时既无文档、补采空返回也只记 ``ok=0``，扫描一律等到
16:50 兜底放行。等待有上限（16:50），换来的是不许把空返回当「当日无涨停」放行（工单禁止项）。
"""

from __future__ import annotations

from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Protocol

from my_trader_pkg.common.project_schedule_readiness import DispatchGate
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn

ZT_POOL_SOURCE = "zt_pool"
#: 扫描批等待涨停池的兜底时刻（北京时间）。
SCAN_ZT_FALLBACK_AT = time(16, 50)
#: 派发前须核当日涨停池健康行的扫描批（只 bc；st_scan 不闸的原因见模块注释）。
ZT_GATED_SCAN_BATCHES = frozenset({"bc_scan"})


class ZtPoolStore(Protocol):
    """判据只读两类事实；``IntelStore`` 与测试替身同协议。"""

    def zt_pool_rows(self, biz_date: date) -> list[dict[str, Any]]: ...

    def source_health_for(self, biz_date: date | str) -> list[dict[str, Any]]: ...


def zt_pool_readiness_facts(store: ZtPoolStore, day: date) -> dict[str, Any]:
    """当日涨停池事实与就绪结论：``{document_n, ok_run_kinds, ready}``。"""
    document_n = len(store.zt_pool_rows(day))
    ok_run_kinds = sorted(
        {
            str(row.get("run_kind") or "")
            for row in store.source_health_for(day)
            if str(row.get("source_id")) == ZT_POOL_SOURCE and bool(row.get("ok"))
        }
    )
    return {
        "document_n": document_n,
        "ok_run_kinds": ok_run_kinds,
        "ready": document_n > 0 and bool(ok_run_kinds),
    }


def zt_pool_ready(store: ZtPoolStore, day: date) -> bool:
    """当日涨停池健康行就绪（任意来源）。"""
    return bool(zt_pool_readiness_facts(store, day)["ready"])


def scan_zt_pool_gate(
    batch: str, db_path: Path | str, day: date, now: datetime, evidence: dict[str, Any]
) -> DispatchGate | None:
    """扫描批派发前的涨停池闸：放行返回 ``None``，未就绪返回 ``waiting``。

    事实与结论写入 ``evidence["zt_pool"]``（``status`` = ready / fallback / waiting）。
    ``waiting`` 的 ``input_expires_at`` 设为 16:50：派发器缓存的未就绪结论到兜底时刻即失效，
    不因库文件未变而错过兜底放行。库不可读时异常冒泡，由 readiness 统一记 waiting。
    """
    if batch not in ZT_GATED_SCAN_BATCHES:
        return None
    from my_trader_pkg.intel.store import IntelStore

    store = IntelStore.open_read_only(db_path)
    try:
        facts = zt_pool_readiness_facts(store, day)
    finally:
        store.close()
    fallback = datetime.combine(day, SCAN_ZT_FALLBACK_AT, tzinfo=CN_TZ)
    record = {**facts, "fallback_at": fallback.isoformat()}
    evidence["zt_pool"] = record
    if facts["ready"]:
        record["status"] = "ready"
        return None
    if as_cn(now) >= fallback:
        record["status"] = "fallback"
        return None
    record["status"] = "waiting"
    reason = (
        f"当日涨停池健康行未就绪（文档 {facts['document_n']} 条，ok=1 健康行来源 "
        f"{facts['ok_run_kinds'] or '无'}），等待补采或 {SCAN_ZT_FALLBACK_AT:%H:%M} 兜底"
    )
    return DispatchGate("waiting", reason, evidence, input_expires_at=fallback)


__all__ = [
    "SCAN_ZT_FALLBACK_AT",
    "ZT_GATED_SCAN_BATCHES",
    "ZT_POOL_SOURCE",
    "ZtPoolStore",
    "scan_zt_pool_gate",
    "zt_pool_readiness_facts",
    "zt_pool_ready",
]
