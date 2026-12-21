"""降级完成后重试槽衔接的执行证明（冰川池审计 A-05，按 R3 建议裁决（已由用户采纳））。

#11650 起 ``run_batch`` 的 rc=1 在账本记「降级完成」（completed + degraded）。重试槽派发前
读主槽同调用的执行证明决定 superseded / 重跑 / 待核；本模块补两条断开的衔接：

- **bc_scan 降级完成**：旧实现用严格版收盘扫描合同（要求 ``degraded is False``）核产物，
  降级产物必抛错 ⇒ 证明恒为 unknown ⇒ 重试槽永远「主槽待核」。这里改用同一合同的
  ``allow_degraded=True`` 显式放宽（只放宽降级标记一项，全局语义不变），并把本调用心跳的
  降级类别 ``degrade_kind`` 放进证据。是否据此重跑由重试槽合同 ``retry_on_degraded``
  决定（``project_schedule_ledger.degraded_retry_proof``），证明本身只陈述事实。
- **bc_research 执行证明合同**：读本调用心跳的研究结局与当日规范报告。研究状态
  ``unavailable`` / ``invalid`` 判 failed（允许重试槽重跑）；``ok``（含 ``env_gate_closed`` /
  ``no_candidate`` 等有效空结论）与 ``source_degraded`` 判 succeeded（重试槽记 superseded）。
  bc_research **不**进入「rc=1 一律成功」集合：rc=1 必须有报告事实支撑才算完成。

另提供 :func:`capture_retry_terminal`：runner 在 transition 前把本调用心跳里的降级类别、以及
研究批终态（研究结局、报告身份、心跳时刻）抄进账本行（仿 ``capture_market_terminal``）。心跳
文件每次调用都被覆盖：19:10 研究重试槽跑过后，21:30 晚槽核主槽证明只能读账本里的这份抄录
（审计 F2）；执行证明对研究批优先读账本抄录（:func:`captured_terminal`）。
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.project_schedule import MARKET_TERMINAL_KEY, ExecutionProof
from my_trader_pkg.intel.pool_read_contract import read_close_scan_artifact
from my_trader_pkg.intel.project_pool_scan_proof import _proof_instant
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from my_trader_pkg.intel.store import read_bc_env_by_date

_LOG = logging.getLogger(__name__)

#: 研究状态 → 重试衔接（A-05 改法 3）。未列出的状态一律不可判（unknown，fail-closed）。
RESEARCH_RETRY_STATUSES = frozenset({"unavailable", "invalid"})
RESEARCH_SETTLED_STATUSES = frozenset({"ok", "source_degraded"})
#: 人工显式回滚钉住当日结论时的证明理由（独审 B-1：重试槽 / 晚槽据此记 superseded）。
PINNED_ROLLBACK_REASON = "当日报告为人工显式回滚结论"


def _degrade_kinds() -> frozenset[str]:
    from my_trader_pkg.intel.bc.scan_helpers import DEGRADE_KINDS

    return DEGRADE_KINDS


def _batch_of(runtime: Mapping[str, Any]) -> str | None:
    argv = [str(item) for item in runtime.get("argv") or ()]
    if "--batch" not in argv or argv.index("--batch") + 1 >= len(argv):
        return None
    return argv[argv.index("--batch") + 1]


#: 研究批终态抄录在账本行里的键（与 ``MARKET_TERMINAL_KEY`` 同型，不可被后继心跳覆盖）。
RESEARCH_TERMINAL_KEY = "research_terminal"
_RESEARCH_TERMINAL_FIELDS = (
    "project_invocation_id",
    "project_task_id",
    "project_slot",
    "date",
    "ts",
    "ok",
    "degraded",
    "research_outcome",
)


def capture_retry_terminal(
    record: dict[str, Any], registration: Mapping[str, Any], runtime: Mapping[str, Any]
) -> None:
    """把本调用心跳的降级类别 / 研究终态抄进账本行（不改变完成状态）。

    只认同一调用身份的心跳与受控枚举；抄录是旁证，任何异常只记日志、整段不抄（不留半份），
    账本照常 transition，执行证明随之按缺证据 fail-closed（审计 F5）。
    """
    batch = _batch_of(runtime)
    degraded = record.get("degraded") is True
    if batch is None or not (degraded or batch == "bc_research"):
        return
    try:
        data = Path(registration["runtime_env"]["MT_INTEL_DATA_DIR"])
        heartbeat = read_recorded_heartbeat(data, batch) if data.is_absolute() else None
        if not isinstance(heartbeat, Mapping) or (
            heartbeat.get("project_invocation_id") != record.get("invocation_id")
        ):
            return
        copied: dict[str, Any] = {}
        kind = heartbeat.get("degrade_kind")
        if degraded and isinstance(kind, str) and kind in _degrade_kinds():
            copied["degrade_kind"] = kind
        if batch == "bc_research":
            copied[RESEARCH_TERMINAL_KEY] = {
                key: heartbeat[key] for key in _RESEARCH_TERMINAL_FIELDS if key in heartbeat
            }
    except Exception as exc:  # 旁证抄录不得阻断账本 transition（任何异常只记日志）
        _LOG.warning("终态证据未抄入账本（执行证明将按缺证据不可判）: %r", exc)
        return
    record.update(copied)


def captured_terminal(record: Mapping[str, Any], source_batch: str) -> Any:
    """执行证明优先读的账本终态抄录；未抄录返回 ``None``（调用方回落读心跳文件）。"""
    key = {"market_data_sync": MARKET_TERMINAL_KEY, "bc_research": RESEARCH_TERMINAL_KEY}
    return record.get(key[source_batch]) if source_batch in key else None


def degraded_scan_product(
    cfg: Any, day: date, heartbeat: Mapping[str, Any], record: Mapping[str, Any]
) -> dict[str, Any]:
    """bc_scan 降级完成的同调用产物证明；产物须真带降级标记且类别可判。"""
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path, payload_hash

    kind = heartbeat.get("degrade_kind")
    if kind not in _degrade_kinds():
        raise ValueError("降级扫描心跳缺降级类别或取值非法，不能判定重试槽是否重跑")
    if record.get("degrade_kind") not in (None, kind):
        raise ValueError("账本降级类别与本调用心跳不一致")
    payload, product = read_close_scan_artifact(
        bc_pool_file_path(cfg, "bc.scan", day),
        day,
        read_bc_env_by_date(cfg.db_path, day),
        payload_hash,
        allow_degraded=True,
    )
    if payload.get("degraded") is not True:
        raise ValueError("降级完成的调用对应的扫描产物未带降级标记")
    return {**product, "degrade_kind": kind}


def research_proof(
    cfg: Any,
    day: date,
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any],
    invocation_id: str,
) -> ExecutionProof:
    """研究批同调用执行证明：心跳身份已由调用方核过，这里核结局、报告与时间归属。

    报告身份（``report_id`` + ``report_sha256``，审计 F4）与本调用结局不符 ⇒ 当日规范报告已被
    其他调用（重试槽 / 强制重研）替换：本调用结论不再是当日结论，判 failed 允许重研
    （研究入口对同扫描的有效报告直接复用，不重复调 LLM），绝不把别人的报告采成本调用的证明。
    例外（再封印）：``report_id`` 与 ``research_sha256`` 都与本调用结局相同、只有 ``report_sha256``
    不同 ⇒ 同一研究结论的再封印（人工签只改签名与统计），照常往下核对，不判 failed；结局未带
    ``research_sha256``（旧心跳）不认再封印，仍判 failed。
    例外（独审 B-1）：当前报告是人工显式回滚钉住的结论 ⇒ succeeded，重试槽 / 晚槽记 superseded，
    不得自动重研推翻人工回滚；本调用结局为 ``manual_rollback_present`` 时按复用口径核时间
    （报告生成早于本调用），不要求研究状态 ok。
    结论落定（``ok`` / ``source_degraded``）时再核所据扫描仍是当前已发布扫描（审计 F1，与
    研究入口复用判据同口径）：扫描已被同日重跑替换 ⇒ failed，晚槽据新扫描重研。池落库核对
    （审计后续 #3）排在报告身份比对之前：当前报告已写而池未落库 ⇒ failed，重试槽 / 晚槽据此
    重放池写；回滚钉住的报告不核。
    """
    from my_trader_pkg.intel.bc import research_guard
    from my_trader_pkg.intel.bc.research_guard import MANUAL_ROLLBACK_PRESENT, REUSED_REPORT
    from my_trader_pkg.intel.bc import research_report as rr

    degraded = record["returncode"] == 1
    if heartbeat.get("degraded") is not degraded:
        raise ValueError("研究终态心跳降级标记与退出码不一致")
    outcome = heartbeat.get("research_outcome")
    if not isinstance(outcome, Mapping) or outcome.get("report_path") != str(
        rr.report_path(cfg, day)
    ):
        raise ValueError("本次调用心跳未指向当日规范研究报告")
    identity = (outcome.get("report_id"), outcome.get("report_sha256"))
    if not all(isinstance(item, str) and item for item in identity):
        raise ValueError("研究结局缺报告身份（report_id / report_sha256），不能核对报告归属")
    started = _proof_instant(record.get("started_at"), "调用启动时刻")
    finished = _proof_instant(record.get("finished_at"), "调用退出时刻")
    heartbeat_at = _proof_instant(heartbeat.get("ts"), "终态心跳时刻")
    if record.get("business_cutoff") and finished > _proof_instant(
        record["business_cutoff"], "业务输出截止"
    ):
        return ExecutionProof("failed", "业务输出截止后才完成")
    if not started <= heartbeat_at <= finished:
        raise ValueError("研究终态心跳不属于本次调用")
    report = rr.load_report(cfg, day)
    evidence: dict[str, Any] = {
        "invocation_id": invocation_id,
        "returncode": record["returncode"],
        "degraded": degraded,
        "report_id": identity[0],
        "research_reason": outcome.get("reason"),
    }
    pinned = research_guard.pinned_rollback(cfg, day, report)  # 留痕不可读 ⇒ ValueError ⇒ 不可判
    # 判定次序（承重）：池落库核对先于报告身份比对。「报告已写而池未按当前报告落库 ⇒ failed」
    # 优先于身份比对之后的一切 succeeded 判定（含并行 #11737「同结论重封 ⇒ succeeded」）：
    # 同结论重封只说明报告结论未变，不说明池已落库。回滚钉住的报告不核（人工回滚不自动
    # 重放、不推翻）；降级空报告无池操作，不核。
    gaps = [] if pinned else _research_pool_gaps(cfg, day, report)  # 读库失败 ⇒ 异常 ⇒ 不可判
    if gaps:
        evidence["pool_gaps"] = gaps
        return ExecutionProof(
            "failed", "研究报告已写但池未按该报告落库：允许重试槽重放池写", evidence
        )
    resealed = False
    if (report.get("report_id"), report.get("report_sha256")) != identity:
        evidence["current_report_id"] = report.get("report_id")
        if pinned:  # B-1 钉住先行：再封印判据不得绕过人工回滚
            return ExecutionProof("succeeded", PINNED_ROLLBACK_REASON, evidence)
        if not _is_reseal(outcome, report):
            return ExecutionProof(
                "failed",
                "当日研究报告已被替换（报告编号或研究内容不同）：本调用结论不再是当日结论，允许重研",
                evidence,
            )
        evidence["current_report_sha256"] = report.get("report_sha256")
        resealed = True
    if report.get("biz_date") != day.isoformat() or report.get("degraded") is not degraded:
        raise ValueError("研究报告业务日或降级标记与本调用不一致")
    generated = _proof_instant(report.get("generated_at"), "研究报告生成时刻")
    status = report.get("research_status")
    reason = outcome.get("reason")
    if reason in {REUSED_REPORT, MANUAL_ROLLBACK_PRESENT}:
        if not generated < started or (reason == REUSED_REPORT and status != "ok"):
            raise ValueError("复用的研究报告不是本调用前已有的有效结论")
    elif not started <= generated <= heartbeat_at:
        raise ValueError("研究报告不是本次调用写出")
    evidence.update(research_status=status, generated_at=generated.isoformat())
    if reason == MANUAL_ROLLBACK_PRESENT:
        if not pinned:
            raise ValueError("本调用称回滚钉住，但当日报告已不是钉住的回滚版")
        return ExecutionProof("succeeded", PINNED_ROLLBACK_REASON, evidence)
    if status in RESEARCH_RETRY_STATUSES:
        return ExecutionProof(
            "failed", f"研究状态 {status}：本调用未得研究结论，允许重试", evidence
        )
    if status not in RESEARCH_SETTLED_STATUSES:
        raise ValueError(f"研究状态不可判: {status!r}")
    scan = research_guard.scan_publication_proof(cfg, day)  # 未发布 ⇒ ValueError ⇒ 不可判
    if not rr.report_matches_scan(
        report,
        scan_id=str(scan.get("scan_id") or ""),
        payload_hash=str(scan.get("payload_hash") or ""),
    ):
        evidence["current_scan_id"] = scan.get("scan_id")
        return ExecutionProof(
            "failed", "研究所据扫描已被同日重跑替换：须按当前已发布扫描重研", evidence
        )
    # 再封印只决定原因文本的后缀，不另设出口。池落库核对已在身份比对之前做过，
    # 对再封印路径同样生效（人工签后再封印的报告也要核池写，否则池写永不重放）。
    suffix = "；当前报告为同一结论的再封印（如人工签）" if resealed else ""
    return ExecutionProof(
        "succeeded", f"同调用研究报告已核对（研究状态 {status}）{suffix}", evidence
    )


def _is_reseal(outcome: Mapping[str, Any], report: Mapping[str, Any]) -> bool:
    """当前报告是本调用结论的再封印：报告编号与研究内容哈希都相同，只有整份哈希不同。

    ``report_id`` 含版本号与研究哈希前缀；再核完整 ``research_sha256``，研究内容一旦不同即不认。
    """
    research = outcome.get("research_sha256")
    return (
        isinstance(research, str)
        and bool(research)
        and report.get("report_id") == outcome.get("report_id")
        and report.get("research_sha256") == research
    )


def _research_pool_gaps(cfg: Any, day: date, report: Mapping[str, Any]) -> list[str]:
    """有效研究结论（``research_status=ok``）的池落库缺口；降级空报告无池操作，不核。

    与研究入口复用分支同一把尺子（``bc.research_replay.pool_gaps``）：报告已写而池事务回滚
    （``pool_write_failed``）时，复用该报告的调用不得判 succeeded（冰川池审计后续 #3）。
    """
    from my_trader_pkg.intel.bc.research_replay import pool_gaps
    from my_trader_pkg.intel.store import IntelStore

    if report.get("research_status") != "ok":
        return []
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        return pool_gaps(store, report, day)
    finally:
        store.close()


__all__ = [
    "PINNED_ROLLBACK_REASON",
    "RESEARCH_RETRY_STATUSES",
    "RESEARCH_SETTLED_STATUSES",
    "RESEARCH_TERMINAL_KEY",
    "capture_retry_terminal",
    "captured_terminal",
    "degraded_scan_product",
    "research_proof",
]
