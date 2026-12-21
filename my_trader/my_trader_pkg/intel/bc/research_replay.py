"""bc.watch 研究批的池写：按报告落库、核对「池已按报告落库」与池写重放。

自 ``bc.research`` 外置（该文件已到大文件棘轮上限）。背景（冰川池审计 20261203 后续 #3）：
研究批先写报告（事实）再在同一事务里写池与准入台账；池事务回滚返回 ``pool_write_failed``
（报告保留）。此前 19:10 重试槽进入研究入口，同扫描、``status=ok`` 的报告走复用分支直接返回，
池写永远不再执行，执行证明却判 succeeded。本模块给复用分支与执行证明同一把尺子：

- :func:`gap_items` / :func:`pool_gaps`：报告应落的池操作是否已按**该版**（``report_rev`` +
  ``research_sha256``）落库；同时核本版应撤回的上一版准入 / 拒绝是否已撤回；
- :func:`replay_pool_write`：不调 LLM、不改报告，持写锁复核报告基线后只补缺口（与研究批
  同一事务、同一写入口 :func:`apply_pool_op`）；
- :func:`reuse_pool_outcome`：研究入口复用分支的核对 + 重放与失败原因码。

报告是已写事实，池操作全部可由报告条目重建：两签结论与准入状态在条目里；证据哈希即首签
``input_sha256``；入池参考价按研究批同口径取在册假设 ``plan_json.entry_ref``。人工签码不动
（D-03），失败形态码（条目无效 / 第二签不可用）只并入准入保留集（审计 Y2），与研究批一致。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Mapping

from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.bc import hypotheses as bch
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import research_guard as guard
from my_trader_pkg.intel.bc import research_pack as pack
from my_trader_pkg.intel.bc import research_report as rr
from my_trader_pkg.intel.bc.watch_exits import EXIT_SUPERSEDED

logger = logging.getLogger("intel.bc.research_replay")

#: 研究批准入成功的台账理由（研究批与重放同一常量）
WATCH_ADMIT = "watch_admit"
#: 本版落库时须按版撤回上一版的报告结局：完整研究（``ok``）与有效空结论（``no_candidate``）；
#: 环境闸关闭 / 扫描降级不撤回（SPEC §9.4，研究批同口径）
SUPERSEDE_REASONS: frozenset[str] = frozenset({"ok", "no_candidate"})
#: 条目里的第一签研究字段（与 ``research_pack.base_entry`` 同源），重建池载荷用
_VERDICT_KEYS = ("decision", "confidence", "dims", "analog", "data_quality", "risk_flags", "plan")


def entry_of(report: Mapping[str, Any], code: str) -> dict[str, Any] | None:
    """报告里该码的条目（无则 ``None``）。"""
    for entry in report.get("entries") or []:
        if isinstance(entry, dict) and entry.get("code") == code:
            return entry
    return None


def pool_plan(report: Mapping[str, Any]) -> dict[str, Any]:
    """由已写报告重建研究批的池操作：``ops`` / ``human`` / ``held`` / ``supersede``。

    - 准入：条目 ``admission_state=active`` 且当前第二签是模型 ``approve``；
    - 拒绝：条目 ``admission_state=rejected``（机械闸 / 模型否决 / 模型第二签否决），理由取
      ``admission_reason``；
    - 人工签码（生效人工签）不产操作、并入保留集；失败形态码并入准入保留集。
    """
    human = guard.human_signed_codes(report)
    ops: list[dict[str, Any]] = []
    held: set[str] = set()
    for entry in report.get("entries") or []:
        code = str(entry.get("code") or "") if isinstance(entry, Mapping) else ""
        if not code or code in human:
            continue
        second = entry.get("second_sign")
        second = second if isinstance(second, Mapping) else {}
        by_model = second.get("source") == "model"
        if entry.get("status") == "research_invalid" or (
            by_model and second.get("reason") in guard.SECOND_SIGN_FAILURES
        ):
            held.add(code)
        state = entry.get("admission_state")
        if state == "active" and by_model and second.get("decision") == "approve":
            verdict = {key: entry.get(key) for key in _VERDICT_KEYS}
            ops.append(
                {"code": code, "decision": "admitted", "reason": WATCH_ADMIT, "verdict": verdict}
            )
        elif state == "rejected" and entry.get("admission_reason"):
            ops.append(
                {"code": code, "decision": "rejected", "reason": str(entry["admission_reason"])}
            )
    return {
        "ops": ops,
        "human": human,
        "held": held,
        "supersede": report.get("reason") in SUPERSEDE_REASONS,
    }


def _payload_doc(raw: Any) -> Mapping[str, Any]:
    if isinstance(raw, Mapping):
        return raw
    try:
        doc = json.loads(raw) if isinstance(raw, str) else None
    except ValueError:
        doc = None
    return doc if isinstance(doc, Mapping) else {}


def _same_version(doc: Mapping[str, Any], report: Mapping[str, Any]) -> bool:
    return doc.get("report_rev") == report.get("rev") and doc.get("research_sha256") == report.get(
        "research_sha256"
    )


def _pool_row_state(row: Any, report: Mapping[str, Any], hypothesis_id: str) -> str:
    """准入码池行相对本版的状态（与 ``watch_sign._repeat_approve_action`` 同口径）。

    ``later``：落库之后的后续事实，不动池行——更新一期占着该码（入池日晚于本报告使用日），
    或本周期行已退出（签后机械退出 / 人工退出等，同日重研撤回除外）；``landed``：本周期在册
    且带本版身份；``missing``：无行、旧周期残留（别日假设、入池日不晚于本报告使用日）、本周期
    被同日重研撤回（``research_superseded``）或本周期在册但身份非本版——须按本版写池行。
    """
    if not isinstance(row, Mapping):
        return "missing"
    use = str(report.get("use_date") or "")
    if use and str(row.get("entered_at") or "") > use:
        return "later"
    if row.get("hypothesis_id") != hypothesis_id:
        return "missing"
    if row.get("exited_at"):
        return "missing" if row.get("exit_reason") == EXIT_SUPERSEDED else "later"
    return "landed" if _same_version(_payload_doc(row.get("payload")), report) else "missing"


def _admission_log(store: Any, biz_date: _dt.date) -> dict[tuple[str, str], Mapping[str, Any]]:
    return {
        (str(row.get("code") or ""), str(row.get("decision") or "")): _payload_doc(
            row.get("payload")
        )
        for row in store.admission_rows(biz_date, "bc_watch") or []
    }


def gap_items(
    store: Any, report: Mapping[str, Any], biz_date: _dt.date
) -> list[tuple[str, str, str]]:
    """池与准入台账相对已写报告的缺口 ``(决定, 码, 缺什么)``；空列表 = 已按该版落库。

    缺什么：``admission``（台账无本版行）、``pool``（准入码池行 :func:`_pool_row_state` 为
    ``missing``）、``not_superseded``（上一版的准入 / 拒绝行本版应撤回而未撤回）。只认本版身份
    （``report_rev`` + ``research_sha256``，人工签只重封 ``report_sha256``，不误判）。读库失败
    由调用方按不可判处理，本函数不吞异常。
    """
    plan = pool_plan(report)
    log = _admission_log(store, biz_date)
    gaps: list[tuple[str, str, str]] = []
    for op in plan["ops"]:
        code, decision = op["code"], op["decision"]
        if not _same_version(log.get((code, decision)) or {}, report):
            gaps.append((decision, code, "admission"))
        if decision == "admitted":
            row = store.bc_pool_entry(code, "watch")
            if _pool_row_state(row, report, bch.make_hypothesis_id(biz_date, code)) == "missing":
                gaps.append((decision, code, "pool"))
    if plan["supersede"]:
        kept = {
            decision: {op["code"] for op in plan["ops"] if op["decision"] == decision}
            | plan["human"]
            for decision in ("admitted", "rejected")
        }
        kept["admitted"] |= plan["held"]
        for (code, decision), doc in sorted(log.items()):
            if decision in kept and code not in kept[decision] and not _same_version(doc, report):
                gaps.append((decision, code, "not_superseded"))
    return gaps


def pool_gaps(store: Any, report: Mapping[str, Any], biz_date: _dt.date) -> list[str]:
    """:func:`gap_items` 的展示形态 ``<决定>:<码>:<缺什么>``（执行证明证据与日志用）。"""
    return [":".join(item) for item in gap_items(store, report, biz_date)]


def replay_pool_write(
    store: Any,
    report: Mapping[str, Any],
    *,
    cfg: Any,
    expected_report_sha256: str,
    primary: Mapping[str, Any],
    biz_date: _dt.date,
    use_date: _dt.date,
    params: bcparams.BcParams,
) -> list[str]:
    """按已写报告重放池写（不调 LLM、不改报告），返回本次补齐的缺口。

    前置（调用方保证，``pool_write_retract_guard``「撤回前先验 freshness」）：报告是有效结论
    （``research_status=ok``）且所据扫描即当前已发布扫描（研究入口复用判据
    ``is_reusable_report`` 已核 scan_id / payload_hash）。在册假设读不到 ⇒ 抛 ``RuntimeError``，
    不进事务、不撤回（取数失败 ≠ 空结论）。

    进 ``bc_watch_batch``（已持写锁）后先重读当前报告：``report_sha256`` 已不是
    ``expected_report_sha256``（其间人工签重封 / ``--force`` 换版）⇒ 抛 ``StaleReportError``，
    不撤回、不落库（R2：不得按陈旧报告推翻人工决定）。人工签与研究批都是先写报告、后进池
    事务，故两种交错都被挡住。基线一致后在锁内重算缺口，只处理缺口（N-1）：台账缺本版行的
    码补台账；池行为 ``missing`` 的准入码才写池行（更新一期占着 / 本周期已退出的行不动）；
    撤回只撤 ``not_superseded`` 行，其余台账行并入保留集。事务内任一步失败整批回滚。
    """
    plan = pool_plan(report)
    hypotheses = pack.load_hypotheses(store)
    if is_unknown(hypotheses):
        raise RuntimeError("bc_hypotheses 不可读：池写重放中止（不撤回上一版）")
    with store.bc_watch_batch():
        current = rr.load_report(cfg, biz_date)
        if current.get("report_sha256") != expected_report_sha256:
            raise rr.StaleReportError(
                "当前报告已被改写（人工签 / 强制重研），按陈旧报告的池写重放中止"
            )
        items = gap_items(store, report, biz_date)
        stale = {(code, decision) for decision, code, kind in items if kind == "not_superseded"}
        if stale:
            # 只撤缺口里的 not_superseded 行：其余台账行（含本版已落行）并入保留集。
            keep = [
                {"code": code, "decision": decision}
                for code, decision in _admission_log(store, biz_date)
                if (code, decision) not in stale
            ]
            guard.supersede_previous(
                store,
                [*plan["ops"], *keep],
                plan["human"],
                report=report,
                biz_date=biz_date,
                held=plan["held"],
            )
        todo = {(code, decision) for decision, code, kind in items if kind != "not_superseded"}
        for op in [op for op in plan["ops"] if (op["code"], op["decision"]) in todo]:
            code = op["code"]
            hypothesis_id = bch.make_hypothesis_id(biz_date, code)
            entry = entry_of(report, code) or {}
            first = entry.get("first_sign")
            evidence = {
                "evidence_sha256": first.get("input_sha256") if isinstance(first, Mapping) else None
            }
            hyp = hypotheses.get(hypothesis_id) or {}
            raw_plan = hyp.get("plan_json")
            plan_json: Mapping[str, Any] = raw_plan if isinstance(raw_plan, Mapping) else {}
            entry_ref = pack.finite_or_none(plan_json.get("entry_ref"))
            apply_pool_op(
                store,
                {**op, "entry_ref": entry_ref if entry_ref is not None and entry_ref > 0 else None},
                report=report,
                primary=primary,
                evidence_by_code={code: evidence},
                biz_date=biz_date,
                use_date=use_date,
                params=params,
                write_pool=(op["decision"], code, "pool") in items,
            )
    done = [":".join(item) for item in items]
    logger.warning("bc.watch 池写重放完成（报告 rev=%s，补齐 %s）", report.get("rev"), done)
    return done


def reuse_pool_outcome(
    cfg: Any,
    store: Any,
    report: Mapping[str, Any],
    *,
    primary: Mapping[str, Any],
    biz_date: _dt.date,
    use_date: _dt.date,
    params: bcparams.BcParams,
) -> tuple[str, bool]:
    """研究入口复用同扫描有效报告前的池落库核对与重放：返回 ``(失败原因码, 是否重放)``。

    原因码：``pool_check_unreadable``（读库核缺口失败，不可判，不重放）/
    ``report_baseline_changed``（重放时报告基线已变）/ ``pool_write_failed``（重放失败，
    整批回滚）；空串 = 已落库或重放成功。
    """
    failure = ""
    gaps: list[str] = []
    try:
        gaps = pool_gaps(store, report, biz_date)
    except pack.STORE_FAILURES as exc:
        logger.error("bc.watch 复用报告的池落库核对读库失败（不可判，不重放）: %r", exc)
        failure = "pool_check_unreadable"
    if failure or not gaps:
        return failure, False
    try:
        replay_pool_write(
            store,
            report,
            cfg=cfg,
            expected_report_sha256=str(report.get("report_sha256") or ""),
            primary=primary,
            biz_date=biz_date,
            use_date=use_date,
            params=params,
        )
    except rr.StaleReportError as exc:
        logger.error("bc.watch 池写重放中止（报告基线已变，不撤回不落库）: %r", exc)
        failure = "report_baseline_changed"
    except pack.STORE_FAILURES + (rr.ReportError,) as exc:
        logger.error("bc.watch 复用报告的池写重放失败（整批回滚，报告保留）: %r", exc)
        failure = "pool_write_failed"
    return failure, not failure


def apply_pool_op(
    store: Any,
    op: Mapping[str, Any],
    *,
    report: Mapping[str, Any],
    primary: Mapping[str, Any],
    evidence_by_code: Mapping[str, Mapping[str, Any]],
    biz_date: _dt.date,
    use_date: _dt.date,
    params: bcparams.BcParams,
    write_pool: bool = True,
) -> None:
    """一条池操作落库：准入写 ``bc.watch`` 池行（``write_pool=False`` 时只补台账）+ 准入台账。"""
    code = str(op["code"])
    hypothesis_id = bch.make_hypothesis_id(biz_date, code)
    day = biz_date.isoformat()
    if op["decision"] == "admitted" and write_pool:
        verdict = op["verdict"]
        evidence = evidence_by_code.get(code) or {}
        entry = entry_of(report, code) or {}
        payload = {
            "research": {
                "decision": verdict.get("decision"),
                "confidence": verdict.get("confidence"),
                "dims": verdict.get("dims"),
                "analog": verdict.get("analog"),
                "data_quality": verdict.get("data_quality"),
                "risk_flags": verdict.get("risk_flags"),
            },
            "plan": verdict.get("plan"),
            "signs": {
                "first": entry.get("first_sign"),
                "second": entry.get("second_sign"),
            },
            "sign_history": entry.get("sign_history") or [],
            "source": {
                "scan_id": primary.get("scan_id"),
                "payload_hash": primary.get("payload_hash"),
            },
            "research_sha256": report.get("research_sha256"),
            "report_sha256": report.get("report_sha256"),
            "report_rev": report.get("rev"),
            "use_date": use_date.isoformat(),
            "evidence_sha256": evidence.get("evidence_sha256"),
            "hypothesis_id": hypothesis_id,
        }
        store.bc_pool_upsert(
            code,
            "watch",
            hypothesis_id=hypothesis_id,
            entered_at=use_date.isoformat(),
            entered_ts=str(report.get("generated_at") or "") or None,
            entry_ref=op.get("entry_ref"),
            next_review=use_date.isoformat(),
            payload=payload,
            _commit=False,
        )
    store.log_admissions(
        [
            (
                day,
                "bc_watch",
                code,
                str(op["decision"]),
                str(op["reason"]),
                json.dumps(
                    {
                        "report_id": report.get("report_id"),
                        "report_rev": report.get("rev"),
                        "research_sha256": report.get("research_sha256"),
                        "report_sha256": report.get("report_sha256"),
                        "hypothesis_id": hypothesis_id,
                        "second_sign_mode": params.second_sign_mode,
                    },
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
        ],
        _commit=False,
    )


__all__ = [
    "SUPERSEDE_REASONS",
    "WATCH_ADMIT",
    "apply_pool_op",
    "entry_of",
    "pool_gaps",
    "gap_items",
    "pool_plan",
    "replay_pool_write",
    "reuse_pool_outcome",
]
