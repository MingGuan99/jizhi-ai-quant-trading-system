"""bc 深度研究观察池 (bc.watch) 的 UI 成员读取与准入投影（SPEC 20261130 §11.2）.

``bc_pool_entries`` 只存当前状态, 但条目自带 ``entered_at``/``exited_at``: 当日
视图读 active 条目, 历史日按 PIT 口径重建（只输出当日仍 active 的条目）。
池子开始前 / 表内无条目 / 无库一律诚实空集, 不用当前状态冒充历史。
"""

from __future__ import annotations

import json
import logging
import re
import tomllib
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Iterator

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.pools_ui_reason import (
    bc_review_reason_fields,
    resident_reason_fields,
)

logger = logging.getLogger("intel.pools_ui")

#: 研究批成功报告 ``bc_research_<YYYYMMDD>.json``（旧版归档 ``.r1.<sha>.json`` 与失败收据不匹配）。
_RESEARCH_REPORT_RE = re.compile(r"^bc_research_(\d{8})\.json$")
RESEARCH_STALE_NOTE = "bc_research_stale"
RESEARCH_STALE_SLA = "研究陈旧"


def _bc_deadline() -> time:
    """bc 池截止时刻：与 ``pool_deadline.POOL_DEADLINES`` 的 ``bc`` 项同源（运行时读取，不手抄）."""
    from my_trader_pkg.intel.pool_deadline import POOL_DEADLINES

    return next(item.deadline for item in POOL_DEADLINES if item.label == "bc")


def bc_deadline_hhmm() -> str:
    """``bc_deadline`` 的 ``HH:MM`` 形态，供注册表 ``sla_hhmm`` 引用."""
    return _bc_deadline().strftime("%H:%M")


#: 排程清单落点（与 ``registration_window._load_schedule_manifest`` 同一随包路径）。
_SCHEDULE_MANIFEST = Path(__file__).resolve().parents[2] / "configs" / "scheduled_tasks.toml"


def _research_deadline() -> time:
    """研究报告应出时刻：与 ``pool_deadline.bc_research_spec`` 同源（研究各槽最晚输出截止 + 宽限）.

    2026-12-03 #11682 加 21:30 研究晚槽后，研究报告最晚可在晚槽输出截止前落盘；按 bc 扫描截止
    判会在 20:46 到晚槽截止之间把合法在途的研究误显示为「研究陈旧」。清单不可读或研究槽截止
    不可解析时退回 bc 扫描截止（偏早 ⇒ 宁可显示陈旧，不把未核实的状态显示为准时）.
    """
    from my_trader_pkg.intel.pool_deadline import bc_research_spec

    try:
        manifest = tomllib.loads(_SCHEDULE_MANIFEST.read_text(encoding="utf-8"))["tasks"]
        spec = bc_research_spec(manifest)
    except (OSError, KeyError, TypeError, ValueError) as exc:
        logger.warning("排程清单不可读，研究应出时刻退回 bc 扫描截止: %r", exc)
        return _bc_deadline()
    if spec is None:
        logger.warning("清单研究槽截止不可解析，研究应出时刻退回 bc 扫描截止")
        return _bc_deadline()
    return spec.deadline


def bc_slot_overdue(now: datetime, use_day: date) -> bool:
    """``now`` 是否已过 ``use_day`` 的 bc 截止（仅限同一日历日的交易日）."""
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    return now.date() == use_day and is_trading_day_strict(use_day) and now.time() >= _bc_deadline()


def _report(payload: dict[str, Any]) -> dict[str, Any]:
    """``payload`` 内嵌报告块（缺失/脏值一律空 dict）."""
    report = payload.get("report")
    return report if isinstance(report, dict) else {}


def _status(payload: dict[str, Any]) -> str | None:
    """watch 行展示态：payload/报告显式 ``status``; 缺失保持 None（不造）."""
    for raw in (payload.get("status"), _report(payload).get("status")):
        if isinstance(raw, str) and raw.strip():
            return raw
    return None


def _admitted(payload: dict[str, Any]) -> bool:
    """两签 ``approve`` 才算准入（SPEC §11.2）; pending 不算.

    报告条目形态读 ``payload["report"]["second_sign"]``; 生产落库形态读
    ``payload["signs"]["second"]``（见 ``bc/research_replay.py::apply_pool_op``）.
    """
    if _status(payload) == "watch_active":
        return True
    seconds = [_report(payload).get("second_sign")]
    signs = payload.get("signs")
    if isinstance(signs, dict):
        seconds.append(signs.get("second"))
    return any(
        isinstance(second, dict) and second.get("decision") == "approve" for second in seconds
    )


def _extra(entry: dict[str, Any]) -> dict[str, Any]:
    """从条目 payload 投影 UI 字段; 缺失即 None, 不编造."""
    payload = entry.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    research = payload.get("research")
    research = research if isinstance(research, dict) else {}
    plan = payload.get("plan")
    plan = plan if isinstance(plan, dict) else {}
    score = payload.get("score")
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        score = research.get("confidence")
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        score = None
    play_type = payload.get("play_type") or research.get("play_type") or plan.get("play_type")
    return {
        "admitted": _admitted(payload),
        "status": _status(payload),
        "hypothesis_id": entry.get("hypothesis_id"),
        "entered_at": entry.get("entered_at"),
        "entered_ts": entry.get("entered_ts"),
        "entry_ref": entry.get("entry_ref"),
        "play_type": play_type if isinstance(play_type, str) and play_type.strip() else None,
        "score": score,
        **resident_reason_fields("bc", entry, payload),
    }


def _pit_active(entry: dict[str, Any], cutoff: str) -> bool:
    """``cutoff`` 日当时 active: ``entered_at <= D`` 且 (``exited_at`` 空 或 ``> D``).

    退出日当天已不算 active（``exited_at == D`` 被排除）; 脏 ``entered_at`` 保守排除。
    """
    entered = str(entry.get("entered_at") or "")
    if not entered or entered > cutoff:
        return False
    exited = entry.get("exited_at")
    return not exited or str(exited) > cutoff


def _pit_started(entries: list[dict[str, Any]], cutoff: str) -> bool:
    """池子是否已在 ``cutoff`` 前开始（存在 ``entered_at <= cutoff`` 的条目）."""
    return any(
        str(entry.get("entered_at") or "") <= cutoff for entry in entries if entry.get("entered_at")
    )


#: 观察池研究批新鲜度（E-03）与初筛沿用来源（E-08）透出到节点的 meta 键。
BC_NODE_META_KEYS = (
    "research_last_ok_biz_date",
    "research_failure_reason",
    "research_failure_biz_date",
    "research_expected_biz_date",
    "research_stale_biz_date",
    "research_stale",
    "research_stale_reasons",
    "research_pending_n",
    "empty_reason",
    "recent_exits",
    "review_overdue_n",
    "latest_entered_at",
    "carried_from",
)


def annotate_bc_scan_carry(
    meta: dict[str, Any], as_of: datetime, use_day: date, previous: date
) -> None:
    """初筛当日文件未发布而沿用前一日产物（E-08）：显式标来源日；过截止仍未发布记「逾期」."""
    meta["carried_from"] = previous.isoformat()
    if bc_slot_overdue(as_of, use_day):
        meta["sla_state"] = "逾期"


def load_bc_review_members(
    cfg: IntelConfig, d: date
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """读 ``bc_review_<日>.json`` 盘前作战清单（只读；文件缺失为缺失态，不造空清单）."""
    from my_trader_pkg.intel.pools_ui import _member_base

    path = Path(cfg.bc_dir) / f"bc_review_{d.strftime('%Y%m%d')}.json"
    meta: dict[str, Any] = {
        "exists": False,
        "empty": True,
        "generated_at": None,
        "load_error": None,
        "degraded": False,
        "source_path": str(path),
        "note": None,
    }
    if not path.exists():
        meta["note"] = "bc_review_missing"
        return [], meta
    meta["exists"] = True
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("bc 盘前清单不可读 %s: %r", path, exc)
        meta.update(load_error=f"bc_review_unreadable: {exc}"[:120], degraded=True)
        return [], meta
    if not isinstance(doc, dict) or doc.get("date") != d.isoformat():
        meta.update(load_error="bc_review_date_mismatch", degraded=True)
        return [], meta
    reasons = [
        key for key in ("source_unavailable", "source_degraded", "env_read_failed") if doc.get(key)
    ]
    reasons += [str(item) for item in doc.get("source_degrade_reasons") or []]
    stale = doc.get("research_stale") is True
    stale_reasons = [
        str(item) for item in doc.get("research_stale_reasons") or [] if str(item).strip()
    ]
    raw_rows = doc.get("rows")
    rows = [
        _member_base(
            row.get("code"),
            _review_row_fields(row),
        )
        for row in (raw_rows if isinstance(raw_rows, list) else [])
        if isinstance(row, dict) and row.get("code")
    ]
    meta.update(
        generated_at=doc.get("generated_at"),
        degraded=bool(reasons) or stale,
        degrade_reasons=reasons,
        empty=not rows,
        note=(
            RESEARCH_STALE_NOTE
            if stale
            else "bc_review_research_missing"
            if doc.get("research_missing")
            else None
        ),
    )
    if stale:
        meta.update(
            sla_state=RESEARCH_STALE_SLA,
            research_stale=True,
            research_stale_reasons=stale_reasons,
        )
    return rows, meta


def _review_row_fields(row: dict[str, Any]) -> dict[str, Any]:
    """复审清单行 → UI 行字段：准入只认第二签 approve，pending/fallback 不得冒充。"""
    sign = row.get("sign")
    second = sign.get("second") if isinstance(sign, dict) else None
    decision = second.get("decision") if isinstance(second, dict) else None
    sign_state = decision if isinstance(decision, str) and decision.strip() else None
    raw_pending = row.get("research_pending")
    stale = row.get("research_stale")
    return {
        "admitted": sign_state == "approve",
        "sign_state": sign_state,
        "research_pending": raw_pending if isinstance(raw_pending, bool) else False,
        "research_pending_reason": str(row.get("research_pending_reason") or "") or None,
        "research_stale": stale if isinstance(stale, bool) else False,
        "research_stale_reason": str(row.get("research_stale_reason") or "") or None,
        "score": row.get("score"),
        "play_type": row.get("play_type") or None,
        "track": row.get("track") or None,
        "risk_flag": row.get("risk_flag") or None,
        "env_closed": bool(row.get("env_closed")),
        "hypothesis_id": row.get("hypothesis_id") or None,
        **bc_review_reason_fields(row),
    }


def load_bc_watch_members(
    cfg: IntelConfig, d: date, layer: str
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """读 ``bc_pool_entries`` 并投影成员行（只读, 不建库）.

    当日（``d == 今天``）沿用 active 口径; 历史日按 PIT 口径重建, 并附
    ``pit_view=True`` / ``as_of=<D ISO>`` 供前端区分实时/历史。``d`` 早于该池
    最早 ``entered_at``（池子尚未开始）或表内无任何条目 → ``empty=True`` +
    ``historical_snapshot_unavailable``, 不用当前状态冒充历史。
    """
    from my_trader_pkg.intel.pools_ui import _member_base, now_cn
    from my_trader_pkg.intel.store import IntelStore

    if layer == "review":
        return load_bc_review_members(cfg, d)
    rows: list[dict[str, Any]] = []
    meta: dict[str, Any] = {
        "exists": True,
        "empty": True,
        "generated_at": "",
        "load_error": None,
        "degraded": False,
        "source_path": str(cfg.db_path),
    }
    historical = d != now_cn().date()
    active_entries: list[dict[str, Any]] = []
    recent_exits: list[dict[str, Any]] = []
    try:
        with IntelStore.open_read_only(cfg.db_path) as st:
            if historical:
                entries = st.bc_pool_entries(layer=layer, active_only=False, use_date=None)
                cutoff = d.isoformat()
                if not _pit_started(entries, cutoff):
                    meta.update(
                        exists=False,
                        empty=True,
                        degraded=True,
                        load_error="historical_snapshot_unavailable",
                        note="该池仅支持当前快照，所选日期的历史快照不可用",
                    )
                    return rows, meta
                active_entries = [entry for entry in entries if _pit_active(entry, cutoff)]
                meta.update(pit_view=True, as_of=cutoff)
            else:
                entries = st.bc_pool_entries(layer=layer, active_only=False, use_date=d)
                active_entries = [entry for entry in entries if not entry.get("exited_at")]
                recent_exits = sorted(
                    (
                        {
                            "code": str(entry.get("code") or ""),
                            "exited_at": entry.get("exited_at"),
                            "exit_reason": entry.get("exit_reason"),
                        }
                        for entry in entries
                        if entry.get("exited_at") and str(entry.get("code") or "")
                    ),
                    key=lambda item: (str(item["exited_at"] or ""), str(item["code"])),
                    reverse=True,
                )[:5]
            for entry in active_entries:
                rows.append(_member_base(entry.get("code"), _extra(entry)))
            if not historical:
                # SPEC §11.2/§11.4：当前使用日视图 = active + 有效研究报告中仍待定的行。
                # pending 只展示、admitted=False、无入池时间，不得自动批准或伪造 active。
                pending = _pending_rows(cfg, d, {str(row.get("code")) for row in rows})
                rows.extend(pending)
                meta["research_pending_n"] = len(pending)
    except FileNotFoundError:
        meta.update(exists=False, empty=True, note="intel_db_missing")
    except Exception as exc:
        meta["load_error"] = str(exc)[:120]
        meta["degraded"] = True
        meta["empty"] = not rows
    else:
        meta["empty"] = not rows
        if not historical:
            try:
                meta.update(research_freshness(cfg, now_cn(), active_entries))
            except OSError as exc:
                # 研究批状态读不到不得显示「准时」: 显式降级为陈旧并写明原因
                logger.warning("bc 研究批状态读取失败，节点按陈旧降级: %r", exc)
                meta.update(
                    degraded=True,
                    note=RESEARCH_STALE_NOTE,
                    sla_state=RESEARCH_STALE_SLA,
                    research_failure_reason="research_state_unreadable",
                )
            if (
                not rows
                and recent_exits
                and not meta.get("degraded")
                and not meta.get("load_error")
            ):
                # 合法空池与「全部已退出」区分开：后者必须能解释最近退出原因。
                meta["empty_reason"] = "all_exited"
                meta["recent_exits"] = recent_exits
    return rows, meta


def _pending_rows(cfg: IntelConfig, d: date, exclude: set[str]) -> list[dict[str, Any]]:
    """当前使用日有效研究报告中的待定候选行（只读；无报告/不可读一律空集）."""
    from my_trader_pkg.intel.pools_ui import _member_base

    reports = _reports_for_use_day(cfg, d)
    if not reports:
        return []
    report = reports[-1]
    rows: list[dict[str, Any]] = []
    seen = set(exclude)
    for entry in report.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        code = str(entry.get("code") or "")
        if not code or code in seen:
            continue
        state = str(entry.get("admission_state") or "")
        decision = str(entry.get("decision") or "")
        status = str(entry.get("status") or "")
        if state == "rejected" or decision == "watch_reject":
            continue
        # 研究不合格/容量延后不是待签候选：不得显示为「待人工二签」。
        if status in ("research_invalid", "deferred_capacity") or state == "deferred":
            continue
        if not (state == "pending" or status == "watch_pending" or decision == "watch_pending"):
            continue
        seen.add(code)
        plan = entry.get("plan")
        plan = plan if isinstance(plan, dict) else {}
        second = entry.get("second_sign")
        sign_state = "pending"
        second_reason = None
        if isinstance(second, dict):
            raw = second.get("decision")
            if isinstance(raw, str) and raw.strip():
                sign_state = raw
            raw_reason = second.get("reason")
            if isinstance(raw_reason, str) and raw_reason.strip():
                second_reason = raw_reason
        reason = (
            str(entry.get("admission_reason") or "").strip()
            or second_reason
            or ("second_sign_pending")
        )
        confidence = entry.get("confidence")
        score = (
            float(confidence)
            if isinstance(confidence, (int, float)) and not isinstance(confidence, bool)
            else None
        )
        rows.append(
            _member_base(
                code,
                {
                    "name": str(entry.get("name") or ""),
                    "admitted": False,
                    "status": "watch_pending",
                    "sign_state": sign_state,
                    "research_pending": True,
                    "research_pending_reason": reason,
                    "hypothesis_id": entry.get("hypothesis_id"),
                    "entered_at": None,
                    "entered_ts": None,
                    "entry_ref": plan.get("entry_ref"),
                    "play_type": str(plan.get("play_type") or plan.get("entry_type") or "") or None,
                    "score": score,
                    "research_sha256": str(report.get("research_sha256") or ""),
                    "report_sha256": str(report.get("report_sha256") or ""),
                },
            )
        )
    rows.sort(key=lambda row: (-(row.get("score") or 0.0), str(row.get("code") or "")))
    return rows


def _iter_valid_reports(cfg: IntelConfig) -> Iterator[tuple[date, dict[str, Any]]]:
    """逐个产出**有效研究结论**报告 ``(业务日, 报告)``：自哈希自洽且 ``research_status=ok``.

    单文件损坏/日期非法只跳过并留 warning；目录本身不可读时向上抛（调用方按研究状态不可读降级）。
    观察池待定投影与「最近成功研究批」共用本口径。
    """
    from my_trader_pkg.intel.bc.research_report import compute_report_sha256

    root = Path(cfg.bc_dir)
    if not root.is_dir():
        return
    for entry in root.iterdir():
        match = _RESEARCH_REPORT_RE.match(entry.name)
        if not match:
            continue
        try:
            doc = json.loads(entry.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("bc 研究报告不可读，跳过 %s: %r", entry, exc)
            continue
        if not isinstance(doc, dict):
            continue
        try:
            # compute_report_sha256 用 allow_nan=False：NaN/Infinity 报告会抛 ValueError。
            digest = compute_report_sha256(doc)
        except (TypeError, ValueError) as exc:
            logger.warning("bc 研究报告不可读/不自洽，跳过 %s: %r", entry, exc)
            continue
        if str(doc.get("report_sha256") or "") != digest:
            logger.warning("bc 研究报告自哈希不一致，跳过 %s", entry)
            continue
        if str(doc.get("research_status") or "") != "ok":
            continue
        raw = match.group(1)
        try:
            report_day = date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))
        except ValueError:
            # 仅 8 位数字不能满足日历合法性（如 20261340）；与内容损坏同路跳过，不得抛 500。
            logger.warning("bc 研究报告文件名日期非法，跳过 %s", entry)
            continue
        yield report_day, doc


def _reports_for_use_day(cfg: IntelConfig, d: date) -> list[dict[str, Any]]:
    """使用日 ``d`` 的有效研究结论报告，按生成时刻升序（未被更晚失败收据压过）."""
    target = d.isoformat()
    reports = [
        doc
        for report_day, doc in _iter_valid_reports(cfg)
        if str(doc.get("use_date") or "") == target
        and not _failure_supersedes(
            _failure_receipt(cfg, report_day), str(doc.get("generated_at") or "")
        )
    ]
    reports.sort(key=lambda doc: str(doc.get("generated_at") or ""))
    return reports


def _research_report_days(cfg: IntelConfig) -> dict[str, str]:
    """``bc_dir`` 下**有效研究结论**报告的业务日 → generated_at；目录不存在 = 未产出，读错误向上抛.

    与 ``bc.research_report.is_reusable_report`` 同口径：只认 ``research_status=ok``。
    降级空报告（``source_degraded``/``unavailable``/``invalid``）不是研究结论，不能
    让观察池显示「最近成功研究批」；自哈希不自洽的报告同样不可用。口径由
    ``_iter_valid_reports`` 单点维护。
    """
    return {
        day.isoformat(): str(doc.get("generated_at") or "") for day, doc in _iter_valid_reports(cfg)
    }


def _failure_receipt(cfg: IntelConfig, day: date) -> dict[str, Any] | None:
    """当日研究失败收据原文；无收据返回 None，收据损坏返回显式占位（不当作无收据）."""
    from my_trader_pkg.intel.bc.research_report import failure_path

    path = failure_path(cfg, day)
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("bc 研究失败收据不可读 %s: %r", path, exc)
        return {"reason": "failure_receipt_unreadable", "written_at": ""}
    if not isinstance(payload, dict):
        return {"reason": "unknown", "written_at": ""}
    return payload


def _failure_reason(cfg: IntelConfig, day: date) -> str | None:
    """当日研究失败收据的原因；无收据返回 None，收据损坏返回显式占位（不当作无收据）."""
    payload = _failure_receipt(cfg, day)
    if payload is None:
        return None
    reason = payload.get("reason")
    text = str(reason).strip() if reason is not None else ""
    return text or "unknown"


def _failure_supersedes(failure: dict[str, Any] | None, generated_at: str) -> bool:
    """失败收据是否晚于该日报告（晚到的失败/重试失败必须压过先前的成功结论）.

    成功报告落盘时会给既有更早收据写 ``superseded_by``；该标记是因果定论，优先于
    时间戳（测试时钟/墙钟可能不一致，不得据此把已取代的早失败重判为晚期）。
    """
    if failure is None:
        return False
    if failure.get("superseded_by"):
        return False
    written = str(failure.get("written_at") or "")
    return not generated_at or written > generated_at


def _expected_research_day(now: datetime) -> date | None:
    """此刻应已有研究报告的最近业务日：交易日过研究应出时刻 = 当日，之前 = 上一交易日；非交易日不判.

    研究应出时刻取研究各槽最晚输出截止（见 ``_research_deadline``），不是 bc 扫描截止。
    """
    from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

    today = now.date()
    if not is_trading_day_strict(today):
        return None
    if now.time() >= _research_deadline():
        return today
    return previous_trading_day(today)


def research_freshness(
    cfg: IntelConfig, now: datetime, entries: list[dict[str, Any]]
) -> dict[str, Any]:
    """研究批新鲜度投影（复用成功报告与失败收据，不另造状态源）.

    陈旧 ⇔ 交易日内：应有研究报告的业务日无成功报告，或今日已有失败收据且无成功报告；
    非交易日不判（仍透出最近成功日与收据原因）。
    """
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    reports = _research_report_days(cfg)
    today = now.date()
    expected = _expected_research_day(now)
    checks: list[date] = []
    if expected is not None:
        checks.append(expected)
    if is_trading_day_strict(today) and today not in checks:
        checks.append(today)
    stale_day: date | None = None
    reason: str | None = None
    for day in sorted(checks, reverse=True):
        generated = reports.get(day.isoformat())
        failure = _failure_receipt(cfg, day)
        if generated is not None and not _failure_supersedes(failure, generated):
            continue
        if failure is not None or day == expected:
            stale_day = day
            reason = _failure_reason(cfg, day) if failure is not None else None
            break
    today_iso = today.isoformat()
    overdue = sum(
        1
        for entry in entries
        if str(entry.get("next_review") or "") and str(entry.get("next_review")) < today_iso
    )
    entered = [str(entry.get("entered_at") or "") for entry in entries if entry.get("entered_at")]
    # 最近成功研究批只认「有效结论且未被更晚失败收据压过」的报告日。
    ok_days = [
        day_iso
        for day_iso, generated in reports.items()
        if not _failure_supersedes(_failure_receipt(cfg, date.fromisoformat(day_iso)), generated)
    ]
    out: dict[str, Any] = {
        "research_last_ok_biz_date": max(ok_days) if ok_days else None,
        "research_failure_reason": reason,
        "research_failure_biz_date": stale_day.isoformat()
        if reason is not None and stale_day
        else None,
        "research_expected_biz_date": expected.isoformat() if expected else None,
        "review_overdue_n": overdue,
        "latest_entered_at": max(entered) if entered else None,
    }
    if stale_day is not None:
        out.update(
            degraded=True,
            note=RESEARCH_STALE_NOTE,
            sla_state=RESEARCH_STALE_SLA,
            research_stale_biz_date=stale_day.isoformat(),
        )
    return out
