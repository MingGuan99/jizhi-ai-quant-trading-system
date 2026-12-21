"""行情主批的日线授权和分钟、板块、财务阶段证明。"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.project_schedule import ExecutionProof
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn
from my_trader_pkg.intel.lakehouse_market import (
    daily_market_inputs,
    daily_market_reference_from_state,
)

from .caller import PUBLICATION_RECEIPT, scheduled_invocation_identity
from .financial_supplement import FINANCIAL_PRECONDITION_UNMET
from .pack import MarketInputPack
from .supplemental_inputs import _read_ref

_MARKET_TASKS = frozenset(
    ("mynautilustrader_intel_market_data_sync", "mynautilustrader_intel_market_data_sync_retry")
)
_CUTOFF_ID = "afterclose"
# UP-N10：只认调度调用经 run_private_stage 写入的受控身份；人工路径恒为 UNKNOWN。
_STAGE_STATUSES = frozenset({"IMPORTED", "SKIPPED_NO_GAPS"})
_CALLER_SUPPLIED = "CALLER_SUPPLIED"
_SOURCE_SHA = re.compile(r"[0-9a-f]{40}")
_STAGE_GLOB = "daily-history-runs/stage-*.json"
_ATTEMPT_GLOB = "market-input-pack-runs/attempt-*/*.json"
_CONTROL_RUN = re.compile(r"[0-9a-f]{32}")
logger = logging.getLogger(__name__)


def scheduled_stage_identity(invocation_id: str | None) -> dict[str, str] | None:
    """调度身份齐全且安装烙印可信时，给 run_private_stage 的受控身份（UP-N10）。

    ``control_run_id`` 取 ``MT_PROJECT_INVOCATION_ID``；``source_code_sha`` 只认安装态
    ``my_trader_pkg/release_source_commit.json`` 的发行烙印。开发树、脏树、缺烙印或身份
    残缺时返回 None，阶段身份保持 UNKNOWN，首版续办随之失败闭合；本函数不抛异常。
    """
    invocation, task, slot = scheduled_invocation_identity()
    if (
        not (invocation and task and slot)
        or invocation != invocation_id
        or _CONTROL_RUN.fullmatch(invocation) is None
    ):
        return None
    try:
        from my_trader_pkg.adapters.backtest_reproducibility import execution_provenance

        provenance = execution_provenance()
    except (ImportError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("发行烙印不可读，日线阶段不绑定调用身份: %s", exc)
        provenance = {}
    revision = provenance.get("source_revision")
    if (
        provenance.get("source_identity_status") != "release_stamp"
        or not isinstance(revision, str)
        or _SOURCE_SHA.fullmatch(revision) is None
    ):
        return None
    return {"source_code_sha": revision, "control_run_id": invocation}


@dataclass(frozen=True)
class MarketSyncPhaseProof:
    daily: ExecutionProof
    minutes: ExecutionProof
    sectors: ExecutionProof
    financial: ExecutionProof | None = None


def _instant(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("行情阶段时间缺失")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("行情阶段时间缺少时区")
    return as_cn(parsed)


def _daily_authorization(
    publications: Iterable[tuple[Path, dict[str, Any], str]],
    *,
    invocation_id: str,
    day: date,
    started: datetime,
    until: datetime,
) -> ExecutionProof:
    for path, receipt, raw_sha256 in publications:
        if receipt.get("project_invocation_id") != invocation_id:
            continue
        if (
            receipt.get("status") != "PASS"
            or type(receipt.get("rc")) is not int
            or receipt["rc"] != 0
            or receipt.get("business_day") != day.isoformat()
            or receipt.get("cutoff_id") != _CUTOFF_ID
        ):
            raise ValueError("同调用行情收据缺少正式同日授权")
        published = _instant(receipt.get("timestamp"))
        if published.date() != day or not started <= published <= until:
            continue
        pack_path = Path(receipt["target_path"])
        pack_sha256 = receipt["new_pack_sha256"]
        batches = receipt["executable_set"]
        if not pack_path.is_absolute() or not pack_sha256 or not batches:
            raise ValueError("同调用发布缺少固定包或授权批次")
        pack = MarketInputPack.read(pack_path, expected_sha256=pack_sha256, verify_references=True)
        payload = pack.payload
        stock = payload["datasets"]["stock_daily"]
        capability = stock["capability_evidence"]
        raw = capability["daily_snapshot_ref"]
        if (
            payload["purpose"] != "production"
            or payload["business_day"] != day.isoformat()
            or payload["cutoff_id"] != _CUTOFF_ID
            or stock["provenance"]["producer_run_id"] != receipt["producer_run_id"]
            or payload["expected_scope"]["source_reference_sha256"] != raw["sha256"]
            or not _instant(payload["created_at"]) <= published < _instant(payload["expires_at"])
        ):
            raise ValueError("原始日线引用或行情授权与固定包身份不符")
        source = daily_market_inputs(raw["path"], raw["sha256"], today=day).evidence
        source_observed = _instant(source["source_observed_at"])
        if (
            source["producer_run_id"] != capability["producer_run_id"]
            or source["source_sha256"] != capability["source_sha256"]
            or source["snapshot_id"] != capability["snapshot_id"]
            or source["source_cutoff"] != day.isoformat()
            or source_observed.date() != day
            or source_observed > published
        ):
            raise ValueError("原始日线来源与获授权行情包不符")
        for batch in batches:
            pack.validate_for_batch(
                batch,
                verify_references=False,
                expected_business_day=day,
                expected_cutoff_id=_CUTOFF_ID,
            )
        return ExecutionProof(
            "succeeded",
            "同调用日线在阶段截止前已授权",
            {
                "invocation_id": invocation_id,
                "business_day": day.isoformat(),
                "cutoff_id": _CUTOFF_ID,
                "generated_at": published.isoformat(),
                "publication_receipt": {"path": str(path), "sha256": raw_sha256},
                "target_path": str(pack_path),
                "sha256": pack.pack_sha256,
                "producer_run_id": receipt["producer_run_id"],
                "daily_market_input": {"path": raw["path"], "sha256": raw["sha256"]},
                "executable_set": list(batches),
            },
        )
    return ExecutionProof("unknown", "尚无阶段截止内的同调用日线授权")


def _require_drained_exit(record: Mapping[str, Any], finished: datetime | None) -> int:
    """调用已退出、进程树已排空且退出码与终态一致；返回退出码。"""
    tree = record.get("tree_evidence")
    rc = record.get("returncode")
    if (
        finished is None
        or record.get("not_started") is True
        or not isinstance(tree, Mapping)
        or tree.get("status") != "DRAINED"
        or tree.get("tree_drained") is not True
        or tree.get("ownership") not in ("JOB", "PID_NAMESPACE")
        or record.get("completion_status") not in ("completed", "failed")
        or type(rc) is not int
        # completed ⟺ rc==0，或 rc==1 且带 degraded 标记（run_batch 降级完成契约）。
        or (record["completion_status"] == "completed")
        != (rc == 0 or (rc == 1 and record.get("degraded") is True))
    ):
        raise ValueError("进程退出或进程树排空尚无充分证明")
    return rc


def _terminal_heartbeat_identity(
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any] | None,
    day: date,
    started: datetime,
    finished: datetime | None,
) -> dict[str, Any]:
    rc = _require_drained_exit(record, finished)
    assert finished is not None
    if (
        heartbeat is None
        or heartbeat.get("project_invocation_id") != record["invocation_id"]
        or heartbeat.get("project_task_id") != record["task_id"]
        or heartbeat.get("project_slot") != (record.get("slot") or record.get("project_slot"))
        or heartbeat.get("date") != day.isoformat()
    ):
        raise ValueError("终态心跳不属于本调用")
    stamp = _instant(heartbeat.get("ts"))
    if stamp.date() != day or not started <= stamp <= finished:
        raise ValueError("终态心跳未落在本调用时间内")
    return {
        "invocation_id": record["invocation_id"],
        "business_day": day.isoformat(),
        "heartbeat_at": stamp.isoformat(),
        "finished_at": finished.isoformat(),
        "returncode": rc,
    }


def _component_terminal(
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any] | None,
    day: date,
    started: datetime,
    finished: datetime | None,
) -> tuple[ExecutionProof, ExecutionProof]:
    if record.get("returncode") == 124:
        unknown = ExecutionProof("unknown", "主批超时，分钟及板块终态尚无充分证明")
        return unknown, unknown
    identity = _terminal_heartbeat_identity(record, heartbeat, day, started, finished)
    assert heartbeat is not None
    minute = heartbeat.get("minute_sync")
    minute_result = ExecutionProof("unknown", "缺少可核的股与指数分钟阶段收据")
    if isinstance(minute, Mapping):
        notes = minute.get("notes")
        if isinstance(notes, list) and all(isinstance(note, str) and note for note in notes):
            expected = "DEGRADED" if notes else "PASS"
            if minute.get("status") == expected:
                state = "failed" if notes else "succeeded"
                minute_result = ExecutionProof(
                    state, "同调用股与指数分钟阶段终态", {**minute, **identity}
                )
    sector = heartbeat.get("sector_sync")
    sector_result = ExecutionProof("unknown", "缺少可核的尾部板块阶段收据")
    if (
        isinstance(sector, Mapping)
        and type(sector.get("ok")) is bool
        and type(sector.get("skipped")) is bool
        and (sector["ok"] or not sector["skipped"])
    ):
        state = "succeeded" if sector["ok"] else "failed"
        if sector["skipped"]:
            state = "skipped"
        sector_result = ExecutionProof(state, "同调用尾部板块阶段终态", {**sector, **identity})
    return minute_result, sector_result


def first_financial_sources(
    pack: Mapping[str, Any],
    approved: Mapping[str, Any],
    market: Any,
    day: date,
    invocation_id: str | None,
    first_reference: Mapping[str, Any] | None,
) -> tuple[list[Mapping[str, Any]], dict[str, str]]:
    """核对已授权首版、原日线和首次封存。"""
    evidence = market.evidence
    daily = {"path": evidence["input_path"], "sha256": evidence["input_sha256"]}
    datasets = pack["datasets"]
    scope = pack["expected_scope"]
    approved_invocation = approved.get("project_invocation_id")
    if (
        (invocation_id is not None and not invocation_id.strip())
        or approved_invocation not in {None, invocation_id}
        or pack["business_day"] != day.isoformat()
        or pack["cutoff_id"] != "afterclose"
        or datasets["stock_daily"]["capability_evidence"].get("daily_snapshot_ref") != daily
        or scope.get("symbols") != market.codes
        or scope.get("source_reference_sha256") != daily["sha256"]
        or "financial" in datasets
    ):
        raise ValueError("财务补件调用、日线原件或首版数据集不匹配")
    sealed_reference = first_reference
    accepted = {}
    for name in ("index_daily", "limit_pool", "industry_sw1"):
        if name not in datasets:
            continue
        item = datasets[name]
        receipt_ref = item["capability_evidence"]["supplemental_receipt"]
        if sealed_reference is not None and receipt_ref != sealed_reference:
            raise ValueError("财务补件的首次封存引用与批准首版不匹配")
        sealed_reference = receipt_ref
        accepted[name] = item["reference"]["sha256"]
    if sealed_reference is None or (not accepted and approved_invocation != invocation_id):
        raise ValueError("无法绑定首版发布和首次封存")
    sealed = _read_ref(sealed_reference)
    if invocation_id is None:
        # 人工续办以原授权收据的固定封存引用为凭；计划任务的封存仍须核调用身份。
        phase_matches = (
            approved.get("supplemental_phase", {}).get("reference") == sealed_reference
            and sealed.get("phase_identity") is None
        )
    else:
        phase_matches = sealed.get("phase_identity") == {
            "invocation_id": invocation_id,
            "daily_stage_run_id": evidence["producer_run_id"],
            "daily_snapshot": daily,
            "parent_pack_sha256": None,
        }
    if (
        sealed.get("status") != "SEALED_SUPPLEMENTAL"
        or sealed.get("business_day") != day.isoformat()
        or sealed.get("daily_snapshot_sha256") != daily["sha256"]
        or not phase_matches
        or "financial" in sealed["statuses"]
    ):
        raise ValueError("财务补件要求同一调用、同日线阶段的首次封存")
    return [capture["reference"] for capture in sealed["capture_statuses"]], accepted


def _financial_terminal(
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any] | None,
    day: date,
    started: datetime,
    finished: datetime | None,
    daily: ExecutionProof,
    current_publication: tuple[Path, Mapping[str, Any], str] | None,
) -> ExecutionProof:
    if current_publication is None or daily.state != "succeeded":
        return ExecutionProof("unknown", "财务阶段缺少同调用日线及当前正式授权")
    path, receipt, digest = current_publication
    current_ref = {"path": str(path), "sha256": digest}
    if path.name != PUBLICATION_RECEIPT or _read_ref(current_ref) != receipt:
        raise ValueError("当前行情正式授权已改变或引用不符")
    if receipt.get("project_invocation_id") != record["invocation_id"]:
        raise ValueError("当前行情正式授权属于其他调用")
    parent_sha = receipt.get("parent_pack_sha256")
    if parent_sha:
        # 版本已前移时可确认同源财务成功，仍要求当前正式包有财务数据。
        if finished is None:
            raise ValueError("财务发布的主批尚未确认退出")
        previous = _read_ref(receipt["previous_publication_reference"])
        if (
            previous.get("status") != "PASS"
            or previous.get("business_day") != day.isoformat()
            or previous.get("cutoff_id") != _CUTOFF_ID
            or previous.get("project_invocation_id") != record["invocation_id"]
            or previous.get("new_pack_sha256") != parent_sha
        ):
            raise ValueError("当前财务版本无法绑定同调用正式父包")
        published = _daily_authorization(
            [(path, dict(receipt), digest)],
            invocation_id=record["invocation_id"],
            day=day,
            started=started,
            until=finished,
        )
        if published.state == "succeeded":
            pack = MarketInputPack.read(
                published.evidence["target_path"], expected_sha256=published.evidence["sha256"]
            )
            if "financial" in pack.payload["datasets"]:
                return ExecutionProof("succeeded", "同源财务新版本已正式授权", published.evidence)
        return ExecutionProof("unknown", "父包已推进，无法以该首版续办财务")
    if daily.evidence.get("publication_receipt") != current_ref:
        raise ValueError("当前行情正式授权与原首版不符")
    identity = _terminal_heartbeat_identity(record, heartbeat, day, started, finished)
    assert heartbeat is not None
    report = heartbeat.get("market_input_financial")
    if not isinstance(report, Mapping):
        raise ValueError("财务阶段缺少终态心跳")
    phase = receipt.get("supplemental_phase")
    if not isinstance(phase, Mapping) or phase.get("financial_plan") != "AFTER_MINUTES":
        if report.get("status") == "NOT_REQUESTED":
            return ExecutionProof("skipped", "原主批明确未请求财务阶段")
        if report.get("status") == FINANCIAL_PRECONDITION_UNMET:
            # U1：同为「财务阶段未启动」，只是改为可告警终态；续办判据不变。
            return ExecutionProof("skipped", "原主批财务前置不满足，未启动财务阶段")
        raise ValueError("首版发布未登记财务延后计划")
    first_ref = phase["reference"]
    if not isinstance(first_ref, Mapping):
        raise ValueError("财务延后计划缺少固定首次封存")
    evidence = {
        "invocation_id": record["invocation_id"],
        "business_day": day.isoformat(),
        "parent_pack_sha256": daily.evidence["sha256"],
        "first_supplemental_reference": first_ref,
    }
    if any(report.get(key) != value for key, value in evidence.items()):
        raise ValueError("财务终态与本调用原首版或首次封存不符")
    if report.get("status") in ("BLOCKED", "MISSED") and _drained_financial_worker(report):
        return ExecutionProof("failed", "原主批曾启动财务补件且未完成发布", evidence)
    if report.get("status") != "MISSED" or report.get("not_started") is not True:
        raise ValueError("财务阶段缺少明确的未启动证明")
    if report.get("tree_evidence") is not None:
        raise ValueError("财务未启动报告与子进程树证据矛盾")
    registration = record.get("registration_id")
    if (
        not isinstance(registration, str)
        or not registration
        or _instant(identity["finished_at"]).date() != day
    ):
        raise ValueError("财务续办缺少原主批同日登记及退出")
    sealed = _read_ref(receipt["stage_reference"])
    if sealed.get("status") != "SEALED" or any(
        sealed.get(key) != receipt.get(key)
        for key in (
            "supplemental_phase",
            "new_pack_sha256",
            "project_invocation_id",
            "business_day",
        )
    ):
        raise ValueError("原先封存阶段与正式财务延后计划不符")
    pack = MarketInputPack.read(
        daily.evidence["target_path"], expected_sha256=evidence["parent_pack_sha256"]
    )
    raw = daily.evidence["daily_market_input"]
    market = daily_market_inputs(raw["path"], raw["sha256"], today=day)
    first_financial_sources(pack.payload, receipt, market, day, record["invocation_id"], first_ref)
    tree = record["tree_evidence"]
    evidence["primary_exit"] = {
        "invocation_id": record["invocation_id"],
        "registration_id": registration,
        "started_at": started.isoformat(),
        "finished_at": identity["finished_at"],
        "completion_status": record["completion_status"],
        "returncode": identity["returncode"],
        "tree_evidence": {key: tree[key] for key in ("status", "tree_drained", "ownership")},
    }
    return ExecutionProof("pending", "原主批已退出，已确认计划中的财务补件未启动", evidence)


def _owned_stage(home: Path, invocation_id: str) -> tuple[Path, bytes, dict[str, Any]]:
    """按受控调用身份找原主批唯一的日线阶段收据；零份或多份都不可确认。"""
    owned = []
    for path in sorted(home.glob(_STAGE_GLOB)):
        raw = path.read_bytes()
        stage = json.loads(raw)
        if isinstance(stage, dict) and stage.get("control_run_id") == invocation_id:
            owned.append((path, raw, stage))
    if len(owned) != 1:
        raise ValueError("原主批调用没有唯一的受控日线阶段收据")
    return owned[0]


def _require_no_publication_attempt(
    home: Path, invocation_id: str, day: date, heartbeat: Mapping[str, Any] | None
) -> None:
    """原主批走到过发布（含被质量门或业务门拒绝）即不属「首版前超时」。

    前一日有效收据在位时，同日发布失败只落 ``attempt-*`` 文件、不覆盖切换收据，
    所以切换收据不能证明「没尝试过」。原主批身份或本业务日的任一尝试、终态心跳里的
    ``market_input`` 都失败闭合；不可解析的尝试文件同样不放行。
    """
    if isinstance(heartbeat, Mapping) and heartbeat.get("market_input"):
        raise ValueError("原主批终态心跳已记行情发布结果，不属首版前超时")
    # 只看本业务日零点(北京)之后落盘的尝试: 原主批与本业务日的尝试都不早于此刻; 更早的
    # 历史文件(含损坏件)不参与, 否则一份坏历史就让续办永久失效。零点后的文件仍失败闭合。
    floor = datetime.combine(day, time.min, CN_TZ)
    for path in sorted(home.glob(_ATTEMPT_GLOB)):
        if datetime.fromtimestamp(path.stat().st_mtime, CN_TZ) < floor:
            continue
        attempt = json.loads(path.read_bytes())
        if (
            not isinstance(attempt, dict)
            or attempt.get("project_invocation_id") == invocation_id
            or attempt.get("business_day") == day.isoformat()
        ):
            raise ValueError(
                f"原主批或本业务日已有行情发布尝试，不属首版前超时: {path.parent.name}"
            )


def _daily_pending(
    record: Mapping[str, Any],
    *,
    day: date,
    started: datetime,
    finished: datetime | None,
    daily_state: Path,
    heartbeat: Mapping[str, Any] | None,
) -> ExecutionProof:
    """UP-N10：原主批首版前退出时，核它自己在调用期间导入的同日日线阶段。

    只读阶段收据、导入收据、发布尝试和固定快照；不读 SDK、不改湖仓。身份不受控、
    业务日或时刻不符、已尝试发布、快照不可核时一律抛出，由调用方收敛为 unknown。
    """
    rc = _require_drained_exit(record, finished)
    assert finished is not None
    registration = record.get("registration_id")
    if not isinstance(registration, str) or not registration:
        raise ValueError("首版续办缺原主批登记身份")
    home = Path(daily_state)
    if not home.is_absolute():
        raise ValueError("日线阶段目录必须是绝对路径")
    invocation_id = record["invocation_id"]
    _require_no_publication_attempt(home, invocation_id, day, heartbeat)
    path, raw, stage = _owned_stage(home, invocation_id)
    status = stage.get("status")
    code_sha = stage.get("source_code_sha")
    run_id = stage.get("run_id")
    moments: tuple[Any, ...]
    if (
        status not in _STAGE_STATUSES
        or stage.get("producer_identity_origin") != _CALLER_SUPPLIED
        or not isinstance(code_sha, str)
        or _SOURCE_SHA.fullmatch(code_sha) is None
        or not isinstance(run_id, str)
        or not run_id
        or not isinstance(stage.get("stage_receipt"), str)
        or Path(stage["stage_receipt"]).resolve() != path.resolve()
    ):
        raise ValueError("原主批日线阶段未成功导入或缺受控调用身份")
    if stage.get("biz_date") != day.isoformat():
        raise ValueError("原主批日线阶段业务日与本日不一致")
    if status == "IMPORTED":
        receipt = json.loads(Path(stage["receipt"]).read_bytes())
        if (
            not isinstance(receipt, dict)
            or receipt.get("run_id") != run_id
            or receipt.get("status") != "IMPORTED"
            or receipt.get("cutoff") != stage.get("cutoff")
        ):
            raise ValueError("日线阶段与导入收据身份不符")
        moments = (receipt.get("started_at"), receipt.get("last_activity_at"))
        snapshot = (stage.get("daily_market_input", ""), stage.get("daily_market_sha256", ""))
    else:
        capture = Path(stage["capture_manifest"])
        if capture.name != "after-frames-manifest.json" or capture.parent.name != run_id:
            raise ValueError("无缺口日线阶段的捕获目录与阶段身份不符")
        calendars = json.loads((capture.parent / "official-calendars.json").read_bytes())
        moments = (calendars.get("captured_at"),)
        snapshot = daily_market_reference_from_state(str(home), expected_day=day)
    if not all(started <= _instant(moment) <= finished for moment in moments):
        raise ValueError("日线阶段时刻不在原主批调用期间")
    market = daily_market_inputs(*snapshot, today=day).evidence
    if (
        market["source_cutoff"] != day.isoformat()
        or _instant(market["source_observed_at"]).date() != day
        or (status == "IMPORTED" and market["producer_run_id"] != run_id)
    ):
        raise ValueError("日线阶段固定快照与业务日或阶段不符")
    tree = record["tree_evidence"]
    return ExecutionProof(
        "pending",
        "原主批日线已导入、首版未发布",
        {
            "invocation_id": invocation_id,
            "business_day": day.isoformat(),
            "cutoff_id": _CUTOFF_ID,
            "stage_receipt": {"path": str(path), "sha256": hashlib.sha256(raw).hexdigest()},
            "stage_run_id": run_id,
            "stage_status": status,
            "source_code_sha": code_sha,
            "daily_stage_run_id": market["producer_run_id"],
            "daily_market_input": {"path": market["input_path"], "sha256": market["input_sha256"]},
            "primary_exit": {
                "invocation_id": invocation_id,
                "registration_id": registration,
                "started_at": started.isoformat(),
                "finished_at": finished.isoformat(),
                "completion_status": record["completion_status"],
                "returncode": rc,
                "tree_evidence": {
                    key: tree[key] for key in ("status", "tree_drained", "ownership")
                },
            },
        },
    )


def _drained_financial_worker(report: Mapping[str, Any]) -> bool:
    tree = report.get("tree_evidence")
    return (
        isinstance(tree, Mapping)
        and tree.get("status") == "DRAINED"
        and tree.get("tree_drained") is True
        and tree.get("ownership") in ("JOB", "PID_NAMESPACE")
    )


def prove_market_sync_phases(
    record: Mapping[str, Any],
    *,
    business_day: date,
    phase_cutoff: datetime,
    observed_at: datetime,
    publications: Iterable[tuple[Path, dict[str, Any], str]],
    heartbeat: Mapping[str, Any] | None = None,
    current_publication: tuple[Path, Mapping[str, Any], str] | None = None,
    daily_state: Path | None = None,
) -> MarketSyncPhaseProof:
    """只读分阶段证明。发布迭代器须由 caller 正式授权链提供。

    phase_cutoff 由现有业务窗口提供；日线授权可在同调用退出前确认。
    分钟与板块只读取本调用终态，调用整体成功仍由原调度证明管理。
    财务续办还要求 caller 传入正式授权链的当前指针，归档只供日线核验。
    daily_state 仅由首版续办传入：同调用授权链为空时，才核原主批日线阶段待办；
    原主批是否走到过发布由 ``_daily_pending`` 扫 attempt 文件与终态心跳判定。
    """
    try:
        invocation_id = record.get("invocation_id")
        slot = record.get("slot") or record.get("project_slot")
        scheduled = _instant(slot)
        started = _instant(record.get("started_at"))
        if (
            not isinstance(invocation_id, str)
            or not invocation_id
            or invocation_id.strip() != invocation_id
            or record.get("task_id") not in _MARKET_TASKS
            or record.get("not_started") is True
            or (
                record.get("slot")
                and record.get("project_slot")
                and record["slot"] != record["project_slot"]
            )
            or phase_cutoff.utcoffset() is None
            or observed_at.utcoffset() is None
            or as_cn(phase_cutoff).date() != business_day
            or started.date() != business_day
            or scheduled.date() != business_day
            or not scheduled <= started <= observed_at
        ):
            raise ValueError("行情调用、业务日或阶段截止不可确认")
        finished = _instant(record["finished_at"]) if record.get("finished_at") else None
        if finished is not None and not started <= finished <= observed_at:
            raise ValueError("行情调用结束时刻不在有效范围")
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        unknown = ExecutionProof("unknown", str(exc))
        return MarketSyncPhaseProof(unknown, unknown, unknown, unknown)

    daily_examined = False
    try:
        daily = _daily_authorization(
            publications,
            invocation_id=invocation_id,
            day=business_day,
            started=started,
            until=min(phase_cutoff, observed_at, finished or observed_at),
        )
        daily_examined = True
    except (OSError, KeyError, TypeError, ValueError, AttributeError, RuntimeError) as exc:
        daily = ExecutionProof("unknown", str(exc))
    if daily_state is not None and daily_examined and daily.state == "unknown":
        try:
            daily = _daily_pending(
                record,
                day=business_day,
                started=started,
                finished=finished,
                daily_state=daily_state,
                heartbeat=heartbeat,
            )
        except (OSError, KeyError, TypeError, ValueError, AttributeError, RuntimeError) as exc:
            daily = ExecutionProof("unknown", str(exc))
    try:
        minutes, sectors = _component_terminal(record, heartbeat, business_day, started, finished)
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        minutes = sectors = ExecutionProof("unknown", str(exc))
    try:
        financial = _financial_terminal(
            record, heartbeat, business_day, started, finished, daily, current_publication
        )
    except (OSError, KeyError, TypeError, ValueError, AttributeError, RuntimeError) as exc:
        financial = ExecutionProof("unknown", str(exc))
    return MarketSyncPhaseProof(daily, minutes, sectors, financial)
