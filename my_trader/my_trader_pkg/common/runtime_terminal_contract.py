"""运行终态退出事实的唯一纯值合同；历史排空不等于历史执行成功。"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import PureWindowsPath
from typing import Any, Mapping

APPROVED_RUN_ID = "a34da5a3734a47ecaadd247805e03333"
APPROVED_RAW_SHA256 = "35226ec54c9bed0588398927e297bd1437c9242f905c27d1e69f0194869b74e5"
APPROVED_SEMANTIC_SHA256 = "8ec9b0fa6501e145d9215c987b663e062f0efffb77959ca9b6cb740c66099d6f"
APPROVED_DESIGN_SHA256 = "f33d7f4993050a1f56ddeb56e14681bc680a24fe51e810e7de46f32f058ea50b"
APPROVAL_SHA256 = "c390aeec66cd36d32c1d7dc108de011fb580785a9fcd5f7337cea102c295699d"
UNOBSERVED = "EXIT_STATUS_UNOBSERVED"


class TerminalEvidenceError(ValueError):
    """缺失或矛盾的正式终态事实。"""


def semantic_digest(document: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(
            document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    ).hexdigest()


def timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise TerminalEvidenceError("终态证据时间必须为带时区的字符串")
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise TerminalEvidenceError("终态证据时间损坏") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise TerminalEvidenceError("终态证据时间缺少时区")
    return result


def _digest(value: Any, size: int = 64) -> str:
    if not isinstance(value, str) or re.fullmatch(rf"[0-9a-f]{{{size}}}", value) is None:
        raise TerminalEvidenceError("终态证据摘要必须为完整小写摘要")
    return value


def validate_conversion_source(raw: bytes) -> dict[str, Any]:
    """一次工具只识别人类裁决的精确原字节，不是运行读取器的旧格式分支。"""
    if hashlib.sha256(raw).hexdigest() != APPROVED_RAW_SHA256:
        raise TerminalEvidenceError("历史一次转换原字节摘要未获批准")
    document = json.loads(raw)
    if not isinstance(document, dict) or semantic_digest(document) != APPROVED_SEMANTIC_SHA256:
        raise TerminalEvidenceError("历史一次转换原事实不匹配")
    return document


def classify_process_observation(
    observed: Mapping[str, Any],
    *,
    finished_at: datetime,
    started_at: tuple[object, ...],
    executable: object,
) -> str:
    """唯一实例时序判据；调用方负责当下 OS 查询，合同复验同一份原观测。"""
    state = observed.get("state")
    # 墙钟失序不因 PID 已消失而成为合法出生证据。
    for value in started_at:
        if value is None:
            continue
        try:
            if timestamp(value) > finished_at:
                return "unknown"
        except TerminalEvidenceError:
            return "unknown"
    if state == "ABSENT":
        return "absent"
    if state == "EXITED":
        return "terminated"
    if state not in {"LIVE", "CIM_OBSERVED"}:
        return "unknown"
    if state == "CIM_OBSERVED":
        name = observed.get("name")
        if (
            not isinstance(executable, str)
            or not PureWindowsPath(executable).is_absolute()
            or not PureWindowsPath(executable).name
            or not isinstance(name, str)
            or not name
            or PureWindowsPath(name).name != name
            or name.casefold() == PureWindowsPath(executable).name.casefold()
        ):
            return "unknown"
    terminal = finished_at.astimezone(UTC) - datetime(1601, 1, 1, tzinfo=UTC)
    upper = (terminal.days * 86400 + terminal.seconds + 1) * 10_000_000 + terminal.microseconds * 10
    created = observed.get("creation_time_100ns")
    if type(created) is int and created > upper:
        return "reused"
    return "unknown" if state == "CIM_OBSERVED" else "live"


def validate_terminal_exit(document: Mapping[str, Any]) -> str:
    """观察码、正式失联、精确一次未知退出证据三种互斥终态。"""
    if document.get("phase") != "FINISHED":
        raise TerminalEvidenceError("运行记录尚未 FINISHED")
    if "terminal_reconciliation" in document:
        return _validate_reconciliation(document)
    if document.get("result") == "ABANDONED":
        reason = document.get("abandoned_reason")
        if (
            document.get("abandoned_at") != document.get("finished_at")
            or not isinstance(document.get("finished_at"), str)
            or not isinstance(reason, str)
            or not reason.strip()
            or any(
                key not in document or document[key] is not None
                for key in ("child_exit_code", "wrapper_exit_code")
            )
        ):
            raise TerminalEvidenceError("ABANDONED 运行记录收口证据矛盾")
        timestamp(document["finished_at"])
        return "ABANDONED"
    if any(type(document.get(key)) is not int for key in ("child_exit_code", "wrapper_exit_code")):
        raise TerminalEvidenceError("FINISHED 运行记录缺少退出码")
    if document.get("result") == "PASS" and (
        document["child_exit_code"] != 0 or document["wrapper_exit_code"] != 0
    ):
        raise TerminalEvidenceError("PASS 运行记录与退出码矛盾")
    return "OBSERVED"


def _validate_reconciliation(document: Mapping[str, Any]) -> str:
    evidence = document["terminal_reconciliation"]
    base = {key: value for key, value in document.items() if key != "terminal_reconciliation"}
    if (
        document.get("run_id") != APPROVED_RUN_ID
        or semantic_digest(base) != APPROVED_SEMANTIC_SHA256
        or not isinstance(evidence, dict)
    ):
        raise TerminalEvidenceError("未知退出转换不得改变原 FAILED/null/时间/执行身份")
    required = {
        "schema_version",
        "kind",
        "historical_tree_state",
        "historical_exit_status",
        "current_write_quiescence",
        "original_raw_sha256",
        "original_semantic_sha256",
        "design_sha256",
        "human_approval_sha256",
        "migration_id",
        "source_revision",
        "target_revision",
        "delivery_candidate_id",
        "transaction_id",
        "plan_digest",
        "original_installation",
        "apply_installation",
        "reconciled_at",
        "writer_proof",
    }
    if set(evidence) != required:
        raise TerminalEvidenceError("未知退出转换证据字段不完整或含未知字段")
    expected = {
        "schema_version": 1,
        "kind": UNOBSERVED,
        "historical_tree_state": "UNKNOWN",
        "historical_exit_status": "UNKNOWN",
        "current_write_quiescence": "CONFIRMED",
        "original_raw_sha256": APPROVED_RAW_SHA256,
        "original_semantic_sha256": APPROVED_SEMANTIC_SHA256,
        "design_sha256": APPROVED_DESIGN_SHA256,
        "human_approval_sha256": APPROVAL_SHA256,
    }
    if any(
        type(evidence[key]) is not type(value) or evidence[key] != value
        for key, value in expected.items()
    ):
        raise TerminalEvidenceError("未知退出转换不能补造历史退出或原 Job 整树事实")
    for key in ("migration_id", "transaction_id", "delivery_candidate_id"):
        if (
            not isinstance(evidence[key], str)
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", evidence[key]) is None
        ):
            raise TerminalEvidenceError("未知退出转换缺少正式迁移/事务/候选身份")
    for key in ("source_revision", "target_revision"):
        _digest(evidence[key], 40)
    _digest(evidence["plan_digest"])
    for key in ("original_installation", "apply_installation"):
        value = evidence[key]
        if not isinstance(value, dict) or not value.get("installation_id"):
            raise TerminalEvidenceError("未知退出转换缺少完整安装身份")
        _digest(value.get("bootstrap_id"))
    if evidence["original_installation"] != evidence["apply_installation"]:
        raise TerminalEvidenceError("转换 apply 必须绑定原完整 installation")
    finished = timestamp(document["finished_at"])
    reconciled = timestamp(evidence["reconciled_at"])
    proof = evidence["writer_proof"]
    if not isinstance(proof, dict) or set(proof) != {
        "observed_at",
        "registered_scope",
        "full_write_authority",
        "runs_snapshot_digest",
        "residents_snapshot_digest",
        "active_digest",
        "admission_digest",
        "checked_runs",
        "residents",
        "processes",
    }:
        raise TerminalEvidenceError("未知退出转换缺少完整当下写者证据")
    authority = proof["full_write_authority"]
    if (
        proof["registered_scope"] != "RUNS_AND_RESIDENTS_ONLY"
        or not isinstance(authority, dict)
        or set(authority) != {"path", "sha256"}
        or not isinstance(authority["path"], str)
        or not authority["path"]
    ):
        raise TerminalEvidenceError("登记集合不能冒充完整当前写权证据")
    _digest(authority["sha256"])
    if not finished <= timestamp(proof["observed_at"]) <= reconciled:
        raise TerminalEvidenceError("未知退出转换观测及收口时间矛盾")
    for key in (
        "runs_snapshot_digest",
        "residents_snapshot_digest",
        "active_digest",
        "admission_digest",
    ):
        _digest(proof[key])
    if type(proof["checked_runs"]) is not int or proof["checked_runs"] < 1:
        raise TerminalEvidenceError("未知退出转换未核全部历史运行")
    if not isinstance(proof["residents"], list) or any(
        not isinstance(item, dict)
        or item.get("owner_stopped") is not True
        or item.get("tree_drained") is not True
        for item in proof["residents"]
    ):
        raise TerminalEvidenceError("未知退出转换未核全部常驻写者")
    processes = proof["processes"]
    if not isinstance(processes, dict) or set(processes) != {"wrapper", "child"}:
        raise TerminalEvidenceError("未知退出转换必须独立观测双登记实例")
    process = document["process"]
    for role, identity in (
        ("wrapper", {k: v for k, v in process.items() if k != "child"}),
        ("child", process["child"]),
    ):
        item = processes[role]
        if not isinstance(item, dict) or set(item) != {"identity", "observation", "state"}:
            raise TerminalEvidenceError("未知退出转换进程证据字段不完整")
        if item["identity"] != identity or item["state"] not in {"absent", "terminated", "reused"}:
            raise TerminalEvidenceError("未知退出转换原进程身份或当下停写事实矛盾")
        observation = item["observation"]
        if not isinstance(observation, dict) or observation.get("pid") != identity["pid"]:
            raise TerminalEvidenceError("未知退出转换缺少 OS 原观测")
        actual_state = classify_process_observation(
            observation,
            finished_at=finished,
            started_at=(document["started_at"], identity.get("started_at")),
            executable=identity.get("executable"),
        )
        if actual_state != item["state"]:
            raise TerminalEvidenceError("未知退出转换 OS 观测与归类矛盾")
    return UNOBSERVED
