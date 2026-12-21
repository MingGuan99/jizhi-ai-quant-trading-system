"""完成态执行证据的唯一判据（从 project_schedule 抽出，控制单文件规模）。"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any

_MappingABC = Mapping

from my_trader_pkg.common.unknown import Unknown, is_unknown


# 完成态的唯一可核证据边界。2026-11-16 两条历史 `completed` 来自 f6b2d81db3
# 的「无 runner 提交即完成」旧路径（写点已由 a03aa45a6f 删除），其 detail 恰为认领
# 六键形状、永无执行字段，属不可补证的历史；新写入路径不得豁免任何一项。
_LEGACY_COMPLETION_DETAIL_KEYS = frozenset(
    {"task_id", "slot", "registration_id", "invocation_id", "claimed_at", "input_evidence"}
)
_DRAINED_OWNERSHIPS = frozenset({"JOB", "PID_NAMESPACE"})


def _completion_instant(record: Mapping[str, Any], key: str) -> tuple[datetime | None, str]:
    """完成时间必须是可解析的带时区 ISO 串；未知一律显式拒绝。"""
    raw = record.get(key)
    if not isinstance(raw, str) or not raw:
        return None, f"{key} 缺失或不是字符串"
    try:
        value = datetime.fromisoformat(raw)
    except ValueError:
        return None, f"{key} 不可解析"
    if value.tzinfo is None:
        return None, f"{key} 必须带时区"
    return value, ""


def completion_evidence(record: Mapping[str, Any]) -> tuple[bool, str]:
    """完成态必须自证执行：时间窗、退出码、终态与整树排空缺一不可。

    这是 `SlotLedger.transition` 写 `completed` 前的唯一证据判据；只读函数，
    不修改记录。Windows 接受 /Run 或包装器被拉起都不构成完成证据。
    """
    if not isinstance(record, _MappingABC):
        return False, "完成记录不是对象"
    started, reason = _completion_instant(record, "started_at")
    if started is None:
        return False, reason
    finished, reason = _completion_instant(record, "finished_at")
    if finished is None:
        return False, reason
    if finished < started:
        return False, "finished_at 早于 started_at"
    # 2026-12-03 用户授权（A 档账本语义变更）：run_batch 的 rc=1 表示「源降级但完成」，
    # 由运行器打 degraded 标记后按 completed 记账；未打标记的 1 仍然是失败（不整体放宽）。
    returncode = record.get("returncode")
    if type(returncode) is not int:
        return False, f"returncode 必须为整数 0: {returncode!r}"
    if returncode != 0 and not (returncode == 1 and record.get("degraded") is True):
        return False, f"returncode 必须为整数 0: {returncode!r}"
    if record.get("completion_status") != "completed":
        return False, "completion_status 必须是 completed"
    if record.get("not_started") or record.get("orphaned_runner"):
        return False, "完成记录不得标记未启动或运行器孤儿"
    tree = record.get("tree_evidence")
    if not isinstance(tree, _MappingABC):
        return False, "tree_evidence 缺失或不是对象"
    if tree.get("status") != "DRAINED" or tree.get("tree_drained") is not True:
        return False, "tree_evidence 未确认整树排空"
    if tree.get("ownership") not in _DRAINED_OWNERSHIPS:
        return False, f"tree_evidence.ownership 非法: {tree.get('ownership')!r}"
    return True, "完成证据齐全"


def _is_legacy_completion_claim(record: Mapping[str, Any]) -> bool:
    """只认 11-16 旧写点的精确六键认领形状，避免把任意残缺记录洗成历史。"""
    if set(record) != _LEGACY_COMPLETION_DETAIL_KEYS:
        return False
    if any(
        not isinstance(record.get(key), str) or not record[key]
        for key in ("task_id", "slot", "registration_id", "invocation_id")
    ):
        return False
    return isinstance(record.get("claimed_at"), str) and isinstance(
        record.get("input_evidence"), _MappingABC
    )


def completion_evidence_state(status: str, record: Mapping[str, Any]) -> str:
    """只读分类：`proven` / `unproven_legacy` / `absent`。

    - `proven`：completed 且完成证据齐全；
    - `unproven_legacy`：completed 且恰为已删除旧写点的六键认领形状，历史不可补证；
    - `absent`：非 completed，或证据缺失/残缺（不得当产出证明）。
    """
    if status != "completed":
        return "absent"
    proven, _reason = completion_evidence(record)
    if proven:
        return "proven"
    if isinstance(record, _MappingABC) and _is_legacy_completion_claim(record):
        return "unproven_legacy"
    return "absent"


ACCEPTED_UNVERIFIED = "accepted_unverified"


def submitted_slot_state(status: str, record: Mapping[str, Any], *, runner_required: bool) -> str:
    """只读分类：无 runner 的 submitted 只有 Windows 接受证据，永无执行终态。

    该形态不写回账本、不改状态机，只供控制面与哨兵只读呈现为
    `accepted_unverified`；有 runner 或已有 started_at 的槽位不归类。
    """
    if status != "submitted" or runner_required or not isinstance(record, _MappingABC):
        return status
    return status if record.get("started_at") else ACCEPTED_UNVERIFIED


def _attempt_time_window(record: Mapping[str, Any]) -> tuple[datetime, datetime] | Unknown:
    """读失败/结构非法 → ``Unknown``：调用方必须显式拒绝，禁止折叠成确定时间窗。"""
    try:
        return (
            datetime.fromisoformat(record["started_at"]),
            datetime.fromisoformat(record["finished_at"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        return Unknown(f"尝试时间窗不可解析: {exc}")


def failed_attempt_is_drained(record: Mapping[str, Any]) -> bool:
    """只承认实际执行后的失败与完整子树退出；提交/未知不构成恢复授权。"""
    tree = record.get("tree_evidence", {})
    window = _attempt_time_window(record)
    if is_unknown(window):
        # 本轮执行时间窗不可核 ⇒ 不得视为「已排空」，拒绝恢复授权（fail-closed）
        return False
    started, finished = window
    if started.tzinfo is None or finished.tzinfo is None or finished < started:
        return False
    return bool(
        record.get("started_at")
        and record.get("finished_at")
        and type(record.get("returncode")) is int
        and record["returncode"] != 0
        and record.get("completion_status") == "failed"
        and not record.get("not_started")
        and not record.get("orphaned_runner")
        and tree.get("status") == "DRAINED"
        and tree.get("tree_drained") is True
        and tree.get("ownership") in {"JOB", "PID_NAMESPACE"}
    )
