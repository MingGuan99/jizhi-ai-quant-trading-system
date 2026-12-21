"""显式人工批复补录通道：批次窗口过后的唯一合法补录入口。

派发器只认 ``at`` + ``catchup_deadline``；窗口一过，人工直接跑批虽能产出数据，
但没有 ``MT_PROJECT_*`` 派发血缘，后续 ``financial_resume`` 挂不上原批。本模块用
**显式批复收据 + 带血缘的 claim** 补上这一环：

1. 必须留 ``operator`` / ``reason`` / ``ticket``，缺一即拒；只允许已登记且未禁用任务
   （收据与**物理计划任务**启用态都核，物理禁用/缺失开头即拒），且注册围栏可得；
2. 仍调用真实 ``readiness(...)``，``input_evidence`` 原样来自该结果，**不得编造**；
   runner 启动前还会再跑一遍输入与质量校验；
3. 复用 ``SlotLedger`` 造带 ``invocation_id`` 的 claim，再以与派发器一致的原生
   Windows 请求路径触发 runner；runner 注入 ``MT_PROJECT_*``，业务入口复核原槽，
   ``project_invocation_id`` 非空，财务续办可正常挂靠。

窗口有限且可监控：截止 = ``carry_over_deadline(业务日)``（**下一交易日 09:15**，
右开；2026-11-30 用户裁决的唯一算术入口），越过即 ``MANUAL_APPROVAL_WINDOW_CLOSED``；
实际窗口写入收据（``deadline_basis=next_trading_day+09:15``）。

**窗口基准（已裁决）**：业务日 D 的产物只要在下一交易日 09:15 前完成即为正常生产，
故 D 的槽可在 D+1 早晨经「带原槽认领」的本通道补录；物料与业务日身份仍钉 D，
不得拿 D+1 数据冒充 D。普通派发路径的跨业务日闸不放宽。
历史日回补继续走既有 ``purpose=backfill`` 显式入口，本模块不替代。

边界：不放宽 ``catchup_deadline`` / 原槽窗口语义（只服务显式带 ``manual_approval`` 的
claim）；不改 ``request_recovery`` 同日约束与 ``caller.py`` preflight；不伪造证据、不碰数据面；
``completed`` 槽不重开，``missed`` / ``rejected`` / ``failed`` 以 CAS 重建并保留原终态。

CLI::

    python -m my_trader_pkg.common.manual_approval \\
        --task <task_id> --business-day YYYY-MM-DD \\
        --operator <name> --reason <text> --ticket <id> \\
        [--state-root <state>] [--dry-run]
"""

from __future__ import annotations

import getpass
import hashlib
import json
import math
import os
import re
import subprocess
import tomllib
import uuid
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.operator_hold import refuse_if_held
from my_trader_pkg.common.project_schedule import (
    EXECUTION_CONTRACT_VERSION,
    MARKET_COMPONENT_KEY,
    REGISTRATION_RECEIPT,
    SlotLedger,
    SlotWindow,
    requires_runner,
    slot_window,
    submission_guard,
)
from my_trader_pkg.common.project_schedule_ledger import primary_revival_block
from my_trader_pkg.common.project_schedule_contract import CROSS_DAY_TASKS
from my_trader_pkg.common.project_schedule_rpc import (
    SubmissionUnavailable,
    native_scheduled_request,
    run_native_windows_request,
)
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.env_utils import env_str_raw

#: 补录截止口径（2026-11-30 用户裁决）：业务日的池产物可补录到**下一交易日 09:15**，
#: 超过该时点即关闭。窗口长度由交易日历推导，不再接受小时数配置或上限覆盖；
#: ``window_hours`` 仅是收据里的派生审计值（业务日 00:00 到截止的小时数）。
APPROVAL_DIR = ("data", "manual-approval")
_OPERATOR_ENV = "MT_MANUAL_APPROVAL_OPERATOR"
_STATE_ROOT_ENV = "MT_TASK_STATE_ROOT"
_SCHTASKS_RUN_TIMEOUT_S = 60.0
_HEX64 = re.compile(r"[a-f0-9]{64}")
_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")

#: 只有这些显式终态允许被人工批复重建 claim；completed 不重开。
_REVIVABLE_TERMINAL = frozenset({"missed", "rejected", "failed"})
_ACTIVE_STATUSES = frozenset({"claimed", "submitted", "unknown", "preparing", "running"})
_RECEIPT_FIELDS = frozenset(
    ("operator", "reason", "ticket", "business_day", "task", "slot")
    + ("approved_at", "expires_at", "window_hours", "registration_id")
    + ("manifest_sha256", "state_root", "input_evidence", "input_evidence_sha256")
)

ERROR_IDENTITY_MISSING = "MANUAL_APPROVAL_IDENTITY_MISSING"
ERROR_OPERATOR_UNVERIFIED = "MANUAL_APPROVAL_OPERATOR_UNVERIFIED"
ERROR_BUSINESS_DAY_INVALID = "MANUAL_APPROVAL_BUSINESS_DAY_INVALID"
ERROR_BUSINESS_DAY_FUTURE = "MANUAL_APPROVAL_BUSINESS_DAY_FUTURE"
ERROR_NOW_INVALID = "MANUAL_APPROVAL_NOW_INVALID"
ERROR_WINDOW_INVALID = "MANUAL_APPROVAL_WINDOW_INVALID"
ERROR_WINDOW_CLOSED = "MANUAL_APPROVAL_WINDOW_CLOSED"
ERROR_TOO_EARLY = "MANUAL_APPROVAL_TOO_EARLY"
ERROR_STATE_ROOT_INVALID = "MANUAL_APPROVAL_STATE_ROOT_INVALID"
ERROR_REGISTRATION_UNAVAILABLE = "MANUAL_APPROVAL_REGISTRATION_UNAVAILABLE"
ERROR_REGISTRATION_MISMATCH = "MANUAL_APPROVAL_REGISTRATION_MISMATCH"
ERROR_TASK_NOT_REGISTERED = "MANUAL_APPROVAL_TASK_NOT_REGISTERED"
ERROR_TASK_DISABLED = "MANUAL_APPROVAL_TASK_DISABLED"
ERROR_DISPATCHER_DISABLED = "MANUAL_APPROVAL_DISPATCHER_DISABLED"
ERROR_FENCE_UNAVAILABLE = "MANUAL_APPROVAL_FENCE_UNAVAILABLE"
ERROR_NO_SLOT = "MANUAL_APPROVAL_NO_SLOT"
ERROR_TASK_UNSUPPORTED = "MANUAL_APPROVAL_TASK_UNSUPPORTED"
ERROR_INPUT_NOT_READY = "MANUAL_APPROVAL_INPUT_NOT_READY"
ERROR_SLOT_ACTIVE = "MANUAL_APPROVAL_SLOT_ACTIVE"
ERROR_SLOT_COMPLETED = "MANUAL_APPROVAL_SLOT_COMPLETED"
ERROR_SLOT_NOT_CLAIMABLE = "MANUAL_APPROVAL_SLOT_NOT_CLAIMABLE"
ERROR_PENDING_WINDOWS_REQUEST = "MANUAL_APPROVAL_PENDING_WINDOWS_REQUEST"
ERROR_RECEIPT_INVALID = "MANUAL_APPROVAL_RECEIPT_INVALID"
ERROR_LAUNCH_FAILED = "MANUAL_APPROVAL_LAUNCH_FAILED"
#: SCH-02：主槽已被同源重试槽接手（或同源后继在途），人工复活会同日双跑。
ERROR_PRIMARY_TAKEN_OVER = "MANUAL_APPROVAL_PRIMARY_TAKEN_OVER"


class ManualApprovalError(ValueError):
    """人工批复被拒；``code`` 是稳定的机读错误码。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class _Registration:
    """当前已提交注册与清单的只读快照。"""

    receipt: Mapping[str, Any]
    tasks: Mapping[str, Mapping[str, Any]]
    spec: Mapping[str, Any]
    registration_id: str
    manifest_sha256: str
    physical_task_name: str


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _sha256_json(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _jsonable(value: Any, *, code: str, what: str) -> Any:
    """冻结为纯 JSON 值；不可序列化即拒绝，避免把对象塞进账本。"""
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
    except (TypeError, ValueError) as exc:
        raise ManualApprovalError(code, f"{what}不是可落账的 JSON: {exc}") from exc


def _require_text(value: Any, field: str) -> str:
    text = value.strip() if isinstance(value, str) else ""
    if not text:
        raise ManualApprovalError(ERROR_IDENTITY_MISSING, f"缺少必填留痕字段: {field}")
    return text


def approval_deadline(business_day: date) -> datetime:
    """业务日补录截止 = 下一交易日 09:15（2026-11-30 用户裁决，唯一算术入口）。"""
    from my_trader_pkg.market.trading_session import carry_over_deadline

    return carry_over_deadline(business_day)


def _window_hours_for(business_day: date, expires_at: datetime) -> float:
    """收据派生审计值：业务日 00:00 到截止的小时数。"""
    start = datetime.combine(business_day, time.min, CN_TZ)
    return (expires_at - start).total_seconds() / 3600.0


def _verify_operator(operator: str) -> tuple[str, str]:
    """operator 必须是本机可核身份，并记录来源。"""
    env_name = env_str_raw(_OPERATOR_ENV, "").strip()
    if env_name:
        if operator != env_name:
            raise ManualApprovalError(
                ERROR_OPERATOR_UNVERIFIED,
                f"operator 与 {_OPERATOR_ENV} 不一致（来源 env:{_OPERATOR_ENV}）",
            )
        return env_name, f"env:{_OPERATOR_ENV}"
    try:
        local_user = getpass.getuser()
    except Exception as exc:  # 本机身份不可得时 fail-closed
        raise ManualApprovalError(ERROR_OPERATOR_UNVERIFIED, f"本机用户名不可核: {exc}") from exc
    if not local_user or operator != local_user:
        raise ManualApprovalError(
            ERROR_OPERATOR_UNVERIFIED,
            f"operator 与本机用户名不一致（来源 getpass.getuser: {local_user!r}）",
        )
    return local_user, "getpass.getuser"


def _resolve_state_root(state_root: Path | str | None) -> Path:
    raw = state_root if state_root is not None else env_str_raw(_STATE_ROOT_ENV, "")
    if not raw:
        raise ManualApprovalError(
            ERROR_STATE_ROOT_INVALID,
            f"缺状态根；请显式传 --state-root 或设置 {_STATE_ROOT_ENV}",
        )
    path = Path(raw)
    if not path.is_absolute() or not path.is_dir():
        raise ManualApprovalError(ERROR_STATE_ROOT_INVALID, f"状态根必须是已存在的绝对目录: {path}")
    return path.resolve()


def _resolve_root(root: Path | str | None) -> Path:
    return Path(root) if root is not None else Path(__file__).resolve().parents[2]


def _load_registration(
    task_id: str, *, state: Path, root: Path, registration_id: str | None = None
) -> _Registration:
    """读取并交叉校验注册收据、清单摘要与任务绑定。"""
    receipt_path = state / REGISTRATION_RECEIPT
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError) as exc:
        raise ManualApprovalError(ERROR_REGISTRATION_UNAVAILABLE, f"注册收据不可读: {exc}") from exc
    if not isinstance(receipt, Mapping):
        raise ManualApprovalError(ERROR_REGISTRATION_UNAVAILABLE, "注册收据不是对象")
    if receipt.get("registration_state") != "committed":
        raise ManualApprovalError(ERROR_REGISTRATION_UNAVAILABLE, "注册事务尚未提交，拒绝人工批复")
    if receipt.get("dispatcher_enabled", True) is not True:
        raise ManualApprovalError(ERROR_DISPATCHER_DISABLED, "派发器已被禁用")
    manifest_path = root / "configs/scheduled_tasks.toml"
    try:
        manifest_bytes = manifest_path.read_bytes()
        manifest = tomllib.loads(manifest_bytes.decode("utf-8"))["tasks"]
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise ManualApprovalError(
            ERROR_REGISTRATION_MISMATCH, f"任务清单不可读或结构非法: {exc}"
        ) from exc
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    if (
        receipt.get("execution_contract_version") != EXECUTION_CONTRACT_VERSION
        or receipt.get("manifest_sha256") != manifest_sha256
    ):
        raise ManualApprovalError(
            ERROR_REGISTRATION_MISMATCH, "注册收据与当前任务清单摘要/接管版本失配"
        )
    tasks = receipt.get("tasks")
    if not isinstance(tasks, list) or task_id not in tasks:
        raise ManualApprovalError(ERROR_TASK_NOT_REGISTERED, f"任务未登记: {task_id}")
    spec = manifest.get(task_id)
    if not isinstance(spec, Mapping):
        raise ManualApprovalError(ERROR_TASK_NOT_REGISTERED, f"任务不在当前清单: {task_id}")
    disabled = receipt.get("disabled_tasks", [])
    allowlist = receipt.get("task_allowlist")
    if (
        task_id in disabled
        or not spec.get("enabled", True)
        or (isinstance(allowlist, list) and task_id not in allowlist)
    ):
        raise ManualApprovalError(ERROR_TASK_DISABLED, f"任务已禁用: {task_id}")
    if requires_runner(spec) and (
        task_id not in receipt.get("actions", {})
        or task_id not in receipt.get("wrapper_arguments", {})
    ):
        raise ManualApprovalError(ERROR_REGISTRATION_MISMATCH, "包装任务缺现场动作或 runner 绑定")
    names = receipt.get("windows_task_names", {})
    if not isinstance(names, Mapping):
        raise ManualApprovalError(ERROR_REGISTRATION_MISMATCH, "物理任务名映射非法")
    physical = names.get(task_id, task_id)
    if not isinstance(physical, str) or not physical.strip():
        raise ManualApprovalError(ERROR_REGISTRATION_MISMATCH, "物理任务名为空")
    resolved_registration = receipt.get("registration_id")
    if not isinstance(resolved_registration, str) or not resolved_registration.strip():
        raise ManualApprovalError(ERROR_REGISTRATION_MISMATCH, "注册身份为空")
    if registration_id is not None and registration_id != resolved_registration:
        raise ManualApprovalError(ERROR_REGISTRATION_MISMATCH, "注册身份在批复期间发生变化")
    return _Registration(
        receipt=receipt,
        tasks=manifest,
        spec=spec,
        registration_id=resolved_registration,
        manifest_sha256=manifest_sha256,
        physical_task_name=physical,
    )


def _slot_for_business_day(spec: Mapping[str, Any], business_day: date) -> SlotWindow:
    if spec.get("type") == "minute":
        raise ManualApprovalError(ERROR_TASK_UNSUPPORTED, "分钟任务没有可补录的单一业务槽")
    probe = datetime.combine(business_day, time(23, 59, 59), CN_TZ)
    window = slot_window(spec, probe)
    if window is None:
        raise ManualApprovalError(ERROR_NO_SLOT, f"业务日 {business_day} 没有该任务的已声明槽")
    return window


def _default_readiness(
    task_id: str,
    spec: Mapping[str, Any],
    business_day: date,
    now: datetime,
    *,
    state: Path,
    registration: Mapping[str, Any],
    tasks: Mapping[str, Mapping[str, Any]],
    cross_day: bool = False,
) -> Any:
    from my_trader_pkg.intel.project_dispatch_evidence import readiness

    if MARKET_COMPONENT_KEY in spec.get("runtime", {}):
        if cross_day:
            raise ManualApprovalError(ERROR_TASK_UNSUPPORTED, "财务续办不支持跨业务日补录")
        return readiness(
            task_id,
            spec,
            business_day,
            now,
            state=state,
            registration=registration,
            tasks=tasks,
        )
    return readiness(task_id, spec, business_day, now, cross_day=cross_day)


def _evaluate_readiness(
    task_id: str,
    spec: Mapping[str, Any],
    business_day: date,
    now: datetime,
    *,
    state: Path,
    registration: Mapping[str, Any],
    tasks: Mapping[str, Mapping[str, Any]],
    readiness: Callable[..., Any] | None,
) -> tuple[Any, dict[str, Any]]:
    """调用真实 readiness；只接受 ready，证据原样冻结（跨日仅在批复通道内按 D 重验）。"""
    cross_day = business_day != now.astimezone(CN_TZ).date()
    if readiness is None:
        gate = _default_readiness(
            task_id,
            spec,
            business_day,
            now,
            state=state,
            registration=registration,
            tasks=tasks,
            cross_day=cross_day,
        )
    else:
        gate = readiness(task_id, spec, business_day, now)
    status = getattr(gate, "status", None)
    reason = str(getattr(gate, "reason", "") or "")
    if status != "ready":
        raise ManualApprovalError(
            ERROR_INPUT_NOT_READY, f"输入未就绪（{status or 'unknown'}）: {reason}"
        )
    evidence = getattr(gate, "evidence", None)
    if not isinstance(evidence, Mapping):
        raise ManualApprovalError(ERROR_INPUT_NOT_READY, "readiness 证据不是映射")
    return gate, _jsonable(dict(evidence), code=ERROR_INPUT_NOT_READY, what="输入证据")


def _receipt_path(state: Path, business_day: date, task_id: str, approved_at: datetime) -> Path:
    directory = state.joinpath(*APPROVAL_DIR, business_day.isoformat())
    stem = f"{_SAFE_NAME.sub('_', task_id)}-{approved_at.strftime('%Y%m%dT%H%M%S%z')}"
    candidate = directory / f"{stem}.json"
    index = 1
    while candidate.exists():
        candidate = directory / f"{stem}-{index}.json"
        index += 1
    return candidate


def _receipt_bytes(receipt: Mapping[str, Any]) -> bytes:
    """与 ``atomic_write_json`` 的文本模式输出逐字节一致（含平台换行翻译）。"""
    return (
        json.dumps(receipt, ensure_ascii=False, indent=2, allow_nan=False)
        .replace("\n", os.linesep)
        .encode("utf-8")
    )


def _receipt_payload(
    *,
    task_id: str,
    business_day: date,
    slot: str,
    operator: str,
    operator_source: str,
    reason: str,
    ticket: str,
    approved_at: datetime,
    expires_at: datetime,
    window_hours: float,
    registration_id: str,
    manifest_sha256: str,
    state_root: Path,
    input_evidence: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "kind": "manual_approval",
        "task": task_id,
        "business_day": business_day.isoformat(),
        "slot": slot,
        "operator": operator,
        "operator_source": operator_source,
        "reason": reason,
        "ticket": ticket,
        "approved_at": approved_at.isoformat(),
        "expires_at": expires_at.isoformat(),
        "window_hours": window_hours,
        "registration_id": registration_id,
        "manifest_sha256": manifest_sha256,
        "state_root": str(state_root),
        "deadline_basis": "next_trading_day+09:15",
        "input_evidence": dict(input_evidence),
        "input_evidence_sha256": _sha256_json(input_evidence),
    }


def _claim_detail(
    *,
    task_id: str,
    slot: str,
    registration_id: str,
    physical_task_name: str,
    approved_at: datetime,
    expires_at: datetime,
    operator: str,
    reason: str,
    ticket: str,
    receipt_path: Path,
    receipt_sha256: str,
    input_evidence: Mapping[str, Any],
) -> dict[str, Any]:
    detail: dict[str, Any] = {
        "invocation_id": uuid.uuid4().hex,
        "registration_id": registration_id,
        "claimed_at": approved_at.isoformat(),
        "input_evidence": dict(input_evidence),
        "submission_pending": True,
        "task_id": task_id,
        "slot": slot,
        "manual_approval": {
            "operator": operator,
            "reason": reason,
            "ticket": ticket,
            "approved_at": approved_at.isoformat(),
            "expires_at": expires_at.isoformat(),
            "receipt_path": str(receipt_path),
            "receipt_sha256": receipt_sha256,
        },
    }
    if physical_task_name != task_id:
        detail["physical_task_name"] = physical_task_name
    return detail


def _install_claim(
    ledger: SlotLedger, task_id: str, slot: str, detail: Mapping[str, Any]
) -> dict[str, Any]:
    """复用 SlotLedger 造 claim；显式终态以 CAS 重建且保留原终态证据。"""
    existing = ledger.read(task_id, slot)
    if existing is None or existing[0] in {"waiting", "blocked"}:
        if ledger.claim(task_id, slot, detail):
            return dict(detail)
        raise ManualApprovalError(ERROR_SLOT_NOT_CLAIMABLE, "原槽已有不可覆盖的历史或隔离记录")
    status, raw = existing
    if status in _ACTIVE_STATUSES:
        raise ManualApprovalError(ERROR_SLOT_ACTIVE, f"原槽仍有活跃所有者: {status}")
    if status == "completed":
        raise ManualApprovalError(ERROR_SLOT_COMPLETED, "原槽已完成，禁止重开")
    if status not in _REVIVABLE_TERMINAL:
        raise ManualApprovalError(ERROR_SLOT_NOT_CLAIMABLE, f"原槽状态不可补录: {status}")
    enriched = {
        **detail,
        "manual_approval": {
            **dict(detail["manual_approval"]),
            "previous_terminal": {"status": status, "detail": raw},
        },
    }
    payload = json.dumps(enriched, ensure_ascii=False, allow_nan=False)
    if not ledger.transition(task_id, slot, (status,), "claimed", payload, expected_detail=raw):
        raise ManualApprovalError(ERROR_SLOT_NOT_CLAIMABLE, "原槽终态重建 CAS 失败或槽位已隔离")
    return enriched


def _physical_task_state(name: str) -> str:
    """SCH-03 收据启用≠物理可跑；复用派发器唯一探测，不可得按 unknown 保留原提交路径。"""
    try:
        from scripts.project_scheduler import windows_task_availability
    except ImportError:
        return "unknown"
    return windows_task_availability(name)


def _run_windows_task(name: str) -> None:
    """与派发器一致地触发已注册的 Windows 任务。"""
    try:
        from scripts.project_scheduler import _run_windows_task as launch
    except ImportError:
        launch = _run_schtasks
    launch(name)


def _run_schtasks(name: str) -> None:
    result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，任务名来自注册收据
        ["schtasks", "/run", "/tn", name],
        capture_output=True,
        timeout=_SCHTASKS_RUN_TIMEOUT_S,
        check=False,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if result.returncode:
        raise RuntimeError(f"{name}: schtasks rc={result.returncode}")


def _assert_fence_available(state: Path) -> None:
    """注册围栏内（不可得）拒绝执行，不做自旋等待。"""
    try:
        with submission_guard(state):
            pass
    except (OSError, SubmissionUnavailable) as exc:
        raise ManualApprovalError(
            ERROR_FENCE_UNAVAILABLE, f"注册围栏不可得，拒绝人工批复: {exc}"
        ) from exc


def _reject_stuck_claim(
    ledger: SlotLedger, task_id: str, slot: str, detail: Mapping[str, Any], why: str
) -> None:
    rejected = {
        **dict(detail),
        "submission_pending": False,
        "not_started": True,
        "reason": why,
    }
    ledger.transition(
        task_id,
        slot,
        ("claimed",),
        "rejected",
        json.dumps(rejected, ensure_ascii=False, allow_nan=False),
        expected_detail=json.dumps(detail, ensure_ascii=False, allow_nan=False),
    )


def approve(
    task_id: str,
    business_day: date | str,
    *,
    operator: str,
    reason: str,
    ticket: str,
    now: datetime | None = None,
    state_root: Path | str | None = None,
    root: Path | str | None = None,
    dry_run: bool = False,
    readiness: Callable[..., Any] | None = None,
    launch: Callable[[str], Any] | None = None,
) -> dict[str, Any]:
    """批准一次业务日补录并创建带派发血缘的 claim（或仅 dry-run 打印）。

    Args:
        task_id: 已登记任务名。
        business_day: 业务日（``date`` 或 ``YYYY-MM-DD``）。
        operator: 必填，必须是本机可核身份（见 :func:`_verify_operator`）。
        reason: 必填，人工批复原因。
        ticket: 必填，工单/审批号。
        now: 批复时刻；缺省 ``now_cn()``。
        state_root: 状态根；缺省 ``MT_TASK_STATE_ROOT``。
        root: 应用根（含 ``configs/scheduled_tasks.toml``）；缺省本模块上两级。
        dry_run: 只打印将创建的 claim 与收据，不落库、不触发。
        readiness: 测试/调用方注入的输入就绪读取方；缺省真实域 ``readiness``。
        launch: 测试/调用方注入的 Windows 触发器；缺省 ``_run_windows_task``。

    Returns:
        JSON 可序列化的批复结果（含 claim、收据路径/摘要与触发结果）。

    Raises:
        ManualApprovalError: 任一留痕、窗口、注册、输入或触发校验失败。
    """
    operator = _require_text(operator, "operator")
    reason = _require_text(reason, "reason")
    ticket = _require_text(ticket, "ticket")
    if isinstance(business_day, str):
        try:
            business_day = date.fromisoformat(business_day)
        except ValueError as exc:
            raise ManualApprovalError(
                ERROR_BUSINESS_DAY_INVALID, f"业务日须为 YYYY-MM-DD: {business_day!r}"
            ) from exc
    if not isinstance(business_day, date):
        raise ManualApprovalError(ERROR_BUSINESS_DAY_INVALID, "业务日必须是日期")
    if now is None:
        approved_at = now_cn()
    elif not isinstance(now, datetime) or now.tzinfo is None:
        raise ManualApprovalError(ERROR_NOW_INVALID, "now 必须是带时区的 datetime")
    else:
        approved_at = now
    approved_at = approved_at.astimezone(CN_TZ).replace(microsecond=0)
    if business_day > approved_at.date():
        raise ManualApprovalError(ERROR_BUSINESS_DAY_FUTURE, "不能批复未来业务日")
    expires_at = approval_deadline(business_day)
    if approved_at >= expires_at:
        raise ManualApprovalError(
            ERROR_WINDOW_CLOSED,
            f"业务日 {business_day} 的正常完成界限已于 {expires_at.isoformat()} 过去",
        )
    window_hours = _window_hours_for(business_day, expires_at)
    operator, operator_source = _verify_operator(operator)
    state = _resolve_state_root(state_root)
    app_root = _resolve_root(root)
    registration = _load_registration(task_id, state=state, root=app_root)
    refuse_if_held(state, task_id, registration.spec, approved_at, ManualApprovalError)
    physical_state = _physical_task_state(registration.physical_task_name)
    if physical_state in {"disabled", "missing"}:
        raise ManualApprovalError(
            ERROR_TASK_DISABLED,
            f"物理计划任务 task_{physical_state}: {registration.physical_task_name}；须先启用，"
            "或改走不入派发血缘的人工裸跑（intensity 记 manual_no_contract，不可晋级）",
        )
    spec = registration.spec
    if approved_at.date() != business_day and task_id not in CROSS_DAY_TASKS:
        raise ManualApprovalError(
            ERROR_TASK_UNSUPPORTED,
            f"任务 {task_id} 不在跨业务日补录白名单，禁止跨日重跑",
        )
    window = _slot_for_business_day(spec, business_day)
    if approved_at < window.scheduled:
        raise ManualApprovalError(
            ERROR_TOO_EARLY,
            f"原槽 {window.scheduled.isoformat()} 尚未到点，人工批复不得提前跑批",
        )
    try:
        gate, input_evidence = _evaluate_readiness(
            task_id,
            spec,
            business_day,
            approved_at,
            state=state,
            registration=registration.receipt,
            tasks=registration.tasks,
            readiness=readiness,
        )
    except ManualApprovalError:
        raise
    except Exception as exc:
        raise ManualApprovalError(ERROR_INPUT_NOT_READY, f"输入证据不可得: {exc}") from exc
    receipt = _receipt_payload(
        task_id=task_id,
        business_day=business_day,
        slot=window.slot,
        operator=operator,
        operator_source=operator_source,
        reason=reason,
        ticket=ticket,
        approved_at=approved_at,
        expires_at=expires_at,
        window_hours=window_hours,
        registration_id=registration.registration_id,
        manifest_sha256=registration.manifest_sha256,
        state_root=state,
        input_evidence=input_evidence,
    )
    receipt_path = _receipt_path(state, business_day, task_id, approved_at)
    receipt_sha256 = hashlib.sha256(_receipt_bytes(receipt)).hexdigest()
    detail = _claim_detail(
        task_id=task_id,
        slot=window.slot,
        registration_id=registration.registration_id,
        physical_task_name=registration.physical_task_name,
        approved_at=approved_at,
        expires_at=expires_at,
        operator=operator,
        reason=reason,
        ticket=ticket,
        receipt_path=receipt_path,
        receipt_sha256=receipt_sha256,
        input_evidence=input_evidence,
    )
    result: dict[str, Any] = {
        "ok": True,
        "dry_run": dry_run,
        "task": task_id,
        "business_day": business_day.isoformat(),
        "slot": window.slot,
        "invocation_id": detail["invocation_id"],
        "receipt_path": str(receipt_path),
        "receipt_sha256": receipt_sha256,
        "window_hours": window_hours,
        "expires_at": expires_at.isoformat(),
        "claim_detail": detail,
        "receipt": receipt,
        "readiness_reason": getattr(gate, "reason", ""),
        "physical_task_state": physical_state,
    }
    if dry_run:
        return result

    _assert_fence_available(state)
    ledger = SlotLedger(state / "data/project_schedule.sqlite")
    final_detail: dict[str, Any] | None = None
    attempted: dict[str, Any] | None = None
    try:
        with submission_guard(state):
            current = _load_registration(
                task_id,
                state=state,
                root=app_root,
                registration_id=registration.registration_id,
            )
            if current.manifest_sha256 != registration.manifest_sha256:
                raise ManualApprovalError(
                    ERROR_REGISTRATION_MISMATCH, "批复期间任务清单摘要发生变化"
                )
            refuse_if_held(state, task_id, current.spec, approved_at, ManualApprovalError)
            if not ledger.windows_binding_matches(task_id, current.physical_task_name):
                raise ManualApprovalError(
                    ERROR_REGISTRATION_MISMATCH, "物理任务名与现行账本绑定不符"
                )
            if ledger.active_claim(task_id, business_day) is not None:
                raise ManualApprovalError(ERROR_SLOT_ACTIVE, "同任务在业务日已有活跃调用")
            block = primary_revival_block(ledger, task_id, current.tasks, business_day)
            if block is not None:
                raise ManualApprovalError(ERROR_PRIMARY_TAKEN_OVER, block.reason)
            if ledger.pending_windows_requests(physical_task_name=current.physical_task_name):
                raise ManualApprovalError(
                    ERROR_PENDING_WINDOWS_REQUEST, "同物理任务名仍有未决 Windows 请求"
                )
            atomic_write_json(receipt_path, receipt)
            receipt_sha256 = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
            detail = _claim_detail(
                task_id=task_id,
                slot=window.slot,
                registration_id=registration.registration_id,
                physical_task_name=registration.physical_task_name,
                approved_at=approved_at,
                expires_at=expires_at,
                operator=operator,
                reason=reason,
                ticket=ticket,
                receipt_path=receipt_path,
                receipt_sha256=receipt_sha256,
                input_evidence=input_evidence,
            )
            result["receipt_sha256"] = receipt_sha256
            result["invocation_id"] = detail["invocation_id"]
            final_detail = _install_claim(ledger, task_id, window.slot, detail)
            attempted = dict(final_detail)
            attempted.pop("submission_pending", None)
            # start_native_windows_request 只收 slot=None 的手工身份、会丢计划槽血缘；本通道用
            # start_submission(wrapped=False) 持久化带槽原生意图，再由 run_native_windows_request
            # 做 schtasks /run 与记账（与派发器同源）。TODO(ledger): 补 slot 版 native API 后切回。
            raw = ledger.start_submission(
                task_id,
                window.slot,
                json.dumps(final_detail, ensure_ascii=False, allow_nan=False),
                attempted,
                wrapped=False,
            )
            if raw is None:
                _reject_stuck_claim(
                    ledger, task_id, window.slot, final_detail, "原认领已推进或本任务名仍有未决请求"
                )
                raise ManualApprovalError(
                    ERROR_SLOT_NOT_CLAIMABLE, "原认领已推进或本任务名仍有未决请求"
                )
    except ManualApprovalError:
        if receipt_path.is_file() and final_detail is None:
            with suppress(OSError):
                receipt_path.unlink()
        raise
    except (OSError, SubmissionUnavailable, ValueError) as exc:
        if receipt_path.is_file() and final_detail is None:
            with suppress(OSError):
                receipt_path.unlink()
        raise ManualApprovalError(ERROR_LAUNCH_FAILED, f"批复落账失败: {exc}") from exc

    if final_detail is None or attempted is None:
        raise ManualApprovalError(ERROR_LAUNCH_FAILED, "批复 claim 未完成落账")
    request = native_scheduled_request(task_id, window.slot, attempted)
    launch_fn = launch or _run_windows_task
    outcome = run_native_windows_request(ledger, request, launch_fn)
    result["launch_outcome"] = outcome
    exact = ledger.read(task_id, window.slot)
    if exact is not None:
        try:
            result["claim_detail"] = json.loads(exact[1])
        except (TypeError, ValueError):
            result["claim_detail"] = final_detail
    if outcome.startswith(("rejected", "waiting")):
        raise ManualApprovalError(ERROR_LAUNCH_FAILED, f"Windows 请求未受理: {outcome}")
    return result


# ---------------------------------------------------------------------------
# runner / 业务入口共用的 claim 校验
# ---------------------------------------------------------------------------


def _parse_instant(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"{field}缺失")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"{field}不可解析: {value!r}") from exc
    if parsed.tzinfo is None:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"{field}必须带时区")
    return parsed.astimezone(CN_TZ)


def _check_receipt(
    record: Mapping[str, Any], manual: Mapping[str, Any]
) -> tuple[dict[str, Any], datetime, datetime, date, float]:
    """校验批复收据与 claim 的绑定，返回收据与解析后的时间。"""
    receipt_path_raw = manual.get("receipt_path")
    receipt_sha256 = manual.get("receipt_sha256")
    if not isinstance(receipt_path_raw, str) or not receipt_path_raw:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据路径缺失")
    if not isinstance(receipt_sha256, str) or _HEX64.fullmatch(receipt_sha256) is None:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据摘要非法")
    receipt_path = Path(receipt_path_raw)
    if not receipt_path.is_absolute() or not receipt_path.is_file():
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据不存在或非绝对路径")
    try:
        receipt_bytes = receipt_path.read_bytes()
        receipt = json.loads(receipt_bytes)
    except (OSError, TypeError, ValueError) as exc:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"批复收据不可读: {exc}") from exc
    if hashlib.sha256(receipt_bytes).hexdigest() != receipt_sha256:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据 SHA256 与 claim 不一致")
    if not isinstance(receipt, dict):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据不是对象")
    required = _RECEIPT_FIELDS
    missing = [key for key in required if key not in receipt]
    if missing:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"批复收据缺字段: {missing}")
    for key in ("operator", "reason", "ticket"):
        if (
            not isinstance(receipt.get(key), str)
            or not receipt[key].strip()
            or not isinstance(manual.get(key), str)
            or manual[key] != receipt[key]
        ):
            raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"批复 {key} 与收据不一致")
    if receipt.get("kind") != "manual_approval":
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据类型不符")
    business_day_raw = receipt.get("business_day")
    try:
        business_day = date.fromisoformat(str(business_day_raw))
    except ValueError as exc:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复业务日不可解析") from exc
    approved_at = _parse_instant(receipt.get("approved_at"), "approved_at")
    expires_at = _parse_instant(receipt.get("expires_at"), "expires_at")
    if approved_at != _parse_instant(manual.get("approved_at"), "manual.approved_at"):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复时刻与 claim 不一致")
    if expires_at != _parse_instant(manual.get("expires_at"), "manual.expires_at"):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复截止与 claim 不一致")
    window_hours = receipt.get("window_hours")
    if (
        isinstance(window_hours, bool)
        or not isinstance(window_hours, (int, float))
        or not math.isfinite(float(window_hours))
        or float(window_hours) <= 0
    ):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复窗口小时数非法")
    window_hours = float(window_hours)
    if expires_at != approval_deadline(business_day):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复截止与业务日不守恒")
    if abs(window_hours - _window_hours_for(business_day, expires_at)) > 1e-6:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复窗口小时数与业务日不守恒")
    if approved_at >= expires_at:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复时刻晚于自身截止")
    if receipt.get("task") != record.get("task_id") or receipt.get("slot") != record.get("slot"):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复任务或槽与 claim 不一致")
    if receipt.get("registration_id") != record.get("registration_id"):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复注册身份与 claim 不一致")
    manifest_sha256 = receipt.get("manifest_sha256")
    if not isinstance(manifest_sha256, str) or _HEX64.fullmatch(manifest_sha256) is None:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复清单摘要非法")
    evidence = record.get("input_evidence")
    if not isinstance(evidence, Mapping) or receipt.get("input_evidence") != evidence:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复输入证据与 claim 不一致")
    if receipt.get("input_evidence_sha256") != _sha256_json(evidence):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复输入证据摘要不一致")
    state_root_raw = receipt.get("state_root")
    if not isinstance(state_root_raw, str) or not state_root_raw:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复状态根缺失")
    state_root = Path(state_root_raw)
    if not state_root.is_absolute():
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复状态根必须绝对")
    expected_dir = state_root.joinpath(*APPROVAL_DIR, business_day.isoformat())
    if receipt_path.parent != expected_dir:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据路径越界")
    try:
        if receipt_path.resolve(strict=True) != receipt_path:
            raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复收据经过重定向")
    except OSError as exc:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, f"批复收据路径不可解析: {exc}") from exc
    return receipt, approved_at, expires_at, business_day, window_hours


def validate_manual_approval_claim(
    spec: Mapping[str, Any], slot: str, now: datetime, record: Mapping[str, Any]
) -> SlotWindow:
    """runner / 业务入口的独立窗口校验：只对带 ``manual_approval`` 的 claim 生效。

    普通 claim 永远不会进入本函数；本函数不读取、也不修改原槽的
    ``catchup_deadline`` 语义，只核批复收据本身是否仍有效、是否仍绑定原槽。
    """
    if now.tzinfo is None:
        raise ValueError("业务入口必须带时区")
    now = now.astimezone(CN_TZ)
    manual = record.get("manual_approval")
    if not isinstance(manual, Mapping):
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复块结构非法")
    if record.get("slot") != slot:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "claim 槽身份不完整")
    invocation_id = record.get("invocation_id")
    if not isinstance(invocation_id, str) or not invocation_id:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "claim 缺派发调用身份")
    receipt, approved_at, expires_at, business_day, _ = _check_receipt(record, manual)
    claimed_at = _parse_instant(record.get("claimed_at"), "claimed_at")
    if claimed_at != approved_at:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "claim 时刻与批复时刻不一致")
    slot_at = _parse_instant(slot, "slot")
    if slot_at.date() != business_day:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "claim 槽与批复业务日不一致")
    if now < approved_at:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复时刻尚未到达")
    if now >= expires_at:
        raise ManualApprovalError(
            ERROR_WINDOW_CLOSED, f"补录窗口已于 {expires_at.isoformat()} 关闭"
        )
    if not spec.get("enabled", True):
        raise ManualApprovalError(ERROR_TASK_DISABLED, "任务已禁用")
    if spec.get("type") == "minute":
        raise ManualApprovalError(ERROR_TASK_UNSUPPORTED, "分钟任务不支持人工批复")
    original = slot_window(spec, datetime.combine(business_day, time(23, 59, 59), CN_TZ))
    if original is None or original.slot != slot:
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复槽不是业务日已声明槽")
    if approved_at < original.scheduled:
        raise ManualApprovalError(ERROR_TOO_EARLY, "批复早于原槽计划时刻")
    if receipt.get("expires_at") != expires_at.isoformat():
        raise ManualApprovalError(ERROR_RECEIPT_INVALID, "批复截止文本不一致")
    return SlotWindow(slot, original.scheduled, expires_at, expires_at, None)


def _print_json(payload: Mapping[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task", required=True)
    parser.add_argument("--business-day", required=True)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--ticket", required=True)
    parser.add_argument("--state-root", type=Path, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = approve(
            args.task,
            args.business_day,
            operator=args.operator,
            reason=args.reason,
            ticket=args.ticket,
            state_root=args.state_root,
            dry_run=args.dry_run,
        )
    except ManualApprovalError as exc:
        _print_json({"ok": False, "code": exc.code, "message": exc.message})
        return 2
    _print_json(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
