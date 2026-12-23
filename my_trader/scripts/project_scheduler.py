#!/usr/bin/env python3
"""系统时钟驱动北京时间排程；Windows 只负责进程保活和执行动作。"""

from __future__ import annotations

import argparse
import logging
from contextlib import AbstractContextManager, ExitStack, closing, contextmanager
import hashlib
import importlib
import math
import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import time
import tomllib
import uuid
from pathlib import Path
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import Any, Callable, Literal, Mapping, Sequence, cast

_LOG = logging.getLogger(__name__)

_ROOT = Path(__file__).resolve().parent.parent
# 安装态 embedded Python 带 python313._pth：脚本目录不会自动进入 sys.path，
# 且 PYTHONPATH 被忽略；同级模块（register_common）必须显式自举。
_SCRIPTS = Path(__file__).resolve().parent
for _path in (_ROOT, _SCRIPTS):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from my_trader_pkg.common.atomic_io import (
    cleanup_stale_temp_files,
    replace_with_rename_fallback,
)
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.operator_hold import (
    HOLD_DETAIL_PREFIX,
    ActiveHolds,
    HoldRegistryReader,
    active_holds,
    submission_refusal,
)
from my_trader_pkg.common.project_schedule import (
    ALL_DISABLED_DISPATCH_CONTROL,
    EXECUTION_CONTRACT_VERSION,
    MARKET_COMPONENT_KEY,
    REGISTRATION_RECEIPT,
    SlotLedger,
    SubmissionUnavailable,
    dispatch_due,
    requires_runner,
    slot_window,
    task_schedules,
    validate_claim_window,
    failed_attempt_is_drained,
    submission_guard,
)
from my_trader_pkg.common.dispatcher_selfheal import (
    HOST_LOCK_RELEASE_TIMEOUT_S,
    HOST_TAKEOVER_AUDIT,
    HostHeartbeat,
    judge_wedged_host,
    launch_chain_problems,
    read_host_heartbeat,
    record_host_takeover,
    terminate_verified_host,
)
from my_trader_pkg.common.project_schedule_control import HOST_OWNER_LOCK, SUBMISSION_LOCK_WAIT
from my_trader_pkg.common.project_schedule_readiness import (
    ClaimSubmitter,
    ReadinessThrottle,
    narrow_window,
)
from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown

# 物理可用性判据的唯一实现在 common.windows_task_state；本模块保留同名入口供派发主循环、
# 人工批复通道与既有测试替换点使用，不得在此另写一份判据。
from my_trader_pkg.common.windows_task_state import (
    PHYSICAL_QUERY_FAILED,
    decode_schtasks_output,
    windows_task_availability,
    windows_task_availability_snapshot,
)

TASK_NAME = "mynautilustrader_project_scheduler"
RECEIPT_NAME = REGISTRATION_RECEIPT
# schtasks /run 是到任务计划服务的 RPC；高负载时 15s 会把已受理/排队的请求误判为
# 提交超时（2026-11-16 现场：槽位 unknown 的 detail 为 "timed out after 15 seconds"）。
# 60s 是客户端预算，是否运行以包装动作的同次台账状态为准。
SCHTASKS_RUN_TIMEOUT_S = 60.0
#: 心跳只做可观测性的「已受理长期无终态」口径，不得并入 dispatch_ok。
SUBMITTED_STALE_AFTER_S = 2 * 60 * 60
#: 当日禁用名单的当前态复核间隔（秒）。心跳按秒写，只有缺本轮探测事实时才按该间隔
#: 批量复核一次物理态（一次枚举约 1 秒），避免每拍都枚举全部计划任务。
DISABLED_TODAY_RECHECK_S = 60.0
# 已提交登记的重复启动走短等待。准备态须给合法换轮留出交接时间。
HOST_LOCK_STARTUP_TIMEOUT_S = 8.0
REGISTRATION_HEARTBEAT_TIMEOUT_S = 20
HEARTBEAT_INTERVAL_S = 1
#: 单次 schtasks 子进程客户端上限（/run 与 /query 均为 60s）。
HOST_SCHTASKS_CALL_BUDGET_S = SCHTASKS_RUN_TIMEOUT_S
#: 轮内进度文件：只写 host 身份/round/beat/ts，**不覆盖主心跳**（主心跳的 outcomes
#: 仍是上一完整轮语义，等待它的既有消费者不会被轮内进度提前兑现）。
HOST_PROGRESS_NAME = "data/project_scheduler.progress.json"
#: 只属于「完整轮结论」的心跳字段：轮内进度 beat 不得复制它们，否则长轮期内
#: 上一轮的失败证据会被当成当前结论（连续失败后转入长轮恢复时误判硬失败）。
_ROUND_OUTCOME_HEARTBEAT_KEYS = (
    "ok",
    "last_clean_round_at",
    "round_error_streak",
    "waiting_for_registration",
)
#: 楔死阈值：健康轮的进度 beat 至少每完成一次 schtasks 调用推进一次（可用性探测前后、
#: 每次 launch 前后、孤儿请求复核前后），故两次 beat 间隔不超过一次 60s 客户端上限；
#: 阈值覆盖 3 个连续最大调用 + 2 个心跳间隔（3*60 + 2*1 = 182s），而不是拍「单轮最坏预算」。
HOST_WEDGE_STALE_S = 3 * HOST_SCHTASKS_CALL_BUDGET_S + 2 * HEARTBEAT_INTERVAL_S
# 原生 /run 客户端超时后任务计划服务仍可能稍后才受理；已启用任务至少等这个宽限仍无
# 启动事实，才判「请求未被消费」。2026-11-26 生产：温度计 14:15 的 unknown 请求让同
# 任务名后续所有槽位静默不派发，直到人工结清。
UNSTARTED_REQUEST_GRACE_S = 900.0


def validated_task_allowlist(receipt: dict, manifest: dict) -> frozenset[str] | None:
    """Absent preserves legacy policy; an explicit list is a fail-closed upper bound."""
    if not isinstance(receipt, dict):
        raise ValueError("invalid registration receipt")
    if "task_allowlist" not in receipt:
        return None
    value = receipt["task_allowlist"]
    if not isinstance(value, list) or any(not isinstance(name, str) for name in value):
        raise ValueError("invalid task_allowlist schema")
    if len(value) != len(set(value)) or any(name not in manifest for name in value):
        raise ValueError("duplicate or unknown task_allowlist member")
    return frozenset(value)


def registered_windows_names(receipt: Mapping) -> dict[str, str]:
    """登记缺省使用逻辑名；永久轮换后的物理名可沿用至原生动作。"""
    names = receipt.get("windows_task_names", {})
    if not isinstance(names, dict) or any(
        task not in receipt.get("tasks", ()) or not isinstance(name, str) or not name
        for task, name in names.items()
    ):
        raise ValueError("物理任务登记映射无效")
    values = [windows_task_name_key(names.get(task, task)) for task in receipt.get("tasks", ())]
    if len(set(values)) != len(values):
        raise ValueError("物理任务登记映射重名")
    return names


def task_registration(receipt: Mapping, task: str) -> tuple:
    """同轮同任务的接管合同；其他任务的物理名称变化无需中断本任务。"""
    allowed = receipt.get("task_allowlist")
    return (
        receipt.get("registration_state"),
        receipt.get("registration_id"),
        receipt.get("execution_contract_version"),
        receipt.get("wrapper_fence_sha256"),
        receipt.get("manifest_sha256"),
        receipt.get("runtime_env", {}),
        receipt.get("dispatcher_enabled", True),
        task in receipt.get("tasks", ()),
        task in receipt.get("disabled_tasks", ()),
        allowed is None or task in allowed,
        receipt.get("actions", {}).get(task),
        receipt.get("wrapper_arguments", {}).get(task),
        registered_windows_names(receipt).get(task, task),
    )


def all_tasks_disabled_control(tasks: Mapping[str, Mapping], receipt: Mapping) -> str | None:
    """全禁用必须显式阻断；防止注册快照污染让派发器静默零派发。"""
    registered = receipt.get("tasks", ())
    disabled = receipt.get("disabled_tasks", ())
    if (
        isinstance(registered, (list, tuple))
        and registered
        and isinstance(disabled, (list, tuple))
        and set(registered) <= set(disabled)
    ):
        return ALL_DISABLED_DISPATCH_CONTROL
    if tasks and not any(spec.get("enabled", True) for spec in tasks.values()):
        return ALL_DISABLED_DISPATCH_CONTROL
    return None


def input_readiness(task_id, spec, slot_day, now, **registration):
    """域读取方复用原产物/质量判据；调度层不自造输入 PASS。"""
    from my_trader_pkg.intel.project_dispatch_evidence import readiness

    return readiness(task_id, spec, slot_day, now, **registration)


def execution_proof(task_id, slot_day, record):
    from my_trader_pkg.intel.project_dispatch_evidence import execution_proof as read_proof

    return read_proof(task_id, slot_day, record)


def strict_trading_day(day):
    from my_trader_pkg.market.trading_session import calendar_degraded_for, is_trading_day_strict

    if calendar_degraded_for(day):
        raise ValueError("严格交易日日历不可得或超出覆盖期")
    return is_trading_day_strict(day)


@contextmanager
def registered_submission(state: Path, registration_id: str, *, manifest_sha256: str | None = None):
    """慢读和 RPC 返回后只在仍有效的登记下推进本槽。"""
    with submission_guard(state):
        current = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
        if (
            current.get("registration_state") != "committed"
            or current.get("registration_id") != registration_id
            or (manifest_sha256 is not None and current.get("manifest_sha256") != manifest_sha256)
        ):
            raise SubmissionUnavailable("注册事务尚未提交或提交者身份已失效")
        yield


def _run_windows_task(name: str) -> None:
    result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，任务名经注册收据绑定且 shell=False
        ["schtasks", "/run", "/tn", name],
        capture_output=True,
        timeout=SCHTASKS_RUN_TIMEOUT_S,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if result.returncode:
        raise RuntimeError(f"{name}: schtasks rc={result.returncode}")


def skip_unavailable_due(
    tasks: Mapping[str, Mapping],
    now: datetime,
    ledger: SlotLedger,
    windows_names: Mapping[str, str],
    guard: Callable[[], AbstractContextManager],
    operator_holds: Mapping[str, str] | None = None,
    *,
    progress: Callable[[], None] | None = None,
    observed: dict[str, str] | None = None,
) -> tuple[dict[str, Mapping], dict[str, str]]:
    """明确禁用/缺失的物理任务先记终态并移出本轮派发。

    只处理「已到期且仍在启动窗口内」的槽；已过窗口的槽交给 ``dispatch_due``
    记 missed。物理状态不可判（批量枚举与单查都超时/失败、权限、非 Windows）时
    必须 fail-closed：不派发，槽位记 ``blocked`` 并留 ``task_probe_unknown`` 明细，
    下一拍可重试（窄窗槽首次不可判记 ``waiting``，连续第二次才 ``blocked``，A-09）；既不把「不知道」当禁用而写 ``skipped`` 假终态，也不当作正常放行。

    ``operator_holds``（任务名 → 人工停用登记编号）里的任务走同一路径记 ``skipped``，
    ``detail=operator_hold:<编号>``，不做物理探测；outcome 不以「目标任务已禁用」开头，
    因此不计入心跳 ``physically_disabled``，也不拉低 ``dispatch_ok``。

    ``observed`` 是本轮物理探测事实的出口（物理任务名 → 状态），供心跳复用，避免为
    判断当日禁用名单是否已恢复而重复枚举计划任务。
    """
    dispatchable: dict[str, Mapping] = {}
    outcomes: dict[str, str] = {}
    held = operator_holds or {}
    due_by_task: dict[str, list[tuple[str, bool]]] = {}
    probe_names: list[str] = []
    for name, spec in tasks.items():
        physical = windows_names.get(name, name)
        due: list[tuple[str, bool]] = []
        if ledger.windows_binding_matches(name, physical):
            for schedule in task_schedules(spec):
                try:
                    window = slot_window(schedule, now)
                except (KeyError, TypeError, ValueError):
                    window = None  # 合同错误交给 dispatch_due 统一报 blocked
                if window is not None and now < window.deadline:
                    due.append((window.slot, narrow_window(window.scheduled, window.deadline)))
        if not due:
            dispatchable[name] = spec
            continue
        due_by_task[name] = due
        if name not in held:
            probe_names.append(physical)
    # SCH-N10：同一轮只取一次带时点的物理状态快照；多个任务不再逐个串行查询。
    # 批量枚举超时时 common.windows_task_state 会按任务并发回退单查；单查也不可得
    # 的任务保持 unknown，下面按 fail-closed 记 blocked，不再当作正常放行派发。
    states: dict[str, str] = {}
    probe_reason: str | None = None
    beat = progress or (lambda: None)
    if probe_names:
        beat()
        if len(probe_names) == 1:
            physical = probe_names[0]
            try:
                states[physical] = windows_task_availability(physical)
            except Exception:
                _LOG.warning("计划任务可用性探测异常，按不可判处理: %s", physical, exc_info=True)
                states[physical] = "unknown"
                probe_reason = PHYSICAL_QUERY_FAILED
        else:
            try:
                snapshot = windows_task_availability_snapshot(probe_names)
                states = {physical: snapshot.state(physical) for physical in probe_names}
                probe_reason = snapshot.reason
                if snapshot.reason:
                    _LOG.warning("计划任务可用性批量探测降级: %s", snapshot.reason)
            except Exception:
                _LOG.warning("计划任务可用性批量探测异常，按不可判处理", exc_info=True)
                states = dict.fromkeys(probe_names, "unknown")
                probe_reason = PHYSICAL_QUERY_FAILED
        beat()
    if observed is not None:
        observed.update(states)
    for name, due in due_by_task.items():
        spec = tasks[name]
        physical = windows_names.get(name, name)
        hold_id = held.get(name)
        if hold_id is not None:
            detail = f"{HOLD_DETAIL_PREFIX}{hold_id}"
            outcome = f"skipped: 人工停用 {detail}"
        else:
            state = states.get(physical, "unknown")
            if state == "unknown":
                # 不可判（批量枚举与单查都超时/失败、权限、非 Windows）必须 fail-closed：
                # 不派发、不写 skipped 假终态，按 blocked 留痕等下一拍重试。
                reason = probe_reason or PHYSICAL_QUERY_FAILED
                detail = f"task_probe_unknown: {physical}: {reason}"
                outcome = f"blocked: 计划任务可用性不可判({reason}): {physical}"
            elif state not in {"disabled", "missing"}:
                dispatchable[name] = spec
                continue
            else:
                detail = f"task_{state}: {physical}"
                reason = "已禁用" if state == "disabled" else "不存在"
                outcome = f"skipped: 目标任务{reason}: {physical}"
        status = "blocked" if outcome.startswith("blocked:") else "skipped"
        retried: list[bool] = []
        for slot, narrow in due:
            try:
                with guard():
                    # F3（#11716 审计）：移出本轮的任务（人工挂起 / 物理禁用 / 不可判）同样回收
                    # 已退出 runner 的孤儿 running 槽，判据与 dispatch_due 同源；只写账本真值，不派发。
                    ledger.reap_orphaned_running(name, None, now)
                    existing = ledger.read(name, slot)
                    # A-09：窄窗槽首次探测不可判记 waiting、下一拍重探；连续不可判才 blocked。
                    retry = (
                        status == "blocked"
                        and narrow
                        and (existing is None or existing[0] in {"waiting", "blocked"})
                        and not _probe_failed(existing)
                    )
                    retried.append(retry)
                    if existing is None or existing[0] in {"waiting", "blocked"}:
                        ledger.observe(name, slot, "waiting" if retry else status, detail)
                    elif existing[0] == "claimed" and status == "skipped":
                        ledger.transition(
                            name,
                            slot,
                            ("claimed",),
                            "skipped",
                            detail,
                            expected_detail=existing[1],
                        )
            except (OSError, SubmissionUnavailable) as exc:
                outcomes["__control__"] = f"{SUBMISSION_LOCK_WAIT}: {exc}"
                return dispatchable, outcomes
        if retried and all(retried):
            outcome = f"waiting: {outcome.removeprefix('blocked: ')}；下一拍重探"
        outcomes[name] = outcome
    return dispatchable, outcomes


def _probe_failed(existing: tuple[str, str] | None) -> bool:
    """该槽此前已因物理探测不可判记过 waiting/blocked（再不可判即 blocked，不再降回 waiting）。

    带恢复授权的槽明细是 JSON，``observe`` 把本拍观测放在 ``dispatch_observation``；
    从中取上一拍明细判，否则恢复槽会永远停在 waiting。
    """
    if existing is None or existing[0] not in {"waiting", "blocked"}:
        return False
    detail = existing[1]
    if detail.startswith("{"):
        try:
            observed = json.loads(detail).get("dispatch_observation") or {}
            detail = str(observed.get("detail", ""))
        except (ValueError, AttributeError):
            _LOG.debug("恢复槽明细不可解析，按未曾探测失败处理", exc_info=True)
            return False
    return detail.startswith("task_probe_")


def stale_submitted_count(database: Path, now: datetime, older_than_s: float) -> int:
    """统计已受理但超过时限仍无终态的槽位；只观测，不参与派发裁决。

    SCH-11：原生直跑（``expects_terminal_result=false``）没有 runner 回传终态，按设计
    永停 submitted，计入只会把指标灌成噪声（现场 610 条全是分钟/巡检原生任务），
    故只统计「本应回传终态」的槽位。

    2026-12-13 现场：7043 条全是 11-21 迁移写入的「按终态收敛」记录——7024 条只有
    ``detail``/``reason``（没有 ``task_id``/``invocation_id``/``claimed_at``），不是提交
    记录；19 条带任务身份但标了 ``not_started``（提交从未开始）。两者都已被人工收敛，
    ``status`` 却仍是 submitted，使指标恒红。故只统计真正的提交记录：JSON 无任务身份，
    或标记 ``not_started``，都不算「已受理但无终态」；无法解析的明细仍按 fail-closed 计入。
    """
    if not database.is_file():
        return 0
    cutoff = (now.astimezone(CN_TZ) - timedelta(seconds=older_than_s)).isoformat()
    try:
        with closing(sqlite3.connect(database)) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM schedule_slots WHERE status='submitted' "
                "AND COALESCE(json_type(CASE WHEN json_valid(detail) THEN detail "
                "ELSE '{}' END, '$.expects_terminal_result'), '') != 'false' "
                "AND (CASE WHEN json_valid(detail) THEN "
                "json_type(detail, '$.task_id') IS NOT NULL ELSE 1 END) "
                "AND (CASE WHEN json_valid(detail) THEN "
                "COALESCE(json_type(detail, '$.not_started'), '') != 'true' ELSE 1 END) "
                "AND COALESCE(json_extract(CASE WHEN json_valid(detail) THEN detail "
                "ELSE '{}' END, '$.claimed_at'), slot) < ?",
                (cutoff,),
            ).fetchone()
    except sqlite3.Error:
        # 只观测指标：读失败不得终止派发循环或改写 dispatch_ok。
        _LOG.warning("submitted_stale_n 读取失败（仅观测，不影响派发）", exc_info=True)
        return 0
    return int(row[0]) if row is not None else 0


#: 心跳里当日 missed 任务名单的上限（计数不封顶，名单只为排障）。
DAY_SUMMARY_TASK_LIMIT = 50
#: 物理任务禁用跳过的台账 detail 前缀（见 ``skip_unavailable_due``）。
TASK_DISABLED_DETAIL_PREFIX = "task_disabled:"


def day_slot_summary(database: Path, day) -> dict[str, object]:
    """当日累计 missed 与物理禁用跳过（SCH-05，只读观测）。

    ``dispatch_due`` 的 missed 只在首次记账那一拍出现在 outcomes 里，物理禁用跳过
    也只在启动窗口内可见；心跳必须给出当日累计，否则错过那一拍就永远看不到。
    """
    summary: dict[str, object] = {
        "missed_today_n": 0,
        "missed_today_tasks": [],
        "physically_disabled_today": [],
    }
    if not database.is_file():
        return summary
    try:
        with closing(
            sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
        ) as conn:
            rows = conn.execute(
                "SELECT task, status, detail FROM schedule_slots WHERE slot LIKE ? "
                "AND (status='missed' OR (status='skipped' AND detail LIKE ?))",
                (f"{day.isoformat()}T%", TASK_DISABLED_DETAIL_PREFIX + "%"),
            ).fetchall()
    except sqlite3.Error:
        _LOG.warning("当日槽位汇总读取失败（仅观测，不影响派发）", exc_info=True)
        summary["day_summary_error"] = True
        return summary
    missed = sorted({task for task, status, _detail in rows if status == "missed"})
    summary["missed_today_n"] = sum(1 for _task, status, _detail in rows if status == "missed")
    summary["missed_today_tasks"] = missed[:DAY_SUMMARY_TASK_LIMIT]
    summary["physically_disabled_today"] = sorted(
        {task for task, status, _detail in rows if status == "skipped"}
    )
    return summary


def split_physically_disabled(
    disabled_today: Sequence[str],
    skipped_now: Sequence[str],
    current: Mapping[str, str],
) -> tuple[list[str], list[str]]:
    """把「当日曾禁用」名单拆成当前仍禁用与今日曾禁用已恢复。

    ``skipped_now`` 是本拍因物理禁用被跳过的任务，本身就是当前禁用的事实；其余任务看
    ``current`` 的当前物理态：只有明确的 ``enabled`` 才算恢复，``disabled`` / ``missing``
    / ``unknown`` 一律按仍禁用处理（fail-closed，不凭缺证据洗白）。

    2026-12-14 现场：升级窗口把 ``intel_theme_radar`` 临时禁用 19 分钟，注册完成即恢复并
    持续派发，但 SCH-05 的当日累计口径仍让 ``dispatch_ok`` 整日为假、槽位告警反复。
    """
    skipped = set(skipped_now)
    disabled: list[str] = []
    recovered: list[str] = []
    for name in sorted(set(disabled_today) | skipped):
        if name in skipped:
            disabled.append(name)
        elif current.get(name) == "enabled":
            recovered.append(name)
        else:
            disabled.append(name)
    return disabled, recovered


class DisabledTodayProbe:
    """按 TTL 缓存「当日曾禁用」任务的当前物理态，供心跳拆分仍禁用/已恢复。

    本轮 ``skip_unavailable_due`` 的探测事实（``observed``，物理名 → 状态）优先；缺事实
    时才查缓存，缓存过期才批量复核。这样分钟级任务的每拍探测都被复用，只有当日名单里
    的非到期任务（如日任务）才按 ``DISABLED_TODAY_RECHECK_S`` 复核一次。
    """

    def __init__(
        self,
        probe: Callable[[Sequence[str]], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
        ttl_s: float = DISABLED_TODAY_RECHECK_S,
    ) -> None:
        # 运行期解析默认探测函数：测试与宿主可在构造前替换模块级实现。
        self._probe = probe or windows_task_availability_snapshot
        self._clock = clock
        self._ttl_s = ttl_s
        self._cache: dict[str, tuple[str, float]] = {}

    def states(
        self,
        names: Sequence[str],
        windows_names: Mapping[str, str],
        *,
        observed: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        """返回逻辑任务名 → 当前物理态；取不到事实时由调用方 fail-closed。"""
        observed = observed or {}
        now = self._clock()
        result: dict[str, str] = {}
        pending: list[str] = []
        for name in names:
            physical = windows_names.get(name, name)
            fresh = observed.get(physical)
            if fresh is not None:
                result[name] = fresh
                continue
            cached = self._cache.get(physical)
            if cached is not None and now - cached[1] < self._ttl_s:
                result[name] = cached[0]
                continue
            pending.append(name)
        if not pending:
            return result
        try:
            snapshot = self._probe([windows_names.get(name, name) for name in pending])
        except Exception:  # noqa: BLE001 —— 复核异常不得打断派发主循环
            # 不可判按 fail-closed 处理，并按 TTL 记住失败，避免每拍重试造成抖动。
            _LOG.warning("当日禁用名单当前态复核异常，按不可判处理", exc_info=True)
            for name in pending:
                physical = windows_names.get(name, name)
                self._cache[physical] = ("unknown", now)
                result[name] = "unknown"
            return result
        for name in pending:
            physical = windows_names.get(name, name)
            state = str(snapshot.state(physical))
            self._cache[physical] = (state, now)
            result[name] = state
        return result


def launch_task(
    name: str, *, registration_id: str | None = None, state: Path | None = None
) -> None:
    try:
        from register_common import log_root
    except ImportError:  # 作为 scripts 包导入时（哨兵/测试）走包内导入
        from scripts.register_common import log_root

    state = state or log_root()
    path = state / RECEIPT_NAME
    receipt = json.loads(path.read_text(encoding="utf-8"))
    if "task_allowlist" in receipt:
        tasks = load_registered_tasks(_ROOT, state, receipt)
        if name not in tasks or not tasks[name].get("enabled", True):
            raise ValueError("task denied by registration policy")
    with submission_guard(state):
        current = json.loads(path.read_text(encoding="utf-8"))
        if (
            task_registration(current, name) != task_registration(receipt, name)
            or current.get("registration_state") != "committed"
            or (registration_id is not None and current.get("registration_id") != registration_id)
        ):
            raise ValueError("注册事务尚未提交或提交者身份已失效")
        bindings = registered_windows_names(current)
        protected = (*current.get("wrapper_arguments", {}), *bindings.values())
        if windows_task_name_key(name) in {windows_task_name_key(item) for item in protected}:
            raise ValueError("包装任务必须经原槽认领提交")
        physical = bindings.get(name, name)
        if name in bindings:
            database = state / "data/project_schedule.sqlite"
            if not database.is_file() or not SlotLedger(database).windows_binding_matches(
                name, physical
            ):
                raise ValueError("手工启动的物理任务名与现行账本绑定不符")
        _run_windows_task(physical)


def request_recovery(
    task_id: str,
    now: datetime,
    *,
    retry_limit: int,
    cooldown_s: float,
    authorized_until: datetime,
    observed_action: Mapping[str, str],
    launch: Callable[[str], bool | None] | None = None,
) -> dict:
    """只桥接现有哨兵恢复政策；只有本轮真实失败且子树已退出才可同槽 CAS。"""
    entered_at = now_cn()
    try:
        from register_common import log_root
    except ImportError:  # 作为 scripts 包导入时（哨兵/测试）走包内导入
        from scripts.register_common import log_root

    def blocked(reason):
        return {"status": "blocked", "reason": reason}

    if not observed_action.get("path") or not isinstance(observed_action.get("arguments"), str):
        return blocked("没有单一 Exec 动作的完整现场观测")
    if now.tzinfo is None or authorized_until.tzinfo is None:
        return blocked("恢复时刻和授权截止必须带时区")
    now, authorized_until = now.astimezone(CN_TZ), authorized_until.astimezone(CN_TZ)
    if (
        type(retry_limit) is not int
        or retry_limit < 1
        or not math.isfinite(cooldown_s)
        or cooldown_s < 0
        or now >= authorized_until
        or now.date() != authorized_until.date()
    ):
        return blocked("原恢复额度、冷却或当日授权窗口无效")
    state = log_root()
    path = state / RECEIPT_NAME
    observed_arguments = observed_action.get("arguments", "")
    if not path.is_file():
        return (
            blocked("包装动作没有接管收据")
            if "project_task_runner.py" in observed_arguments
            else {"status": "not_wrapped"}
        )
    try:
        with submission_guard(state):
            receipt = json.loads(path.read_text(encoding="utf-8"))
        if task_id in receipt.get("tasks", []) and receipt.get("registration_state") != "committed":
            return blocked("已登记任务处于注册入口围栏内")
        expected = receipt.get("wrapper_arguments", {}).get(task_id)
        physical_name = registered_windows_names(receipt).get(task_id, task_id)
        if expected is None:
            return (
                blocked("包装动作不在本轮接管清单")
                if "project_task_runner.py" in observed_arguments
                else {"status": "not_wrapped"}
            )
        if (
            observed_arguments != expected
            or windows_task_name_key(observed_action.get("physical_task_name", task_id))
            != windows_task_name_key(physical_name)
            or observed_action.get("path", "").replace("\\", "/").rsplit("/", 1)[-1].lower()
            != "wscript.exe"
        ):
            return blocked("现场动作与收据包装绑定不一致")
        if not now <= entered_at < authorized_until:
            return blocked("恢复入口实际时刻不在原政策授权窗口")
        tasks = load_registered_tasks(_ROOT, state, receipt)
        if (
            receipt.get("registration_state") != "committed"
            or not receipt.get("dispatcher_enabled", True)
            or not tasks[task_id].get("enabled", True)
        ):
            return blocked("注册尚未提交或用户已禁用任务")
        refusal = submission_refusal(state, task_id, tasks[task_id], now)
        if refusal is not None:
            return blocked(refusal[1])
        ledger = SlotLedger(state / "data/project_schedule.sqlite")
        registration_id = receipt["registration_id"]
        manifest_sha256 = receipt["manifest_sha256"]

        def guard():
            return registered_submission(state, registration_id, manifest_sha256=manifest_sha256)

        with guard():
            if task_registration(
                json.loads(path.read_text(encoding="utf-8")), task_id
            ) != task_registration(receipt, task_id):
                return blocked("恢复核验期间注册身份变化")
            if not ledger.windows_binding_matches(task_id, physical_name):
                return blocked("本任务物理名称正在恢复或登记不匹配")
            ledger.reap_orphaned_running(task_id, None, entered_at)
            if ledger.overlap_blocker(task_id, entered_at.date()) is not None:
                return blocked("同任务仍有未知或活跃所有者")
            latest = ledger.latest(task_id, entered_at.date())
            if latest is None or latest[1] != "failed":
                return blocked("没有本日已执行失败的槽；未知或漏槽不可恢复")
            slot, _, raw = latest
            prior = json.loads(raw)
            if (
                prior.get("registration_id") != receipt["registration_id"]
                or prior.get("task_id") != task_id
                or prior.get("slot") != slot
                or not failed_attempt_is_drained(prior)
            ):
                return blocked("原失败身份或整树退出证据不完整")
            current = now_cn()
            if not now <= current < authorized_until:
                return blocked("认领前实际时刻不在原政策授权窗口")
            window = validate_claim_window(tasks[task_id], slot, current, prior)
            until = min(authorized_until, window.entry_deadline)
            if current >= until:
                return blocked("恢复已过原任务更严截止")
            record = ledger.claim_recovery(
                task_id,
                slot,
                raw,
                receipt["registration_id"],
                current,
                until,
                retry_limit,
                cooldown_s,
            )
            if record is None:
                return blocked("恢复 CAS 失败、当日总额已满或尚在原冷却期")

        def validate(at, candidate):
            return validate_claim_window(tasks[task_id], slot, at, candidate)

        submitter = ClaimSubmitter(
            ledger,
            launch or _run_windows_task,
            guard,
            registration_id,
            manifest_sha256,
            now_cn,
            None,
            None,
        )
        spec = tasks[task_id]
        outcome = submitter.resume(
            task_id,
            slot,
            json.dumps(record, ensure_ascii=False, allow_nan=False),
            current,
            spec,
            wrapped=True,
            binding_required=submitter.requires_binding(
                spec.get("runtime", {}), True, MARKET_COMPONENT_KEY in spec.get("runtime", {})
            ),
            validate=validate,
        )
        if outcome is None or is_unknown(outcome):
            return blocked("原同槽恢复授权不可继续")
        observed = outcome.split(":", 1)[0]
        # 哨兵的 accepted 布尔契约也承认同次真实执行已先推进。
        if observed in {"preparing", "running", "completed", "failed"}:
            observed = "submitted"
        return {
            "status": observed,
            "slot": slot,
            "invocation_id": record["invocation_id"],
            "retry_count": record["recovery_authorization"]["retry_count"],
        }
    except Exception as exc:
        return blocked(f"恢复接管核验失败: {exc}")


class RegistrationManifestMismatch(ValueError):
    """已登记身份存在，但与安装的调度合同失配。"""

    def __init__(self, message: str, installed_sha256: str) -> None:
        super().__init__(message)
        self.installed_sha256 = installed_sha256


def load_registered_tasks(root: Path, state: Path, receipt: dict | None = None) -> dict:
    """只有已完成去日历触发核验的动作可被派发；代码/清单升级须重新注册。"""
    raw = (root / "configs/scheduled_tasks.toml").read_bytes()
    if receipt is None:
        receipt = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
    installed_sha256 = hashlib.sha256(raw).hexdigest()
    if receipt["manifest_sha256"] != installed_sha256:
        raise RegistrationManifestMismatch(
            "任务清单已变化，必须重新核验项目调度注册", installed_sha256
        )
    if receipt.get("execution_contract_version") != EXECUTION_CONTRACT_VERSION:
        raise RegistrationManifestMismatch("调度接管合同版本失配，必须重新注册", installed_sha256)
    manifest = tomllib.loads(raw.decode("utf-8"))["tasks"]
    registered_windows_names(receipt)
    allowed = validated_task_allowlist(receipt, manifest)
    for name in receipt["tasks"]:
        if requires_runner(manifest[name]) and (
            name not in receipt.get("actions", {})
            or name not in receipt.get("wrapper_arguments", {})
        ):
            raise ValueError(f"{name} 缺少现场重验与原动作绑定")
    return {
        name: {**manifest[name], "enabled": False}
        if name in receipt.get("disabled_tasks", [])
        or (allowed is not None and name not in allowed)
        else manifest[name]
        for name in receipt["tasks"]
        if manifest[name].get("dispatch", True) is not False
    }


def reap_unstarted(
    tasks: Mapping[str, Mapping],
    now: datetime,
    registration_id: str,
    ledger: SlotLedger,
    windows_names: Mapping[str, str] | None = None,
) -> None:
    """过期且尚无启动 CAS 的包装槽，原子关掉迟到 wrapper 的执行权。"""
    for task, slot, status, raw in ledger.unconfirmed_starts():
        spec = tasks.get(task)
        if spec is None or not ledger.windows_binding_matches(
            task, (windows_names or {}).get(task, task)
        ):
            continue
        try:
            record = json.loads(raw)
            if (
                not isinstance(record, dict)
                or record.get("started_at")
                or (not requires_runner(spec) and record.get("submission_pending") is not True)
                or not record.get("invocation_id")
                or record.get("task_id") != task
                or record.get("slot") != slot
                or record.get("registration_id") != registration_id
            ):
                continue
            anchor = datetime.fromisoformat(record["claimed_at"])
            window = validate_claim_window(spec, slot, anchor, record)
            deadline = (
                window.deadline
                if record.get("submission_pending") is True
                and not record.get("recovery_authorization")
                else window.entry_deadline
            )
        except (KeyError, TypeError, ValueError) as exc:
            _LOG.debug("旧身份或窗口不可核，保留原活动状态：%s", exc)
            continue
        if now >= deadline:
            record.update(reason="启动截止已过，未取得同次运行凭据", not_started=True)
            ledger.transition(
                task,
                slot,
                (status,),
                "missed",
                json.dumps(record, ensure_ascii=False, allow_nan=False),
                expected_detail=raw,
            )


#: 孤立包装请求复核：只在台账有候选时才起 PowerShell，且同一宿主至多每 5 分钟一次。
ORPHAN_REQUEST_PROBE_INTERVAL_S = 300.0
WINDOWS_RUN_FACT_TIMEOUT_S = 60
#: 任务名来自注册收据；拼进 PowerShell 前仍做白名单，杜绝引号注入。
_TASK_NAME_SAFE = re.compile(r"[A-Za-z0-9_.\- \\]+")
#: ``[string]$task.State`` 是枚举名，与系统语言无关。
_WINDOWS_ACTIVE_STATES = frozenset({"running", "queued"})
#: 能证明「任务此刻确定没有运行/排队」的 State；只有这些状态才允许据「认领后无启动事实」
#: 判 ``/run`` 未被消费。``Unknown``/空态/未登记枚举只说明本次读回不可判，不能当空闲：
#: 2026-11-26 旧请求停在 Unknown/空态，超 900 秒被误判 rejected 并撤占用。
_WINDOWS_IDLE_STATES = frozenset({"ready", "disabled"})


@dataclass(frozen=True)
class WindowsRunFact:
    """计划任务当前状态与最近一次实例启动时刻（UTC；从未运行为 None）。"""

    state: str
    last_run: datetime | None


def windows_task_run_facts(names: Sequence[str]) -> dict[str, WindowsRunFact]:
    """一次 PowerShell 读回多个任务的 State / LastRunTime；任何失败返回空表（按未知处理）。"""
    safe = [name for name in dict.fromkeys(names) if _TASK_NAME_SAFE.fullmatch(name)]
    if not safe:
        return {}
    quoted = ",".join(f"'{name}'" for name in safe)
    script = (
        f"@({quoted}) | ForEach-Object {{ $name = $_; $full = $name.Trim('\\'); "
        "$cut = $full.LastIndexOf('\\'); "
        "if ($cut -ge 0) { $path = '\\' + $full.Substring(0, $cut) + '\\'; "
        "$leaf = $full.Substring($cut + 1) } else { $path = '\\'; $leaf = $full }; "
        "$task = Get-ScheduledTask -TaskPath $path -TaskName $leaf -ErrorAction SilentlyContinue; "
        "if ($task) { $info = $task | Get-ScheduledTaskInfo; [PSCustomObject]@{ Name = $name; "
        "State = [string]$task.State; LastRun = if ($info.LastRunTime -and "
        "$info.LastRunTime.Year -gt 2000) { $info.LastRunTime.ToUniversalTime().ToString('o') } "
        "else { '' } } } } | ConvertTo-Json -Compress"
    )
    try:
        result = subprocess.run(  # nosec B603 B607 —— powershell 固定系统命令，任务名已白名单
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
            capture_output=True,
            timeout=WINDOWS_RUN_FACT_TIMEOUT_S,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        raw = decode_schtasks_output(result.stdout).strip()
        if result.returncode or not raw:
            return {}
        parsed = json.loads(raw)
    except (OSError, subprocess.TimeoutExpired, ValueError):
        _LOG.warning("计划任务运行事实读回失败，孤立请求保持挂起", exc_info=True)
        return {}
    facts: dict[str, WindowsRunFact] = {}
    for item in [parsed] if isinstance(parsed, dict) else parsed:
        try:
            last_run = datetime.fromisoformat(item["LastRun"]) if item["LastRun"] else None
            if last_run is not None and last_run.tzinfo is None:
                continue
            facts[str(item["Name"])] = WindowsRunFact(str(item["State"]), last_run)
        except (KeyError, TypeError, ValueError):
            _LOG.debug("计划任务运行事实条目不可解析，按未知处理: %r", item, exc_info=True)
            continue
    return facts


def settlement_decision(
    claimed_at: str, fact: WindowsRunFact | None, *, now: datetime | None = None
) -> str | None:
    """按 Windows 事实裁定一条未结清请求：``consumed`` / ``rejected`` / ``None``（保持挂起）。

    - ``consumed``：认领之后确有实例启动，且当前既不在运行也不在排队；
    - ``rejected``：认领之后从未启动，且任务处于**可判空闲态**——已禁用（禁用任务不受理
      ``/run``，也不排队），或 Ready 且过了 ``UNSTARTED_REQUEST_GRACE_S`` 宽限仍无启动事实
      （``/run`` 未被消费）；
    - 其余（读回失败、Unknown/空态等状态不可判、运行中、排队、已启用但仍在宽限内）一律
      ``None``。状态不可判只说明这一次读回拿不到结论，不能据此断言 ``/run`` 未被消费，
      否则旧请求会被误判 rejected 并撤占用。
    """
    if fact is None:
        return None
    state = fact.state.casefold()
    if state in _WINDOWS_ACTIVE_STATES:
        return None
    try:
        claimed = datetime.fromisoformat(claimed_at)
    except (TypeError, ValueError):
        _LOG.debug("未结清请求认领时刻不可解析，保持挂起: %r", claimed_at, exc_info=True)
        return None
    if claimed.tzinfo is None:
        return None
    # LastRunTime 只到秒；认领时刻同样截到秒，避免同秒启动被误判为未消费。
    if fact.last_run is not None and fact.last_run >= claimed.replace(microsecond=0):
        return "consumed"
    if state == "disabled":
        return "rejected"
    if state not in _WINDOWS_IDLE_STATES:
        # Unknown/空态/未登记枚举：本次读回不可判，保留挂起等下一拍可核事实。
        _LOG.debug("未结清请求状态不可判，保持挂起: state=%r", fact.state)
        return None
    if (
        now is not None
        and now.tzinfo is not None
        and now - claimed >= timedelta(seconds=UNSTARTED_REQUEST_GRACE_S)
    ):
        return "rejected"
    return None


class OrphanRequestReaper:
    """凭 Windows 事实结清永远等不到终态的旧请求，避免任务名或重注册被永久挡住。

    2026-11-24 16:28 温度计、11-25 06:41 preopen_brief：入口打开台账即
    ``database is locked`` 退出 3，同次请求永远等不到认领凭据。2026-11-25 另有 7 条
    原生请求因 ``schtasks /run`` 对已禁用任务 rc=1 被记成 unknown；它们让派发器拒派、
    让升级重注册整体被拒（「旧包装调用或 Windows 请求尚未终态」）。

    包装请求只处理已被 ``reap_unstarted`` 判为错过且未启动的槽（迟到 wrapper 执行权已
    关掉）；原生请求只处理结果未知者。裁定规则见 ``settlement_decision``。
    """

    def __init__(
        self,
        *,
        interval_s: float = ORPHAN_REQUEST_PROBE_INTERVAL_S,
        clock: Callable[[], float] = time.monotonic,
        run_facts: Callable[[Sequence[str]], Mapping[str, WindowsRunFact]] | None = None,
    ) -> None:
        self._interval_s = interval_s
        self._clock = clock
        self._run_facts = run_facts or windows_task_run_facts
        self._next_probe = -math.inf

    def reap(
        self,
        ledger: SlotLedger,
        windows_names: Mapping[str, str],
        guard: Callable[[], AbstractContextManager],
        *,
        now: datetime | None = None,
        progress: Callable[[], None] | None = None,
    ) -> list[dict[str, str]]:
        beat = progress or (lambda: None)
        if self._clock() < self._next_probe:
            return []
        wrapped = ledger.orphaned_wrapper_requests()
        native = ledger.stale_native_requests()
        if not wrapped and not native:
            return []
        self._next_probe = self._clock() + self._interval_s
        names = [windows_names.get(r["task_id"], r["task_id"]) for r in wrapped]
        names += [item["physical_task_name"] for item in native]
        beat()
        facts = self._run_facts(list(dict.fromkeys(names)))
        beat()
        settled: list[dict[str, str]] = []
        for record, name in zip(wrapped, names, strict=False):
            fact = facts.get(name)
            decision = settlement_decision(record["claimed_at"], fact, now=now)
            if decision is None or fact is None:
                continue
            with guard():
                if not ledger.windows_binding_matches(record["task_id"], name):
                    continue
                done = (
                    ledger.release_orphaned_wrapper_request(record)
                    if decision == "consumed"
                    else ledger.release_rejected_wrapper_request(record)
                )
            if done:
                settled.append(_settled("wrapped", record, decision, fact))
        for item in native:
            fact = facts.get(item["physical_task_name"])
            decision = settlement_decision(item["claimed_at"], fact, now=now)
            if decision is None or fact is None:
                continue
            outcome: Literal["accepted", "rejected"] = (
                "accepted" if decision == "consumed" else "rejected"
            )
            if decision == "consumed":
                reason = _FACT_TEXT["consumed"]
            elif fact.state.casefold() == "disabled":
                reason = _FACT_TEXT["rejected"]
            else:
                reason = _FACT_TEXT["rejected_unstarted"]
            with guard():
                done = ledger.settle_stale_native_request(
                    item, outcome, f"按 Windows 事实补结：{reason}"
                )
            if done:
                settled.append(_settled("native", item, decision, fact))
        for entry in settled:
            _LOG.warning("结清旧 Windows 请求: %s", json.dumps(entry, ensure_ascii=False))
        return settled


_FACT_TEXT = {
    "consumed": "认领后已有实例启动且当前空闲",
    "rejected": "任务已禁用且认领后未启动",
    "rejected_unstarted": "任务处于可核空闲态（Ready）但认领后超过宽限期仍未启动，判 /run 未被消费",
}


def _settled(
    kind: str, record: Mapping[str, Any], decision: str, fact: WindowsRunFact
) -> dict[str, str]:
    return {
        "kind": kind,
        "task": str(record["task_id"]),
        "slot": str(record["slot"]),
        "invocation_id": str(record["invocation_id"]),
        "decision": decision,
        "windows_state": fact.state,
        "windows_last_run": "" if fact.last_run is None else fact.last_run.isoformat(),
    }


def _write_heartbeat(heartbeat: Path, payload: Mapping[str, object]) -> None:
    """写心跳；tmp 必清，替换失败上抛给主循环降级为 warning。"""
    temporary = heartbeat.with_suffix(f".{os.getpid()}.tmp")
    try:
        temporary.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        replace_with_rename_fallback(temporary, heartbeat)
    finally:
        temporary.unlink(missing_ok=True)


def _cleanup_stale_heartbeat_tmp(heartbeat: Path) -> None:
    """清崩溃/强杀留下的同名 tmp；复用 common 清扫实现，失败只告警不阻断。"""
    cleanup_stale_temp_files(
        heartbeat.parent,
        ["project_scheduler.*.tmp"],
        max_age_sec=0,
        log=_LOG,
    )


def _heartbeat_pause(heartbeat: Path, payload: Mapping[str, object]) -> None:
    try:
        _write_heartbeat(heartbeat, payload)
    except OSError as exc:
        _LOG.warning("派发器心跳写入失败（已忽略，派发继续）: %s", exc)
    time.sleep(HEARTBEAT_INTERVAL_S)


#: 派发持续失败告警阈值（秒，单调时钟）；环境变量 ``MT_SCHEDULER_STALL_ALERT_AFTER_S`` 覆盖。
DISPATCH_STALL_ALERT_AFTER_S = 300.0
DISPATCH_STALL_ALERT_ENV = "MT_SCHEDULER_STALL_ALERT_AFTER_S"


def stall_alert_threshold_s() -> float:
    """告警阈值（秒）：环境变量须为有限正数，否则回落默认并记 warning，不让配置错误吞掉告警。"""
    raw = os.environ.get(DISPATCH_STALL_ALERT_ENV, "").strip()
    if not raw:
        return DISPATCH_STALL_ALERT_AFTER_S
    try:
        value = float(raw)
    except ValueError:
        value = math.nan
    if not math.isfinite(value) or value <= 0:
        _LOG.warning(
            "%s=%r 无效，使用默认 %.0f 秒",
            DISPATCH_STALL_ALERT_ENV,
            raw,
            DISPATCH_STALL_ALERT_AFTER_S,
        )
        return DISPATCH_STALL_ALERT_AFTER_S
    return value


#: 告警发送模块：宿主启动时导入（A-04）。安装根被删后发送期再懒导入必然
#: ``ModuleNotFoundError: l3_alert``（2026-12-02 现场停摆告警发不出）。
_L3_ALERT: Any = None
#: 启动时解析并缓存的送达设置（webhook / 飞书 secret / keyword / 落盘路径）；含密钥，不打印。
_L3_SETTINGS: dict[str, str] | None = None
_L3_ALERT_PRELOAD_FAILED = False
#: l3_alert 发送期会懒导入的落点依赖；启动时一并装入，失败只影响落点回退，不阻断。
_L3_ALERT_LAZY_DEPS = (
    "urllib.parse",
    "my_trader_pkg.env_utils",
    "my_trader_pkg.common.runtime_paths",
)
#: 飞书签名的唯一实现（l3_alert 复用它）。会连带装载配置管理器，故只在配置了 secret 时预导入。
_FEISHU_SIGN_DEP = "my_trader_pkg.adapters.alert_notifier_channels"


def preload_alert_sender(*, retry: bool = False) -> bool:
    """导入告警发送链并缓存送达设置；安装根被删后发送期既不导入模块也不读 ``.env``。

    首次失败记一次 ERROR；安装根仍在时 ``_notify_l3`` 会在下一次发送前重试（WARNING）。
    """
    global _L3_ALERT, _L3_SETTINGS, _L3_ALERT_PRELOAD_FAILED
    try:
        import l3_alert  # scripts/ 已在 sys.path；同 intel_batch_watchdog 的转发方式

        settings = l3_alert.resolve_delivery_settings()
    except Exception:  # noqa: BLE001 —— 告警链缺失不得阻断派发
        _L3_ALERT_PRELOAD_FAILED = True
        log = _LOG.warning if retry else _LOG.error
        log("告警发送链预载失败，派发器告警暂只落本日志", exc_info=True)
        return False
    for name in _L3_ALERT_LAZY_DEPS:
        try:
            importlib.import_module(name)
        except Exception:  # noqa: BLE001 —— 依赖缺失由 l3_alert 自身回退
            _LOG.warning("告警发送链依赖预导入失败: %s", name, exc_info=True)
    if settings.get("secret"):
        try:
            importlib.import_module(_FEISHU_SIGN_DEP)
        except Exception:  # noqa: BLE001 —— 签名不可用只降级，不阻断
            _LOG.warning(
                "飞书签名实现预导入失败：安装根缺失期间告警将不带签名发送，"
                "机器人开启签名校验时会被拒收（19021）；本地落盘不受影响",
                exc_info=True,
            )
    _L3_ALERT, _L3_SETTINGS, _L3_ALERT_PRELOAD_FAILED = l3_alert, settings, False
    _LOG.info(
        "告警发送链已预载：webhook=%s 签名=%s 关键词=%s",
        bool(settings.get("url")),
        bool(settings.get("secret")),
        bool(settings.get("keyword")),
    )
    return True


def _notify_l3(text: str) -> None:
    if _L3_ALERT is None and _L3_ALERT_PRELOAD_FAILED and not install_root_missing(_ROOT):
        preload_alert_sender(retry=True)  # 安装根仍在：失败不是终身标记
    if _L3_ALERT is not None:
        with _L3_ALERT.pinned_delivery_settings(_L3_SETTINGS or {}):
            _L3_ALERT.notify(text)
        return
    if _L3_ALERT_PRELOAD_FAILED:
        raise RuntimeError("告警发送链预载失败，发送期不从安装树导入")
    import l3_alert  # 未经 main() 预载的调用方（工具/测试）沿用懒导入

    l3_alert.notify(text)


class DispatchStallAlarm:
    """派发器存活持续为假（或控制结论以 waiting/blocked 开头）超阈值时发一次告警。

    主循环传入的是 ``dispatcher_alive``（A-11），槽位不健康由 ``SlotHealthAlarm`` 另报。

    只做一次性告警与一次恢复提示，不做升级链（``alert_delivery_rulings.md``：持续升级
    关闭）。状态仅在宿主进程内存里，宿主重启即清空。``update`` 返回心跳字段
    ``dispatch_stalled_since``（本次失败连续段起点的北京时间 ISO 串，健康时为 ``None``）。
    """

    def __init__(
        self,
        *,
        threshold_s: float | None = None,
        send: Callable[[str], None] = _notify_l3,
        mono: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold_s = stall_alert_threshold_s() if threshold_s is None else threshold_s
        self._send = send
        self._mono = mono
        self._since_mono: float | None = None
        self._since_wall: datetime | None = None
        self._alerted = False

    @staticmethod
    def stalled(dispatch_ok: bool, outcomes: Mapping[str, str]) -> bool:
        return (not dispatch_ok) or str(outcomes.get("__control__", "")).startswith(
            ("waiting", "blocked")
        )

    def update(
        self,
        dispatch_ok: bool,
        outcomes: Mapping[str, str],
        wall: datetime,
        *,
        reason: str = "",
    ) -> str | None:
        if not self.stalled(dispatch_ok, outcomes):
            if self._alerted and self._since_wall is not None:
                self._emit(
                    f"[project-scheduler] 派发已恢复，自 {self._since_wall.isoformat()} 起共停摆 "
                    f"{(wall - self._since_wall).total_seconds() / 60:.1f} 分钟"
                )
            self._since_mono = self._since_wall = None
            self._alerted = False
            return None
        now = self._mono()
        if self._since_mono is None or self._since_wall is None:
            self._since_mono, self._since_wall = now, wall
        if not self._alerted and now - self._since_mono >= self._threshold_s:
            self._alerted = True
            detail = str(outcomes.get("__control__") or reason or "dispatch_ok=false")
            self._emit(
                f"[project-scheduler] 派发持续失败超过 {self._threshold_s / 60:.1f} 分钟"
                f"（自 {self._since_wall.isoformat()} 起，pid={os.getpid()}）: {detail[:300]}"
            )
        return self._since_wall.isoformat()

    def _emit(self, text: str) -> None:
        _LOG.warning(text)
        try:
            self._send(text)
        except Exception:  # noqa: BLE001 —— 告警失败不得打断派发主循环
            _LOG.warning("派发停摆告警发送失败（已忽略，不重发）", exc_info=True)


#: 心跳 ``slot_faults`` 与槽位告警正文里列出的槽位上限（计数不封顶）。
SLOT_FAULT_LIMIT = 50
#: 心跳 ``slot_faults`` 每条原因的字数上限。
SLOT_FAULT_TEXT_LIMIT = 120


def slot_faults(
    outcomes: Mapping[str, str],
    unresolved: Sequence[Mapping[str, Any]],
    windows_requests: Sequence[Mapping[str, Any]],
    physically_disabled: Sequence[str],
) -> dict[str, str]:
    """槽位健康（A-11）：派发器能派发、但具体槽位不健康的成因，键为任务或任务@槽。

    与旧 ``dispatch_ok`` 的槽位项逐项对应：未决槽、待核 Windows 请求、配置启用却被物理
    禁用、本拍 blocked/missed/unknown/failed 结论（``__control__`` 属派发器存活，不在此）。
    """
    faults: dict[str, str] = {}
    for item in unresolved:
        faults[f"{item.get('task')}@{item.get('slot')}"] = f"未决: {item.get('status')}"
    for item in windows_requests:
        faults[f"{item.get('task')}@{item.get('slot')}"] = "Windows 请求待核"
    for name in physically_disabled:
        faults.setdefault(name, "配置启用但物理任务已禁用")
    for name, value in outcomes.items():
        if name != "__control__" and value.startswith(
            ("blocked:", "missed:", "unknown:", "failed:")
        ):
            faults[name] = value
    return {key: value[:SLOT_FAULT_TEXT_LIMIT] for key, value in faults.items()}


class SlotHealthAlarm:
    """槽位故障按键计时、超阈值列出具体槽位告警；与派发器停摆告警分开（A-11）。"""

    def __init__(
        self,
        *,
        threshold_s: float,
        send: Callable[[str], None],
        mono: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold_s = threshold_s
        #: 两次槽位告警的最短间隔（去重窗，防刷屏）；到期后补报窗内新到阈值的故障。
        self._dedupe_s = threshold_s
        self._send = send
        self._mono = mono
        self._since: dict[str, tuple[float, datetime]] = {}
        self._alerted: set[str] = set()
        self._last_emit: float | None = None
        self._episode_alerted = False

    @classmethod
    def alongside(cls, stall: DispatchStallAlarm) -> SlotHealthAlarm:
        """与停摆告警共用阈值、发送通道与单调时钟。"""
        return cls(
            threshold_s=getattr(stall, "_threshold_s", DISPATCH_STALL_ALERT_AFTER_S),
            send=getattr(stall, "_send", _notify_l3),
            mono=getattr(stall, "_mono", time.monotonic),
        )

    def update(self, faults: Mapping[str, str], wall: datetime) -> str | None:
        """按故障键各自计时：任一键持续超阈值即报（去重窗内攒批）；全部恢复报一次恢复。"""
        now = self._mono()
        for key in [key for key in self._since if key not in faults]:
            del self._since[key]
            self._alerted.discard(key)
        if not faults:
            if self._episode_alerted:
                self._emit("[project-scheduler] 槽位已全部恢复健康")
            self._episode_alerted = False
            return None
        for key in faults:
            self._since.setdefault(key, (now, wall))
        due = [
            key
            for key, (since, _wall) in self._since.items()
            if key not in self._alerted and now - since >= self._threshold_s
        ]
        if due and (self._last_emit is None or now - self._last_emit >= self._dedupe_s):
            self._alerted.update(due)
            self._last_emit = now
            self._episode_alerted = True
            listed = "; ".join(
                f"{key}={faults[key][:120]}（自 {self._since[key][1].isoformat()}）"
                for key in due[:SLOT_FAULT_LIMIT]
            )
            self._emit(
                f"[project-scheduler] 派发器存活但 {len(due)} 个槽位持续不健康超过 "
                f"{self._threshold_s / 60:.1f} 分钟（当前共 {len(faults)} 个）: {listed[:1500]}"
            )
        return min(wall_at for _since, wall_at in self._since.values()).isoformat()

    def _emit(self, text: str) -> None:
        _LOG.warning(text)
        try:
            self._send(text)
        except Exception:  # noqa: BLE001 —— 告警失败不得打断派发主循环
            _LOG.warning("槽位健康告警发送失败（已忽略，不重发）", exc_info=True)


#: 同一轮错误持续多久后放弃本宿主、让新实例重新取锁（秒）。硬配置错误（安装树替换期
#: ``configs/scheduled_tasks.toml`` 缺失）不能靠「每拍异常继续」自愈：进程活着、心跳每拍
#: 刷新，新实例只因心跳新鲜而不接管（2026-12-01 现场停摆 12h）。超预算即退出成可见的重启。
ROUND_ERROR_EXIT_AFTER_S = 300.0


class RoundErrorEscalation:
    """同一轮错误持续超预算即要求宿主退出；错误变化或恢复都会重新计时。"""

    def __init__(self, exit_after_s: float = ROUND_ERROR_EXIT_AFTER_S) -> None:
        self.exit_after_s = exit_after_s
        self._key = ""
        self._since: float | None = None

    def observe(self, round_error: str | None, now_mono: float) -> bool:
        if round_error is None:
            self._key = ""
            self._since = None
            return False
        if round_error != self._key:
            self._key = round_error
            self._since = now_mono
            return False
        return self._since is not None and now_mono - self._since >= self.exit_after_s


def _registration_wait_heartbeat(
    heartbeat: Path,
    receipt: Mapping[str, object],
    mismatch: RegistrationManifestMismatch,
    alarm: DispatchStallAlarm | None = None,
    *,
    host: _HostHeartbeatIdentity,
    takeover: Mapping[str, object] | None = None,
) -> None:
    outcomes = {"__control__": f"waiting: {mismatch}"}
    wall = now_cn()
    stalled_since = alarm.update(False, outcomes, wall) if alarm is not None else None
    payload: dict[str, object] = {
        "pid": os.getpid(),
        **host.advance(),
        "token": uuid.uuid4().hex,
        "timezone": "Asia/Shanghai",
        "clock_source": "system",
        "registration_id": receipt["registration_id"],
        "registration_state": receipt.get("registration_state"),
        "manifest_sha256": receipt["manifest_sha256"],
        "installed_manifest_sha256": mismatch.installed_sha256,
        "ok": False,
        "dispatch_ok": False,
        "dispatcher_alive": False,
        **host.note_registration_wait(wall),
        "ts": wall.isoformat(),
        "outcomes": outcomes,
        "dispatch_stalled_since": stalled_since,
        "round_error": str(mismatch),
    }
    if takeover is not None:
        payload["host_takeover"] = takeover
    host.remember(payload)
    _heartbeat_pause(heartbeat, payload)


def install_root_missing(root: Path) -> bool:
    """自身安装根下 ``configs`` 是否确定缺失（安装树被删或替换中，A-04）。

    只有「不存在 / 路径段不是目录 / 存在但不是目录」算缺失；权限等其他 OSError 不可判，
    按「不缺失」交给正常轮次记 ``round_error``，绝不在主循环 try 外抛出（SCH-10）。
    """
    try:
        mode = (root / "configs").stat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        return True
    except OSError as exc:
        _LOG.debug("安装根 configs 探测不可判，按未缺失交给正常轮次: %s", exc)
        return False
    return not stat.S_ISDIR(mode)


#: 连续多少拍确定缺失才进入等待态（瞬时错误不误入等待、不清在途核验）。
INSTALL_ROOT_MISSING_BEATS = 2


class InstallRootWatch:
    """安装根缺失的拍间判定：``present`` / ``suspect`` / ``wait`` / ``recovered``。"""

    def __init__(self, beats: int = INSTALL_ROOT_MISSING_BEATS) -> None:
        self._beats = beats
        self._missing = 0
        self._waiting = False

    def observe(self, root: Path) -> Literal["present", "suspect", "wait", "recovered"]:
        if install_root_missing(root):
            self._missing += 1
            if self._missing < self._beats:
                return "suspect"
            if not self._waiting:
                _LOG.error("安装根缺少 configs，派发器进入等待态: %s", root)
                self._waiting = True
            return "wait"
        self._missing = 0
        if self._waiting:
            _LOG.warning("安装根已恢复，派发器退出由触发器拉起新进程: %s", root)
            return "recovered"
        return "present"


#: 等待态里启动链自检的最小间隔（秒，单调时钟）；等待拍间隔只有 1 秒。
LAUNCH_SELFCHECK_INTERVAL_S = 60.0


class LaunchChainSelfCheck:
    """安装根缺失等待态里的启动链自检：缺件持续超阈值才告警并提示重新登记（A-04 步骤 2）。

    派发器此时仍存活，但一旦退出，计划任务按收据里的旧路径再也拉不起它（12-02 现场三段空窗）。
    安装替换期间缺件是暂态，所以缺件须持续 ``alert_after_s``（缺省同停摆告警阈值
    ``DISPATCH_STALL_ALERT_AFTER_S``，可经 ``MT_SCHEDULER_STALL_ALERT_AFTER_S`` 覆盖）才告警；
    去重只分「有缺件 / 无缺件」两态：卸载逐个删文件时缺件集合变化不重报，恢复后再缺失才重新计时。
    告警正文列出当次缺件全集，复用步骤 3 启动预载的发送链（``_notify_l3`` 发送期不从安装树导入）。
    心跳每拍如实带出缺件。本类只读，不改登记、不改启动脚本、不起任何进程。
    """

    def __init__(
        self,
        *,
        send: Callable[[str], None] = _notify_l3,
        mono: Callable[[], float] = time.monotonic,
        interval_s: float = LAUNCH_SELFCHECK_INTERVAL_S,
        alert_after_s: float | None = None,
    ) -> None:
        self._send = send
        self._mono = mono
        self._interval_s = interval_s
        self._alert_after_s = stall_alert_threshold_s() if alert_after_s is None else alert_after_s
        self._checked_at: float | None = None
        self._problems: list[str] = []
        self._missing_since: float | None = None
        self._alerted = False

    def observe(self, receipt: Mapping[str, object]) -> list[str]:
        now = self._mono()
        if self._checked_at is None or now - self._checked_at >= self._interval_s:
            self._checked_at = now
            try:
                self._problems = launch_chain_problems(receipt)
            except Exception as exc:  # noqa: BLE001 —— 自检失败不得打断等待态
                self._problems = [f"启动链自检异常: {type(exc).__name__}: {exc}"]
        if not self._problems:
            if self._missing_since is not None:
                _LOG.warning("派发器启动链路径已恢复")
            self._missing_since, self._alerted = None, False
            return []
        if self._missing_since is None:
            self._missing_since = now
            _LOG.warning(
                "派发器启动链路径缺失（安装替换期间可能为暂态，持续 %.0f 秒仍缺才告警）: %s",
                self._alert_after_s,
                "；".join(self._problems),
            )
        if not self._alerted and now - self._missing_since >= self._alert_after_s:
            self._alerted = True
            text = (
                f"[project-scheduler] 安装根缺失已持续 {(now - self._missing_since) / 60:.1f} 分钟，"
                "派发器启动链路径仍不存在，本进程退出后计划任务将无法再拉起派发器: "
                + "；".join(self._problems)
                + "。安装结束后仍缺失才需在现行安装根下重新登记计划任务"
                "（register_customer_tasks.py）；自检不改登记、不猜新根"
            )
            _LOG.error(text)
            try:
                self._send(text)
            except Exception:  # noqa: BLE001 —— 告警失败只留日志，不重发
                _LOG.warning("启动链自检告警发送失败（已忽略）", exc_info=True)
        return list(self._problems)


def _install_root_wait_heartbeat(
    heartbeat: Path,
    receipt: Mapping[str, object],
    alarm: DispatchStallAlarm,
    *,
    host: _HostHeartbeatIdentity,
    takeover: Mapping[str, object] | None = None,
    launch_check: LaunchChainSelfCheck | None = None,
) -> None:
    """安装根缺失的等待拍：不派发、不抛异常，心跳显式 ``install_root_missing``。

    不计入轮次异常（不触发「同一错误超预算退出」），也不改写收据或启动脚本、不猜新根；
    安装根恢复即退出（rc=2）由触发器拉起新进程跑新树代码，登记换轮按原有判据退出。
    ``launch_check`` 给出时顺带只读自检启动链（A-04 步骤 2），缺失路径写入心跳并告警一次。
    """
    outcomes = {"__control__": f"waiting: 安装根缺少 configs，派发暂停等待安装恢复: {_ROOT}"}
    wall = now_cn()
    payload: dict[str, object] = {
        "pid": os.getpid(),
        **host.advance(),
        "token": uuid.uuid4().hex,
        "timezone": "Asia/Shanghai",
        "clock_source": "system",
        "registration_id": receipt.get("registration_id"),
        "registration_state": receipt.get("registration_state"),
        "manifest_sha256": receipt.get("manifest_sha256"),
        "ok": False,
        "dispatch_ok": False,
        "dispatcher_alive": False,
        "install_root_missing": True,
        "install_root": str(_ROOT),
        "last_clean_round_at": host.last_clean_round_at,
        "round_error_streak": 0,
        "degraded": True,
        "ts": wall.isoformat(),
        "outcomes": outcomes,
        "dispatch_stalled_since": alarm.update(False, outcomes, wall),
    }
    if launch_check is not None:
        payload["launch_chain_missing"] = launch_check.observe(receipt)
    if takeover is not None:
        payload["host_takeover"] = takeover
    host.remember(payload)
    _heartbeat_pause(heartbeat, payload)


#: SCH-09：派发器由 pythonw 起，没有控制台也没有重定向；停摆原因必须落持久轮转日志。
SCHEDULER_LOG_NAME = "project_scheduler.log"
SCHEDULER_LOG_MAX_BYTES = 5 * 1024 * 1024
SCHEDULER_LOG_BACKUPS = 5


def _attach_persistent_log(state: Path) -> logging.Handler | None:
    """在状态根 ``logs/`` 下挂轮转文件日志；挂不上只告警，不阻断派发。"""
    from logging.handlers import RotatingFileHandler

    path = state / "logs" / SCHEDULER_LOG_NAME
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            path,
            maxBytes=SCHEDULER_LOG_MAX_BYTES,
            backupCount=SCHEDULER_LOG_BACKUPS,
            encoding="utf-8",
            delay=True,
        )
    except OSError:
        _LOG.warning("派发器持久日志不可用: %s", path, exc_info=True)
        return None
    handler.setLevel(logging.INFO)
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s pid=%(process)d %(name)s: %(message)s")
    )
    root = logging.getLogger()
    root.addHandler(handler)
    if root.getEffectiveLevel() > logging.INFO:
        root.setLevel(logging.INFO)
    return handler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--registration-id", required=True)
    args = parser.parse_args(argv)
    state = args.state_root.resolve()
    handler = _attach_persistent_log(state)
    _LOG.info("派发器启动 registration_id=%s state=%s", args.registration_id, state)
    global _L3_ALERT, _L3_SETTINGS, _L3_ALERT_PRELOAD_FAILED
    saved_sender = (_L3_ALERT, _L3_SETTINGS, _L3_ALERT_PRELOAD_FAILED)
    preload_alert_sender()
    try:
        result = _main_with_host_lock(state, args.registration_id)
    except Exception:
        _LOG.exception("派发器异常退出 registration_id=%s", args.registration_id)
        raise
    else:
        _LOG.warning("派发器退出 rc=%s registration_id=%s", result, args.registration_id)
        return result
    finally:
        if handler is not None:
            logging.getLogger().removeHandler(handler)
            handler.close()
        # 进程内调用（工具/测试）退出后还原告警发送链状态，不把预载结果泄漏给后续调用方。
        _L3_ALERT, _L3_SETTINGS, _L3_ALERT_PRELOAD_FAILED = saved_sender


@dataclass
class _HostHeartbeatIdentity:
    """本宿主写入心跳的身份、轮次与轮内进度 beat；等待登记的分支也必须推进。

    ``last_clean_round_at`` / ``round_error_streak`` 是判活的**派发进度**证据：心跳新鲜
    只证明进程还在写文件，宿主是否真的在派发由「最后一次无异常轮」与「连续异常轮数」
    回答；新实例据此识别「活着但每拍异常」的宿主（2026-12-01 现场）。
    """

    pid: int
    create_time: float | None
    round: int = 0
    beat: int = 0
    heartbeat: Path | None = None
    progress_path: Path | None = None
    last_payload: dict[str, object] | None = None
    last_clean_round_at: str = ""
    round_error_streak: int = 0

    def advance(self) -> dict[str, object]:
        self.round += 1
        self.beat += 1
        return {
            "host_pid": self.pid,
            "host_create_time": self.create_time,
            "round": self.round,
            "beat": self.beat,
        }

    def note_round(self, ok: bool, at: datetime) -> dict[str, object]:
        """登记一轮派发结果，返回随心跳写出的派发进度字段。

        宿主自启动起从未有过无异常轮时，``last_clean_round_at`` 取首个完整轮时刻 ——
        静默期从宿主开始工作算起，不能留空变成「无证据」而绕过判活。
        """
        if ok:
            self.last_clean_round_at = at.isoformat()
            self.round_error_streak = 0
        else:
            if not self.last_clean_round_at:
                self.last_clean_round_at = at.isoformat()
            self.round_error_streak += 1
        return {
            "last_clean_round_at": self.last_clean_round_at,
            "round_error_streak": self.round_error_streak,
            "degraded": not ok,
        }

    def note_registration_wait(self, at: datetime) -> dict[str, object]:
        """登记等待是设计内状态：保留最后无异常轮、异常计数归零、显式标等待。"""
        return {
            "last_clean_round_at": self.last_clean_round_at,
            "round_error_streak": 0,
            "degraded": False,
            "waiting_for_registration": True,
        }

    def remember(self, payload: dict[str, object]) -> None:
        """记住最近一次完整心跳，供轮内进度 beat 复制其余字段后刷新。"""
        self.last_payload = payload

    def progress(self) -> None:
        """轮内推进 beat 并写独立进度文件；主心跳只在完整轮结束时写。

        轮内进度只证明「这一轮还在跑」，不得把上一完整轮的失败证据复制成当前结论 ——
        否则「连续失败后转入长轮恢复」会在长轮期间继续被判硬失败。
        """
        self.beat += 1
        payload = self.last_payload
        target = self.progress_path
        if payload is None or target is None:
            return
        updated = dict(payload)
        for key in _ROUND_OUTCOME_HEARTBEAT_KEYS:
            updated.pop(key, None)
        updated["beat"] = self.beat
        updated["ts"] = now_cn().isoformat()
        self.last_payload = updated
        try:
            _write_heartbeat(target, updated)
        except OSError as exc:
            _LOG.warning("轮内进度心跳写入失败（已忽略，派发继续）: %s", exc)


def _host_create_time() -> float | None:
    """本进程创建时刻；不可读时写空并让楔死判定保持围栏（未知不当失效）。"""
    from my_trader_pkg.common.singleflight import proc_create_time

    value = proc_create_time(os.getpid())
    if is_unknown(value):
        _LOG.warning("宿主进程创建时间不可读，楔死判定将保持围栏: %s", value.reason)
        return None
    return float(value)


def _read_host_sample(heartbeat_path: Path, progress_path: Path) -> HostHeartbeat | Unknown:
    """取主心跳与轮内进度文件中较新的有效样本；进度文件缺失时回退主心跳。"""
    main = read_host_heartbeat(heartbeat_path)
    progress = read_host_heartbeat(progress_path)
    if is_unknown(progress):
        return main
    if is_unknown(main):
        return progress
    return progress if progress.written_at >= main.written_at else main


def _host_lock_wait_s(receipt: Mapping[str, object]) -> float:
    if receipt.get("registration_state") == "preparing":
        # 沿用注册器观察窗并给两次心跳留出时间。
        return REGISTRATION_HEARTBEAT_TIMEOUT_S - 2 * HEARTBEAT_INTERVAL_S
    return HOST_LOCK_STARTUP_TIMEOUT_S


def _alert_host_takeover(text: str) -> None:
    _LOG.warning(text)
    try:
        _notify_l3(text)
    except Exception:  # 告警失败不得阻断恢复；只留日志
        _LOG.warning("宿主接管告警发送失败（已忽略）", exc_info=True)


def _take_over_wedged_host(
    state: Path,
    registration_id: str,
    first: HostHeartbeat | Unknown,
    heartbeat_path: Path,
    progress_path: Path,
) -> dict[str, object] | None:
    """复核主心跳/轮内进度并按四项证据判楔死；成功终止返回接管记录，否则保持围栏。"""
    second = _read_host_sample(heartbeat_path, progress_path)
    now = now_cn()
    verdict = judge_wedged_host(
        first,
        second,
        registration_id=registration_id,
        now=now,
        stale_s=HOST_WEDGE_STALE_S,
    )
    if not verdict.wedged:
        if verdict.alert:
            _alert_host_takeover(
                f"[project-scheduler] 宿主所有权不可得，楔死判定不成立（{verdict.reason}），保持围栏"
            )
        else:
            _LOG.warning("未取得调度宿主所有权（%s），不判楔死，退出", verdict.reason)
        return None
    if is_unknown(second):  # judge 已拒绝，仅用于类型收窄
        return None
    if not terminate_verified_host(
        second,
        registration_id=registration_id,
        evidence=verdict.evidence,
        audit_path=state / HOST_TAKEOVER_AUDIT,
        now=now,
    ):
        _alert_host_takeover(
            f"[project-scheduler] 楔死宿主 pid={second.pid} 终止未确认，保持围栏且不绕锁派发"
        )
        return None
    age_s = float(verdict.evidence["heartbeat_age_s"])
    _alert_host_takeover(
        f"[project-scheduler] 已判定并终止楔死宿主 pid={second.pid}"
        f"（{verdict.reason}；心跳 {age_s:.0f}s），等待宿主锁释放后接管"
    )
    return {
        "old_pid": second.pid,
        "old_create_time": second.create_time,
        "last_heartbeat_ts": second.written_at.isoformat(),
        "last_heartbeat_round": second.round,
        "decided_at": now.isoformat(),
        "evidence": verdict.evidence,
    }


def _main_with_host_lock(state: Path, registration_id: str) -> int:
    # 同一安装状态根上的宿主互斥，独立于每次提交使用的注册锁。内核随句柄释放
    # 所有权，进程崩溃后文件可以保留；不要按心跳 PID 或登记 ID 删除它。
    lock_path = state / HOST_OWNER_LOCK
    heartbeat_path = state / "data/project_scheduler.json"
    progress_path = state / HOST_PROGRESS_NAME
    started_at = time.monotonic()
    deadline: float | None = None
    first: HostHeartbeat | Unknown | None = None
    takeover: dict[str, object] | None = None
    takeover_attempted = False
    release_deadline: float | None = None
    with ExitStack() as locks:
        while True:
            try:
                locks.enter_context(exclusive_file_lock(lock_path, blocking=False))
            except OSError as exc:
                current = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
                if current.get("registration_id") != registration_id:
                    _LOG.warning("等待调度宿主期间登记身份已变更，退出")
                    return 1
                now_mono = time.monotonic()
                if takeover_attempted:
                    if release_deadline is not None and now_mono >= release_deadline:
                        _alert_host_takeover(
                            "[project-scheduler] 旧宿主已终止但宿主锁未在预算内释放，"
                            f"保持围栏退出（{HOST_LOCK_RELEASE_TIMEOUT_S:.0f}s）：{exc}"
                        )
                        return 1
                    time.sleep(0.05)
                    continue
                if deadline is None:
                    deadline = started_at + _host_lock_wait_s(current)
                if first is None:
                    first = _read_host_sample(heartbeat_path, progress_path)
                remaining = deadline - now_mono
                if remaining > 0:
                    time.sleep(min(0.1, remaining))
                    continue
                takeover_attempted = True
                takeover = _take_over_wedged_host(
                    state, registration_id, first, heartbeat_path, progress_path
                )
                if takeover is None:
                    _LOG.error("未取得调度宿主所有权，退出且不写心跳：%s", exc)
                    return 1
                release_deadline = time.monotonic() + HOST_LOCK_RELEASE_TIMEOUT_S
            else:
                if takeover is not None and not record_host_takeover(
                    state / HOST_TAKEOVER_AUDIT,
                    {
                        "event": "host_takeover_completed",
                        "at": now_cn().isoformat(),
                        "registration_id": registration_id,
                        "old_pid": takeover["old_pid"],
                        "old_create_time": takeover["old_create_time"],
                    },
                ):
                    _LOG.warning("宿主接管取锁留痕失败（接管已完成，继续派发）")
                throttle = ReadinessThrottle(now_cn, heartbeat_s=HEARTBEAT_INTERVAL_S)
                locks.callback(throttle.close)
                return _run_scheduler(state, registration_id, throttle, takeover=takeover)


def _run_scheduler(
    state: Path,
    registration_id: str,
    throttle: ReadinessThrottle,
    *,
    takeover: Mapping[str, object] | None = None,
) -> int:
    receipt_path = state / RECEIPT_NAME
    # 等待所有权期间注册可能换轮，先读回当前身份，再写台账、清理临时文件或写心跳。
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if receipt["registration_id"] != registration_id:
        raise ValueError("启动参数与注册收据不匹配")
    heartbeat = state / "data/project_scheduler.json"
    progress_path = state / HOST_PROGRESS_NAME
    heartbeat.parent.mkdir(parents=True, exist_ok=True)
    _cleanup_stale_heartbeat_tmp(heartbeat)
    _cleanup_stale_heartbeat_tmp(progress_path)
    host = _HostHeartbeatIdentity(
        os.getpid(),
        _host_create_time(),
        heartbeat=heartbeat,
        progress_path=progress_path,
    )
    round_errors = RoundErrorEscalation()
    # 首轮可能长时间无完整心跳；先记住一份身份骨架，供轮内进度 beat 复制。
    host.remember(
        {
            "pid": os.getpid(),
            "host_pid": host.pid,
            "host_create_time": host.create_time,
            "round": host.round,
            "beat": host.beat,
            "token": uuid.uuid4().hex,
            "timezone": "Asia/Shanghai",
            "clock_source": "system",
            "registration_id": registration_id,
            "manifest_sha256": receipt["manifest_sha256"],
            "ok": False,
            "dispatch_ok": False,
            # 进度 beat 落盘时会用真实写入时刻覆盖；骨架本身不消耗 now_cn 序列。
            "ts": "",
            "outcomes": {},
        }
    )
    stall_alarm = DispatchStallAlarm()
    slot_alarm = SlotHealthAlarm.alongside(stall_alarm)
    waiting = False
    root_watch = InstallRootWatch()
    launch_check = LaunchChainSelfCheck()
    while True:
        verdict = root_watch.observe(_ROOT)
        if verdict == "recovered":
            return 2
        if verdict == "suspect":
            time.sleep(HEARTBEAT_INTERVAL_S)  # 单拍缺失先复核，防瞬时错误误入等待
            continue
        if verdict == "wait":
            _install_root_wait_heartbeat(
                heartbeat,
                receipt,
                stall_alarm,
                host=host,
                takeover=takeover,
                launch_check=launch_check,
            )
            try:
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                _LOG.warning("原登记已注销，等待中的派发器退出")
                return 1
            if receipt["registration_id"] != registration_id:
                _LOG.warning("登记身份已换轮，等待中的派发器退出")
                return 1
            continue
        try:
            load_registered_tasks(_ROOT, state, receipt)
        except RegistrationManifestMismatch as exc:
            if not waiting:
                _LOG.warning("派发暂停，等待独立登记入口: %s", exc)
                waiting = True
            _registration_wait_heartbeat(
                heartbeat, receipt, exc, stall_alarm, host=host, takeover=takeover
            )
            try:
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                _LOG.warning("原登记已注销，等待中的派发器退出")
                return 1
            if receipt["registration_id"] != registration_id:
                _LOG.warning("登记身份已换轮，等待中的派发器退出")
                return 1
        else:
            break
    ledger = SlotLedger(state / "data/project_schedule.sqlite")

    def guard():
        return registered_submission(
            state, registration_id, manifest_sha256=current["manifest_sha256"]
        )

    orphan_reaper = OrphanRequestReaper()
    # 人工停用登记每拍读一次；文件 mtime/大小未变时复用解析结果，到期仍按本拍时刻判定。
    hold_reader = HoldRegistryReader(state)
    hold_unreadable_logged = False
    # 当日禁用名单的当前态缓存：分钟级任务复用本轮探测，其余按 TTL 复核。
    disabled_probe = DisabledTodayProbe()

    while True:
        # 注册事务提交新身份后，旧实例即使尚未被任务宿主回收也必须停止派发。
        current = json.loads(receipt_path.read_text(encoding="utf-8"))
        if current["registration_id"] != registration_id:
            _LOG.warning("登记身份已换轮，旧派发器退出")
            return 1
        # A-04：安装根连续两拍确定缺失才进等待态（单拍可疑照常跑轮次、记 round_error）；
        # 恢复即退出，由触发器拉起新进程跑新树代码，避免内存旧代码与新树懒导入混跑。
        verdict = root_watch.observe(_ROOT)
        if verdict == "recovered":
            return 2
        if verdict == "wait":
            throttle.invalidate()
            round_errors.observe(None, time.monotonic())
            _install_root_wait_heartbeat(
                heartbeat,
                current,
                stall_alarm,
                host=host,
                takeover=takeover,
                launch_check=launch_check,
            )
            continue
        now = now_cn()
        tasks: dict[str, Mapping] = {}
        outcomes: dict[str, str] = {}
        observed_states: dict[str, str] = {}
        round_error: str | None = None
        try:
            holds = hold_reader.active(now)
        except (OSError, ValueError, TypeError, RecursionError) as exc:
            # 读取器本应把一切失败落为不可读；再兜一层，绝不让登记问题打崩派发主循环。
            holds = ActiveHolds(unreadable=True, error=f"登记读取异常: {type(exc).__name__}: {exc}")
        if holds.unreadable and not hold_unreadable_logged:
            _LOG.error("人工停用登记不可读，按派发器全范围暂停处理: %s", holds.error)
        hold_unreadable_logged = holds.unreadable
        try:
            tasks, outcomes = _dispatch_round(
                state,
                registration_id,
                current,
                now,
                ledger,
                guard,
                throttle=throttle,
                orphan_reaper=orphan_reaper,
                holds=holds,
                progress=host.progress,
                observed=observed_states,
            )
        except RegistrationManifestMismatch as exc:
            throttle.invalidate()
            if not waiting:
                _LOG.warning("派发暂停，等待独立登记入口: %s", exc)
            waiting = True
            _registration_wait_heartbeat(
                heartbeat, current, exc, stall_alarm, host=host, takeover=takeover
            )
            continue
        except Exception as exc:  # noqa: BLE001 —— SCH-10：单轮失败不得终止整个派发循环
            # 2026-11-23 两段停摆无任何日志；sqlite3.Error 等未预期异常过去直接冒出主循环，
            # 最坏等 5 分钟才被时间触发器拉起，1 分钟窗口任务全部 missed。
            round_error = f"{type(exc).__name__}: {exc}"
            _LOG.exception("本轮派发异常，下一拍继续")
            outcomes = {"__control__": f"blocked: 本轮派发异常: {round_error}"}
        waiting = False
        current = json.loads(receipt_path.read_text(encoding="utf-8"))
        if current["registration_id"] != registration_id:
            _LOG.warning("登记身份已换轮，旧派发器退出")
            return 1
        try:
            unresolved, unresolved_historical = ledger.unresolved_split(now.date())
            windows_requests = ledger.pending_windows_requests()
        except sqlite3.Error as exc:
            round_error = round_error or f"{type(exc).__name__}: {exc}"
            _LOG.exception("未决槽位读取失败，本拍按派发异常上报")
            outcomes.setdefault("__control__", f"blocked: 槽位台账不可读: {round_error}")
            unresolved, unresolved_historical, windows_requests = [], [], []
        submitted_stale_n = stale_submitted_count(
            state / "data/project_schedule.sqlite", now, SUBMITTED_STALE_AFTER_S
        )
        summary = day_slot_summary(state / "data/project_schedule.sqlite", now.date())
        disabled_today = cast("list[str]", summary["physically_disabled_today"])
        skipped_now = sorted(
            name for name, value in outcomes.items() if value.startswith("skipped: 目标任务已禁用")
        )
        try:
            windows_names = registered_windows_names(current)
        except (TypeError, ValueError):
            windows_names = {}
        skipped_set = set(skipped_now)
        current_physical = disabled_probe.states(
            [name for name in disabled_today if name not in skipped_set],
            windows_names,
            observed=observed_states,
        )
        physically_disabled, physically_disabled_recovered = split_physically_disabled(
            disabled_today, skipped_now, current_physical
        )
        enabled_tasks_n = sum(1 for spec in tasks.values() if spec.get("enabled", True))
        disabled_tasks_n = len(tasks) - enabled_tasks_n
        # A-11：dispatch_ok 拆成「派发器存活」与「槽位健康」；dispatch_ok 仍是两者合取
        # （既有读者语义不变），停摆告警只看存活，槽位不健康另行告警并列出具体槽位。
        dispatcher_alive = (
            round_error is None
            and current.get("registration_state") == "committed"
            and "__control__" not in outcomes
            # 人工暂停与人工禁用不拉低 dispatch_ok；登记不可读是故障，须如实报出。
            and not holds.unreadable
        )
        # SCH-05：配置要求启用的物理任务被禁用，当日都不算派发健康（并入槽位健康）。
        faults = slot_faults(outcomes, unresolved, windows_requests, physically_disabled)
        dispatch_ok = dispatcher_alive and not faults
        stalled_since = stall_alarm.update(
            dispatcher_alive,
            outcomes,
            now,
            reason=f"round_error={round_error} holds_unreadable={holds.unreadable}",
        )
        slot_faults_since = slot_alarm.update(faults, now)
        payload: dict[str, object] = {
            "pid": os.getpid(),
            **host.advance(),
            **host.note_round(round_error is None, now),
            "token": uuid.uuid4().hex,
            "timezone": "Asia/Shanghai",
            "registration_id": registration_id,
            "manifest_sha256": receipt["manifest_sha256"],
            # 单轮异常时控制进程虽存活但派发失效：ok=false，注册观察窗不得据此提交新派发器。
            "ok": round_error is None,
            "dispatch_ok": dispatch_ok,
            "dispatcher_alive": dispatcher_alive,
            "slots_healthy": not faults,
            "slot_faults_n": len(faults),
            "slot_faults": dict(list(faults.items())[:SLOT_FAULT_LIMIT]),
            "slot_faults_since": slot_faults_since,
            "install_root_missing": False,
            "dispatch_stalled_since": stalled_since,
            "ts": now_cn().isoformat(),
            "outcomes": outcomes,
            "enabled_tasks_n": enabled_tasks_n,
            "disabled_tasks_n": disabled_tasks_n,
            # 只做可观测性：submitted 长期不终态要可见，但不并入 dispatch_ok。
            "submitted_stale_n": submitted_stale_n,
            # SCH-05：当日累计口径，不随单拍 outcomes 消失；但只有当前仍禁用的任务
            # 计入 slot_faults/dispatch_ok，已恢复的只作披露，避免升级窗口污染整日。
            "missed_today_n": summary["missed_today_n"],
            "missed_today_tasks": summary["missed_today_tasks"],
            "physically_disabled": physically_disabled,
            "physically_disabled_recovered": physically_disabled_recovered,
            "clock_source": "system",
            "unresolved": unresolved,
            "unresolved_historical": unresolved_historical,
            "unresolved_historical_n": len(unresolved_historical),
            "windows_requests": windows_requests,
            "registration_state": current.get("registration_state"),
            # 人工停用登记（operator_pause / operator_held_n / 不可读时 operator_hold_unreadable）。
            **holds.heartbeat_fields(),
        }
        if takeover is not None:
            payload["host_takeover"] = takeover
        if round_error is not None:
            payload["round_error"] = round_error
        host.remember(payload)
        _heartbeat_pause(heartbeat, payload)
        if round_errors.observe(round_error, time.monotonic()):
            # 同一硬错误持续超预算（如安装树替换期 configs/scheduled_tasks.toml 缺失）：
            # 留在原地每拍异常只会让心跳「看起来新鲜」，新实例永远不接管（2026-12-01
            # 现场 12h 停摆）。退出让内核释放宿主锁，下一次触发重新取锁并重新核验配置。
            _LOG.error(
                "同一轮错误持续 %.0f 秒未恢复，退出让新实例重新取锁: %s",
                round_errors.exit_after_s,
                round_error,
            )
            return 2


def _dispatch_round(
    state: Path,
    registration_id: str,
    current: dict,
    now: datetime,
    ledger: SlotLedger,
    guard: Callable[[], AbstractContextManager],
    *,
    throttle: ReadinessThrottle,
    orphan_reaper: OrphanRequestReaper | None = None,
    holds: ActiveHolds | None = None,
    progress: Callable[[], None] | None = None,
    observed: dict[str, str] | None = None,
) -> tuple[dict[str, Mapping], dict[str, str]]:
    """一拍派发：返回本拍任务表与 outcomes；异常由主循环兜底（SCH-10）。

    ``holds`` 是本拍的人工停用登记视图（缺省现读）：派发器条目有效时跳过提交阶段，
    记账、孤儿回收与未决结清照常；任务条目有效时该任务的到期槽记 ``skipped``。
    ``progress`` 是轮内进度 beat；只在真实可能长时间阻塞的 schtasks 调用前后推进，
    空轮/纯台账轮不产生额外心跳（避免无进展时制造假进度）。
    ``observed`` 收集本轮物理探测事实（物理任务名 → 状态），供心跳判断禁用是否已恢复。
    """
    beat = progress or (lambda: None)
    view = holds if holds is not None else active_holds(state, now)
    tasks: dict[str, Mapping] = {}
    outcomes: dict[str, str] = {}
    if current.get("registration_state") != "committed":
        throttle.invalidate()
        outcomes["__control__"] = "waiting: 注册事务尚未提交，本轮未认领"
        return tasks, outcomes
    throttle.maintain(now, (registration_id, current["manifest_sha256"]))
    try:
        with guard():
            pass
    except (OSError, SubmissionUnavailable) as exc:
        outcomes["__control__"] = f"{SUBMISSION_LOCK_WAIT}: {exc}"
        throttle.note_lock_wait(now, str(exc))  # A-12：供 missed 明细区分「锁不可得」
        return tasks, outcomes
    tasks = load_registered_tasks(_ROOT, state, current)
    control = all_tasks_disabled_control(tasks, current)
    if control is not None:
        throttle.invalidate()
        _LOG.error(
            "派发阻断：%s；enabled_tasks_n=0（注册收据疑似把临时禁用态写成永久禁用）",
            control,
        )
        return tasks, {"__control__": control}
    windows_names = registered_windows_names(current)
    try:
        with guard():
            reap_unstarted(tasks, now, registration_id, ledger, windows_names)
    except (OSError, SubmissionUnavailable):
        _LOG.debug("本轮过期清理推迟：注册/提交锁不可得", exc_info=True)
    if orphan_reaper is not None:
        try:
            orphan_reaper.reap(ledger, windows_names, guard, now=now, progress=beat)
        except (OSError, SubmissionUnavailable, sqlite3.Error):
            _LOG.warning("孤立包装请求复核推迟，下一周期重试", exc_info=True)

    def registered_readiness(task_id, spec, day, at):
        from my_trader_pkg.intel.project_dispatch_evidence import (
            registered_readiness as read_registered_inputs,
        )

        return read_registered_inputs(
            task_id,
            spec,
            day,
            at,
            state=state,
            registration=current,
            tasks=tasks,
            read_inputs=input_readiness,
            database_versions=throttle.database_versions,
        )

    dispatchable, skipped = skip_unavailable_due(
        tasks,
        now,
        ledger,
        windows_names,
        guard,
        operator_holds=view.task_hold_ids(),
        progress=beat,
        observed=observed,
    )
    if "__control__" in skipped:
        throttle.note_lock_wait(now, skipped["__control__"])
        return tasks, skipped

    def launch_with_progress(name: str) -> None:
        beat()
        try:
            _run_windows_task(name)
        finally:
            beat()

    throttle.note_dispatch_round(now)  # A-12：首轮时刻只从进入正常派发的一轮起算
    outcomes = dispatch_due(
        dispatchable,
        now,
        ledger,
        launch_with_progress,
        readiness=registered_readiness,
        readiness_throttle=throttle,
        execution_proof=execution_proof,
        trading_day=strict_trading_day,
        clock=now_cn,
        registration_id=registration_id,
        manifest_sha256=current["manifest_sha256"],
        claim_guard=guard,
        windows_task_names=windows_names,
        submission_pause=lambda _name, schedule: view.submission_pause(schedule),
    )
    if str(outcomes.get("__control__", "")).startswith("waiting: 注册/提交锁不可得"):
        throttle.note_lock_wait(now, outcomes["__control__"])
    outcomes.update(skipped)
    return tasks, outcomes


if __name__ == "__main__":
    raise SystemExit(main())
