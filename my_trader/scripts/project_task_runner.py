#!/usr/bin/env python3
"""在 Windows 实际拉起动作时重验同槽身份、输入与截止，再调用原动作。"""

from __future__ import annotations

import argparse
import ctypes
import logging
from contextlib import ExitStack
import json
import os
import re
import subprocess
import sys
import traceback
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping, cast

_LOG = logging.getLogger(__name__)

# 入口专用观测面：pythonw 无 stdio 时未捕获异常会被吞掉，任务历史只剩 LastResult=1。
# 故入口尽早顶替缺失流派生专用日志，未捕获异常一律落 state/logs 并返回固定退出码。
LOG_NAME = "project_task_runner.log"
EXIT_ENTRY_FAILURE = 3
#: 2026-11-24 16:28 / 11-25 06:41 生产：入口打开槽账本（构造即 BEGIN IMMEDIATE）只等 5s
#: 便以 ``database is locked`` 退出 3，同次请求永远等不到认领凭据，任务被整段挡住。
#: 入口不在派发器单线程主循环上，可以多等写锁；仍有上限，避免无限挂住 Windows 实例。
WRAPPER_LEDGER_BUSY_TIMEOUT_S = 60.0
_SENSITIVE_RE = re.compile(
    r"(?i)\b(token|secret|password|passwd|api[_-]?key|authorization)\b(\s*[:=]\s*)([^\s,;\"']+)"
)
_entry_log_ready = False


def _state_root_from_argv(argv: list[str]) -> Path | None:
    """argparse 之前尽力取出状态根，供最早期的 stdio/日志初始化使用。"""
    for index, value in enumerate(argv):
        if value == "--state-root" and index + 1 < len(argv):
            return Path(argv[index + 1])
        if value.startswith("--state-root="):
            return Path(value.split("=", 1)[1])
    return None


def _ensure_stdio(state: Path | None) -> None:
    """pythonw 下 std 流为 None；有状态根时顶替为 state/logs 下的文件流。"""
    if sys.stdout is not None and sys.stderr is not None:
        return
    try:
        from my_trader_pkg.common.headless_stdio import ensure_headless_stdio
    except Exception:  # 守卫自身不得成为新的入口崩溃点
        _LOG.debug("headless stdio 不可导入", exc_info=True)
        return
    try:
        ensure_headless_stdio(sink=None if state is None else state / "logs")
    except Exception:  # 落盘不可用不应改变入口语义
        _LOG.debug("headless stdio 顶替失败", exc_info=True)


def _configure_entry_log(state: Path | None) -> None:
    """入口日志落到 state/logs；不可写时静默降级，不改变业务退出码。"""
    global _entry_log_ready
    if _entry_log_ready or state is None:
        return
    try:
        directory = state / "logs"
        directory.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(directory / LOG_NAME, encoding="utf-8")
    except OSError:
        return
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    _LOG.addHandler(handler)
    _LOG.setLevel(logging.INFO)
    _entry_log_ready = True


def _redact(text: str) -> str:
    """异常文本可能夹带凭据片段，落盘前统一脱敏。"""
    return _SENSITIVE_RE.sub(r"\1\2***", text)


def _log_entry_failure(
    stage: str, exc: BaseException, state: Path | None, task: str | None
) -> None:
    """未捕获异常写入专用日志；日志不可用时仍返回明确退出码，不重复抛出。"""
    _configure_entry_log(state)
    detail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    message = _redact(
        f"项目任务入口失败 stage={stage} task={task or '-'} exit={EXIT_ENTRY_FAILURE}\n{detail}"
    ).rstrip()
    try:
        _LOG.error(message)
        for handler in _LOG.handlers:
            handler.flush()
    except Exception:  # 观测失败不得掩盖原退出码
        _LOG.debug("入口失败日志写入异常", exc_info=True)


_ROOT = Path(__file__).resolve().parent.parent
# 同 project_scheduler.py：._pth 生效时脚本目录不在 sys.path，同级模块需自举。
_SCRIPTS = Path(__file__).resolve().parent
for _path in (_ROOT, _ROOT / ".venv/Lib/site-packages", _SCRIPTS):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

# 安装态 pythonw 无 stdio：先顶替流并接通专用日志，再导入业务模块。
# 这样导入期异常也能留痕，而不是只在任务历史留一个 LastResult=1。
_IMPORT_STATE = _state_root_from_argv(sys.argv[1:])
if sys.stdout is None or sys.stderr is None:
    _ensure_stdio(_IMPORT_STATE)
    _configure_entry_log(_IMPORT_STATE)

try:
    from my_trader_pkg.common.project_schedule import (
        MARKET_COMPONENT_KEY,
        MARKET_PRIMARY,
        MARKET_RETRY,
        DispatchGate,
        SlotLedger,
        identity_only,
        validate_claim_window,
        submission_guard,
    )
    from my_trader_pkg.common.project_schedule_readiness import (
        PublicationDigest,
        runner_binding_valid,
    )
    from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key
    from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
    from project_scheduler import (
        RECEIPT_NAME,
        input_readiness,
        load_registered_tasks,
        registered_windows_names,
        strict_trading_day,
        task_registration,
    )
except Exception as exc:  # 安装态无 stdio，必须留痕后以固定码退出
    _log_entry_failure("import", exc, state=_IMPORT_STATE, task=None)
    raise SystemExit(EXIT_ENTRY_FAILURE) from None

DEADLINE_BEFORE_SPAWN = "deadline_before_spawn"


def action_argv(action: Mapping[str, str]) -> list[str]:
    """用 Windows 自身解析原 Exec 参数，避免重引号或 POSIX 分词改变原动作。"""
    if os.name != "nt":
        raise RuntimeError("计划任务动作仅在 Windows 执行")
    win_dll = getattr(ctypes, "WinDLL", None)
    if not callable(win_dll):
        raise RuntimeError("Windows ctypes.WinDLL 不可用")
    shell = cast(Callable[..., ctypes.CDLL], win_dll)("shell32", use_last_error=True)
    shell.CommandLineToArgvW.argtypes = [ctypes.c_wchar_p, ctypes.POINTER(ctypes.c_int)]
    shell.CommandLineToArgvW.restype = ctypes.POINTER(ctypes.c_wchar_p)
    count = ctypes.c_int()
    values = shell.CommandLineToArgvW('"placeholder" ' + action["arguments"], ctypes.byref(count))
    if not values:
        get_last_error = getattr(ctypes, "get_last_error", None)
        if not callable(get_last_error):
            raise RuntimeError("Windows ctypes.get_last_error 不可用")
        raise OSError(cast(Callable[[], int], get_last_error)(), "原动作参数解析失败")
    try:
        return [action["path"], *[values[index] for index in range(1, count.value)]]
    finally:
        kernel = cast(Callable[..., ctypes.CDLL], win_dll)("kernel32", use_last_error=True)
        kernel.LocalFree.argtypes = [ctypes.c_void_p]
        kernel.LocalFree.restype = ctypes.c_void_p
        kernel.LocalFree(values)


class StartDeadlineExpired(RuntimeError):
    """原动作尚未启动时已过截止，可确定没有业务子进程。"""


def _takeover_execution_budget(
    runtime: Mapping[str, Any],
    tasks: Mapping[str, Mapping[str, Any]],
    record: Mapping[str, Any],
) -> tuple[float, float, str]:
    """执行预算：接手未认领主槽时沿用主槽预算，由调用方按业务截止截断（SCH-N03）。

    日线 v1 首发早于全批退出；重试槽若仍按自身 3600+60 接手，尾段补件/板块/发布会在
    业务截止前被提前杀掉。只有 ``takeover_of`` 指向声明主槽时才沿用主槽预算；
    普通失败重试没有该凭据，保持本槽较短预算，不放宽其他任务。
    """
    timeout_s = float(runtime["timeout_s"])
    grace_s = float(runtime.get("grace_s", 0))
    source = str(runtime.get("takeover_budget_from") or "")
    takeover = record.get("takeover_of")
    if not source or not isinstance(takeover, Mapping) or takeover.get("task_id") != source:
        return timeout_s, grace_s, "slot"
    primary = tasks.get(source, {}).get("runtime", {})
    if not isinstance(primary, Mapping) or "timeout_s" not in primary:
        return timeout_s, grace_s, "slot"
    return (
        max(timeout_s, float(primary["timeout_s"])),
        max(grace_s, float(primary.get("grace_s", 0))),
        f"primary_takeover:{source}",
    )


#: 退出码契约「1=源降级但完成」的入口（intel 批唯一入口）。只有这些入口的 rc=1 记为
#: **completed + degraded**，其它入口 rc=1 仍按失败处理（不整体放宽非零退出）。
_DEGRADED_COMPLETION_ENTRIES = frozenset({"my_trader_pkg.intel.run_batch"})


def classify_completion(result: int, runtime: Mapping[str, Any]) -> tuple[str, bool]:
    """把退出码映射为 ``(completion_status, degraded)``。

    2026-12-03 用户授权（A 档账本语义变更，留痕于本提交）：``run_batch`` 的退出码契约是
    ``0=ok / 1=源降级但完成 / 2=致命``，而旧实现 ``completed if rc == 0 else failed``
    把每个「降级但完成」的批都记成 ``failed`` —— 现场 ``st_core`` 当日报文产出 8 只作战
    清单、账本却记 failed（并触发 rerunnable 重跑产生额外修订件）。改为：命中批入口且
    rc==1 ⇒ ``completed`` 且 ``degraded=True``；其余非零退出一律 ``failed``。
    """
    if result == 0:
        return "completed", False
    entry = str(runtime.get("entry") or "")
    if result == 1 and entry in _DEGRADED_COMPLETION_ENTRIES:
        return "completed", True
    return "failed", False


#: 有限批「正常结束也收口整树」：run_with_tree_timeout 据此建 KILL_ON_JOB_CLOSE Job、
#: 不走服务移交（不解除退出连坐）。execute_action 的 Job 归属声明由同一常量派生（A-01），
#: 改成移交模式时声明随之失效，孤儿回收不会把 runner 退出误当整树已回收。
_FINITE_JOB_KILL_ON_NORMAL_EXIT = True


def execute_action(action, env, timeout_s, grace_s, evidence, deadline) -> int:
    """复用现有整树执行能力；只约束本次有限批，不接管任何既有常驻进程。"""
    from my_trader_pkg.common.proc_util import run_with_tree_timeout

    argv = action_argv(action)
    if now_cn() >= deadline:
        raise StartDeadlineExpired("加载执行宿主后已过启动截止")
    result = run_with_tree_timeout(
        argv,
        timeout=timeout_s,
        timeout_grace_s=grace_s,
        kill_on_normal_exit=_FINITE_JOB_KILL_ON_NORMAL_EXIT,
        tree_evidence=evidence,
        env=env,
        cwd=action.get("working_directory") or None,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    return result.returncode


#: execute_action 只经 run_with_tree_timeout 启动业务：Windows 上先建 KILL_ON_JOB_CLOSE
#: Job（未授予 breakaway、句柄不可继承、由本 runner 独占），建立或归属失败即拒绝启动。
#: 注入的执行器须显式声明同一性质，才会落账 Job 归属（A-01）。声明与实际传参同源；
#: 只有 Windows 走 Job Object（POSIX 的 namespace 不随 runner 退出回收），故平台条件
#: 也收在声明里，runner 侧只认执行器声明。
execute_action.kill_on_job_close = _FINITE_JOB_KILL_ON_NORMAL_EXIT and os.name == "nt"  # type: ignore[attr-defined]


def _job_ownership_claim(execute: Callable) -> dict[str, Any] | None:
    """running 记录落账的 Job 归属：runner 退出即唯一 Job 句柄关闭、内核杀尽成员。

    孤儿回收据此把 runner 已退出的 running 槽记为 failed（A-01）。只在执行器声明
    kill_on_job_close（生产执行器仅在 Windows 声明）且本进程创建时间可得时落账；
    任一不满足就不写，回收照旧记 unknown。
    """
    if getattr(execute, "kill_on_job_close", False) is not True:
        return None
    from my_trader_pkg.common.singleflight import proc_create_time
    from my_trader_pkg.common.unknown import is_unknown

    pid = os.getpid()
    created = proc_create_time(pid)
    if is_unknown(created):
        _LOG.warning("runner 创建时间不可得，不落账 Job 归属: pid=%s 原因=%s", pid, created)
        return None
    return {
        "ownership": "JOB",
        "job_kill_on_close": True,
        "runner_pid": pid,
        "runner_create_time": created,
    }


def _pending_claim(
    raw: str, registration_id: str, task_id: str, slot: str
) -> dict[str, Any] | None:
    try:
        record = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if (
        not isinstance(record, dict)
        or record.get("registration_id") != registration_id
        or record.get("task_id") != task_id
        or record.get("slot") != slot
        or not record.get("invocation_id")
        or record.get("submission_pending") is True
        or record.get("started_at")
    ):
        return None
    return record


def _same_committed_receipt(path: Path, expected: dict, task: str) -> bool:
    return expected.get("registration_state") == "committed" and task_registration(
        json.loads(path.read_text(encoding="utf-8")), task
    ) == task_registration(expected, task)


def _manual_cross_day_claim(
    active: tuple[str, str, str] | None, day: date
) -> tuple[str, str, str] | None:
    """上一业务日仍带原槽批复的 claim；普通陈旧 claim 不接受（防误跑历史槽）。"""
    if active is None:
        return None
    slot, _status, detail = active
    try:
        record = json.loads(detail)
        slot_day = datetime.fromisoformat(slot).date()
    except (TypeError, ValueError):
        return None
    if not isinstance(record, dict) or record.get("manual_approval") is None:
        return None
    return active if slot_day == day else None


def bound_readiness(
    record: Mapping[str, Any],
    manifest: str,
    window: Any,
    clock: Callable[[], datetime],
) -> DispatchGate | None:
    """A-03 步骤 3：派发器已绑定核验授权时只复核绑定，不再重做完整装载。

    按 R4 建议裁决（已由用户采纳）。派发前核验实测 8–10 分钟，runner 再做一遍会把启动窗
    吃光。复核与派发器提交前同一判据（业务日、启动截止、清单摘要、发布指针文件代、
    输入有效期），并逐个按原字节摘要重读发布指针（runner 侧指针复核不跳过）；带数据库
    版本、恢复/人工批复授权或任一项不成立 ⇒ 返回 None，由调用方退回完整核验。
    在途或未就绪结论从不进入绑定，所以这里只可能复用已 ready 的结论。
    """
    binding, evidence = record.get("readiness_authorization"), record.get("input_evidence")
    if (
        not isinstance(binding, Mapping)
        or not isinstance(evidence, Mapping)
        or binding.get("database_version") is not None
        or record.get("recovery_authorization") is not None
        or record.get("manual_approval") is not None
        or not runner_binding_valid(binding, window.scheduled, window.deadline, manifest, clock)
    ):
        return None
    try:
        for ref in binding["publications"]:
            bound = PublicationDigest.from_record(ref)
            witness = PublicationDigest.verified(bound.path, str(bound.sha256))
            if witness.identity != bound.identity:
                return None
    except (OSError, ValueError, KeyError, TypeError) as exc:
        _LOG.info("派发器绑定的发布指针复核不成立，退回完整核验: %s", exc)
        return None
    return DispatchGate("ready", "复用派发器已绑定且复核有效的输入授权", dict(evidence))


def _remaining(deadline: datetime, clock: Callable[[], datetime]) -> float:
    return max(0.0, (deadline - clock()).total_seconds())


def run_claimed_task(
    root: Path,
    state: Path,
    registration_id: str,
    task_id: str,
    *,
    physical_task_name: str | None = None,
    clock: Callable[[], datetime] = now_cn,
    readiness: Callable = input_readiness,
    execute: Callable = execute_action,
) -> int:
    """在原槽启动预算内接收 Windows 动作，探针不占用登记围栏。"""
    receipt_path = state / RECEIPT_NAME
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    physical_name = task_id if physical_task_name is None else physical_task_name
    if (
        receipt.get("registration_state") != "committed"
        or receipt.get("registration_id") != registration_id
        or windows_task_name_key(registered_windows_names(receipt).get(task_id, task_id))
        != windows_task_name_key(physical_name)
    ):
        return 2
    tasks = load_registered_tasks(root, state, receipt)
    if task_id not in tasks or not tasks[task_id].get("enabled", True):
        return 2
    spec = tasks[task_id]
    ledger = SlotLedger(
        state / "data/project_schedule.sqlite", busy_timeout_s=WRAPPER_LEDGER_BUSY_TIMEOUT_S
    )
    if not ledger.windows_binding_matches(task_id, physical_name):
        return 2
    now = clock().astimezone(CN_TZ)
    active = ledger.active_claim(task_id, now.date())
    if active is None:
        from my_trader_pkg.market.trading_session import next_trading_day, previous_trading_day

        previous = previous_trading_day(now.date())
        if next_trading_day(previous) == now.date():
            active = _manual_cross_day_claim(ledger.active_claim(task_id, previous), previous)
    if active is None:
        try:
            with submission_guard(state):
                if _same_committed_receipt(receipt_path, receipt, task_id):
                    ledger.acknowledge_missed_wrapper(task_id, registration_id, physical_name)
        except (OSError, RuntimeError):
            _LOG.debug("迟到 wrapper 的错过槽确认未落账，保留原活动状态", exc_info=True)
        return 2
    slot, _, initial_raw = active
    initial = _pending_claim(initial_raw, registration_id, task_id, slot)
    if initial is None:
        return 2
    try:
        deadline = validate_claim_window(spec, slot, now, initial).entry_deadline
    except (KeyError, TypeError, ValueError):
        deadline = now  # 已过截止时只尝试一次围栏，留明确的未启动结果。
    with ExitStack() as preparation:
        try:
            preparation.enter_context(submission_guard(state, wait_s=_remaining(deadline, clock)))
        except (OSError, RuntimeError):
            return 2
        if not _same_committed_receipt(
            receipt_path, receipt, task_id
        ) or not ledger.windows_binding_matches(task_id, physical_name):
            return 2
        row = ledger.read(task_id, slot)
        if row is None:
            return 2
        _, raw = row
        record = _pending_claim(raw, registration_id, task_id, slot)
        if record is None or record["invocation_id"] != initial["invocation_id"]:
            return 2
        if not ledger.transition(
            task_id,
            slot,
            ("claimed", "submitted", "unknown"),
            "preparing",
            raw,
            expected_detail=raw,
            confirmed_wrapper=record,
        ):
            return 2
        confirmed_record = record

    def reject(status: str, reason: str, code: int) -> int:
        rejected = {**confirmed_record, "reason": reason, "not_started": True}
        ledger.transition(
            task_id,
            slot,
            ("preparing",),
            status,
            json.dumps(rejected, ensure_ascii=False),
            expected_detail=raw,
        )
        return code

    checked = clock().astimezone(CN_TZ)
    try:
        window = validate_claim_window(spec, slot, checked, record)
    except (KeyError, TypeError, ValueError):
        return reject("missed", "Windows 拉起时已超出原槽启动截止", 124)
    slot_day = datetime.fromisoformat(slot).date()
    cross_day = record.get("manual_approval") is not None and checked.date() != slot_day
    try:
        os.environ.update(receipt.get("runtime_env", {}))
        if spec.get("runtime", {}).get(
            "calendar_policy"
        ) == "strict_trading" and not strict_trading_day(checked.date()):
            return reject("blocked", "现场严格交易日闸拒绝", 2)
        runtime = spec["runtime"]
        prepared = None
        reused: DispatchGate | None = None
        if MARKET_COMPONENT_KEY in runtime:
            from my_trader_pkg.intel.market_data.phase_resume import prepare_market_component_resume

            gate, prepared = prepare_market_component_resume(
                task_id,
                spec,
                checked.date(),
                checked,
                state=state,
                registration=receipt,
                tasks=tasks,
            )
        elif (
            reused := bound_readiness(
                record, str(receipt.get("manifest_sha256") or ""), window, clock
            )
        ) is not None:
            gate = reused
        else:
            if cross_day:
                # 带原槽认领的跨日批复：按业务日 D 重验物料（物料仍取 D，拒绝拿次日数据冒充）。
                gate = readiness(task_id, spec, slot_day, checked, cross_day=True)
            else:
                gate = readiness(task_id, spec, checked.date(), checked)
        if gate.status != "ready":
            return reject("waiting" if gate.status == "waiting" else "blocked", gate.reason, 2)
        action = receipt["actions"][task_id]
        if prepared is not None and (
            not Path(action["path"]).is_absolute()
            or Path(action["path"]).name.lower() not in {"python.exe", "pythonw.exe"}
            or Path(action["working_directory"]).resolve() != root.resolve()
            or action["arguments"]
            != subprocess.list2cmdline(["-m", runtime["entry"], *runtime["argv"]])
        ):
            return reject("blocked", "登记动作与财务独立入口失配", 2)
        if identity_only(spec):
            timeout_s, grace_s = float(action["execution_time_limit_s"]), 0.0
            budget_source = "identity"
            if timeout_s <= 0:
                raise ValueError("原动作无界执行上限，无法伪造有限预算")
        else:
            timeout_s, grace_s, budget_source = _takeover_execution_budget(runtime, tasks, record)
        with ExitStack() as owner:
            try:
                owner.enter_context(
                    submission_guard(state, wait_s=_remaining(window.entry_deadline, clock))
                )
            except (OSError, RuntimeError):
                if clock().astimezone(CN_TZ) >= window.entry_deadline:
                    return reject("missed", "等待启动围栏时已过截止", 124)
                return 2  # 原 preparing 槽由调度的过期回收保全。
            if not _same_committed_receipt(
                receipt_path, receipt, task_id
            ) or not ledger.windows_binding_matches(task_id, physical_name):
                return reject("blocked", "输入核验期间注册身份变化", 2)
            checked = clock().astimezone(CN_TZ)
            if checked.date() != now.date() or checked >= window.entry_deadline:
                return reject("missed", "现场输入核验结束时已过启动截止", 124)
            execution_deadline = checked + timedelta(seconds=timeout_s)
            if window.business_cutoff is not None:
                execution_deadline = min(execution_deadline, window.business_cutoff)
            running_record = dict(
                record,
                started_at=checked.isoformat(),
                execution_deadline=execution_deadline.isoformat(),
                runner_pid=os.getpid(),
                input_evidence=dict(gate.evidence),
                budget_source=budget_source,
            )
            if reused is not None:  # A-03 步骤 3：留痕本次输入核验来自派发器绑定复核
                running_record["input_readiness_source"] = "dispatcher_binding"
            running_record.pop("not_started", None)
            running_record.pop("reason", None)
            ownership = _job_ownership_claim(execute)
            if ownership is not None:
                running_record["job_ownership"] = ownership
            if prepared is not None:
                running_record["input_evidence"][MARKET_COMPONENT_KEY] = prepared.authorize(
                    running_record, checked
                )
            running_raw = json.dumps(running_record, ensure_ascii=False)
            if not ledger.transition(
                task_id,
                slot,
                ("preparing",),
                "running",
                running_raw,
                expected_detail=raw,
            ):
                return 2
            record = running_record
    except Exception as exc:
        return reject("blocked", f"现场重验失败: {exc}", 2)

    env = {
        **os.environ,
        "MT_PROJECT_INVOCATION_ID": record["invocation_id"],
        "MT_PROJECT_TASK_ID": task_id,
        "MT_PROJECT_SLOT": slot,
        "MT_PROJECT_BUSINESS_DAY": slot_day.isoformat(),
    }
    tree_evidence: dict[str, Any] = {}
    record["tree_evidence"] = tree_evidence
    try:
        action_deadline = window.entry_deadline
        if prepared is not None:
            action_deadline = min(action_deadline, prepared.latest_start)
            timeout_s = min(timeout_s, _remaining(execution_deadline, clock))
            if timeout_s <= 0 or clock() >= action_deadline:
                raise StartDeadlineExpired("财务续办在启动前已过许可期限")
        result = execute(action, env, timeout_s, grace_s, tree_evidence, action_deadline)
        record["returncode"] = result
        status, degraded = classify_completion(result, runtime)
        if degraded:
            record["degraded"] = True
            record["degraded_reason"] = (
                "批以 rc=1 结束：源降级但完成（run_batch 退出码契约 0=ok/1=降级但完成/2=致命）"
            )
    except StartDeadlineExpired as exc:
        record.update(
            execution_error=str(exc),
            execution_start=DEADLINE_BEFORE_SPAWN,
            not_started=True,
            returncode=124,
        )
        result, status = 124, "missed"
    except Exception as exc:
        record["execution_error"] = str(exc)
        result = 124 if isinstance(exc, subprocess.TimeoutExpired) else 2
        record["returncode"] = result
        status = "failed"
    # A-05（R3）：本调用心跳的降级类别 / 研究终态抄进账本行（异常只记日志，不阻断 transition）
    from my_trader_pkg.intel.project_degraded_retry_proof import capture_retry_terminal

    capture_retry_terminal(record, receipt, spec["runtime"])
    if not record.get("not_started") and (
        tree_evidence.get("status") != "DRAINED" or tree_evidence.get("tree_drained") is not True
    ):
        status = "unknown"
    finished = clock().astimezone(CN_TZ)
    if window.business_cutoff is not None:
        record["business_cutoff"] = window.business_cutoff.isoformat()
        if finished > window.business_cutoff and status != "unknown":
            status, result = "missed", 124
            record["reason"] = "业务输出截止后才退出，不能记为按时成功"
    record.update(finished_at=finished.isoformat(), completion_status=status)
    if status in {"completed", "failed"} and (
        task_id in {MARKET_PRIMARY, MARKET_RETRY} or prepared is not None
    ):
        from my_trader_pkg.intel.project_dispatch_evidence import capture_market_terminal

        capture_market_terminal(record, receipt)
        if prepared is not None and status == "completed":
            from my_trader_pkg.intel.market_data.phase_resume import (
                prove_market_financial_completion,
            )

            proof = prove_market_financial_completion(record)
            if proof.state == "succeeded":
                record["execution_proof"] = dict(proof.evidence)
            else:
                status = record["completion_status"] = "unknown"
                record["reason"] = proof.reason
    ledger.transition(
        task_id,
        slot,
        ("running",),
        status,
        json.dumps(record, ensure_ascii=False),
        expected_detail=running_raw,
    )
    return result if status != "unknown" else 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--registration-id", required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--physical-task-name")
    args = parser.parse_args(argv)
    state = args.state_root.resolve()
    _ensure_stdio(state)
    _configure_entry_log(state)
    _LOG.info(
        "项目任务入口启动 pid=%s task=%s registration_id=%s physical=%s",
        os.getpid(),
        args.task,
        args.registration_id,
        args.physical_task_name or "-",
    )
    try:
        return run_claimed_task(
            _ROOT,
            state,
            args.registration_id,
            args.task,
            physical_task_name=args.physical_task_name,
        )
    except Exception as exc:  # 入口兜底：留痕 + 固定退出码，语义仍由 run_claimed_task 决定
        _log_entry_failure("run", exc, state=state, task=args.task)
        return EXIT_ENTRY_FAILURE


if __name__ == "__main__":
    raise SystemExit(main())
