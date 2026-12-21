"""计划任务页的只读后台作业（L0+）：体检登记与演练结清。

Web 端点只做两件事：在状态根下 Web 自有目录 ``data/web-jobs/scheduled-tasks/<作业>/``
里拉起本模块的包装进程，以及读回它落盘的结果。包装进程持单飞锁运行**服务端固定**的
CLI argv（列表，无 shell），把 stdout/stderr 与退出码写进同一目录，Web 重启也不丢结果。

纪律：

- argv 只由 :data:`JOBS` 与状态根决定，请求体任何字段都不进 argv；演练结清绝不带
  ``--apply`` / ``--close-unknown-execution``（Q7 裁决，真正执行只给命令文本）。
- 两个 CLI 本身只读：``register_customer_tasks.py --verify-registered`` 只查 schtasks
  与 COM 定义、读收据与心跳；``settle_stale_schedule_requests.py`` 缺省演练以
  ``mode=ro`` 打开账本。结果文件是本模块唯一的写入，不与业务文件混放。
- 读取一律有界：输出只读末尾 256 KB，结果 JSON 不超过 64 KB。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import threading
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.proc_util import pid_alive
from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT
from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock
from my_trader_pkg.common.tz_utils import now_cn, parse_iso_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger(__name__)

JOB_ROOT = ("data", "web-jobs", "scheduled-tasks")
LOCK_NAME = "job.lock"
RESULT_NAME = "result.json"
#: 最近一次**已完成**的体检结论；重跑超时、中断或拉起失败都不覆盖它。
CONCLUSION_NAME = "verify_conclusion.json"
#: 体检结论的有效期：超过即按「未含」处理并如实标注已过期，不让旧结论永久参与判定。
VERIFY_EXPIRY = timedelta(days=7)
OUTPUT_NAME = "output.log"
OUTPUT_MAX_BYTES = 256 * 1024
OUTPUT_MAX_LINES = 500
RESULT_MAX_BYTES = 64 * 1024
#: 两个 CLI 内部的系统查询各自带超时（最长一次 120 秒）；整体再兜一层。
JOB_TIMEOUT_S = 600.0
APP_ROOT = Path(__file__).resolve().parents[1]
_RUN_ID = re.compile(r"^[0-9a-f]{32}$")


@dataclass(frozen=True)
class JobSpec:
    name: str
    audit: str
    script: str
    args: tuple[str, ...]
    #: 是否在末尾追加 ``--state-root <状态根>``。
    state_arg: bool


JOBS: dict[str, JobSpec] = {
    "verify-registration": JobSpec(
        "verify-registration",
        "scheduled_tasks.job.verify_registration",
        "scripts/register_customer_tasks.py",
        ("--verify-registered",),
        state_arg=False,
    ),
    "settle-rehearsal": JobSpec(
        "settle-rehearsal",
        "scheduled_tasks.job.settle_rehearsal",
        "scripts/settle_stale_schedule_requests.py",
        (),
        state_arg=True,
    ),
}
#: 演练结清永不允许出现的参数；``job_argv`` 构造后再核一遍，防表被误改。
FORBIDDEN_ARGS = frozenset({"--apply", "--close-unknown-execution", "--force-in-window"})


class JobRunning(RuntimeError):
    """同一作业已在运行（单飞）。"""


def job_dir(state: Path, job: str) -> Path:
    return state.joinpath(*JOB_ROOT, JOBS[job].name)


def job_argv(job: str, state: Path, app_root: Path = APP_ROOT) -> list[str]:
    """作业实际执行的 CLI argv；只由作业名与状态根决定。"""
    spec = JOBS[job]
    argv = [sys.executable, str(app_root / spec.script), *spec.args]
    if spec.state_arg:
        argv += ["--state-root", str(state)]
    if FORBIDDEN_ARGS.intersection(argv):
        raise ValueError(f"作业 {job} 的 argv 含禁用参数")
    return argv


def wrapper_argv(job: str, state: Path, run_id: str) -> list[str]:
    """Web 拉起的包装进程 argv；``run_id`` 由服务端生成。"""
    return [
        sys.executable,
        "-m",
        "web_monitor.scheduled_tasks_jobs",
        JOBS[job].name,
        "--state-root",
        str(state),
        "--run-id",
        run_id,
    ]


def _child_env(state: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["MT_TASK_STATE_ROOT"] = str(state)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def _detached_options() -> dict[str, Any]:
    """无控制台窗口、脱离 Web 的进程组；控制台信号与 Web 退出都不波及作业。"""
    if os.name == "nt":
        return {
            "creationflags": getattr(subprocess, "CREATE_NO_WINDOW", 0)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        }
    return {"start_new_session": True}


def _lock(state: Path, job: str) -> SingleFlightPidLock:
    return SingleFlightPidLock(job_dir(state, job) / LOCK_NAME, logger=logger)


def _lock_is_dead(lock: SingleFlightPidLock) -> bool:
    """锁存在时判持有者已死（可破）：属主 pid 已不在，或属主读不出 / 不是数字且锁龄已超时限。

    属主没写进去（建锁后进程崩溃、内容为空或乱码）时不能一概按「在跑」：作业最长 ``JOB_TIMEOUT_S``，
    超过这个锁龄的无主锁不可能属于正在运行的作业，否则该作业此后永远 409。锁龄未超时仍保守按活
    （可能正是另一个包装进程刚占坑、属主尚未写入）；锁龄读不出同样按活。
    """
    owner = lock.owner_token()
    if not is_unknown(owner) and str(owner).isdigit():
        return not pid_alive(int(str(owner)))
    age = lock.mtime_age_s()
    return not is_unknown(age) and age > JOB_TIMEOUT_S


def lock_held(state: Path, job: str) -> bool:
    """锁被存活进程持有 → True；无锁或判死的残锁 → False。"""
    lock = _lock(state, job)
    return lock.path.exists() and not _lock_is_dead(lock)


# ---------------------------------------------------------------------------
# Web 侧：单飞拉起与结果读取
# ---------------------------------------------------------------------------

_LAUNCH_GUARD = threading.Lock()
#: 本进程拉起、尚未退出的包装进程；覆盖「已拉起但包装进程还没占到锁」的窗口。
_LAUNCHED: dict[str, subprocess.Popen[bytes]] = {}


def running(state: Path, job: str) -> bool:
    process = _LAUNCHED.get(job)
    if process is not None and process.poll() is None:
        return True
    return lock_held(state, job)


def _spawn(argv: list[str], state: Path, job: str) -> subprocess.Popen[bytes]:
    return subprocess.Popen(  # nosec B603 —— argv 为列表且全部由服务端构造，无 shell
        argv,
        cwd=APP_ROOT,
        env=_child_env(state),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        **_detached_options(),
    )


def launch(state: Path, job: str) -> str:
    """单飞拉起作业，返回 ``run_id``；同一作业在跑时抛 :class:`JobRunning`。"""
    with _LAUNCH_GUARD:
        if running(state, job):
            raise JobRunning(job)
        job_dir(state, job).mkdir(parents=True, exist_ok=True)
        run_id = uuid.uuid4().hex
        _LAUNCHED[job] = _spawn(wrapper_argv(job, state, run_id), state, job)
        return run_id


def read_tail(path: Path) -> tuple[list[str], bool] | None | Unknown:
    """输出末尾（三态）：文件确认不存在 → ``None``；在盘读不回 → ``Unknown``。

    读失败不得折叠成"没有输出"——前者是故障（页面须示不可读），后者是确认无内容。
    """
    if not path.is_file():
        return None
    try:
        with path.open("rb") as handle:
            size = handle.seek(0, 2)
            start = max(0, size - OUTPUT_MAX_BYTES)
            handle.seek(start)
            raw = handle.read(OUTPUT_MAX_BYTES)
    except OSError as exc:
        logger.warning("作业输出不可读: %s (%r)", path, exc)
        return Unknown("output unreadable")
    lines = raw.decode("utf-8", errors="replace").splitlines()
    if start > 0 and lines:
        lines = lines[1:]  # 从文件中段读起，首行不完整
    return lines[-OUTPUT_MAX_LINES:], start > 0 or len(lines) > OUTPUT_MAX_LINES


def read_result(state: Path, job: str) -> dict[str, Any] | None:
    path = job_dir(state, job) / RESULT_NAME
    value: Any = None
    try:
        if path.stat().st_size <= RESULT_MAX_BYTES:
            value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.debug("作业结果不可读: %s", path, exc_info=True)
    return value if isinstance(value, dict) and value.get("job") == JOBS[job].name else None


#: 登记结构校验失败码：触发器、包装动作、运行级别等，物理启停类另由页面第 3–7、9 行判定。
STRUCTURAL_LEAF_CODES = frozenset(
    {"LEAF_TRIGGERS_PRESENT", "LEAF_WRAPPER_MISMATCH", "LEAF_RUN_LEVEL_NOT_HIGHEST"}
)
_VERIFY_FAILURE = re.compile(r"注册校验失败（不是缺任务）：([A-Z][A-Z0-9_]+)(?::\s*(.*))?$")
_VERIFY_TASK = re.compile(r"^任务\s+([A-Za-z0-9_.\-]+)")
_VERIFY_MISSING = re.compile(r"^\s*缺:\s*([A-Za-z0-9_.\-]+)\s")
_SETTLE_PLAN = re.compile(r"^\[结清\] (请求|收口) (\{.*\})$")


def parse_verify(lines: list[str]) -> dict[str, Any]:
    """从 ``--verify-registered`` 的输出取失败码、失败任务与缺号名单。"""
    code: str | None = None
    task: str | None = None
    missing: list[str] = []
    for line in lines:
        if (match := _VERIFY_FAILURE.search(line)) is not None:
            code = match.group(1)
            named = _VERIFY_TASK.match(match.group(2) or "")
            task = named.group(1) if named else None
        elif (match := _VERIFY_MISSING.match(line)) is not None:
            missing.append(match.group(1))
    return {"failure_code": code, "failure_task": task, "missing": missing}


def parse_settle(lines: list[str]) -> list[dict[str, Any]]:
    """演练结清的计划条目（``[结清] 请求 {...}`` 与 ``[结清] 收口 {...}``）。"""
    plan: list[dict[str, Any]] = []
    for line in lines:
        match = _SETTLE_PLAN.match(line)
        if match is None:
            continue
        try:
            entry = json.loads(match.group(2))
        except ValueError as exc:
            logger.debug("结清计划行不是合法 JSON，跳过: %r (%r)", line, exc)
            continue
        if isinstance(entry, dict):
            plan.append({"kind": "request" if match.group(1) == "请求" else "closure", **entry})
    return plan


def job_status(state: Path, job: str) -> dict[str, Any]:
    """作业当前状态、最近一次结果与有界输出；含路径与原文，调用方须限管理员。"""
    result = read_result(state, job)
    is_running = running(state, job)
    if result is not None and result.get("status") == "running" and not is_running:
        result = {**result, "status": "interrupted"}
    tail = read_tail(job_dir(state, job) / OUTPUT_NAME) if result is not None else None
    lines, truncated = tail if isinstance(tail, tuple) else ([], False)
    payload: dict[str, Any] = {
        "job": JOBS[job].name,
        "running": is_running,
        "result": result,
        "output": {"readable": isinstance(tail, tuple), "lines": lines, "truncated": truncated},
        "verify": None,
        "plan": None,
    }
    if result is not None and result.get("status") == "finished":
        if job == "verify-registration":
            payload["verify"] = parse_verify(lines)
        else:
            payload["plan"] = parse_settle(lines)
    return payload


def _read_conclusion(state: Path) -> dict[str, Any] | None:
    path = job_dir(state, "verify-registration") / CONCLUSION_NAME
    value: Any = None
    try:
        if path.stat().st_size <= RESULT_MAX_BYTES:
            value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.debug("体检结论不可读: %s", path, exc_info=True)
    return value if isinstance(value, dict) else None


def _legacy_conclusion(state: Path) -> dict[str, Any] | None:
    """升级前的旧结果没有独立结论文件：把 ``finished`` 的结果与输出尾合成同一形状。

    只在已完成的旧结果上回退，运行中、超时、中断与拉起失败都按无结论处理；不写盘，
    页面仍只读。
    """
    result = read_result(state, "verify-registration")
    if result is None or result.get("status") != "finished":
        return None
    tail = read_tail(job_dir(state, "verify-registration") / OUTPUT_NAME)
    return {
        "finished_at": result.get("finished_at"),
        "exit_code": result.get("exit_code"),
        "registration_id": result.get("registration_id"),
        **parse_verify(tail[0] if isinstance(tail, tuple) else []),
    }


def verify_summary(
    state: Path | None, registration_id: str | None, now: datetime | None = None
) -> dict[str, Any] | None:
    """§4.1 第 8 行用的最近一次**已完成**体检结论；从未完成过体检返回 ``None``。

    - 绑定完成时的 ``registration_id``：重注册后旧结论作废（``stale``），不再参与判定。
    - 带完成时刻：超过 :data:`VERIFY_EXPIRY`（7 天）或时刻不可解析按过期（``expired``）处理，
      同样不参与判定，由横幅如实标注。
    - 结论独立落盘，重跑运行中、超时、中断或拉起失败都保留上一次已完成的结论。
    - 升级前只有 ``result.json`` 的旧结果按同一形状回退读取，页面不会把「已体检过」显示成
      「从未体检」。
    """
    if state is None:
        return None
    conclusion = _read_conclusion(state) or _legacy_conclusion(state)
    if conclusion is None:
        return None
    exit_code = conclusion.get("exit_code")
    finished = parse_iso_cn(conclusion.get("finished_at"))
    moment = now or now_cn()
    missing = conclusion.get("missing")
    return {
        "finished_at": conclusion.get("finished_at"),
        "exit_code": exit_code if type(exit_code) is int else None,
        "ok": exit_code == 0,
        "registration_id": conclusion.get("registration_id"),
        "stale": not registration_id or conclusion.get("registration_id") != registration_id,
        "expired": finished is None or moment - finished > VERIFY_EXPIRY,
        "failure_code": conclusion.get("failure_code"),
        "failure_task": conclusion.get("failure_task"),
        "missing": [name for name in missing if isinstance(name, str)]
        if isinstance(missing, list)
        else [],
    }


# ---------------------------------------------------------------------------
# 包装进程：持锁运行固定 argv，落盘输出与退出码
# ---------------------------------------------------------------------------


def _registration_id(state: Path) -> str | None:
    value: Any = None
    try:
        value = json.loads((state / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.debug("登记收据不可读，结果不绑定登记编号", exc_info=True)
    raw = value.get("registration_id") if isinstance(value, dict) else None
    return raw if isinstance(raw, str) else None


def _run_child(argv: list[str], state: Path, output: Path) -> tuple[int | None, bool]:
    """运行 CLI；返回 (退出码, 是否超时)。"""
    with output.open("wb") as out:
        try:
            completed = subprocess.run(  # nosec B603 —— argv 由 job_argv 固定生成，无 shell
                argv,
                cwd=APP_ROOT,
                env=_child_env(state),
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.STDOUT,
                timeout=JOB_TIMEOUT_S,
                check=False,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired:
            return None, True
    return completed.returncode, False


def run_job(
    job: str,
    state: Path,
    run_id: str,
    *,
    runner: Callable[[list[str], Path, Path], tuple[int | None, bool]] = _run_child,
    clock: Callable[[], datetime] = now_cn,
) -> int:
    """包装进程主体；返回值即进程退出码（3 = 已有同一作业在跑）。"""
    directory = job_dir(state, job)
    directory.mkdir(parents=True, exist_ok=True)
    lock = _lock(state, job)

    fd = lock.acquire_blocking(
        wait_s=0,
        poll_s=0,
        holder_dead=lambda: _lock_is_dead(lock),
        retry_immediately_after_break=True,
    )
    if fd is None:
        return 3
    try:
        argv = job_argv(job, state)
        base: dict[str, Any] = {
            "job": JOBS[job].name,
            "run_id": run_id,
            "registration_id": _registration_id(state),
            "argv": argv,
            "started_at": clock().isoformat(),
        }
        atomic_write_json(directory / RESULT_NAME, {**base, "status": "running"})
        try:
            exit_code, timed_out = runner(argv, state, directory / OUTPUT_NAME)
            final: Mapping[str, Any] = {
                "status": "timed_out" if timed_out else "finished",
                "exit_code": exit_code,
            }
        except OSError as exc:
            logger.warning("作业 %s 拉起失败: %s", job, exc)
            final = {"status": "spawn_failed", "exit_code": None}
        finished_at = clock().isoformat()
        if job == "verify-registration" and final["status"] == "finished":
            # 先落结论再落结果：读到「已结束」的页面一定能读到对应结论。
            tail = read_tail(directory / OUTPUT_NAME)
            atomic_write_json(
                directory / CONCLUSION_NAME,
                {
                    "finished_at": finished_at,
                    "exit_code": final["exit_code"],
                    "registration_id": base["registration_id"],
                    **parse_verify(tail[0] if isinstance(tail, tuple) else []),
                },
            )
        atomic_write_json(directory / RESULT_NAME, {**base, **final, "finished_at": finished_at})
    finally:
        lock.release(fd)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="计划任务页只读后台作业的包装进程")
    parser.add_argument("job", choices=sorted(JOBS))
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    if not _RUN_ID.match(args.run_id) or not args.state_root.is_absolute():
        parser.error("run-id 或状态根无效")
    return run_job(args.job, args.state_root, args.run_id)


if __name__ == "__main__":
    raise SystemExit(main())
