"""miniquote 内存硬顶的**常驻 Job 持有者** —— 让「8GB 硬顶」真正可复核、可重设、可持续。

## 为什么需要它（2026-10-01 实测，见 SPEC §3.2「实测记录」）

Windows Job 对象在**最后一个句柄关闭**后：对象仍由成员进程保活（限额继续生效），
但**名字被摘除**（`OpenJobObjectW` → err=2）。于是短命守卫（每 1 分钟一轮）从第二轮起
永远打不开首轮那个 Job，只能新建空 Job 再 assign 已在旧 Job 中的 miniquote ⇒
`err=50`（ERROR_NOT_SUPPORTED，不允许嵌套）⇒ 真机表现为心跳 `job_object_ok=false` +
**每分钟一条 critical 告警**（2026-09-30 19:19 起每分钟约一条，10-02 08:36 累计 2065 条），且**改限额/撤销限额
都落不到活着的那个 Job 上**（按名够不着）。

**本模块的职责**：长期持有该命名 Job 的句柄，使

1. 名字不消失 ⇒ 守卫每轮都能 `OpenJobObjectW` 打开并**复核**（成员资格 + 实际限额）；
2. 行情进程重启后**新的 miniquote 可被重新 assign** 进同一 Job（旧成员退出不销毁对象）；
3. 限额可被重设（`SetInformationJobObject` 在同一对象上生效）。

## 边界（越界即错）

- **不杀进程**：本模块只做 Job 归属与限额，**从不** terminate 任何进程；RSS 判活与
  有序重启仍归 `terminal_guard`（短命 supervisor）。
- **不设 `KILL_ON_JOB_CLOSE`**：持有者退出/被重启是**常态**，带上该位就是「持有者退场
  即处决行情进程」（2026-09-30 现场事故的成因）。
- 无 miniquote 时**不报错**，写 `action=absent` 心跳后继续等（终端可能尚未启动）。

## 运行形态

常驻进程 ``python -m my_trader_pkg.common.terminal_job_holder``，由
`stack_watchdog` 互盯（缺失即拉起）——**不要**注册成短命计划任务（那正是本模块要治的
形态）。心跳与 PID 文件落 `heartbeat_dir()`；`--once` 供冒烟/测试单轮执行。
"""

from __future__ import annotations

import argparse
import contextlib
import logging
import os
import signal
import time
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common import win_job_object as wjo
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.env_utils import env_float, env_int, env_str_raw
from my_trader_pkg.intel.heartbeat import heartbeat_dir

logger = logging.getLogger("hx.terminal_job_holder")

_DEFAULT_INTERVAL_SEC = 15
_DEFAULT_JOB_LIMIT_GB = 8.0
_HEARTBEAT_NAME = "terminal_job_holder.json"
_PID_NAME = "terminal_job_holder.pid"
#: PID 文件里写的模块名 —— stack_watchdog 用「cmdline 含此串」判真身（同 worker/ai 范式）。
ENTRY_MODULE = "my_trader_pkg.common.terminal_job_holder"


def _state_dir() -> Path:
    """心跳/PID 目录：显式 ``TERMINAL_HOLDER_STATE_DIR`` 优先（测试隔离），否则跟随批次状态根。"""
    raw = env_str_raw("TERMINAL_HOLDER_STATE_DIR").strip()
    return Path(raw) if raw else heartbeat_dir()


def heartbeat_path() -> Path:
    """持有者心跳文件（与批次/守卫共用同一状态根，不另立路径推导）。"""
    return _state_dir() / _HEARTBEAT_NAME


def pid_file_path() -> Path:
    """持有者 PID 文件（供 `stack_watchdog.pid_file_alive` 复用既有判活范式）。"""
    return _state_dir() / _PID_NAME


def job_limit_mb() -> int:
    """硬顶（MB）。与守卫共用 `TERMINAL_GUARD_JOB_LIMIT_GB`，避免两处口径。"""
    return int(env_float("TERMINAL_GUARD_JOB_LIMIT_GB", _DEFAULT_JOB_LIMIT_GB) * 1024)


def interval_sec() -> float:
    raw = env_int("TERMINAL_HOLDER_INTERVAL_SEC", _DEFAULT_INTERVAL_SEC)
    return float(raw if raw > 0 else _DEFAULT_INTERVAL_SEC)


def _write_heartbeat(payload: dict[str, Any]) -> None:
    try:
        atomic_write_json(heartbeat_path(), payload)
    except Exception as exc:  # 心跳失败不得中断持有（否则硬顶随持有者一起消失）
        logger.warning("terminal_job_holder 心跳落盘失败 (non-fatal): %s", exc)


def _claim_single_instance(*, _alive: Callable[[int], bool] | None = None) -> bool:
    """单实例占位：已有**活着的**持有者 → 返回 False（本进程立即退出）。

    判活口径与 `stack_watchdog` 同源（PID 文件 + python 映像 + cmdline 含模块名），
    避免「真身判断只看 PID」的经典误判（PID 复用）。读取失败一律按「可启动」处理：
    重复实例的代价是多一个持有句柄（同一 Job，幂等），比「谁也不持有」安全得多。
    """
    pid_path = pid_file_path()
    if not pid_path.exists():
        return True
    try:
        pid = int(pid_path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return True
    probe = _alive
    if probe is None:
        from my_trader_pkg.stack_watchdog import pid_file_alive

        def _probe(p: int) -> bool:
            return pid_file_alive(pid_path, ENTRY_MODULE) and p == pid

        probe = _probe
    try:
        if pid > 0 and probe(pid):
            return False
    except Exception:
        logger.debug("单实例判活探测异常，按可启动处理", exc_info=True)
    return True


def _record_self(pid: int) -> bool:
    """写 PID 文件（供 watchdog / 单实例判活）。失败**不静默**（否则判活恒假 ⇒ 反复重拉）。"""
    ok = False
    try:
        pid_file_path().parent.mkdir(parents=True, exist_ok=True)
        pid_file_path().write_text(str(pid), encoding="utf-8")
        ok = True
    except OSError as exc:
        logger.warning("terminal_job_holder PID 文件写入失败 (non-fatal，但会让判活恒假): %s", exc)
    return ok


def _assign_once(job: int, pid: int, want_limit_mb: int) -> tuple[str, dict[str, Any]]:
    """对单个 miniquote 做「已在 → 复核/纠偏；不在 → assign」；返回 (action, 附加字段)。

    限额一律以**有限值或 None** 上报（``None`` = 无硬顶）；绝不写 ``inf``（会让
    `atomic_write_json(allow_nan=False)` 抛错 ⇒ 整轮心跳静默不落盘）。
    """
    in_job = wjo.is_process_in_job(job, pid)
    if isinstance(in_job, Unknown):
        return "probe_unknown", {"detail": str(in_job)}

    def _fix_limit() -> tuple[str, dict[str, Any]]:
        """复核实际限额；与配置不符（含未设/升/降）就就地重设。"""
        limit = wjo.query_process_memory_limit_mb(job)
        if isinstance(limit, Unknown):
            return "holding_unverified", {"detail": str(limit), "verified_limit_mb": None}
        if limit != float(want_limit_mb):
            reset = wjo.set_process_memory_limit_mb(job, want_limit_mb)
            if isinstance(reset, Unknown):
                return "limit_reset_failed", {
                    "detail": str(reset),
                    "verified_limit_mb": None if limit is None else float(limit),
                }
            return "limit_reset", {"verified_limit_mb": float(want_limit_mb)}
        return "holding", {"verified_limit_mb": float(limit)}

    if in_job:
        return _fix_limit()

    assigned = wjo.assign_process(job, pid)
    if assigned is True:
        action, extra = _fix_limit()
        # assign 成功是主事件；限额纠偏作为附加信息保留
        return ("assigned" if action == "holding" else f"assigned_{action}"), extra
    in_any = wjo.is_process_in_any_job(pid)
    return "assign_failed", {
        "detail": str(assigned),
        # 实测事实（不是 errno 猜测）：err=50 的典型成因 = 进程已在**别的** Job 里。
        "in_any_job": None if isinstance(in_any, Unknown) else in_any,
    }


def run_holder(
    *,
    job_name: str = wjo.JOB_NAME_DEFAULT,
    limit_mb: int | None = None,
    interval: float | None = None,
    max_rounds: int | None = None,
    record_self: bool = True,
    _find: Callable[[], int | None] | None = None,
    _sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """持有循环（依赖可注入，便于测试）。返回最后一轮心跳行。

    ``max_rounds`` 供 `--once`（=1）与测试使用；生产为 ``None``（常驻）。
    ``record_self=False`` 供诊断口径（``--once``）：不写 PID 占位文件 ——
    诊断进程退出后留下死 PID 会诱发 watchdog 在下一冷却窗多拉一个常驻实例
    （2026-10-02 24h 审计 P3）。
    """
    from my_trader_pkg.common.terminal_guard import find_miniquote_pid

    find = _find or find_miniquote_pid
    limit = job_limit_mb() if limit_mb is None else limit_mb
    wait = interval_sec() if interval is None else interval

    job = wjo.create_job(job_name, limit)
    if isinstance(job, Unknown):
        unavailable: dict[str, Any] = {
            "ts": time.time(),
            "action": "job_unavailable",
            "job_name": job_name,
            "limit_mb": limit,
            "detail": str(job),
            "holder_pid": None,
        }
        _write_heartbeat(unavailable)
        return unavailable

    if record_self:
        _record_self(os.getpid())
    row: dict[str, Any] = {"action": "starting"}
    rounds = 0
    try:
        while max_rounds is None or rounds < max_rounds:
            rounds += 1
            # 每轮重读 env（2026-10-02 24h 审计 P2）：守卫按当轮 env 双向重设限额
            # （terminal_guard「升/降」），若持有者定格在启动快照，会以更高频率
            # （15s vs 60s）把守卫刚设的新值改回旧值 —— 紧急调低硬顶静默失效。
            # limit_mb 显式注入（测试）时保持固定值不重读。
            if limit_mb is None:
                limit = job_limit_mb()
            row = {
                "ts": time.time(),
                "holder_pid": os.getpid(),
                "job_name": job_name,
                "limit_mb": limit,
                "miniquote_pid": None,
                "action": "absent",
                "reason": "miniquote 未运行",
            }
            pid = find()
            if pid is not None:
                row["miniquote_pid"] = pid
                action, extra = _assign_once(job, pid, limit)
                row["action"] = action
                row["reason"] = extra.pop("detail", action)
                row.update(extra)
            _write_heartbeat(row)
            if max_rounds is not None and rounds >= max_rounds:
                break
            _sleep(wait)
    except (KeyboardInterrupt, SystemExit):
        logger.info("terminal_job_holder 收到退出信号，释放句柄")
    finally:
        wjo.close_job(job)
    return row


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="miniquote 内存硬顶 Job 常驻持有者")
    parser.add_argument("--once", action="store_true", help="只跑一轮（冒烟/诊断）")
    parser.add_argument("--job-name", default=wjo.JOB_NAME_DEFAULT, help="Job 名（测试隔离）")
    parser.add_argument("--interval", type=float, default=None, help="轮询间隔秒")
    parser.add_argument("--force", action="store_true", help="忽略单实例占位（诊断用）")
    args = parser.parse_args(argv)

    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging(level=logging.INFO)

    if not wjo.supported():
        logger.warning("非 Windows：terminal_job_holder 无事可做，正常退出")
        return 0
    if not args.force and not args.once and not _claim_single_instance():
        logger.info("已有存活持有者，本实例退出（单实例）")
        return 0

    # SIGTERM 走 KeyboardInterrupt 同路径，保证句柄在受控退出时释放
    with contextlib.suppress(AttributeError, ValueError):
        signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))

    row = run_holder(
        job_name=args.job_name,
        interval=args.interval,
        max_rounds=1 if args.once else None,
        # --once 是诊断口径：跳过单实例占位检查，故也不得覆写 PID 占位文件
        # （否则诊断进程退出后留下死 PID ⇒ watchdog 下一冷却窗多拉一个实例）。
        # --force 是接管口径（持有者死了但占位残留），覆写 PID 属期望行为，保持。
        record_self=not args.once,
    )
    logger.info(
        "terminal_job_holder pid=%s miniquote=%s action=%s limit=%sMB reason=%s",
        row.get("holder_pid"),
        row.get("miniquote_pid"),
        row.get("action"),
        row.get("limit_mb"),
        row.get("reason"),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
