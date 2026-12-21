"""在独立进程的同一线程内运行历史池 NT 撮合并释放资源。"""

from __future__ import annotations

import argparse
import gc
import logging
import os
import subprocess
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from typing import Any

from my_trader_pkg.common.proc_util import run_with_tree_timeout
from my_trader_pkg.common.process_guard import NO_WINDOW
from my_trader_pkg.research import platform_experiment
from my_trader_pkg.research.pool_comparison_inputs import (
    ArmResult,
    FrozenPoolInput,
    PoolComparisonRequest,
)


_LOG = logging.getLogger(__name__)


def run_isolated_nt(
    request: PoolComparisonRequest,
    frozen: FrozenPoolInput,
    baseline: ArmResult,
    variant: ArmResult,
    *,
    cancelled: Callable[[], bool],
) -> dict[str, Any]:
    """只启动本轮的固定模块，取消、超时或异常时收回同一个进程句柄。"""
    from my_trader_pkg.adapters.backtest_runner import (
        _WORKER_BOOTSTRAP_CODE,
        _build_worker_env,
        _resolve_backtest_timeout_s,
        _resolve_job_timeout_sec,
        _resolve_worker_python_exe,
    )

    if cancelled():
        raise RuntimeError("NT 回测已取消或作业租约失效")
    with TemporaryDirectory(prefix="pc_nt_worker_") as name:
        scratch = Path(name)
        (scratch / "job.json").write_bytes(
            platform_experiment.encoded(
                {
                    "request": request.model_dump(mode="json"),
                    "frozen": frozen.model_dump(mode="json"),
                    "arms": {name: arm.data for name, arm in (("a", baseline), ("b", variant))},
                }
            )
        )
        for label, arm in (("a", baseline), ("b", variant)):
            series = scratch / label / "lt-primary" / "pool-series.sqlite"
            series.parent.mkdir(parents=True)
            series.write_bytes(arm.series_db.read_bytes())
        app_root = Path(__file__).resolve().parents[2]
        command = [
            _resolve_worker_python_exe(),
            "-X",
            "utf8",
            "-c",
            _WORKER_BOOTSTRAP_CODE,
            str(app_root),
            "my_trader_pkg.research.pool_comparison_nt_worker",
            str(scratch),
            str(os.getpid()),
        ]
        job_timeout = _resolve_job_timeout_sec({})
        runtime_timeout = _resolve_backtest_timeout_s()
        timeout = min(job_timeout, runtime_timeout) if runtime_timeout > 0 else job_timeout
        stop = Event()
        cancel_event = Event()
        launcher_pid = None

        def watch_lease() -> None:
            while not stop.wait(0.25):
                try:
                    if not cancelled():
                        continue
                except Exception:
                    _LOG.exception("无法核验历史池 NT 作业租约")
                cancel_event.set()
                return

        def remember_launcher(proc: subprocess.Popen[bytes]) -> None:
            nonlocal launcher_pid
            launcher_pid = proc.pid

        with (scratch / "worker.log").open("w+b") as log:
            watcher = Thread(target=watch_lease, name="pool-nt-worker-lease", daemon=True)
            watcher.start()
            try:
                execution = run_with_tree_timeout(
                    command,
                    timeout=timeout,
                    cancel_event=cancel_event,
                    kill_on_normal_exit=True,
                    on_started=remember_launcher,
                    cwd=app_root,
                    env=_build_worker_env(),
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    creationflags=NO_WINDOW,
                )
            finally:
                stop.set()
                watcher.join()
            if execution.returncode != 0:
                end = log.seek(0, os.SEEK_END)
                log.seek(max(end - 4096, 0))
                tail = log.read().decode("utf-8", errors="replace")
                raise RuntimeError(
                    f"历史池 NT 子进程退出码 {execution.returncode}，日志尾部：{tail}"
                )
        report = platform_experiment.read_json(scratch / "result.json")
        worker = report["nt_worker"]
        if worker["parent_pid"] != os.getpid() or launcher_pid not in (
            worker["pid"],
            worker["native_parent_pid"],
        ):
            raise ValueError("历史池 NT 子进程回执身份不符")
        return report


def main() -> int:
    from my_trader_pkg.adapters._backtest_worker import _watch_parent_liveness
    from my_trader_pkg.research.pool_comparison_nt import run_lt_comparison_nt

    parser = argparse.ArgumentParser(description="执行一次私有历史池 NT 回测")
    parser.add_argument("scratch", type=Path)
    parser.add_argument("parent_pid", type=int)
    args = parser.parse_args()
    scratch = args.scratch
    if not scratch.is_absolute() or args.parent_pid <= 0:
        raise ValueError("私有作业目录或父进程身份非法")
    _watch_parent_liveness(args.parent_pid)
    data = platform_experiment.read_json(scratch / "job.json")
    request = PoolComparisonRequest.model_validate(data["request"])
    frozen = FrozenPoolInput.model_validate(data["frozen"])
    baseline, variant = (ArmResult(scratch / name, data["arms"][name], {}) for name in ("a", "b"))
    # 父进程判活线程不参与 NT 对象回收。每个分段释放后在创建线程显式收集循环引用。
    gc.disable()
    try:
        result = run_lt_comparison_nt(
            request, frozen, baseline, variant, release_segment=gc.collect
        )
    finally:
        gc.collect()
    result["nt_worker"] = {
        "pid": os.getpid(),
        "parent_pid": args.parent_pid,
        "native_parent_pid": os.getppid(),
    }
    (scratch / "result.json").write_bytes(platform_experiment.encoded(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
