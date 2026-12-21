"""日线导入的独立写进程与有界监督；写锁始终归实际写者所有。"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ

STARTUP_TIMEOUT_S = 30.0
CLEANUP_TIMEOUT_S = 5.0
OUTPUT_LIMIT_BYTES = 1024 * 1024


class ImportRecoveryBlocked(RuntimeError):
    """无法证明旧写进程已退出，必须人工核实后才能恢复。"""


class _ImportDeadline:
    """只按阶段/批次换预算；业务心跳不会延长卡住的事务。"""

    def __init__(self, path: Path, execution_id: str, timeout_s: float) -> None:
        self.path = path
        self.execution_id = execution_id
        self.timeout_s = timeout_s
        self.cancel = threading.Event()
        self.stop_event = threading.Event()
        self.progress: dict[str, Any] = {}
        self.reason: str | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        deadline = time.monotonic() + max(STARTUP_TIMEOUT_S, self.timeout_s)
        token: tuple[object, ...] | None = None
        sequence = 1
        try:
            while not self.stop_event.is_set():
                while not self.stop_event.is_set():
                    try:
                        value = json.loads((self.path / f"{sequence:08d}.json").read_bytes())
                    except OSError:
                        # Windows 耐久写重开期间可短暂拒读；保留原期限，不能续命。
                        break
                    if (
                        not isinstance(value, dict)
                        or value.get("execution_id") != self.execution_id
                    ):
                        raise ValueError("导入进度身份不符")
                    current = (value.get("stage"), value.get("batch"), value.get("input"))
                    self.progress = value
                    if current != token:
                        token = current
                        deadline = time.monotonic() + self.timeout_s
                    sequence += 1
                if time.monotonic() >= deadline:
                    self.reason = "TIMEOUT"
                    self.cancel.set()
                    return
                self.stop_event.wait(0.02)
        except Exception as exc:
            # 监督自身失效必须取消，不能留下失去期限的写进程。
            self.reason = f"PROGRESS_INVALID: {type(exc).__name__}: {exc}"
            self.cancel.set()

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self.thread.join()


def _worker_command(
    home: Path,
    run_dir: Path,
    phase: str,
    timeout_s: float,
    stale_run_s: float,
    control: Path,
) -> list[str]:
    return [
        sys.executable,
        "-m",
        "my_trader_pkg.lakehouse.daily_history_worker",
        "--home",
        str(home),
        "--run-dir",
        str(run_dir),
        "--phase",
        phase,
        "--batch-timeout-s",
        str(timeout_s),
        "--stale-run-s",
        str(stale_run_s),
        "--control",
        str(control),
    ]


def _record_failure(
    home: Path,
    control: Path,
    watch: _ImportDeadline,
    evidence: dict[str, object],
    reason: str,
) -> None:
    """仅在已排空且重新持库锁时补主收据；所有失败保留监督阶段证据。"""
    drained = evidence.get("tree_drained") is True
    stage: dict[str, Any] = {
        "schema_version": 1,
        "stage": "daily-history-hard-timeout",
        "status": "FAILED_PARTIAL" if drained else "BLOCKED",
        "reason": reason,
        "execution_id": control.name,
        "observed_at": dt.datetime.now(CN_TZ).isoformat(),
        "progress": dict(watch.progress),
        "process_tree": dict(evidence),
    }
    stage_path = control / "supervision.json"
    atomic_write_json(stage_path, stage, durable=True)
    if not drained:
        # 不自动清除此闩；未知时新监督入口不能继续起第二次尝试。
        atomic_write_json(home / "stock-daily-import-blocked.json", stage, durable=True)
        return
    raw_receipt = watch.progress.get("receipt")
    if not isinstance(raw_receipt, str):
        return
    receipt_path = Path(raw_receipt).resolve()
    if receipt_path.parent != home / "daily-history-runs":
        raise ValueError("写进程收据落点不属于当前湖仓")
    try:
        with exclusive_file_lock(home / ".stock-daily.lock", blocking=False):
            receipt = json.loads(receipt_path.read_bytes())
            if receipt.get("process_id") != watch.progress.get("process_id"):
                return  # 已由另一持锁进程接管，不能覆盖其运行事实。
            if receipt.get("status") == "IMPORTED":
                return  # 已提交的历史事实不因返回通道失败而抹去。
            receipt.update(
                status="FAILED_PARTIAL",
                batch_state="TERMINATED",
                error=reason,
                stage_receipt=str(stage_path),
                process_tree=dict(evidence),
                last_activity_at=stage["observed_at"],
            )
            atomic_write_json(receipt_path, receipt, durable=True)
    except OSError as exc:
        stage["receipt_finalization"] = f"UNAVAILABLE: {exc}"
        atomic_write_json(stage_path, stage, durable=True)


def supervise_import(
    home: Path,
    run_dir: Path,
    *,
    phase: str,
    batch_timeout_s: float,
    stale_run_s: float,
) -> dict[str, Any]:
    """监督锁覆盖启动、排空及失败留痕；库锁另由实际写进程持有。"""
    home = home.resolve()
    home.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(home / ".stock-daily-supervisor.lock", blocking=False):
        return _supervise_import_locked(
            home,
            run_dir,
            phase=phase,
            batch_timeout_s=batch_timeout_s,
            stale_run_s=stale_run_s,
        )


def _supervise_import_locked(
    home: Path,
    run_dir: Path,
    *,
    phase: str,
    batch_timeout_s: float,
    stale_run_s: float,
) -> dict[str, Any]:
    """用唯一整树原语执行写进程；异常/超时均须保存真实收口结果。"""
    from my_trader_pkg.common.proc_util import run_with_tree_timeout
    from my_trader_pkg.lakehouse.daily_history_job import ImportBatchTimeout

    home, run_dir = home.resolve(), run_dir.resolve()
    blocked = home / "stock-daily-import-blocked.json"
    if blocked.exists():
        state = json.loads(blocked.read_bytes())
        if state.get("status") != "DRAINED":
            raise ImportRecoveryBlocked(f"旧导入进程收口未知，禁止自动重试: {blocked}")
    manifest = json.loads((run_dir / f"{phase}-frames-manifest.json").read_bytes())
    batches = manifest.get("exports")
    if not isinstance(batches, list) or not batches:
        raise ValueError("没有真实帧")
    overall_timeout = max(STARTUP_TIMEOUT_S, batch_timeout_s) + (len(batches) + 4) * batch_timeout_s
    if not math.isfinite(overall_timeout):
        raise ValueError("导入总预算必须是有限秒数")
    control = home / "daily-history-runs" / "workers" / uuid4().hex
    control.mkdir(parents=True)
    watch = _ImportDeadline(control / "progress", control.name, batch_timeout_s)
    evidence: dict[str, object] = {}
    execution: dict[str, Any] = {
        "status": "RUNNING",
        "execution_id": control.name,
        "supervisor_pid": os.getpid(),
        "control": str(control),
        "started_at": dt.datetime.now(CN_TZ).isoformat(),
    }
    # 在任何子进程出生前落闩；父被硬杀会保留未知执行，库锁已释放也不能自动放行。
    atomic_write_json(blocked, execution, durable=True)

    def on_started(proc: subprocess.Popen) -> None:
        execution["root_pid"] = proc.pid
        atomic_write_json(blocked, execution, durable=True)

    watch.start()
    try:
        try:
            result = run_with_tree_timeout(
                _worker_command(home, run_dir, phase, batch_timeout_s, stale_run_s, control),
                timeout=overall_timeout,
                timeout_grace_s=CLEANUP_TIMEOUT_S,
                kill_on_normal_exit=True,
                tree_evidence=evidence,
                on_started=on_started,
                cancel_event=watch.cancel,
                max_output_bytes=OUTPUT_LIMIT_BYTES,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=str(Path(__file__).resolve().parents[2]),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except BaseException as exc:
            watch.stop()
            reason = watch.reason or (
                "TIMEOUT" if isinstance(exc, subprocess.TimeoutExpired) else repr(exc)
            )
            _record_failure(home, control, watch, evidence, reason)
            if evidence.get("tree_drained") is not True:
                raise ImportRecoveryBlocked(f"导入写进程未确认收口: {control}") from exc
            if isinstance(exc, subprocess.TimeoutExpired):
                raise ImportBatchTimeout(f"导入阶段超过期限，写进程已退出: {control}") from exc
            raise
    finally:
        watch.stop()
        if evidence.get("tree_drained") is True:
            execution.update(status="DRAINED", process_tree=dict(evidence))
            atomic_write_json(blocked, execution, durable=True)
    if evidence.get("tree_drained") is not True:
        _record_failure(home, control, watch, evidence, "TREE_NOT_DRAINED")
        raise ImportRecoveryBlocked(f"导入写进程未确认收口: {control}")
    if watch.reason is not None:
        _record_failure(home, control, watch, evidence, watch.reason)
        raise ImportBatchTimeout(f"导入监督已停止本轮执行: {watch.reason}: {control}")
    try:
        payload = json.loads((control / "result.json").read_bytes())
        if not isinstance(payload, dict) or payload.get("execution_id") != control.name:
            raise ValueError("导入结果身份不符")
    except (OSError, ValueError) as exc:
        _record_failure(home, control, watch, evidence, f"RESULT_INVALID: {exc}")
        raise RuntimeError(f"导入进程退出但结果缺失或无效: {control}") from exc
    if result.returncode != 0 or payload.get("status") != "OK":
        error = str(payload.get("error", "导入进程失败"))
        _record_failure(home, control, watch, evidence, error)
        kind = payload.get("error_type")
        if kind == "ImportBatchTimeout":
            raise ImportBatchTimeout(error)
        if kind == "ValueError":
            raise ValueError(error)
        if kind in {"OSError", "PermissionError", "FileNotFoundError"}:
            raise OSError(error)
        raise RuntimeError(error)
    return dict(payload["result"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--phase", required=True)
    parser.add_argument("--batch-timeout-s", type=float, required=True)
    parser.add_argument("--stale-run-s", type=float, required=True)
    parser.add_argument("--control", type=Path, required=True)
    args = parser.parse_args()
    from my_trader_pkg.lakehouse.daily_history_job import _import_run_worker

    sequence = 0

    def progress(receipt: Path, stage: str, payload: dict[str, Any]) -> None:
        nonlocal sequence
        sequence += 1
        atomic_write_json(
            args.control / "progress" / f"{sequence:08d}.json",
            {
                "execution_id": args.control.name,
                "receipt": str(receipt),
                "stage": stage,
                "batch": payload.get("current_batch"),
                "input": payload.get("current_input"),
                "process_id": payload["process_id"],
            },
            durable=True,
            overwrite=False,
        )

    try:
        result = _import_run_worker(
            args.home,
            args.run_dir,
            phase=args.phase,
            batch_timeout_s=args.batch_timeout_s,
            stale_run_s=args.stale_run_s,
            progress=progress,
        )
    except BaseException as exc:
        atomic_write_json(
            args.control / "result.json",
            {
                "execution_id": args.control.name,
                "status": "ERROR",
                "error_type": type(exc).__name__,
                "error": str(exc),
            },
            durable=True,
        )
        return 2
    atomic_write_json(
        args.control / "result.json",
        {"execution_id": args.control.name, "status": "OK", "result": result},
        durable=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
