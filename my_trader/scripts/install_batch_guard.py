#!/usr/bin/env python3
"""覆盖安装前活跃批槽检查 + 安装后补跑被安装打断的批（只读 / 幂等 / 有限）。

事故背景（2026-12-03）：``afterclose`` 批 15:45 起跑，16:04 被 1.0.90 覆盖安装
杀掉，槽位以 ``unknown_execution`` + ``returncode=124`` 结清；此后没人补跑，
``afterclose`` 心跳停在前一业务日，下游 ``pool_series`` 因而空跑。本脚本把
「装之前先看有没有人在跑」和「装完把被自己打断的批补回来」固化成同一条链。

两个互斥入口
------------
``--pre-install``（只读、可阻断）：
  读调度槽库与结清台账，列出仍在飞 / 已认领未结清的 ``run_batch`` 批槽。
  退出码 ``0`` = 无活跃批（可安装）；``2`` = 存在活跃批（建议延后；给出
  ``--allow-active`` 时降级为告警并返回 0，输出明确写「显式强制」）；``1`` =
  检查自身失败（清单/槽库/状态根不可读）。不写槽库、不杀进程。

``--post-install [--apply]``（默认 dry-run，``--apply`` 才真跑）：
  两路证据、一套判定，挑出「最近 N 小时（``--since-hours``，默认 24h）内、
  ``unknown_execution`` + ``returncode=124``、安装打断、且尚未补跑」的批：
  1. ``<STATE>/data/project_schedule_settlements.jsonl``（人工结清台账，权威）；
  2. 槽库里的现场证据：仍是活跃状态、``orphaned_runner=true``、``rc=124``、
     整树 ``UNKNOWN`` 且 runner_pid 已退出的槽（安装当场就能补，不必等人工收口）。
  - 业务日 = 槽位所在业务日，必须等于北京今日；跨日一律跳过（``run_batch``
    不接受历史业务日写生产规范产物）；
  - 已过该任务在 ``configs/scheduled_tasks.toml`` 登记的 ``business_cutoff`` /
    ``window_end`` 时，安装打断类（结清原因含安装/覆盖/install，或槽位
    ``orphaned_runner`` 签名）按「修复口径」放行到本业务日结束并留痕；其余一律
    跳过（不硬跑）；
  - 该批该业务日已有 ``ok=True`` 心跳或 ``completed`` 槽位一律跳过（不重跑成功批）；
  - 真跑命令 = 该任务登记的 ``runtime.argv`` + ``--date <YYYYMMDD>``，与计划任务
    同形态（含 ``--live`` 等），用安装后的 python（``-B``）串行执行、带超时；
  - 补跑凭据落 ``<STATE>/data/install_catchup_receipts.jsonl``，同一结清记录至多
    补跑一次；每批 rc/耗时/末段输出落 ``<STATE>/logs/install_catchup_<YYYYMMDD>.log``。
  退出码 ``0`` = 无事可做或全部补跑完成（``rc∈{0,1}``，``rc=1`` 为降级但完成）；
  ``1`` = 有补跑失败（逐条列出）；``2`` = 参数/环境错误。

唯一权威复用
------------
- 活跃状态枚举 ``ACTIVE_SLOT_STATUSES``、旧日放行 ``prior_day_slot_released``、
  判活 ``pid_liveness`` 全部直接复用，不在 scripts 里复制第二份；
- 「任务 → 批 / argv / 窗口」不复制 ``run_batch._BATCHES``，唯一来源是
  ``configs/scheduled_tasks.toml`` 的 ``[tasks.*.runtime]``；
- 证据面与判定面在 :mod:`scripts.install_batch_guard_evidence`（纯只读），
  本文件只做参数解析、渲染、补跑执行与凭据落盘。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

_APP_ROOT = Path(__file__).resolve().parents[1]
if str(_APP_ROOT) not in sys.path:
    sys.path.insert(0, str(_APP_ROOT))

from my_trader_pkg.common.proc_util import pid_liveness
from my_trader_pkg.common.tz_utils import now_cn
from scripts.install_batch_guard_evidence import (
    MANIFEST_REL,
    ActiveSlot,
    BatchEntry,
    CatchupPlan,
    GuardError,
    Settlement,
    collect_active_slots,
    connect_readonly,
    load_batch_entries,
    plan_catchups,
    read_receipts,
    read_settlements,
    read_slot_evidence,
    today_cn,
)

_RUN_BATCH_MODULE = "my_trader_pkg.intel.run_batch"
_SLOTS_DB_REL = Path("data") / "project_schedule.sqlite"
_SETTLEMENTS_REL = Path("data") / "project_schedule_settlements.jsonl"
_RECEIPTS_REL = Path("data") / "install_catchup_receipts.jsonl"
_EXIT_OK = 0
_EXIT_FAILED = 1
_EXIT_ACTIVE = 2
_EXIT_USAGE_OR_ENV = 2
_LOG = logging.getLogger(__name__)


def _resolve_app_root(raw: str) -> Path:
    root = Path(raw).expanduser() if raw else _APP_ROOT
    if not root.is_absolute():
        raise GuardError(f"代码根必须是绝对路径: {root}")
    return root


def _resolve_state_root(raw: str) -> Path:
    """状态根：显式参数优先，其次 ``terminal_state_root()`` 的唯一权威算法。"""
    if raw:
        target = Path(raw).expanduser()
        if not target.is_absolute():
            raise GuardError(f"状态根必须是绝对路径: {raw}")
        return target
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    try:
        return terminal_state_root()
    except (OSError, RuntimeError, ValueError) as exc:
        raise GuardError(f"状态根不可解析: {exc}") from exc


def _emit(args: argparse.Namespace, human: str, payload: Mapping[str, Any]) -> None:
    """``--json`` 时 JSON 进 stdout、人读摘要进 stderr；否则只打印摘要。"""
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))
        if human:
            print(human, file=sys.stderr)
    elif human:
        print(human)


def _pre_install_error(args: argparse.Namespace, message: str) -> int:
    payload = {
        "schema": "install_batch_guard.pre_install.v1",
        "ok": False,
        "verdict": "error",
        "exit_code": _EXIT_FAILED,
        "state_root": "",
        "slots_db": "",
        "manifest": "",
        "checked_at": now_cn().isoformat(),
        "allow_active": bool(args.allow_active),
        "active_count": 0,
        "active": [],
        "error": message,
    }
    _emit(args, f"[安装前检查] 失败：{message}", payload)
    return _EXIT_FAILED


def run_pre_install(args: argparse.Namespace) -> int:
    """只读检查；返回退出码契约 0/2/1。"""
    state_root: Path | None = None
    app_root: Path | None = None
    db_path: Path | None = None
    entries: dict[str, BatchEntry] = {}
    conn: sqlite3.Connection | None = None
    actives: list[ActiveSlot] = []
    error = ""
    try:
        state_root = _resolve_state_root(args.state_root)
        app_root = _resolve_app_root(args.root)
        entries = load_batch_entries(app_root)
        db_path = state_root / _SLOTS_DB_REL
        conn = connect_readonly(db_path)
    except GuardError as exc:
        error = str(exc)
    if error or conn is None or state_root is None or app_root is None or db_path is None:
        return _pre_install_error(args, error or "调度槽库不可读")
    try:
        with closing(conn):
            actives = collect_active_slots(conn, entries, today_cn(), pid_liveness)
    except sqlite3.Error as exc:
        error = f"调度槽库查询失败: {exc}"
    if error:
        return _pre_install_error(args, error)
    forced = bool(actives) and bool(args.allow_active)
    exit_code = _EXIT_ACTIVE if actives and not args.allow_active else _EXIT_OK
    verdict = "forced" if forced else ("active" if actives else "idle")
    payload = {
        "schema": "install_batch_guard.pre_install.v1",
        "ok": True,
        "verdict": verdict,
        "exit_code": exit_code,
        "state_root": str(state_root),
        "slots_db": str(db_path),
        "manifest": str(app_root / MANIFEST_REL),
        "checked_at": now_cn().isoformat(),
        "allow_active": bool(args.allow_active),
        "active_count": len(actives),
        "active": [item.as_json() for item in actives],
        "error": "",
    }
    _emit(args, _render_pre_install(payload, actives, forced), payload)
    return exit_code


def _render_pre_install(
    payload: Mapping[str, Any], actives: Sequence[ActiveSlot], forced: bool
) -> str:
    lines = [
        f"[安装前检查] 状态根={payload['state_root']}",
        f"[安装前检查] 槽库={payload['slots_db']}",
        f"[安装前检查] 清单={payload['manifest']}",
    ]
    if not actives:
        lines.append("[安装前检查] 无活跃批槽：可以安装。")
        return "\n".join(lines)
    lines.append(f"[安装前检查] 活跃批槽 {len(actives)} 个：")
    for item in actives:
        pid_text = f"pid={item.pid}({item.pid_liveness})" if item.pid is not None else "pid=<无>"
        lines.append(
            f"  - {item.batch} | 槽位={item.slot} | 状态={item.status} | "
            f"认领={item.claimed_at or '<未知>'} | {pid_text} | {item.reason}"
        )
    if forced:
        lines.append(
            "[安装前检查] 显式强制：存在活跃批槽，但已给出 --allow-active，"
            "按操作者显式强制继续（安装可能杀掉在跑批，装完需补跑）。"
        )
    else:
        lines.append(
            "[安装前检查] 建议延后安装，等这批结束后重试；"
            "确需现在装且已确认风险，请显式加 --allow-active。"
        )
    return "\n".join(lines)


@contextmanager
def _read_lock(path: Path) -> Iterator[bool]:
    """补跑互斥：拿不到锁时 yield False（不进入补跑），不抛给调用方。"""
    from my_trader_pkg.common.audit import exclusive_file_lock

    acquired = False
    stack = exclusive_file_lock(path, blocking=False)
    try:
        stack.__enter__()
        acquired = True
    except OSError as exc:
        _LOG.debug("补跑互斥锁被占用（本次跳过）: %s", exc)
        acquired = False
    try:
        yield acquired
    finally:
        if acquired:
            stack.__exit__(None, None, None)


def _append_jsonl(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False, allow_nan=False)
    # 惰性 import：预安装检查只读，不应因补跑互斥模块的配置面告警污染安装日志。
    from my_trader_pkg.common.audit import exclusive_file_lock

    with (
        exclusive_file_lock(path.with_name(path.name + ".lock")),
        path.open("a", encoding="utf-8") as handle,
    ):
        handle.write(line + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _append_log(path: Path, lines: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write("\n".join(lines).rstrip("\n") + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _tail(text: str, limit: int = 2000) -> str:
    value = (text or "").strip()
    if len(value) <= limit:
        return value
    return "..." + value[-limit:]


def _resolve_python(raw: str) -> str:
    """安装后 python：显式参数 → ``sys.executable``；裸名走 PATH。"""
    candidate = (raw or sys.executable or "").strip()
    if not candidate:
        raise GuardError("找不到可用的安装后 python（可用 --python 指定）")
    if os.sep in candidate or (os.altsep and os.altsep in candidate):
        if not Path(candidate).is_file():
            raise GuardError(f"安装后 python 不存在: {candidate}")
        return candidate
    found = shutil.which(candidate)
    if not found:
        raise GuardError(f"安装后 python 不在 PATH: {candidate}")
    return found


def _run_one(
    plan: CatchupPlan,
    *,
    python: str,
    app_root: Path,
    state_root: Path,
    log_path: Path,
    receipts_path: Path,
    now: datetime,
) -> dict[str, Any]:
    """真跑一个批；先写 started 凭据（崩溃也不重复），再写终态凭据与日志。"""
    argv = [
        python,
        "-B",
        "-m",
        _RUN_BATCH_MODULE,
        *plan.argv,
        "--date",
        f"{plan.business_day:%Y%m%d}",
    ]
    started = {
        "schema_version": "install_catchup_receipt.v1",
        "settlement_id": plan.receipt_id,
        "task": plan.task,
        "batch": plan.batch,
        "slot": plan.slot,
        "business_day": plan.business_day.isoformat(),
        "status": "started",
        "at": now.isoformat(),
        "argv": argv,
        "window_note": plan.window_note,
    }
    _append_jsonl(receipts_path, started)
    env = {
        **os.environ,
        "PYTHONDONTWRITEBYTECODE": "1",
        "MT_TASK_STATE_ROOT": str(state_root),
    }
    started_monotonic = time.monotonic()
    returncode: int | None = None
    stdout = ""
    stderr = ""
    status = "failed"
    note = ""
    try:
        completed = subprocess.run(
            argv,
            cwd=str(app_root),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=plan.timeout_s,
            check=False,
            env=env,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        returncode = int(completed.returncode)
        stdout = completed.stdout or ""
        stderr = completed.stderr or ""
        if returncode in (0, 1):
            status = "ok" if returncode == 0 else "ok_degraded"
        else:
            note = f"run_batch 返回 {returncode}（2=致命）"
    except subprocess.TimeoutExpired as exc:
        returncode = None
        stdout = exc.stdout if isinstance(exc.stdout, str) else ""
        stderr = exc.stderr if isinstance(exc.stderr, str) else ""
        status = "timeout"
        note = f"超时 {plan.timeout_s}s（子进程树可能残留，需人工核）"
    except OSError as exc:
        returncode = None
        status = "failed"
        note = f"启动失败: {type(exc).__name__}: {exc}"
    elapsed = time.monotonic() - started_monotonic
    finished_at = now_cn()
    _append_jsonl(
        receipts_path,
        {
            **started,
            "status": status,
            "finished_at": finished_at.isoformat(),
            "returncode": returncode,
            "elapsed_s": round(elapsed, 3),
            "note": note,
            "stdout_tail": _tail(stdout),
            "stderr_tail": _tail(stderr),
        },
    )
    _append_log(
        log_path,
        [
            f"{finished_at.isoformat()} batch={plan.batch} task={plan.task} "
            f"date={plan.business_day:%Y%m%d} rc={returncode} status={status} "
            f"elapsed={elapsed:.1f}s slot={plan.slot}",
            f"  argv={' '.join(argv)}",
            f"  stdout: {_tail(stdout) or '<空>'}",
            f"  stderr: {_tail(stderr) or '<空>'}",
            *([f"  window: {plan.window_note}"] if plan.window_note else []),
            *([f"  note: {note}"] if note else []),
        ],
    )
    return {
        "task": plan.task,
        "batch": plan.batch,
        "business_day": plan.business_day.isoformat(),
        "slot": plan.slot,
        "settlement_id": plan.receipt_id,
        "argv": argv,
        "status": status,
        "returncode": returncode,
        "elapsed_s": round(elapsed, 3),
        "note": note,
    }


def _post_env_error(args: argparse.Namespace, mode: str, message: str) -> int:
    payload = {
        "schema": "install_batch_guard.post_install.v1",
        "ok": False,
        "mode": mode,
        "exit_code": _EXIT_USAGE_OR_ENV,
        "error": message,
        "planned": [],
        "skipped": [],
        "runs": [],
    }
    _emit(args, f"[安装后补跑] 环境错误：{message}", payload)
    return _EXIT_USAGE_OR_ENV


def run_post_install(args: argparse.Namespace) -> int:
    """扫描 + 计划 + （可选）执行补跑；返回 0/1/2。"""
    mode = "apply" if args.apply else "dry-run"
    now = now_cn()
    state_root: Path | None = None
    app_root: Path | None = None
    settlements_path: Path | None = None
    receipts_path: Path | None = None
    entries: dict[str, BatchEntry] = {}
    candidates: list[Settlement] = []
    skipped: list[dict[str, str]] = []
    unreadable = 0
    conn: sqlite3.Connection | None = None
    missing_settlements = False
    missing_db = False
    error = ""
    try:
        state_root = _resolve_state_root(args.state_root)
        app_root = _resolve_app_root(args.root)
        settlements_path = state_root / _SETTLEMENTS_REL
        receipts_path = state_root / _RECEIPTS_REL
        candidates, skipped, unreadable = read_settlements(
            settlements_path, since_hours=args.since_hours, now=now
        )
        missing_settlements = not settlements_path.is_file()
        db_path = state_root / _SLOTS_DB_REL
        missing_db = not db_path.is_file()
        if missing_settlements and missing_db:
            # 装机首次：既无结清台账也无槽库，没有任何可补的证据面。
            payload = _post_payload(
                state_root,
                app_root,
                settlements_path,
                receipts_path,
                mode,
                args,
                now,
                [],
                [],
                [],
                unreadable,
            )
            payload["note"] = "既无结清台账也无调度槽库，无事可做"
            _emit(args, "[安装后补跑] 既无结清台账也无调度槽库，无事可做。", payload)
            return _EXIT_OK
        entries = load_batch_entries(app_root)
        if not missing_db:
            conn = connect_readonly(db_path)
    except GuardError as exc:
        error = str(exc)
    if (
        error
        or state_root is None
        or app_root is None
        or settlements_path is None
        or receipts_path is None
    ):
        return _post_env_error(args, mode, error or "补跑前置不可核")
    if conn is None:
        return _post_env_error(args, mode, f"调度槽库不可读: {state_root / _SLOTS_DB_REL}")
    plans: list[CatchupPlan] = []
    plan_skipped: list[dict[str, str]] = []
    slot_skipped: list[dict[str, str]] = []
    try:
        today = today_cn()
        slot_candidates, slot_skipped = read_slot_evidence(
            conn,
            entries,
            since_hours=args.since_hours,
            now=now,
            today=today,
            liveness_fn=pid_liveness,
        )
        with closing(conn):
            plans, plan_skipped = plan_catchups(
                [*candidates, *slot_candidates],
                entries=entries,
                receipts=read_receipts(receipts_path),
                conn=conn,
                state_root=state_root,
                now=now,
                today=today,
                timeout_fallback=args.timeout_s,
                liveness_fn=pid_liveness,
            )
    except (GuardError, sqlite3.Error) as exc:
        error = str(exc)
    if error:
        return _post_env_error(args, mode, error)
    all_skipped = [*skipped, *slot_skipped, *plan_skipped]
    runs: list[dict[str, Any]] = []
    if args.apply and plans:
        python = _resolve_python(args.python)
        log_path = state_root / "logs" / f"install_catchup_{now:%Y%m%d}.log"
        lock_path = state_root / "data" / "install_catchup.lock"
        with _read_lock(lock_path) as acquired:
            if not acquired:
                payload = _post_payload(
                    state_root,
                    app_root,
                    settlements_path,
                    receipts_path,
                    mode,
                    args,
                    now,
                    plans,
                    all_skipped,
                    runs,
                    unreadable,
                )
                payload["note"] = "另一补跑进程持锁，本次跳过"
                _emit(args, "[安装后补跑] 另一补跑进程持锁，本次跳过（不重复执行）。", payload)
                return _EXIT_OK
            for plan in plans:
                runs.append(
                    _run_one(
                        plan,
                        python=python,
                        app_root=app_root,
                        state_root=state_root,
                        log_path=log_path,
                        receipts_path=receipts_path,
                        now=now_cn(),
                    )
                )
    payload = _post_payload(
        state_root,
        app_root,
        settlements_path,
        receipts_path,
        mode,
        args,
        now,
        plans,
        all_skipped,
        runs,
        unreadable,
    )
    failed = [run for run in runs if run["status"] in {"failed", "timeout"}]
    payload["ok"] = not failed
    payload["exit_code"] = _EXIT_FAILED if failed else _EXIT_OK
    _emit(args, _render_post_install(payload, plans, all_skipped, mode), payload)
    return _EXIT_FAILED if failed else _EXIT_OK


def _post_payload(
    state_root: Path,
    app_root: Path,
    settlements_path: Path,
    receipts_path: Path,
    mode: str,
    args: argparse.Namespace,
    now: datetime,
    plans: Sequence[CatchupPlan],
    skipped: Sequence[Mapping[str, str]],
    runs: Sequence[Mapping[str, Any]],
    unreadable: int,
) -> dict[str, Any]:
    return {
        "schema": "install_batch_guard.post_install.v1",
        "ok": True,
        "mode": mode,
        "exit_code": _EXIT_OK,
        "state_root": str(state_root),
        "app_root": str(app_root),
        "settlements": str(settlements_path),
        "receipts": str(receipts_path),
        "since_hours": args.since_hours,
        "now": now.isoformat(),
        "unreadable_lines": unreadable,
        "planned_count": len(plans),
        "planned": [plan.as_json() for plan in plans],
        "skipped": list(skipped),
        "runs": list(runs),
        "note": "",
    }


def _render_post_install(
    payload: Mapping[str, Any],
    plans: Sequence[CatchupPlan],
    skipped: Sequence[Mapping[str, str]],
    mode: str,
) -> str:
    lines = [
        f"[安装后补跑] 模式={mode} 状态根={payload['state_root']}",
        f"[安装后补跑] 结清台账={payload['settlements']}；最近 {payload['since_hours']:g} 小时",
    ]
    if not plans:
        lines.append("[安装后补跑] 无待补跑的安装打断批。")
    else:
        lines.append(f"[安装后补跑] 待补跑 {len(plans)} 批：")
        for plan in plans:
            lines.append(
                f"  - {plan.batch} | 任务={plan.task} | 槽位={plan.slot} | "
                f"业务日={plan.business_day.isoformat()} | 超时={plan.timeout_s}s"
            )
            if plan.window_note:
                lines.append(f"    {plan.window_note}")
    if mode == "dry-run":
        lines.append("[安装后补跑] dry-run：未执行任何子进程；加 --apply 才会真跑。")
    if skipped:
        lines.append(f"[安装后补跑] 跳过 {len(skipped)} 条：")
        for item in skipped:
            lines.append(
                f"  - {item.get('task', '?')} {item.get('slot', '?')}：{item.get('reason', '')}"
            )
    runs = payload.get("runs") or []
    if runs:
        lines.append("[安装后补跑] 执行结果：")
        for run in runs:
            lines.append(
                f"  - {run['batch']} rc={run['returncode']} status={run['status']} "
                f"耗时={run['elapsed_s']}s"
            )
    if payload.get("note"):
        lines.append(f"[安装后补跑] {payload['note']}")
    return "\n".join(lines)


def _ensure_utf8_console() -> None:
    """Windows 控制台/重定向按 ACP（本机 1252）编码，中文摘要会直接崩。

    只在入口改一次；流已被测试/管道接管而无法改写时留 debug 痕迹并继续。
    """
    if sys.platform != "win32":
        return
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if not callable(reconfigure):
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (OSError, ValueError) as exc:
            _LOG.debug("控制台编码改写失败（沿用原编码输出）: %s", exc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="覆盖安装前活跃批槽检查 + 安装后补跑被安装打断的 intel 批"
    )
    parser.add_argument("--pre-install", action="store_true", help="只读检查是否有活跃批槽")
    parser.add_argument(
        "--post-install", action="store_true", help="补跑被安装打断的批（默认 dry-run）"
    )
    parser.add_argument("--apply", action="store_true", help="--post-install 时真正执行补跑")
    parser.add_argument(
        "--dry-run", action="store_true", help="--post-install 显式 dry-run（默认行为）"
    )
    parser.add_argument(
        "--allow-active", action="store_true", help="存在活跃批时降级为告警并返回 0"
    )
    parser.add_argument(
        "--since-hours", type=float, default=24.0, help="结清记录回看小时数（默认 24）"
    )
    parser.add_argument("--timeout-s", type=int, default=5400, help="无登记预算时的单批超时秒数")
    parser.add_argument("--state-root", default="", help="状态根（缺省走 terminal_state_root()）")
    parser.add_argument("--root", default="", help="代码根（缺省为本脚本上一级）")
    parser.add_argument("--python", default="", help="安装后 python（缺省 sys.executable）")
    parser.add_argument("--json", action="store_true", help="结构化 JSON 输出（人读摘要转 stderr）")
    return parser


def main(argv: list[str] | None = None) -> int:
    _ensure_utf8_console()
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.pre_install == args.post_install:
        parser.error("必须且只能指定 --pre-install 或 --post-install")
    if args.pre_install and (args.apply or args.dry_run):
        parser.error("--apply/--dry-run 仅用于 --post-install")
    if args.apply and args.dry_run:
        parser.error("--apply 与 --dry-run 互斥")
    if args.since_hours <= 0:
        parser.error("--since-hours 必须为正数")
    if args.timeout_s <= 0:
        parser.error("--timeout-s 必须为正整数")
    if args.pre_install:
        return run_pre_install(args)
    return run_post_install(args)


if __name__ == "__main__":
    sys.exit(main())
