"""运维手动：按 Windows 事实结清派发账本里永远等不到终态的旧请求（默认只读演练）。

背景（2026-11-25 生产）：1.0.58 带入新任务清单，派发器须重注册才能启动；注册事务要求
账本无未终态请求（``旧包装调用或 Windows 请求尚未终态``），而能自动结清它们的派发器
又因未重注册起不来——本脚本打破这一循环。不注册计划任务，不派发、不复跑任何业务槽。

- 包装/原生请求：与派发器 ``OrphanRequestReaper`` 同一裁定（``settlement_decision``）。
  任务处于可判空闲态（已禁用，或已核 Ready 且可核旧 ``LastRun``）时，认领后超过 15 分钟
  仍无启动事实才按「``/run`` 未被消费」结清；``Unknown``/空态只说明读回不可判，保持挂起
  （2026-11-26 温度计 unknown 请求让同任务名后续槽位静默不派发的现场）。
- ``--close-unknown-execution TASK@SLOT``：执行已结束但整树排空证据不足的 unknown 槽。
  须同时满足：槽为 unknown 且有带时区的 started_at/finished_at；finished_at 至少早于
  现在 6 小时；原调用根进程（记录的根 PID 加创建时刻）已不存在，且当前没有命令行含该任务名
  词的存活进程；身份不可证实即拒绝；并给出 ≥20 字 ``--reason``。收口为
  rejected，保留原 detail 并追加 ``operator_closure`` 证据（与 2026-11-20 温度计崩溃期
  遗留槽人工收口同口径）。
- ``--apply`` 在提交锁内执行，并向 ``data/project_schedule_settlements.jsonl`` 追加留痕。
  人工收口与原始收据同事务提交。若投影中断，以同一目标重试即可补记原收据。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

_SCRIPTS = Path(__file__).resolve().parent
for _path in (_SCRIPTS.parent, _SCRIPTS):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from my_trader_pkg.common.atomic_io import atomic_write_file  # noqa: E402
from my_trader_pkg.common.project_schedule import (  # noqa: E402
    SlotLedger,
    SubmissionUnavailable,
    submission_guard,
)
from my_trader_pkg.common.project_schedule_orphans import (  # noqa: E402
    orphaned_wrapper_requests,
    stale_native_requests,
)
from my_trader_pkg.common.project_schedule_rpc import _identity  # noqa: E402
from my_trader_pkg.common.tz_utils import now_cn  # noqa: E402
from my_trader_pkg.common.unknown import is_unknown  # noqa: E402
from project_scheduler import (  # noqa: E402
    RECEIPT_NAME,
    OrphanRequestReaper,
    WindowsRunFact,
    registered_windows_names,
    settlement_decision,
    windows_task_run_facts,
)

SETTLEMENT_LOG = "data/project_schedule_settlements.jsonl"
CLOSE_MIN_AGE = timedelta(hours=6)
CLOSE_MIN_REASON = 20
LEDGER_BUSY_TIMEOUT_S = 60.0
ExecutionClosure = tuple[str, str, str, dict[str, Any]]


class _SettlementReader(Protocol):
    def read(self, task: str, slot: str) -> tuple[str, str] | None: ...
    def orphaned_wrapper_requests(self) -> list[dict[str, Any]]: ...
    def stale_native_requests(self) -> list[dict[str, Any]]: ...


class _ReadOnlySettlementLedger:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def read(self, task: str, slot: str) -> tuple[str, str] | None:
        return self._conn.execute(
            "SELECT status, detail FROM schedule_slots WHERE task=? AND slot=?", (task, slot)
        ).fetchone()

    def orphaned_wrapper_requests(self) -> list[dict[str, Any]]:
        return orphaned_wrapper_requests(self._conn)

    def stale_native_requests(self) -> list[dict[str, Any]]:
        return stale_native_requests(self._conn)


_SNAPSHOT_SCRIPT = (
    "@(Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -ne $null } | "
    "ForEach-Object { [ordered]@{ ProcessId = [int]$_.ProcessId; Name = $_.Name; "
    "CommandLine = $_.CommandLine; "
    "Created = $_.CreationDate.ToUniversalTime().ToString('o') } }) | ConvertTo-Json -Compress"
)
_SNAPSHOT_MARK = "Win32_Process"
# 开工前允许原根进程创建时刻早于记录的 started_at 的时钟/记录误差。
ROOT_START_SLACK = timedelta(seconds=60)
ProcessSnapshot = Callable[[], list[dict[str, Any]] | None]
#: 快照有限重试次数与间隔（只对偶发失败重试，不改变「必须查到事实才收口」的口径）。
_SNAPSHOT_ATTEMPTS = 3
_SNAPSHOT_RETRY_DELAY_SEC = 0.5
#: 最近一次快照失败原因（成功即清空），供「存活进程不可查」的报错带出可定位信息。
_SNAPSHOT_LAST_ERROR: str | None = None
_sleep = time.sleep


def process_snapshot() -> list[dict[str, Any]] | None:
    """全部带命令行的进程快照（含 UTC 创建时刻）；查询失败返回 None。

    不把任务名拼进脚本：判定在 Python 侧按词边界和原调用身份做，避免短子串误判。
    """
    # 2026-12-02 现场：CIM 查询在机器负载高/杀软扫描时会偶发超时或非零退出，旧实现一次失败就
    # 判「存活进程不可查」⇒ 运维结清路径被永久挡住（连续两次都是这个症状，重跑仍失败）。
    # 这里对**同一判定**做有限重试（不降低口径：仍然只有查到事实才允许收口），并在全部失败时
    # 留下最后一次失败原因，便于现场定位而不是只看到「不可查」。
    global _SNAPSHOT_LAST_ERROR
    last_error = "未知"
    for attempt in range(_SNAPSHOT_ATTEMPTS):
        try:
            result = subprocess.run(  # nosec B603 B607 —— powershell 固定系统命令，脚本无外部输入
                ["powershell", "-NoProfile", "-NonInteractive", "-Command", _SNAPSHOT_SCRIPT],
                capture_output=True,
                timeout=60,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            _sleep(_SNAPSHOT_RETRY_DELAY_SEC)
            continue
        if result.returncode:
            detail = (result.stderr or b"").decode("utf-8", errors="replace").strip()
            last_error = f"exit={result.returncode} stderr={detail[:200]}"
            _sleep(_SNAPSHOT_RETRY_DELAY_SEC)
            continue
        raw = result.stdout.decode("utf-8", errors="replace").strip()
        if not raw:
            _SNAPSHOT_LAST_ERROR = None
            return []
        try:
            # 2026-12-07 现场：Windows PowerShell 5.1 的 ConvertTo-Json 不转义字符串内的
            # 控制字符（命令行里含 \t/\r 时原样输出）⇒ 严格 JSON 解析报
            # "Invalid control character"，本工具连续三次快照全部失败，结清路径被永久
            # 挡住（与 2026-12-02 的「不可查」同症）。Control characters 只在 Python
            # 侧放宽解析，不改快照内容与收口判据（仍要 root 死证 + 无存活进程）。
            parsed = json.loads(raw, strict=False)
        except ValueError as exc:
            last_error = f"JSONDecodeError: {exc}"
            _sleep(_SNAPSHOT_RETRY_DELAY_SEC)
            continue
        rows = [parsed] if isinstance(parsed, dict) else parsed
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            last_error = "快照结构不是对象列表"
            _sleep(_SNAPSHOT_RETRY_DELAY_SEC)
            continue
        _SNAPSHOT_LAST_ERROR = None
        return rows
    _SNAPSHOT_LAST_ERROR = last_error
    return None
    if result.returncode:
        return None
    raw = result.stdout.decode("utf-8", errors="replace").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    rows = [parsed] if isinstance(parsed, dict) else parsed
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        return None
    return rows


def _brief(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {"ProcessId": entry.get("ProcessId"), "Name": entry.get("Name")}


def live_processes_mentioning(
    task: str, *, snapshot: ProcessSnapshot = process_snapshot
) -> list[dict[str, Any]] | None:
    """命令行含任务名词的存活进程（排除本脚本与本次查询）；查询失败返回 None。

    任务名须作为完整词出现（两侧不得紧邻字母数字），``ping`` 不再命中 ``shipping_report``。
    """
    if not task.replace("_", "").isalnum():
        return None
    rows = snapshot()
    if rows is None:
        return None
    token = re.compile(rf"(?<![A-Za-z0-9]){re.escape(task)}(?![A-Za-z0-9])", re.IGNORECASE)
    alive = []
    for row in rows:
        command = row.get("CommandLine")
        if (
            not isinstance(command, str)
            or row.get("ProcessId") == os.getpid()
            or "settle_stale_schedule_requests" in command
            or _SNAPSHOT_MARK in command
            or token.search(command) is None
        ):
            continue
        alive.append(_brief(row))
    return alive


def _utc_instant(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return None if parsed.tzinfo is None else parsed


def live_original_root(
    record: Mapping[str, Any], *, snapshot: ProcessSnapshot = process_snapshot
) -> list[dict[str, Any]] | None:
    """原调用根进程（根 PID + 创建时刻）是否仍存活；身份不可证实返回 None（失败闭合）。

    根 PID 来自原执行记录的 ``tree_evidence.root_pid``；记录无此字段则无从核验，返回空，
    由任务名词边界扫描兜底。创建时刻晚于 finished_at 的同号进程是 PID 复用的新进程。
    """
    tree = record.get("tree_evidence")
    if not isinstance(tree, Mapping) or "root_pid" not in tree:
        return []
    root_pid = tree["root_pid"]
    if type(root_pid) is not int or root_pid <= 0:
        return None
    started = _utc_instant(record.get("started_at"))
    finished = _utc_instant(record.get("finished_at"))
    rows = snapshot()
    if started is None or finished is None or rows is None:
        return None
    matches = [row for row in rows if row.get("ProcessId") == root_pid]
    if not matches:
        return []
    created = _utc_instant(matches[0].get("Created"))
    if created is None or created < started - ROOT_START_SLACK:
        return None
    if created > finished:
        return []
    return [_brief(matches[0])]


def _split_target(target: str) -> tuple[str, str]:
    task, sep, slot = target.partition("@")
    if not sep or not task or not slot:
        raise ValueError(f"目标须为 TASK@SLOT: {target}")
    return task, slot


def _settlement_id(task: str, slot: str, record: Mapping[str, Any]) -> str:
    identity = _identity(record)
    if record.get("task_id") not in (None, "", task) or record.get("slot") not in (None, "", slot):
        raise ValueError(f"{task}@{slot} 明细执行身份与账本槽不匹配")
    if is_unknown(identity):
        for field in ("registration_id", "invocation_id"):
            if record.get(field) is not None and not isinstance(record[field], str):
                raise ValueError(f"{task}@{slot} 明细执行身份不可核: {field}")
        # 兼容旧入口已能收口的无调用身份执行，以 SQLite 槽主键和原始明细绑定。
        original = {key: value for key, value in record.items() if key != "operator_closure"}
        payload = json.dumps(("legacy", task, slot, original), ensure_ascii=False, sort_keys=True)
    else:
        # 起始时刻区分保留调用身份时的新一次执行。
        payload = json.dumps((*identity, record["started_at"]), ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _execution_evidence(
    target: str, record: Mapping[str, Any], checked: datetime
) -> dict[str, Any]:
    started = datetime.fromisoformat(record["started_at"])
    finished = datetime.fromisoformat(record["finished_at"])
    if (
        started.tzinfo is None
        or finished.tzinfo is None
        or checked.tzinfo is None
        or started > finished
    ):
        raise ValueError(f"{target} 起止时刻不可核")
    if checked - finished < CLOSE_MIN_AGE:
        raise ValueError(f"{target} 结束不足 {CLOSE_MIN_AGE}，不得收口")
    return {
        "finished_at": record["finished_at"],
        "returncode": record.get("returncode"),
        "tree_evidence": record.get("tree_evidence"),
        "live_processes": 0,
        "checked_at": checked.isoformat(),
    }


def check_unknown_execution(
    ledger: _SettlementReader,
    target: str,
    now: datetime,
    processes: Callable[[str], list[dict[str, Any]] | None],
    original_root: Callable[[Mapping[str, Any]], list[dict[str, Any]] | None] = live_original_root,
) -> ExecutionClosure:
    """核验收口条件；返回 (task, slot, 原 detail, 证据)，不满足即抛 ValueError。"""
    task, slot = _split_target(target)
    row = ledger.read(task, slot)
    if row is None or row[0] != "unknown":
        raise ValueError(f"{target} 不是 unknown 槽: {row and row[0]}")
    raw = row[1]
    record = json.loads(raw)
    if not isinstance(record, dict):
        raise ValueError(f"{target} 执行记录不可核")
    _settlement_id(task, slot, record)
    evidence = _execution_evidence(target, record, now)
    root = original_root(record)
    if root is None:
        raise ValueError(f"{target} 原调用身份不可证实，不得收口")
    if root:
        raise ValueError(f"{target} 原调用根进程仍存活: {root}")
    alive = processes(task)
    if alive is None:
        raise ValueError(f"{target} 存活进程不可查，不得收口（快照失败：{_SNAPSHOT_LAST_ERROR}）")
    if alive:
        raise ValueError(f"{target} 仍有命令行含任务名词的存活进程: {alive}")
    return task, slot, raw, evidence


def _operator_entry(
    task: str, slot: str, record: Mapping[str, Any], closure: Mapping[str, Any]
) -> dict[str, Any]:
    return {
        "kind": "unknown_execution",
        "task": task,
        "slot": slot,
        "decision": "rejected",
        "reason": closure["reason"],
        "evidence": closure["evidence"],
        "at": closure["at"],
        "settlement_id": _settlement_id(task, slot, record),
        "registration_id": record.get("registration_id") or None,
        "invocation_id": record.get("invocation_id") or None,
    }


def _committed_entry(task: str, slot: str, raw: str) -> tuple[dict[str, Any], bool]:
    """验证已提交的人工收口，返回原收据的投影和是否为旧格式。"""
    target = f"{task}@{slot}"
    try:
        record = json.loads(raw)
        closure = record["operator_closure"]
        reason = closure["reason"]
        checked = datetime.fromisoformat(closure["at"])
        evidence = closure["evidence"]
        entry = _operator_entry(task, slot, record, closure)
        legacy = "settlement_id" not in closure
        if (
            not isinstance(reason, str)
            or len(reason.strip()) < CLOSE_MIN_REASON
            or type(evidence["live_processes"]) is not int
            or evidence != _execution_evidence(target, record, checked)
            or (not legacy and closure["settlement_id"] != entry["settlement_id"])
        ):
            raise ValueError("收据与原执行记录不符")
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"{target} 无可信的已提交人工收口收据: {exc}") from exc
    return entry, legacy


class _OperatorProjectionConflict(ValueError):
    """JSONL 可读，但指定执行的收据重复或与账本不一致。"""


class _SettlementLog:
    """在提交锁内追加完整投影，保留既有 JSONL 字节。"""

    def __init__(self, state: Path) -> None:
        self.path = state / SETTLEMENT_LOG
        try:
            self._contents = self.path.read_bytes()
        except FileNotFoundError:
            self._contents = b""
        self._entries: list[Mapping[str, Any]] = []
        for number, line in enumerate(self._contents.split(b"\n"), start=1):
            if line.strip():
                try:
                    entry = json.loads(line)
                except ValueError as exc:
                    raise ValueError(f"结清 JSONL 第 {number} 行不可读: {self.path}") from exc
                if not isinstance(entry, dict):
                    raise ValueError(f"结清 JSONL 第 {number} 行不是对象: {self.path}")
                self._entries.append(entry)

    def append(self, entries: Sequence[Mapping[str, Any]]) -> int:
        if not entries:
            return 0
        separator = b"\n" if self._contents and not self._contents.endswith(b"\n") else b""
        lines = "".join(json.dumps(entry, ensure_ascii=False) + "\n" for entry in entries)
        contents = self._contents + separator + lines.encode("utf-8")
        atomic_write_file(self.path, lambda tmp: tmp.write_bytes(contents), durable=True)
        self._contents = contents
        self._entries.extend(entries)
        for entry in entries:
            print("[结清] 已写入", json.dumps(entry, ensure_ascii=False))
        return len(entries)

    def _existing_operator(
        self, entry: Mapping[str, Any], *, legacy: bool = False
    ) -> Mapping[str, Any] | None:
        settlement_id = entry["settlement_id"]
        matches = [row for row in self._entries if row.get("settlement_id") == settlement_id]
        if legacy:
            old_fields = ("kind", "task", "slot", "decision", "reason", "evidence", "at")
            old_entry = {key: entry[key] for key in old_fields}
            matches.extend(row for row in self._entries if row == old_entry)
        if len(matches) > 1:
            raise _OperatorProjectionConflict(f"结清 JSONL 收据重复: {settlement_id}")
        return matches[0] if matches else None

    def require_unprojected(self, entry: Mapping[str, Any]) -> None:
        if self._existing_operator(entry) is not None:
            raise _OperatorProjectionConflict(
                f"待收口槽已有同一执行的 JSONL 收据: {entry['settlement_id']}"
            )

    def project_operator(self, entry: Mapping[str, Any], *, legacy: bool = False) -> int:
        existing = self._existing_operator(entry, legacy=legacy)
        if existing is None:
            return self.append([entry])
        if existing.get("settlement_id") == entry["settlement_id"] and existing != entry:
            raise _OperatorProjectionConflict(f"结清 JSONL 收据冲突: {entry['settlement_id']}")
        return 0


def plan_requests(
    ledger: _SettlementReader,
    windows_names: Mapping[str, str],
    run_facts: Callable[[Sequence[str]], Mapping[str, WindowsRunFact]],
    *,
    now: datetime | None = None,
) -> list[dict[str, str]]:
    """只读：列出每条未结清请求及其裁定（不写账本）。"""
    rows = [
        ("wrapped", record, windows_names.get(record["task_id"], record["task_id"]))
        for record in ledger.orphaned_wrapper_requests()
    ] + [("native", item, item["physical_task_name"]) for item in ledger.stale_native_requests()]
    facts = run_facts(list(dict.fromkeys(name for _, _, name in rows)))
    plan = []
    for kind, record, name in rows:
        fact = facts.get(name)
        plan.append(
            {
                "kind": kind,
                "task": record["task_id"],
                "slot": record["slot"],
                "decision": settlement_decision(record["claimed_at"], fact, now=now) or "keep",
                "windows_state": "" if fact is None else fact.state,
                "windows_last_run": ""
                if fact is None or fact.last_run is None
                else fact.last_run.isoformat(),
            }
        )
    return plan


def _print_plan(
    ledger: _SettlementReader,
    targets: Sequence[str],
    now: datetime,
    processes: Callable[[str], list[dict[str, Any]] | None],
    windows_names: Mapping[str, str],
    run_facts: Callable[[Sequence[str]], Mapping[str, WindowsRunFact]],
    original_root: Callable[[Mapping[str, Any]], list[dict[str, Any]] | None] = live_original_root,
) -> list[ExecutionClosure] | None:
    try:
        closures = [
            check_unknown_execution(ledger, target, now, processes, original_root)
            for target in targets
        ]
    except (KeyError, TypeError, ValueError) as exc:
        print(f"[结清] 阻断: {exc}", file=sys.stderr)
        return None
    for entry in plan_requests(ledger, windows_names, run_facts, now=now):
        print("[结清] 请求", json.dumps(entry, ensure_ascii=False))
    for task, slot, _, evidence in closures:
        print(
            "[结清] 收口", json.dumps({"task": task, "slot": slot, **evidence}, ensure_ascii=False)
        )
    return closures


def _open_simulation_ledger(path: Path) -> sqlite3.Connection:
    with path.open("rb") as header:
        # SQLite 文件头第 18、19 字节是写、读格式版本。原生账本使用回滚日志。
        # mode=ro 读取 WAL 库仍可能创建 WAL/SHM 辅助文件，须在连接前挡住。
        if header.read(20)[18:20] != b"\x01\x01":
            raise sqlite3.DatabaseError("账本未使用可只读演练的回滚日志格式")
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=LEDGER_BUSY_TIMEOUT_S)


def _find_operator_projection(
    ledger: SlotLedger, target: str
) -> tuple[dict[str, Any], bool] | None:
    task, slot = _split_target(target)
    row = ledger.read(task, slot)
    if row is None or row[0] != "rejected":
        return None
    return _committed_entry(task, slot, row[1])


def _recover_operator_projections(
    ledger: SlotLedger, state: Path, targets: Sequence[str]
) -> tuple[list[str], int, list[str]]:
    """只恢复本次点名的已提交收据，保留其首次理由、事实与时刻。"""
    pending = []
    blocked = []
    written = 0
    with submission_guard(state, wait_s=30):
        log = _SettlementLog(state)
        for target in targets:
            try:
                projection = _find_operator_projection(ledger, target)
            except ValueError as exc:
                blocked.append(str(exc))
                continue
            if projection is None:
                pending.append(target)
                continue
            entry, legacy = projection
            try:
                written += log.project_operator(entry, legacy=legacy)
            except _OperatorProjectionConflict as exc:
                blocked.append(f"{target} {exc}")
    return pending, written, blocked


def _apply_settlements(
    ledger: SlotLedger,
    state: Path,
    targets: Sequence[str],
    reason: str,
    now: datetime,
    processes: Callable[[str], list[dict[str, Any]] | None],
    windows_names: Mapping[str, str],
    run_facts: Callable[[Sequence[str]], Mapping[str, WindowsRunFact]],
    original_root: Callable[[Mapping[str, Any]], list[dict[str, Any]] | None] = live_original_root,
) -> int:
    pending: Sequence[str] = targets
    written = 0
    if targets:
        pending, written, blocked = _recover_operator_projections(ledger, state, targets)
        if blocked:
            for message in blocked:
                print(f"[结清] 阻断: {message}", file=sys.stderr)
            return 1
        if not pending:
            print(f"[结清] 已核全部指定人工收据，补记 {written} 条")
            return 0
    # 实时进程核验在锁外，提交时仍以原 detail 的 CAS 为准。
    closures = _print_plan(ledger, pending, now, processes, windows_names, run_facts, original_root)
    if closures is None:
        return 1
    with submission_guard(state, wait_s=30):
        log = _SettlementLog(state)
        reaper = OrphanRequestReaper(interval_s=0, run_facts=run_facts)
        written += log.append(
            [
                {**entry, "at": now.isoformat()}
                for entry in reaper.reap(ledger, windows_names, nullcontext, now=now)
            ]
        )
        for task, slot, raw, evidence in closures:
            record = json.loads(raw)
            closure = {
                "reason": reason,
                "evidence": evidence,
                "at": now.isoformat(),
            }
            entry = _operator_entry(task, slot, record, closure)
            log.require_unprojected(entry)
            closure["settlement_id"] = entry["settlement_id"]
            detail = json.dumps({**record, "operator_closure": closure}, ensure_ascii=False)
            if not ledger.transition(
                task, slot, ("unknown",), "rejected", detail, expected_detail=raw
            ):
                print(f"[结清] {task}@{slot} 收口 CAS 失败（槽已变化）", file=sys.stderr)
                return 1
            written += log.append([entry])
    remaining = [
        p
        for p in plan_requests(ledger, windows_names, run_facts, now=now)
        if p["decision"] == "keep"
    ]
    print(f"[结清] 完成：写入 {written} 条，仍挂起 {len(remaining)} 条")
    return 0


def main(
    argv: list[str] | None = None,
    *,
    run_facts: Callable[[Sequence[str]], Mapping[str, WindowsRunFact]] = windows_task_run_facts,
    processes: Callable[[str], list[dict[str, Any]] | None] = live_processes_mentioning,
    original_root: Callable[[Mapping[str, Any]], list[dict[str, Any]] | None] = live_original_root,
    clock: Callable[[], datetime] = now_cn,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="真正写账本；缺省只读演练")
    parser.add_argument("--close-unknown-execution", action="append", default=[])
    parser.add_argument("--reason", default="")
    args = parser.parse_args(argv)
    if args.close_unknown_execution and len(args.reason.strip()) < CLOSE_MIN_REASON:
        print(
            f"[结清] --close-unknown-execution 须附 ≥{CLOSE_MIN_REASON} 字 --reason",
            file=sys.stderr,
        )
        return 2
    state = args.state_root.resolve()
    receipt = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
    windows_names = registered_windows_names(receipt)
    ledger_path = state / "data/project_schedule.sqlite"
    if not args.apply:
        try:
            now = clock()
            with closing(_open_simulation_ledger(ledger_path)) as conn:
                closures = _print_plan(
                    _ReadOnlySettlementLedger(conn),
                    args.close_unknown_execution,
                    now,
                    processes,
                    windows_names,
                    run_facts,
                    original_root,
                )
        except FileNotFoundError:
            print(f"[结清] 阻断: 无账本 {ledger_path}", file=sys.stderr)
            return 1
        except (OSError, sqlite3.Error) as exc:
            print(f"[结清] 阻断: 账本结构不可核或不可读: {exc}", file=sys.stderr)
            return 1
        if closures is None:
            return 1
        print("[结清] 只读演练，未写账本（加 --apply 执行）")
        return 0
    try:
        return _apply_settlements(
            SlotLedger(ledger_path, busy_timeout_s=LEDGER_BUSY_TIMEOUT_S),
            state,
            list(dict.fromkeys(args.close_unknown_execution)),
            args.reason.strip(),
            clock(),
            processes,
            windows_names,
            run_facts,
            original_root,
        )
    except (OSError, sqlite3.Error, SubmissionUnavailable, ValueError) as exc:
        print(f"[结清] 阻断: 写账本或投影未完成: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
