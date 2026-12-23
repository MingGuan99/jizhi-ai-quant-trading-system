"""``install_batch_guard`` 的证据面与判定面（只读）：清单映射 / 槽位扫描 / 结清扫描 / 补跑计划。

与 CLI 分离只为满足「单文件 ≤1000 行」棘轮：本模块不解析命令行、不写凭据、不起子进程。
判活函数由调用方注入 ``liveness``（生产传 ``proc_util.pid_liveness``，测试可替换），
避免第二份判活实现。
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import tomllib
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from my_trader_pkg.common.proc_util import ProcessLiveness
from my_trader_pkg.common.project_schedule_ledger import (
    ACTIVE_SLOT_STATUSES,
    prior_day_slot_released,
)
from my_trader_pkg.common.registration_window import ActiveBatchReport
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import is_unknown

#: 判活函数签名：``pid → ProcessLiveness``（跨平台唯一权威是 ``proc_util.pid_liveness``）。
LivenessFn = Callable[[int], ProcessLiveness]

RUN_BATCH_ENTRY = "my_trader_pkg.intel.run_batch"
MANIFEST_REL = Path("configs") / "scheduled_tasks.toml"
#: 结清原因里的「安装打断」措辞（历史现场：「覆盖安装」「安装切换期间」）。
INSTALL_REASON_KEYWORDS = ("安装", "覆盖", "install")
#: 真跑命令的形态闸：自带日期/回补/单源恢复参数的入口不是「整批补跑」。
NON_GENERIC_ARGV_FLAGS = (
    "--date",
    "--backfill",
    "--backfill-source",
    "--backfill-since",
    "--backfill-until",
    "--backfill-day",
    "--reset-source",
    "--maintenance-source",
    "--maintenance-day",
    "--maintenance-origin",
    "--rebuild",
    "--publish-theme-source",
)
ORPHANED_EXECUTION_ERROR = "runner_orphaned_before_terminal_transition"

_LOG = logging.getLogger(__name__)


class GuardError(RuntimeError):
    """检查/补跑的环境前置不可核（缺清单、缺槽库、状态根非法）。"""


@dataclass(frozen=True)
class BatchEntry:
    """``scheduled_tasks.toml`` 里一个 ``run_batch`` 批任务的登记形态。"""

    task: str
    batch: str
    argv: tuple[str, ...]
    business_cutoff: str
    window_end: str
    timeout_s: int | None
    grace_s: int | None

    def cutoff_seconds(self) -> int | None:
        """本任务当日补跑窗口的截止秒数（无登记窗口返回 None）。"""
        for raw in (self.business_cutoff, self.window_end):
            seconds = _hhmmss_seconds(raw)
            if seconds is not None:
                return seconds
        return None

    def run_timeout_s(self, fallback: int) -> int:
        """单批超时：优先登记预算 + 宽限，缺失才用命令行兜底。"""
        if self.timeout_s is None:
            return fallback
        return self.timeout_s + (self.grace_s or 0)


@dataclass(frozen=True)
class ActiveSlot:
    """仍应阻挡安装的批槽（含人读原因与判活三态）。"""

    task: str
    batch: str
    slot: str
    status: str
    claimed_at: str
    pid: int | None
    pid_liveness: str | None
    reason: str

    def as_json(self) -> dict[str, Any]:
        return {
            "task": self.task,
            "batch": self.batch,
            "slot": self.slot,
            "status": self.status,
            "claimed_at": self.claimed_at,
            "pid": self.pid,
            "pid_liveness": self.pid_liveness,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class Settlement:
    """一条 ``unknown_execution`` 结清记录（只保留补跑判据所需的字段）。"""

    receipt_id: str
    task: str
    slot: str
    reason: str
    returncode: int
    tree_status: str
    settled_at: datetime
    #: 是否属「安装/宿主杀进程」修复类：只有这类允许越过常规窗口补到本业务日结束。
    repair_grace: bool = False


@dataclass(frozen=True)
class CatchupPlan:
    """一条待补跑决定。``argv`` 已含登记参数，执行时追加 ``--date``。"""

    receipt_id: str
    task: str
    batch: str
    slot: str
    business_day: date
    argv: tuple[str, ...]
    reason: str
    settled_at: datetime
    timeout_s: int
    window_note: str = ""

    def as_json(self) -> dict[str, Any]:
        return {
            "settlement_id": self.receipt_id,
            "task": self.task,
            "batch": self.batch,
            "slot": self.slot,
            "business_day": self.business_day.isoformat(),
            "argv": list(self.argv),
            "reason": self.reason,
            "settled_at": self.settled_at.isoformat(),
            "timeout_s": self.timeout_s,
            "window_note": self.window_note,
        }


def _hhmmss_seconds(raw: str) -> int | None:
    """``HH:MM`` / ``HH:MM:SS`` → 当日秒数；不可解析返回 None。"""
    text = (raw or "").strip()
    if not text:
        return None
    parts = text.split(":")
    if len(parts) not in (2, 3):
        return None
    numbers: list[int] = []
    valid = True
    try:
        numbers = [int(part) for part in parts]
    except ValueError as exc:
        _LOG.debug("窗口时刻不可解析（按无窗口处理）: %s", exc)
        valid = False
    if not valid:
        return None
    hour, minute, second = (numbers + [0])[:3]
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    return hour * 3600 + minute * 60 + second


def _positive_int(value: Any) -> int | None:
    """严格正 int（拒绝 bool），否则 None。"""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def batch_from_argv(argv: Sequence[str]) -> str:
    """``["--batch", "afterclose", ...]`` → ``afterclose``；形态不符返回空串。

    ``--batch x`` 与 ``--batch=x`` 两种写法的唯一解析（看门狗推导停用批同用本函数）。
    """
    for index, item in enumerate(argv):
        if item == "--batch" and index + 1 < len(argv):
            return argv[index + 1].strip()
        prefix = "--batch="
        if item.startswith(prefix):
            return item[len(prefix) :].strip()
    return ""


def _has_non_generic_argv(argv: Sequence[str]) -> bool:
    return any(item.split("=", 1)[0] in NON_GENERIC_ARGV_FLAGS for item in argv)


def load_batch_entries(root: Path) -> dict[str, BatchEntry]:
    """从调度清单读出「任务 → run_batch 批」映射；读不到即检查失败。"""
    path = root / MANIFEST_REL
    try:
        data = tomllib.loads(path.read_bytes().decode("utf-8-sig"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise GuardError(f"调度清单不可读: {path} ({type(exc).__name__}: {exc})") from exc
    tasks = data.get("tasks")
    if not isinstance(tasks, dict):
        raise GuardError(f"调度清单缺 [tasks] 节: {path}")
    entries: dict[str, BatchEntry] = {}
    for task, spec in tasks.items():
        if not isinstance(task, str) or not isinstance(spec, dict):
            continue
        runtime = spec.get("runtime")
        if not isinstance(runtime, dict) or runtime.get("entry") != RUN_BATCH_ENTRY:
            continue
        raw_argv = runtime.get("argv")
        if not isinstance(raw_argv, list) or not all(isinstance(item, str) for item in raw_argv):
            continue
        batch = batch_from_argv(raw_argv)
        if not batch:
            continue
        # 窗口/预算字段在 [tasks.X.runtime] 表内（TOML 表延续语义）；顶层兼容历史写法。
        entries[task] = BatchEntry(
            task=task,
            batch=batch,
            argv=tuple(raw_argv),
            business_cutoff=str(
                runtime.get("business_cutoff") or spec.get("business_cutoff") or ""
            ),
            window_end=str(runtime.get("window_end") or spec.get("window_end") or ""),
            timeout_s=_positive_int(runtime.get("timeout_s", spec.get("timeout_s"))),
            grace_s=_positive_int(runtime.get("grace_s", spec.get("grace_s"))),
        )
    if not entries:
        raise GuardError(f"调度清单里没有任何 {RUN_BATCH_ENTRY} 整批任务: {path}")
    return entries


def connect_readonly(db_path: Path) -> sqlite3.Connection:
    """只读打开槽库（``PRAGMA query_only=ON``）；缺库/坏库即检查失败。"""
    if not db_path.is_file():
        raise GuardError(f"调度槽库不存在: {db_path}")
    try:
        conn = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
        conn.execute("PRAGMA query_only=ON")
    except sqlite3.Error as exc:
        raise GuardError(f"调度槽库不可读: {db_path} ({exc})") from exc
    return conn


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def _active_rows(conn: sqlite3.Connection, tasks: Sequence[str]) -> list[tuple[str, str, str, str]]:
    """读全部活跃状态槽位（quarantined 槽不算）；只查登记过的批任务。

    参数一律经 ``json_each`` 绑定，不做字符串拼接（避免 SQL 注入面与 B608）。
    """
    if not tasks:
        return []
    sql = (
        "SELECT task,slot,status,detail FROM schedule_slots "
        "WHERE task IN (SELECT value FROM json_each(?)) "
        "AND status IN (SELECT value FROM json_each(?))"
    )
    params: tuple[str, str] = (
        json.dumps(sorted(tasks), ensure_ascii=False),
        json.dumps(list(ACTIVE_SLOT_STATUSES), ensure_ascii=False),
    )
    if _has_table(conn, "schedule_windows_quarantined_slots"):
        sql += (
            " AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
            "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)"
        )
    sql += " ORDER BY task,slot"
    return conn.execute(sql, params).fetchall()


def _detail_record(raw: str) -> dict[str, Any] | None:
    record: Any = None
    try:
        record = json.loads(raw)
    except (TypeError, ValueError) as exc:
        _LOG.debug("槽位明细不可解析（按活跃处理）: %s", exc)
    return record if isinstance(record, dict) else None


def _slot_day(slot: str) -> date | None:
    day: date | None = None
    try:
        day = date.fromisoformat(slot[:10])
    except (TypeError, ValueError) as exc:
        _LOG.debug("槽位业务日不可解析（按活跃处理）: %s", exc)
    return day


def _claimed_at(record: Mapping[str, Any]) -> str:
    value = record.get("claimed_at") or record.get("scheduled_claimed_at") or ""
    return value if isinstance(value, str) else ""


def _runner_pid(record: Mapping[str, Any]) -> int | None:
    return _positive_int(record.get("runner_pid"))


def classify_active_slot(
    task: str,
    batch: str,
    slot: str,
    status: str,
    detail_raw: str,
    today: date,
    liveness_fn: LivenessFn,
) -> ActiveSlot | None:
    """判定一个活跃状态槽位此刻是否仍应阻挡安装；放行理由必须可核。

    口径（与账本既有语义对齐，不新造第二套）：
    - 旧业务日：交给 ``prior_day_slot_released``；放行为 True 才算不在飞，
      证据不可核（``Unknown``）保持阻断；
    - ``running``：``runner_pid`` 判活为 EXITED 才算结束，其余（存活/不可核/缺 pid）
      一律阻断；
    - ``unknown``：有 ``finished_at`` 且（整树 DRAINED 或 runner 已退出）才算结束；
    - ``submitted``：原生派发且无 ``started_at`` 的 ``accepted_unverified`` 永无
      账本终态，不算在飞；其余提交态按在飞处理；
    - ``claimed`` / ``preparing``：尚未取得终态，按在飞处理。
    """
    day = _slot_day(slot)
    if day is None:
        return ActiveSlot(task, batch, slot, status, "", None, None, "槽位日期不可解析，按活跃处理")
    record = _detail_record(detail_raw)
    if record is None:
        return ActiveSlot(task, batch, slot, status, "", None, None, "槽位明细不可解析，按活跃处理")
    claimed_at = _claimed_at(record)
    pid = _runner_pid(record)
    liveness = liveness_fn(pid).value if pid is not None else None
    if day < today:
        released = prior_day_slot_released(slot, status, detail_raw, today, liveness_fn)
        if is_unknown(released):
            return ActiveSlot(
                task,
                batch,
                slot,
                status,
                claimed_at,
                pid,
                liveness,
                "旧业务日槽位证据不可核，按活跃处理",
            )
        if released:
            return None
        return ActiveSlot(
            task, batch, slot, status, claimed_at, pid, liveness, "旧业务日槽位仍无法证明无存活成员"
        )
    if status == "running":
        if liveness == ProcessLiveness.EXITED.value:
            return None
        reason = (
            "runner 进程存活" if liveness == ProcessLiveness.ALIVE.value else "runner 判活不可得"
        )
        if pid is None:
            reason = "running 但无 runner_pid，无法判活"
        return ActiveSlot(task, batch, slot, status, claimed_at, pid, liveness, reason)
    if status == "unknown":
        if not record.get("finished_at"):
            return ActiveSlot(
                task,
                batch,
                slot,
                status,
                claimed_at,
                pid,
                liveness,
                "unknown 缺 finished_at，执行可能仍在飞",
            )
        tree = record.get("tree_evidence")
        tree = tree if isinstance(tree, dict) else {}
        drained = tree.get("status") == "DRAINED" and tree.get("tree_drained") is True
        if drained or liveness == ProcessLiveness.EXITED.value:
            return None
        return ActiveSlot(
            task,
            batch,
            slot,
            status,
            claimed_at,
            pid,
            liveness,
            "unknown 执行终态缺失且整树未证明排空",
        )
    if status == "submitted":
        if record.get("started_at"):
            return ActiveSlot(
                task, batch, slot, status, claimed_at, pid, liveness, "已受理且已开始执行，未见终态"
            )
        if record.get("windows_request_kind") == "native":
            return None
        return ActiveSlot(
            task, batch, slot, status, claimed_at, pid, liveness, "已受理未确认（非原生请求）"
        )
    return ActiveSlot(task, batch, slot, status, claimed_at, pid, liveness, "已认领未取得终态")


def collect_active_slots(
    conn: sqlite3.Connection,
    entries: Mapping[str, BatchEntry],
    today: date,
    liveness_fn: LivenessFn,
) -> list[ActiveSlot]:
    rows = _active_rows(conn, sorted(entries))
    actives: list[ActiveSlot] = []
    for task, slot, status, detail in rows:
        entry = entries.get(task)
        if entry is None:
            continue
        active = classify_active_slot(task, entry.batch, slot, status, detail, today, liveness_fn)
        if active is not None:
            actives.append(active)
    return actives


def install_batch_probe(
    app_root: Path, state_root: Path, liveness_fn: LivenessFn
) -> Callable[[datetime], ActiveBatchReport]:
    """把本守卫的活跃批槽判定交给升级前置（``admit_program_replacement``）作补报。

    前置以注册围栏判据为准（命中 5，任何开关不豁免）；本判据只在围栏与其余各项都未命中时
    补报（7，``-AllowActiveBatch`` 仅在窗口放行未生效时可豁免）。清单/槽库不可核即抛 :class:`GuardError`（前置按 6
    拒绝）；槽库缺失返回无活跃批，「已安装却缺账本」由前置既有的 F3 口径判定，不在此重复。
    """

    def probe(moment: datetime) -> ActiveBatchReport:
        entries = load_batch_entries(app_root)
        db_path = state_root / "data" / "project_schedule.sqlite"
        if not db_path.exists():
            return ActiveBatchReport(())
        with closing(connect_readonly(db_path)) as conn:
            actives = collect_active_slots(
                conn, entries, moment.astimezone(CN_TZ).date(), liveness_fn
            )
        return ActiveBatchReport(
            tuple(
                f"{item.batch}({item.task}@{item.slot}={item.status}：{item.reason})"
                for item in actives
            )
        )

    return probe


def today_cn() -> date:
    """北京业务日唯一生成者 ``source_registry.business_day()``（含测试时钟钩子）。"""
    from my_trader_pkg.intel.source_registry import business_day

    return business_day()


def _receipt_id(record: Mapping[str, Any], task: str, slot: str) -> str:
    settlement_id = record.get("settlement_id")
    if isinstance(settlement_id, str) and settlement_id:
        return settlement_id
    invocation = record.get("invocation_id")
    basis = f"{task}|{slot}|{invocation if isinstance(invocation, str) else ''}"
    return hashlib.sha256(basis.encode()).hexdigest()


def _slot_receipt_id(task: str, slot: str) -> str:
    digest = hashlib.sha256(f"{task}|{slot}".encode()).hexdigest()
    return f"slot:{digest}"


def _parse_dt(raw: Any) -> datetime | None:
    """ISO 时间串 → 带时区 datetime；不可解析返回 None（调用方决定跳过或拒绝）。"""
    if not isinstance(raw, str) or not raw.strip():
        return None
    parsed: datetime | None = None
    try:
        parsed = datetime.fromisoformat(raw.strip())
    except ValueError as exc:
        _LOG.debug("时间串不可解析: %s", exc)
    if parsed is None:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=CN_TZ)


def _settled_at(record: Mapping[str, Any]) -> datetime | None:
    evidence = record.get("evidence")
    evidence = evidence if isinstance(evidence, dict) else {}
    for raw in (record.get("at"), evidence.get("finished_at")):
        parsed = _parse_dt(raw)
        if parsed is not None:
            return parsed
    return None


def _install_reason_matches(reason: str) -> bool:
    lowered = reason.lower()
    return any(keyword in reason or keyword in lowered for keyword in INSTALL_REASON_KEYWORDS)


def _install_interrupted(reason: str, tree_status: str) -> bool:
    return _install_reason_matches(reason) or tree_status == "UNKNOWN"


def read_settlements(
    path: Path, *, since_hours: float, now: datetime
) -> tuple[list[Settlement], list[dict[str, str]], int]:
    """读结清台账并按「安装打断 + rc=124 + 最近 N 小时」筛候选。

    Returns:
        ``(候选, 跳过项, 不可解析行数)``；不可解析行只留痕，不中断扫描。
    """
    if not path.is_file():
        return [], [], 0
    cutoff = now - timedelta(hours=since_hours)
    candidates: list[Settlement] = []
    skipped: list[dict[str, str]] = []
    unreadable = 0
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        raise GuardError(f"结清台账不可读: {path} ({exc})") from exc
    for line_no, line in enumerate(lines, 1):
        text = line.strip()
        if not text:
            continue
        try:
            record = json.loads(text)
        except ValueError:
            unreadable += 1
            continue
        if not isinstance(record, dict):
            unreadable += 1
            continue
        task = record.get("task")
        slot = record.get("slot")
        if not isinstance(task, str) or not isinstance(slot, str):
            unreadable += 1
            continue
        evidence = record.get("evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        returncode = evidence.get("returncode")
        tree = evidence.get("tree_evidence")
        tree_status = str(tree.get("status") or "") if isinstance(tree, dict) else ""
        reason = record.get("reason")
        reason = reason if isinstance(reason, str) else ""
        base = {"task": task, "slot": slot, "line": str(line_no)}
        if record.get("kind") != "unknown_execution":
            skipped.append({**base, "reason": "非 unknown_execution 记录（正常失败/成功批不补跑）"})
            continue
        if returncode != 124:
            skipped.append(
                {**base, "reason": f"returncode={returncode!r} 非 124（非覆盖安装打断形态）"}
            )
            continue
        settled_at = _settled_at(record)
        if settled_at is None:
            skipped.append({**base, "reason": "结清时间不可解析，无法判最近 N 小时"})
            continue
        if settled_at < cutoff:
            skipped.append(
                {
                    **base,
                    "reason": f"结清于 {settled_at.isoformat()}，早于最近 {since_hours:g} 小时",
                }
            )
            continue
        if settled_at > now + timedelta(minutes=5):
            skipped.append({**base, "reason": f"结清时间 {settled_at.isoformat()} 在未来说明之外"})
            continue
        if not _install_interrupted(reason, tree_status):
            skipped.append(
                {**base, "reason": "非安装打断类（原因无安装/覆盖关键词且整树非 UNKNOWN）"}
            )
            continue
        candidates.append(
            Settlement(
                receipt_id=_receipt_id(record, task, slot),
                task=task,
                slot=slot,
                reason=reason,
                returncode=124,
                tree_status=tree_status,
                settled_at=settled_at,
                repair_grace=_install_reason_matches(reason),
            )
        )
    return candidates, skipped, unreadable


def read_slot_evidence(
    conn: sqlite3.Connection,
    entries: Mapping[str, BatchEntry],
    *,
    since_hours: float,
    now: datetime,
    today: date,
    liveness_fn: LivenessFn,
) -> tuple[list[Settlement], list[dict[str, str]]]:
    """扫描槽库：执行已结束、rc=124、整树 UNKNOWN 的未终态批槽（安装打断现场证据）。

    结清台账是人工收口产物（``settle_stale_schedule_requests`` 要求 finished_at 至少
    早于现在 6 小时），等它出现时当日窗口通常已过；而槽位 detail 在 runner 被宿主
    杀掉时已带 ``finished_at + returncode=124 + tree_evidence.status=UNKNOWN +
    orphaned_runner=true``。本函数只认这条「宿主杀进程」签名，正常失败/超时批不在此列；
    且必须 runner_pid 判活为 EXITED，存活或不可核一律不补（fail-closed）。
    """
    rows = _active_rows(conn, sorted(entries))
    cutoff = now - timedelta(hours=since_hours)
    found: list[Settlement] = []
    skipped: list[dict[str, str]] = []
    for task, slot, _status, detail in rows:
        entry = entries.get(task)
        if entry is None:
            continue
        record = _detail_record(detail)
        if record is None:
            continue
        if record.get("returncode") != 124 or record.get("orphaned_runner") is not True:
            continue
        tree = record.get("tree_evidence")
        tree = tree if isinstance(tree, dict) else {}
        if tree.get("status") != "UNKNOWN":
            continue
        day = _slot_day(slot)
        if day is None or day != today:
            continue
        finished = _parse_dt(record.get("finished_at"))
        base = {"task": task, "slot": slot, "source": "slots"}
        if finished is None:
            skipped.append({**base, "reason": "槽位证据缺可解析的 finished_at，不补跑"})
            continue
        if finished < cutoff:
            skipped.append(
                {
                    **base,
                    "reason": f"槽位执行结束于 {finished.isoformat()}，早于最近 {since_hours:g} 小时",
                }
            )
            continue
        pid = _runner_pid(record)
        if pid is None or liveness_fn(pid) is not ProcessLiveness.EXITED:
            skipped.append({**base, "reason": "runner 仍存活或判活不可核，不补跑"})
            continue
        error = record.get("execution_error")
        detail_text = error if isinstance(error, str) and error else ORPHANED_EXECUTION_ERROR
        found.append(
            Settlement(
                receipt_id=_slot_receipt_id(task, slot),
                task=task,
                slot=slot,
                reason=f"槽位证据：{detail_text}",
                returncode=124,
                tree_status="UNKNOWN",
                settled_at=finished,
                repair_grace=True,
            )
        )
    return found, skipped


def read_receipts(path: Path) -> dict[str, str]:
    """读补跑凭据 jsonl：``settlement_id → 最后状态``（坏行忽略但保留）。"""
    statuses: dict[str, str] = {}
    if not path.is_file():
        return statuses
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        raise GuardError(f"补跑凭据不可读: {path} ({exc})") from exc
    for line in lines:
        text = line.strip()
        if not text:
            continue
        record: Any = None
        try:
            record = json.loads(text)
        except ValueError as exc:
            _LOG.debug("补跑凭据坏行已跳过: %s", exc)
        if not isinstance(record, dict):
            continue
        settlement_id = record.get("settlement_id")
        status = record.get("status")
        if isinstance(settlement_id, str) and isinstance(status, str):
            statuses[settlement_id] = status
    return statuses


def _heartbeat_ok(state_root: Path, batch: str, day: date) -> bool:
    path = state_root / "data" / "intel" / "heartbeat" / f"{batch}.json"
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8", errors="replace"))
    except (OSError, ValueError) as exc:
        _LOG.debug("心跳不可读（按未成功处理）: %s", exc)
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return False
    batch_key = payload.get("batch_key")
    if isinstance(batch_key, str) and batch_key:
        return batch_key.split(":", 1)[0] == f"{day:%Y%m%d}"
    return str(payload.get("date") or "") == day.isoformat()


def _completed_slot_exists(conn: sqlite3.Connection, task: str, day: date) -> bool:
    row = conn.execute(
        "SELECT 1 FROM schedule_slots WHERE task=? AND slot LIKE ? AND status='completed' LIMIT 1",
        (task, f"{day.isoformat()}T%"),
    ).fetchone()
    return row is not None


def _within_window(entry: BatchEntry, now: datetime, *, repair_grace: bool) -> tuple[bool, str]:
    """当日窗口判定；安装/宿主杀进程修复类允许越过常规截止到本业务日结束。"""
    cutoff = entry.cutoff_seconds()
    if cutoff is None:
        return True, ""
    seconds_now = now.hour * 3600 + now.minute * 60 + now.second
    if seconds_now <= cutoff:
        return True, ""
    text = entry.business_cutoff or entry.window_end
    if repair_grace:
        return True, (
            f"已过常规窗口 {text}（当前 {now:%H:%M:%S}），按安装打断修复口径放行到本业务日结束"
        )
    return False, f"已过本批当日窗口截止 {text}（当前 {now:%H:%M:%S}），不硬跑"


def plan_catchups(
    candidates: Sequence[Settlement],
    *,
    entries: Mapping[str, BatchEntry],
    receipts: Mapping[str, str],
    conn: sqlite3.Connection,
    state_root: Path,
    now: datetime,
    today: date,
    timeout_fallback: int,
    liveness_fn: LivenessFn,
) -> tuple[list[CatchupPlan], list[dict[str, str]]]:
    """把结清候选收敛成「可补跑计划」与「跳过原因」；判定顺序即审计顺序。"""
    plans: list[CatchupPlan] = []
    skipped: list[dict[str, str]] = []
    newest_by_slot: dict[tuple[str, str], Settlement] = {}
    for item in candidates:
        key = (item.task, item.slot)
        previous = newest_by_slot.get(key)
        if previous is None:
            newest_by_slot[key] = item
            continue
        if previous.settled_at <= item.settled_at:
            older, newer = previous, item
        else:
            older, newer = item, previous
        newest_by_slot[key] = newer
        skipped.append(
            {
                "task": older.task,
                "slot": older.slot,
                "settlement_id": older.receipt_id,
                "reason": "同任务同槽位存在更新的结清记录，本条不再补跑",
            }
        )
    actives = collect_active_slots(conn, entries, today, liveness_fn)
    seen_receipts: set[str] = set()
    for item in sorted(newest_by_slot.values(), key=lambda row: row.settled_at):
        base = {
            "task": item.task,
            "slot": item.slot,
            "settlement_id": item.receipt_id,
            "business_day": item.slot[:10],
        }
        if item.receipt_id in seen_receipts:
            skipped.append({**base, "reason": "同一结清凭据 id 重复出现，只补一次"})
            continue
        seen_receipts.add(item.receipt_id)
        entry = entries.get(item.task)
        if entry is None:
            skipped.append(
                {**base, "reason": "任务未在 scheduled_tasks.toml 登记为 run_batch 整批入口"}
            )
            continue
        if item.receipt_id in receipts:
            skipped.append(
                {
                    **base,
                    "reason": f"已有补跑凭据 status={receipts[item.receipt_id]}（同一结清至多补跑一次）",
                }
            )
            continue
        day = _slot_day(item.slot)
        if day is None:
            skipped.append({**base, "reason": "槽位业务日不可解析"})
            continue
        if day != today:
            skipped.append(
                {
                    **base,
                    "reason": f"业务日 {day.isoformat()} 非今日 {today.isoformat()}：不做跨日补跑",
                }
            )
            continue
        allowed, window_note = _within_window(entry, now, repair_grace=item.repair_grace)
        if not allowed:
            skipped.append({**base, "reason": window_note})
            continue
        if _heartbeat_ok(state_root, entry.batch, day):
            skipped.append(
                {**base, "reason": f"该批 {day.isoformat()} 已有 ok=True 心跳（已成功，不重跑）"}
            )
            continue
        try:
            completed = _completed_slot_exists(conn, item.task, day)
        except sqlite3.Error as exc:
            skipped.append({**base, "reason": f"完成态查询失败: {exc}"})
            continue
        if completed:
            skipped.append(
                {**base, "reason": f"该任务 {day.isoformat()} 已有 completed 成功槽位（不重跑）"}
            )
            continue
        if any(active.batch == entry.batch or active.task == item.task for active in actives):
            skipped.append({**base, "reason": "该批当前仍有活跃槽，先等它结束再补跑"})
            continue
        if _has_non_generic_argv(entry.argv):
            skipped.append(
                {**base, "reason": "该任务 argv 自带日期/回补参数，不是通用整批补跑形态"}
            )
            continue
        plans.append(
            CatchupPlan(
                receipt_id=item.receipt_id,
                task=item.task,
                batch=entry.batch,
                slot=item.slot,
                business_day=day,
                argv=entry.argv,
                reason=item.reason,
                settled_at=item.settled_at,
                timeout_s=entry.run_timeout_s(timeout_fallback),
                window_note=window_note,
            )
        )
    return plans, skipped
