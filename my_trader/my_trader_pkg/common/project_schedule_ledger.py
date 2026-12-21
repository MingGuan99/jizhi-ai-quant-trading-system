"""排程槽账本查询及孤儿运行状态核验。"""

from __future__ import annotations

import json
import logging
import math
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Callable, Mapping, Protocol

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown


_LOG = logging.getLogger(__name__)

ACTIVE_SLOT_STATUSES = ("claimed", "submitted", "unknown", "preparing", "running")
UNCLAIMED_MISSED_DETAILS = (
    "启动截止已过，禁止补造过去运行",
    "输入核验返回时已过启动截止",
)
#: 等待原因并入 missed detail 的分隔符。必须保持纯文本形状: detail 一旦以
#: "{" 开头会被 recovery_detail 当成可能残缺的恢复记录而 fail-closed。
MISSED_UNREADY_REASON_SEP = "；未就绪原因: "
#: 普通首次认领不得洗掉已授权恢复记录的身份与预算（``SlotLedger.claim`` 逐键比对）。
RECOVERY_BINDING_KEYS = (
    "invocation_id",
    "registration_id",
    "task_id",
    "slot",
    "claimed_at",
    "scheduled_claimed_at",
    "recovery_authorization",
    "previous_attempts",
)
#: 人工暂停跳过提交时的 outcome 前缀；不属于 blocked/missed/unknown/failed，不拉低 dispatch_ok。
PAUSED_OUTCOME_PREFIX = "paused: "


def unclaimed_missed(paused: str | None, existing: tuple[str, str] | None) -> tuple[str, str]:
    """首次认领前过窗 missed 的 ``(detail, outcome)``；人工暂停期间并入暂停标识。

    detail 仍以 ``MISSED_UNREADY_REASON_SEP`` 分隔，保持 :func:`unclaimed_missed_detail`
    可识别（重试接手、财务续办与人工批复重开都依赖它），原 waiting 原因由 ``observe``
    继续并入。暂停期间的 outcome 以 ``PAUSED_OUTCOME_PREFIX`` 开头，不计作派发异常。
    """
    base = UNCLAIMED_MISSED_DETAILS[0]
    if paused is None:
        return base, "missed: 启动截止已过"
    detail = (
        base
        if existing is not None and paused in existing[1]
        else (f"{base}{MISSED_UNREADY_REASON_SEP}{paused}")
    )
    return detail, f"{PAUSED_OUTCOME_PREFIX}暂停期间过窗记 missed（{paused}）"


def claim_detail(
    name: str,
    slot: str,
    registration_id: str,
    checked: datetime,
    input_evidence: Mapping[str, Any],
    *,
    recovery: Mapping[str, Any] | None,
    physical_name: str,
    takeover: Mapping[str, str] | None,
) -> dict[str, Any]:
    """认领写入的槽详情：首次认领生成新调用身份；已授权恢复沿用原身份与预算
    （``RECOVERY_BINDING_KEYS`` 由 ``SlotLedger.claim`` 逐键比对），只换输入证据并清旧标记。"""
    detail: dict[str, Any] = {
        "invocation_id": uuid.uuid4().hex,
        "registration_id": registration_id,
        "claimed_at": checked.isoformat(),
        "input_evidence": dict(input_evidence),
        "submission_pending": True,
        "task_id": name,
        "slot": slot,
    }
    if recovery is not None:
        detail = {
            **recovery,
            "submission_pending": True,
            "input_evidence": dict(input_evidence),
            "resubmitted_at": checked.isoformat(),
        }
        for old_marker in ("not_started", "reason", "submission_error"):
            detail.pop(old_marker, None)
    if physical_name != name:
        detail["physical_task_name"] = physical_name
    if takeover is not None:
        detail["takeover_of"] = dict(takeover)
    return detail


def unclaimed_missed_detail(raw: str) -> str | None:
    """首次认领前 missed 的 detail 基座 (原样或已并入上一 waiting 原因).

    返回命中的 UNCLAIMED_MISSED_DETAILS 基座文本, 未命中返回 None。
    并入等待原因后仍是同一语义的「未认领错过」: 下游 (财务续办) 必须继续
    识别, 不得因 detail 变长把「从未执行」误判成历史不可核实。
    """
    for base in UNCLAIMED_MISSED_DETAILS:
        if raw == base or raw.startswith(base + MISSED_UNREADY_REASON_SEP):
            return base
    return None


def retry_takeover_of(
    retry_of: str, runtime: Mapping[str, Any], primary: tuple[str, str, str] | None
) -> dict[str, str] | None:
    """SCH-02：可重跑重试槽按显式合同接手「从未认领即错过」的主槽，返回接手凭据。

    只认 ``dispatch_due`` 首次认领前写下的两种 missed（主槽从未提交、从未执行）；
    missed 是终态，派发器不会再认领该主槽，所以接手不会与主槽双跑。
    主槽已提交/执行过、或 missed 来自恢复授权失效等其他路径，一律返回 None。
    """
    if (
        primary is None
        or runtime.get("retry_takeover_unclaimed_missed") is not True
        or runtime.get("retry_kind") != "rerunnable"
        or primary[1] != "missed"
    ):
        return None
    base = unclaimed_missed_detail(primary[2])
    if base is None:
        return None
    return {"task_id": retry_of, "slot": primary[0], "status": "missed", "detail": base}


#: 重试槽合同 ``retry_on_degraded`` 的取值 → 允许重跑的主槽降级类别（冰川池审计 A-05，
#: 按 R3 建议裁决（已由用户采纳））。只对「上游暂未就绪」类降级重跑，确定性降级不重跑。
#: 类别字面量与 ``intel.bc.scan_helpers.DEGRADE_TRANSIENT_UPSTREAM`` 同值（测试钉住）。
RETRY_ON_DEGRADED = {"transient": frozenset({"transient_upstream"})}


def degraded_retry_proof(runtime: Mapping[str, Any], proof: Any) -> Any:
    """按重试槽合同把「主槽可重试类降级完成」的 succeeded 证明改判 failed（允许重跑）。

    ``proof`` 为 ``project_schedule.ExecutionProof``（经 ``dataclasses.replace`` 改判，免循环
    导入）。未声明合同 ⇒ 原样（降级完成照常 superseded）；合同取值未知 ⇒ unknown（fail-closed，
    重试槽记主槽待核，不按猜测重跑）；只有证据同时带 ``degraded=True`` 与合同允许的
    ``degrade_kind`` 才改判 failed，确定性降级保持 succeeded（重试槽记 superseded）。
    """
    from dataclasses import replace

    contract = runtime.get("retry_on_degraded")
    if contract is None or proof.state != "succeeded":
        return proof
    allowed = RETRY_ON_DEGRADED.get(contract) if isinstance(contract, str) else None
    if allowed is None:
        return replace(proof, state="unknown", reason=f"重试槽降级重跑合同取值未知: {contract!r}")
    evidence = proof.evidence
    kind = evidence.get("degrade_kind")
    if evidence.get("degraded") is True and kind in allowed:
        return replace(
            proof,
            state="failed",
            reason=f"主槽降级完成且降级类别 {kind} 可重试（retry_on_degraded={contract}）",
        )
    return proof


class _SlotReader(Protocol):
    def latest(self, task: str, day: date) -> tuple[str, str, str] | None: ...

    def active_claim(self, task: str, day: date | None = None) -> tuple[str, str, str] | None: ...


@dataclass(frozen=True)
class PrimaryRevivalBlock:
    """主槽不得被人工通道复活的原因：同源后继在途，或主槽已被重试槽接手。"""

    kind: str  # "sibling_active" | "taken_over"
    sibling: str
    slot: str
    status: str
    reason: str


def primary_revival_block(
    ledger: _SlotReader, task_id: str, tasks: Mapping[str, Mapping[str, Any]], day: date
) -> PrimaryRevivalBlock | None:
    """SCH-02 后续：主槽被接手或同源后继在途时，人工批复/一键补跑不得再复活主槽。

    接手后主槽仍是 missed（终态、可复活），若再复活会让主槽与重试槽同日双跑，
    并让财务续办依赖的「主槽唯一可核退出」多出一条记录。
    """
    for name, spec in tasks.items():
        if name == task_id or spec.get("runtime", {}).get("retry_of") != task_id:
            continue
        active = ledger.active_claim(name, day)
        if active is not None:
            return PrimaryRevivalBlock(
                "sibling_active",
                name,
                active[0],
                active[1],
                f"同源后继 {name} 仍有未终态调用（{active[0]} {active[1]}），禁止复活主槽",
            )
        row = ledger.latest(name, day)
        if row is None:
            continue
        try:
            record = json.loads(row[2])
        except (TypeError, ValueError) as exc:
            _LOG.debug(
                "同源后继明细无法解析，任务=%s 槽位=%s 错误=%s", name, row[0], type(exc).__name__
            )
            continue
        takeover = record.get("takeover_of") if isinstance(record, dict) else None
        if isinstance(takeover, dict) and takeover.get("task_id") == task_id:
            return PrimaryRevivalBlock(
                "taken_over",
                name,
                row[0],
                row[1],
                f"主槽已由同源重试槽 {name} 接手（{row[0]} {row[1]}），禁止复活主槽重跑",
            )
    return None


def recovery_detail(raw: str) -> dict[str, Any] | Unknown | None:
    """恢复标记即使残缺也须保留，不能退化成普通等待后首次认领。

    ``observe``/``transition`` 写的 detail 是自由文本（非 JSON），那是**确定**
    「无恢复标记」；只有形似 JSON 却解析失败才是「历史残缺不可核」，返回
    ``Unknown`` 由调用方显式 fail-closed，禁止折叠成「可当首次认领」。
    """
    try:
        record = json.loads(raw)
    except (TypeError, ValueError) as exc:
        if raw.lstrip().startswith("{"):
            return Unknown(f"槽位历史不可解析: {exc}")
        record = None
    return (
        record
        if isinstance(record, dict)
        and ("recovery_authorization" in record or "previous_attempts" in record)
        else None
    )


def has_active_slot(conn: sqlite3.Connection, task: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM schedule_slots WHERE task=? AND status IN (?,?,?,?,?) "
            "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
            "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) LIMIT 1",
            (task, *ACTIVE_SLOT_STATUSES),
        ).fetchone()
        is not None
    )


def prior_day_slot_released(
    slot: str, status: str, raw: str, today: date, liveness: Callable[[int], Any]
) -> bool | Unknown:
    """旧业务日的非终态槽位是否已不可能再有存活成员（SCH-N01）。

    只回答「它还该不该挡住今天的新槽、以及升级重注册」，不改写原记录、不宣称
    DRAINED：槽位仍是原状态，心跳 unresolved 与人工收口照旧。新槽判据与注册围栏
    共用本函数，禁止在任一侧另写一套放行口径。放行须同时满足：

    - 槽位北京业务日早于今天（同日仍按原规则阻断，同次执行不自动清闩）；
    - 满足下列任一「不会再执行」的事实：
      1. 从未进入 ``running``（``claimed``/``submitted``/``preparing`` 且无
         ``started_at``、无 ``runner_pid``）。迟到包装器已被跨日闸拒绝，本槽不可能
         再产生执行成员；
      2. 记录有 ``finished_at``（runner 已写下执行结束），且整树已证明排空，**或者**
         整树由 runner 持有的 Job 归属且 runner 进程此刻已退出。该 Job 以
         KILL_ON_JOB_CLOSE 建立、未授予 breakaway、句柄不可继承：runner 退出即关闭
         唯一句柄，内核杀尽全部成员。这是现场内核事实，不是对旧见证数
         （witnessed < total）的重新解释。批已执行结束但终态未落（``unknown``、
         ``submitted`` 等）时同样按此放行新槽；
      3. 仍是 ``running`` 且 runner 落账了 Job 归属（``job_ownership``），由
         :func:`job_owner_runner_exited` 证实 runner 已退出（A-01，与孤儿回收同一判据）。

    其余一律不放行：孤儿 runner 回收的记录没有归属证据；HANDED_OFF 是有意移交的
    常驻进程；pid 被复用时探测为 ALIVE，同样保守阻断。
    """
    if status not in ACTIVE_SLOT_STATUSES:
        return False
    try:
        if date.fromisoformat(slot[:10]) >= today:
            return False
        record = json.loads(raw)
    except (TypeError, ValueError) as exc:
        return Unknown(f"旧槽位明细或业务日不可解析: {exc}")
    if not isinstance(record, dict):
        return Unknown("旧槽位明细不是对象")
    if (
        status in {"claimed", "submitted", "preparing"}
        and not record.get("started_at")
        and not record.get("runner_pid")
    ):
        return True
    if status == "running":
        # A-01：runner 落账了 Job 归属才可能放行，判据与孤儿回收共用同一函数。
        return job_owner_runner_exited(record, liveness)
    evidence = record.get("tree_evidence")
    if not isinstance(evidence, dict) or not isinstance(record.get("finished_at"), str):
        return False
    if evidence.get("status") == "DRAINED" and evidence.get("tree_drained") is True:
        return True
    pid = record.get("runner_pid")
    if (
        evidence.get("status") != "UNKNOWN"
        or evidence.get("ownership") != "JOB"
        or "job_degraded_reason" in evidence
        or not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
    ):
        return False
    from my_trader_pkg.common.proc_util import ProcessLiveness

    return liveness(pid) is ProcessLiveness.EXITED


#: 兼容既有注册围栏与文档中的旧名；放行语义已扩展到全部旧日非终态槽位。
prior_day_unknown_released = prior_day_slot_released


def overlap_blocker(
    conn: sqlite3.Connection, task: str, today: date
) -> tuple[str, str, str] | None:
    """返回仍应阻断 ``task`` 新槽的最早未终态槽位；旧日已不可能再执行的非终态不算。"""
    from my_trader_pkg.common.proc_util import pid_liveness

    rows = conn.execute(
        "SELECT slot,status,detail FROM schedule_slots WHERE task=? AND status IN (?,?,?,?,?) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) ORDER BY slot",
        (task, *ACTIVE_SLOT_STATUSES),
    ).fetchall()
    for slot, status, raw in rows:
        released = prior_day_slot_released(slot, status, raw, today, pid_liveness)
        if is_unknown(released) or not released:
            return slot, status, raw
        _LOG.warning(
            "旧业务日非终态槽位不再阻断新槽（从未启动、runner 已退出或整树已排空），"
            "原记录保持原状态待核：任务=%s 槽位=%s 状态=%s",
            task,
            slot,
            status,
        )
    return None


class _OverlapReader(Protocol):
    def overlap_blocker(self, task: str, today: date) -> tuple[str, str, str] | None: ...


def source_overlap_blocker(
    ledger: _OverlapReader, tasks: Mapping[str, Mapping[str, Any]], source: str, today: date
) -> tuple[str, str, str] | None:
    """同源（主槽及其全部重试槽）里仍在阻断的调用：返回 (任务, 槽位, 状态)。"""
    for peer, peer_spec in tasks.items():
        if (peer_spec.get("runtime", {}).get("retry_of") or peer) != source:
            continue
        held = ledger.overlap_blocker(peer, today)
        if held is not None:
            return peer, held[0], held[1]
    return None


def _running_runner_identity(raw: str) -> tuple[dict[str, Any], int] | Unknown:
    """解析 running 记录的 runner pid；记录不可解析 → ``Unknown``（不得当作可回收）。"""
    try:
        record = json.loads(raw)
        pid = int(record.get("runner_pid"))
    except (AttributeError, TypeError, ValueError) as exc:
        return Unknown(f"running 记录不可解析: {exc}")
    return record, pid


#: 本进程已报过 WARNING 的去重键（A-10）。回收器、overlap_blocker、注册围栏每拍都会重读
#: 同一批槽，同一键只报一次 WARNING，其后降为 DEBUG，避免日志风暴淹没真实告警。
_WARNED_ONCE: set[tuple[str, ...]] = set()


def warn_once(logger: logging.Logger, key: tuple[str, ...], message: str, *args: object) -> None:
    """按 ``key`` 每进程只报一次 WARNING；重复调用降为 DEBUG（ledger 与注册围栏共用）。"""
    if key in _WARNED_ONCE:
        logger.debug(message, *args)
        return
    _WARNED_ONCE.add(key)
    logger.warning(message, *args)


def job_ownership_claim(record: Mapping[str, Any]) -> tuple[int, float] | None:
    """running 记录里 runner 落账的 Job 归属 ``(runner_pid, runner_create_time)``。

    形状不全、与记录的 ``runner_pid`` 不一致、或缺创建时间一律返回 None（旧形状记录）。
    """
    claim = record.get("job_ownership")
    if not isinstance(claim, Mapping):
        return None
    pid = claim.get("runner_pid")
    created = claim.get("runner_create_time")
    if (
        claim.get("ownership") != "JOB"
        or claim.get("job_kill_on_close") is not True
        or type(pid) is not int
        or pid <= 0
        or record.get("runner_pid") != pid
        or isinstance(created, bool)
        or not isinstance(created, (int, float))
        or not math.isfinite(created)
        or created <= 0
    ):
        return None
    return pid, float(created)


def job_owner_runner_exited(
    record: Mapping[str, Any],
    liveness: Callable[[int], Any],
    create_time: Callable[[int], Any] | None = None,
) -> bool:
    """A-01：带 Job 归属的 runner 是否已确证退出（⇒ 唯一 Job 句柄关闭、内核杀尽成员）。

    孤儿回收与旧业务日释放（含注册围栏）共用本函数，禁止另写一套。只有 ``liveness``
    明确返回 EXITED 才成立；pid 仍可打开时再核创建时间：相符是同一 runner 存活，
    不符是 pid 被复用——两者都不回收（复用时原 runner 是否经本句柄退出无从再证，
    留给人工核），探测不可得同样不回收。无 Job 归属的旧形状记录恒为 False，
    「pid 不在」不能单独等同于整树已排空。
    """
    claim = job_ownership_claim(record)
    if claim is None:
        return False
    pid, created = claim
    from my_trader_pkg.common.proc_util import ProcessLiveness

    state = liveness(pid)
    if state is ProcessLiveness.EXITED:
        return True
    if state is ProcessLiveness.ALIVE:
        from my_trader_pkg.common.singleflight import CREATE_TIME_TOL_S, proc_create_time

        observed = (create_time or proc_create_time)(pid)
        if not is_unknown(observed) and abs(float(observed) - created) >= CREATE_TIME_TOL_S:
            warn_once(
                _LOG,
                ("pid_reused", str(record.get("task_id")), str(record.get("slot"))),
                "running 记录的 runner pid 已被其他进程复用（创建时间不符），不回收、保持原状态待人工核:"
                " 任务=%s 槽位=%s pid=%s 记录创建时间=%s 现进程创建时间=%s",
                record.get("task_id"),
                record.get("slot"),
                pid,
                created,
                observed,
            )
    return False


#: A-01 回收依据：runner 已退出，Job 以 KILL_ON_JOB_CLOSE 建立，内核已杀尽成员。
JOB_CLOSE_KILLED_STATUS = "KILLED_BY_JOB_CLOSE"
JOB_CLOSE_BASIS = "runner_exited+kill_on_job_close"


def job_close_killed_evidence(record: Mapping[str, Any]) -> bool:
    """记录是否是 :func:`reap_orphaned_running` 按 Job 归属写下的 failed 终态。"""
    tree = record.get("tree_evidence")
    return (
        isinstance(tree, Mapping)
        and tree.get("status") == JOB_CLOSE_KILLED_STATUS
        and tree.get("tree_drained") is True
        and tree.get("ownership") == "JOB"
        and tree.get("basis") == JOB_CLOSE_BASIS
        and record.get("orphaned_runner") is True
        and record.get("completion_status") == "failed"
        and job_ownership_claim(record) is not None
    )


def reap_orphaned_running(
    conn: sqlite3.Connection, task: str, day: date | None, now: datetime
) -> bool:
    """回收 runner 已退出的 running 槽。

    记录带 Job 归属且 :func:`job_owner_runner_exited` 成立 ⇒ 记 failed 并写明依据（A-01）；
    旧形状记录仍只按 pid 已退出记 UNKNOWN，禁止据此恢复。
    """
    pattern = f"{day.isoformat()}T%" if day is not None else None
    row = conn.execute(
        "SELECT slot,detail FROM schedule_slots WHERE task=? AND (? IS NULL OR slot LIKE ?) "
        "AND status='running' AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) ORDER BY slot LIMIT 1",
        (task, pattern, pattern),
    ).fetchone()
    if row is None:
        return False
    slot, raw = row
    identity = _running_runner_identity(raw)
    if is_unknown(identity):
        # running 记录不可核 ⇒ 不猜孤儿，留待人工核（不可当作可回收）
        return False
    record, pid = identity
    if pid <= 0:
        return False
    from my_trader_pkg.common.proc_util import ProcessLiveness, pid_liveness

    if job_ownership_claim(record) is not None:
        # A-01：runner 已退出 ⇒ 它独占的 KILL_ON_JOB_CLOSE Job 句柄已关，内核杀尽成员。
        if not job_owner_runner_exited(record, pid_liveness):
            return False
        status = "failed"
        record.update(
            finished_at=now.astimezone(CN_TZ).isoformat(),
            completion_status=status,
            returncode=124,
            execution_error="runner_orphaned_before_terminal_transition",
            orphaned_runner=True,
            reason="runner 已退出且整树由其独占的 KILL_ON_JOB_CLOSE Job 归属，内核已回收全部成员",
            # 业务结局未知（没有子进程真实退出码），只确定整树已回收；rc=124 是合成值。
            business_outcome="unknown",
            returncode_synthetic=True,
            tree_evidence={
                "status": JOB_CLOSE_KILLED_STATUS,
                "ownership": "JOB",
                "tree_drained": True,
                "basis": JOB_CLOSE_BASIS,
            },
        )
    else:
        # 存活探测只走 proc_util 唯一权威（os.kill(pid, 0) 在 Windows 上会终结目标进程）；
        # ALIVE / UNKNOWN 一律不判孤儿，禁止把「探测不可得」折叠成「已退出」。
        if pid_liveness(pid) is not ProcessLiveness.EXITED:
            return False
        status = "unknown"
        record.update(
            finished_at=now.astimezone(CN_TZ).isoformat(),
            completion_status=status,
            returncode=124,
            execution_error="runner_orphaned_before_terminal_transition",
            orphaned_runner=True,
            tree_evidence={"status": "UNKNOWN", "tree_drained": False},
        )
    return (
        conn.execute(
            "UPDATE schedule_slots SET status=?,detail=? WHERE task=? AND slot=? "
            "AND status='running' AND detail=? AND NOT EXISTS ("
            "SELECT 1 FROM schedule_windows_quarantined_slots q "
            "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot)",
            (status, json.dumps(record, ensure_ascii=False, allow_nan=False), task, slot, raw),
        ).rowcount
        == 1
    )


def legacy_request_slots(
    conn: sqlite3.Connection, task: str | None, *, has_quarantine: bool
) -> list[tuple[str, str, str]]:
    if not has_quarantine:
        return conn.execute(
            "SELECT task,slot,detail FROM schedule_slots "
            "WHERE status IN ('claimed','waiting','blocked','submitted','preparing','running','unknown','missed') AND "
            "(json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout')=1 OR "
            "json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout_count')>0) "
            "AND (? IS NULL OR task=?)",
            (task, task),
        ).fetchall()
    return conn.execute(
        "SELECT task,slot,detail FROM schedule_slots "
        "WHERE status IN ('claimed','waiting','blocked','submitted','preparing','running','unknown','missed') AND "
        "(json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout')=1 OR "
        "json_extract(CASE WHEN json_valid(detail) THEN detail ELSE '{}' END,'$.submission_timeout_count')>0) "
        "AND NOT EXISTS (SELECT 1 FROM schedule_windows_quarantined_slots q "
        "WHERE q.task=schedule_slots.task AND q.slot=schedule_slots.slot) AND (? IS NULL OR task=?)",
        (task, task),
    ).fetchall()
