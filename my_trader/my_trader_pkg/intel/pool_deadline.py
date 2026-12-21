"""每日池「按时生成」端到端判据（SCH-08，2026-11-24 股票池深度审计）。

旧哨兵只看各池 ``MAX(biz_date)`` 距今的自然日数：不看行数、不看 D 日几点前应出，
也不覆盖 bc / universe / intensity。11-17 起池链每天都没按时产出，判据却长期判新鲜。

这里为每个池定义 ``(业务日, 最低行数, 截止时刻)`` 三元组：业务日 D 是北京时间当天
（严格交易日，且命中该池产出任务的排程日）；截止时刻过后产物仍不满足即出 P0，告警正文
附根因链（产出任务与上游的槽位状态、行情发布收据业务日、物理任务启用态），值守不必再去
翻台账才知道是派发器停摆、上游缺收据还是物理任务被禁用。

SCH-N12：静态截止只是下限。判定同时跟随任务注册窗口（``catchup_deadline`` 之前补跑仍可
启动，启动后最长跑 ``timeout_s + grace_s``）与当日调度账本状态：合法迟启仍在运行记 ``running``、
补跑窗口未关记 ``in_window``，二者都不告警；有效空池只认当日 ``completed`` 槽位回执，且仅限
``empty_ok`` 的池；旧日行、旧日回执一律不算本日产出。告警按「池 + 业务日 + 状态」去重，状态变化才重报。

E-06（2026-12-03 冰川池审计）：bc 旧判据只数 ``bc_env`` 行，而降级扫描同样写 ``bc_env``，
降级日被当成按时生成放行。bc 改读当日行载荷，分三相：缺失（无规范行）、降级（规范行
``payload.degraded``，截止后推 P1 并带 ``degrade_reasons``，不升 P0）、正常（规范非降级行，
含退潮日零入选的合法空池）。只认带收盘扫描发布回执的规范产出，历史回补件（``purpose`` /
``run_kind`` = backfill）不算本日产出。另增深度研究批判据：当日研究报告存在且不是失败收据，
截止取研究重试槽 ``business_cutoff`` + ``grace_s``（均读清单，不手抄），未满足推 P1。

本模块只做纯判定：库连接、槽位台账、任务快照由调用方（``scripts/task_health_sentinel.py``）
只读注入，查询 SQL 为字面量常量（不做表名插值）；唯一的文件读取是
``load_bc_research_evidence``（研究报告与失败收据，只读）。
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any

from my_trader_pkg.common.project_schedule_ledger import ACTIVE_SLOT_STATUSES

logger = logging.getLogger(__name__)

#: 池产物业务日相对 D 的口径：``D`` = 当日扫描当日落库；``next`` = 盘后产出下一交易日的池。
BIZ_SAME_DAY = "D"
BIZ_NEXT_TRADING_DAY = "next"


@dataclass(frozen=True)
class PoolDeadline:
    """一个池的端到端判据。"""

    label: str
    task: str
    biz: str
    deadline: time
    min_rows: int
    #: 字面量 SQL，唯一参数为业务日 ISO 串，返回单行计数。
    count_sql: str
    #: 业务上允许「任务当日完成但无入选」（有效空）；基础池（全市场规模）不允许。
    empty_ok: bool = False
    #: 非空即改走载荷判据（E-06）：字面量 SQL 返回当日各行 ``payload``；只数规范非降级行，
    #: 规范降级行出降级相，回补件与无发布回执的行不计。此时 ``count_sql`` 不用。
    payload_sql: str = ""


#: 截止时刻 = 该任务 ``catchup_deadline``（或重试槽截止）之后留出运行时长；改排程须同步此表，
#: 钉子 ``tests/test_pool_deadline_sch08_20261124.py`` 校验截止不早于排程补跑截止。
POOL_DEADLINES: tuple[PoolDeadline, ...] = (
    PoolDeadline(
        "universe",
        "mynautilustrader_intel_universe",
        BIZ_NEXT_TRADING_DAY,
        time(17, 30),
        3000,
        "SELECT COUNT(*) FROM universe_snapshots WHERE biz_date=? AND in_investable=1",
    ),
    PoolDeadline(
        "ms",
        "mynautilustrader_intel_ms_scan",
        BIZ_SAME_DAY,
        time(18, 30),
        1,
        "SELECT COUNT(*) FROM ms_scores WHERE biz_date=? AND engine='board'",
        True,
    ),
    PoolDeadline(
        "ms_trend",
        "mynautilustrader_intel_ms_trend",
        BIZ_SAME_DAY,
        time(20, 0),
        2000,
        "SELECT COUNT(*) FROM ms_scores WHERE biz_date=? AND engine='trend'",
    ),
    PoolDeadline(
        "st",
        "mynautilustrader_intel_st_scan",
        BIZ_SAME_DAY,
        time(18, 30),
        1,
        "SELECT COUNT(*) FROM st_scores WHERE biz_date=?",
        True,
    ),
    PoolDeadline(
        "bc",
        "mynautilustrader_intel_bc_scan",
        BIZ_SAME_DAY,
        # 冰川池审计 A-03（R4，2026-12-03）：bc_scan_retry 启动截止放宽到 20:45，静态下限须
        # 严格晚于全部同池槽的启动截止，取 20:46；合法迟启的运行期由 SCH-N12 动态窗口覆盖。
        time(20, 46),
        1,
        "",
        True,
        "SELECT payload FROM bc_env WHERE biz_date=?",
    ),
    PoolDeadline(
        "intensity",
        "mynautilustrader_intel_intensity",
        BIZ_SAME_DAY,
        time(20, 0),
        1,
        "SELECT COUNT(*) FROM theme_intensity_lineage WHERE date=? "
        "AND run_kind='scheduled' AND execution_blocked=0",
    ),
    PoolDeadline(
        "lt",
        "mynautilustrader_intel_lt_scan",
        BIZ_SAME_DAY,
        time(19, 0),
        3000,
        "SELECT COUNT(*) FROM lt_scores WHERE biz_date=?",
    ),
    PoolDeadline(
        "mt",
        "mynautilustrader_intel_mt_scan",
        BIZ_NEXT_TRADING_DAY,
        time(19, 0),
        3000,
        "SELECT COUNT(*) FROM mt_scores WHERE biz_date=?",
    ),
)

_WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")


def scheduled_on(spec: Mapping[str, Any] | None, day: date) -> bool:
    """产出任务在 ``day`` 是否有排程（配置停用、缺失或非 weekly 排程一律不判）。"""
    if not isinstance(spec, Mapping) or not spec.get("enabled", True):
        return False
    if spec.get("type") != "weekly":
        return False
    if spec.get("weekly_fallback") == "last_trading_day":
        from my_trader_pkg.common.next_session import weekly_fallback_due

        return weekly_fallback_due(str(spec.get("days", "")), day)
    days = {item.strip() for item in str(spec.get("days", "")).split(",")}
    return _WEEKDAYS[day.weekday()] in days


def upstream_chain(task: str, manifest: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """产出任务 + 依赖闭包 + 重试槽，按发现顺序去重（根因链要看到源头）。"""
    seen: list[str] = []
    pending = [task]
    while pending:
        name = pending.pop(0)
        if name in seen:
            continue
        seen.append(name)
        runtime = (manifest.get(name) or {}).get("runtime", {})
        pending.extend(str(item) for item in runtime.get("depends_on", ()) or ())
        pending.extend(
            other
            for other, spec in manifest.items()
            if (spec.get("runtime") or {}).get("retry_of") == name
        )
    return seen


#: 仍应观察、不告警的未完成态（合法迟启在途 / 补跑窗口未关）。
DEFERRED_PHASES = frozenset({"running", "in_window"})
_OK_PHASES = frozenset({"ok", "valid_empty"})
#: 降级相：产出存在但带降级标记 —— 推 P1 并带原因，不升 P0（E-06）。
DEGRADED_PHASE = "degraded"
#: 研究批失败相：当日只有失败收据、没有有效报告。
FAILED_PHASE = "failed"
#: 研究观察批不进可执行池，其未达标一律推 P1（E-06「增加研究批判据」）。
BC_RESEARCH_LABEL = "bc_research"
BC_RESEARCH_TASK = "mynautilustrader_intel_bc_research"
#: 收盘扫描发布回执键，规范产出的身份证明；与 ``bc.scan_helpers.PUBLICATION_KEY`` 同值，
#: 钉子 ``tests/test_glacier_pool_deadline_degraded_20261203.py`` 校验一致（不在哨兵导入重模块）。
BC_PUBLICATION_KEY = "close_scan_publication"
_BACKFILL_IDENTITY = "backfill"


@dataclass(frozen=True)
class PoolVerdict:
    label: str
    biz_day: date
    rows: int | None
    min_rows: int
    error: str = ""
    #: ok / valid_empty / running / in_window / missing / short / error / degraded / failed；
    #: 空串按行数推导。
    phase: str = ""
    #: 降级/失败原因（降级相取 ``degrade_reasons``，研究失败相取失败收据 ``reason``）。
    reasons: tuple[str, ...] = ()

    @property
    def state(self) -> str:
        if self.phase:
            return self.phase
        if self.error or self.rows is None:
            return "error"
        if self.rows >= self.min_rows:
            return "ok"
        return "missing" if self.rows == 0 else "short"

    @property
    def ok(self) -> bool:
        return self.state in _OK_PHASES

    @property
    def deferred(self) -> bool:
        return self.state in DEFERRED_PHASES


def alert_key(spec: PoolDeadline, verdict: PoolVerdict) -> str:
    """告警去重键：池 + 业务日 + 状态，同状态不重报，状态变化重报一次。"""
    return f"pool_deadline|{spec.label}|{verdict.biz_day.isoformat()}|{verdict.state}"


def severity(spec: PoolDeadline, verdict: PoolVerdict) -> str:
    """告警档位：降级相与研究观察批推 P1，其余未按时生成维持 P0。"""
    if verdict.state == DEGRADED_PHASE or spec.label == BC_RESEARCH_LABEL:
        return "P1"
    return "P0"


def headline(spec: PoolDeadline, verdict: PoolVerdict) -> str:
    """告警首段（档位 + 池 + 截止 + 业务日 + 观测值），根因链由调用方追加。"""
    if verdict.error:
        observed = f"读取失败 {verdict.error}"
    elif verdict.state in (DEGRADED_PHASE, FAILED_PHASE):
        observed = "原因: " + ("；".join(verdict.reasons) or "未给出")[:200]
    else:
        observed = f"行数 {verdict.rows}<{spec.min_rows}"
    what = {DEGRADED_PHASE: "降级产出", FAILED_PHASE: "失败"}.get(verdict.state, "未按时生成")
    return (
        f"[{severity(spec, verdict)}] {spec.label} 池截止 {spec.deadline.strftime('%H:%M')} "
        f"{what} (业务日 {verdict.biz_day.isoformat()}, {observed})"
    )


def _bc_payload_rows(raw_rows: Iterable[tuple[Any, ...]]) -> tuple[int, tuple[str, ...], bool]:
    """当日 ``bc_env`` 载荷 → (规范非降级行数, 降级原因, 是否有规范降级行)。

    规范产出 = 载荷是 JSON 对象、带收盘扫描发布回执、且不是历史回补件；其余行不计。
    """
    healthy = 0
    reasons: list[str] = []
    degraded = False
    for row in raw_rows:
        raw = row[0] if row else None
        try:
            payload = json.loads(raw) if isinstance(raw, str) else raw
        except ValueError as exc:
            logger.warning("bc_env 载荷不可解析，不计为本日规范产出: %s", exc)
            continue
        if not isinstance(payload, Mapping) or BC_PUBLICATION_KEY not in payload:
            logger.info("bc_env 行无收盘扫描发布回执，不计为本日规范产出")
            continue
        if _BACKFILL_IDENTITY in (payload.get("purpose"), payload.get("run_kind")):
            logger.info("bc_env 行是历史回补件，不计为本日规范产出")
            continue
        if payload.get("degraded") is True:
            degraded = True
            raw_reasons = payload.get("degrade_reasons") or ()
            if isinstance(raw_reasons, str):
                raw_reasons = (raw_reasons,)
            reasons.extend(str(item) for item in raw_reasons)
        else:
            healthy += 1
    return healthy, tuple(reasons), degraded


def producer_tasks(task: str, manifest: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """产出任务本身及其重试槽（只取直接 ``retry_of``）。"""
    return [
        task,
        *(
            other
            for other, spec in manifest.items()
            if (spec.get("runtime") or {}).get("retry_of") == task
        ),
    ]


def _start_window_end(spec: Mapping[str, Any] | None) -> time | None:
    """注册窗口末：bounded 取 ``catchup_deadline``，否则就是槽位时刻；缺失/非法返回 None。"""
    if not isinstance(spec, Mapping):
        return None
    runtime = spec.get("runtime") or {}
    raw = runtime.get("catchup_deadline") if runtime.get("catchup") == "bounded" else None
    try:
        return time.fromisoformat(str(raw or spec.get("at")))
    except ValueError as exc:
        logger.warning(
            "注册窗口末时刻不可解析, 按不可判定处理: %r (%s)", raw or spec.get("at"), exc
        )
    return None


def _run_bound(spec: Mapping[str, Any], day: date, window_end: time) -> datetime:
    """合法迟启的运行上界 = 窗口末 + ``timeout_s`` + ``grace_s``（缺省不额外放宽）。"""
    runtime = spec.get("runtime") or {}
    try:
        extra = int(runtime.get("timeout_s") or 0) + int(runtime.get("grace_s") or 0)
    except (TypeError, ValueError):
        extra = 0
    return datetime.combine(day, window_end) + timedelta(seconds=extra)


def _classify_unmet(
    spec: PoolDeadline,
    rows: int,
    now: datetime,
    manifest: Mapping[str, Mapping[str, Any]],
    slots: Mapping[str, list[tuple[str, str]]],
) -> str:
    """产物未达最低行数时，结合注册窗口与当日槽位账本判定状态。"""
    today = now.date().isoformat()
    producers = producer_tasks(spec.task, manifest)
    done = any(
        status == "completed" and slot.startswith(today)
        for name in producers
        for slot, status in slots.get(name, ())
    )
    if rows == 0 and spec.empty_ok and done:
        return "valid_empty"
    naive = now.replace(tzinfo=None)
    for name in producers:
        task = manifest.get(name)
        end = _start_window_end(task)
        if task is None or end is None:
            continue
        if any(
            status in ACTIVE_SLOT_STATUSES and slot.startswith(today)
            for slot, status in slots.get(name, ())
        ) and naive <= _run_bound(task, now.date(), end):
            return "running"
        if not done and naive.time() < end:
            return "in_window"
    return "missing" if rows == 0 else "short"


def evaluate_pools(
    conn: sqlite3.Connection,
    now: datetime,
    manifest: Mapping[str, Mapping[str, Any]],
    *,
    is_trading_day: Callable[[date], bool],
    next_trading_day: Callable[[date], date],
    specs: Iterable[PoolDeadline] = POOL_DEADLINES,
    slot_rows: Iterable[tuple[str, str, str, str]] = (),
) -> list[tuple[PoolDeadline, PoolVerdict]]:
    """返回截止已过、当日应出的池的判定（只含已到点的池；未到点的不判）。

    ``slot_rows`` 为调度账本当日行 ``(task, slot, status, detail)``，缺省空 = 无账本证据
    （不会把任何池判成在途或有效空，保持旧的严格口径）。
    """
    today = now.date()
    verdicts: list[tuple[PoolDeadline, PoolVerdict]] = []
    try:
        trading = is_trading_day(today)
    except (ValueError, LookupError, OSError, RuntimeError):
        # 日历不可得：不判，交日历哨兵告警，避免假 P0（权威 strict 判定本身降级返回 False 不抛）
        return verdicts
    if not trading:
        return verdicts
    slots: dict[str, list[tuple[str, str]]] = {}
    for task, slot, status, _detail in slot_rows:
        slots.setdefault(task, []).append((slot, status))
    for spec in specs:
        if now.time() < spec.deadline or not scheduled_on(manifest.get(spec.task), today):
            continue
        biz_day = next_trading_day(today) if spec.biz == BIZ_NEXT_TRADING_DAY else today
        reasons: tuple[str, ...] = ()
        degraded = False
        try:
            if spec.payload_sql:
                found = conn.execute(spec.payload_sql, (biz_day.isoformat(),)).fetchall()
                healthy, reasons, degraded = _bc_payload_rows(found)
                row: Any = (healthy,)
            else:
                row = conn.execute(spec.count_sql, (biz_day.isoformat(),)).fetchone()
        except sqlite3.Error as exc:
            verdicts.append(
                (
                    spec,
                    PoolVerdict(
                        spec.label, biz_day, None, spec.min_rows, f"{type(exc).__name__}: {exc}"
                    ),
                )
            )
            continue
        rows = int(row[0]) if row and row[0] is not None else 0
        phase = "" if rows >= spec.min_rows else _classify_unmet(spec, rows, now, manifest, slots)
        # 降级相优先于有效空：降级批在账本里也是 completed（#11650），不得借 empty_ok 放行；
        # 重试槽仍在途/窗口未关时照旧观察，等重试结果。
        if degraded and rows < spec.min_rows and phase not in DEFERRED_PHASES:
            phase = DEGRADED_PHASE
        verdicts.append(
            (spec, PoolVerdict(spec.label, biz_day, rows, spec.min_rows, "", phase, reasons))
        )
    return verdicts


def bc_research_spec(manifest: Mapping[str, Mapping[str, Any]]) -> PoolDeadline | None:
    """研究批判据：截止 = 研究各槽 ``business_cutoff`` 最晚者 + 其 ``grace_s``（读清单）。

    清单缺字段或不可解析时返回 None（调用方不判，并留日志），不手抄第二份截止。
    """
    best: datetime | None = None
    for name in producer_tasks(BC_RESEARCH_TASK, manifest):
        runtime = (manifest.get(name) or {}).get("runtime") or {}
        try:
            cutoff = time.fromisoformat(str(runtime["business_cutoff"]))
            bound = datetime.combine(date.min, cutoff) + timedelta(
                seconds=int(runtime.get("grace_s") or 0)
            )
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning("研究批 %s 业务截止不可解析，跳过该槽: %r", name, exc)
            continue
        best = bound if best is None or bound > best else best
    if best is None or best.date() != date.min:
        return None
    return PoolDeadline(BC_RESEARCH_LABEL, BC_RESEARCH_TASK, BIZ_SAME_DAY, best.time(), 1, "")


def load_bc_research_evidence(
    data_dir: Any, day: date
) -> tuple[Mapping[str, Any] | None, str, Mapping[str, Any] | None]:
    """只读取研究报告（校验自哈希）与失败收据：返回 ``(报告, 报告读取错误, 失败收据)``。"""
    from types import SimpleNamespace

    from my_trader_pkg.intel.bc import research_report as rr

    cfg = SimpleNamespace(bc_dir=_bc_dir(data_dir))
    report: Mapping[str, Any] | None = None
    error = ""
    if rr.report_path(cfg, day).exists():
        try:
            report = rr.load_report(cfg, day)
        except rr.ReportError as exc:
            error = f"{type(exc).__name__}: {exc}"
    failure: Mapping[str, Any] | None = None
    try:
        loaded = json.loads(rr.failure_path(cfg, day).read_text(encoding="utf-8"))
    except FileNotFoundError:
        loaded = None
    except (OSError, ValueError) as exc:
        logger.warning("研究失败收据不可读，按存在失败处理: %r", exc)
        loaded = {"biz_date": day.isoformat(), "reason": f"失败收据不可读: {exc}"}
    if isinstance(loaded, Mapping):
        failure = loaded
    return report, error, failure


def _bc_dir(data_dir: Any) -> Any:
    from pathlib import Path

    from my_trader_pkg.intel.config import IntelConfig

    return IntelConfig(data_dir=Path(data_dir)).bc_dir


def evaluate_bc_research(
    now: datetime,
    manifest: Mapping[str, Mapping[str, Any]],
    *,
    is_trading_day: Callable[[date], bool],
    report: Mapping[str, Any] | None,
    report_error: str = "",
    failure: Mapping[str, Any] | None = None,
    slot_rows: Iterable[tuple[str, str, str, str]] = (),
) -> tuple[PoolDeadline, PoolVerdict] | None:
    """研究批「当日报告存在且不是失败收据」判据；未到截止 / 非交易日 / 无排程返回 None。"""
    spec = bc_research_spec(manifest)
    today = now.date()
    if spec is None or now.time() < spec.deadline:
        return None
    try:
        trading = is_trading_day(today)
    except (ValueError, LookupError, OSError, RuntimeError) as exc:
        # 日历不可得 ≠ 无需判定：给出显式不可判（error 相，P1），不静默放行。
        logger.warning("研究批判据日历不可得: %r", exc)
        error = f"交易日历不可得 {type(exc).__name__}: {exc}"
        return spec, PoolVerdict(spec.label, today, None, 1, error)
    if not trading or not scheduled_on(manifest.get(spec.task), today):
        return None
    iso = today.isoformat()
    report_day = str((report or {}).get("biz_date") or "")
    fail_day = str((failure or {}).get("biz_date") or "")
    # 收据晚于报告 = 最近一次运行失败；报告晚于收据 = 重试已救回。
    failed_later = fail_day == iso and str((failure or {}).get("written_at") or "") > str(
        (report or {}).get("generated_at") or ""
    )
    if report is not None and report_day == iso and not failed_later:
        if report.get("degraded") is True:
            reasons = tuple(
                str(item) for item in (report.get("research_status"), report.get("reason")) if item
            )
            return spec, PoolVerdict(spec.label, today, 0, 1, "", DEGRADED_PHASE, reasons)
        return spec, PoolVerdict(spec.label, today, 1, 1)
    slots: dict[str, list[tuple[str, str]]] = {}
    for task, slot, status, _detail in slot_rows:
        slots.setdefault(task, []).append((slot, status))
    phase = _classify_unmet(spec, 0, now, manifest, slots)
    if phase in DEFERRED_PHASES:
        return spec, PoolVerdict(spec.label, today, 0, 1, "", phase)
    if report_error:
        return spec, PoolVerdict(spec.label, today, None, 1, report_error)
    if fail_day == iso:
        reason = str((failure or {}).get("reason") or "")
        return spec, PoolVerdict(spec.label, today, 0, 1, "", FAILED_PHASE, (reason,))
    return spec, PoolVerdict(spec.label, today, 0, 1, "", "missing")


def root_cause_chain(
    chain: Iterable[str],
    slot_rows: Iterable[tuple[str, str, str, str]],
    *,
    physical: Mapping[str, str],
    publication: str,
) -> str:
    """根因链正文：每个任务的当日最新槽位状态 + 物理启用态，再附发布收据业务日。"""
    latest: dict[str, tuple[str, str, str]] = {}
    for task, slot, status, detail in slot_rows:
        if task not in latest or slot > latest[task][0]:
            latest[task] = (slot, status, detail)
    parts = []
    for task in chain:
        short = task.removeprefix("mynautilustrader_intel_")
        if task in latest:
            slot, status, detail = latest[task]
            state = f"{status}@{slot[11:16]}" + (f"({detail[:60]})" if detail else "")
        else:
            state = "无槽位(派发器未记账/停摆?)"
        parts.append(f"{short}={state}/{physical.get(task, '物理态未知')}")
    return "上游槽位: " + "; ".join(parts) + f" | 发布收据: {publication}"
