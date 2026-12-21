"""SCH-07：交易日北京时间业务窗口内，计划任务注册与安装默认拒绝。

注册事务会停派发器、禁用并围栏全部业务叶子；落在晨间主链（06:30–09:35，含 09:25 竞价
一次产物）或盘后池链窗口内会直接打断当日出池（2026-11-17 22:07、11-23 17:42 现场注册围栏
均落在盘后窗口；2026-12-03 08:41–09:26 的安装/注册事务则直接导致主链 6 槽 missed）。
窗口只按北京时间与交易日历判定，与宿主机时区（美东）无关；日历不可得时按交易日处理（fail-closed）。

放行只有两种显式形态，每次放行都在状态根追加一行留痕：
- 发行安装入口 ``register_customer_tasks.py --force-in-window``；
- 其余注册脚本（经 ``run_with_refresh``）统一读 ``MT_REGISTRATION_FORCE_IN_WINDOW=<理由≥20字>``，
  与 ``L3_RISK_ACCEPTED`` / ``MUTMUT_RISK_ACCEPTED`` 同一「显式风险接受」惯例；理由不足即不放行。
注销/卸载（``--unregister`` / ``--uninstall``）属显式停机，不受窗口限制。

覆盖安装/修复在替换首个程序文件之前经 ``register_customer_tasks.py --upgrade-preflight``
调用 :func:`admit_program_replacement`：与注册共用本窗口与同一放行留痕，另要求无活动业务批；
显式放行只豁免时段，不授权安装终止在跑的交易批。

A-02（R13，2026-12-03 用户裁决）：安装禁装时段在注册窗口上收紧为交易日 15:30–21:30
（:data:`UPGRADE_WINDOWS`，注册窗口本身不变）；另核「调度账本有活动调用」（与注册围栏同一
判据 ``active_claims_read_only``）、「``[now, now + 安装预算]`` 内有到点排程槽」与「补跑窗口
未关且派发器仍会认领的槽」，任一成立即「注册忙」，显式放行不豁免这些；放行尝试补写结果行。

安装批槽守卫补报（2026-12-04 合并 #11697，按 R13 原文裁决）：账本在途以注册围栏判据为准，
完整判定全部任务（含 run_batch），命中返回 5，任何开关都不豁免——守卫判活更宽（runner 已退出、
unknown 有 finished_at、原生 submitted 无 started_at 均放行），而账本规定旧形状 runner 退出只记
UNKNOWN、不得据此认定结束，故不能替围栏放行。安装批槽守卫
（``scripts/install_batch_guard_evidence.py``）经 :class:`ActiveBatchProbe` 注入（包不反向导入
scripts），只补报围栏与其余各项都未命中时的活跃批槽，返回 :data:`EXIT_ACTIVE_BATCH`（7，与安装
前置脚本同码）；``allow_active_batch``（``-AllowActiveBatch``）只豁免这部分 7，窗口放行不豁免它。
窗口放行生效时（禁装时段内经 ``--force-in-window`` / :data:`FORCE_ENV` 放行），
按 R13 原文从严（R13 建议裁决已由用户采纳）：强制放行不豁免这两项（「临近到点槽」与
「账本有在跑槽」），``allow_active_batch`` 也不再豁免这部分 7。
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tomllib
from time import monotonic
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from logging import Logger
from subprocess import CompletedProcess, SubprocessError
from threading import Event

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.env_utils import env_str_raw

#: 交易日北京时间业务窗口（左闭右开）。
#:
#: - 晨间主链窗口 06:30–09:35：preopen_brief 06:41、preopen 07:00、gate0910 08:10、
#:   st_core 08:30、intel_auction 09:14、preauction 09:15、auction_full 09:24、
#:   auction_pipeline/call_auction 09:25、paper_portfolio 09:30。主链池是**同交易日
#:   09:25–09:30 一次性产物**（竞价快照不可重放），窗口内安装/注册会让当日主链永久
#:   无池：2026-12-03 现场 08:41–10:00 安装替换 + 09:14–09:26 注册/提交锁停摆，
#:   直接造成 preopen/preauction/auction_full/auction_pipeline/call_auction 等 6 槽 missed。
#:   旧值 (08:20,08:35) 只覆盖 st_core，漏掉整条晨间竞价链（SCH2-03）。
#:   09:35 之后到 15:30 仍可安装/注册，不改变「非交易时段可维护」的既有能力。
#: - 盘后池链窗口 15:30–19:35。
BUSINESS_WINDOWS: tuple[tuple[time, time], ...] = (
    (time(6, 30), time(9, 35)),
    (time(15, 30), time(19, 35)),
)
#: 安装替换禁装时段（R13）：在注册窗口上收紧，盘后段延至 21:30（覆盖 bc_scan_retry 20:16
#: 及其 21:18 业务截止）；只用于 :func:`admit_program_replacement`，注册窗口不变。
UPGRADE_WINDOWS: tuple[tuple[time, time], ...] = (
    BUSINESS_WINDOWS[0],
    (BUSINESS_WINDOWS[1][0], time(21, 30)),
)
#: 安装预算：``msiexec /famus`` 预计 15–25 分钟（windows_installer.md §9 实测 17m53s），取 30 分钟。
UPGRADE_INSTALL_BUDGET = timedelta(minutes=30)
#: 调度账本与注册收据（相对状态根）；与 project_schedule 同一落点。
_SCHEDULE_LEDGER = Path("data") / "project_schedule.sqlite"
FORCE_FLAG = "--force-in-window"
FORCE_ENV = "MT_REGISTRATION_FORCE_IN_WINDOW"
FORCE_ENV_MIN_REASON = 20
#: 注销/卸载入口的 CLI 开关；这类动作只撤任务，不受业务窗口限制。
UNREGISTER_FLAGS = frozenset({"--unregister", "--uninstall"})
OVERRIDE_LOG_NAME = "registration_window_overrides.jsonl"
#: 窗口内拒绝的统一退出码；与注册入口既有 0/1/2/3 区分。
EXIT_IN_BUSINESS_WINDOW = 4
EXIT_REGISTRATION_BUSY = 5
#: 安装替换前置读不到可核的业务任务活动事实（失败闭合）。
EXIT_ACTIVITY_UNVERIFIABLE = 6
#: run_batch 活跃批槽（安装批槽守卫判据）；与 ``preinstall_clean_app_for_msi.ps1`` 守卫阻断同码。
EXIT_ACTIVE_BATCH = 7
UPGRADE_REPLACEMENT_ACTION = "安装替换程序文件"
REGISTRATION_INTENT_PREFIX = "registration-intent:"
REGISTRATION_INTENT_FLAG = "--launcher-registration-intent"
REGISTRATION_RETRY_BUDGET_S = 6 * 60 * 60
_CALENDAR_ERRORS = (ImportError, LookupError, OSError, RuntimeError, TypeError, ValueError)


class RegistrationWindowRefused(RuntimeError):
    """业务窗口内未显式放行（或放行留痕失败）的注册/安装。"""


class RegistrationBusy(RuntimeError):
    """注册事务尚未动手，等待活动任务或提交者交出围栏。"""


class UpgradeReplacementDeferred(RuntimeError):
    """安装替换前置未放行；``exit_code`` 区分窗口、活动批与活动事实不可核。"""

    def __init__(self, exit_code: int, message: str) -> None:
        super().__init__(message)
        self.exit_code = exit_code


class RegistrationIntentCancelled(RuntimeError):
    """旧请求、登记身份或允许自动变更的现场状态已失效。"""


@dataclass(frozen=True)
class ActiveBatchReport:
    """安装批槽守卫的判定：``active`` 为在飞 run_batch 批槽的人读描述（只作补报）。"""

    active: tuple[str, ...]


#: 注入的守卫判据：``判定时刻 → ActiveBatchReport``；不可核即抛错（按 6 拒绝）。
ActiveBatchProbe = Callable[[datetime], ActiveBatchReport]


@dataclass(frozen=True)
class WindowHit:
    window: str
    observed_at: datetime
    calendar_basis: str
    #: 显式放行时已写入的留痕行（供安装前置补写结果行）；不参与相等比较。
    override: dict[str, Any] | None = field(default=None, compare=False)


@dataclass
class _Override:
    source: str
    reason: str
    recorded: bool = False
    record: dict[str, Any] | None = None


#: 显式放行作用域；同一作用域只留痕一行。
_FORCE: ContextVar[_Override | None] = ContextVar("registration_window_force", default=None)


def _trading_day(day: date) -> bool:
    from my_trader_pkg.market.trading_session import is_trading_day

    # is_trading_day 在日历降级时返回 True：对注册守卫而言即「按交易日拒绝」。
    return is_trading_day(day)


def business_window_hit(
    now: datetime,
    *,
    trading_day: Callable[[date], bool] = _trading_day,
    windows: tuple[tuple[time, time], ...] = BUSINESS_WINDOWS,
) -> WindowHit | None:
    """``now`` 落在交易日业务窗口内则返回命中信息；时刻不在窗口内不读日历。"""
    if now.tzinfo is None:
        raise ValueError("业务窗口判定时刻必须带时区")
    local = now.astimezone(CN_TZ)
    clock = local.time().replace(tzinfo=None)
    window = next(
        (f"{start:%H:%M}-{end:%H:%M}" for start, end in windows if start <= clock < end),
        None,
    )
    if window is None:
        return None
    try:
        if not trading_day(local.date()):
            return None
        basis = "trading_day"
    except _CALENDAR_ERRORS as exc:
        basis = f"calendar_unavailable: {type(exc).__name__}: {exc}"
    return WindowHit(window, local, basis)


def env_force_reason() -> str | None:
    """``MT_REGISTRATION_FORCE_IN_WINDOW`` 的放行理由；不足 20 字视为未放行。"""
    reason = env_str_raw(FORCE_ENV).strip()
    return reason if len(reason) >= FORCE_ENV_MIN_REASON else None


def registration_retry_delay(exit_code: int) -> float:
    """窗口拒绝时等到窗口末尾，围栏忙时留出任务自然退出的时间。"""
    if exit_code == EXIT_IN_BUSINESS_WINDOW:
        local = now_cn()
        for start, end in BUSINESS_WINDOWS:
            if start <= local.time() < end:
                return (
                    datetime.combine(local.date(), end, tzinfo=CN_TZ) - local
                ).total_seconds() + 1
    return 60.0


def registration_retry_intent(output: str) -> str | None:
    intents = [
        line.removeprefix(REGISTRATION_INTENT_PREFIX)
        for line in output.splitlines()
        if line.startswith(REGISTRATION_INTENT_PREFIX)
    ]
    if len(intents) != 1:
        return None
    intent = intents[0]
    return intent if len(intent) == 64 and all(c in "0123456789abcdef" for c in intent) else None


def run_registration_retry(
    attempt: Callable[[str | None], CompletedProcess[str]], shutdown: Event, log: Logger
) -> None:
    """仅对未触及注册事务的窗口拒绝和忙态续办，直到终端关停或尝试到期。"""
    intent = None
    deadline = monotonic() + REGISTRATION_RETRY_BUDGET_S
    while not shutdown.is_set() and monotonic() < deadline:
        result = attempt(intent)
        output = (result.stdout or "").strip()
        if result.returncode == 0:
            log.info("[任务注册] %s", output.splitlines()[-1] if output else "完成")
            return
        if result.returncode == 3:
            log.info("[任务注册] 非安装态（开发机），跳过")
            return
        detail = ((result.stderr or "").strip() or output)[:500]
        log.warning("[任务注册] 退出码 %s：%s", result.returncode, detail)
        if result.returncode not in {EXIT_IN_BUSINESS_WINDOW, EXIT_REGISTRATION_BUSY}:
            return
        token = registration_retry_intent(output)
        if token is None or (intent is not None and intent != token):
            log.warning("[任务注册] 续办身份不可核，取消本次自动注册")
            return
        intent = token
        delay = registration_retry_delay(result.returncode)
        if monotonic() + delay >= deadline:
            log.warning("[任务注册] 本次续办等待已达上限，请在下次启动时核对")
            return
        if shutdown.wait(delay):
            return


def invocation_is_unregister(argv: Sequence[str] | None = None) -> bool:
    """本进程是否以注销/卸载开关启动（缺省读 ``sys.argv[1:]``）。"""
    return bool(UNREGISTER_FLAGS & set(sys.argv[1:] if argv is None else argv))


@contextmanager
def force_in_window(
    enabled: bool = True, *, source: str = FORCE_FLAG, reason: str = ""
) -> Iterator[None]:
    """在作用域内显式放行业务窗口；``enabled=False`` 等同未放行。"""
    token = _FORCE.set(_Override(source, reason) if enabled else None)
    try:
        yield
    finally:
        _FORCE.reset(token)


def require_outside_business_window(
    state: Path,
    *,
    action: str,
    now: datetime | None = None,
    trading_day: Callable[[date], bool] = _trading_day,
    allow_override: bool = True,
    windows: tuple[tuple[time, time], ...] = BUSINESS_WINDOWS,
) -> WindowHit | None:
    """窗口外返回 None；窗口内未放行即拒绝，已放行则留痕后返回命中信息。"""
    hit = business_window_hit(
        now if now is not None else now_cn(), trading_day=trading_day, windows=windows
    )
    if hit is None:
        return None
    force = _FORCE.get() if allow_override else None
    if force is None and allow_override:
        env_reason = env_force_reason()
        if env_reason is not None:
            force = _Override(FORCE_ENV, env_reason)
    if force is None:
        raise RegistrationWindowRefused(
            f"交易日北京时间 {hit.window} 是池链业务窗口（当前 "
            f"{hit.observed_at:%Y-%m-%d %H:%M:%S}，日历依据 {hit.calendar_basis}）；"
            f"{action}会停派发器并围栏业务叶子，默认拒绝。请在窗口外重跑；"
            f"确需窗口内执行时，发行安装入口加 {FORCE_FLAG}，其余注册脚本设 "
            f"{FORCE_ENV}=<理由≥{FORCE_ENV_MIN_REASON}字>（均会留痕）。"
        )
    if not force.recorded:
        record = {
            "observed_at": hit.observed_at.isoformat(),
            "window": hit.window,
            "calendar_basis": hit.calendar_basis,
            "action": action,
            "flag": force.source,
            "reason": force.reason,
            "pid": os.getpid(),
            "argv": sys.argv[1:],
        }
        log = state / OVERRIDE_LOG_NAME
        try:
            state.mkdir(parents=True, exist_ok=True)
            with log.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
        except OSError as exc:
            raise RegistrationWindowRefused(f"窗口内放行留痕写入失败，拒绝执行: {exc}") from exc
        force.recorded = True
        force.record = record
        print(
            f"[注册窗口] 警告：{hit.window} 业务窗口内按 {force.source} 放行{action}，留痕 {log}",
            file=sys.stderr,
        )
    return replace(hit, override=force.record) if force.record is not None else hit


def _load_schedule_manifest() -> Mapping[str, Mapping[str, Any]]:
    """本包随附的排程清单（与 ``project_schedule.validate_invocation_start`` 同一落点）。"""
    path = Path(__file__).resolve().parents[2] / "configs" / "scheduled_tasks.toml"
    tasks = tomllib.loads(path.read_text(encoding="utf-8"))["tasks"]
    if not isinstance(tasks, dict):
        raise ValueError("排程清单 tasks 不是表")
    return tasks


def _read_registration_receipt(state: Path) -> Mapping[str, Any] | None:
    """调度注册收据；缺失返回 None，存在但不可解析或 ``tasks`` 非字符串列表即抛错。"""
    from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT

    path = state / REGISTRATION_RECEIPT
    if not path.exists():
        return None
    receipt = json.loads(path.read_text(encoding="utf-8"))
    names = receipt.get("tasks") if isinstance(receipt, dict) else None
    if not isinstance(names, list) or any(not isinstance(name, str) for name in names):
        raise ValueError(f"调度注册收据 tasks 不可核: {path}")
    return receipt


def scheduled_task_scope(
    manifest: Mapping[str, Mapping[str, Any]], receipt: Mapping[str, Any] | None
) -> dict[str, Mapping[str, Any]]:
    """临近/补跑判定的任务面：有收据只算已注册任务；无收据时排除 ``edition = "dev"``。

    客户机不注册 dev 任务，把它们计入会让客户机被不存在的槽挡住安装。
    """
    if receipt is not None:
        registered = set(receipt["tasks"])
        return {name: spec for name, spec in manifest.items() if name in registered}
    return {name: spec for name, spec in manifest.items() if spec.get("edition") != "dev"}


def upcoming_schedule_slots(
    tasks: Mapping[str, Mapping[str, Any]], now: datetime, budget: timedelta
) -> list[str]:
    """``[now, now + budget]`` 内到点的排程槽（``任务@HH:MM``）；槽判定复用派发器 ``due_slot``。

    分钟巡检类（``type = "minute"``）每 1–30 分钟必到点，计入即永不可装，不在此列；
    日历只经 ``due_slot`` 既有口径（节假日按排程日保守计入）。
    """
    from my_trader_pkg.common.project_schedule import due_slot, task_schedules

    local = now.astimezone(CN_TZ)
    first = local.replace(second=0, microsecond=0)
    minutes = int((local + budget - first).total_seconds() // 60)
    hits: list[str] = []
    for name, task in tasks.items():
        if not isinstance(task, Mapping) or task.get("type") == "minute":
            continue
        for schedule in task_schedules(task):
            probe = next(
                (
                    first + timedelta(minutes=step)
                    for step in range(minutes + 1)
                    if due_slot(schedule, first + timedelta(minutes=step))
                ),
                None,
            )
            if probe is not None:
                hits.append(f"{name}@{probe:%H:%M}")
                break
    return sorted(hits)


#: 派发器仍会重新认领的账本状态（``dispatch_due`` 对其余已存在行一律跳过）。
_RECLAIMABLE_STATUSES = frozenset({"waiting", "blocked"})


def catchup_open_slots(
    tasks: Mapping[str, Mapping[str, Any]], now: datetime, state: Path
) -> list[str]:
    """已到点、补跑窗口仍开着且派发器仍会认领的槽（``任务@HH:MM<截止>``）。

    口径复用派发器：``slot_window`` 给出当前槽与最晚启动点 ``deadline``；账本无行或行为
    waiting/blocked 时，``dispatch_due`` 会在截止前反复尝试认领（``project_schedule``
    的 ``existing[0] not in {"waiting", "blocked"}`` 分支），安装期间随时可能被派发后杀掉。
    """
    from my_trader_pkg.common.project_schedule import SlotLedger, slot_window, task_schedules

    local = now.astimezone(CN_TZ)
    path = state / _SCHEDULE_LEDGER
    rows = (
        {
            (task, slot): status
            for task, slot, status, _detail in SlotLedger.day_rows_read_only(
                path, tuple(tasks), local.date()
            )
        }
        if path.is_file()
        else {}
    )
    hits: list[str] = []
    for name, task in tasks.items():
        if not isinstance(task, Mapping) or task.get("type") == "minute":
            continue
        for schedule in task_schedules(task):
            window = slot_window(schedule, local)
            if window is None or local >= window.deadline:
                continue
            status = rows.get((name, window.slot))
            if status is None or status in _RECLAIMABLE_STATUSES:
                hits.append(
                    f"{name}@{window.scheduled:%H:%M}"
                    f"（{status or '未落账'}，补跑截止 {window.deadline:%H:%M:%S}）"
                )
    return sorted(hits)


def active_ledger_slots(
    state: Path,
    day: date,
    *,
    names: Iterable[str],
    installed: bool = False,
) -> list[str]:
    """调度账本活动调用（只读）：与注册围栏同一判据，不另写 SQL。

    直接调用 ``active_claims_read_only(registration=True, guard_missing_wrappers=True)``：
    含跨业务日仍未证死的非终态槽与未决 Windows 请求。账本缺失时，有注册收据或调用方声明
    「已安装」即不可核（抛错，fail-closed）；二者皆无（新机首装）视为无活动调用。
    """
    from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT
    from my_trader_pkg.common.project_schedule_rpc import active_claims_read_only

    path = state / _SCHEDULE_LEDGER
    if not path.exists():
        if installed or (state / REGISTRATION_RECEIPT).exists():
            raise RuntimeError(
                f"本产品已安装或已有调度注册收据，但调度账本缺失（状态根疑似找错）: {path}"
            )
        return []
    if not path.is_file():
        raise RuntimeError(f"调度账本不是普通文件: {path}")
    claims = active_claims_read_only(
        path, names, registration=True, guard_missing_wrappers=True, today=day
    )
    return [f"{item.get('task')}@{item.get('slot')}={item.get('status')}" for item in claims]


def _record_admission_result(
    hit: WindowHit | None, state: Path, result: str, *, strict: bool
) -> None:
    """显式放行的尝试补写结果行（放行 / 被何项拦下），避免被拦的尝试被误读成真装了。"""
    if hit is None or hit.override is None:
        return
    record = {**hit.override, "result": result}
    try:
        with (state / OVERRIDE_LOG_NAME).open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    except OSError as exc:
        if strict:
            raise UpgradeReplacementDeferred(
                EXIT_IN_BUSINESS_WINDOW, f"窗口内放行结果留痕写入失败，拒绝执行: {exc}"
            ) from exc
        print(f"[注册窗口] 警告：放行结果留痕写入失败（本次已拒绝）: {exc}", file=sys.stderr)


def _require_no_business_activity(
    state: Path,
    *,
    running_tasks: Callable[[], object],
    moment: datetime,
    tasks: Mapping[str, Mapping[str, Any]] | None,
    budget: timedelta,
    installed: bool,
    active_batches: ActiveBatchProbe | None,
    allow_active_batch: bool,
    window_forced: bool,
) -> None:
    try:
        business = running_tasks()
    except (OSError, RuntimeError, ValueError, KeyError, SubprocessError) as exc:
        raise UpgradeReplacementDeferred(
            EXIT_ACTIVITY_UNVERIFIABLE, f"业务任务活动事实不可核，拒绝替换程序文件：{exc}"
        ) from exc
    if not isinstance(business, list) or any(
        not isinstance(name, str) or not name for name in business
    ):
        raise UpgradeReplacementDeferred(
            EXIT_ACTIVITY_UNVERIFIABLE,
            f"业务任务活动事实不可核，拒绝替换程序文件：返回格式非法 {business!r:.200}",
        )
    if business:
        raise UpgradeReplacementDeferred(
            EXIT_REGISTRATION_BUSY,
            "等待业务任务自然退出（安装不终止交易批）：" + "、".join(business),
        )
    try:
        manifest = _load_schedule_manifest() if tasks is None else tasks
        receipt = _read_registration_receipt(state)
        scope = scheduled_task_scope(manifest, receipt)
        # 与注册围栏（project_schedule_control）逐项同一任务名单：只传收据登记的包装任务。
        # 原生任务的槽行会长期停在 submitted，围栏按设计不看；传全清单会让安装恒判忙。
        wrappers = receipt.get("wrapper_arguments", {}) if receipt is not None else {}
        if not isinstance(wrappers, dict):
            raise ValueError("调度注册收据 wrapper_arguments 不可核")
        batches = active_batches(moment) if active_batches is not None else ActiveBatchReport(())
        if not isinstance(batches, ActiveBatchReport):
            raise TypeError(f"活跃批槽判据返回格式非法 {batches!r:.200}")
        ledger = active_ledger_slots(
            state, moment.astimezone(CN_TZ).date(), names=wrappers, installed=installed
        )
        upcoming = upcoming_schedule_slots(scope, moment, budget)
        catchup = catchup_open_slots(scope, moment, state)
    except (*_CALENDAR_ERRORS, sqlite3.Error) as exc:
        raise UpgradeReplacementDeferred(
            EXIT_ACTIVITY_UNVERIFIABLE,
            f"调度账本或排程清单不可核，拒绝替换程序文件：{type(exc).__name__}: {exc}",
        ) from exc
    # 围栏与临近/补跑各项（5）先判，任何开关都不豁免；守卫只补报其余都未命中时的活跃批槽（7）。
    if ledger:
        raise UpgradeReplacementDeferred(
            EXIT_REGISTRATION_BUSY,
            "调度账本仍有活动调用（注册围栏同一判据；显式放行与 -AllowActiveBatch 均不豁免）："
            + "、".join(ledger),
        )
    if upcoming or catchup:
        raise UpgradeReplacementDeferred(
            EXIT_REGISTRATION_BUSY,
            f"安装预算 {int(budget.total_seconds() // 60)} 分钟内有排程槽到点或补跑窗口未关"
            "（显式放行与 -AllowActiveBatch 均不豁免）：" + "、".join([*upcoming, *catchup]),
        )
    # R13：窗口放行生效时从严，-AllowActiveBatch 也不豁免守卫补报的 7（两个开关不得叠加放过在跑槽）。
    if batches.active and window_forced:
        raise UpgradeReplacementDeferred(
            EXIT_ACTIVE_BATCH,
            "安装批槽守卫补报 run_batch 批在跑/已认领未结清（围栏未命中；禁装时段内已按窗口放行，"
            "此时 -AllowActiveBatch 不豁免，请等批结束）：" + "、".join(batches.active),
        )
    if batches.active and not allow_active_batch:
        raise UpgradeReplacementDeferred(
            EXIT_ACTIVE_BATCH,
            "安装批槽守卫补报 run_batch 批在跑/已认领未结清（围栏未命中；窗口放行不豁免，"
            "非禁装时段确认风险后可显式 -AllowActiveBatch）：" + "、".join(batches.active),
        )
    if batches.active:
        print(
            "[升级前置] 警告：按 -AllowActiveBatch 显式强制，放过守卫补报的 run_batch 活跃批槽"
            "（装完由 install_batch_guard --post-install 补跑）：" + "、".join(batches.active),
            file=sys.stderr,
        )


def admit_program_replacement(
    state: Path,
    *,
    running_tasks: Callable[[], object],
    now: datetime | None = None,
    trading_day: Callable[[date], bool] = _trading_day,
    tasks: Mapping[str, Mapping[str, Any]] | None = None,
    budget: timedelta = UPGRADE_INSTALL_BUDGET,
    installed: bool = False,
    active_batches: ActiveBatchProbe | None = None,
    allow_active_batch: bool = False,
) -> WindowHit | None:
    """首个程序文件替换前的放行判定：禁装时段外（或显式放行已留痕）且无活动/临近业务批。

    窗口先判，窗口拒绝不读活动事实；活动事实查询失败或格式不可核即拒绝。
    Windows 任务态之外另核调度账本活动调用、安装预算内到点槽与补跑窗口未关的槽，显式放行
    不豁免这些。``installed=True``（安装前置脚本声明本产品已安装）时，缺收据且缺账本按不可核
    拒绝。不停止、不禁用任何任务：活动批只等自然退出。``tasks`` 缺省读本包排程清单。
    ``active_batches`` 为安装批槽守卫判据，只在围栏与其余各项都未命中时补报（7），仅
    ``allow_active_batch`` 可豁免这部分，且仅在窗口放行未生效时（``hit`` 为 None）；围栏判据
    完整保留，命中返回 5，任何开关都不豁免。
    """
    moment = now if now is not None else now_cn()
    try:
        hit = require_outside_business_window(
            state,
            action=UPGRADE_REPLACEMENT_ACTION,
            now=moment,
            trading_day=trading_day,
            windows=UPGRADE_WINDOWS,
        )
    except RegistrationWindowRefused as exc:
        raise UpgradeReplacementDeferred(EXIT_IN_BUSINESS_WINDOW, str(exc)) from exc
    try:
        _require_no_business_activity(
            state,
            running_tasks=running_tasks,
            moment=moment,
            tasks=tasks,
            budget=budget,
            installed=installed,
            active_batches=active_batches,
            allow_active_batch=allow_active_batch,
            window_forced=hit is not None,
        )
    except UpgradeReplacementDeferred as exc:
        _record_admission_result(
            hit, state, f"refused:{exc.exit_code}: {str(exc)[:300]}", strict=False
        )
        raise
    _record_admission_result(hit, state, "admitted", strict=True)
    return hit
