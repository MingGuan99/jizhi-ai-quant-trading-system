"""财务续办的同日许可与槽位核验。

UP-N10：原主批在首版前失败或超时、同日尚无任何首版时，同一续办任务改发
``component="first_publication"`` 许可，只补首版，不做财务。
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.project_schedule import (
    MARKET_COMPONENT_KEY,
    MARKET_PRIMARY,
    MARKET_RETRY,
    MARKET_TERMINAL_KEY,
    REGISTRATION_RECEIPT,
    DispatchGate,
    ExecutionProof,
    SlotLedger,
    SlotWindow,
    retry_takeover_of,
    slot_window,
    unclaimed_missed_detail,
)
from my_trader_pkg.common import tz_utils
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.lakehouse_market import (
    daily_market_inputs,
    daily_market_reference_from_state,
)

from .caller import PUBLICATION_RECEIPT, iter_authorized_publications
from .pack import MarketInputPack, canonical_json_bytes
from .phase_proof import _instant, _terminal_heartbeat_identity, prove_market_sync_phases

logger = logging.getLogger(__name__)

_IDENTITY = ("task_id", "slot", "registration_id", "invocation_id", "started_at", "runner_pid")
FIRST_PUBLICATION = "first_publication"
_EVIDENCE_ERRORS = (
    AttributeError,
    KeyError,
    OSError,
    OverflowError,
    RuntimeError,
    TypeError,
    ValueError,
    sqlite3.Error,
)


def _bound_daily(state: Path, receipt: Mapping[str, Any]) -> Path:
    runtime = receipt["runtime_env"]
    task_state = Path(runtime["MT_TASK_STATE_ROOT"])
    daily = Path(runtime["MT_LAKEHOUSE_DAILY_STATE_DIR"])
    intel = Path(runtime["MT_INTEL_DATA_DIR"])
    if (
        receipt.get("registration_state") != "committed"
        or not task_state.is_absolute()
        or not daily.is_absolute()
        or not intel.is_absolute()
        or task_state.resolve() != state.resolve()
    ):
        raise ValueError("财务续办缺同一已提交状态根")
    return daily


def _no_same_day_publication(daily: Path, day: date) -> bool:
    """切换收据缺失或业务日早于本日 ⇒ 切换收据未记同日首版。

    这不证明同日没有失败尝试：前一日有效收据在位时，同日发布失败只写 attempt 文件、
    不覆盖切换收据；原主批是否尝试过发布另由 ``phase_proof`` 扫 attempt 与心跳判定。
    """
    try:
        raw = (daily / PUBLICATION_RECEIPT).read_bytes()
    except FileNotFoundError:
        return True
    receipt = json.loads(raw)
    if not isinstance(receipt, dict):
        raise ValueError("当前行情发布收据结构非法")
    return date.fromisoformat(receipt["business_day"]) < day


_EXIT_STATES = frozenset({"completed", "failed"})


def _market_exit_origin(
    rows: tuple[tuple[str, str, str, str], ...],
    retry_runtime: Mapping[str, Any] | None = None,
) -> tuple[str, str, str, str] | None:
    """返回可核的原主批退出行；无唯一可核退出时返回 None（调用方保持等待）。

    主槽自身已 completed/failed 时只认主槽。主槽是「首次认领前即 missed」时（SCH-N04），
    只认同日唯一一条已终态的重试槽行，且其接手凭据 ``takeover_of`` 与主槽原行逐字相等
    （同槽、同基座文本）；``retry_runtime`` 给出时还须重试槽合同本身授权接手。
    主槽可能认领过的 missed、异日凭据、缺凭据或多条重试行一律不接手。
    """
    origins = [row for row in rows if row[0] == MARKET_PRIMARY]
    if len(origins) != 1:
        return None
    primary = origins[0]
    if primary[2] in _EXIT_STATES:
        return primary
    retries = [row for row in rows if row[0] == MARKET_RETRY]
    base = unclaimed_missed_detail(primary[3]) if primary[2] == "missed" else None
    if base is None or len(retries) != 1 or retries[0][2] not in _EXIT_STATES:
        return None
    expected = {"task_id": MARKET_PRIMARY, "slot": primary[1], "status": "missed", "detail": base}
    if retry_runtime is not None and (
        retry_runtime.get("retry_of") != MARKET_PRIMARY
        or retry_takeover_of(MARKET_PRIMARY, retry_runtime, primary[1:]) != expected
    ):
        return None
    try:
        record = json.loads(retries[0][3])
    except json.JSONDecodeError as exc:
        # 记录不可解析 ⇒ 无法核对接手凭据，按「没有可核退出」处理，调用方继续等待。
        logger.debug("[市场续办] 重试槽记录不可解析，不认作有效接手: %s", exc)
        record = None
    if not isinstance(record, dict) or record.get("takeover_of") != expected:
        return None
    return retries[0]


def _never_executed(row: tuple[str, str, str, str], registration_id: str, day: date) -> bool:
    name, slot, status, raw = row
    if _instant(slot).date() != day or status not in {"blocked", "missed"}:
        return False
    if status == "missed" and unclaimed_missed_detail(raw) is not None:
        # dispatch_due 在首次认领前记录的两种错过 (含并入等待原因的形态)。
        # 保留原始记录，不补写调用。
        return True
    try:
        record: Any = json.loads(raw)
    except json.JSONDecodeError:
        record = None
    if not isinstance(record, dict):
        return False
    evidence = record.get("input_evidence", {})
    if (
        (record.get("task_id"), record.get("slot"), record.get("registration_id"))
        != (name, slot, registration_id)
        or not record.get("invocation_id")
        or record.get("not_started") is not True
        or record.get("submission_pending")
        or not isinstance(evidence, Mapping)
        or MARKET_COMPONENT_KEY in evidence
        or {"previous_attempts", "recovery_authorization", "execution_error", "orphaned_runner"}
        & record.keys()
    ):
        return False
    if "started_at" not in record:
        return record.get("tree_evidence") is None
    # 旧 runner 在 running 后才签发许可；只承认它的明确未发子进程终态。
    return (
        record.get("tree_evidence") == {"status": "NOT_STARTED"}
        and record.get("completion_status") == status
        and record.get("returncode") == (124 if status == "missed" else 2)
        and _instant(slot) <= _instant(record["started_at"]) <= _instant(record["finished_at"])
        and _instant(record["finished_at"]).date() == day
    )


@dataclass(frozen=True)
class PreparedFinancialResume:
    ledger_path: Path
    related: tuple[str, ...]
    slot_key: tuple[str, str]
    day: date
    rows: tuple[tuple[str, str, str, str], ...]
    approved_daily: Mapping[str, Any]
    pending: Mapping[str, Any]
    latest_start: datetime
    output_cutoff: datetime
    component: str = "financial"
    daily_state: Path | None = None

    def authorize(self, record: Mapping[str, Any], now: datetime) -> dict[str, Any]:
        """在提交围栏内重验快照，随 running 一次持久化许可。"""
        if _related_rows(
            self.ledger_path, self.related, self.day, self.slot_key
        ) != self.rows or _other_active(
            self.ledger_path, self.related, self.slot_key, business_day=self.day
        ):
            raise ValueError("行情主槽或后继历史在输入核验期间变化")
        if self.component == FIRST_PUBLICATION:
            stage = self.pending["stage_receipt"]
            if hashlib.sha256(Path(stage["path"]).read_bytes()).hexdigest() != stage["sha256"]:
                raise ValueError("原主批日线阶段收据在授权前变化")
            if self.daily_state is None or not _no_same_day_publication(self.daily_state, self.day):
                raise ValueError("授权前已出现同日行情首版")
        else:
            reference = self.approved_daily["publication_receipt"]
            if (
                hashlib.sha256(Path(reference["path"]).read_bytes()).hexdigest()
                != reference["sha256"]
            ):
                raise ValueError("当前行情正式首版在授权前换版")
        started = _instant(record["started_at"])
        primary_exit = self.pending["primary_exit"]
        if (
            (record.get("task_id"), record.get("slot")) != self.slot_key
            or record.get("registration_id") != primary_exit["registration_id"]
            or not record.get("invocation_id")
            or record["invocation_id"] == primary_exit["invocation_id"]
            or not _instant(primary_exit["finished_at"]) <= started == now < self.latest_start
        ):
            raise ValueError("后继身份或剩余运行窗口失配")
        deadline = _instant(record["execution_deadline"])
        permit = {
            "component": self.component,
            "successor": {key: record[key] for key in _IDENTITY},
            "approved_daily": dict(self.approved_daily),
            "pending_component": dict(self.pending),
            "window": {
                "execution_deadline": deadline.isoformat(),
                "authorized_until": min(deadline, self.output_cutoff).isoformat(),
                "latest_budget_start": self.latest_start.isoformat(),
            },
        }
        return {**permit, "permit_id": hashlib.sha256(canonical_json_bytes(permit)).hexdigest()}


def _related_rows(
    ledger: Path, related: tuple[str, ...], day: date, key: tuple[str, str]
) -> tuple[tuple[str, str, str, str], ...]:
    return tuple(
        row for row in SlotLedger.day_rows_read_only(ledger, related, day) if row[:2] != key
    )


def _other_active(
    ledger: Path,
    related: tuple[str, ...],
    key: tuple[str, str],
    *,
    business_day: date,
) -> bool:
    """同源仍有未终态调用时阻断续办。

    旧日 unknown 的解除判据按**调用方声明的业务日**取证，不读宿主 ``now_cn()``：
    宿主时钟回拨时同一旧槽不能被重新当成活动调用（解除判据仍由
    ``prior_day_unknown_released`` 单源裁决，本函数只负责传入业务日）。
    """
    return any(
        row["task"] in related and (row["task"], row["slot"]) != key
        for row in SlotLedger.active_claims_read_only(
            ledger, related, registration=True, today=business_day
        )
    )


def prepare_market_component_resume(
    task_id: str,
    spec: Mapping[str, Any],
    day: date,
    now: datetime,
    *,
    state: Path,
    registration: Mapping[str, Any],
    tasks: Mapping[str, Mapping[str, Any]],
) -> tuple[DispatchGate, PreparedFinancialResume | None]:
    """从注册清单、当日真实账本和正式授权链核对原主批的未启动证明。"""
    try:
        now = as_cn(now)
        runtime = spec["runtime"]
        if (
            task_id in {MARKET_PRIMARY, MARKET_RETRY}
            or MARKET_PRIMARY not in tasks
            or tasks.get(task_id) != spec
            or spec.get("type") != "daily"
            or runtime.get(MARKET_COMPONENT_KEY) != "financial"
            or runtime.get("retry_of") != MARKET_PRIMARY
            or runtime.get("retry_requires_failure")
            or runtime.get("overlap") != "reject"
            or runtime.get("invocation_identity") != "required"
            or runtime.get("calendar_policy") != "strict_trading"
            or runtime.get("entry_kind") != "module"
            or runtime.get("entry") != "my_trader_pkg.intel.run_batch"
            or runtime.get("argv")
            != ["--batch", "market_data_sync", "--market-component", "financial"]
            or now.date() != day
        ):
            raise ValueError("财务补件未登记在本日独立执行入口")
        window = slot_window(spec, now)
        if window is None or window.business_cutoff is None:
            raise ValueError("财务续办缺有效业务输出截止")
        consumer = time.fromisoformat(runtime["market_component_consumer_cutoff"])
        if consumer.tzinfo is not None:
            raise ValueError("财务消费截止须声明北京时间")
        consumer_cutoff = datetime.combine(day, consumer, CN_TZ)
        timeout, grace = runtime["timeout_s"], runtime.get("grace_s", 0)
        if (
            type(timeout) not in (int, float)
            or type(grace) not in (int, float)
            or not math.isfinite(timeout)
            or not math.isfinite(grace)
            or timeout <= 0
            or grace < 0
        ):
            raise ValueError("财务续办缺完整且有限的运行预算")
        daily = _bound_daily(state, registration)
        registration_id = registration["registration_id"]
        components = tuple(
            name for name, item in tasks.items() if MARKET_COMPONENT_KEY in item.get("runtime", {})
        )
        related = (MARKET_PRIMARY, MARKET_RETRY, *components)
        key = (task_id, window.slot)
        ledger = state / "data/project_schedule.sqlite"
        rows = _related_rows(ledger, related, day, key)
        if _other_active(ledger, related, key, business_day=day):
            return DispatchGate("waiting", "行情主槽或同源后继仍有未终态调用"), None
        origin = _market_exit_origin(rows, tasks.get(MARKET_RETRY, {}).get("runtime", {}))
        if origin is None:
            return DispatchGate("waiting", "原行情主批尚无唯一可核退出"), None
        primary = json.loads(origin[3])
        if (
            (primary.get("task_id"), primary.get("slot"), primary.get("completion_status"))
            != origin[:3]
            or primary.get("registration_id") != registration_id
            or SlotLedger.read_only(ledger, origin[0], origin[1]) != origin[2:]
        ):
            raise ValueError("原主批与当前登记或原槽身份失配")
        if any(
            not _never_executed(row, registration_id, day) for row in rows if row[0] in components
        ):
            raise ValueError("同日财务后继已发出或历史未证实从未执行")
        if _no_same_day_publication(daily, day):
            return _prepare_first_publication(
                primary,
                day=day,
                now=now,
                consumer_cutoff=consumer_cutoff,
                window=window,
                budget_s=timeout + grace,
                daily=daily,
                snapshot=(ledger, related, key, rows),
            )
        current = next(iter_authorized_publications(daily, business_day=day))
        phases = prove_market_sync_phases(
            primary,
            business_day=day,
            phase_cutoff=consumer_cutoff,
            observed_at=now,
            publications=(current,),
            current_publication=current,
            heartbeat=primary.get(MARKET_TERMINAL_KEY),
        )
        financial = phases.financial
        if financial is None or financial.state != "pending":
            reason = financial.reason if financial is not None else "缺财务待办证据"
            return DispatchGate("waiting", reason), None
        pack = MarketInputPack.read(
            current[1]["target_path"], expected_sha256=current[1]["new_pack_sha256"]
        )
        cutoff = min(consumer_cutoff, window.business_cutoff, _instant(pack.payload["expires_at"]))
        latest = min(window.entry_deadline, cutoff - timedelta(seconds=timeout + grace))
        if now >= latest:
            return DispatchGate("blocked", "财务补件剩余不足以执行及排空"), None
        prepared = PreparedFinancialResume(
            ledger,
            related,
            key,
            day,
            rows,
            phases.daily.evidence,
            financial.evidence,
            latest,
            cutoff,
        )
        return DispatchGate(
            "ready",
            "同日财务待办与原调用授权已核",
            {"financial_parent_sha256": pack.pack_sha256},
        ), prepared
    except (*_EVIDENCE_ERRORS, StopIteration) as exc:
        return DispatchGate("blocked", f"财务续办证据不可用: {exc}"), None


def _prepare_first_publication(
    primary: Mapping[str, Any],
    *,
    day: date,
    now: datetime,
    consumer_cutoff: datetime,
    window: SlotWindow,
    budget_s: float,
    daily: Path,
    snapshot: tuple[Path, tuple[str, ...], tuple[str, str], tuple[tuple[str, str, str, str], ...]],
) -> tuple[DispatchGate, PreparedFinancialResume | None]:
    """同日无首版时，只在原主批自己导入的日线阶段可核时放行首版续办。"""
    phases = prove_market_sync_phases(
        primary,
        business_day=day,
        phase_cutoff=consumer_cutoff,
        observed_at=now,
        publications=(),
        heartbeat=primary.get(MARKET_TERMINAL_KEY),
        daily_state=daily,
    )
    if phases.daily.state != "pending":
        return DispatchGate("blocked", f"首版续办证据不可用: {phases.daily.reason}"), None
    assert window.business_cutoff is not None
    cutoff = min(consumer_cutoff, window.business_cutoff)
    latest = min(window.entry_deadline, cutoff - timedelta(seconds=budget_s))
    if now >= latest:
        return DispatchGate("blocked", "首版续办剩余不足以执行及排空"), None
    ledger, related, key, rows = snapshot
    evidence = phases.daily.evidence
    prepared = PreparedFinancialResume(
        ledger,
        related,
        key,
        day,
        rows,
        {"business_day": day.isoformat()},
        evidence,
        latest,
        cutoff,
        component=FIRST_PUBLICATION,
        daily_state=daily,
    )
    return DispatchGate(
        "ready",
        "原主批日线已导入、同日首版待续办",
        {"first_publication_stage_sha256": evidence["stage_receipt"]["sha256"]},
    ), prepared


def require_recorded_market_component_resume(
    component: str,
    *,
    task_id: str,
    slot: str,
    invocation_id: str,
    observed_at: datetime,
    window: SlotWindow,
) -> Mapping[str, Any]:
    """业务入口重验 running 许可、原主批终态与当前授权。"""
    state = Path(env_str_raw("MT_TASK_STATE_ROOT"))
    if not state.is_absolute():
        raise ValueError("财务续办缺可信状态根")
    receipt = json.loads((state / REGISTRATION_RECEIPT).read_bytes())
    daily = _bound_daily(state, receipt)
    if (
        Path(env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR")).resolve() != daily.resolve()
        or Path(env_str_raw("MT_INTEL_DATA_DIR")).resolve()
        != Path(receipt["runtime_env"]["MT_INTEL_DATA_DIR"]).resolve()
    ):
        raise ValueError("财务入口环境与登记状态根不一致")
    ledger = state / "data/project_schedule.sqlite"
    row = SlotLedger.read_only(ledger, task_id, slot)
    if row is None or row[0] != "running" or window.business_cutoff is None:
        raise ValueError("财务续办缺当前有效 running 槽")
    record = json.loads(row[1])
    permit = record["input_evidence"][MARKET_COMPONENT_KEY]
    payload = {key: value for key, value in permit.items() if key != "permit_id"}
    now = as_cn(observed_at)
    limits = permit["window"]
    approved = permit["approved_daily"]
    primary = permit["pending_component"]["primary_exit"]
    if (
        component != "financial"
        or permit["component"] not in (component, FIRST_PUBLICATION)
        or permit["permit_id"] != hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
        or (record.get("task_id"), record.get("slot"), record.get("invocation_id"))
        != (task_id, slot, invocation_id)
        or record.get("registration_id") != receipt["registration_id"]
        or permit["successor"] != {key: record[key] for key in _IDENTITY}
        or approved["business_day"] != now.date().isoformat()
        or _instant(limits["execution_deadline"]) != window.execution_deadline
        or not _instant(record["started_at"]) <= now < _instant(limits["latest_budget_start"])
        or not now < _instant(limits["authorized_until"]) <= window.business_cutoff
    ):
        raise ValueError("财务续办许可与实际调用或截止失配")
    origin = _market_exit_origin(
        SlotLedger.day_rows_read_only(ledger, (MARKET_PRIMARY, MARKET_RETRY), now.date())
    )
    if origin is None or SlotLedger.read_only(ledger, *origin[:2]) != origin[2:]:
        raise ValueError("原主批终态失去原槽绑定")
    original = json.loads(origin[3])
    if permit["component"] == FIRST_PUBLICATION:
        _require_first_publication_pending(
            original, origin, receipt, daily, now, permit, record["started_at"]
        )
        return permit
    current = next(iter_authorized_publications(daily, business_day=now.date()), None)
    if current is None:
        raise ValueError("当日没有正式行情首版授权")
    phases = prove_market_sync_phases(
        original,
        business_day=now.date(),
        phase_cutoff=now,
        observed_at=now,
        publications=(current,),
        current_publication=current,
        heartbeat=original.get(MARKET_TERMINAL_KEY),
    )
    if (
        original.get("completion_status") != origin[2]
        or original.get("slot") != origin[1]
        or original.get("registration_id") != receipt["registration_id"]
        or phases.daily.evidence != approved
        or phases.financial is None
        or phases.financial.state != "pending"
        or phases.financial.evidence != permit["pending_component"]
        or _instant(primary["finished_at"]) > _instant(record["started_at"])
    ):
        raise ValueError("原主批终态、未启动证明或当前批准首版已变更")
    return permit


def _require_first_publication_pending(
    original: Mapping[str, Any],
    origin: tuple[str, str, str, str],
    receipt: Mapping[str, Any],
    daily: Path,
    now: datetime,
    permit: Mapping[str, Any],
    started_at: str,
) -> None:
    """业务入口重验：同日仍无首版，原主批日线阶段待办与许可记录逐字一致。"""
    if not _no_same_day_publication(daily, now.date()):
        raise ValueError("当日已出现正式行情首版，首版续办许可失效")
    phases = prove_market_sync_phases(
        original,
        business_day=now.date(),
        phase_cutoff=now,
        observed_at=now,
        publications=(),
        heartbeat=original.get(MARKET_TERMINAL_KEY),
        daily_state=daily,
    )
    pending = permit["pending_component"]
    if (
        original.get("completion_status") != origin[2]
        or original.get("slot") != origin[1]
        or original.get("registration_id") != receipt["registration_id"]
        or phases.daily.state != "pending"
        or phases.daily.evidence != pending
        or _instant(pending["primary_exit"]["finished_at"]) > _instant(started_at)
    ):
        raise ValueError("原主批终态或日线阶段待办已变更")


def resume_first_publication(
    result: dict[str, Any],
    business_day: date,
    *,
    permit: Mapping[str, Any],
    invocation_id: str,
    xtdata: Any,
    injected: bool,
    execution_deadline: datetime,
) -> None:
    """用原主批已导入的同日日线阶段补写首版；不下载个股行情、不导入湖仓、不做财务。

    调用方须已持有市场单飞锁。index_daily 仍经既有 ``attach`` 补采 SDK，limit_pool
    由日线原件生成；交给 ``attach`` 的阶段先固定为许可里的日线原件（见
    :func:`_pinned_stage`）。发布身份取本后继调用的 ``MT_PROJECT_INVOCATION_ID``，
    包内个股日线的 ``producer_run_id`` 沿用原阶段 run_id；``resumed_from_invocation_id``
    记在本调用的续办报告与执行证明。
    """
    from .daily_inputs import _state_home
    from .supplemental_inputs import _read_ref, attach

    pending = permit["pending_component"]
    origin = pending["invocation_id"]
    if (
        permit["component"] != FIRST_PUBLICATION
        or pending.get("business_day") != business_day.isoformat()
        or permit["approved_daily"].get("business_day") != business_day.isoformat()
        or origin == invocation_id
    ):
        raise ValueError("首版续办业务日或调用身份与许可失配")
    stage = _read_ref(pending["stage_receipt"])
    if (
        stage.get("control_run_id") != origin
        or stage.get("run_id") != pending["stage_run_id"]
        or stage.get("biz_date") != business_day.isoformat()
    ):
        raise ValueError("首版续办的日线阶段与原主批调用失配")
    home = _state_home()
    # 单飞锁内复核：派发后若已有调用写出同日首版，本调用不得再发第二份首版。
    if not _no_same_day_publication(home, business_day):
        raise ValueError("单飞锁内已出现同日行情首版，首版续办不再发布")
    cutoff = min(as_cn(execution_deadline), _instant(permit["window"]["authorized_until"]))
    if tz_utils.now_cn() >= cutoff:
        raise ValueError("首版续办已过执行截止或许可截止，不再发布")
    pinned = _pinned_stage(stage, pending, business_day, home)
    report = result["stats"]["market_input_financial"]
    report.update(
        component=FIRST_PUBLICATION,
        resumed_from_invocation_id=origin,
        stage_receipt=dict(pending["stage_receipt"]),
    )
    supplement = attach(
        result,
        pinned,
        business_day,
        xtdata,
        injected,
        None,
        datasets=("index_daily",),
        invocation_id=invocation_id,
    )
    published = result["stats"].get("market_input_pack") or {}
    if (
        published.get("status") == "PASS"
        and published.get("project_invocation_id") == invocation_id
        and not published.get("parent_pack_sha256")
    ):
        _bound_first_pack(published, pending)
        report.update(
            status="PASS",
            summary="首版续办已发布同日首版",
            new_pack_sha256=published.get("new_pack_sha256"),
            target_path=published.get("target_path"),
            supplemental_status=supplement.get("status"),
        )
    else:
        report.update(
            status="BLOCKED",
            error=str(published.get("error") or "首版续办未生成本调用的正式发布"),
        )


def _pinned_stage(
    stage: Mapping[str, Any], pending: Mapping[str, Any], day: date, home: Path
) -> dict[str, Any]:
    """把交给 ``attach`` 的阶段固定为许可里的日线原件与摘要。

    无缺口阶段（SKIPPED_NO_GAPS）不带原件引用，``imported_stage`` 会按当前湖仓水位
    复原；水位在许可后被人工导入或 retry 推进时，会把别的原件先授权给消费者。这里
    先核当前水位仍等于许可快照（不等即不发布），再用许可快照复原导入原件，使
    attach 与发布全程不再读水位。
    """
    from .supplemental_inputs import _read_ref

    snapshot = pending["daily_market_input"]
    path, digest = snapshot["path"], snapshot["sha256"]
    market = daily_market_inputs(path, digest, today=day).evidence
    if market.get("producer_run_id") != pending["daily_stage_run_id"]:
        raise ValueError("许可固定的日线原件与原主批阶段 run 不符")
    if stage.get("status") == "IMPORTED":
        if stage.get("daily_market_sha256") != digest:
            raise ValueError("日线阶段原件与许可固定快照不符")
        return {**stage, "daily_market_input": path, "daily_market_sha256": digest}
    current, current_digest = daily_market_reference_from_state(str(home), expected_day=day)
    if Path(current).resolve() != Path(path).resolve() or current_digest != digest:
        raise ValueError("湖仓日线水位在许可后漂移，首版续办不发布")
    original = dict(_read_ref(market["import_receipt"]))
    if original.get("status") != "IMPORTED":
        raise ValueError("许可固定快照的导入收据未成功导入")
    original.update(daily_market_input=path, daily_market_sha256=digest)
    return original


def _bound_first_pack(publication: Mapping[str, Any], pending: Mapping[str, Any]) -> None:
    """续办首版的个股日线须出自原主批同一阶段 run 与固定快照。

    发布收据的 ``producer_run_id`` 是「阶段 run_id-包 uuid」，阶段身份以包内
    ``stock_daily.capability_evidence.producer_run_id`` 为准。
    """
    pack = MarketInputPack.read(
        publication["target_path"],
        expected_sha256=publication["new_pack_sha256"],
        verify_references=True,
    )
    stock = pack.payload["datasets"]["stock_daily"]
    capability = stock["capability_evidence"]
    if (
        pack.payload["business_day"] != pending["business_day"]
        or stock["provenance"]["producer_run_id"] != publication.get("producer_run_id")
        or capability.get("producer_run_id") != pending["daily_stage_run_id"]
        or capability.get("daily_snapshot_ref") != pending["daily_market_input"]
    ):
        raise ValueError("续办首版的日线阶段 run 或原件与原主批不符")


def resume_market_component(
    result: dict[str, Any],
    business_day: date,
    *,
    permit: Mapping[str, Any],
    invocation_id: str,
    execution_deadline: datetime,
) -> None:
    """按许可分量分派：first_publication 只补首版（UP-N10），其余沿原财务续办。"""
    if permit.get("component") != FIRST_PUBLICATION:
        resume_financial_supplement(
            result,
            business_day,
            permit=permit,
            invocation_id=invocation_id,
            execution_deadline=execution_deadline,
        )
        return
    try:
        from xtquant import xtdata
    except ImportError as exc:
        raise RuntimeError(f"首版续办缺 xtquant: {exc}") from exc
    resume_first_publication(
        result,
        business_day,
        permit=permit,
        invocation_id=invocation_id,
        xtdata=xtdata,
        injected=False,
        execution_deadline=execution_deadline,
    )


def resume_financial_supplement(
    result: dict[str, Any],
    business_day: date,
    *,
    permit: Mapping[str, Any],
    invocation_id: str,
    execution_deadline: datetime,
) -> None:
    """从首版的固定授权取回原日线和补件，沿同一发布器升级。"""
    from .financial_supplement import finish_financial_supplement
    from .supplemental_inputs import _read_ref

    approved = permit["approved_daily"]
    if approved.get("business_day") != business_day.isoformat():
        raise ValueError("财务续办业务日与首版授权失配")
    first = _read_ref(approved["publication_receipt"])
    reference = first["supplemental_phase"]["reference"]
    origin = first["project_invocation_id"]
    if origin != approved["invocation_id"] or origin == invocation_id:
        raise ValueError("财务续办首版的调用身份失配")
    snapshot = approved["daily_market_input"]
    market = daily_market_inputs(snapshot["path"], snapshot["sha256"], today=business_day)
    if market.evidence.get("source_cutoff") != business_day.isoformat():
        raise ValueError("财务续办日线快照与业务日失配")
    original = _read_ref(market.evidence["import_receipt"])
    original.update(daily_market_input=snapshot["path"], daily_market_sha256=snapshot["sha256"])
    result["stats"].update(
        market_input_pack=first, market_input_supplement={"reference": reference}
    )
    finish_financial_supplement(
        result,
        original,
        business_day,
        invocation_id=invocation_id,
        first_invocation_id=origin,
        execution_deadline=execution_deadline,
    )


def _completion_context(
    record: Mapping[str, Any],
) -> tuple[Mapping[str, Any], Path, datetime, datetime, Mapping[str, Any], dict[str, Any]]:
    state = Path(env_str_raw("MT_TASK_STATE_ROOT"))
    if not state.is_absolute():
        raise ValueError("财务终态缺可信状态根")
    receipt = json.loads((state / REGISTRATION_RECEIPT).read_bytes())
    daily = _bound_daily(state, receipt)
    started, finished = _instant(record["started_at"]), _instant(record["finished_at"])
    heartbeat = record[MARKET_TERMINAL_KEY]
    identity = _terminal_heartbeat_identity(record, heartbeat, started.date(), started, finished)
    return receipt, daily, started, finished, heartbeat, identity


def prove_market_first_publication_completion(record: Mapping[str, Any]) -> ExecutionProof:
    """确认后继调用同调用写出的 PASS 首版：阶段 run_id、发布时刻与许可截止均一致。"""
    try:
        receipt, daily, started, finished, heartbeat, identity = _completion_context(record)
        permit = record["input_evidence"][MARKET_COMPONENT_KEY]
        pending = permit["pending_component"]
        report = heartbeat["market_input_financial"]
        cited = heartbeat["market_input"]
        if (
            record["completion_status"] != "completed"
            or record["registration_id"] != receipt["registration_id"]
            or heartbeat.get("ok") is not True
            or heartbeat.get("degraded") is not False
            or permit["component"] != FIRST_PUBLICATION
            or report.get("component") != FIRST_PUBLICATION
            or report.get("permit_id") != permit["permit_id"]
            or report.get("status") != "PASS"
            or report.get("resumed_from_invocation_id") != pending["invocation_id"]
            or cited.get("status") != "PASS"
        ):
            raise ValueError("首版续办终态、原许可或原主批身份失配")
        for path, publication, sha in iter_authorized_publications(
            daily, business_day=started.date()
        ):
            if publication.get("project_invocation_id") != record["invocation_id"]:
                continue
            generated = _instant(publication["timestamp"])
            digest = publication["new_pack_sha256"]
            target = publication["target_path"]
            if (
                publication.get("parent_pack_sha256")
                or digest != cited.get("new_pack_sha256")
                or target != cited.get("target_path")
                or not started <= generated <= _instant(identity["heartbeat_at"]) <= finished
                or generated >= _instant(permit["window"]["authorized_until"])
            ):
                raise ValueError("续办首版与同调用终态、父包或截止失配")
            _bound_first_pack(publication, pending)
            return ExecutionProof(
                "succeeded",
                "同调用续办首版已获正式授权",
                {
                    **identity,
                    "pack_sha256": digest,
                    "publication_receipt": {"path": str(path), "sha256": sha},
                    "resumed_from_invocation_id": pending["invocation_id"],
                },
            )
    except _EVIDENCE_ERRORS as exc:
        return ExecutionProof("unknown", str(exc))
    return ExecutionProof("unknown", "没有本次续办首版的正式授权")


def prove_market_financial_completion(record: Mapping[str, Any]) -> ExecutionProof:
    """确认同调用终态与正式授权链上的财务新版。"""
    evidence = record.get("input_evidence")
    recorded = evidence.get(MARKET_COMPONENT_KEY) if isinstance(evidence, Mapping) else None
    if isinstance(recorded, Mapping) and recorded.get("component") == FIRST_PUBLICATION:
        return prove_market_first_publication_completion(record)
    try:
        receipt, daily, started, finished, heartbeat, identity = _completion_context(record)
        permit = record["input_evidence"][MARKET_COMPONENT_KEY]
        report = heartbeat["market_input_financial"]
        cited = heartbeat["market_input"]
        original = permit["approved_daily"]
        if (
            record["completion_status"] != "completed"
            or record["registration_id"] != receipt["registration_id"]
            or heartbeat.get("ok") is not True
            or heartbeat.get("degraded") is not False
            or permit["component"] != "financial"
            or report.get("permit_id") != permit["permit_id"]
            or report.get("status") != "PASS"
            or report.get("parent_pack_sha256") != original["sha256"]
            or cited.get("status") != "PASS"
        ):
            raise ValueError("财务续办终态、原许可或父包失配")
        for path, publication, sha in iter_authorized_publications(
            daily, business_day=started.date()
        ):
            if publication.get("project_invocation_id") != record["invocation_id"]:
                continue
            generated = _instant(publication["timestamp"])
            digest = publication["new_pack_sha256"]
            target = publication["target_path"]
            if (
                publication.get("parent_pack_sha256") != original["sha256"]
                or publication.get("previous_publication_reference", {}).get("sha256")
                != original["publication_receipt"]["sha256"]
                or digest != cited.get("new_pack_sha256")
                or target != cited.get("target_path")
                or not started <= generated <= _instant(identity["heartbeat_at"]) <= finished
                or generated >= _instant(permit["window"]["authorized_until"])
            ):
                raise ValueError("正式财务新版与同调用终态、父包或截止失配")
            pack = MarketInputPack.read(target, expected_sha256=digest, verify_references=True)
            if "financial" not in pack.payload["datasets"]:
                raise ValueError("正式新版缺财务数据")
            return ExecutionProof(
                "succeeded",
                "同调用财务新版已获正式授权",
                {
                    **identity,
                    "pack_sha256": digest,
                    "publication_receipt": {"path": str(path), "sha256": sha},
                },
            )
    except _EVIDENCE_ERRORS as exc:
        return ExecutionProof("unknown", str(exc))
    return ExecutionProof("unknown", "没有本次财务发布的正式授权")
