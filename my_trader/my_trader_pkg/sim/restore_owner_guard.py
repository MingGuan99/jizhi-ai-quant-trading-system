"""G5 owner/恢复闭合纯层：owner 冲突检测/拒绝/隔离、冷启动顺序+幂等、恢复报告断言。

从 ``paper_restore.py`` 拆出（提交钩子 `python_large_files` 阈值 1000 行；paper_restore 已达
1158 行）。本模块为**纯函数层**（不 import NT）：输入 rc7 真实 ``StrategyId``/``InstrumentId``
或 str 均可（``.value`` 归一），供 paper/MC 恢复装配期 fail-closed 与离线闭合验证复用。

口径（SPEC §8.1）：
- 一只证券同一时刻只能被一个 owner 认领；恢复报告没有 strategy_id 字段，写 cache / 改报告
  都不能指定 owner，故 owner 由静态配置 claim 决定；
- 无 claim 的恢复订单/持仓归 ``EXTERNAL``；EXTERNAL 不能视为某策略可卖仓位；
- 同账户/证券出现 ≥2 个 owner（含 EXTERNAL 与策略并存）即冲突：默认拒绝（fail-closed），
  可选择只隔离冲突证券、其余证券继续恢复（隔离时冲突证券不得写入策略 owner）。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

OWNER_EXTERNAL = "EXTERNAL"


@dataclass(frozen=True)
class OwnerClaim:
    """一条静态 owner 认领：账户 + 证券 + 唯一 owner 策略。"""

    account_id: str
    instrument_id: str
    owner_strategy_id: str

    def to_dict(self) -> dict[str, str]:
        return {
            "account_id": self.account_id,
            "instrument_id": self.instrument_id,
            "owner_strategy_id": self.owner_strategy_id,
        }


@dataclass(frozen=True)
class OwnerConflict:
    """同账户/证券的 owner 冲突（≥2 owner 并存）。"""

    account_id: str
    instrument_id: str
    owners: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "instrument_id": self.instrument_id,
            "owners": list(self.owners),
            "reason": self.reason,
        }


class RestoreOwnerConflictError(RuntimeError):
    """owner 冲突 fail-closed：恢复不得继续（调用方据此拒绝启动/隔离）。"""

    def __init__(self, conflicts: Any) -> None:
        self.conflicts: tuple[OwnerConflict, ...] = tuple(conflicts or ())
        detail = "; ".join(
            f"{c.account_id}:{c.instrument_id} owners={list(c.owners)}" for c in self.conflicts
        )
        super().__init__(f"恢复 owner 冲突({len(self.conflicts)}): {detail}")


def _norm_claim_value(value: Any) -> str:
    """``InstrumentId``/``StrategyId``/``AccountId``/str → 去空白字符串。"""

    raw = getattr(value, "value", value)
    return str(raw if raw is not None else "").strip()


def normalize_owner_claims(claims: Any) -> tuple[OwnerClaim, ...]:
    """归一化 claim 序列（OwnerClaim/dict/三元组/带属性对象），去重且确定性排序。

    空 instrument/owner 视为非法 claim → ``ValueError``（fail-closed，不静默丢弃）。
    """

    out: set[OwnerClaim] = set()
    for item in claims or ():
        if isinstance(item, OwnerClaim):
            account, instrument, owner = (
                item.account_id,
                item.instrument_id,
                item.owner_strategy_id,
            )
        elif isinstance(item, dict):
            account = item.get("account_id", "")
            instrument = item.get("instrument_id", "")
            owner = item.get("owner_strategy_id", "")
        elif isinstance(item, (tuple, list)) and len(item) >= 3:
            account, instrument, owner = item[0], item[1], item[2]
        else:
            account = getattr(item, "account_id", "")
            instrument = getattr(item, "instrument_id", "")
            owner = getattr(item, "owner_strategy_id", "")
        claim = OwnerClaim(
            account_id=_norm_claim_value(account),
            instrument_id=_norm_claim_value(instrument),
            owner_strategy_id=_norm_claim_value(owner),
        )
        if not claim.instrument_id or not claim.owner_strategy_id:
            raise ValueError(f"非法 owner claim: {claim!r}（instrument/owner 不得为空）")
        out.add(claim)
    return tuple(sorted(out, key=lambda c: (c.account_id, c.instrument_id, c.owner_strategy_id)))


def detect_owner_conflicts(claims: Any) -> tuple[OwnerConflict, ...]:
    """检测同账户/证券 ≥2 owner（含 EXTERNAL 与策略并存）冲突，按账户/证券排序。"""

    normalized = normalize_owner_claims(claims)
    by_key: dict[tuple[str, str], set[str]] = {}
    for claim in normalized:
        by_key.setdefault((claim.account_id, claim.instrument_id), set()).add(
            claim.owner_strategy_id
        )
    conflicts: list[OwnerConflict] = []
    for (account_id, instrument_id), owners in sorted(by_key.items()):
        if len(owners) < 2:
            continue
        ordered = tuple(sorted(owners))
        reason = (
            "external_claim_conflict"
            if OWNER_EXTERNAL in owners and len(owners) == 2
            else "multiple_owners"
        )
        conflicts.append(
            OwnerConflict(
                account_id=account_id,
                instrument_id=instrument_id,
                owners=ordered,
                reason=reason,
            )
        )
    return tuple(conflicts)


def enforce_unique_owners(claims: Any) -> tuple[OwnerClaim, ...]:
    """返回归一化 claim；任一证券多 owner → ``RestoreOwnerConflictError``（拒绝恢复）。"""

    normalized = normalize_owner_claims(claims)
    conflicts = detect_owner_conflicts(normalized)
    if conflicts:
        raise RestoreOwnerConflictError(conflicts)
    return normalized


def isolate_owner_conflicts(
    claims: Any,
) -> tuple[tuple[OwnerClaim, ...], tuple[OwnerConflict, ...]]:
    """冲突证券隔离：返回 (无冲突 claim, 冲突列表)，冲突证券不进入恢复 owner 面。"""

    normalized = normalize_owner_claims(claims)
    conflicts = detect_owner_conflicts(normalized)
    conflict_keys = {(c.account_id, c.instrument_id) for c in conflicts}
    accepted = tuple(c for c in normalized if (c.account_id, c.instrument_id) not in conflict_keys)
    return accepted, conflicts


@dataclass(frozen=True)
class RestorePlanStep:
    """冷启动恢复单步（按账户/证券确定性排序）。"""

    seq: int
    account_id: str
    instrument_id: str
    owner_strategy_id: str | None
    action: str  # RESTORE / ISOLATE
    expected_qty: float
    avg_px: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "account_id": self.account_id,
            "instrument_id": self.instrument_id,
            "owner_strategy_id": self.owner_strategy_id,
            "action": self.action,
            "expected_qty": self.expected_qty,
            "avg_px": self.avg_px,
        }


@dataclass(frozen=True)
class RestorePlan:
    """冷启动恢复计划：确定性顺序 + 幂等键 + owner 冲突视图。"""

    lane: str
    account_id: str
    as_of_date: str
    ledger_hash: str
    idempotency_key: str
    steps: tuple[RestorePlanStep, ...]
    conflicts: tuple[OwnerConflict, ...]
    blocked: bool
    repeat: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane": self.lane,
            "account_id": self.account_id,
            "as_of_date": self.as_of_date,
            "ledger_hash": self.ledger_hash,
            "idempotency_key": self.idempotency_key,
            "steps": [s.to_dict() for s in self.steps],
            "conflicts": [c.to_dict() for c in self.conflicts],
            "blocked": self.blocked,
            "repeat": self.repeat,
            "reason": self.reason,
        }


def _restore_idempotency_key(
    *, lane: str, as_of_date: str, ledger_hash: str, steps: tuple[RestorePlanStep, ...]
) -> str:
    """恢复幂等键：同快照 + 同 claim/持仓 → 同键（重复恢复可识别、不重复落地）。"""

    payload = {
        "lane": lane,
        "as_of_date": as_of_date,
        "ledger_hash": ledger_hash,
        "steps": [
            [s.account_id, s.instrument_id, s.owner_strategy_id, s.action, s.expected_qty, s.avg_px]
            for s in steps
        ],
    }
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def cold_start_restore_plan(
    snapshot: Any,
    claims: Any = (),
    *,
    prior_restore_idempotency_key: str | None = None,
    fail_closed: bool = True,
) -> RestorePlan:
    """冷启动恢复计划：确定性顺序（证券升序）+ owner 解析 + 幂等 + 冲突 fail-closed。

    - ``claims`` 仅消费 ``snapshot.account_id`` 的 claim（他账户 claim 忽略，避免串户）；
    - 同证券 ≥2 owner：``fail_closed=True``（默认）→ ``blocked=True``，调用方拒绝恢复；
      ``fail_closed=False`` → 该证券 ``action=ISOLATE``（不写策略 owner，归 EXTERNAL 语义），
      其余证券继续 ``action=RESTORE``；
    - 重复恢复：``prior_restore_idempotency_key`` 与本次键相同 → ``repeat=True``，steps 不变
      （调用方可跳过重复落地）。
    """

    lane = str(getattr(snapshot, "lane", "") or "")
    account_id = str(getattr(snapshot, "account_id", "") or "")
    as_of_date = str(getattr(snapshot, "as_of_date", "") or "")
    ledger_hash = str(getattr(snapshot, "ledger_hash", "") or "")

    normalized = normalize_owner_claims(claims)
    scoped = tuple(c for c in normalized if c.account_id == account_id)
    conflicts = detect_owner_conflicts(scoped)
    conflict_keys = {(c.account_id, c.instrument_id) for c in conflicts}
    owner_by_instrument = {c.instrument_id: c.owner_strategy_id for c in scoped}

    positions = sorted(
        (getattr(snapshot, "positions", ()) or ()),
        key=lambda p: str(getattr(p, "instrument_id", "")),
    )
    steps: list[RestorePlanStep] = []
    for seq, position in enumerate(positions, start=1):
        instrument_id = str(getattr(position, "instrument_id", "") or "")
        is_conflict = (account_id, instrument_id) in conflict_keys
        action = "ISOLATE" if is_conflict else "RESTORE"
        steps.append(
            RestorePlanStep(
                seq=seq,
                account_id=account_id,
                instrument_id=instrument_id,
                owner_strategy_id=None if is_conflict else owner_by_instrument.get(instrument_id),
                action=action,
                expected_qty=round(float(getattr(position, "open_qty", 0.0) or 0.0), 6),
                avg_px=round(float(getattr(position, "avg_px", 0.0) or 0.0), 6),
            )
        )

    idempotency_key = _restore_idempotency_key(
        lane=lane,
        as_of_date=as_of_date,
        ledger_hash=ledger_hash,
        steps=tuple(steps),
    )
    restorable = bool(getattr(snapshot, "restorable", False))
    blocked_by_conflict = bool(conflicts) and fail_closed
    blocked = blocked_by_conflict or (not restorable and bool(positions))
    if blocked_by_conflict:
        reason = "owner_conflict"
    elif not restorable and positions:
        reason = "snapshot_not_restorable"
    else:
        reason = ""
    return RestorePlan(
        lane=lane,
        account_id=account_id,
        as_of_date=as_of_date,
        ledger_hash=ledger_hash,
        idempotency_key=idempotency_key,
        steps=tuple(steps),
        conflicts=conflicts,
        blocked=bool(blocked),
        repeat=bool(prior_restore_idempotency_key)
        and str(prior_restore_idempotency_key) == idempotency_key,
        reason=reason,
    )


class RestoreReportAssertionError(AssertionError):
    """恢复报告断言失败（逐账户/证券/owner 明细）。"""

    def __init__(self, issues: Any) -> None:
        self.issues: tuple[str, ...] = tuple(issues or ())
        super().__init__(f"恢复报告断言失败({len(self.issues)}): " + "; ".join(self.issues))


def restore_report_assertions(
    verification: Any,
    *,
    snapshot: Any = None,
    owner_by_instrument: dict[str, str] | None = None,
) -> tuple[str, ...]:
    """逐账户/证券/owner 断言问题清单（空 = 通过）。

    - 任一 ``RestoreVerifyCheck.ok=False`` → 记录 ``account:instrument:reason``；
    - ``snapshot`` 给出时校验 check.account_id 与快照账户一致；
    - ``owner_by_instrument`` 给出时校验 check.owner_strategy_id 与期望 owner 一致；
    - 现金不符（``cash_expected`` vs ``cash_actual``）/整体不 ok 但无明细 → 记录汇总原因。
    """

    issues: list[str] = []
    expected_account = (
        str(getattr(snapshot, "account_id", "") or "") if snapshot is not None else ""
    )
    for check in getattr(verification, "checks", ()) or ():
        account = str(getattr(check, "account_id", "") or "")
        instrument = str(getattr(check, "instrument_id", "") or "")
        if expected_account and account and account != expected_account:
            issues.append(f"{account}:{instrument}:account_mismatch")
        if not getattr(check, "ok", False):
            issues.append(f"{account}:{instrument}:{getattr(check, 'reason', '') or 'not_ok'}")
        if owner_by_instrument is not None:
            expected_owner = owner_by_instrument.get(instrument)
            actual_owner = getattr(check, "owner_strategy_id", None)
            if expected_owner is not None and actual_owner != expected_owner:
                issues.append(f"{account}:{instrument}:owner_mismatch")
    cash_expected = dict(getattr(verification, "cash_expected", {}) or {})
    cash_actual = dict(getattr(verification, "cash_actual", {}) or {})
    if cash_expected != cash_actual:
        issues.append(f"cash_mismatch:{sorted(cash_expected)}!={sorted(cash_actual)}")
    if not getattr(verification, "ok", False) and not issues:
        issues.append(f"verification_failed:{getattr(verification, 'reason', '') or 'unknown'}")
    return tuple(issues)


def assert_restore_report(
    verification: Any,
    *,
    snapshot: Any = None,
    owner_by_instrument: dict[str, str] | None = None,
) -> None:
    """恢复报告 fail-closed 断言：任一账户/证券/owner 不符 → ``RestoreReportAssertionError``。"""

    issues = restore_report_assertions(
        verification, snapshot=snapshot, owner_by_instrument=owner_by_instrument
    )
    if issues:
        raise RestoreReportAssertionError(issues)
