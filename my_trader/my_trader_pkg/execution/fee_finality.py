"""G2 费用最终性：柜台 commission 缺失时的现金差额反推（DERIVED）契约。

背景（SPEC §13.4.21）
--------------------
本账户/本环境 ``XtTrade.commission`` 恒 ``0.0``，且 ``0.0`` 无法区分「确为零费」与
「柜台未填充」；费用又是成交后异步计提（买费约 15s、卖费数分钟），成交回报时刻的
现金余额不能证明零费。因此：

- 有非零柜台 commission → ``BROKER``（P0 已由 ``delivery_bridge`` 标记）；
- 柜台 commission 缺失/为 0 且有可信现金差额证据 → 本模块反推总额并标 ``DERIVED``，
  durable 账本记录 ``fees_source=cash_delta`` 与证据/误差（``fee_evidence_ref`` JSON）；
- 两者都缺失/残差为零但证据不足 → 保持 ``UNVERIFIED``（PENDING，fail-closed），
  **绝不把 0 写成既有零费事实**（``upstream_parse_zero_guard``）；
- ``BROKER`` 与现金反推冲突（超出容差）→ ``FeeConflictError``，不写账本，留给
  交割单核对（P1 真值来源）处置。

判据（本 PR 落地口径）
----------------------
1. 来源优先级：``BROKER``（柜台 commission/交割单）＞ ``DERIVED``（现金差额反推）＞
   ``ESTIMATED``（费率表，本 PR 不生产，schema 亦未收该状态）＞ ``UNVERIFIED``（待定）。
2. 现金守恒：``观察现金差额 = 预期现金差额 - 费用``，故
   ``费用 = 预期现金差额 - 观察现金差额``；预期差额由账本事实的量价符号计算：
   卖 ``+qty*price``、买 ``-qty*price``。
3. 允许误差：默认 ``DEFAULT_FEE_TOLERANCE = 0.01`` CNY（分位舍入/尾差）；实际误差
   写入证据 JSON（``tolerance`` / ``residual``），供 EOD 现金残差复核。
4. 反推费用 ``<= tolerance``（含负值超过容差的反号异常）时不写费用：残差为零不足以
   证明最终零费（异步计提可能后到），保持 ``UNVERIFIED``；负费用超容差抛
   ``FeeEvidenceError``（现金流与事实不自洽）。
5. 多笔同日成交只能拿到聚合现金差额时，按成交金额比例分摊，末笔吸收舍入余项；
   分摊策略与每笔金额写入证据 JSON，账本逐笔写 ``DERIVED``。

边界
----
本模块是**离线对账/消费路径**，不在 ``xttrader_callback`` 的实时成交回调里调用，
不改变真实交易路径语义，也不把 DERIVED 当真值（收据仍写 ``DERIVED_PENDING_BROKER``）。
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any

from my_trader_pkg.engine.execution_delivery_schema import (
    _canonical_decimal,
    _row_get,
)

if TYPE_CHECKING:  # pragma: no cover - 仅类型检查
    from my_trader_pkg.engine.execution_delivery_repo import ExecutionDeliveryRepo

#: 现金差额反推费用的来源标识（写入 ``execution_delivery_fact.fees_source``）。
CASH_DELTA_SOURCE = "cash_delta"

#: 允许误差（CNY）：分位舍入/现金尾差。超出即视为冲突或异常，不静默接受。
DEFAULT_FEE_TOLERANCE = Decimal("0.01")

#: 费用视为「零/不可判定」的边界：反推值绝对值不超过容差时保持 UNVERIFIED。
_ZERO_FEE_EPSILON = DEFAULT_FEE_TOLERANCE

#: 对账动作（不落库的判定结果，供调用方观测/告警）。
ACTION_MATCHED_BROKER = "matched_broker"
ACTION_DERIVED_APPLIED = "derived_applied"
ACTION_IDEMPOTENT = "idempotent"
ACTION_PENDING_ZERO_UNPROVEN = "pending_zero_unproven"


class FeeEvidenceError(ValueError):
    """现金差额证据不合法/不自洽（缺失、非有限、负费用超容差、超出容差但无法归因）。"""


class FeeConflictError(ValueError):
    """BROKER 费用与现金反推冲突（超出容差）；不写账本，留待交割单核对。"""


def _decimal(value: Any, *, field: str) -> Decimal:
    """把 Decimal 安全值转 Decimal；显式拒绝 float（与账本落库口径一致）。"""
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise FeeEvidenceError(f"{field} 必须是 Decimal 安全值（禁 float/其他类型）: {value!r}")
    text = str(value).strip()
    if not text:
        raise FeeEvidenceError(f"{field} 不能为空")
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError) as exc:
        raise FeeEvidenceError(f"{field} 不是合法 Decimal: {value!r}") from exc
    if not parsed.is_finite():
        raise FeeEvidenceError(f"{field} 必须是有限 Decimal: {value!r}")
    return parsed


def _canonical(value: Decimal) -> str:
    """稳定字符串：去掉无意义尾零，保留符号。"""
    return format(value.normalize(), "f")


@dataclass(frozen=True)
class CashDerivedFee:
    """一次现金差额反推的结果（不可变证据快照）。"""

    expected_cash_delta: Decimal
    observed_cash_delta: Decimal
    tolerance: Decimal
    fee: Decimal

    @property
    def residual(self) -> Decimal:
        """恒等式残差：``observed - (expected - fee)``，用于证据自检（应为 0）。"""
        return self.observed_cash_delta - (self.expected_cash_delta - self.fee)

    @property
    def is_zero_within_tolerance(self) -> bool:
        return abs(self.fee) <= self.tolerance

    def evidence_ref(self, *, allocation: str = "single_fact", detail: dict | None = None) -> str:
        """生成写入 ``fee_evidence_ref`` 的 JSON 证据（来源/容差/残差/分摊策略）。"""
        payload: dict[str, Any] = {
            "source": CASH_DELTA_SOURCE,
            "expected_cash_delta": _canonical(self.expected_cash_delta),
            "observed_cash_delta": _canonical(self.observed_cash_delta),
            "derived_fee": _canonical(self.fee),
            "tolerance": _canonical(self.tolerance),
            "residual": _canonical(self.residual),
            "allocation": allocation,
        }
        if detail:
            payload["detail"] = detail
        return json.dumps(payload, sort_keys=True, ensure_ascii=False, allow_nan=False)


@dataclass(frozen=True)
class DerivedFeeResult:
    """对账判定结果（不写账本时也返回，便于调用方记录 pending/告警）。"""

    fact_key: str
    action: str
    fee_status: str
    fee: Decimal
    evidence_ref: str


def derive_fee_from_cash_delta(
    *,
    expected_cash_delta: Any,
    observed_cash_delta: Any,
    tolerance: Any = DEFAULT_FEE_TOLERANCE,
) -> CashDerivedFee:
    """由「预期现金差额 − 观察现金差额」反推费用（不落库，纯函数）。

    参数均为 Decimal 安全值（字符串/整数/Decimal；禁 float）。缺失证据请勿调用，
    保持账本 ``UNVERIFIED``（PENDING）；本函数只做数学与容差校验。
    """
    expected = _decimal(expected_cash_delta, field="expected_cash_delta")
    observed = _decimal(observed_cash_delta, field="observed_cash_delta")
    tol = _decimal(tolerance, field="tolerance")
    if tol < 0:
        raise FeeEvidenceError(f"tolerance 不能为负: {tol}")
    return CashDerivedFee(
        expected_cash_delta=expected,
        observed_cash_delta=observed,
        tolerance=tol,
        fee=expected - observed,
    )


def allocate_fee_by_notional(total_fee: Any, legs: Sequence[tuple[str, Any]]) -> dict[str, Decimal]:
    """把聚合费用按成交金额比例分摊到各笔事实；末笔吸收舍入余项。

    ``legs`` 为 ``(fact_key, notional)`` 序列；notional 必须为 Decimal 安全值且非负，
    合计必须 > 0。返回顺序与输入一致；分摊结果之和严格等于 ``total_fee``。
    """
    fee = _decimal(total_fee, field="total_fee")
    if not legs:
        raise FeeEvidenceError("legs 不能为空")
    parsed: list[tuple[str, Decimal]] = []
    total_notional = Decimal("0")
    for fact_key, notional in legs:
        key = str(fact_key or "").strip()
        if not key:
            raise FeeEvidenceError("legs 的 fact_key 不能为空")
        value = _decimal(notional, field=f"legs[{key}].notional")
        if value < 0:
            raise FeeEvidenceError(f"legs[{key}].notional 不能为负: {value}")
        parsed.append((key, value))
        total_notional += value
    if total_notional <= 0:
        raise FeeEvidenceError("legs 成交金额合计必须 > 0")
    result: dict[str, Decimal] = {}
    allocated = Decimal("0")
    for index, (key, value) in enumerate(parsed):
        if index == len(parsed) - 1:
            share = fee - allocated
        else:
            share = fee * value / total_notional
            allocated += share
        result[key] = share
    return result


class DerivedFeeMixin:
    """durable 账本 DERIVED 费用写入能力（混入 ``ExecutionDeliveryRepo``）。

    独立成 mixin 而非塞回账本大文件：``execution_delivery_repo.py`` 已触 1000 行
    阈值（``python_large_files`` 棘轮），费用最终性逻辑内聚在本模块；混入后对外
    API 仍是 ``repo.apply_derived_fee(...)``。
    """

    if TYPE_CHECKING:  # pragma: no cover - 宿主 ExecutionDeliveryRepo 提供的内部能力

        def _now_ns(self) -> int: ...

        def _transaction(self) -> Any: ...

    #: 现金差额反推费用占用的 correction_version（一笔事实仅一个 DERIVED 版本）。
    DERIVED_FEE_CORRECTION_VERSION = 1

    def apply_derived_fee(
        self,
        fact_key: str,
        *,
        derived_fee: str,
        evidence_ref: str,
    ) -> str:
        """把现金差额反推费用**原子**写入账本（``UNVERIFIED → DERIVED``）。

        只允许 ``UNVERIFIED`` 起写，或同 ``correction_version`` 的幂等重放（返回 ``"0"``）：
        - 费用必须显著为正（零费用/未证费用保持 ``UNVERIFIED``，禁止伪造经济事件）；
        - 必须带非空现金证据 ``evidence_ref``（调用方写入来源/容差/残差 JSON）；
        - ``BROKER`` 已终态拒绝回退；隔离事实拒绝写入；未知状态 fail-closed。
        返回实际施加的差额字符串。
        """
        applied = _canonical_decimal(derived_fee, field="derived_fee")
        fee_value = Decimal(applied)
        if fee_value == 0:
            raise ValueError("DERIVED 费用不得为 0（零/未证费用应保持 UNVERIFIED）")
        if fee_value < 0:
            raise ValueError(f"DERIVED 费用不得为负: {applied}")
        if not isinstance(evidence_ref, str) or not evidence_ref.strip():
            raise ValueError("DERIVED 费用必须携带非空现金证据 evidence_ref")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT fees, fees_status, quarantined FROM execution_delivery_fact "
                "WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if row is None:
                raise ValueError(f"未知事实，无法写 DERIVED 费用: {fact_key}")
            if bool(_row_get(row, "quarantined", 2)):
                raise ValueError(f"事实已隔离，拒绝写 DERIVED 费用: {fact_key}")
            status = str(_row_get(row, "fees_status", 1))
            see = conn.execute(
                "SELECT delta FROM execution_delivery_fee "
                "WHERE fact_key=? AND correction_version=?",
                (fact_key, self.DERIVED_FEE_CORRECTION_VERSION),
            ).fetchone()
            if see is not None:
                existing_delta = Decimal(str(_row_get(see, "delta", 0)))
                if abs(fee_value - existing_delta) <= DEFAULT_FEE_TOLERANCE:
                    return "0"
                raise FeeConflictError(
                    "同一 DERIVED 版本费用内容冲突，拒绝静默丢弃修正: "
                    f"fact_key={fact_key} existing_delta={_canonical(existing_delta)} "
                    f"incoming_delta={applied}"
                )
            if status == "BROKER":
                raise ValueError(f"费用已 BROKER 终态，拒绝 DERIVED: {fact_key}")
            if status not in ("UNVERIFIED", "DERIVED"):
                raise ValueError(f"账本费用状态未知（拒绝 fail-open）: {status!r}")
            if status == "DERIVED":
                raise ValueError("DERIVED 状态缺少费用记录，账本不一致（拒绝覆盖）")
            current_fee = Decimal(str(_row_get(row, "fees", 0)))
            new_fee = current_fee + fee_value
            conn.execute(
                "INSERT INTO execution_delivery_fee("
                "fact_key, correction_version, delta, applied_at_ns) VALUES (?, ?, ?, ?)",
                (fact_key, self.DERIVED_FEE_CORRECTION_VERSION, applied, now_ns),
            )
            conn.execute(
                "UPDATE execution_delivery_fact SET fees=?, fees_status='DERIVED', "
                "fees_source='cash_delta', fee_evidence_ref=?, updated_at_ns=? "
                "WHERE fact_key=?",
                (format(new_fee.normalize(), "f"), evidence_ref, now_ns, fact_key),
            )
            return applied


def reconcile_derived_fee(
    repo: ExecutionDeliveryRepo,
    fact_key: str,
    *,
    expected_cash_delta: Any,
    observed_cash_delta: Any,
    evidence_ref: str | None = None,
    tolerance: Any = DEFAULT_FEE_TOLERANCE,
) -> DerivedFeeResult:
    """把现金差额反推结果对账进 durable 账本（BROKER 优先、单向、幂等）。

    - 当前 ``BROKER``：反推与柜台费用一致（容差内）→ ``matched_broker`` 不写；
      超出容差 → ``FeeConflictError``，不写账本；
    - 当前 ``UNVERIFIED``：反推费用显著非零 → 原子写 ``DERIVED`` + 证据；反推在容差内
      → ``pending_zero_unproven``，不写（0 不是既有事实）；
    - 当前 ``DERIVED``：与既有费用一致 → 幂等；不一致 → ``FeeConflictError``；
    - 隔离事实/未知事实/未知状态 → fail-closed 抛错。
    """
    window = derive_fee_from_cash_delta(
        expected_cash_delta=expected_cash_delta,
        observed_cash_delta=observed_cash_delta,
        tolerance=tolerance,
    )
    if window.fee < -window.tolerance:
        raise FeeEvidenceError(
            "反推费用为负且超出容差，现金流与成交事实不自洽: "
            f"derived={_canonical(window.fee)} tolerance={_canonical(window.tolerance)}"
        )
    record = repo.fact(fact_key)
    if record is None:
        raise ValueError(f"未知事实，无法对账费用: {fact_key}")
    if record.conflict:
        raise FeeEvidenceError(f"事实已隔离，拒绝费用对账: {fact_key}")
    status = str(record.fees_status)
    evidence = evidence_ref or window.evidence_ref()

    if status == "BROKER":
        broker_fee = _decimal(repo.fee_of(fact_key) or "0", field="broker_fee")
        error = broker_fee - window.fee
        if abs(error) <= window.tolerance:
            return DerivedFeeResult(
                fact_key=fact_key,
                action=ACTION_MATCHED_BROKER,
                fee_status=status,
                fee=broker_fee,
                evidence_ref=str(record.fee_evidence_ref),
            )
        raise FeeConflictError(
            "BROKER 费用与现金差额反推冲突，拒绝覆盖（留待交割单核对）: "
            f"fact_key={fact_key} broker={_canonical(broker_fee)} "
            f"derived={_canonical(window.fee)} error={_canonical(error)}"
        )

    if status == "DERIVED":
        existing = _decimal(repo.fee_of(fact_key) or "0", field="existing_fee")
        if abs(existing - window.fee) <= window.tolerance:
            return DerivedFeeResult(
                fact_key=fact_key,
                action=ACTION_IDEMPOTENT,
                fee_status=status,
                fee=existing,
                evidence_ref=str(record.fee_evidence_ref),
            )
        raise FeeConflictError(
            "既有 DERIVED 费用与本次现金反推冲突，拒绝覆盖: "
            f"fact_key={fact_key} existing={_canonical(existing)} "
            f"derived={_canonical(window.fee)}"
        )

    if window.is_zero_within_tolerance:
        return DerivedFeeResult(
            fact_key=fact_key,
            action=ACTION_PENDING_ZERO_UNPROVEN,
            fee_status=status,
            fee=Decimal("0"),
            evidence_ref=str(record.fee_evidence_ref),
        )

    if status != "UNVERIFIED":
        raise FeeEvidenceError(f"账本费用状态未知（拒绝 fail-open）: {status!r}")

    applied = repo.apply_derived_fee(
        fact_key,
        derived_fee=_canonical(window.fee),
        evidence_ref=evidence,
    )
    return DerivedFeeResult(
        fact_key=fact_key,
        action=ACTION_DERIVED_APPLIED if applied != "0" else ACTION_IDEMPOTENT,
        fee_status="DERIVED",
        fee=window.fee,
        evidence_ref=evidence,
    )
