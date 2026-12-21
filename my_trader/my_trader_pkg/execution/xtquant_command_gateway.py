"""MiniQMT 命令网关：owner 注册、显式 coid、正式 submit/cancel 单次发送协议（G4）。

本模块**不 import** xtquant / NautilusTrader：真正的 SDK 调用由构造时注入的
``submit_sender`` / ``cancel_sender`` 完成，``readiness`` 与协调器也全部注入，
便于在无券商的测试环境里钉住「每次尝试至多一次自动 SDK 调用」与「拒绝时零调用」。

边界（SPEC §7.1 / §7.4）：

- 网关**不生成** ``client_order_id``：必须由调用方给出已耐久的 ID。
- 拒绝（readiness 未就绪、owner 缺失/不匹配、特殊订单、缺 coid、scope 冻结、
  非法数量）时 sender 调用次数必须为 0。
- 成功只返回 ``SUBMITTED``，**不宣称柜台已接受**；撤单成功只返回
  ``CANCEL_REQUESTED``，任何函数返回值都不转成终态——终态只能经
  ``CancelReplaceCoordinator.record_cancel_terminal`` 的柜台回报观察得到。
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

logger = logging.getLogger("hx.xtquant.command_gateway")

#: 未归属语义常量：无 owner claim 的 (账户, 证券) 按 EXTERNAL 处理，属外部库存，
#: 不能被任何策略当作自己的可卖仓位直接卖出（SPEC §8.1 / §8.3）。
EXTERNAL = "EXTERNAL"

__all__ = [
    "EXTERNAL",
    "CancelReplaceCoordinatorProtocol",
    "CommandGateway",
    "CommandKind",
    "CommandResult",
    "OrderRequest",
    "OwnerClaim",
    "OwnerClaimError",
    "OwnerRegistry",
    "REJECTED_SPECIAL_KINDS",
]

#: 首批明确拒绝的特殊订单类型（SPEC §7.1）。
REJECTED_SPECIAL_KINDS: frozenset[str] = frozenset(
    {"CONDITIONAL", "OCO", "OTO", "ALGO_CHILD", "GTD", "SIM_TRIGGER"}
)

_REJECTED_STATE = "REJECTED"


class OwnerClaimError(RuntimeError):
    """同一 (账户, 证券) 已被其它策略持有。"""


class CommandKind(StrEnum):
    """网关结果种类；``SUBMITTED`` 不等于柜台接受。"""

    SUBMITTED = "SUBMITTED"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    REJECTED = "REJECTED"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"


@dataclass(frozen=True)
class OwnerClaim:
    """一条 (账户, 证券) → 策略 的归属声明。"""

    account_id: str
    instrument_id: str
    strategy_id: str


@dataclass(frozen=True)
class OrderRequest:
    """提交给网关的订单请求；``client_order_id`` 必须由调用方耐久生成。"""

    account_id: str
    instrument_id: str
    side: str
    quantity: int
    price: str
    order_type: str
    client_order_id: str
    params: Mapping[str, Any] = field(default_factory=dict)
    special_kind: str = ""


@dataclass(frozen=True)
class CommandResult:
    """网关命令结果。"""

    kind: CommandKind
    client_order_id: str
    state: str
    reason: str = ""


class CancelReplaceCoordinatorProtocol(Protocol):
    """网关消费的协调器最小接口（见 ``cancel_replace.CancelReplaceCoordinator``）。"""

    def is_frozen(self, *, account_id: str, instrument_id: str) -> bool: ...

    def operation(self, operation_id: str) -> Any: ...

    def attempt(self, attempt_id: str) -> Any: ...

    def compute_budget(self, operation_id: str, *, new_quantity: int | None = None) -> Any: ...

    def authorize_handoff(self, attempt_id: str) -> bool: ...

    def mark_send_started(self, attempt_id: str) -> bool: ...

    def mark_outcome_unknown(self, operation_id: str, *, attempt_id: str, reason: str) -> bool: ...

    def mark_cancel_outcome_unknown(
        self, operation_id: str, *, attempt_id: str, reason: str
    ) -> bool: ...

    def record_cancel_attempt(
        self, operation_id: str, attempt_id: str, *, request_payload: str = ""
    ) -> bool: ...

    def record_sdk_returned(
        self, attempt_id: str, *, seq: str = "", broker_order_id: str = ""
    ) -> bool: ...


class OwnerRegistry:
    """(账户, 证券) 唯一 owner 注册表；同键同策略幂等，异策略抛 ``OwnerClaimError``。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._claims: dict[tuple[str, str], OwnerClaim] = {}

    def register(self, account_id: str, instrument_id: str, strategy_id: str) -> OwnerClaim:
        for name, value in (
            ("account_id", account_id),
            ("instrument_id", instrument_id),
            ("strategy_id", strategy_id),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 必须是非空字符串，收到 {value!r}")
        key = (account_id, instrument_id)
        with self._lock:
            existing = self._claims.get(key)
            if existing is not None:
                if existing.strategy_id != strategy_id:
                    raise OwnerClaimError(
                        f"账户 {account_id} 证券 {instrument_id} 已归属策略 "
                        f"{existing.strategy_id}，冲突策略 {strategy_id}"
                    )
                return existing
            claim = OwnerClaim(
                account_id=account_id,
                instrument_id=instrument_id,
                strategy_id=strategy_id,
            )
            self._claims[key] = claim
            return claim

    def owner_of(self, account_id: str, instrument_id: str) -> str | None:
        with self._lock:
            claim = self._claims.get((account_id, instrument_id))
        return None if claim is None else claim.strategy_id

    def all_claims(self) -> tuple[OwnerClaim, ...]:
        with self._lock:
            claims = tuple(self._claims.values())
        return tuple(
            sorted(
                claims,
                key=lambda claim: (claim.account_id, claim.instrument_id),
            )
        )


class CommandGateway:
    """正式 submit/cancel 入口：先守卫，再耐久，再至多一次 SDK 发送。"""

    def __init__(
        self,
        *,
        owners: OwnerRegistry,
        coordinator: CancelReplaceCoordinatorProtocol,
        readiness: Callable[[], bool],
        submit_sender: Callable[[OrderRequest], Any],
        cancel_sender: Callable[[str], Any],
    ) -> None:
        self._owners = owners
        self._coordinator = coordinator
        self._readiness = readiness
        self._submit_sender = submit_sender
        self._cancel_sender = cancel_sender

    # -- 守卫 -------------------------------------------------------------

    @staticmethod
    def _reject(
        reason: str, client_order_id: str = "", *, state: str = _REJECTED_STATE
    ) -> CommandResult:
        return CommandResult(
            kind=CommandKind.REJECTED,
            client_order_id=client_order_id,
            state=state,
            reason=reason,
        )

    def _ready(self) -> bool:
        ready: bool = False
        try:
            ready = bool(self._readiness())
        except Exception as exc:
            logger.warning("[G4] readiness 检查异常，按未就绪 fail-closed: %s", exc)
        return ready

    def _owner_check(self, account_id: str, instrument_id: str, strategy_id: str) -> str:
        owner = self._owners.owner_of(account_id, instrument_id)
        if owner is None:
            return "owner_mismatch:no_owner"
        if not strategy_id or owner != strategy_id:
            return "owner_mismatch:strategy"
        return ""

    def _frozen(self, account_id: str, instrument_id: str) -> bool:
        return bool(self._coordinator.is_frozen(account_id=account_id, instrument_id=instrument_id))

    # -- submit -----------------------------------------------------------

    def _submit_preflight(self, request: OrderRequest) -> CommandResult | None:
        if not self._ready():
            return self._reject("not_ready", request.client_order_id)
        strategy_id = ""
        try:
            strategy_id = str(request.params.get("strategy_id", ""))
        except Exception as exc:
            logger.warning("[G4] 订单参数读取归属策略失败，按缺失归属拒绝: %s", exc)
        owner_reason = self._owner_check(request.account_id, request.instrument_id, strategy_id)
        if owner_reason:
            return self._reject(owner_reason, request.client_order_id)
        special = str(request.special_kind).strip().upper()
        if special in REJECTED_SPECIAL_KINDS:
            return self._reject(f"special_order_unsupported:{special}", request.client_order_id)
        client_order_id = request.client_order_id
        if not isinstance(client_order_id, str) or not client_order_id.strip():
            return self._reject("missing_client_order_id", "")
        if self._frozen(request.account_id, request.instrument_id):
            return self._reject("scope_frozen", client_order_id)
        quantity = request.quantity
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            return self._reject("invalid_quantity", client_order_id)
        return None

    def _submit_binding_preflight(
        self, request: OrderRequest, operation_id: str, attempt_id: str
    ) -> CommandResult | None:
        """P1-1/P1-2/P1-3：绑定耐久 attempt、操作状态与谱系预算，全部通过才允许发送。

        绑定失败/状态未到 READY_TO_SUBMIT/预算非 OK 一律拒绝且 sender 零调用；
        任何协调器查询异常按 fail-closed 拒绝（不静默放行）。
        """
        if not operation_id or not attempt_id:
            return self._reject("missing_attempt_binding", request.client_order_id)
        try:
            operation = self._coordinator.operation(operation_id)
        except Exception as exc:
            logger.error("[G4] 读取操作失败，拒绝发送: %s", exc)
            return self._reject("operation_query_failed", request.client_order_id)
        if operation is None:
            return self._reject(f"unknown_operation:{operation_id}", request.client_order_id)
        op_state = str(operation.state)
        # NEW_ATTEMPT_DURABLE 仅用于 R03 恢复路径（prepare_recovery_attempt 已耐久尝试），
        # 该路径仍要求 attempt=PREPARED、绑定 op.last_attempt_id、coid/数量/预算一致。
        sendable_states = ("READY_TO_SUBMIT", "NEW_ATTEMPT_DURABLE")
        if op_state not in sendable_states:
            return self._reject(f"operation_not_ready:{op_state}", request.client_order_id)
        try:
            attempt = self._coordinator.attempt(attempt_id)
        except Exception as exc:
            logger.error("[G4] 读取尝试失败，拒绝发送: %s", exc)
            return self._reject("attempt_query_failed", request.client_order_id)
        if attempt is None:
            return self._reject(f"unknown_attempt:{attempt_id}", request.client_order_id)
        if str(attempt.operation_id) != operation_id:
            return self._reject("attempt_operation_mismatch", request.client_order_id)
        last_attempt_id = str(getattr(operation, "last_attempt_id", "") or "")
        if last_attempt_id and last_attempt_id != attempt_id:
            return self._reject("stale_attempt_binding", request.client_order_id)
        attempt_state = str(attempt.state)
        if attempt_state != "PREPARED":
            return self._reject(f"attempt_not_prepared:{attempt_state}", request.client_order_id)
        if str(attempt.client_order_id) != request.client_order_id:
            return self._reject("client_order_id_mismatch", request.client_order_id)
        if int(attempt.requested_quantity) != int(request.quantity):
            return self._reject("quantity_mismatch", request.client_order_id)
        try:
            budget = self._coordinator.compute_budget(operation_id, new_quantity=request.quantity)
        except Exception as exc:
            logger.error("[G4] 谱系预算不可用，拒绝发送: %s", exc)
            return self._reject("budget_unavailable", request.client_order_id)
        status = str(getattr(budget, "status", ""))
        if status != "OK":
            return self._reject(f"budget_not_ok:{status}", request.client_order_id)
        return None

    def submit_order(
        self,
        request: OrderRequest,
        *,
        operation_id: str = "",
        attempt_id: str = "",
    ) -> CommandResult:
        """前置守卫 → 绑定/预算/窗口许可 → **至多一次** ``submit_sender``。"""
        rejected = self._submit_preflight(request)
        if rejected is not None:
            return rejected
        binding = self._submit_binding_preflight(request, operation_id, attempt_id)
        if binding is not None:
            return binding
        if not self._coordinator.authorize_handoff(attempt_id):
            return self._reject("send_window_not_prepared", request.client_order_id)
        if not self._coordinator.mark_send_started(attempt_id):
            # 已取得交接许可但未取得 SDK 许可：按「可能已发送」处理，绝不重发。
            self._mark_unknown(
                operation_id,
                attempt_id,
                "send_started_window_lost",
            )
            return CommandResult(
                kind=CommandKind.OUTCOME_UNKNOWN,
                client_order_id=request.client_order_id,
                state="OUTCOME_UNKNOWN",
                reason="send_started_window_lost",
            )
        try:
            returned = self._submit_sender(request)
        except Exception as exc:
            reason = f"sender_error:{type(exc).__name__}"
            self._mark_unknown(operation_id, attempt_id, reason)
            return CommandResult(
                kind=CommandKind.OUTCOME_UNKNOWN,
                client_order_id=request.client_order_id,
                state="OUTCOME_UNKNOWN",
                reason=reason,
            )
        self._record_sender_return(attempt_id, returned)
        return CommandResult(
            kind=CommandKind.SUBMITTED,
            client_order_id=request.client_order_id,
            state="SDK_SEND_STARTED",
            reason="",
        )

    def _mark_unknown(self, operation_id: str, attempt_id: str, reason: str) -> None:
        if not operation_id or not attempt_id:
            return
        try:
            self._coordinator.mark_outcome_unknown(
                operation_id, attempt_id=attempt_id, reason=reason
            )
        except Exception as exc:
            logger.error(
                "[G4] 新单 unknown 登记失败（fail-closed 信息缺失，需人工核对冻结）: %s", exc
            )

    def _mark_cancel_unknown(self, operation_id: str, attempt_id: str, reason: str) -> None:
        """撤单异常路径的 unknown 登记：核 cancel_attempt 表（非新单 attempt 表）。

        独立审计 2026-10-27 P1-1：误用 ``mark_outcome_unknown`` 会因 attempt 行不存在
        返回 False——撤单已发出但 op 不进 UNKNOWN、scope 不冻结，恰是 §7.5 要防的场景。
        """
        if not operation_id or not attempt_id:
            return
        try:
            self._coordinator.mark_cancel_outcome_unknown(
                operation_id, attempt_id=attempt_id, reason=reason
            )
        except Exception as exc:
            logger.error(
                "[G4] 撤单 unknown 登记失败（fail-closed 信息缺失，需人工核对冻结）: %s", exc
            )

    def _record_sender_return(self, attempt_id: str, returned: Any) -> None:
        """sender 返回 seq/柜台号时补耐久映射；返回 0/None 不构成已发送证明。"""
        if not isinstance(returned, Mapping):
            return
        seq_value = returned.get("seq", "")
        broker_value = returned.get("broker_order_id", "")
        seq = "" if seq_value is None else str(seq_value)
        broker_order_id = "" if broker_value is None else str(broker_value)
        if not seq and not broker_order_id:
            return
        try:
            self._coordinator.record_sdk_returned(
                attempt_id, seq=seq, broker_order_id=broker_order_id
            )
        except Exception as exc:
            logger.error("[G4] SDK 返回 seq/柜台号耐久补记失败（对账将缺映射）: %s", exc)

    # -- cancel -----------------------------------------------------------

    def _cancel_preflight(self, account_id: str, instrument_id: str) -> CommandResult | None:
        """撤单守卫：仅保留 owner 校验（SPEC §6.5/§7.5：撤单不受 readiness/冻结限制）。"""
        owner = self._owners.owner_of(account_id, instrument_id)
        if owner is None:
            return self._reject("owner_mismatch:no_owner")
        return None

    def cancel_order(
        self,
        *,
        account_id: str,
        instrument_id: str,
        old_client_order_id: str,
        operation_id: str,
        attempt_id: str,
        request_payload: str = "",
    ) -> CommandResult:
        """前置守卫 → **先耐久**撤单尝试 → 至多一次 ``cancel_sender``。

        返回 ``CANCEL_REQUESTED`` 仅表示撤单意图已耐久并已发起；SDK 返回 0/seq
        都不构成撤单完成，终态只能经柜台回报 ``record_cancel_terminal`` 观察。
        """
        preflight = self._cancel_preflight(account_id, instrument_id)
        if preflight is not None:
            return preflight
        if not operation_id or not attempt_id:
            return self._reject("missing_durable_ids", old_client_order_id)
        durable = self._coordinator.record_cancel_attempt(
            operation_id, attempt_id, request_payload=request_payload
        )
        if not durable:
            return self._reject("cancel_attempt_not_durable", old_client_order_id)
        try:
            self._cancel_sender(old_client_order_id)
        except Exception as exc:
            reason = f"cancel_sender_error:{type(exc).__name__}"
            self._mark_cancel_unknown(operation_id, attempt_id, reason)
            return CommandResult(
                kind=CommandKind.OUTCOME_UNKNOWN,
                client_order_id=old_client_order_id,
                state="OUTCOME_UNKNOWN",
                reason=reason,
            )
        return CommandResult(
            kind=CommandKind.CANCEL_REQUESTED,
            client_order_id=old_client_order_id,
            state="CANCEL_REQUESTED",
            reason="",
        )
