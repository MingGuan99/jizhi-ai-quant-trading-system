"""G4 撤单重挂耐久协调器（SPEC §7.2 / §7.4 / §7.5 的离线可验证核心）。

本模块负责：意图登记与唯一活动约束、撤旧/确认成交完整、谱系预算算术、新单发送窗口
（五阶段 CAS）、UNKNOWN 冻结、跨重启恢复、R03 恢复与晚到矛盾。支撑层（枚举、视图、
schema、连接/CAS 原语、窗口 CAS、查询、冻结）在 ``cancel_replace_support``。

边界：不 import NautilusTrader / xtquant，不发真实指令；成交账本按 G2 契约注入
（``order_id`` = 柜台 broker_order_id）；账本不可用或查询异常一律 fail-closed。
"""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Mapping, Sequence
from typing import Any

logger = logging.getLogger(__name__)

from .cancel_replace_cas import _CasMixin
from .cancel_replace_support import (
    _ALLOWED_TRANSITIONS,
    _ATTEMPT_TRANSITIONS,
    _CLEAR_UNKNOWN_EVIDENCE_KEYS,
    _OP_SELECT,
    _P,
    _TERMINAL_SQL,
    TERMINAL_OPERATION_STATES,
    UNCERTAIN_LEAF_STATES,
    UNCERTAIN_SEND_STATES,
    AttemptView,
    BudgetStatus,
    BudgetView,
    CancelAttemptView,
    CancelSdkReturnView,
    DeliveryLedgerUnavailable,
    FreezeScopeView,
    OldTerminalStatus,
    OperationConflict,
    OperationNotFound,
    OperationState,
    OperationView,
    RecoverableView,
    SendWindowState,
    _DeliveryLedger,
    _StorageMixin,
    _now_ms,
    _require_int,
    _require_positive_int,
    _state_value,
)


class CancelReplaceCoordinator(_CasMixin, _StorageMixin):
    """撤单重挂耐久协调器：持久化 operation / attempt / 发送窗口 / 冻结。"""

    # -- 登记与迁移 -------------------------------------------------------

    def register_intent(
        self,
        operation_id: str,
        *,
        lineage_id: str,
        account_id: str,
        old_client_order_id: str,
        target_total: int,
        new_quantity: int,
        params_hash: str,
        instrument_id: str = "",
        generation: int = 0,
        epoch: int = 0,
    ) -> OperationView:
        """耐久登记一次撤单重挂意图；同 ID 同参幂等，同 ID 异参 ``OperationConflict``。

        同一 ``old_client_order_id`` 或同一 ``lineage_id`` 只允许一个活动操作（DB 部分
        唯一索引）；终态后允许登记新操作。``instrument_id`` 可缺省（为空时冻结按账户级
        fail-closed 处理）。
        """
        for name, value in (
            ("operation_id", operation_id),
            ("lineage_id", lineage_id),
            ("account_id", account_id),
            ("old_client_order_id", old_client_order_id),
            ("params_hash", params_hash),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 必须是非空字符串，收到 {value!r}")
        if not isinstance(instrument_id, str):
            raise ValueError(f"instrument_id 必须是字符串，收到 {instrument_id!r}")
        _require_int(target_total, "target_total")
        _require_int(new_quantity, "new_quantity")
        _require_int(generation, "generation")
        _require_int(epoch, "epoch")
        if target_total <= 0 or new_quantity <= 0:
            raise ValueError("target_total / new_quantity 必须为正整数")
        if new_quantity > target_total:
            raise ValueError(
                f"new_quantity({new_quantity}) 不能大于谱系 target_total({target_total})"
            )
        payload = {
            "lineage_id": lineage_id,
            "account_id": account_id,
            "old_client_order_id": old_client_order_id,
            "target_total": target_total,
            "new_quantity": new_quantity,
            "params_hash": params_hash,
            "generation": generation,
            "epoch": epoch,
        }
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is not None:
                existing = self._op_view(row)
                for field_name, field_value in payload.items():
                    if getattr(existing, field_name) != field_value:
                        raise OperationConflict(
                            f"operation_id={operation_id} 已登记且参数不一致（{field_name}）"
                        )
                if instrument_id and existing.instrument_id not in ("", instrument_id):
                    raise OperationConflict(f"operation_id={operation_id} 已登记且证券不一致")
                return existing
            active = conn.execute(
                f"SELECT operation_id FROM {_P}operation "  # nosec B608
                "WHERE account_id = ? AND old_client_order_id = ? "
                f"AND state NOT IN ({_TERMINAL_SQL})",
                (account_id, old_client_order_id),
            ).fetchone()
            if active is not None:
                raise OperationConflict(
                    f"账户 {account_id} 旧单 {old_client_order_id} 已有活动操作 "
                    f"{active['operation_id']}，终态前不允许并存"
                )
            active_lineage = conn.execute(
                f"SELECT operation_id FROM {_P}operation "  # nosec B608
                f"WHERE lineage_id = ? AND state NOT IN ({_TERMINAL_SQL})",
                (lineage_id,),
            ).fetchone()
            if active_lineage is not None:
                raise OperationConflict(
                    f"谱系 {lineage_id} 已有活动操作 {active_lineage['operation_id']}，"
                    "终态前不允许并存"
                )
            now = _now_ms()
            try:
                conn.execute(
                    f"INSERT INTO {_P}operation ("  # nosec B608
                    " operation_id, lineage_id, account_id, old_client_order_id,"
                    " old_broker_order_id, instrument_id, target_total, new_quantity,"
                    " params_hash, generation, epoch, state, version,"
                    " old_terminal_status, old_terminal_evidence,"
                    " old_cumulative_filled, old_fills_confirmed, last_attempt_id,"
                    " created_ms, updated_ms"
                    ") VALUES (?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, 0, '', '', NULL, 0, '',"
                    " ?, ?)",
                    (
                        operation_id,
                        lineage_id,
                        account_id,
                        old_client_order_id,
                        instrument_id,
                        target_total,
                        new_quantity,
                        params_hash,
                        generation,
                        epoch,
                        OperationState.REGISTERED.value,
                        now,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise OperationConflict(
                    f"账户 {account_id} 旧单 {old_client_order_id} / 谱系 {lineage_id} "
                    "唯一活动操作约束冲突（并发登记或终态未释放）"
                ) from exc
        result = self.operation(operation_id)
        if result is None:  # pragma: no cover - 插入成功后必可读回
            raise OperationNotFound(operation_id)
        return result

    def transition_operation(
        self,
        operation_id: str,
        to_state: OperationState | str,
        *,
        generation: int | None = None,
        expected_version: int | None = None,
    ) -> bool:
        """显式 CAS 状态迁移；非法迁移/旧 generation/版本不符一律返回 False。"""
        target = _state_value(to_state)
        op = self.operation(operation_id)
        if op is None:
            return False
        if generation is not None and op.generation != generation:
            return False
        if expected_version is not None and op.version != expected_version:
            return False
        if target not in _ALLOWED_TRANSITIONS.get(op.state, frozenset()):
            return False
        with self._atomic() as conn:
            return self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({op.state}),
                to_state=target,
                generation=generation,
                expected_version=op.version,
            )

    # -- 撤旧 -------------------------------------------------------------

    def record_cancel_attempt(
        self,
        operation_id: str,
        attempt_id: str,
        *,
        request_payload: str = "",
    ) -> bool:
        """在调 SDK **之前**耐久记撤单尝试；重复调用幂等。"""
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id 必须是非空字符串")
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return False
            op = self._op_view(row)
            if op.state in TERMINAL_OPERATION_STATES:
                return False
            now = _now_ms()
            conn.execute(
                f"INSERT OR IGNORE INTO {_P}cancel_attempt "
                "(attempt_id, operation_id, request_payload, created_ms) VALUES (?, ?, ?, ?)",
                (attempt_id, operation_id, request_payload, now),
            )
            state = op.state
            if state == OperationState.REGISTERED.value:
                self._op_cas(
                    conn,
                    operation_id,
                    from_states=frozenset({state}),
                    to_state=OperationState.CANCEL_ATTEMPT_DURABLE.value,
                )
                state = OperationState.CANCEL_ATTEMPT_DURABLE.value
            if state == OperationState.CANCEL_ATTEMPT_DURABLE.value:
                self._op_cas(
                    conn,
                    operation_id,
                    from_states=frozenset({state}),
                    to_state=OperationState.CANCEL_REQUESTED.value,
                )
            return True

    def record_cancel_terminal(
        self,
        operation_id: str,
        *,
        terminal_status: OldTerminalStatus | str,
        broker_order_id: str,
        cumulative_filled_quantity: int,
        evidence: str,
        generation: int | None = None,
    ) -> bool:
        """记录旧单柜台终态（CANCELLED/REJECTED → OLD_TERMINAL_OBSERVED；FILLED → 分支）。"""
        status = OldTerminalStatus.parse(terminal_status)
        _require_int(cumulative_filled_quantity, "cumulative_filled_quantity")
        if cumulative_filled_quantity < 0:
            raise ValueError("cumulative_filled_quantity 不得为负")
        if not isinstance(evidence, str) or not evidence.strip():
            raise ValueError("record_cancel_terminal 必须提供终态证据")
        if not isinstance(broker_order_id, str):
            raise ValueError("broker_order_id 必须是字符串")
        target = (
            OperationState.OLD_FILLED.value
            if status is OldTerminalStatus.FILLED
            else OperationState.OLD_TERMINAL_OBSERVED.value
        )
        allowed_from = frozenset(
            {
                OperationState.REGISTERED.value,
                OperationState.CANCEL_ATTEMPT_DURABLE.value,
                OperationState.CANCEL_REQUESTED.value,
            }
        )
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return False
            op = self._op_view(row)
            if op.state not in allowed_from:
                return False
            if generation is not None and op.generation != generation:
                return False
            return self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({op.state}),
                to_state=target,
                extra_set=(
                    "old_terminal_status = ?, old_terminal_evidence = ?, "
                    "old_broker_order_id = ?, old_cumulative_filled = ?"
                ),
                extra_params=(
                    status.value,
                    evidence,
                    broker_order_id,
                    cumulative_filled_quantity,
                ),
                generation=generation,
            )

    def _old_order_key(self, op: OperationView) -> str:
        return op.old_broker_order_id or op.old_client_order_id

    def _ledger(self) -> _DeliveryLedger:
        if self._delivery_ledger is not None:
            return self._delivery_ledger
        try:
            from my_trader_pkg.engine.execution_delivery_repo import (
                ExecutionDeliveryRepo,
            )

            self._delivery_ledger = ExecutionDeliveryRepo()
        except Exception as exc:
            raise DeliveryLedgerUnavailable(
                "成交交付账本不可用（ExecutionDeliveryRepo 未装配/构造失败）"
            ) from exc
        return self._delivery_ledger

    def _confirmed_fill_by_order(self, account_id: str, order_id: str) -> int:
        ledger = self._ledger()
        try:
            value = ledger.confirmed_fill_quantity(account_id=account_id, order_id=order_id)
        except DeliveryLedgerUnavailable:
            raise
        except Exception as exc:
            raise DeliveryLedgerUnavailable(
                f"confirmed_fill_quantity 查询失败（account={account_id} order={order_id}）"
            ) from exc
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise DeliveryLedgerUnavailable(
                f"confirmed_fill_quantity 返回非法值 {value!r}，拒绝降级"
            )
        return value

    def _pending_fill_by_order(self, account_id: str, order_id: str) -> int:
        pending = getattr(self._ledger(), "pending_fill_quantity", None)
        if not callable(pending):
            return 0
        try:
            value = pending(account_id=account_id, order_id=order_id)
        except Exception as exc:
            raise DeliveryLedgerUnavailable(
                f"pending_fill_quantity 查询失败（account={account_id} order={order_id}）"
            ) from exc
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise DeliveryLedgerUnavailable(f"pending_fill_quantity 返回非法值 {value!r}，拒绝降级")
        return value

    def _lineage_order_keys(self, op: OperationView) -> list[str]:
        """谱系内全部订单的账本查询键（柜台号优先，去重后保持顺序）。"""
        keys: list[str] = []

        def _push(value: object) -> None:
            text = str(value or "")
            if text and text not in keys:
                keys.append(text)

        with self._connection() as conn:
            operations = conn.execute(
                f"SELECT old_broker_order_id, old_client_order_id FROM {_P}operation "  # nosec B608
                "WHERE lineage_id = ?",
                (op.lineage_id,),
            ).fetchall()
            for row in operations:
                _push(row["old_broker_order_id"] or row["old_client_order_id"])
            attempts = conn.execute(
                f"SELECT broker_order_id, client_order_id FROM {_P}attempt WHERE operation_id = ?",  # nosec B608
                (op.operation_id,),
            ).fetchall()
            for row in attempts:
                _push(row["broker_order_id"] or row["client_order_id"])
        return keys

    def _confirmed_fill(self, op: OperationView) -> int:
        total = 0
        for key in self._lineage_order_keys(op):
            total += self._confirmed_fill_by_order(op.account_id, key)
        return total

    def _uncertain_leaves(self, op: OperationView) -> int:
        """U = 活跃/发送结果未知尝试的最大可能未成交量之和（不含旧单终态后已结清）。"""
        total = 0
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT broker_order_id, client_order_id, requested_quantity, "  # nosec B608
                f"settled, state FROM {_P}attempt WHERE operation_id = ?",
                (op.operation_id,),
            ).fetchall()
        for row in rows:
            if bool(row["settled"]):
                continue
            if str(row["state"]) not in UNCERTAIN_LEAF_STATES:
                continue
            quantity = int(row["requested_quantity"] or 0)
            if quantity <= 0:
                continue
            key = str(row["broker_order_id"] or row["client_order_id"] or "")
            if not key:
                total += quantity
                continue
            confirmed = self._confirmed_fill_by_order(op.account_id, key)
            pending = self._pending_fill_by_order(op.account_id, key)
            leaves = quantity - confirmed - pending
            if leaves > 0:
                total += leaves
        return total

    def compute_budget(
        self,
        operation_id: str,
        *,
        new_quantity: int | None = None,
        lot_size: int | None = None,
    ) -> BudgetView:
        """按 SPEC §7.2 计算谱系预算：``remaining = target_total - F - U``。

        F = 谱系内所有尝试已确认有效成交量之和；U = 活跃或发送结果未知尝试的最大
        可能未成交量之和。``new_quantity`` 显式给出时额外校验拟下单量是否超预算。
        """
        op = self.operation(operation_id)
        if op is None:
            raise OperationNotFound(operation_id)
        if new_quantity is not None:
            _require_positive_int(new_quantity, "new_quantity")
        size = self._lot_size if lot_size is None else _require_positive_int(lot_size, "lot_size")
        fill = self._confirmed_fill(op)
        leaves = self._uncertain_leaves(op)
        target = op.target_total
        remaining = target - fill - leaves
        target_exceeded = fill > target
        no_remaining = fill == target
        invalid_lot = remaining > 0 and size > 1 and remaining % size != 0
        if target_exceeded:
            status = BudgetStatus.TARGET_EXCEEDED
        elif no_remaining:
            status = BudgetStatus.NO_REMAINING
        elif remaining < 0 or (size > 1 and remaining > 0 and remaining % size != 0):
            status = BudgetStatus.INVALID_LOT
        elif new_quantity is not None and new_quantity > remaining:
            status = BudgetStatus.TARGET_EXCEEDED
        else:
            status = BudgetStatus.OK
        return BudgetView(
            operation_id=operation_id,
            target_total=target,
            confirmed_lineage_fill=fill,
            uncertain_leaves=leaves,
            remaining=remaining,
            status=status,
            no_remaining=no_remaining,
            target_exceeded=target_exceeded,
            invalid_lot=invalid_lot,
        )

    def mark_ready_to_submit(
        self, operation_id: str, *, lot_size: int | None = None
    ) -> OperationState | None:
        """旧单成交完整后重算预算：F 到目标→NO_REMAINING，F 超目标→TARGET_EXCEEDED。

        剩余量不是合法交易单位时抛 ValueError（明确报错，**不向上取整**）。
        """
        op = self.operation(operation_id)
        if op is None or op.state != OperationState.OLD_FILLS_CONFIRMED.value:
            return None
        budget = self.compute_budget(operation_id, lot_size=lot_size)
        if budget.target_exceeded:
            return self._advance_to(operation_id, OperationState.TARGET_EXCEEDED)
        if budget.no_remaining:
            return self._advance_to(operation_id, OperationState.NO_REMAINING)
        if budget.invalid_lot:
            raise ValueError(f"剩余量 {budget.remaining} 不是合法交易单位，禁止向上取整")
        if budget.remaining <= 0:
            raise ValueError(
                f"预算不可用: target={budget.target_total} F={budget.confirmed_lineage_fill} "
                f"U={budget.uncertain_leaves} remaining={budget.remaining}"
            )
        return self._advance_to(operation_id, OperationState.READY_TO_SUBMIT)

    def prepare_new_attempt(self, operation_id: str, *, client_order_id: str, quantity: int) -> str:
        """耐久登记新单尝试（PREPARED）；handoff 许可时才推进 NEW_ATTEMPT_DURABLE。"""
        op = self.operation(operation_id)
        if op is None or op.state != OperationState.READY_TO_SUBMIT.value:
            raise ValueError(f"操作 {operation_id} 未处于 READY_TO_SUBMIT，不能登记新单尝试")
        if not isinstance(client_order_id, str) or not client_order_id.strip():
            raise ValueError("client_order_id 必须由调用方以耐久 ID 提供")
        budget = self.compute_budget(operation_id, new_quantity=quantity)
        if budget.status == BudgetStatus.TARGET_EXCEEDED and quantity > budget.remaining:
            raise ValueError(
                f"提交数量 {quantity} 超过谱系剩余预算 {budget.remaining}"
                f"（target={budget.target_total} F={budget.confirmed_lineage_fill} "
                f"U={budget.uncertain_leaves}）"
            )
        if budget.status == BudgetStatus.INVALID_LOT:
            raise ValueError(f"剩余量 {budget.remaining} 不是合法交易单位，禁止向上取整")
        attempt_id = f"att-{os.urandom(8).hex()}"
        if not self.begin_send_attempt(
            operation_id,
            attempt_id,
            requested_quantity=quantity,
            client_order_id=client_order_id,
        ):
            raise ValueError(f"新单尝试登记失败: operation={operation_id}")
        return attempt_id

    def mark_budget_confirmed(self, operation_id: str) -> bool:
        """新单接受后按确认成交核对预算；无 UNKNOWN 兄弟尝试才推进。"""
        op = self.operation(operation_id)
        if op is None or op.state != OperationState.NEW_ACCEPTED.value:
            return False
        if self._has_unknown_attempts(op):
            return False
        return self._advance_to(operation_id, OperationState.BUDGET_CONFIRMED) is not None

    def complete(self, operation_id: str) -> bool:
        """修改意图落定（COMPLETED 不表示新单已成交）；无 UNKNOWN 兄弟才允许。"""
        op = self.operation(operation_id)
        if op is None or op.state != OperationState.BUDGET_CONFIRMED.value:
            return False
        if self._has_unknown_attempts(op):
            return False
        return self._advance_to(operation_id, OperationState.COMPLETED) is not None

    def confirm_old_fills(
        self,
        operation_id: str,
        *,
        dedup_fill_quantity: int,
        nt_applied_quantity: int,
        delivery_confirmed_quantity: int,
        broker_terminal_cumulative: int,
        generation: int | None = None,
    ) -> bool:
        """四项量相等且无未决事实才迁 ``OLD_FILLS_CONFIRMED``；不沿用 ``>=``。"""
        quantities = (
            dedup_fill_quantity,
            nt_applied_quantity,
            delivery_confirmed_quantity,
            broker_terminal_cumulative,
        )
        for value in quantities:
            _require_int(value, "成交确认量")
            if value < 0:
                return False
        if len(set(quantities)) != 1:
            return False
        confirmed = int(quantities[0])
        op = self.operation(operation_id)
        if op is None:
            return False
        if generation is not None and op.generation != generation:
            return False
        if op.state != OperationState.OLD_TERMINAL_OBSERVED.value:
            return False
        if op.old_cumulative_filled is not None and op.old_cumulative_filled != confirmed:
            return False
        ledger = self._ledger()
        pending = getattr(ledger, "has_pending_facts", None)
        if callable(pending):
            try:
                has_pending = pending(account_id=op.account_id, order_id=self._old_order_key(op))
            except TypeError:
                try:
                    has_pending = pending(op.account_id, self._old_order_key(op))
                except Exception as exc:
                    raise DeliveryLedgerUnavailable(
                        "has_pending_facts 调用失败，无法确认完整性"
                    ) from exc
            except Exception as exc:
                raise DeliveryLedgerUnavailable(
                    "has_pending_facts 调用失败，无法确认完整性"
                ) from exc
            if bool(has_pending):
                return False
        # P2-1：四项数字由调用方提供，必须与交付账本交叉核对（账本为准，fail-closed）。
        ledger_confirmed = self._confirmed_or_none(op.account_id, self._old_order_key(op))
        if ledger_confirmed is None:
            raise DeliveryLedgerUnavailable(
                f"交付账本不可用，无法交叉核对旧单成交完整性（operation={operation_id}）"
            )
        if ledger_confirmed != confirmed:
            logger.error(
                "[G4] 旧单成交与账本不一致：调用方四项=%s 账本已确认=%s，拒绝确认（%s）",
                confirmed,
                ledger_confirmed,
                operation_id,
            )
            return False
        with self._atomic() as conn:
            return self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({OperationState.OLD_TERMINAL_OBSERVED.value}),
                to_state=OperationState.OLD_FILLS_CONFIRMED.value,
                extra_set="old_fills_confirmed = 1, old_cumulative_filled = ?",
                extra_params=(confirmed,),
                generation=generation,
            )

    def clear_unknown(self, operation_id: str, *, evidence: Mapping[str, Any]) -> bool:
        """全部核查证据为真才解冻并 COMPLETED；任一缺失返回 False（保持冻结）。"""
        if not isinstance(evidence, Mapping):
            raise ValueError("evidence 必须是 Mapping")
        for key in _CLEAR_UNKNOWN_EVIDENCE_KEYS:
            if evidence.get(key) is not True:
                return False
        op = self.operation(operation_id)
        if op is None:
            return False
        if op.state not in {
            OperationState.OUTCOME_UNKNOWN.value,
            OperationState.RECONCILING.value,
        }:
            return False
        with self._atomic() as conn:
            # 只解冻**本操作**的冻结行（独立审计 2026-10-27 P1-2）：同 scope 其他
            # UNKNOWN 操作的冻结必须保留；scope 级 is_frozen 经 EXISTS 聚合，
            # 还有别的冻结行时该账户/证券依旧冻结。
            conn.execute(
                f"DELETE FROM {_P}freeze WHERE account_id = ? AND instrument_id = ? "  # nosec B608
                "AND operation_id = ?",
                (op.account_id, op.instrument_id, op.operation_id),
            )
            return self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({op.state}),
                to_state=OperationState.COMPLETED.value,
            )

    def record_late_conflict(self, operation_id: str, *, detail: str) -> bool:
        """旧单晚到成交与终态累计量矛盾：op → RECONCILING + 冻结 + 优先撤替换单标记。

        允许从终态进入（重挂完成后才晚到的成交正是主要场景）；不自动反向交易补偿。
        """
        if not isinstance(detail, str) or not detail.strip():
            raise ValueError("record_late_conflict 必须给出矛盾细节")
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                return False
            op = self._op_view(row)
            if op.state != OperationState.RECONCILING.value:
                self._op_cas(
                    conn,
                    operation_id,
                    from_states=frozenset({op.state}),
                    to_state=OperationState.RECONCILING.value,
                    extra_set="old_terminal_evidence = ?",
                    extra_params=(f"priority_cancel_replacement:late_conflict:{detail}",),
                )
            self._freeze(
                conn,
                account_id=op.account_id,
                instrument_id=op.instrument_id,
                operation_id=operation_id,
                reason=f"late_conflict:{detail}",
            )
            return True

    # 撤单结果未知的存储/CAS/冻结语义在 ``_StorageMixin``（cancel_replace_support），
    # ``mark_cancel_outcome_unknown`` 经继承保持公共签名（本文件受 <1000 行增量闸约束）。

    # -- 跨重启恢复 / R03 -------------------------------------------------

    def list_recoverable(self) -> list[RecoverableView]:
        """列出全部非终态操作（含 OUTCOME_UNKNOWN 与最近尝试状态）。

        UNKNOWN 操作耐久保留、不按 TTL 删除；本列表只用于核对，不代表可自动重发。
        """
        placeholders = ", ".join("?" for _ in TERMINAL_OPERATION_STATES)
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT o.*, EXISTS(SELECT 1 FROM {_P}freeze AS f "  # nosec B608
                "WHERE f.account_id = o.account_id AND f.instrument_id = o.instrument_id)"
                " AS is_frozen, "
                f"(SELECT a.state FROM {_P}attempt AS a WHERE a.operation_id = o.operation_id "
                "ORDER BY a.created_ms DESC, a.rowid DESC LIMIT 1) AS attempt_state "
                f"FROM {_P}operation AS o "
                f"WHERE o.state NOT IN ({placeholders}) "
                "ORDER BY o.created_ms, o.operation_id",
                tuple(sorted(TERMINAL_OPERATION_STATES)),
            ).fetchall()
        return [
            RecoverableView(
                operation_id=str(row["operation_id"]),
                lineage_id=str(row["lineage_id"]),
                account_id=str(row["account_id"]),
                instrument_id=str(row["instrument_id"]),
                state=str(row["state"]),
                frozen=bool(row["is_frozen"]),
                last_attempt_id=str(row["last_attempt_id"]),
                attempt_state=str(row["attempt_state"] or ""),
                priority_cancel_replacement="priority_cancel_replacement"
                in str(row["old_terminal_evidence"] or ""),
            )
            for row in rows
        ]

    def recover_after_restart(self, *, generation: int | None = None) -> int:
        """启动恢复：已授权/已开始发送但无柜台结果的尝试一律迁 UNKNOWN（可能已发送）。

        绝不自动重发、不换 ID 重下；先把全部行的 generation 推进到本会话，旧会话的
        写入随后被 CAS 拒绝。返回被迁为 UNKNOWN 的尝试数。
        """
        with self._connection() as conn:
            row = conn.execute(  # nosemgrep: trader-invariant.sql-fstring-execute
                f"SELECT COALESCE(MAX(generation), 0) AS db_max FROM {_P}operation"  # nosec B608
            ).fetchone()
        db_max = int(row["db_max"] or 0) if row is not None else 0
        requested = 0 if generation is None else _require_int(generation, "generation")
        self._session_generation = max(_now_ms(), db_max + 1, requested)
        migrated = 0
        with self._atomic() as conn:
            conn.execute(
                f"UPDATE {_P}operation SET generation = ?, updated_ms = ?",  # nosec B608
                (self._session_generation, _now_ms()),
            )
            conn.execute(
                f"UPDATE {_P}attempt SET generation = ?, updated_ms = ?",  # nosec B608
                (self._session_generation, _now_ms()),
            )
            placeholders = ", ".join("?" for _ in UNCERTAIN_SEND_STATES)
            rows = conn.execute(
                f"SELECT * FROM {_P}attempt WHERE state IN ({placeholders}) "  # nosec B608
                "ORDER BY created_ms, rowid",
                tuple(sorted(UNCERTAIN_SEND_STATES)),
            ).fetchall()
            for attempt_row in rows:
                attempt = self._attempt_view(attempt_row)
                op_row = conn.execute(
                    f"{_OP_SELECT} WHERE o.operation_id = ?", (attempt.operation_id,)
                ).fetchone()
                if op_row is None:
                    continue
                op = self._op_view(op_row)
                if op.state in TERMINAL_OPERATION_STATES:
                    # probeF 保护：COMPLETED/CANCEL_REJECTED 等终态不得被重启恢复回退为
                    # UNKNOWN；终态下出现未决发送尝试属矛盾，冻结并告警，等人工对账。
                    self._freeze(
                        conn,
                        account_id=op.account_id,
                        instrument_id=op.instrument_id,
                        operation_id=op.operation_id,
                        reason="recover_after_restart: 终态操作下发现未决发送尝试",
                    )
                    logger.error(
                        "[G4] 终态操作 %s 下发现未决发送尝试 %s；保持终态、冻结待人工对账",
                        op.operation_id,
                        attempt.attempt_id,
                    )
                    continue
                changed = self._attempt_cas(
                    conn,
                    attempt.attempt_id,
                    from_states=frozenset({attempt.state}),
                    to_state=SendWindowState.OUTCOME_UNKNOWN.value,
                    detail="recover_after_restart: 可能已发送，禁止自动重发",
                )
                if changed:
                    migrated += 1
                conn.execute(
                    f"UPDATE {_P}operation SET state = ?, updated_ms = ? "  # nosec B608
                    "WHERE operation_id = ? AND state <> ?",
                    (
                        OperationState.OUTCOME_UNKNOWN.value,
                        _now_ms(),
                        attempt.operation_id,
                        OperationState.OUTCOME_UNKNOWN.value,
                    ),
                )
            unknown_ops = conn.execute(
                f"SELECT o.*, EXISTS(SELECT 1 FROM {_P}freeze AS f "  # nosec B608
                "WHERE f.account_id = o.account_id AND f.instrument_id = o.instrument_id)"
                " AS is_frozen "
                f"FROM {_P}operation AS o "
                "WHERE o.state = ?",
                (OperationState.OUTCOME_UNKNOWN.value,),
            ).fetchall()
            for op_row in unknown_ops:
                op = self._op_view(op_row)
                self._freeze(
                    conn,
                    account_id=op.account_id,
                    instrument_id=op.instrument_id,
                    operation_id=op.operation_id,
                    reason="recover_after_restart: UNKNOWN 保持冻结",
                )
        cancel_migrated = 0
        with self._atomic() as conn:
            # 跨重启撤单单：record_cancel_attempt 已耐久（状态 CANCEL_ATTEMPT_DURABLE/
            # CANCEL_REQUESTED）但无柜台终态 ⇒ SDK 可能已/未发出，无法证明未发送；
            # 一律迁 UNKNOWN 并冻结，禁止自动重撤/重挂（SPEC §7.3-2 / §7.4）。
            cancel_states = (
                OperationState.CANCEL_ATTEMPT_DURABLE.value,
                OperationState.CANCEL_REQUESTED.value,
            )
            placeholders = ", ".join("?" for _ in cancel_states)
            cancel_ops = conn.execute(
                f"{_OP_SELECT} WHERE o.state IN ({placeholders}) "  # nosec B608
                "ORDER BY o.created_ms, o.rowid",
                cancel_states,
            ).fetchall()
            for op_row in cancel_ops:
                op = self._op_view(op_row)
                has_cancel_attempt = conn.execute(
                    f"SELECT 1 FROM {_P}cancel_attempt WHERE operation_id = ? LIMIT 1",  # nosec B608
                    (op.operation_id,),
                ).fetchone()
                if has_cancel_attempt is None:
                    continue
                changed = self._op_cas(
                    conn,
                    op.operation_id,
                    from_states=frozenset({op.state}),
                    to_state=OperationState.OUTCOME_UNKNOWN.value,
                )
                if changed:
                    cancel_migrated += 1
                self._freeze(
                    conn,
                    account_id=op.account_id,
                    instrument_id=op.instrument_id,
                    operation_id=op.operation_id,
                    reason="recover_after_restart: 撤单尝试可能已发送，UNKNOWN 保持冻结",
                )
        if migrated or cancel_migrated:
            logger.error(
                "[G4] 重启恢复：新单尝试 %s 个迁 UNKNOWN，撤单尝试所属操作 %s 个迁 UNKNOWN"
                "（均不自动重发）",
                migrated,
                cancel_migrated,
            )
        return migrated + cancel_migrated

    def recovery_attempt_allowed(self, operation_id: str) -> tuple[bool, str]:
        """R03 判定：只恢复执行参数、不恢复被下调总量；本方法不改状态。"""
        op = self.operation(operation_id)
        if op is None:
            return (False, "operation_not_found")
        recoverable_terminals = {
            OperationState.NEW_REJECTED.value,
            OperationState.NEW_DENIED.value,
        }
        if op.state in TERMINAL_OPERATION_STATES and op.state not in recoverable_terminals:
            return (False, f"operation_terminal:{op.state}")
        if self.is_frozen(op.account_id, op.instrument_id):
            return (False, "scope_frozen")
        attempts = [a for a in self.attempts_for(operation_id) if a.kind in ("SUBMIT", "RECOVERY")]
        if not attempts:
            return (False, "no_submit_attempt")
        latest = attempts[-1]
        if latest.state not in {
            SendWindowState.CLOSED_NOT_SENT.value,
            SendWindowState.BROKER_REJECTED.value,
        }:
            return (False, f"latest_attempt_not_closed:{latest.state}")
        for attempt in attempts:
            if attempt.state in UNCERTAIN_LEAF_STATES:
                return (False, f"unsettled_sibling_attempt:{attempt.attempt_id}")
            if attempt.state == SendWindowState.BROKER_REJECTED.value:
                order_id = attempt.broker_order_id or attempt.client_order_id
                if order_id:
                    confirmed = self._confirmed_fill_by_order(op.account_id, order_id)
                    if confirmed > 0:
                        return (False, "replacement_partially_filled")
        if op.old_terminal_status not in {
            OldTerminalStatus.CANCELLED.value,
            OldTerminalStatus.REJECTED.value,
        }:
            return (False, "old_terminal_not_observed")
        if not op.old_fills_confirmed:
            return (False, "old_fills_not_confirmed")
        budget = self.compute_budget(operation_id)
        if budget.no_remaining:
            return (False, "no_remaining")
        if budget.target_exceeded:
            return (False, "target_exceeded")
        if budget.status == BudgetStatus.INVALID_LOT:
            return (False, "invalid_lot")
        if budget.remaining <= 0:
            return (False, "budget_exhausted")
        return (
            True,
            f"allowed:target_total={budget.target_total},"
            f"fill={budget.confirmed_lineage_fill},"
            f"remaining={budget.remaining}",
        )

    def prepare_recovery_attempt(
        self, operation_id: str, *, client_order_id: str, quantity: int
    ) -> str:
        """同一谱系登记一次 R03 恢复尝试：预算按 target_total 与已成交重算。"""
        allowed, reason = self.recovery_attempt_allowed(operation_id)
        if not allowed:
            raise ValueError(f"R03 恢复被拒绝: {reason}")
        if not isinstance(client_order_id, str) or not client_order_id.strip():
            raise ValueError("client_order_id 必须由调用方以耐久 ID 提供")
        quantity = _require_positive_int(quantity, "quantity")
        if self._lot_size > 1 and quantity % self._lot_size != 0:
            raise ValueError(f"恢复数量 {quantity} 不是合法交易单位（lot_size={self._lot_size}）")
        attempts = self.attempts_for(operation_id)
        if any(attempt.kind == "RECOVERY" for attempt in attempts):
            raise ValueError("每个修改意图只允许登记一次 R03 恢复尝试")
        budget = self.compute_budget(operation_id, new_quantity=quantity)
        if quantity > budget.remaining:
            raise ValueError(f"恢复数量 {quantity} 超过谱系剩余预算 {budget.remaining}")
        attempt_id = f"att-{os.urandom(8).hex()}"
        with self._atomic() as conn:
            row = conn.execute(f"{_OP_SELECT} WHERE o.operation_id = ?", (operation_id,)).fetchone()
            if row is None:
                raise ValueError(f"操作不存在: {operation_id}")
            op = self._op_view(row)
            now = _now_ms()
            conn.execute(
                f"INSERT INTO {_P}attempt ("  # nosec B608
                " attempt_id, operation_id, kind, state, version,"
                " requested_quantity, request_payload, client_order_id, seq,"
                " broker_order_id, accepted, detail, settled, generation,"
                " created_ms, updated_ms"
                ") VALUES (?, ?, 'RECOVERY', ?, 0, ?, '', ?, '', '', NULL, '', 0, ?, ?, ?)",
                (
                    attempt_id,
                    operation_id,
                    SendWindowState.PREPARED.value,
                    quantity,
                    client_order_id,
                    self._session_generation,
                    now,
                    now,
                ),
            )
            if not self._op_cas(
                conn,
                operation_id,
                from_states=frozenset({op.state}),
                to_state=OperationState.NEW_ATTEMPT_DURABLE.value,
            ):
                raise ValueError(f"恢复尝试状态迁移失败: {operation_id}")
            conn.execute(
                f"UPDATE {_P}operation SET last_attempt_id = ?, updated_ms = ? "  # nosec B608
                "WHERE operation_id = ?",
                (attempt_id, now, operation_id),
            )
        return attempt_id

    def mark_recovery_accepted(self, operation_id: str) -> bool:
        """R03 恢复单已接受：状态 RECOVERY_ACCEPTED，语义为“修改未完成”。"""
        op = self.operation(operation_id)
        if op is None or op.state != OperationState.NEW_ACCEPTED.value:
            return False
        accepted = [
            attempt
            for attempt in self.attempts_for(operation_id)
            if attempt.kind == "RECOVERY"
            and attempt.state == SendWindowState.BROKER_RESULT_CONFIRMED.value
        ]
        if not accepted:
            return False
        return self._advance_to(operation_id, OperationState.RECOVERY_ACCEPTED) is not None
