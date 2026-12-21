# mypy: ignore-errors
"""条件单生命周期管理 Mixin — 撤单 / 失效 / 重置.

来源: conditional_orders.py 中的以下方法:
- cancel (L810-836)
- cancel_all (L838-889)
- reset_timestamps (L1525-1535)
- invalidate_instrument (L1541-1730)
- batch_invalidate_instruments (L1732-1748)
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.common.clock import clock

from my_trader_pkg.conditional.conditional_order_eval import (
    cancel_simple_by_id,
    cancel_trailing_by_id,
)
from my_trader_pkg.conditional.conditional_shared import (
    _ACTIVE_STATUSES,
    ConditionalOrderStatus,
    transition_status,
)

logger = logging.getLogger(__name__)


class ConditionalLifecycleMixin:
    """条件单生命周期管理: 撤单 / 失效 / 重置."""

    def cancel(self, conditional_id: str) -> dict[str, Any]:
        # C-05 FIX: 锁内获取类型标记，锁外通过 ID 重新查找
        # 防止锁释放后对象被并发删除导致操作已不存在的对象
        with self._lock:
            obj_type: str | None = None
            if conditional_id in self._trailing_stops:
                obj_type = "trail"
            elif conditional_id in self._simple_orders:
                obj_type = "simple"

        if obj_type is None:
            return {"success": False, "error": f"条件单不存在: {conditional_id!r}"}

        if obj_type == "trail":
            return cancel_trailing_by_id(self, conditional_id)
        elif obj_type == "simple":
            return cancel_simple_by_id(self, conditional_id)

        return {"success": False, "error": f"条件单不存在: {conditional_id!r}"}

    def cancel_all(self) -> dict[str, Any]:
        canceled = 0
        errors = []
        with self._lock:
            trail_ids = list(self._trailing_stops.keys())
            simple_ids = list(self._simple_orders.keys())

        total = len(trail_ids) + len(simple_ids)
        logger.info(
            "条件单批量撤单: 共 %s 笔 (trail=%s simple=%s)",
            total,
            len(trail_ids),
            len(simple_ids),
        )
        for tid in trail_ids:
            r = self.cancel(tid)
            if r.get("success"):
                canceled += 1
            else:
                errors.append(r.get("error", "unknown"))
        for sid in simple_ids:
            r = self.cancel(sid)
            if r.get("success"):
                canceled += 1
            else:
                errors.append(r.get("error", "unknown"))
        if errors:
            logger.warning(
                "条件单批量撤单完成: 成功 %s 笔, 失败 %s 笔, errors=%s",
                canceled,
                len(errors),
                errors[:5],
            )
        else:
            logger.info("条件单批量撤单完成: 成功 %s 笔", canceled)
        return {"success": len(errors) == 0, "canceled_count": canceled, "errors": errors}

    def reset_timestamps(self) -> None:
        """重置所有条件单的更新时间戳为当前时间（批量刷新用）."""
        with self._lock:
            for trail in self._trailing_stops.values():
                trail.updated_at_ns = clock.wall_ns()
            for simple in self._simple_orders.values():
                simple.updated_at_ns = clock.wall_ns()

    # ------------------------------------------------------------------
    # 合约退市 / 除权除息 自动失效
    # ------------------------------------------------------------------

    def invalidate_instrument(
        self,
        instrument_id: str,
        reason: str = "合约退市/除权除息",
        *,
        created_before_ns: int | None = None,
    ) -> dict[str, Any]:
        """将指定标的所有活跃条件单置为 EXPIRED 或 CANCELED.

        P2-04 FIX: 在失效条件单前，先撤销已提交的外部订单。

        Returns:
            dict with counts of invalidated orders by type.
        """
        invalidated: dict[str, list[str]] = {"trailing": [], "simple": []}
        # P3-04: 处理所有非终态的条件单
        # 非终态 = _ACTIVE_STATUSES = {ACTIVE, TRAILING, TRIGGERING, TRIGGERED, CANCELLING}
        # 其中 TRIGGERING/TRIGGERED: 订单已提交但尚未确认成交，强制失效需同时撤外部单
        #      CANCELLING: 用户已发起撤销但尚未收到确认，直接置终态跳过等待
        _non_terminal = set(_ACTIVE_STATUSES)

        # P2-04 FIX: 先收集需要撤销的外部订单（审计 2026-09-13 MS-B-14:
        # 携带 strategy 上下文, 供 cache miss 时构造合法撤单命令占位回退）
        external_orders_to_cancel: list[tuple[str, str]] = []
        with self._lock:
            for _tid, trail in list(self._trailing_stops.items()):
                # P2-04 FIX: 收集需要撤销的外部订单
                if (
                    trail.instrument_id == instrument_id
                    and (created_before_ns is None or trail.created_at_ns <= created_before_ns)
                    and trail.status in _non_terminal
                    and trail.stop_client_order_id
                ):
                    external_orders_to_cancel.append(
                        (trail.stop_client_order_id, str(getattr(trail, "strategy_id", "") or ""))
                    )

            for _sid, simple in list(self._simple_orders.items()):
                # P2-04 FIX: 收集需要撤销的外部订单
                if (
                    simple.instrument_id == instrument_id
                    and (created_before_ns is None or simple.created_at_ns <= created_before_ns)
                    and simple.status in _non_terminal
                    and simple.client_order_id
                ):
                    external_orders_to_cancel.append(
                        (simple.client_order_id, str(getattr(simple, "strategy_id", "") or ""))
                    )

        # P2-04 FIX: 撤销外部订单（锁外执行，避免死锁）
        for coid, strategy_id in external_orders_to_cancel:
            try:
                # 审计 2026-09-13 (MS-B-14): 未受理不得记「已撤销」假绿.
                if self._cancel_external_order(
                    coid, instrument_id=instrument_id, strategy_id=strategy_id
                ):
                    logger.info("invalidate_instrument: 已撤销外部订单 coid=%s", coid)
                else:
                    logger.warning("invalidate_instrument: 外部订单未受理撤销 coid=%s", coid)
            except Exception as e:
                logger.warning("invalidate_instrument: 撤销外部订单失败 coid=%s: %s", coid, e)

        # 更新条件单状态（P1-C FIX: 锁内仅修改状态，不做 I/O）
        updates_to_publish: list[Any] = []
        audits_to_record: list[tuple] = []

        with self._lock:
            for tid, trail in list(self._trailing_stops.items()):
                if (
                    trail.instrument_id == instrument_id
                    and (created_before_ns is None or trail.created_at_ns <= created_before_ns)
                    and trail.status in _non_terminal
                    and transition_status(
                        trail, ConditionalOrderStatus.CANCELED, tid, "invalidate_trailing"
                    )
                ):
                    # transition_status 内部已设置 updated_at_ns 和递增 _version
                    trail.error_message = reason
                    invalidated["trailing"].append(tid)
                    self._cancel_retry_timer(tid)
                    updates_to_publish.append(trail)
                    audits_to_record.append(
                        (
                            "AUTO_INVALIDATED",
                            tid,
                            trail.type.value,
                            instrument_id,
                            trail.strategy_id,
                            {"reason": reason, "external_orders_cancelled": True},
                        )
                    )

            for sid, simple in list(self._simple_orders.items()):
                if (
                    simple.instrument_id == instrument_id
                    and (created_before_ns is None or simple.created_at_ns <= created_before_ns)
                    and simple.status in _non_terminal
                    and transition_status(
                        simple, ConditionalOrderStatus.EXPIRED, sid, "invalidate_simple"
                    )
                ):
                    # transition_status 内部已设置 updated_at_ns 和递增 _version
                    simple.error_message = reason
                    invalidated["simple"].append(sid)
                    self._cancel_retry_timer(sid)
                    updates_to_publish.append(simple)
                    audits_to_record.append(
                        (
                            "AUTO_INVALIDATED",
                            sid,
                            simple.type.value,
                            instrument_id,
                            simple.strategy_id,
                            {"reason": reason, "external_orders_cancelled": True},
                        )
                    )

        # 公司行为恢复时，回调可能已改内存而持久化未成功；相同截止时间下
        # 重新发布本次原因的终态，避免重试被非终态过滤吃掉。
        if created_before_ns is not None:
            with self._lock:
                published_ids = {obj.id for obj in updates_to_publish}
                for obj in (*self._trailing_stops.values(), *self._simple_orders.values()):
                    if (
                        obj.instrument_id == instrument_id
                        and obj.created_at_ns <= created_before_ns
                        and obj.error_message == reason
                        and obj.status
                        in {ConditionalOrderStatus.CANCELED, ConditionalOrderStatus.EXPIRED}
                        and obj.id not in published_ids
                    ):
                        updates_to_publish.append(obj)

        # P1-C FIX: 锁外执行 I/O 操作（持久化 + IPC + 审计）
        for obj in updates_to_publish:
            self._publish_update(obj)
        if created_before_ns is not None:
            from my_trader_pkg.engine.persistence import ConditionalOrderRepo

            for obj in updates_to_publish:
                saved = ConditionalOrderRepo.load_by_id(obj.id) or {}
                if saved.get("runtime_status", saved.get("status")) != obj.status.value:
                    raise RuntimeError(f"公司行为条件单失效尚未落盘: {obj.id}")
        for audit_args in audits_to_record:
            self._audit(*audit_args)

        total = sum(len(v) for v in invalidated.values())
        # P2-NEW-05 FIX: 失效后更新 Prometheus 活跃条件单指标
        if total > 0:
            try:
                self._update_prometheus_active_gauges()
            except Exception:
                logger.warning("Prometheus 指标更新失败", exc_info=True)
        logger.info(
            "Instrument invalidated: %s reason=%s total=%d trail=%d simple=%d external_cancels=%d",
            instrument_id,
            reason,
            total,
            len(invalidated["trailing"]),
            len(invalidated["simple"]),
            len(external_orders_to_cancel),
        )
        return {
            "instrument_id": instrument_id,
            "reason": reason,
            "total_invalidated": total,
            "by_type": {k: len(v) for k, v in invalidated.items()},
            "ids": invalidated,
            "external_orders_cancelled": len(external_orders_to_cancel),
        }

    def batch_invalidate_instruments(
        self, instrument_ids: list[str], reason: str = "批量退市"
    ) -> dict[str, Any]:
        """批量失效多个标的的条件单.

        适用于日终清算后批量处理退市/到期合约.
        """
        results: dict[str, Any] = {}
        total = 0
        for inst_id in instrument_ids:
            r = self.invalidate_instrument(inst_id, reason)
            results[inst_id] = r
            total += r["total_invalidated"]
        logger.info(
            "Batch invalidated %d instruments, total=%d conditions", len(instrument_ids), total
        )
        return {"total_invalidated": total, "by_instrument": results}
