"""华鑫条件单撤销链路 — 从 conditional_order_eval.py 抽出（G-5 拆分第四刀, 2026-06-19）.

TrailingStop / SimpleConditionalOrder 的撤销逻辑:
按 ID 撤销的 ``cancel_*_by_id`` 入口、公共骨架 ``_generic_cancel_conditional``
（B1-09 收敛, 集中保证状态机一致性）, 以及 ``cancel_*`` 两个委托 wrapper。

Phase 7（NT 迁移，2026-08-21）：OCO / Bracket 撤销路径（cancel_oco /
cancel_bracket 及 *_by_id）已随机制删除（NT 侧由 NTConditionalManager 撤腿）。

均以"裸函数 + manager(mgr) 透传"风格实现, 与 conditional_order_eval 同范式:
不持有任何状态, 全部读写经传入的 ``mgr`` 完成（锁 / 容器 / 索引 / audit / 外部撤单）。
conditional_order_eval.py 仍 re-export 这些名字, 其公共面与所有调用方
（conditional_orders.py / 测试）零改动。函数体逐字搬移, 行为不变。
"""

from __future__ import annotations

import logging
from typing import Any

from .conditional_shared import _PENDING_COID_SENTINEL

logger = logging.getLogger(__name__)


def cancel_trailing_by_id(mgr: Any, conditional_id: str) -> dict[str, Any]:
    """C-05 FIX: 通过 ID 撤销 TrailingStop，锁内重新查找对象防止并发删除."""
    with mgr._lock:
        trail = mgr._trailing_stops.get(conditional_id)
    if trail is None:
        return {"success": False, "error": f"TrailingStop 条件单不存在: {conditional_id!r}"}
    mgr._check_conditional_permission(trail.strategy_id, f"cancel_trailing({conditional_id})")
    return cancel_trailing(mgr, trail)


def cancel_simple_by_id(mgr: Any, conditional_id: str) -> dict[str, Any]:
    """C-05 FIX: 通过 ID 撤销 SimpleConditionalOrder，锁内重新查找对象防止并发删除."""
    with mgr._lock:
        order = mgr._simple_orders.get(conditional_id)
    if order is None:
        return {
            "success": False,
            "error": f"SimpleConditionalOrder 条件单不存在: {conditional_id!r}",
        }
    mgr._check_conditional_permission(order.strategy_id, f"cancel_simple({conditional_id})")
    return cancel_simple(mgr, order)


def _generic_cancel_conditional(
    mgr: Any,
    obj: Any,
    *,
    container_dict_attr: str,
    type_label: str,
    extract_external_coids: Any,  # Callable[[Any], list[str]]
    transition_reason_with_external: str,
    transition_reason_canceled: str,
    index_remove_fn: Any,  # Callable[[str, str], None]
    on_cancelling_extra_action: Any = None,  # Optional[Callable[[Any], None]]
) -> dict[str, Any]:
    """B1-09 收敛 (2026-05-09): 条件单撤销逻辑公共骨架.

    历史: cancel_oco / cancel_bracket / cancel_trailing / cancel_simple 95%
    重复 (P0-01/P0-03/P0-04 修复必须 4 改 4, 漏一处即状态机 bug). 抽公共
    框架后, 状态一致性由本函数集中保证, 各 cancel_* wrapper 仅传递差异参数.
    Phase 7（NT 迁移）：OCO/Bracket wrapper 已删除，本骨架继续服务
    cancel_trailing / cancel_simple。

    P0-01 FIX: 所有状态读取和转换在锁内完成。
    P0-03 FIX: TRIGGERING 状态走 CANCELLING 路径（状态机已支持此转换）。
    P0-04 FIX: transition_status 返回 False 时跳过 publish/metrics。

    参数语义
    --------
    container_dict_attr : str
        mgr 上承载该类条件单的 dict 属性名 (``"_trailing_stops"`` /
        ``"_simple_orders"``).
    type_label : str
        日志 / 错误消息中的类型名称 (``"TrailingStop"`` /
        ``"SimpleConditionalOrder"``).
    extract_external_coids : Callable[[obj], list[str]]
        从对象提取外部柜台 coid 列表 (锁内调用, 应为纯字段读取).
    transition_reason_with_external / transition_reason_canceled : str
        ``transition_status`` 的 reason 参数 (区分有/无外部订单两条路径).
    index_remove_fn : Callable[[str, str], None]
        ``mgr._index_remove_*`` 方法 (CANCELED 终态清理时调用).
    on_cancelling_extra_action : Callable[[obj], None] | None
        进入 CANCELLING 后的额外动作 (例: OCO 清空 ``_cancel_confirmed_legs``).
        仅在 has_external_orders 且 transition 成功时触发.
    """
    from my_trader_pkg.conditional.conditional_shared import (
        ConditionalOrderStatus,
        transition_status,
    )

    container = getattr(mgr, container_dict_attr)

    external_coids: list[str] = []

    with mgr._lock:
        # P0-01 FIX: 所有状态读取和转换在锁内完成
        if obj.id not in container:
            return {"success": False, "error": f"{type_label} 条件单已不存在: {obj.id!r}"}

        if obj.status in (
            ConditionalOrderStatus.COMPLETED,
            ConditionalOrderStatus.BOTH_FILLED,
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.EXPIRED,
            ConditionalOrderStatus.FAILED,
            ConditionalOrderStatus.PARTIAL_FAILED,
        ):
            return {"success": False, "error": f"条件单已终态({obj.status.value})，无法撤销"}

        if obj.status == ConditionalOrderStatus.TRIGGERING:
            logger.warning(
                "%s %s: 在 TRIGGERING 状态下被取消，将走 CANCELLING 路径等待事件回调确认",
                type_label,
                obj.id,
            )

        mgr._cancel_retry_timer(obj.id)

        # 收集外部订单 ID（锁内读取，锁外执行 I/O）
        if mgr._exec_client is not None:
            external_coids.extend(c for c in extract_external_coids(obj) if c)

        has_external_orders = len(external_coids) > 0

        transition_ok = False
        should_cleanup = False
        if has_external_orders:
            transition_ok = transition_status(
                obj,
                ConditionalOrderStatus.CANCELLING,
                obj.id,
                transition_reason_with_external,
            )
            if transition_ok and on_cancelling_extra_action is not None:
                on_cancelling_extra_action(obj)
        else:
            transition_ok = transition_status(
                obj,
                ConditionalOrderStatus.CANCELED,
                obj.id,
                transition_reason_canceled,
            )
            should_cleanup = transition_ok

    if not transition_ok:
        return {"success": False, "error": f"状态转换失败，当前状态: {obj.status.value}"}

    mgr._audit("CANCELED", obj.id, obj.type.value, obj.instrument_id, obj.strategy_id)

    # 锁外执行 I/O：撤销外部订单
    errors: list[str] = []
    for coid in external_coids:
        try:
            # 审计 2026-09-13 (MS-B-14): _cancel_external_order 改返回受理结果 ——
            # 未受理 (无 client / SDK 缺失 / 异常) 必须进 errors, 否则撤单永远
            # 回报 success:True 假绿. 携带 obj 上下文供 cache miss 占位回退.
            if not mgr._cancel_external_order(
                coid,
                instrument_id=str(getattr(obj, "instrument_id", "") or ""),
                strategy_id=str(getattr(obj, "strategy_id", "") or ""),
            ):
                errors.append(f"{coid}: 外部撤单未受理")
        except Exception as e:
            errors.append(f"{coid}: {e}")

    if errors:
        logger.warning(
            "%s %s: 部分外部撤单失败: %s，进入 CANCELLING 等待事件回调",
            type_label,
            obj.id,
            errors,
        )
    elif has_external_orders:
        logger.info("%s %s: 进入 CANCELLING 状态，等待外部撤单确认", type_label, obj.id)

    # P0-04 FIX: 只在状态确实变更时才 publish 和 update metrics
    mgr._publish_update(obj)
    # R-06 FIX (2026-05-10): _ACTIVE_CONDITIONALS(-1.0, ...) 传递负值到
    # Prometheus gauge 语义不正确，且 cancel 后对象将从容器中移除，
    # 下一次 _update_prometheus_gauges() 周期会自动反映正确数量。
    mgr._update_metrics("canceled")

    if should_cleanup:
        with mgr._lock:
            if obj.status == ConditionalOrderStatus.CANCELED:
                container.pop(obj.id, None)
                index_remove_fn(obj.id, obj.instrument_id)
                mgr._coid_index_remove_conditional(obj.id)  # P1-R1 FIX: 清理coid反向索引

    return {
        "success": len(errors) == 0,
        "id": obj.id,
        "errors": errors,
    }


def cancel_trailing(mgr: Any, trail: Any) -> dict[str, Any]:
    """撤销 TrailingStop 条件单.

    P3 FIX: 使用 transition_status() 替代手动赋值。
    P0-01 FIX: 所有状态转换必须在 mgr._lock 保护下调用 transition_status。
    P0-03 FIX: TRIGGERING 状态下取消走 CANCELLING 路径（状态机已支持）。
    P0-04 FIX: transition_status 返回 False 时跳过 publish/metrics。

    B1-09 收敛 (2026-05-09): 委托 _generic_cancel_conditional.
    """
    # P1 ESCALATION-20260520-04 FIX: TrailingStop 触发窗口内 stop_client_order_id
    # 会被原子抢占为内部哨兵 _PENDING_COID_SENTINEL ("<PENDING>"), 直到
    # _submit_conditional_order 用真实 coid 覆盖. 若此窗口内并发执行 cancel_trailing,
    # extract_external_coids 返回 ["<PENDING>"] 通过 `if c` 非空过滤 → 锁外
    # _cancel_external_order("<PENDING>") 把哨兵当 coid 发往柜台, 撤单落空、trail
    # 永久卡 CANCELLING、真实止损单遗留柜台 (与用户撤销意图相悖).
    # conditional_order_persist.py:163-167 恢复路径已正确特判哨兵, 此处对齐.
    return _generic_cancel_conditional(
        mgr,
        trail,
        container_dict_attr="_trailing_stops",
        type_label="TrailingStop",
        extract_external_coids=lambda t: (
            [t.stop_client_order_id]
            if t.stop_client_order_id and t.stop_client_order_id != _PENDING_COID_SENTINEL
            else []
        ),
        transition_reason_with_external="trail_cancel_with_external",
        transition_reason_canceled="cancel_trailing_canceled",
        index_remove_fn=mgr._index_remove_trail,
    )


def cancel_simple(mgr: Any, order: Any) -> dict[str, Any]:
    """撤销 SimpleConditionalOrder.

    P3 FIX: 使用 transition_status() 替代手动赋值。
    P0-01 FIX: 所有状态转换必须在 mgr._lock 保护下调用 transition_status。
    P0-03 FIX: TRIGGERING 状态下取消走 CANCELLING 路径（状态机已支持）。
    P0-04 FIX: transition_status 返回 False 时跳过 publish/metrics。

    B1-09 收敛 (2026-05-09): 委托 _generic_cancel_conditional.
    """
    return _generic_cancel_conditional(
        mgr,
        order,
        container_dict_attr="_simple_orders",
        type_label="SimpleConditionalOrder",
        extract_external_coids=lambda o: [o.client_order_id],
        transition_reason_with_external="simple_cancel_with_external",
        transition_reason_canceled="cancel_simple_canceled",
        index_remove_fn=mgr._index_remove_simple,
    )
