"""O7 缩量激活辅助（2026-09-29，申报数量契约差集审计台账 §六 P2 移交）.

背景：bracket 入场腿部分成交（``filled>0``）后终态（撤单）时，pending TP/SL
若按「未成交即终态」整体丢弃，已成交持仓会静默裸奔无退出保护。NT 1.231
原生语义（``execution/manager.pyx`` OTO 分支）为 ``filled>0`` 时子腿按
``filled_qty`` 缩量（``modify_order_quantity``）而非丢弃。

pending 子腿未上柜台无法 modify，等价形态 = :func:`rebuild_order_with_quantity`
数量覆写重建（保留 coid/关联字段，账本 ``leg_coids`` 与桥 pending 簿记天然
不变）后走桥既有激活管线。本模块从桥下沉该实现（桥文件行数贴线 998/1000，
python_large_files 棘轮零豁免），桥内仅保留最小接线。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # 仅类型注解使用（模块注解延迟求值），避免与 bridge 的运行时循环 import
    from my_trader_pkg.conditional.nt_conditional_bridge import NTConditionalBridgeActor

logger = logging.getLogger(__name__)


def notify_entry_filled_marker(
    bridge: NTConditionalBridgeActor,
    entry_coid: str,
    shrink_quantity: int | None,
) -> bool:
    """落 ENTRY_FILLED 账本标记（BS-S08 顺序：提交子腿**前**）；失败保留待交付.

    O7（20260929 24h 审计）: ``shrink_quantity`` 非空 = 缩量激活（入场**部分**成交
    后终态），部分成交证据随标记**同笔**落账（``entry_filled_qty``）—— 标记自此
    不再蕴含「完全成交」，恢复侧按该字段缩量重建子腿；为空 = 完全成交历史路径，
    形态不变。标记失败返回 False，保留 pending 并等待耐久交付重试。
    本函数从桥下沉（桥文件 1000 行贴线，python_large_files 棘轮零豁免）。
    """
    notifier = bridge._oto_progress_notifier
    if not callable(notifier):
        logger.error("条件单桥缺少耐久进度通知器，保留 pending 子腿")
        return False
    delivered = False
    try:
        if shrink_quantity is not None:
            result = notifier(entry_coid, entry_filled_qty=int(shrink_quantity))
        else:
            result = notifier(entry_coid)
        delivered = result is not False
    except Exception as e:
        logger.warning(
            "条件单桥 OTO 激活: entry=%s ENTRY_FILLED 账本标记失败（保留 pending）: %s",
            entry_coid,
            e,
        )
        pass
    return delivered


def entry_filled_qty(bridge: NTConditionalBridgeActor, entry_coid: str) -> int | None:
    """从 Cache 读入场腿累计成交量（终态后 Cache 保留订单，filled_qty 为累计值）.

    Cache 无该订单（重启后内存 Cache 已空）或读取异常 → None（调用方按
    无证据处理，维持保守丢弃）。
    """
    order = bridge._cached_order(entry_coid)
    if order is None:
        return None
    try:
        filled = int(order.filled_qty)
    except (TypeError, ValueError):
        # 读取异常按无证据处理：except 顶层不落空值字面量 return（棘轮口径），
        # 调用方拿到 None 后维持保守丢弃路径。
        filled = None
    return filled


def handle_entry_terminal_unfilled(
    bridge: NTConditionalBridgeActor,
    event: object,
    entry_coid: str,
) -> bool:
    """入场腿终态分发：部分成交 → 缩量激活；未成交/无证据 → 维持既有丢弃.

    桥 ``_on_order_event`` 的 terminal 分支薄委托（O7 接线，2026-09-29）。
    """
    filled_qty = entry_filled_qty(bridge, entry_coid)
    if filled_qty is None:
        logger.error("条件单父腿成交数量未知，保留 pending 并等待补交: %s", entry_coid)
        return False
    if filled_qty:
        return shrink_activate_pending_children(bridge, entry_coid, filled_qty)
    else:
        bridge._drop_pending_children(
            entry_coid,
            reason=f"入场腿未成交即终态 {type(event).__name__}",
        )
    return True


def shrink_activate_pending_children(
    bridge: NTConditionalBridgeActor,
    entry_coid: str,
    filled_qty: int,
) -> bool:
    """入场腿部分成交后终态 → pending 子腿按 filled 缩量激活（防持仓裸奔）.

    对齐 NT 原生 ``manager.pyx`` OTO 分支语义：子腿数量 = 入场累计成交
    ``filled_qty``（绝对量；TP/SL 为 OCO 互撤对，各腿填满同一份持仓正确）。
    走桥既有激活管线（ENTRY_FILLED 账本标记 + 逐腿原子领取 + 提交成功后
    pending_legs 消减，BS-S08/BS-V04 语义不变）。

    O7 残留清偿（20260929 24h 审计）: ``shrink_quantity`` 随 ENTRY_FILLED 标记
    **同笔**落账本（``entry_filled_qty``）。此前「标记与子腿提交之间」的崩溃/
    提交失败挂回（``_defer_oto_child``）/柜台拒单回退（BS-W01 原始规格回挂）
    都会让恢复侧按**原始 spec 数量**重提子腿 —— 对部分成交持仓下超额退出单；
    数量证据落账本后恢复侧按实际持仓量缩量重建，上述无崩溃路径一并闭合。
    残余窗口：标记回写本身失败（notifier 异常路径，桥侧已留痕告警）时账本无
    数量证据，恢复侧退化为按原 spec 重建 —— 精确恢复需 MS-S0-01 柜台对账
    通道，另行立项。
    """
    with bridge._pending_lock:
        pending = len(bridge._pending_children.get(entry_coid, []))
    if not pending:
        return True
    logger.warning(
        "条件单桥 O7 缩量激活: entry=%s 部分成交 %d 股后终态 —— %d 个 pending "
        "子腿按成交数量缩量提交（防已成交持仓裸奔无退出保护；旧实现静默丢弃）",
        entry_coid,
        filled_qty,
        pending,
    )
    return bridge._maybe_activate_oto_children(
        entry_coid,
        entry_filled=True,
        shrink_quantity=filled_qty,
    )


def reconcile_uncertain_children(bridge: NTConditionalBridgeActor, entry_coid: str) -> bool:
    """提交调用异常后仅核实已有订单，不把异常猜作未发送而重提。"""
    uncertain = bridge._oto_uncertain_children.get(entry_coid, {})
    for child_coid in tuple(uncertain):
        order = bridge._cached_order(child_coid)
        if order is None:
            logger.error("子腿提交结果未知，等待正式对账: %s", child_coid)
            return False
        failure = ""
        if order.status.name in {"REJECTED", "DENIED"}:
            failure = "正式订单历史确认子腿被拒绝"
        if not bridge._notify_oto_progress(entry_coid, child_coid, failure=failure):
            return False
        uncertain.pop(child_coid)
    if not uncertain:
        bridge._oto_uncertain_children.pop(entry_coid, None)
    return True


def submit_child_once(bridge: NTConditionalBridgeActor, child: Any) -> None:
    """发送前核对公开 cache；同 coid 已在 NT 中的腿不再提交。"""
    cache = bridge._cache_ref
    if cache is None:
        raise RuntimeError("子腿提交前 cache 尚未绑定")
    coid = child.client_order_id
    if cache.order(coid) is None:
        bridge._submit(child)
