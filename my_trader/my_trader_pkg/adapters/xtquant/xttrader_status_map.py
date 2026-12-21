"""xttrader 柜台状态码 → NT OrderStatus 桥接 —— 从 ``xttrader_reconcile`` 搬出（大文件棘轮拆分，2026-09-14）。

拆分缘由：``xttrader_reconcile.py`` 增至 1003 行，超 ``python_large_files``
棘轮（1000 行）。本模块整体搬出 ``_map_xt_status_to_nt`` 纯映射函数（**语义
零改动**，仅搬运），``xttrader_reconcile`` 侧保留类属性再导出，既有调用面
（``XtQuantReconcileMixin._map_xt_status_to_nt`` / 测试替身直接赋值）不受影响。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._nt_compat import OrderStatus


def xt_status_to_nt(xt_status: int) -> OrderStatus:
    """xttrader order_status → NT OrderStatus.

    单一权威源：raw 码 → 语义组经 ``order_state_mapping.xt_status_group`` 解析
    （不再重复罗列 raw 码分组，消除「同语义双实现」），再桥接为 NT OrderStatus。
    """
    from ._nt_compat import OrderStatus

    from my_trader_pkg.adapters.xtquant.order_state_mapping import xt_status_group

    try:
        _group = xt_status_group(xt_status)
    except ValueError:
        # F-04 (发行审计 2026-08-12): 未知状态码 fail-closed，与
        # order_state_mapping 口径统一（不静默归 SUBMITTED）。错误消息由权威源
        # 生成，原样上抛；调用方（_build_order_status_report 等）在 try/except
        # 内，捕获后告警跳过该 report，绝不让 SDK 新状态被误映射成「在途」。
        raise
    # 归一化语义组 → NT OrderStatus 桥接。OrderStatus 无「部成部撤」
    # (PART_CANCELED) 枚举，在 NT 状态机归入终态 CANCELED（部分成交由成交回报
    # 单独 replay，语义不丢）；其余组一一对应。此桥接与
    # common.order_recovery.BROKER_STATE_TO_PERSIST（→ 持久化字符串）目标域不同。
    return {
        "SUBMITTING": OrderStatus.SUBMITTED,
        "ACCEPTED": OrderStatus.ACCEPTED,
        "PART_FILLED": OrderStatus.PARTIALLY_FILLED,
        "FILLED": OrderStatus.FILLED,
        "REJECTED": OrderStatus.REJECTED,
        "PART_CANCELED": OrderStatus.CANCELED,
        "CANCELED": OrderStatus.CANCELED,
    }[_group]
