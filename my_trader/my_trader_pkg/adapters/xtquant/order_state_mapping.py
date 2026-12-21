"""P0-B1: xtquant 柜台订单状态 → 归一化 BrokerState 纯函数映射模块.

本模块只做 xtquant 柜台状态码（xtconstant 整数）到 ``common.order_recovery``
中归一化枚举 :class:`BrokerState` 的**纯函数映射**，供后续 recovery adapter
（``RecoveryAdapter.parse_status`` / ``to_persist``）复用，不包含任何恢复逻辑。

- venue = XTQUANT
- **单一权威源**：``_XT_STATUS_GROUPS`` 是 xtquant 柜台状态码 → 语义组的唯一划分，
  ``xttrader_reconcile._map_xt_status_to_nt`` 桥接本表（不再自列 raw 码分组）：
  - ORDER_UNREPORTED / ORDER_WAIT_REPORTING → SUBMITTING（尚未被柜台接受）
  - ORDER_REPORTED / ORDER_REPORTED_CANCEL → ACCEPTED（撤单已报送未确认仍视为已接受）
  - ORDER_PART_SUCC / ORDER_PARTSUCC_CANCEL → PART_FILLED（部成待撤也算已部分成交）
  - ORDER_SUCCEEDED → FILLED
  - ORDER_JUNK → REJECTED
  - ORDER_PART_CANCEL → PART_CANCELED（部成部撤）
  - ORDER_CANCEL_SUCCEEDED → CANCELED
- **未知状态 fail-closed**：抛 ``ValueError``，绝不静默归为终态（与
  ``RecoveryAdapter.parse_status`` 约定一致，调用方 catch ValueError 后保守处理）。
"""

from __future__ import annotations

from my_trader_pkg.common.order_recovery import BrokerState

from my_trader_pkg.adapters.xtquant.xttrader_converter import (
    ORDER_CANCEL_SUCCEEDED,
    ORDER_JUNK,
    ORDER_PART_CANCEL,
    ORDER_PART_SUCC,
    ORDER_PARTSUCC_CANCEL,
    ORDER_REPORTED,
    ORDER_REPORTED_CANCEL,
    ORDER_SUCCEEDED,
    ORDER_UNREPORTED,
    ORDER_WAIT_REPORTING,
)


# ─────────────────────────────────────────────────────────────────────────────
# 单一权威源：xtquant 柜台状态码 → 语义组名（= BrokerState.value）。
# 已知 10 态全量覆盖（FINAL 4 + PENDING 6）；未知码（含 ORDER_UNKNOWN=255）不入表，
# 由 xt_status_group fail-closed 抛 ValueError。ORDER_PART_CANCEL（53 部成部撤）
# 归组 "PART_CANCELED"，与全撤 ORDER_CANCEL_SUCCEEDED 分属不同组 —— live 侧
# OrderStatus 无部成部撤枚举，桥接时再折叠为 CANCELED（见 xttrader_reconcile）。
# ─────────────────────────────────────────────────────────────────────────────
_XT_STATUS_GROUPS: dict[int, str] = {
    ORDER_UNREPORTED: "SUBMITTING",
    ORDER_WAIT_REPORTING: "SUBMITTING",
    ORDER_REPORTED: "ACCEPTED",
    ORDER_REPORTED_CANCEL: "ACCEPTED",
    ORDER_PART_SUCC: "PART_FILLED",
    ORDER_PARTSUCC_CANCEL: "PART_FILLED",
    ORDER_SUCCEEDED: "FILLED",
    ORDER_JUNK: "REJECTED",
    ORDER_PART_CANCEL: "PART_CANCELED",
    ORDER_CANCEL_SUCCEEDED: "CANCELED",
}

# 大QMT 桥（``qmt_bridge``）已把 ``m_nOrderStatus`` 归一成语义名而不是原码
# （``_ORDER_STATUS_NAMES``：SUCCEEDED / PART_SUCCEEDED / REPORTED / ...）。
# 只认整型码会让大QMT 委托状态全部落进「未知码」分支被丢弃（2026-12-02 真机：
# ``OrderStatusReport`` 逐笔 return None → NT 收到 0 笔委托、连带丢弃成交、
# 启动对账报 Unresolved positions 中止）。名字与码同属柜台事实，按同一权威表
# 归一；不认识的名字仍然 fail-closed。
_XT_STATUS_NAME_GROUPS: dict[str, str] = {
    "UNREPORTED": "SUBMITTING",
    "WAIT_REPORTING": "SUBMITTING",
    "SUBMITTING": "SUBMITTING",
    "REPORTED": "ACCEPTED",
    "REPORTED_CANCEL": "ACCEPTED",
    "ACCEPTED": "ACCEPTED",
    "PART_SUCC": "PART_FILLED",
    "PART_SUCCEEDED": "PART_FILLED",
    "PART_SUCC_CANCEL": "PART_FILLED",
    "PART_FILLED": "PART_FILLED",
    "SUCCEEDED": "FILLED",
    "FILLED": "FILLED",
    "JUNK": "REJECTED",
    "REJECTED": "REJECTED",
    "PART_CANCELED": "PART_CANCELED",
    "CANCELED": "CANCELED",
    "CANCELLED": "CANCELED",
}


def xt_status_group(raw_status: int | str) -> str:
    """返回 raw 码/语义名所属语义组名（"SUBMITTING" / "ACCEPTED" / ... / "CANCELED"）.

    这是 xtquant 柜台状态 → 语义组的**唯一权威划分**，供
    :func:`map_status_to_broker_state` 与 ``xttrader_reconcile._map_xt_status_to_nt``
    共享，杜绝两处各自重列 raw 码分组。整型码（官方 xttrader SDK）与大QMT 桥
    归一后的语义名都走本表；两者都是柜台事实，不构成第二权威。

    Args:
        raw_status: xtquant xtconstant 整型状态码（``ORDER_UNREPORTED`` 等），
            或大QMT 桥下发的大写语义名（``"SUCCEEDED"`` 等）。

    Returns:
        语义组名（恰是 :class:`BrokerState` 的 value）。

    Raises:
        ValueError: 未知状态码/名字（fail-closed，绝不静默归为终态）。
    """
    if isinstance(raw_status, str):
        token = raw_status.strip().upper()
        group = _XT_STATUS_NAME_GROUPS.get(token)
        if group is None:
            raise ValueError(f"未知 xtquant 柜台状态名: {raw_status!r}")
        return group
    try:
        return _XT_STATUS_GROUPS[raw_status]
    except KeyError as e:
        raise ValueError(f"未知 xtquant 柜台状态码: {raw_status!r}") from e


def map_status_to_broker_state(raw_status: int) -> BrokerState:
    """把 xtquant 柜台状态码映射到归一化 :class:`BrokerState`.

    语义组名即 :class:`BrokerState` 的 value，直接构造；未知码经
    :func:`xt_status_group` fail-closed 抛 :class:`ValueError`。
    """
    return BrokerState(xt_status_group(raw_status))
