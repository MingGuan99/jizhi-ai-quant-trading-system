# 从 position_source_of_truth.py 抽出（B-05 HuaxinFundPosition ↔ PositionSnapshot 对账转换）
"""HuaxinFundPosition ↔ PositionSnapshot 双向转换器.

解决柜台持仓 (HuaxinFundPosition) 与内部持仓权威源 (PositionSnapshot) 之间的
语义鸿沟，使 NAV 估值与日终对账能直接比较两种数据结构。

核心转换:
    ``HuaxinFundPosition``  →  ``PositionSnapshot``
        柜台持仓（direction=LONG/SHORT + quantity）转为内部净仓视图
        （net_quantity / long_quantity / short_quantity），同一标的
        的多/空记录自动合并。

    ``PositionSnapshot``  →  ``dict[str, Any]``
        内部持仓快照转为柜台对账格式（long_volume / short_volume /
        avg_price），供 EodReconciler 交叉验证使用。

对账集成:
    原消费方 ``PositionStore.reconcile_with_broker()``（force_correct 以柜台
    为准覆盖）为零生产调用的死路径，已随 DQ-XTC-031 裁决删除（2026-08-19）。
    本模块保留为 HuaxinFundPosition ↔ PositionSnapshot 的通用转换层
    （经 ``position`` 包导出），权威方向原则=柜台=真值、本地永不自动改写。

使用示例::

    from position.position_converter import (
        fund_positions_to_snapshots,
        snapshot_to_counterparty_dict,
    )
    from my_trader_pkg.adapters.common.fund_query import HuaxinFundPosition

    broker_positions = [
        HuaxinFundPosition(instrument_id="000001.SZ", direction="LONG",
                     quantity=1000, avg_cost=12.5),
    ]
    snapshots = fund_positions_to_snapshots(broker_positions)
    # {"000001.SZ": PositionSnapshot(instrument_id="000001.SZ",
    #   net_quantity=1000.0, long_quantity=1000.0, ...)}

.. versionadded:: 2026-05-08
    B-05 HuaxinFundPosition ↔ PositionSnapshot 对账设计.
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.adapters.common.funds_caliber import normalize_timestamp_ns

from .position_source_of_truth import PositionSnapshot, SourceOfTruth

logger = logging.getLogger(__name__)

_QTY_TOLERANCE = 1e-10


def fund_positions_to_snapshots(
    fund_positions: list[Any],
) -> dict[str, PositionSnapshot]:
    """将柜台 HuaxinFundPosition 列表转为 PositionSnapshot 字典.

    同一 instrument_id 的 LONG + SHORT 记录合并为单条 PositionSnapshot:
      - long_quantity = Σ LONG 方向 quantity
      - short_quantity = Σ SHORT 方向 quantity
      - net_quantity = long_quantity - short_quantity
      - avg_price = 以 quantity 为权重的加权平均成本（仅非零方向）
      - cost = avg_price × max(long_quantity, short_quantity)

    Parameters
    ----------
    fund_positions : list
        柜台持仓列表，每条需具备以下属性:
        ``instrument_id``, ``direction`` (LONG/SHORT),
        ``quantity``, ``avg_cost``, ``unrealized_pnl``,
        ``realized_pnl``, ``timestamp``.

    Returns
    -------
    dict[str, PositionSnapshot]
        以 instrument_id 为键的持仓快照字典.
    """
    merged: dict[str, dict[str, Any]] = {}

    for fp in fund_positions:
        iid = getattr(fp, "instrument_id", "")
        if not iid:
            continue

        direction = str(getattr(fp, "direction", "LONG")).upper()
        qty = float(getattr(fp, "quantity", 0))
        avg_cost = float(getattr(fp, "avg_cost", 0.0))
        unrealized = float(getattr(fp, "unrealized_pnl", 0.0))
        realized = float(getattr(fp, "realized_pnl", 0.0))
        # J3-08 (J3 初筛 2026-09-22): 柜台 timestamp 秒/毫秒/纳秒三态直赋
        # last_update_ns（原 ``int(getattr(fp, "timestamp", 0))``），ms 源会把
        # ns 字段错写 1e6 倍。经 normalize_timestamp_ns 归一（同款先例 =
        # portfolio_fund.py:159 资金快照时序防护）；0/None/负值 → 0（无数据）。
        ts = normalize_timestamp_ns(getattr(fp, "timestamp", 0))

        if iid not in merged:
            merged[iid] = {
                "long_qty": 0.0,
                "short_qty": 0.0,
                "long_cost_sum": 0.0,
                "short_cost_sum": 0.0,
                "unrealized_pnl": 0.0,
                "realized_pnl": 0.0,
                "timestamp": ts,
            }

        entry = merged[iid]
        if direction == "SHORT":
            entry["short_qty"] += qty
            entry["short_cost_sum"] += avg_cost * qty
        else:
            entry["long_qty"] += qty
            entry["long_cost_sum"] += avg_cost * qty

        entry["unrealized_pnl"] += unrealized
        entry["realized_pnl"] += realized
        entry["timestamp"] = max(entry["timestamp"], ts)

    result: dict[str, PositionSnapshot] = {}
    for iid, entry in merged.items():
        long_qty = entry["long_qty"]
        short_qty = entry["short_qty"]
        net_qty = long_qty - short_qty

        if long_qty > _QTY_TOLERANCE:
            avg_price = entry["long_cost_sum"] / long_qty
        elif short_qty > _QTY_TOLERANCE:
            avg_price = entry["short_cost_sum"] / short_qty
        else:
            avg_price = 0.0

        cost = avg_price * max(long_qty, short_qty)

        result[iid] = PositionSnapshot(
            instrument_id=iid,
            net_quantity=net_qty,
            long_quantity=long_qty,
            short_quantity=short_qty,
            avg_price=avg_price,
            cost=cost,
            realized_pnl=entry["realized_pnl"],
            unrealized_pnl=entry["unrealized_pnl"],
            last_update_ns=entry["timestamp"],
            source=SourceOfTruth.RECONCILIATION,
        )

    return result


def snapshot_to_counterparty_dict(
    snapshots: dict[str, PositionSnapshot],
) -> dict[str, dict[str, Any]]:
    """将 PositionSnapshot 字典转为柜台对账格式.

    输出格式与 EodReconciler._add_counterparty_position_checks() 消费的
    counterparty_positions 格式一致::

        {instrument_id: {
            "long_volume": int,
            "short_volume": int,
            "avg_price": float,
        }}

    Parameters
    ----------
    snapshots : dict[str, PositionSnapshot]
        内部持仓快照字典.

    Returns
    -------
    dict[str, dict[str, Any]]
        柜台对账格式字典.
    """
    result: dict[str, dict[str, Any]] = {}
    for iid, snap in snapshots.items():
        if snap.is_flat:
            continue
        result[iid] = {
            "long_volume": round(snap.long_quantity),
            "short_volume": round(snap.short_quantity),
            "avg_price": snap.avg_price,
        }
    return result


def compare_positions(
    broker_snapshots: dict[str, PositionSnapshot],
    store_snapshots: dict[str, PositionSnapshot],
    qty_tolerance: float = 0.5,
    price_tolerance: float = 0.001,
) -> list[PositionDiff]:
    """比较柜台持仓快照与内部持仓快照，返回差异列表.

    Parameters
    ----------
    broker_snapshots : dict[str, PositionSnapshot]
        由 ``fund_positions_to_snapshots()`` 转换后的柜台持仓.
    store_snapshots : dict[str, PositionSnapshot]
        由 ``PositionStore.get_all()`` 获取的内部持仓.
    qty_tolerance : float
        数量容差（股），默认 0.5 股.
    price_tolerance : float
        均价容差（元），默认 0.001 元.

    Returns
    -------
    list[PositionDiff]
        差异列表，空列表表示完全一致.
    """
    diffs: list[PositionDiff] = []

    all_ids = set(broker_snapshots.keys()) | set(store_snapshots.keys())

    for iid in sorted(all_ids):
        broker = broker_snapshots.get(iid)
        store = store_snapshots.get(iid)

        if broker is None and store is not None:
            if not store.is_flat:
                diffs.append(
                    PositionDiff(
                        instrument_id=iid,
                        diff_type="store_only",
                        broker_net_qty=0.0,
                        store_net_qty=store.net_quantity,
                        broker_avg_price=0.0,
                        store_avg_price=store.avg_price,
                    )
                )
            continue

        if broker is not None and store is None:
            if not broker.is_flat:
                diffs.append(
                    PositionDiff(
                        instrument_id=iid,
                        diff_type="broker_only",
                        broker_net_qty=broker.net_quantity,
                        store_net_qty=0.0,
                        broker_avg_price=broker.avg_price,
                        store_avg_price=0.0,
                    )
                )
            continue

        assert broker is not None and store is not None

        qty_diff = abs(broker.net_quantity - store.net_quantity)
        price_diff = abs(broker.avg_price - store.avg_price)

        if qty_diff > qty_tolerance:
            diffs.append(
                PositionDiff(
                    instrument_id=iid,
                    diff_type="qty_mismatch",
                    broker_net_qty=broker.net_quantity,
                    store_net_qty=store.net_quantity,
                    broker_avg_price=broker.avg_price,
                    store_avg_price=store.avg_price,
                )
            )
        elif price_diff > price_tolerance and qty_diff <= qty_tolerance:
            diffs.append(
                PositionDiff(
                    instrument_id=iid,
                    diff_type="price_mismatch",
                    broker_net_qty=broker.net_quantity,
                    store_net_qty=store.net_quantity,
                    broker_avg_price=broker.avg_price,
                    store_avg_price=store.avg_price,
                )
            )

    return diffs


class PositionDiff:
    """持仓差异记录.

    Attributes
    ----------
    instrument_id : str
        标的代码.
    diff_type : str
        差异类型: ``broker_only`` / ``store_only`` / ``qty_mismatch`` /
        ``price_mismatch``.
    broker_net_qty : float
        柜台净持仓.
    store_net_qty : float
        内部净持仓.
    broker_avg_price : float
        柜台均价.
    store_avg_price : float
        内部均价.
    """

    __slots__ = (
        "broker_avg_price",
        "broker_net_qty",
        "diff_type",
        "instrument_id",
        "store_avg_price",
        "store_net_qty",
    )

    def __init__(
        self,
        instrument_id: str,
        diff_type: str,
        broker_net_qty: float,
        store_net_qty: float,
        broker_avg_price: float,
        store_avg_price: float,
    ) -> None:
        self.instrument_id = instrument_id
        self.diff_type = diff_type
        self.broker_net_qty = broker_net_qty
        self.store_net_qty = store_net_qty
        self.broker_avg_price = broker_avg_price
        self.store_avg_price = store_avg_price

    def __repr__(self) -> str:
        return (
            f"PositionDiff({self.instrument_id!r}, {self.diff_type!r}, "
            f"broker_net={self.broker_net_qty:.0f}, store_net={self.store_net_qty:.0f}, "
            f"broker_avg={self.broker_avg_price:.4f}, store_avg={self.store_avg_price:.4f})"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument_id": self.instrument_id,
            "diff_type": self.diff_type,
            "broker_net_qty": self.broker_net_qty,
            "store_net_qty": self.store_net_qty,
            "broker_avg_price": self.broker_avg_price,
            "store_avg_price": self.store_avg_price,
        }
