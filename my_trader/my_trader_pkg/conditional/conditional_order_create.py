# mypy: ignore-errors
"""条件单创建方法 Mixin.

从 conditional_orders.py 提取的创建相关方法，包括：
- _check_conditional_permission
- set_allowed_strategies
- _check_limits
- _check_quantity_limit
- create_trailing_stop
- create_simple_order

Phase 7（NT 迁移，2026-08-21）：create_oco / create_bracket 已随 OCO/Bracket
机制删除（创建路径重锚 NT 侧 NTConditionalManager）。
"""

from __future__ import annotations

import logging

from my_trader_pkg.common import uuid_hex

from my_trader_pkg.conditional.conditional_shared import (
    SimpleConditionalOrder,
    TrailingStop,
    _validate_trailing_stop_params,
)

logger = logging.getLogger(__name__)


class ConditionalCreateMixin:
    """条件单创建方法 Mixin，混入 ConditionalOrderManager 使用."""

    def _check_conditional_permission(self, strategy_id: str, operation: str) -> None:
        """校验策略是否有条件单创建/修改/撤销权限。

        当 self._allowed_strategies 为 None 时不做限制（向后兼容）；
        否则仅允许白名单内的 strategy_id 执行操作。
        """
        if self._allowed_strategies is None:
            return
        if not strategy_id:
            raise PermissionError(
                f"条件单 {operation}: strategy_id 为空，"
                f"白名单策略: {sorted(self._allowed_strategies)!r}"
            )
        if strategy_id not in self._allowed_strategies:
            raise PermissionError(
                f"策略 {strategy_id!r} 无权限执行条件单 {operation}，"
                f"白名单: {sorted(self._allowed_strategies)!r}"
            )

    def set_allowed_strategies(self, allowed: frozenset[str] | None) -> None:
        """动态更新条件单策略白名单。None 表示不限制。"""
        self._allowed_strategies = allowed

    def _check_limits(self, instrument_id: str) -> None:
        # P2-05 NOTE: 当前 per_instrument 限制按类型分别计算 —— 若单一标的
        # 跨 Trailing/Simple 两种类型各有 max_per_instrument 个，可绕过总上限
        # （2×max）。此设计有意为之，因为不同类型的条件单对系统负载不同
        # （Simple 最轻量）。若未来需要严格跨类型限制，可将此方法改为累计所有类型数
        # Phase 7（NT 迁移）：OCO/Bracket 计数项已随机制删除。
        total = len(self._trailing_stops) + len(self._simple_orders)
        if total >= self._max_total:
            raise ValueError(f"条件单总数已达上限 {self._max_total}，无法创建新条件单")
        per_inst = len(self._instrument_trail_index.get(instrument_id, ())) + len(
            self._instrument_simple_index.get(instrument_id, ())
        )
        if per_inst >= self._max_per_instrument:
            raise ValueError(
                f"标的 {instrument_id} 的条件单数已达上限 "
                f"{self._max_per_instrument}，无法创建新条件单"
            )

    def _check_quantity_limit(self, quantity: int) -> None:
        if quantity <= 0:
            raise ValueError(f"数量必须为正整数，got {quantity}")
        if self._max_quantity_per_order > 0 and quantity > self._max_quantity_per_order:
            raise ValueError(f"数量 {quantity} 超过单笔上限 {self._max_quantity_per_order}")

    # ------------------------------------------------------------------
    # 创建条件单
    # ------------------------------------------------------------------
    def create_trailing_stop(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        trail_distance: float,
        trail_pct: float | None = None,
        activation_price: float | None = None,
        strategy_id: str = "",
        notes: str = "",
        source: str = "API",  # P3-01 FIX: 增加来源追溯
        cond_id: str | None = None,
    ) -> TrailingStop:
        self._check_conditional_permission(strategy_id, "create_trailing_stop")
        # 运行时校验（双层校验之运行时层，§6.5 硬性要求）.
        # 含 NaN/Inf 检查——math.isfinite 是兜住 float('nan') <= 0 == False
        # 这种比较绕过的关键.
        _validate_trailing_stop_params(
            instrument_id=instrument_id,
            side=side,
            quantity=quantity,
            trail_distance=trail_distance,
            trail_pct=trail_pct,
            activation_price=activation_price,
        )
        side_upper = side.upper()
        trail_id = cond_id or f"TRAIL-{uuid_hex()[:12]}"
        ts = TrailingStop(
            id=trail_id,
            instrument_id=instrument_id,
            side=side_upper,
            quantity=quantity,
            trail_distance=trail_distance,
            trail_pct=trail_pct,
            activation_price=activation_price,
            strategy_id=strategy_id,
            notes=notes,
        )
        # P1-ITER3-01 FIX: _check_limits 和 _check_quantity_limit 移入锁内，消除 TOCTOU 窗口
        with self._lock:
            self._check_limits(instrument_id)
            self._check_quantity_limit(quantity)
            self._trailing_stops[trail_id] = ts
            self._index_add_trail(ts)
        trail_pct_info = f", trail_pct={trail_pct}%" if trail_pct else ""
        activation_info = f", activation={activation_price}" if activation_price else ""
        logger.info(
            "Trailing Stop 已创建: id=%s, inst=%s, side=%s, qty=%s, distance=%s%s%s, source=%s",
            trail_id,
            instrument_id,
            side,
            quantity,
            trail_distance,
            trail_pct_info,
            activation_info,
            source,
        )
        self._publish_update(ts)
        self._audit(
            "CREATED", trail_id, ts.type.value, instrument_id, strategy_id, source=source
        )  # P3-01 FIX: 传入来源
        return ts

    def create_simple_order(
        self,
        instrument_id: str,
        trigger_type: str,
        side: str,
        quantity: int,
        action: str = "LIMIT_ORDER",
        trigger_price: float | None = None,
        trigger_time: str | None = None,
        price: float | None = None,
        expire_at: float | None = None,
        strategy_id: str = "",
        notes: str = "",
        source: str = "API",  # P3-01 FIX: 增加来源追溯
        cond_id: str | None = None,
    ) -> SimpleConditionalOrder:
        """创建简单条件单（TIME_AT）.

        运行时校验（双层校验之运行时层）.dataclass.__post_init__
        会复核一遍——两层独立把关.

        Phase 7（NT 迁移）：PRICE_ABOVE / PRICE_BELOW 创建已重锚 NT 侧
        NTConditionalManager（handler 层按 trigger_type 路由），旧引擎
        仅保留 TIME_AT 时间条件单创建。
        """
        self._check_conditional_permission(strategy_id, "create_simple_order")
        simple_id = cond_id or f"SIMPLE-{uuid_hex()[:12]}"
        obj = SimpleConditionalOrder(
            id=simple_id,
            instrument_id=instrument_id,
            trigger_type=trigger_type,
            trigger_price=trigger_price,
            trigger_time=trigger_time,
            action=action,
            side=side,
            quantity=quantity,
            price=price,
            expire_at=expire_at,
            strategy_id=strategy_id,
            notes=notes,
        )
        # P1-ITER3-01 FIX: _check_limits 和 _check_quantity_limit 移入锁内，消除 TOCTOU 窗口
        with self._lock:
            self._check_limits(instrument_id)
            self._check_quantity_limit(quantity)
            self._simple_orders[simple_id] = obj
            self._index_add_simple(obj)
        logger.info(
            "SimpleConditionalOrder 已创建: id=%s, inst=%s, trigger=%s/%s, action=%s/%s, qty=%d, source=%s",
            simple_id,
            instrument_id,
            trigger_type,
            trigger_price or trigger_time,
            action,
            side,
            quantity,
            source,
        )
        self._publish_update(obj)
        self._audit(
            "CREATED", simple_id, obj.type.value, instrument_id, strategy_id, source=source
        )  # P3-01 FIX: 传入来源
        return obj
