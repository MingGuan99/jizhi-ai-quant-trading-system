"""回测条件单 —— NT 映射与注入层（binder）。

R2-08 / T04。设计依据 §1.3 动线 + §8（T04 强制探针实测回写）。

核心语义（设计 §1.3 A1 裁决）
----------------------------
**触发锚点 = 该策略本笔入场成交价（entry fill price）**。条件单在入场成交回报里现场
按 ``OrderFilled.last_px`` 计算绝对触发价与绝对数量，然后挂到柜台。

实测裁定（§8.3 / §8.4）
-----------------------
- 订单**一律以 `emulation_trigger=TriggerType.NO_TRIGGER` 构建**（柜台侧触发）。
  本地 OrderEmulator 在 bar-only 回测下实测永不触发（三种仿真触发全停 `EMULATED`）。
- 本批只支持 `stop_loss`（→`StopMarketOrder`）与 `take_profit`（→`LimitIfTouchedOrder`）；
  `trailing_stop` 已在 spec 层拒绝（实测证否）。
- **不注册** OrderEmulator：`BacktestEngine` 的 `NautilusKernel` 已自带并随 `start()` 启动。

诚实降级（§8.6）
----------------
任何未挂出的条目都会进 :class:`ConditionalApplication` 结果，**不得静默消失**：

- ``ANCHOR_UNDEFINED``：全程无入场成交（纯信号回测）→ 无锚点，拒绝猜。
- ``BUILD_FAILED``：工厂构建期拒绝（如整手口径）→ 带工厂原始信息。
- ``REJECTED``：订单被 OMS/风控/业务守卫拒（如 A 股 T+1 当日卖出）→ 带拒因。
  含**异步**拒单（EXEC-A 审计 2026-09-28）：``submit_order`` 返回之后的
  ``OrderDenied`` / ``OrderRejected`` 事件（如 NT Price 精度校验）经注入的
  ``on_order_denied`` / ``on_order_rejected`` 回写 ``PLACED → REJECTED``。

注入方式与 ``adapters/backtest_guard_injection.attach_business_guard`` 同款
（实例方法遮蔽 + 链式调用原实现），不引入全局状态。
"""

from __future__ import annotations

import logging
from dataclasses import asdict
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.conditional.backtest_conditional_plan import ConditionalOrderSpec
from my_trader_pkg.conditional.backtest_conditional_plan import ConditionalPlan
from my_trader_pkg.conditional.backtest_conditional_plan import REJECT_ANCHOR_UNDEFINED
from my_trader_pkg.conditional.backtest_conditional_plan import _KIND_STOP_LOSS
from my_trader_pkg.conditional.backtest_conditional_plan import (
    ConditionalOrderRejection,
)

logger = logging.getLogger(__name__)

#: 结果条目状态词表（沿用仓内降级词表风格，只用既有词，不造新词）。
STATUS_PLACED = "PLACED"
STATUS_ANCHOR_UNDEFINED = "ANCHOR_UNDEFINED"
STATUS_BUILD_FAILED = "BUILD_FAILED"
STATUS_REJECTED = "REJECTED"

_TRIGGER_ABOVE = "PRICE_ABOVE"
_TRIGGER_BELOW = "PRICE_BELOW"
_ACTION_MARKET = "MARKET_ORDER"
_ACTION_LIMIT = "LIMIT_ORDER"

#: 注入标记：防止同一策略被重复注入（会双倍挂单）。
_ATTR_INSTALLED = "_conditional_orders_installed"


@dataclass
class ConditionalApplication:
    """单条条件单的实际结果（进 ``result["conditional_orders_applied"]``）。"""

    order_id: str
    kind: str
    status: str
    detail: str = ""
    code: str = ""
    client_order_id: str = ""
    trigger_price: float | None = None
    quantity: int | None = None
    anchor_price: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class _ConditionalTracker:
    """运行期累积器：入场成交前只记「待锚定」，成交后逐条挂出。"""

    def __init__(self, plan: ConditionalPlan) -> None:
        self.plan = plan
        self.pending: list[ConditionalOrderSpec] = list(plan.specs)
        self.applied: list[ConditionalApplication] = []
        #: client_order_id → 已登记的 PLACED 记录（引擎异步拒单回写用）。
        self.by_coid: dict[str, ConditionalApplication] = {}
        self.anchored = False

    def mark_anchor_undefined(self) -> None:
        """运行结束仍无入场成交 → 逐条如实登记（不猜锚点）。"""
        for spec in self.pending:
            self.applied.append(
                ConditionalApplication(
                    order_id=spec.order_id,
                    kind=spec.kind,
                    status=STATUS_ANCHOR_UNDEFINED,
                    code=REJECT_ANCHOR_UNDEFINED,
                    detail="全程无入场成交，无法确定触发锚点（拒绝猜）",
                )
            )
        self.pending.clear()


def _build_spec_dict(
    spec: ConditionalOrderSpec,
    *,
    instrument_id: Any,
    quantity: int,
    trigger_price: float,
    anchor_price: float,
) -> dict[str, Any]:
    """规范化条件单 → ``nt_conditional_factory`` 的 spec dict（四象限映射入口）。"""
    if spec.kind == _KIND_STOP_LOSS:
        out = {
            "instrument_id": str(instrument_id),
            "side": spec.side,
            "quantity": quantity,
            "trigger_type": _TRIGGER_BELOW,
            "trigger_price": trigger_price,
            "action": _ACTION_MARKET,
            "client_order_id": f"COND-{spec.order_id}",
        }
    else:
        limit_price = spec.order_price
        if limit_price is None and spec.order_percentage is not None:
            # 显式 order_percentage 以入场成交价为锚点推导限价腿；不能只解析
            # 后忽略，否则请求看似接通但实际仍按触发价挂单。
            # EXEC-A 审计修复（2026-09-28）：推导价须舍入到 A 股 0.01 档（与
            # trigger_price_from 同单源），否则 NT Price 精度校验必拒。
            from my_trader_pkg.conditional.conditional_pct_trigger import (
                round_to_a_share_tick,
            )

            limit_price = round_to_a_share_tick(
                anchor_price * (1.0 + spec.order_percentage / 100.0)
            )
        if limit_price is None:
            # 止盈限价缺省 = 触发价（以触发价挂限价腿）。
            limit_price = trigger_price
        out = {
            "instrument_id": str(instrument_id),
            "side": spec.side,
            "quantity": quantity,
            "trigger_type": _TRIGGER_ABOVE,
            "trigger_price": trigger_price,
            "action": _ACTION_LIMIT,
            "price": limit_price if limit_price is not None else trigger_price,
            "client_order_id": f"COND-{spec.order_id}",
        }
    return out


def _place_all(
    strategy: Any,
    tracker: _ConditionalTracker,
    *,
    instrument_id: Any,
    anchor_price: float,
    entry_qty: int,
) -> None:
    """入场成交后逐条挂出条件单（每条独立 fail-closed，互不拖累）。"""
    from my_trader_pkg.conditional.nt_conditional_factory import build_simple_trigger_order
    from nautilus_trader.model import TriggerType

    for spec in list(tracker.pending):
        try:
            trigger_price = spec.trigger_price_from(anchor_price)
            quantity = spec.quantity_from(entry_qty)
        except ConditionalOrderRejection as e:
            tracker.applied.append(
                ConditionalApplication(
                    order_id=spec.order_id,
                    kind=spec.kind,
                    status=STATUS_ANCHOR_UNDEFINED,
                    code=e.code,
                    detail=e.detail,
                    anchor_price=anchor_price,
                )
            )
            tracker.pending.remove(spec)
            continue

        try:
            order = build_simple_trigger_order(
                _build_spec_dict(
                    spec,
                    instrument_id=instrument_id,
                    quantity=quantity,
                    trigger_price=trigger_price,
                    anchor_price=anchor_price,
                ),
                trader_id=strategy.trader_id,
                # rc7 的 Strategy 只有 strategy_id（1.231 的 Strategy.id 已移除）：
                # 旧写法在 on_order_filled 回调里抛 AttributeError，整条条件单注入
                # 被静默吞掉（applied 恒空），R2-08 三例因此红（2026-10-29 修复）。
                strategy_id=strategy.strategy_id,
                # §8.3 裁决 A2：柜台侧触发（本地仿真触发在 bar-only 回测下实测永不触发）。
                emulation_trigger=TriggerType.NO_TRIGGER,
            )
        except (ValueError, TypeError) as e:
            logger.warning("条件单 %s 构建失败: %s", spec.order_id, e)
            tracker.applied.append(
                ConditionalApplication(
                    order_id=spec.order_id,
                    kind=spec.kind,
                    status=STATUS_BUILD_FAILED,
                    detail=str(e),
                    trigger_price=trigger_price,
                    quantity=quantity,
                    anchor_price=anchor_price,
                )
            )
            tracker.pending.remove(spec)
            continue

        # 提交经 strategy.submit_order（与业务守卫同入口：T+1/涨跌停等既有硬闸不被旁路）。
        # 注入的业务守卫会以 False 表示拒单；异常也必须登记为 REJECTED，
        # 不能把未提交的保护单误报成 PLACED，更不能让 pending 在收尾时伪装成
        # ANCHOR_UNDEFINED。
        try:
            submit_result = strategy.submit_order(order)
        except Exception as e:  # 单条拒单不得中断其余保护单（BLE001 已全局 ignore）
            logger.warning("条件单 %s 提交失败: %s", spec.order_id, e)
            tracker.applied.append(
                ConditionalApplication(
                    order_id=spec.order_id,
                    kind=spec.kind,
                    status=STATUS_REJECTED,
                    detail=str(e),
                    trigger_price=trigger_price,
                    quantity=quantity,
                    anchor_price=anchor_price,
                )
            )
            tracker.pending.remove(spec)
            continue
        if submit_result is False:
            tracker.applied.append(
                ConditionalApplication(
                    order_id=spec.order_id,
                    kind=spec.kind,
                    status=STATUS_REJECTED,
                    detail="strategy.submit_order 返回 False",
                    trigger_price=trigger_price,
                    quantity=quantity,
                    anchor_price=anchor_price,
                )
            )
            tracker.pending.remove(spec)
            continue
        tracker.applied.append(
            ConditionalApplication(
                order_id=spec.order_id,
                kind=spec.kind,
                status=STATUS_PLACED,
                client_order_id=str(order.client_order_id),
                trigger_price=trigger_price,
                quantity=quantity,
                anchor_price=anchor_price,
            )
        )
        # EXEC-A 审计修复（2026-09-28）：submit_order 接收 ≠ 终局 —— 引擎侧
        # OMS/风控/价格精度校验的拒单以 OrderDenied/OrderRejected 事件**异步**
        # 回报（实证：OrderDenied precision 4 > 2 发生后结果面仍报 PLACED）。
        # 登记 coid → 记录引用，供注入的 on_order_denied/on_order_rejected 回写。
        tracker.by_coid[str(order.client_order_id)] = tracker.applied[-1]
        tracker.pending.remove(spec)
    tracker.anchored = True


def attach_conditional_orders(strategy: Any, plan: ConditionalPlan) -> _ConditionalTracker:
    """把条件单计划注入策略（包装 ``on_order_filled``）。

    必须在 ``engine.run()`` **之前**调用。返回 tracker；运行结束后取
    ``tracker.applied`` 即 ``result["conditional_orders_applied"]`` 的内容。

    ``plan`` 为空时直接返回空 tracker（不包装，零行为变化）。
    """
    tracker = _ConditionalTracker(plan)
    if not plan:
        return tracker

    if getattr(strategy, _ATTR_INSTALLED, False):
        # 幂等：重复注入会双倍挂单，宁可显式告警也不静默叠加。
        logger.warning("策略 %s 已注入条件单，跳过重复注入", getattr(strategy, "strategy_id", "?"))
        return tracker

    orig_on_filled = getattr(strategy, "on_order_filled", None)
    orig_on_denied = getattr(strategy, "on_order_denied", None)
    orig_on_rejected = getattr(strategy, "on_order_rejected", None)

    def _note_engine_rejection(event: Any) -> None:
        """引擎异步拒单（DENIED/REJECTED）回写已 PLACED 的条件单记录。

        §8.6 诚实降级承诺「REJECTED：被 OMS/风控/业务守卫拒 → 带拒因」——
        该拒单发生在 ``strategy.submit_order`` 返回**之后**（如 NT Price 精度
        校验 ``precision 4 > 2``），修前结果面谎报 PLACED。非本计划 coid
        （策略自有单）与本计划无关，不动。
        """
        try:
            coid = str(getattr(event, "client_order_id", "") or "")
            record = tracker.by_coid.get(coid)
            if record is None or record.status != STATUS_PLACED:
                return
            reason = str(getattr(event, "reason", "") or "").strip() or "引擎拒单（无理由文本）"
            record.status = STATUS_REJECTED
            record.detail = f"引擎/OMS 异步拒单: {reason}"
            logger.warning(
                "条件单 %s（%s）提交后被引擎拒：%s",
                record.order_id,
                coid,
                reason,
            )
        except Exception:  # 注入器不得打断回测主循环（BLE001 已全局 ignore）
            logger.warning("条件单注入器拒单回写异常", exc_info=True)

    def on_order_filled(event: Any) -> None:
        if orig_on_filled is not None:
            orig_on_filled(event)
        try:
            order_side = event.order_side
            from nautilus_trader.model import OrderSide

            if order_side != OrderSide.BUY or tracker.anchored:
                return
            anchor_price = float(event.last_px)
            entry_qty = int(event.last_qty)
            _place_all(
                strategy,
                tracker,
                instrument_id=event.instrument_id,
                anchor_price=anchor_price,
                entry_qty=entry_qty,
            )
        except Exception:  # 注入器不得打断回测主循环（BLE001 已全局 ignore）
            logger.warning("条件单注入器 on_order_filled 异常", exc_info=True)

    def on_order_denied(event: Any) -> None:
        if orig_on_denied is not None:
            orig_on_denied(event)
        _note_engine_rejection(event)

    def on_order_rejected(event: Any) -> None:
        if orig_on_rejected is not None:
            orig_on_rejected(event)
        _note_engine_rejection(event)

    strategy.on_order_filled = on_order_filled
    strategy.on_order_denied = on_order_denied
    strategy.on_order_rejected = on_order_rejected
    setattr(strategy, _ATTR_INSTALLED, True)
    return tracker


__all__ = [
    "STATUS_ANCHOR_UNDEFINED",
    "STATUS_BUILD_FAILED",
    "STATUS_PLACED",
    "STATUS_REJECTED",
    "ConditionalApplication",
    "attach_conditional_orders",
]
