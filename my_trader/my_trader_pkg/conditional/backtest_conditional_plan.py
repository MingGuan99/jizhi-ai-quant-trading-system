"""回测条件单 —— 纯 spec 层（规划与校验，**不 import nautilus_trader**）。

R2-08 / T04。设计依据
``docs/audit-archive/platform-gap-r2-20260916/R2剩余四项_增量设计_20260918.md``
§1.3–§1.4，并已按 §8（T04 强制探针实测回写）改判：

- §8.3 裁决 A2 改判：条件单一律以 ``emulation_trigger=NO_TRIGGER``（柜台侧触发）构建。
  本地 OrderEmulator 在 bar-only 回测下**实测永不触发**（DEFAULT/BID_ASK/LAST_PRICE
  全停在 ``EMULATED``），故本层不做任何仿真触发假设。
- §8.4 裁决 A3 改判：``trailing_stop`` **实测证否**（柜台侧只到 ACCEPTED 永不成交），
  本批一律拒绝。

本模块的存在理由：Web / AI 层需要在**不引入 NT 依赖**的前提下完成边界拒绝
（fail-closed），把畸形请求挡在 IPC 之外，而不是送到 Engine 侧被静默丢弃。

分层职责
--------
- 本层：wire ``conditional_orders[]`` → 规范化 spec + **提交期**校验（§1.4 拒绝码）。
- ``backtest_conditional_binder``：NT 映射与注入（构建订单、按入场成交价锚定、挂单）。
- 运行时才可知的结果（``ANCHOR_UNDEFINED`` 等）由 binder 写入
  ``result["conditional_orders_applied"]`` —— 提交期**无法**判定是否会产生入场成交，
  故不是 HTTP 400 的合法候选（设计 §1.4 该行的可判定性修正，见 §8.6）。
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any

# ---------------------------------------------------------------------------
# 拒绝码（设计 §1.4；前缀风格沿用既有 CONDITIONAL_ORDER_*）
# ---------------------------------------------------------------------------

REJECT_TRAILING_UNSUPPORTED = "CONDITIONAL_ORDER_TRAILING_UNSUPPORTED"
REJECT_TIME_TRIGGER_UNSUPPORTED = "CONDITIONAL_ORDER_TIME_TRIGGER_UNSUPPORTED"
REJECT_ANCHOR_UNDEFINED = "CONDITIONAL_ORDER_ANCHOR_UNDEFINED"
REJECT_SIDE_INVALID = "CONDITIONAL_ORDER_SIDE_INVALID"
REJECT_QUANTITY_INVALID = "CONDITIONAL_ORDER_QUANTITY_INVALID"
REJECT_AUCTIONS_UNSUPPORTED = "CONDITIONAL_ORDER_AUCTIONS_UNSUPPORTED"
REJECT_DUPLICATE_ID = "CONDITIONAL_ORDER_DUPLICATE_ID"
REJECT_LOT_INVALID = "CONDITIONAL_ORDER_LOT_INVALID"
REJECT_TOO_MANY = "CONDITIONAL_ORDER_TOO_MANY"

ALL_REJECT_CODES = (
    REJECT_TRAILING_UNSUPPORTED,
    REJECT_TIME_TRIGGER_UNSUPPORTED,
    REJECT_ANCHOR_UNDEFINED,
    REJECT_SIDE_INVALID,
    REJECT_QUANTITY_INVALID,
    REJECT_AUCTIONS_UNSUPPORTED,
    REJECT_DUPLICATE_ID,
    REJECT_LOT_INVALID,
    REJECT_TOO_MANY,
)

#: 提交期可判定（⇒ HTTP 400）的拒绝码。``ANCHOR_UNDEFINED`` **不在其中** ——
#: 「是否产生入场成交」在提交期不可知，只能在运行时判定并写入结果（不得伪装成 400）。
SUBMIT_TIME_REJECT_CODES = tuple(c for c in ALL_REJECT_CODES if c != REJECT_ANCHOR_UNDEFINED)

#: 一次性条件单条数上限（设计 §1.4：防请求体放大）。
MAX_CONDITIONAL_ORDERS = 20

#: 触发锚点策略（设计 §1.3 A1 裁决）：唯一锚点 = 该策略本笔入场成交价。
ANCHOR_ENTRY_FILL = "entry_fill"

_KIND_STOP_LOSS = "stop_loss"
_KIND_TAKE_PROFIT = "take_profit"
_KIND_TRAILING_STOP = "trailing_stop"
_KINDS = (_KIND_STOP_LOSS, _KIND_TAKE_PROFIT, _KIND_TRAILING_STOP)

#: 每种 type 的语义方向（设计 §1.4：``side`` 与 ``type`` 冲突即下错单）。
_EXPECTED_SIDE = {
    _KIND_STOP_LOSS: "SELL",
    _KIND_TAKE_PROFIT: "SELL",
    _KIND_TRAILING_STOP: "SELL",
}

#: ``trigger_type`` 里明确不支持的时间触发（``nt_conditional_factory`` 亦 ValueError）。
_WIRE_TIME_TRIGGER = "TIME_AT"


class ConditionalOrderRejection(Exception):
    """提交期拒绝（fail-closed）。``code`` 为设计 §1.4 稳定词表之一。"""

    def __init__(self, code: str, detail: str) -> None:
        if code not in ALL_REJECT_CODES:
            raise ValueError(f"未知拒绝码: {code!r}")
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class ConditionalOrderSpec:
    """规范化后的单条条件单（绝对量或相对量**二者保留原形**，运行时再解析）。"""

    order_id: str
    kind: str
    side: str
    quantity: int | None
    quantity_percentage: float | None
    trigger_price: float | None
    trigger_percentage: float | None
    order_price: float | None
    order_percentage: float | None
    active_on_open: bool

    @property
    def needs_anchor(self) -> bool:
        """是否需要运行时锚点（入场成交价）才能算出绝对触发价。"""
        return self.trigger_price is None

    def trigger_price_from(self, anchor_price: float) -> float:
        """按入场成交价锚点解析绝对触发价（设计 §1.3 A1）。

        止损：``anchor × (1 − trigger_percentage/100)``；止盈：``anchor × (1 + pct/100)``。

        EXEC-A 审计修复（2026-09-28）：**百分比推导价必须舍入到 A 股 0.01 档**
        （半进位，单源 ``conditional_pct_trigger.round_to_a_share_tick``）。
        修前裸 float（如 10.01×0.98=9.8098）被 NT 按 4 位精度构建 Price，
        对 instrument 精度 2 的校验必拒（OrderDenied: precision 4 > 2）⇒
        百分比触发的回测条件单全部静默失效。用户显式给的绝对 ``trigger_price``
        **不**代为改价（保持原样，非法精度由引擎诚实拒并回写 REJECTED）。
        """
        if self.trigger_price is not None:
            return self.trigger_price
        if not math.isfinite(anchor_price) or anchor_price <= 0:
            raise ConditionalOrderRejection(
                REJECT_ANCHOR_UNDEFINED, f"锚点价非法: {anchor_price!r}"
            )
        if self.trigger_percentage is None:
            raise ConditionalOrderRejection(
                REJECT_ANCHOR_UNDEFINED, f"条件单 {self.order_id} 既无绝对价也无百分比"
            )
        from my_trader_pkg.conditional.conditional_pct_trigger import round_to_a_share_tick

        ratio = self.trigger_percentage / 100.0
        factor = 1.0 - ratio if self.kind == _KIND_STOP_LOSS else 1.0 + ratio
        raw = anchor_price * factor
        if not math.isfinite(raw) or raw <= 0:
            raise ConditionalOrderRejection(
                REJECT_ANCHOR_UNDEFINED,
                f"条件单 {self.order_id} 百分比 {self.trigger_percentage}% 推出非正触发价 {raw}",
            )
        px = round_to_a_share_tick(raw)
        if not math.isfinite(px) or px <= 0:
            raise ConditionalOrderRejection(
                REJECT_ANCHOR_UNDEFINED,
                f"条件单 {self.order_id} 百分比 {self.trigger_percentage}% "
                f"舍入后非正触发价 {px}（推导值 {raw}）",
            )
        return px

    def quantity_from(self, entry_qty: int) -> int:
        """按入场成交量解析绝对数量（相对量口径：``entry_qty × pct/100`` 向下取整）。"""
        if self.quantity is not None:
            return self.quantity
        if self.quantity_percentage is None:
            raise ConditionalOrderRejection(
                REJECT_QUANTITY_INVALID, f"条件单 {self.order_id} 数量口径缺失"
            )
        if entry_qty <= 0:
            raise ConditionalOrderRejection(
                REJECT_QUANTITY_INVALID,
                f"条件单 {self.order_id} 入场成交量非法: {entry_qty!r}",
            )
        quantity = int(entry_qty * self.quantity_percentage / 100.0)
        if quantity <= 0:
            raise ConditionalOrderRejection(
                REJECT_QUANTITY_INVALID,
                f"条件单 {self.order_id} 按百分比折算后数量为零: {self.quantity_percentage}%",
            )
        return quantity


@dataclass(frozen=True)
class ConditionalPlan:
    """一次回测运行的条件单计划（不可变；锚点策略固定为入场成交价）。"""

    specs: tuple[ConditionalOrderSpec, ...]
    anchor_policy: str = ANCHOR_ENTRY_FILL

    def __bool__(self) -> bool:  # 空计划为假，便于调用方短路
        return bool(self.specs)

    def __len__(self) -> int:
        return len(self.specs)


# ---------------------------------------------------------------------------
# 提交期校验（fail-closed；先于 IPC 转发执行）
# ---------------------------------------------------------------------------


def _as_float(value: Any, field: str, order_id: str, code: str) -> float | None:
    """字段 → float；``None``/空串 → ``None``。类型/数值非法按 ``code`` fail-closed。"""
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ConditionalOrderRejection(
            code, f"条件单 {order_id} 字段 {field} 类型非法: {type(value).__name__}"
        )
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError) as e:
        # F2（第四批独立审计 2026-09-29）：401 位 JSON 整数使 float() 抛
        # OverflowError，旧 except 只捕 TypeError/ValueError ⇒ 逃出本模块
        # （消费方 backtest_common 只捕 ConditionalOrderRejection）→ FastAPI 500。
        # 同族 xttrader_convenience(#4655)/service(QC-C2) 均已捕 OverflowError。
        raise ConditionalOrderRejection(
            code, f"条件单 {order_id} 字段 {field} 非数值: {value!r}"
        ) from e
    if not math.isfinite(parsed):
        raise ConditionalOrderRejection(
            code, f"条件单 {order_id} 字段 {field} 必须为有限数: {value!r}"
        )
    return parsed


def _as_quantity(value: Any, order_id: str) -> int | None:
    """解析正整数绝对数量，不截断小数或放行非有限值。"""
    parsed = _as_float(value, "quantity", order_id, REJECT_QUANTITY_INVALID)
    if parsed is None:
        return None
    if not parsed.is_integer() or parsed <= 0:
        raise ConditionalOrderRejection(
            REJECT_QUANTITY_INVALID,
            f"条件单 {order_id} quantity 必须为正整数: {value!r}",
        )
    return int(parsed)


def _check_lot(symbol: str, side: str, quantity: int, order_id: str) -> None:
    """A 股买入整手校验（口径对齐 XT-09 唯一权威源）。

    权威实现：``adapters/xtquant/xttrader_converter.py::validate_a_share_buy_lot``
    （本层不得 import 通道专用层，故按同口径用共享 ``adapters.common.a_share_market_rules``
    原语实现；``tests/test_r2_08_conditional_plan.py`` 有与工厂实现的**一致性钉子**）。
    卖出零股合法，不校验。
    """
    if side != "BUY":
        return
    from my_trader_pkg.adapters.common.a_share_market_rules import classify_board
    from my_trader_pkg.adapters.common.a_share_market_rules import is_sse_star_instrument

    upper = symbol.upper()
    if not (
        upper.endswith(".SH")
        or upper.endswith(".SZ")
        or upper.endswith(".XSHG")
        or upper.endswith(".XSHE")
    ):
        return
    if classify_board(upper) == "CB":
        if quantity % 10 != 0:
            raise ConditionalOrderRejection(
                REJECT_LOT_INVALID,
                f"条件单 {order_id} 可转债数量非 10 张整数倍: {quantity}",
            )
        return
    if upper.endswith((".SH", ".XSHG")) and is_sse_star_instrument(upper):
        if quantity < 200:
            raise ConditionalOrderRejection(
                REJECT_LOT_INVALID,
                f"条件单 {order_id} 科创板买入不足 200 份: {quantity}",
            )
        return
    if quantity % 100 != 0:
        raise ConditionalOrderRejection(
            REJECT_LOT_INVALID, f"条件单 {order_id} 买入数量非整手: {quantity}"
        )


def _parse_one(raw: Any, index: int, symbol: str) -> ConditionalOrderSpec:
    if not isinstance(raw, dict):
        raise ConditionalOrderRejection(
            REJECT_SIDE_INVALID, f"conditional_orders[{index}] 不是对象"
        )
    order_id = str(raw.get("id") or f"cond-{index}")

    kind = str(raw.get("type") or "").strip().lower()
    if kind not in _KINDS:
        raise ConditionalOrderRejection(
            REJECT_SIDE_INVALID, f"条件单 {order_id} 类型非法: {raw.get('type')!r}"
        )
    if kind == _KIND_TRAILING_STOP:
        # 设计 §8.4：实测证否（柜台侧只到 ACCEPTED 永不成交），本轮一律拒绝。
        raise ConditionalOrderRejection(
            REJECT_TRAILING_UNSUPPORTED,
            f"条件单 {order_id} 追踪止损经实测不可用（T04-P1 证否）",
        )

    trigger_type = str(raw.get("trigger_type") or "").strip().upper()
    if trigger_type == _WIRE_TIME_TRIGGER:
        raise ConditionalOrderRejection(
            REJECT_TIME_TRIGGER_UNSUPPORTED, f"条件单 {order_id} 时间触发不支持"
        )

    if raw.get("active_on_open"):
        raise ConditionalOrderRejection(
            REJECT_AUCTIONS_UNSUPPORTED,
            f"条件单 {order_id} active_on_open=true（集合竞价激活无模拟支撑）",
        )

    side = str(raw.get("side") or _EXPECTED_SIDE[kind]).strip().upper()
    if side != _EXPECTED_SIDE[kind]:
        raise ConditionalOrderRejection(
            REJECT_SIDE_INVALID,
            f"条件单 {order_id} 方向 {side} 与类型 {kind} 语义冲突（应为 {_EXPECTED_SIDE[kind]}）",
        )

    quantity = _as_quantity(raw.get("quantity"), order_id)
    quantity_percentage = _as_float(
        raw.get("quantity_percentage"),
        "quantity_percentage",
        order_id,
        REJECT_QUANTITY_INVALID,
    )
    if quantity is None and quantity_percentage is None:
        raise ConditionalOrderRejection(
            REJECT_QUANTITY_INVALID, f"条件单 {order_id} quantity 与 quantity_percentage 均缺失"
        )
    if quantity_percentage is not None and not (0 < quantity_percentage <= 100):
        raise ConditionalOrderRejection(
            REJECT_QUANTITY_INVALID,
            f"条件单 {order_id} quantity_percentage 越界 (0,100]: {quantity_percentage}",
        )

    trigger_price = _as_float(
        raw.get("trigger_price"), "trigger_price", order_id, REJECT_ANCHOR_UNDEFINED
    )
    trigger_percentage = _as_float(
        raw.get("trigger_percentage"),
        "trigger_percentage",
        order_id,
        REJECT_ANCHOR_UNDEFINED,
    )
    if trigger_price is None and trigger_percentage is None:
        raise ConditionalOrderRejection(
            REJECT_ANCHOR_UNDEFINED,
            f"条件单 {order_id} 触发口径缺失（绝对值与百分比均未给）",
        )
    if trigger_price is not None and trigger_price <= 0:
        raise ConditionalOrderRejection(
            REJECT_ANCHOR_UNDEFINED, f"条件单 {order_id} trigger_price 非正: {trigger_price}"
        )
    if trigger_percentage is not None and not (0 < trigger_percentage < 100):
        raise ConditionalOrderRejection(
            REJECT_ANCHOR_UNDEFINED,
            f"条件单 {order_id} trigger_percentage 越界 (0,100): {trigger_percentage}",
        )

    if quantity is not None:
        _check_lot(symbol, side, quantity, order_id)

    return ConditionalOrderSpec(
        order_id=order_id,
        kind=kind,
        side=side,
        quantity=quantity,
        quantity_percentage=quantity_percentage,
        trigger_price=trigger_price,
        trigger_percentage=trigger_percentage,
        order_price=_as_float(
            raw.get("order_price"), "order_price", order_id, REJECT_ANCHOR_UNDEFINED
        ),
        order_percentage=_as_float(
            raw.get("order_percentage"),
            "order_percentage",
            order_id,
            REJECT_ANCHOR_UNDEFINED,
        ),
        active_on_open=False,
    )


def parse_conditional_orders(raw: Any, *, symbol: str) -> ConditionalPlan:
    """wire ``conditional_orders[]`` → :class:`ConditionalPlan`，逐项 fail-closed。

    Raises
    ------
    ConditionalOrderRejection
        ``code`` ∈ :data:`SUBMIT_TIME_REJECT_CODES` 之一。调用方（Web 边界）应转
        HTTP 400 并把 ``code`` 放进响应体，**不得**静默丢弃或忽略该字段。
    """
    if raw in (None, "", [], {}):
        return ConditionalPlan(specs=())
    if not isinstance(raw, list):
        raise ConditionalOrderRejection(
            REJECT_SIDE_INVALID, f"conditional_orders 必须是数组，实为 {type(raw).__name__}"
        )
    if len(raw) > MAX_CONDITIONAL_ORDERS:
        raise ConditionalOrderRejection(
            REJECT_TOO_MANY,
            f"条件单条数 {len(raw)} 超过上限 {MAX_CONDITIONAL_ORDERS}",
        )

    specs: list[ConditionalOrderSpec] = []
    seen: set[str] = set()
    for index, item in enumerate(raw):
        if not isinstance(item, dict) or not item:
            raise ConditionalOrderRejection(
                REJECT_SIDE_INVALID, f"conditional_orders[{index}] 为空项"
            )
        spec = _parse_one(item, index, symbol)
        if spec.order_id in seen:
            raise ConditionalOrderRejection(REJECT_DUPLICATE_ID, f"条件单 id 重复: {spec.order_id}")
        seen.add(spec.order_id)
        specs.append(spec)
    return ConditionalPlan(specs=tuple(specs))


__all__ = [
    "ALL_REJECT_CODES",
    "ANCHOR_ENTRY_FILL",
    "ConditionalOrderRejection",
    "ConditionalOrderSpec",
    "ConditionalPlan",
    "MAX_CONDITIONAL_ORDERS",
    "REJECT_ANCHOR_UNDEFINED",
    "REJECT_AUCTIONS_UNSUPPORTED",
    "REJECT_DUPLICATE_ID",
    "REJECT_LOT_INVALID",
    "REJECT_QUANTITY_INVALID",
    "REJECT_SIDE_INVALID",
    "REJECT_TIME_TRIGGER_UNSUPPORTED",
    "REJECT_TOO_MANY",
    "REJECT_TRAILING_UNSUPPORTED",
    "SUBMIT_TIME_REJECT_CODES",
    "parse_conditional_orders",
]
