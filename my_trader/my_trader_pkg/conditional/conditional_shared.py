"""条件单共享类型与状态机 — 从 conditional_orders.py 抽出

解决 conditional_orders.py ↔ conditional_order_eval.py 循环导入问题，
将两者共同依赖的 ConditionalOrderStatus、状态集、状态转换表、校验函数、
条件单 dataclass 定义（TrailingStop / SimpleConditionalOrder）及共享常量集中于此模块。

Phase 7（NT 迁移，2026-08-21）：OCOGroup / BracketOrder 及其专用校验
（_validate_order_dict / _validate_bracket_price_relationship）与 PRICE 触发判定
（check_simple_price_trigger）已随 OCO/Bracket/simple-PRICE 机制删除；NT 侧
nt_conditional_factory 仍从本模块导入 _SIMPLE_TRIGGER_PRICE_ABOVE/_BELOW 常量
（NT 工厂四象限映射），故 PRICE 触发常量保留。

抽取自:
  - ConditionalOrderStatus (Enum)
  - _TERMINAL_STATUSES / _CLEANUP_STATUSES / _EVENT_TERMINAL_STATUSES / _ACTIVE_STATUSES
  - _VALID_STATUS_TRANSITIONS
  - _validate_status_transition
  - conditional_orders.py 全部 dataclass 与校验函数 (A-01 循环依赖修复, 2026-05-10)
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.quote_utils import is_non_negative_finite
from my_trader_pkg.market.trading_session import is_trading_day_strict

# 条件单引擎通用 NAUTILUS_AVAILABLE 哨兵：内联自 adapters/huaxin/execution_shared
try:
    from nautilus_trader.model import OrderSide

    NAUTILUS_AVAILABLE = True
except ImportError:
    NAUTILUS_AVAILABLE = False

logger = logging.getLogger(__name__)

# 内部 sentinel：在 _trigger_trailing_stop 锁内原子抢占 stop_client_order_id 槽位，
# 防止两个并发的触发调用通过相同的版本校验后重复下单。
# submit_limit_order 会用真实 coid 覆盖此值；失败路径必须清除。
# 此常量由 conditional_order_eval.py 设置，conditional_order_persist.py 恢复时识别并跳过。
_PENDING_COID_SENTINEL = "<PENDING>"


class ConditionalOrderStatus(str, Enum):
    ACTIVE = "ACTIVE"
    TRAILING = "TRAILING"
    TRIGGERING = "TRIGGERING"
    TRIGGERED = "TRIGGERED"
    CANCELLING = "CANCELLING"
    COMPLETED = "COMPLETED"
    BOTH_FILLED = "BOTH_FILLED"
    CANCELED = "CANCELED"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"
    PARTIAL_FAILED = "PARTIAL_FAILED"


_TERMINAL_STATUSES = frozenset(
    {
        ConditionalOrderStatus.COMPLETED,
        ConditionalOrderStatus.CANCELED,
        ConditionalOrderStatus.EXPIRED,
        ConditionalOrderStatus.FAILED,
        ConditionalOrderStatus.PARTIAL_FAILED,
    }
)

# R-11 FIX: BOTH_FILLED 不纳入自动清理 — 需人工对账确认后方可手动删除
# FAILED 同样不纳入自动清理 — 失败原因需要人工排查，自动清理会丢失排查证据。
_CLEANUP_STATUSES = frozenset(
    {
        ConditionalOrderStatus.COMPLETED,
        ConditionalOrderStatus.CANCELED,
        ConditionalOrderStatus.EXPIRED,
        ConditionalOrderStatus.PARTIAL_FAILED,
    }
)

_EVENT_TERMINAL_STATUSES = frozenset(
    {
        ConditionalOrderStatus.COMPLETED,
        ConditionalOrderStatus.BOTH_FILLED,
        ConditionalOrderStatus.CANCELED,
        ConditionalOrderStatus.EXPIRED,
        ConditionalOrderStatus.FAILED,
        ConditionalOrderStatus.PARTIAL_FAILED,
    }
)

_ACTIVE_STATUSES = frozenset(
    {
        ConditionalOrderStatus.ACTIVE,
        ConditionalOrderStatus.TRAILING,
        ConditionalOrderStatus.TRIGGERING,
        ConditionalOrderStatus.TRIGGERED,
        ConditionalOrderStatus.CANCELLING,
    }
)

_FILLED_EVENTS = frozenset({"OrderFilled", "order_filled", "ORDER_FILLED"})
_REJECTED_EVENTS = frozenset({"OrderRejected", "order_rejected", "ORDER_REJECTED"})
_CANCELED_EVENTS = frozenset({"OrderCanceled", "order_canceled", "ORDER_CANCELED"})

_VALID_STATUS_TRANSITIONS: dict[ConditionalOrderStatus, frozenset[ConditionalOrderStatus]] = {
    ConditionalOrderStatus.ACTIVE: frozenset(
        {
            ConditionalOrderStatus.TRAILING,
            ConditionalOrderStatus.TRIGGERING,
            ConditionalOrderStatus.CANCELLING,
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.COMPLETED,
            ConditionalOrderStatus.FAILED,
            ConditionalOrderStatus.EXPIRED,
            ConditionalOrderStatus.PARTIAL_FAILED,  # P0-NEW-11: OCO secondary失败且primary撤销失败
        }
    ),
    ConditionalOrderStatus.TRAILING: frozenset(
        {
            ConditionalOrderStatus.TRIGGERING,
            ConditionalOrderStatus.CANCELLING,
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.FAILED,  # AUDIT-FIX-20260810-03: TRAILING→FAILED
            # 跟踪止损过程中提交止损单失败（网络故障/柜台拒绝）应能转 FAILED。
        }
    ),
    ConditionalOrderStatus.TRIGGERING: frozenset(
        {
            ConditionalOrderStatus.TRIGGERING,  # P3-04 NOTE: 自循环合法 —— 多个并发 on_quote
            # 可同时将同一条件单转为 TRIGGERING，
            # transition_status 对 current==target 返回 True
            # (幂等)，不造成重复状态变更
            ConditionalOrderStatus.TRIGGERED,
            ConditionalOrderStatus.COMPLETED,  # C-11 FIX: OCO 一方在 TRIGGERING 阶段直接成交
            ConditionalOrderStatus.FAILED,
            ConditionalOrderStatus.CANCELLING,
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.ACTIVE,  # P0-03: 风控拒绝回退
            ConditionalOrderStatus.TRAILING,  # P0-03: 风控拒绝(TrailingStop)回退
            ConditionalOrderStatus.PARTIAL_FAILED,  # P0-NEW-11: 提交过程中部分腿失败
            ConditionalOrderStatus.BOTH_FILLED,  # C-10 FIX: 极端竞态路径（双腿同时成交）
        }
    ),
    ConditionalOrderStatus.TRIGGERED: frozenset(
        {
            ConditionalOrderStatus.COMPLETED,
            ConditionalOrderStatus.FAILED,
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.BOTH_FILLED,  # C-10 FIX: 极端竞态路径（双腿同时成交）
        }
    ),
    ConditionalOrderStatus.CANCELLING: frozenset(
        {
            ConditionalOrderStatus.CANCELED,
            ConditionalOrderStatus.BOTH_FILLED,
            ConditionalOrderStatus.FAILED,
            ConditionalOrderStatus.PARTIAL_FAILED,  # P0-NEW-11: 撤销过程中部分腿失败
        }
    ),
    ConditionalOrderStatus.COMPLETED: frozenset(
        {
            ConditionalOrderStatus.BOTH_FILLED,
        }
    ),
    ConditionalOrderStatus.BOTH_FILLED: frozenset(),
    ConditionalOrderStatus.CANCELED: frozenset(),
    ConditionalOrderStatus.EXPIRED: frozenset(),
    ConditionalOrderStatus.FAILED: frozenset(),
    ConditionalOrderStatus.PARTIAL_FAILED: frozenset(),
}


def _validate_status_transition(
    current: ConditionalOrderStatus,
    target: ConditionalOrderStatus,
    cond_id: str = "",
    context: str = "",
) -> bool:
    """校验状态转换是否合法。

    P0-03 FIX: 所有状态转换必须通过此函数校验，非法转换将被记录并拒绝。

    Returns
    -------
    bool : 转换是否合法
    """
    if current == target:
        return True

    allowed = _VALID_STATUS_TRANSITIONS.get(current, frozenset())
    if target in allowed:
        return True

    logger.error(
        "状态机非法转换被拒绝: %s %s -> %s (context=%s)",
        cond_id,
        current.value,
        target.value,
        context,
    )
    return False


def _ensure_version_tracking(obj: Any) -> None:
    """确保对象具有 _version 和 _prev_status 属性（已在 ConditionalOrderBase 构造期初始化）。

    ConditionalOrderBase 通过 dataclass field(default=...) 保证所有条件单对象
    在构造期即持有 _version=0 / _prev_status=None，不再依赖运行时动态注入。

    此函数保留为带外路径的兜底（如 pickle 反序列化、旧 DB 快照等），
    正常路径下恒为 no-op。
    """
    if not hasattr(obj, "_version"):
        object.__setattr__(obj, "_version", 0)
        logger.warning("_ensure_version_tracking: _version 缺失 (非正常路径)")
    if not hasattr(obj, "_prev_status"):
        object.__setattr__(obj, "_prev_status", None)
        logger.warning("_ensure_version_tracking: _prev_status 缺失 (非正常路径)")


def transition_status(
    obj: Any,
    target: ConditionalOrderStatus,
    cond_id: str = "",
    context: str = "",
) -> bool:
    """原子性地执行状态转换：校验 + 转换 + 版本递增。

    C-01/C-03 FIX: 保存旧状态到 _prev_status，供 _publish_update 持久化失败时回滚。
    每次非幂等状态变更递增 _version，使版本号校验生效。
    必须在 mgr._lock 保护下调用。
    返回 True 表示转换成功（含 current == target 的幂等情况）。
    """
    _ensure_version_tracking(obj)
    current = obj.status
    if current == target:
        return True
    if not _validate_status_transition(current, target, cond_id, context):
        return False
    obj._prev_status = current
    obj.status = target
    obj.updated_at_ns = clock.wall_ns()
    obj._version = getattr(obj, "_version", 0) + 1
    return True


def refetch_owner(mgr: Any, owner_type: str, owner_id: str) -> Any | None:
    """从 manager 字典重新查找 owner，避免异步回调闭包操作过期引用。

    异步回调（如 asyncio.Future.add_done_callback）中捕获的闭包变量可能在
    回调实际执行时已过期（对象被删除、替换等）。此函数通过 manager 内部的
    字典实时查找，确保始终获取当前有效的 owner 引用。

    用法::

        _owner_type = type(owner).__name__
        _owner_id = owner.id

        def _on_done(f):
            current = refetch_owner(mgr, _owner_type, _owner_id)
            if current is None:
                return
            ...

    Parameters
    ----------
    mgr : ConditionalOrderManager
    owner_type : 条件单类型名 ("TrailingStop" | "SimpleConditionalOrder")
    owner_id : 条件单 id
    """
    with mgr._lock:
        if owner_type == "TrailingStop":
            return mgr._trailing_stops.get(owner_id)
        elif owner_type == "SimpleConditionalOrder":
            return mgr._simple_orders.get(owner_id)
    return None


# ---------------------------------------------------------------------------
# 参数校验（双层校验共享实现，§6.5 硬性要求）
# 从 conditional_orders.py 迁入 (A-01 循环依赖修复, 2026-05-10)
# ---------------------------------------------------------------------------


def _is_positive_finite_number(x: Any) -> bool:
    if isinstance(x, bool):
        return False
    if not isinstance(x, (int, float)):
        return False
    # F4（第四批独立审计 2026-09-29）：巨整（10**400）float() 抛 OverflowError，
    # 旧实现未捕 ⇒ 构造期（__post_init__ 链）抛非 ValueError，与 fail-closed
    # 契约（非法数量 → False）分叉。
    # 单出口化（L3 棘轮 fail_open_returns 清偿）：转换失败仍按「非法」处置，
    # 语义不变（非法 → False）；失败面留 debug 可见，不再从 except 直接 return。
    f: float | None = None
    try:
        f = float(x)
    except (OverflowError, TypeError, ValueError):
        logger.debug("数量转换失败，按非法处理(fail-closed): %r", x, exc_info=True)
    if f is None:
        return False
    return math.isfinite(f) and f > 0


def _is_positive_integer(x: Any) -> bool:
    if isinstance(x, bool):
        return False
    if not isinstance(x, (int, float)):
        return False
    # F4（同上）：巨整 float() 溢出按非法处理，不再向外抛 OverflowError。
    # 单出口化（L3 棘轮 fail_open_returns 清偿）：语义同 _is_positive_finite_number。
    f: float | None = None
    try:
        f = float(x)
    except (OverflowError, TypeError, ValueError):
        logger.debug("整数转换失败，按非法处理(fail-closed): %r", x, exc_info=True)
    if f is None:
        return False
    if not math.isfinite(f) or f <= 0:
        return False
    return int(f) == f


def _validate_trailing_stop_params(
    *,
    instrument_id: Any,
    side: Any,
    quantity: Any,
    trail_distance: Any,
    trail_pct: Any,
    activation_price: Any,
) -> None:
    """校验 TrailingStop 的入参（含 NaN/Inf 检查）."""
    if not isinstance(instrument_id, str) or not instrument_id:
        raise ValueError(f"instrument_id must be non-empty string, got {instrument_id!r}")
    side_upper = str(side).upper() if side is not None else ""
    if side_upper not in ("LONG", "SHORT"):
        raise ValueError(f"side must be LONG or SHORT, got {side!r}")
    if not _is_positive_integer(quantity):
        raise ValueError(f"quantity must be positive finite integer, got {quantity!r}")
    # D8（申报数量契约差集审计 2026-09-28）：申报腿整手/科创下限补闸 —— 老引擎
    # 创建侧此前零整手校验，非法 BUY 量可建可触发、直到通道闸才被拒。
    # 委托同域工厂权威 validate_buy_lot_for_spec；**本函数的 side 是「被保护的
    # 仓位方向」（LONG/SHORT），不是申报方向** —— 映射以提交侧权威
    # `conditional_order_eval`（LONG→SELL / SHORT→BUY）为准，函数内一并映射。
    from my_trader_pkg.conditional.nt_conditional_factory import validate_buy_lot_for_spec

    validate_buy_lot_for_spec(str(instrument_id), str(side), int(quantity))
    if not _is_positive_finite_number(trail_distance):
        raise ValueError(f"trail_distance must be positive finite number, got {trail_distance!r}")
    if trail_pct is not None and not is_non_negative_finite(trail_pct):
        raise ValueError(f"trail_pct must be non-negative finite number, got {trail_pct!r}")
    if activation_price is not None and not _is_positive_finite_number(activation_price):
        raise ValueError(
            f"activation_price must be positive finite number, got {activation_price!r}"
        )


# ---------------------------------------------------------------------------
# 条件单类型枚举
# ---------------------------------------------------------------------------


class ConditionalOrderType(str, Enum):
    OCO = "OCO"
    BRACKET = "BRACKET"
    TRAILING_STOP = "TRAILING_STOP"
    SIMPLE = "SIMPLE"


# ---------------------------------------------------------------------------
# 简单条件单常量
# ---------------------------------------------------------------------------

_SIMPLE_TRIGGER_PRICE_ABOVE = "PRICE_ABOVE"
_SIMPLE_TRIGGER_PRICE_BELOW = "PRICE_BELOW"
_SIMPLE_TRIGGER_TIME_AT = "TIME_AT"
_SIMPLE_VALID_TRIGGERS = frozenset(
    {_SIMPLE_TRIGGER_PRICE_ABOVE, _SIMPLE_TRIGGER_PRICE_BELOW, _SIMPLE_TRIGGER_TIME_AT}
)
_SIMPLE_ACTION_LIMIT = "LIMIT_ORDER"
_SIMPLE_ACTION_MARKET = "MARKET_ORDER"
_SIMPLE_VALID_ACTIONS = frozenset({_SIMPLE_ACTION_LIMIT, _SIMPLE_ACTION_MARKET})
_SIMPLE_VALID_SIDES = frozenset({"BUY", "SELL"})

_TRADING_MORNING_OPEN = (9, 15)
_TRADING_MORNING_CLOSE = (11, 30)
_TRADING_AFTERNOON_OPEN = (13, 0)
_TRADING_AFTERNOON_CLOSE = (15, 0)


def _is_in_trading_hours(dt: datetime) -> bool:
    """判断给定时间是否在 A 股交易时段内（9:15-11:30, 13:00-15:00）.

    债-09 收敛：原 ``weekday() >= 5`` 周末自判改为交易日历严格闸
    ``is_trading_day_strict``（条件单触发属实盘下单严格场景, 日历不可用
    fail-closed 拒触发, 宁可错杀不可漏放）。
    """
    if not is_trading_day_strict(dt):
        return False
    t = (dt.hour, dt.minute)
    if _TRADING_MORNING_OPEN <= t <= _TRADING_MORNING_CLOSE:
        return True
    return _TRADING_AFTERNOON_OPEN <= t <= _TRADING_AFTERNOON_CLOSE


def _validate_simple_order(order: SimpleConditionalOrder) -> None:
    if not order.instrument_id or not isinstance(order.instrument_id, str):
        raise ValueError("instrument_id 不能为空")
    if order.trigger_type not in _SIMPLE_VALID_TRIGGERS:
        raise ValueError(
            f"非法 trigger_type: {order.trigger_type!r}，合法值: {_SIMPLE_VALID_TRIGGERS}"
        )
    if order.action not in _SIMPLE_VALID_ACTIONS:
        raise ValueError(f"非法 action: {order.action!r}，合法值: {_SIMPLE_VALID_ACTIONS}")
    if order.side not in _SIMPLE_VALID_SIDES:
        raise ValueError(f"非法 side: {order.side!r}，合法值: {_SIMPLE_VALID_SIDES}")
    if not _is_positive_integer(order.quantity):
        raise ValueError(f"quantity 必须为正整数，收到 {order.quantity!r}")
    # D8（申报数量契约差集审计 2026-09-28）：TIME_AT 老引擎创建侧补 BUY 整手闸
    # （SIMPLE_PRICE 工厂路径双点校验，本路径此前缺失，同域不同径）。
    from my_trader_pkg.conditional.nt_conditional_factory import validate_buy_lot_for_spec

    validate_buy_lot_for_spec(order.instrument_id, order.side, int(order.quantity))
    if order.trigger_type in (
        _SIMPLE_TRIGGER_PRICE_ABOVE,
        _SIMPLE_TRIGGER_PRICE_BELOW,
    ) and not _is_positive_finite_number(order.trigger_price):
        raise ValueError(f"价格触发类型 {order.trigger_type} 的 trigger_price 必须为正有限数")
    if order.trigger_type == _SIMPLE_TRIGGER_TIME_AT and (
        not order.trigger_time or not isinstance(order.trigger_time, str)
    ):
        raise ValueError("TIME_AT 触发类型的 trigger_time 不能为空")
    if (
        order.trigger_type == _SIMPLE_TRIGGER_TIME_AT
        and isinstance(order.trigger_time, str)
        and order.trigger_time
    ):
        # R-10 FIX: 创建时校验 trigger_time 可解析，避免运行时每秒报错
        try:
            ts = order.trigger_time.replace(" ", "T")
            if len(ts) <= 8 and "T" not in ts and ":" in ts:
                ts = f"2000-01-01T{ts}"
            datetime.fromisoformat(ts)
        except (ValueError, TypeError) as e:
            raise ValueError(f"trigger_time 格式无效: {order.trigger_time!r} ({e})") from e
    if order.action == _SIMPLE_ACTION_LIMIT and not _is_positive_finite_number(order.price):
        raise ValueError("LIMIT_ORDER 的 price 必须为正有限数")
    if order.expire_at is not None:
        if not isinstance(order.expire_at, (int, float)) or order.expire_at < 0:
            raise ValueError(f"expire_at 必须为非负数，收到 {order.expire_at!r}")
        from my_trader_pkg.common.clock import clock as _clk

        if order.expire_at > 0 and order.expire_at < _clk.wall_sec():
            raise ValueError(f"expire_at 已过期，收到 {order.expire_at!r}")


# ---------------------------------------------------------------------------
# 触发判定纯函数 (G-5 拆分自 conditional_order_eval.py, 2026-06-19)
# is_activated / calc_trail_distance 是无副作用的纯触发判定，只依赖入参与
# 本模块常量、math、logger，不碰 mgr。
# Phase 7（NT 迁移）：check_simple_price_trigger 已随 simple-PRICE 机制删除
# （NT 侧价格触发走 nt_conditional_factory 四象限映射）。
# conditional_order_eval.py 仍 re-export 这两名, 其公共面与所有调用方零改动。
# ---------------------------------------------------------------------------


def is_activated(trail: Any, price: float) -> bool:
    """判断 TrailingStop 是否已激活."""
    if trail.activation_price is None:
        return True
    if trail.side == "LONG":
        return price >= trail.activation_price
    return price <= trail.activation_price


def calc_trail_distance(trail: Any, price: float) -> float:
    """计算 TrailingStop 的实际跟踪距离.

    返回 0.0 表示追踪距离未配置/无效, 调用方应跳过止损逻辑.
    """
    if trail.trail_pct is not None and trail.trail_pct > 0 and math.isfinite(trail.trail_pct):
        return price * (trail.trail_pct / 100.0)
    if (
        trail.trail_distance is not None
        and math.isfinite(trail.trail_distance)
        and trail.trail_distance > 0
    ):
        return trail.trail_distance
    # audit v11 P1: 显式记录, 避免无声返回 0.0 造成"无追踪止损"歧义
    logger.debug(
        "TrailingStop 参数未配置或无效, trail_pct=%s trail_distance=%s",
        getattr(trail, "trail_pct", None),
        getattr(trail, "trail_distance", None),
    )
    return 0.0


# ---------------------------------------------------------------------------
# 条件单数据模型 (从 conditional_orders.py 迁入, A-01 循环依赖修复)
# ---------------------------------------------------------------------------


@dataclass
class ConditionalOrderBase:
    id: str
    type: ConditionalOrderType = ConditionalOrderType.OCO
    status: ConditionalOrderStatus = ConditionalOrderStatus.ACTIVE
    instrument_id: str = ""
    strategy_id: str = ""
    created_at_ns: int = 0
    updated_at_ns: int = 0
    notes: str = ""
    error_message: str | None = None
    _version: int = field(default=0, init=False, repr=False, compare=False)
    _prev_status: ConditionalOrderStatus | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def to_wire(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type.value,
            "status": self.status.value,
            "instrument_id": self.instrument_id,
            "strategy_id": self.strategy_id,
            "created_at_ns": self.created_at_ns,
            "updated_at_ns": self.updated_at_ns,
            "notes": self.notes,
            "error_message": self.error_message,
        }


@dataclass
class TrailingStop(ConditionalOrderBase):
    """Trailing Stop — 跟踪止损单."""

    side: str = "LONG"
    quantity: int = 0
    trail_distance: float = 0.0
    trail_pct: float | None = None
    activation_price: float | None = None
    current_stop_price: float | None = None
    extreme_price: float | None = None
    stop_client_order_id: str | None = None
    position_client_order_id: str | None = None

    def __post_init__(self) -> None:
        self.type = ConditionalOrderType.TRAILING_STOP
        _validate_trailing_stop_params(
            instrument_id=self.instrument_id,
            side=self.side,
            quantity=self.quantity,
            trail_distance=self.trail_distance,
            trail_pct=self.trail_pct,
            activation_price=self.activation_price,
        )
        self.side = str(self.side).upper()
        if self.current_stop_price is not None and not _is_positive_finite_number(
            self.current_stop_price
        ):
            raise ValueError(
                f"current_stop_price must be positive finite number, got {self.current_stop_price!r}"
            )
        if self.extreme_price is not None and not _is_positive_finite_number(self.extreme_price):
            raise ValueError(
                f"extreme_price must be positive finite number, got {self.extreme_price!r}"
            )
        now_ns = clock.wall_ns()
        if not self.created_at_ns:
            self.created_at_ns = now_ns
        if not self.updated_at_ns:
            self.updated_at_ns = now_ns

    def to_wire(self) -> dict[str, Any]:
        base = super().to_wire()
        base.update(
            {
                "side": self.side,
                "quantity": self.quantity,
                "trail_distance": self.trail_distance,
                "trail_pct": self.trail_pct,
                "activation_price": self.activation_price,
                "current_stop_price": self.current_stop_price,
                "extreme_price": self.extreme_price,
                "stop_client_order_id": self.stop_client_order_id,
                "position_client_order_id": self.position_client_order_id,
            }
        )
        return base


@dataclass
class SimpleConditionalOrder(ConditionalOrderBase):
    """简单条件单 — 价格/时间触发后提交限价或市价单."""

    trigger_type: str = ""
    trigger_price: float | None = None
    trigger_time: str | None = None
    action: str = ""
    side: str = ""
    quantity: int = 0
    price: float | None = None
    expire_at: float | None = None
    triggered_at_ns: int = 0
    client_order_id: str | None = None

    def __post_init__(self) -> None:
        self.type = ConditionalOrderType.SIMPLE
        self.side = str(self.side).upper()
        _validate_simple_order(self)
        now_ns = clock.wall_ns()
        if not self.created_at_ns:
            self.created_at_ns = now_ns
        if not self.updated_at_ns:
            self.updated_at_ns = now_ns

    def to_wire(self) -> dict[str, Any]:
        base = super().to_wire()
        base.update(
            {
                "trigger_type": self.trigger_type,
                "trigger_price": self.trigger_price,
                "trigger_time": self.trigger_time,
                "action": self.action,
                "side": self.side,
                "quantity": self.quantity,
                "price": self.price,
                "expire_at": self.expire_at,
                "triggered_at_ns": self.triggered_at_ns,
                "error_message": self.error_message,
                "client_order_id": self.client_order_id,
            }
        )
        return base


# ---------------------------------------------------------------------------
# 共享工具函数
# ---------------------------------------------------------------------------


def log_future_exception(future: Any, tag: str) -> None:
    """记录 Future 异常到日志（asyncio.run_coroutine_threadsafe 回调用）."""

    if future.cancelled():
        return
    exc = future.exception()
    if exc is not None:
        logger.error("Future[%s] 异常: %s", tag, exc)


# ── rc7 类型面缺口（S1/S2/S4 登记）──────────────────────────────────
# rc7 不再向 Python 暴露 OrderEvent / Order 基类、TradingCommand、InvalidStateTrigger。
# 注解统一用 Any，运行时判别用具体类型元组；缺失符号不静默回退到其它 NT 版本。
EVENT_IMPORT_NAMES = (
    "OrderAccepted",
    "OrderCanceled",
    "OrderCancelRejected",
    "OrderDenied",
    "OrderEmulated",
    "OrderExpired",
    "OrderFillVoided",
    "OrderFilled",
    "OrderInitialized",
    "OrderModifyRejected",
    "OrderPendingCancel",
    "OrderPendingUpdate",
    "OrderRejected",
    "OrderReleased",
    "OrderUpdated",
)
_ORDER_EVENT_TYPES = tuple(
    getattr(__import__("nautilus_trader.model", fromlist=[n]), n) for n in EVENT_IMPORT_NAMES
)
ORDER_TYPE_NAMES = (
    "MarketOrder",
    "LimitOrder",
    "StopMarketOrder",
    "StopLimitOrder",
    "MarketIfTouchedOrder",
    "LimitIfTouchedOrder",
    "TrailingStopMarketOrder",
    "TrailingStopLimitOrder",
)
_ORDER_TYPES = tuple(
    getattr(__import__("nautilus_trader.model", fromlist=[n]), n) for n in ORDER_TYPE_NAMES
)
# rc7 无抽象基类：用公共 API 的具体类联合做注解别名（静态检查较强、运行时同元组）。
# 覆盖范围 = 上述 EVENT_IMPORT_NAMES / ORDER_TYPE_NAMES；新增 rc7 具体类时同步两表。
if TYPE_CHECKING:
    from nautilus_trader.model import (
        LimitIfTouchedOrder,
        LimitOrder,
        MarketIfTouchedOrder,
        MarketOrder,
        OrderAccepted,
        OrderCanceled,
        OrderCancelRejected,
        OrderDenied,
        OrderEmulated,
        OrderExpired,
        OrderFilled,
        OrderFillVoided,
        OrderInitialized,
        OrderModifyRejected,
        OrderPendingCancel,
        OrderPendingUpdate,
        OrderRejected,
        OrderReleased,
        OrderUpdated,
        StopLimitOrder,
        StopMarketOrder,
        TrailingStopLimitOrder,
        TrailingStopMarketOrder,
    )

    OrderAny = (
        MarketOrder
        | LimitOrder
        | StopMarketOrder
        | StopLimitOrder
        | MarketIfTouchedOrder
        | LimitIfTouchedOrder
        | TrailingStopMarketOrder
        | TrailingStopLimitOrder
    )
    OrderEventAny = (
        OrderAccepted
        | OrderCanceled
        | OrderCancelRejected
        | OrderDenied
        | OrderEmulated
        | OrderExpired
        | OrderFillVoided
        | OrderFilled
        | OrderInitialized
        | OrderModifyRejected
        | OrderPendingCancel
        | OrderPendingUpdate
        | OrderRejected
        | OrderReleased
        | OrderUpdated
    )
else:
    OrderAny = Any
    OrderEventAny = Any

Order = OrderAny
OrderEvent = OrderEventAny
# rc7 未暴露 TradingCommand（命令对象不可构造）；保留 Any 仅用于历史类型注解，
# 生产命令通道已改为 Strategy.cancel_order/modify_order 回调（见 nt_conditional_bridge）。
TradingCommand = Any


class InvalidStateTrigger(Exception):
    """rc7 未暴露 InvalidStateTrigger（S2 缺口登记）；保留旧 FSM 捕获语义占位。"""
