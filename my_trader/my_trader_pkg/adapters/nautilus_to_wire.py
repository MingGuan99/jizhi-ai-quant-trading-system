"""NautilusTrader 事件 → wire schema 字段映射.

为什么需要单独一层
------------------
NautilusTrader 的 OrderEvent / PositionEvent.to_dict() 输出的字段名和我们
``my_trader_pkg/ipc/wire_schema.py`` 锁定的前端契约不同：

  NT side                    wire side
  ─────────────────────────  ───────────────────
  client_order_id            order_id        ← wire 取 client_order_id 作主键
  order_side                 side
  last_px (OrderFilled)      avg_fill_price
  last_qty (OrderFilled)     filled_quantity
  ts_event                   timestamp_ns
  type=OrderFilled           status="FILLED"
  reason (OrderRejected)     rejection_reason
  commission="0.00 USD"      commission=0.0  ← Money 字符串需解析
  signed_qty (Position)      → 取绝对值给 quantity，符号决定 side
  ...

不在桥里直接重命名 NT dict，是为了：
  1. NT dict 字段会随版本演进；映射逻辑集中后只改这一处
  2. 烟雾测试可以独立验证映射正确性，不依赖整条 IPC 链路
  3. 前端拿到的永远是 wire 字段，不会因为升级 NautilusTrader 突然多/少几个字段

未发布的事件
-----------
NT 内部事件（OrderInitialized / OrderEmulated / OrderReleased / OrderTriggered /
OrderUpdated / OrderPendingCancel / OrderPendingUpdate / OrderModifyRejected /
OrderCancelRejected / OrderDenied）不应推给前端 —— 它们是内部状态机过渡.
``nt_order_event_to_wire`` 对这些事件返回 None，调用方应跳过.
"""

from __future__ import annotations

import logging
import math
import re
from typing import Any

from my_trader_pkg.common.quote_utils import safe_float

logger = logging.getLogger(__name__)


# NT type 字符串 → wire 状态字符串.来源 OrderEvent.to_dict()['type'].
_NT_TO_WIRE_STATUS: dict[str, str] = {
    "OrderSubmitted": "SUBMITTED",
    "OrderAccepted": "ACCEPTED",
    "OrderFilled": "FILLED",
    # NT 没有"OrderPartiallyFilled"事件类型 —— 部分成交也走 OrderFilled，
    # 调用方根据 last_qty 与原 quantity 判断是否部成；这里保留标识符备用.
    "OrderPartiallyFilled": "PARTIALLY_FILLED",
    "OrderCanceled": "CANCELED",
    "OrderRejected": "REJECTED",
    "OrderExpired": "EXPIRED",
    # 注意 NT 的 OrderDenied 不属于交易所拒绝（是 RiskEngine 拒），但语义上等同
    # 于"被拒"，前端没必要区分两种来源.
    "OrderDenied": "REJECTED",
    # XFU-120R (2026-08-19 独立审计证伪): NT 1.231 无 OrderModified 事件类 ——
    # 全包 grep 零命中, model/events/order.pxd 事件类清单无此类型; 三通道改单
    # 全部是撤旧下新 (xtquant: QMT 无改单 API; huaxin: modify_via_cancel_replace;
    # sim: 结构化拒绝不支持改单), 改单结果经 OrderCanceled(旧腿) + 新单事件面
    # 送达前端。此前 #3637 加入的 OrderModified→ACCEPTED 映射是死代码, 已撤回 ——
    # 未知 NT 类型一律走下方 fail-safe 丢弃分支, 不得为虚构事件类加映射.
}

# 不外发的事件类型（内部状态机过渡）.
_NT_INTERNAL_TYPES: frozenset[str] = frozenset(
    {
        "OrderInitialized",
        "OrderEmulated",
        "OrderReleased",
        "OrderTriggered",
        "OrderUpdated",
        "OrderPendingCancel",
        "OrderPendingUpdate",
        "OrderModifyRejected",
        "OrderCancelRejected",
    }
)


_MONEY_RE = re.compile(r"^\s*([-+]?\d+(?:\.\d+)?)\b")


def _resolve_account_id(nt_dict: dict[str, Any]) -> str:
    """从 NT 事件中解析 account_id.

    优先级：
    1. 事件中显式的 account_id 字段
    2. 从 trader_id 通过 accounts 模块反查
    3. 兜底 "default"
    """
    explicit = nt_dict.get("account_id")
    if explicit:
        return str(explicit)
    trader_id = str(nt_dict.get("trader_id") or "")
    if trader_id:
        try:
            from my_trader_pkg.execution.accounts import account_id_from_client_id

            aid = account_id_from_client_id(trader_id)
            if aid:
                return aid
        except ImportError:
            logger.debug("accounts 不可用，account_id 回退 default: %r", trader_id, exc_info=True)
            pass
    return "default"


def _parse_money(v: Any) -> float:
    """NT Money.to_dict 出来是 ``"0.00 USD"`` 之类字符串；提取数值.

    None / 解析失败 / NaN / Inf → 0.0
    """
    if v is None:
        return 0.0
    if isinstance(v, (int, float)):
        return safe_float(v)
    if isinstance(v, str):
        m = _MONEY_RE.match(v)
        if m:
            return safe_float(m.group(1))
    return 0.0


def _parse_float(v: Any, default: float = 0.0, allow_none: bool = False) -> float | None:
    if v is None:
        return None if allow_none else default
    try:
        result = float(v)
        if not math.isfinite(result):
            return None if allow_none else default
        return result
    except (TypeError, ValueError):
        return None if allow_none else default


def _parse_int(v: Any, default: int = 0) -> int:
    if v is None:
        return default
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _calc_slippage(d: dict[str, Any], avg_fill_price: float, filled_qty: float) -> float:
    """计算订单滑点（以 bps 表示）.

    slippage = (avg_fill_price - decision_price) / decision_price * 10000 * sign(side)
    若 decision_price 不可用，回退到 0.0.
    """
    if not all(v > 0 and math.isfinite(v) for v in (avg_fill_price, filled_qty)):
        return 0.0
    decision_price = d.get("decision_price")
    if decision_price is None:
        return 0.0
    try:
        dp = float(decision_price)
    except (TypeError, ValueError):
        return 0.0
    if dp <= 0 or filled_qty <= 0 or not math.isfinite(dp):
        return 0.0
    side = str(d.get("order_side", "")).upper()
    direction = 1 if side == "BUY" else -1
    slippage = (avg_fill_price - dp) / dp * 10000 * direction
    return round(slippage, 2)


def nt_order_event_to_wire(d: Any, order: Any = None) -> dict[str, Any] | None:
    """把 NT OrderEvent.to_dict 转成符合 ORDER_WIRE_FIELDS 的 dict.

    Parameters
    ----------
    d : dict
        ``OrderEvent.to_dict()`` 产物（事件级：``last_qty``/``last_px`` 为**本笔
        增量**口径）。
    order : nautilus_trader.model.Order, optional
        事件所属订单对象（NT ExecutionEngine 在 msgbus 发布前已把事件应用到
        cache 订单上 —— engine.pyx ``_apply_event_to_order`` 先于 ``_msgbus.
        publish_c``，故此处读到的 ``filled_qty``/``avg_px``/``status`` 为**本事件
        后的订单级累计口径**）。提供时：

        - ``filled_quantity``/``avg_fill_price`` 改用订单级累计值（G6-2 执行域
          审计 2026-09-15：旧实现把末笔增量当订单累计喂给 TCA/前端，多笔部成
          订单 notional 大幅低估、部成撤单记 0 成交）；
        - ``OrderFilled`` 事件的 ``status`` 改用订单级状态（部成事件如实为
          ``PARTIALLY_FILLED`` 而非终态 ``FILLED`` —— 旧口径让 TCA 在首笔部成
          即按终态计算并反复重建 arrival 快照，decision_price 采样漂移）。

    Returns
    -------
    dict 或 None
        None 表示这是一个不应外发的内部事件（调用方应跳过）.
    """
    if not isinstance(d, dict):
        return None
    nt_type = str(d.get("type") or "")
    if nt_type in _NT_INTERNAL_TYPES:
        return None
    status = _NT_TO_WIRE_STATUS.get(nt_type)
    if status is None:
        # 未知事件类型；记日志但不外发，避免污染前端 OrderStatus union
        logger.debug(f"nt_order_event_to_wire: 未识别的 NT 事件类型 {nt_type!r}")
        return None

    last_qty = _parse_float(d.get("last_qty"))
    last_px = _parse_float(d.get("last_px"))
    filled_quantity: float | None = last_qty
    avg_fill_price: float | None = last_px
    if order is not None:
        try:
            _cum_qty = float(order.filled_qty)
            _cum_avg = float(order.avg_px or 0)
            if nt_type == "OrderFilled":
                # 订单级状态：部成如实 PARTIALLY_FILLED（TCA 终态判定的关键信号）。
                _st_name = getattr(getattr(order, "status", None), "name", "") or ""
                if _st_name:
                    status = _st_name
            if _cum_qty > 0 or nt_type in (
                "OrderFilled",
                "OrderCanceled",
                "OrderCancelled",
                "OrderRejected",
                "OrderExpired",
            ):
                # 成交/终态事件改喂订单级累计口径（部成撤单也能带上已成交量）。
                filled_quantity = _cum_qty
                avg_fill_price = _cum_avg if _cum_avg > 0 else last_px
        except Exception:
            # 订单对象 API 漂移 → 回退事件级口径（旧行为）
            logger.debug("nt_order_event_to_wire: 订单级累计口径读取失败, 回退事件级")
    return {
        "order_id": str(d.get("client_order_id") or ""),
        "instrument_id": str(d.get("instrument_id") or ""),
        "side": str(d.get("order_side") or ""),
        "order_type": str(d.get("order_type") or ""),
        "price": _parse_float(d.get("price"), default=0.0),
        "quantity": _parse_float(d.get("quantity"), default=0.0),
        "filled_quantity": filled_quantity,
        "avg_fill_price": avg_fill_price,
        "status": status,
        "strategy_id": str(d.get("strategy_id") or ""),
        "timestamp_ns": _parse_int(d.get("ts_event")),
        "rejection_reason": str(d.get("reason") or ""),
        "commission": _parse_money(d.get("commission")),
        "slippage": _calc_slippage(d, avg_fill_price or 0.0, filled_quantity or 0.0),
        "decision_price": _parse_float(
            d.get("decision_price") if d.get("decision_price") else None, allow_none=True
        ),
        "arrival_price": _parse_float(
            d.get("arrival_price") if d.get("arrival_price") else None, allow_none=True
        ),
        "account_id": _resolve_account_id(d),
    }


def nt_position_event_to_wire(d: Any) -> dict[str, Any] | None:
    """把 NT PositionEvent.to_dict 转成符合 POSITION_WIRE_FIELDS 的 dict."""
    if not isinstance(d, dict):
        return None
    nt_type = str(d.get("type") or "")
    if not nt_type.startswith("Position"):
        return None
    # NT side 字段：PositionOpened/PositionChanged/PositionClosed 给 "LONG"/"SHORT"/"FLAT"
    nt_side = str(d.get("side") or "").upper()
    if nt_side == "FLAT":
        # PositionClosed 的语义：仓位归零.wire 用 quantity=0 表示，side 保留之前方向
        # 这里取 entry 字段（"BUY"/"SELL"）反推：BUY 入场 → LONG，SELL 入场 → SHORT
        entry = str(d.get("entry") or "").upper()
        # H-24 FIX: 当 entry 字段缺失时，尝试从 signed_qty 符号推断方向
        # 而非默认 LONG，避免平仓事件方向推断不正确
        if entry == "BUY":
            side = "LONG"
        elif entry == "SELL":
            side = "SHORT"
        else:
            raw_sq = d.get("signed_qty")
            if raw_sq is not None:
                sq = _parse_float(raw_sq)
                side = "LONG" if sq >= 0 else "SHORT"  # type: ignore[operator]
            else:
                side = "UNKNOWN"
            logger.warning(f"FLAT position missing entry field, inferred side={side}: {d}")
        quantity = 0.0
    else:
        # signed_qty 带符号；wire 的 quantity 取绝对值
        raw_sq = d.get("signed_qty")
        quantity = abs(_parse_float(raw_sq if raw_sq is not None else d.get("quantity")))  # type: ignore[arg-type]
        # NT side 字段缺失时，复用 FLAT 分支的 signed_qty 推断逻辑，
        # 避免无脑默认 LONG 把真实的 SHORT 仓位误标方向.
        if nt_side:
            side = nt_side
        elif raw_sq is not None:
            side = "LONG" if _parse_float(raw_sq) >= 0 else "SHORT"  # type: ignore[operator]
        else:
            side = "LONG"
            logger.warning(
                f"non-FLAT position missing both side and signed_qty, defaulting LONG: {d}"
            )

    instrument_id = str(d.get("instrument_id") or "")
    account_id = _resolve_account_id(d)
    # CTP 期货账户:web 持仓由**账本驱动**路径统一发布（CtpExecutionClient.
    # _publish_ledger_position —— 逐 side + 今/昨 + 覆盖 Web 手动平/反手单 + 隔夜仓），
    # 故此处对其抑制 NT 原生 PositionEvent → 返回 None，杜绝两源对同一
    # (instrument, side, account) 行竞写（NT net 把对冲 long+short 折叠、且漏 Web 带外
    # 直发单 → 与账本/柜台真值背离）。A 股 / 其它 venue 账户从不注册账本 → False →
    # 照常走本路径（字节级零影响）。判定失败不阻断既有路径（fail-open 回退到发布）。
    try:
        from my_trader_pkg.position.position_today_yd import is_ledger_account

        if is_ledger_account(account_id):
            return None
    except Exception:  # pragma: no cover - 抑制判定异常不应破坏既有 NT 持仓推送
        logger.exception("nt_position_event_to_wire 抑制判定异常(非致命,照常发布)")
    wire: dict[str, Any] = {
        "instrument_id": instrument_id,
        "side": side,
        "quantity": quantity,
        "avg_entry_price": _parse_float(d.get("avg_px_open")),
        "unrealized_pnl": _parse_money(d.get("unrealized_pnl")),
        "realized_pnl": _parse_money(d.get("realized_pnl")),
        # NT 在 PositionEvent 里不直接给 margin；策略/Portfolio 层算
        "margin_used": 0.0,
        "timestamp_ns": _parse_int(d.get("ts_event")),
        "account_id": account_id,
    }
    # 注:CTP 期货的今/昨仓拆分不在此补 —— CTP 账户已在上面的 is_ledger_account 抑制
    # (return None),其 web 持仓(含今/昨)全部由账本驱动路径 _publish_ledger_position 发布。
    # 本路径只服务 A 股 / 其它未注册账本的 venue,它们本就无今/昨概念(wire 不含该字段 →
    # 前端显示 —,字节级零影响)。
    return wire


def nt_quote_tick_to_wire(d: Any) -> dict[str, Any] | None:
    """把 NT QuoteTick.to_dict 转成 EventBridge.publish_quote 期望的 wire dict.

    NT QuoteTick 字段集有限（仅买卖一价一量），转换后不含十档盘口 /
    成交量 / 涨跌停等 Level2 字段.前端渲染时这些字段为缺省值.

    Returns
    -------
    dict 或 None
        None 表示关键字段缺失（instrument_id / bid_price / ask_price），调用方跳过.
    """
    if not isinstance(d, dict):
        return None
    inst = str(d.get("instrument_id") or "")
    if not inst:
        return None
    ts = _parse_int(d.get("ts_event"))

    raw_bid = d.get("bid_price")
    raw_ask = d.get("ask_price")
    if raw_bid is None and raw_ask is None:
        return None

    bid_price = safe_float(raw_bid)
    ask_price = safe_float(raw_ask)
    bid_size = safe_float(d.get("bid_size"))
    ask_size = safe_float(d.get("ask_size"))

    return {
        "instrument_id": inst,
        "exchange": "",
        "bid_price": bid_price,
        "ask_price": ask_price,
        "bid_size": bid_size,
        "ask_size": ask_size,
        "last_price": bid_price if bid_price > 0 else ask_price,
        "volume": 0.0,
        "turnover": 0.0,
        "open": 0.0,
        "high": 0.0,
        "low": 0.0,
        "pre_close": 0.0,
        "upper_limit": 0.0,
        "lower_limit": 0.0,
        "num_trades": 0,
        "timestamp_ns": max(0, ts),
        "bid_prices": [bid_price] if bid_price > 0 else [],
        "bid_sizes": [bid_size] if bid_size > 0 else [],
        "ask_prices": [ask_price] if ask_price > 0 else [],
        "ask_sizes": [ask_size] if ask_size > 0 else [],
    }


__all__ = [
    "nt_order_event_to_wire",
    "nt_position_event_to_wire",
    "nt_quote_tick_to_wire",
]
