"""Phase 2：条件单 NT 订单工厂 + trigger 注册层（SPEC docs/条件单NT迁移独立工程_SPEC_20260821.md）.

本模块提供条件单迁移到 NautilusTrader（NT）1.231 所需的纯构建函数族：

- ``nt_order_from_spec``          —— 基础订单构造（限价/市价、标的格式转换、
  A 股整手校验、coid 生成）
- ``build_simple_trigger_order``  —— 简单价格触发单：按触发方向 × 买卖方向选择
  NT 触发型订单（StopMarket / LimitIfTouched / MarketIfTouched）并配置本地仿真触发
- ``build_oco_orders`` / ``build_oco_pair`` —— OCO 关联包装（ContingencyType.OCO）
- ``build_oto_chain`` / ``build_bracket_orders`` —— OTO 链与 bracket 单层列表包装
- ``build_order_emulator_config`` —— OrderEmulator 配置工厂（D1 裁决：本地为主）
- ``realign_order_strategy_id`` —— 重建等价条件单订单，对齐桥策略身份并保留关联字段

本阶段只提供构建函数与配置工厂，不接线、不注册任何运行时组件：OrderEmulator
实例化/注册与 OrderList 的提交统一由 Phase 3 manager 侧完成。

NT 1.231 关键 API 核实结论（wheel 源码实测，2026-08-21）：

- ``OrderList(order_list_id, orders)`` 为单层扁平结构（orders 只接受 ``list[Order]``，
  不支持嵌套 OrderList 的两级表达）；但支持单层 parent/child + contingency 表达：
  bracket 以「entry(OTO) + TP/SL(OUO + parent_order_id + reduce_only)」在同一个
  OrderList 内表达（见 ``OrderList.is_bracket()`` 的实现定义）。
- Order 对象构造后属性只读（Cython 属性无法从 Python 侧赋值），因此关联字段
  （contingency_type / linked_order_ids / parent_order_id / order_list_id）必须在
  订单构建期传入；本模块的关联包装函数只做一致性校验 + 列表组装，不重建订单。
- ``OrderEmulatorConfig``（``nautilus_trader.config``）为 frozen dataclass，
  唯一字段 ``debug: bool = False``；``OrderEmulator(portfolio, msgbus, cache, clock,
  config=None)`` 构造签名见 ``execution/emulator.pyx``。
"""

from __future__ import annotations

import logging
import math
import time
from typing import Any

from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.num_utils import coerce_int_quantity
from nautilus_trader.config import OrderEmulatorConfig
from nautilus_trader.core import UUID4
from nautilus_trader.model import ContingencyType
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderType
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TriggerType
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderListId

from my_trader_pkg.conditional.nt_conditional_bridge_rc7 import OrderLegGroup, build_leg_group
from nautilus_trader.model import StrategyId
from nautilus_trader.model import Symbol
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import LimitIfTouchedOrder
from nautilus_trader.model import LimitOrder
from nautilus_trader.model import MarketIfTouchedOrder
from nautilus_trader.model import MarketOrder
from nautilus_trader.model import StopMarketOrder
from typing import Any as Order

from my_trader_pkg.adapters.common.a_share_market_rules import (
    classify_board,
    is_sse_star_instrument,
)
from my_trader_pkg.conditional.conditional_shared import _SIMPLE_ACTION_LIMIT
from my_trader_pkg.conditional.conditional_shared import _SIMPLE_ACTION_MARKET
from my_trader_pkg.conditional.conditional_shared import _SIMPLE_TRIGGER_PRICE_ABOVE
from my_trader_pkg.conditional.conditional_shared import _SIMPLE_TRIGGER_PRICE_BELOW
from my_trader_pkg.conditional.conditional_shared import _SIMPLE_TRIGGER_TIME_AT

logger = logging.getLogger(__name__)

# 默认 trader/strategy 标识，与 conditional_order_eval._build_nt_order 先例一致
# （NT_REUSE_REDUNDANCY_AUDIT_2026-06-26 L10）。
DEFAULT_TRADER_ID = TraderId("COND-001")
DEFAULT_STRATEGY_ID = StrategyId("COND-STRAT")

# venue.symbol（QMT/柜台口径）格式下，前段可识别的 venue 名；命中则手工翻转成
# NT 的 symbol.venue 构造（1.231 实测：from_str 会把 "SSE.600000" 反向解析为
# venue="600000"/symbol="SSE"，必须前置识别）。
_VENUE_FIRST_KNOWN_VENUES = frozenset({"SSE", "SZSE", "SS", "SH", "SZ", "XSHG", "XSHE"})
_SSE_VENUES = frozenset({"SH", "SSE", "SS", "XSHG"})
_SZSE_VENUES = frozenset({"SZ", "SZSE", "XSHE"})


# ---------------------------------------------------------------------------
# 内部解析/校验辅助（口径对齐 authority sources，不复制规则正文）
# ---------------------------------------------------------------------------


def _spec_str(spec: dict[str, Any], key: str) -> str:
    """取 spec 中必填字符串字段，缺失/非字符串/空串抛 ValueError."""
    value = spec.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} 必须为非空字符串，got {value!r}")
    return value


def _parse_instrument_id(raw: str) -> InstrumentId:
    """解析标的字符串为 NT InstrumentId，兼容两种书写顺序.

    支持：
    - NT 原生 ``"600000.SH"``（symbol.venue），直接交给 ``InstrumentId.from_str``；
    - QMT/柜台口径 ``"SSE.600000"``（venue.symbol）——1.231 实测 ``from_str`` 会把
      该格式反向解析成 venue="600000"/symbol="SSE"（错误），先识别前段是否知名
      venue 名并手工翻转构造。
    """
    first, sep, rest = raw.partition(".")
    if sep and first.upper() in _VENUE_FIRST_KNOWN_VENUES:
        return InstrumentId(Symbol(rest), Venue(first.upper()))
    try:
        return InstrumentId.from_str(raw)
    except ValueError as e:
        raise ValueError(f"instrument_id 解析失败: {raw!r} ({e})") from e


def _parse_side(raw: str, role: str) -> OrderSide:
    """解析买卖方向字符串为 OrderSide 枚举."""
    side_upper = raw.upper()
    if side_upper == "BUY":
        return OrderSide.BUY
    if side_upper == "SELL":
        return OrderSide.SELL
    raise ValueError(f"{role} 必须为 BUY 或 SELL，got {raw!r}")


def _parse_quantity(raw: Any, role: str) -> int:
    """解析正整数数量（拒绝缺失/非整数/<=0/超可表达范围）.

    D6/D8（申报数量契约差集审计 2026-09-28）：拒 bool 与带小数 float ——
    旧实现裸 ``int(raw)`` 会把 ``200.5`` 静默截断为 200、把 ``True`` 变 1 股
    下单（IPC simple/trailing handler 早已显式拒，工厂口径对齐）。整值
    float（200.0）与数字字符串（"200"）仍是声明的合法表达。

    F3（第四批独立审计 2026-09-29）：修前只对 ``isinstance(raw, float)`` 判整数，
    ``Decimal("200.5")`` / ``numpy.float32(200.5)`` 绕过判据被裸 ``int()`` 静默
    截断为 200；``10**400`` 也会被原样收下，直到下游 ``Quantity()`` 抛
    ``OverflowError``（账本已 persist PENDING_PERSIST）。现统一委托
    :func:`common.num_utils.coerce_int_quantity`（float 归一 + 有限性 + 整数性），
    与便捷链/改单/REST 同口径。
    """
    if raw is None:
        raise ValueError(f"{role} 缺失")
    if isinstance(raw, bool):
        raise ValueError(f"{role} 必须为整数，收到 bool: {raw!r}")
    qty, _err = coerce_int_quantity(raw, name=role)
    if qty is None:
        # 保留既有文案契约（既有钉子断言「必须为正整数」/「必须为有限整数」）
        if isinstance(raw, (int, float)) and raw <= 0:
            raise ValueError(f"{role} 必须为正整数，got {raw!r}")
        raise ValueError(f"{role} 必须为有限整数: {raw!r}")
    return qty


def _parse_price(raw: Any, role: str) -> Price:
    """解析正有限价格（拒绝 NaN/Inf/<=0）."""
    try:
        price_f = float(raw)
    except (TypeError, ValueError) as e:
        raise ValueError(f"{role} 价格非数值: {raw!r}") from e
    if not math.isfinite(price_f) or price_f <= 0:
        raise ValueError(f"{role} 必须为正有限数，got {raw!r}")
    return Price.from_str(str(raw))


def _validate_a_share_buy_lot(instrument_id: InstrumentId, side: OrderSide, quantity: int) -> None:
    """A 股买入整手校验（口径对齐 XT-09 唯一实现）.

    口径对齐权威源 ``adapters/xtquant/xttrader_converter.py:validate_a_share_buy_lot``
    （XT-09, 2026-08-16）：沪/深主板买入须 100 股整数倍；沪市科创板股票（688）
    与存托凭证（689）单笔 ≥200 份后可 1 份递增（``is_sse_star_instrument``）；
    可转债（``classify_board`` 的 CB 段 = 11x/12x）数量单位为张、10 张整数倍
    （UC-AUDIT-04 同源收口）；卖出零股合法，不校验；其他场地不本地校验（柜台
    兜底）。本实现只依赖 InstrumentId/OrderSide 与 ``adapters.common``，禁止
    import 通道专用层。
    """
    if side != OrderSide.BUY:
        return
    venue = instrument_id.venue.value
    if venue not in (_SSE_VENUES | _SZSE_VENUES):
        return
    symbol = instrument_id.symbol.value
    full = f"{symbol}.{venue}"
    if classify_board(full) == "CB":
        # UC-AUDIT-04 同源：可转债按张口径（10 张整数倍），不套用股票 100 股规则。
        if quantity % 10 != 0:
            raise ValueError(f"可转债买入数量非 10 张整数倍: {quantity} (债一手=10 张)")
        return
    if venue in _SSE_VENUES and is_sse_star_instrument(full):
        if quantity < 200:
            raise ValueError(
                f"科创板买入数量不足 200 份: {quantity} "
                f"(688/689 单笔最低 200 份, ≥200 后可 1 份递增)"
            )
        return
    if quantity % 100 != 0:
        raise ValueError(f"买入数量非整手: {quantity} (A股买入须为100股整数倍)")


def validate_buy_lot_for_spec(instrument_id_str: str, side_str: str, quantity: int) -> None:
    """字符串口径的 BUY 整手补闸（D8，申报数量契约差集审计 2026-09-28）.

    服务对象：老引擎（TIME_AT simple / trailing）创建侧与 ``service.modify``
    改量 —— 这些路径此前在条件单域内零整手校验，非法数量可建/可改，直到
    触发提交才被通道闸拒（浪费触发窗口）。委托同域工厂权威
    :func:`_validate_a_share_buy_lot`（口径对齐 XT-09），条件单域不 import
    xtquant 通道。

    **trailing 的 LONG/SHORT 是「被保护的仓位方向」不是「申报方向」**：映射以
    同域提交侧唯一权威 :mod:`conditional_order_eval` 为准（``"side": "SELL" if
    trail.side == "LONG" else "BUY"`` —— LONG 仓位保护 = 卖出申报，其
    ``current_stop_price = price - distance`` 亦证），即 ``LONG → SELL``、
    ``SHORT → BUY``。2026-09-28 合并后独立审计 P1：首版把映射写反（LONG→BUY），
    导致零头持仓（主板 150 股 / 688 的 199 份）挂跟踪止损被整单误拒（真金止损
    保护建不起来），而真正会买入的 SHORT 腿反而无闸。

    标的无法解析成 NT InstrumentId（如裸代码无交易所后缀）时跳过 ——
    下游通道闸兜底，不在本层造第二套前缀规则。
    """
    side_upper = str(side_str or "").upper()
    if side_upper == "LONG":
        side_upper = "SELL"  # 多头保护腿 = 卖出申报（conditional_order_eval 权威）
    elif side_upper == "SHORT":
        side_upper = "BUY"  # 空头保护腿 = 买入申报
    if side_upper != "BUY":
        return  # SELL 零股合法不校验（与权威口径一致）；未知方向交由各自入口校验
    try:
        iid = _parse_instrument_id(str(instrument_id_str))
    except ValueError:
        return
    _validate_a_share_buy_lot(iid, OrderSide.BUY, int(quantity))


def _order_list_id(order_list_id: str | None, prefix: str) -> OrderListId:
    """生成 OrderListId：调用方显式给定则直接使用，否则 ``<prefix>-<uuid12>``."""
    if order_list_id:
        return OrderListId(order_list_id)
    return OrderListId(f"{prefix}-{uuid_hex()[:12]}")


def _validate_same_instrument(a: Order, b: Order) -> None:
    """校验两单同一标的（不同标的关联下单即下错股票的 P0 级事故）."""
    if a.instrument_id != b.instrument_id:
        raise ValueError(f"两腿标的必须一致，got {a.instrument_id} / {b.instrument_id}")


def _build_order_common(
    spec: dict[str, Any],
    trader_id: TraderId | None,
    strategy_id: StrategyId | None,
) -> tuple[InstrumentId, OrderSide, dict[str, Any]]:
    """解析 spec 公共字段（标的/方向/数量/coid/标识），组装 NT 订单公共构造参数.

    返回 (instrument_id, side, common_kwargs)；common_kwargs 含 trader_id /
    strategy_id / client_order_id / quantity / time_in_force / init_id / ts_init，
    供各订单类型构造时补充价格与触发字段。
    """
    instrument_id = _parse_instrument_id(_spec_str(spec, "instrument_id"))
    side = _parse_side(_spec_str(spec, "side"), "spec.side")
    quantity = _parse_quantity(spec.get("quantity"), "spec.quantity")
    _validate_a_share_buy_lot(instrument_id, side, quantity)

    coid_raw = spec.get("client_order_id")
    if coid_raw:
        client_order_id = ClientOrderId(str(coid_raw))
    else:
        client_order_id = ClientOrderId(f"COND-{uuid_hex()[:16]}")

    tid = trader_id if trader_id is not None else DEFAULT_TRADER_ID
    if strategy_id is not None:
        sid: StrategyId = strategy_id
    elif spec.get("strategy_id"):
        sid = StrategyId(str(spec.get("strategy_id")))
    else:
        sid = DEFAULT_STRATEGY_ID

    kwargs: dict[str, Any] = dict(
        trader_id=tid,
        strategy_id=sid,
        instrument_id=instrument_id,
        client_order_id=client_order_id,
        order_side=side,
        quantity=Quantity.from_str(str(quantity)),
        time_in_force=TimeInForce.GTC,
        # rc7 全订单类构造必填 quote_quantity（1.231 有默认值）；统一在公共 kwargs 补齐。
        quote_quantity=False,
        init_id=UUID4(),
        ts_init=time.time_ns(),
    )
    return instrument_id, side, kwargs


_CONTINGENCY_TYPE_BY_NAME: dict[str, ContingencyType | None] = {
    "NO_CONTINGENCY": ContingencyType.NO_CONTINGENCY,
    "OCO": ContingencyType.OCO,
    "OTO": ContingencyType.OTO,
    "OUO": ContingencyType.OUO,
}


def _coerce_contingency_type(value: ContingencyType | str) -> ContingencyType | None:
    """ContingencyType 或名称字符串 → 枚举（rc7 的 NO_CONTINGENCY 取值即 None）.

    字符串形态供 AI 层（R1 AI↔HFT 隔离：ai_tools 禁止 import nautilus_trader）
    透传使用；未知名称抛 ValueError（fail-closed）。
    """
    if isinstance(value, ContingencyType):
        return value
    if isinstance(value, str):
        try:
            return _CONTINGENCY_TYPE_BY_NAME[value]
        except KeyError as e:
            raise ValueError(f"未知 ContingencyType 名称: {value!r}") from e
    raise ValueError(f"ContingencyType 参数类型非法: {type(value).__name__}")


def _coerce_client_order_ids(
    values: list[ClientOrderId | str] | None,
) -> list[ClientOrderId] | None:
    """ClientOrderId 或字符串列表 → ClientOrderId 列表（AI 层透传字符串形态）."""
    if values is None:
        return None
    return [v if isinstance(v, ClientOrderId) else ClientOrderId(str(v)) for v in values]


def _coerce_client_order_id(value: ClientOrderId | str | None) -> ClientOrderId | None:
    """ClientOrderId 或字符串 → ClientOrderId（AI 层透传字符串形态）."""
    if value is None or isinstance(value, ClientOrderId):
        return value
    return ClientOrderId(str(value))


def _attach_contingency_kwargs(
    kwargs: dict[str, Any],
    *,
    contingency_type: ContingencyType | str | None,
    order_list_id: OrderListId | None,
    linked_order_ids: list[ClientOrderId | str] | None,
    parent_order_id: ClientOrderId | str | None,
    reduce_only: bool,
    tags: list[str] | None,
) -> None:
    """把关联/风控字段并入订单构造 kwargs（与 NT 构造器默认参数一一对应）.

    关联字段接受字符串形态（AI 层 R1 隔离边界透传），本函数为唯一收敛转换点。
    """
    # rc7 的 ContingencyType.NO_CONTINGENCY 取值即 None（无关联）；构造器缺省即无关联，
    # 显式传 None 会被 rc7 类型校验拒绝，故仅在有真实关联类型时并入 kwargs。
    if contingency_type is not None:
        kwargs["contingency_type"] = _coerce_contingency_type(contingency_type)
    kwargs["order_list_id"] = order_list_id
    kwargs["linked_order_ids"] = _coerce_client_order_ids(linked_order_ids)
    kwargs["parent_order_id"] = _coerce_client_order_id(parent_order_id)
    kwargs["reduce_only"] = reduce_only
    kwargs["tags"] = tags


# ---------------------------------------------------------------------------
# 订单工厂（公开函数族）
# ---------------------------------------------------------------------------


def nt_order_from_spec(
    spec: dict[str, Any],
    *,
    trader_id: TraderId | None = None,
    strategy_id: StrategyId | None = None,
    emulation_trigger: TriggerType | None = TriggerType.NO_TRIGGER,
    contingency_type: ContingencyType | str | None = ContingencyType.NO_CONTINGENCY,
    order_list_id: OrderListId | None = None,
    linked_order_ids: list[ClientOrderId | str] | None = None,
    parent_order_id: ClientOrderId | str | None = None,
    reduce_only: bool = False,
    tags: list[str] | None = None,
) -> Order:
    """从条件单子单 spec dict 构造 NT 基础订单（限价 / 市价）.

    Parameters
    ----------
    spec : dict
        字段（口径对齐 conditional_shared._validate_order_dict）：
        - ``instrument_id`` (str, 必填)：支持 ``"600000.SH"`` 与 ``"SSE.600000"`` 两种写法
        - ``side`` (str, 必填)：``"BUY"`` / ``"SELL"``
        - ``quantity`` (int, 必填)：正整数
        - ``price`` (int/float/str, 可选)：>0 时构造 LimitOrder；缺省/None/0 构造
          MarketOrder（对齐 _validate_order_dict 的市价口径）
        - ``client_order_id`` (str, 可选)：缺省自动生成 ``COND-<uuid16>``
        - ``strategy_id`` (str, 可选)：``strategy_id`` 参数未显式给时作为兜底
    emulation_trigger : TriggerType, default ``NO_TRIGGER``
        本地仿真触发类型（LimitOrder 支持；MarketOrder 构造器无该参数，忽略）。
    contingency_type / order_list_id / linked_order_ids / parent_order_id /
    reduce_only / tags : NT 关联与风控字段，直接透传订单构造器.

    Returns
    -------
    Order
        LimitOrder（spec.price>0）或 MarketOrder（市价）。

    Raises
    ------
    ValueError
        spec 字段非法（标的/方向/数量/价格）、A 股买入非整手（688/689 不足 200 份）。

    整手校验依据：XT-09 口径（见 _validate_a_share_buy_lot）——BUY 且沪/深标的时
    校验（688/689 ≥200 份后 1 份递增，其余 100 股整数倍）；SELL 允许零股一次性卖出不校验。
    """
    if emulation_trigger is None:
        emulation_trigger = TriggerType.NO_TRIGGER
    if contingency_type is None:
        contingency_type = ContingencyType.NO_CONTINGENCY
    _, _, kwargs = _build_order_common(spec, trader_id, strategy_id)
    _attach_contingency_kwargs(
        kwargs,
        contingency_type=contingency_type,
        order_list_id=order_list_id,
        linked_order_ids=linked_order_ids,
        parent_order_id=parent_order_id,
        reduce_only=reduce_only,
        tags=tags,
    )

    raw_price = spec.get("price")
    if raw_price is not None and raw_price != 0:
        price = _parse_price(raw_price, "spec.price")
        # rc7 LimitOrder 必填 post_only / quote_quantity（1.231 有默认值）。
        kwargs.setdefault("post_only", False)
        kwargs.setdefault("quote_quantity", False)
        return LimitOrder(**kwargs, price=price, emulation_trigger=emulation_trigger)
    return MarketOrder(**kwargs)


def build_simple_trigger_order(
    spec: dict[str, Any],
    *,
    trader_id: TraderId | None = None,
    strategy_id: StrategyId | None = None,
    emulation_trigger: TriggerType | None = TriggerType.DEFAULT,
    trigger_type: TriggerType = TriggerType.BID_ASK,
    contingency_type: ContingencyType | str | None = ContingencyType.NO_CONTINGENCY,
    order_list_id: OrderListId | None = None,
    linked_order_ids: list[ClientOrderId | str] | None = None,
    parent_order_id: ClientOrderId | str | None = None,
    reduce_only: bool = False,
    tags: list[str] | None = None,
) -> Order:
    """按触发方向 × 买卖方向选择 NT 触发型订单（四象限映射，1.231 wheel 实测）.

    Parameters
    ----------
    spec : dict
        字段（对齐 SimpleConditionalOrder 口径）：
        - ``instrument_id`` / ``side`` / ``quantity`` 同 ``nt_order_from_spec``
        - ``trigger_type`` (str, 必填)：``PRICE_ABOVE`` / ``PRICE_BELOW``；TIME_AT
          不在本工厂支持范围（Phase 3 由 manager 侧定时器桥接为普通单提交）
        - ``trigger_price`` (必填)：正有限数
        - ``action`` (str, 必填)：``LIMIT_ORDER`` / ``MARKET_ORDER``
        - ``price``：LIMIT_ORDER 时必填（正有限数）
    emulation_trigger : TriggerType, default ``DEFAULT``
        本地仿真触发：OrderEmulator 按 BID_ASK 触发（D1 裁决「本地为主」）。
    trigger_type : TriggerType, default ``BID_ASK``
        fake-quotes / 纸面只推 QuoteTick，``LAST_PRICE`` 要成交回报才动，
        热路径会永久停在 EMULATED。BID_ASK 吃买卖盘口，与 emulation 本地触发一致。

    Returns
    -------
    Order
        StopMarketOrder / LimitIfTouchedOrder / MarketIfTouchedOrder 之一。

    Raises
    ------
    ValueError
        触发类型为 TIME_AT、非法 trigger_type/action、LIMIT 缺 price、字段/整手非法。

    类型选择依据（各订单类 docstring 原文核实）：
    - 触发价在上方 + BUY → StopMarketOrder（``A BUY Stop-Market order is always
      placed above the current market price``，价格上穿触发）
    - 触发价在上方 + SELL → LIT（LIMIT）/ MIT（MARKET）：``a LIT/MIT SELL order is
      placed above the current market price``，上穿后以限价/市价卖出
    - 触发价在下方 + SELL → StopMarketOrder（SELL Stop 在现价下方，下穿触发）
    - 触发价在下方 + BUY → LIT（LIMIT）/ MIT（MARKET）：``an MIT is an order to BUY
      an instrument below the market``，下触后限价/市价买入
    """
    _, _, kwargs = _build_order_common(spec, trader_id, strategy_id)
    _attach_contingency_kwargs(
        kwargs,
        contingency_type=contingency_type,
        order_list_id=order_list_id,
        linked_order_ids=linked_order_ids,
        parent_order_id=parent_order_id,
        reduce_only=reduce_only,
        tags=tags,
    )

    trigger_raw = _spec_str(spec, "trigger_type").upper()
    if trigger_raw == _SIMPLE_TRIGGER_TIME_AT:
        raise ValueError(
            "TIME_AT 时间触发不在本工厂支持范围（Phase 3 由 manager 侧定时器桥接为普通单）"
        )
    if trigger_raw not in (_SIMPLE_TRIGGER_PRICE_ABOVE, _SIMPLE_TRIGGER_PRICE_BELOW):
        raise ValueError(
            f"非法 trigger_type: {spec.get('trigger_type')!r}，合法值: PRICE_ABOVE / PRICE_BELOW"
        )

    trigger_price = _parse_price(spec.get("trigger_price"), "spec.trigger_price")
    action = _spec_str(spec, "action").upper()
    if action not in (_SIMPLE_ACTION_LIMIT, _SIMPLE_ACTION_MARKET):
        raise ValueError(f"非法 action: {spec.get('action')!r}，合法值: LIMIT_ORDER / MARKET_ORDER")
    limit_price: Price | None = None
    if action == _SIMPLE_ACTION_LIMIT:
        limit_price = _parse_price(spec.get("price"), "spec.price")

    trigger_above = trigger_raw == _SIMPLE_TRIGGER_PRICE_ABOVE
    side = kwargs["order_side"]
    if (trigger_above and side == OrderSide.BUY) or (not trigger_above and side == OrderSide.SELL):
        # 触发价在上方买入 / 在下方卖出：经典 Stop 语义
        return StopMarketOrder(
            **kwargs,
            trigger_price=trigger_price,
            trigger_type=trigger_type,
            emulation_trigger=emulation_trigger,
        )
    if limit_price is not None:
        # 触发价在上方卖出 / 在下方买入且限价动作：LIT（触发后以限价提交）
        return LimitIfTouchedOrder(
            **kwargs,
            price=limit_price,
            trigger_price=trigger_price,
            trigger_type=trigger_type,
            post_only=False,
            emulation_trigger=emulation_trigger,
        )
    # 触发价在上方卖出 / 在下方买入且市价动作：MIT（触达后按市价提交）
    return MarketIfTouchedOrder(
        **kwargs,
        trigger_price=trigger_price,
        trigger_type=trigger_type,
        emulation_trigger=emulation_trigger,
    )


def _validate_oco_linkage(a: Order, b: Order) -> None:
    """校验两腿订单已携带互为对方的 OCO 关联字段（NT 构建期不可变，只能校验）."""
    if a.contingency_type != ContingencyType.OCO or b.contingency_type != ContingencyType.OCO:
        raise ValueError(
            "OCO 两腿必须携带 ContingencyType.OCO"
            "（构建期经 nt_order_from_spec(contingency_type=ContingencyType.OCO) 写入），"
            f"got {a.contingency_type} / {b.contingency_type}"
        )
    if not a.linked_order_ids or b.client_order_id not in a.linked_order_ids:
        raise ValueError(
            f"OCO 腿 {a.client_order_id} 的 linked_order_ids 必须包含 {b.client_order_id}"
        )
    if not b.linked_order_ids or a.client_order_id not in b.linked_order_ids:
        raise ValueError(
            f"OCO 腿 {b.client_order_id} 的 linked_order_ids 必须包含 {a.client_order_id}"
        )


def build_oco_orders(
    primary: Order,
    secondary: Order,
    *,
    order_list_id: str | None = None,
) -> OrderLegGroup:
    """把两腿订单包装为 OCO 腿组（校验 + 列表组装，不重建订单）.

    Parameters
    ----------
    primary / secondary : Order
        已构建的 NT 订单（市价/限价均可），且构建期已携带 OCO 关联字段。
    order_list_id : str, optional
        显式 OrderListId；缺省生成 ``OCO-<uuid12>``。

    Returns
    -------
    OrderList
        含两腿的 OCO 订单列表（OrderList 自身不承载互撤逻辑，互撤语义由两腿的
        contingency_type=OCO + linked_order_ids 字段承载）。

    Raises
    ------
    ValueError
        - 两腿标的不一致（防止关联下错股票）
        - 方向未相反（OCO 语义要求 BUY/SELL 各一）
        - client_order_id 相同
        - 两腿未携带 ContingencyType.OCO 或 linked_order_ids 未互相指向

    依据：NT 1.231 Order 属性构造后只读（wheel 实测），OCO 关联字段必须由
    ``nt_order_from_spec(..., contingency_type=ContingencyType.OCO,
    linked_order_ids=[...])`` 在构建期写入；本函数只做一致性校验 + OrderList
    包装（Phase 2 不接线，OrderList 的提交由 Phase 3 manager 侧完成）。
    """
    _validate_same_instrument(primary, secondary)
    if primary.side == secondary.side:
        raise ValueError(f"OCO 两腿方向必须相反，got {primary.side} / {secondary.side}")
    if primary.client_order_id == secondary.client_order_id:
        raise ValueError(f"OCO 两腿 client_order_id 必须互异，got {primary.client_order_id}")
    _validate_oco_linkage(primary, secondary)
    return build_leg_group(_order_list_id(order_list_id, "OCO"), [primary, secondary])


def build_oco_pair(
    a: Order,
    b: Order,
    *,
    order_list_id: str | None = None,
) -> OrderLegGroup:
    """OCO 对原语：与 ``build_oco_orders`` 共享同一实现（避免同语义双实现）.

    供 Phase 3 manager 侧在 bracket 上层组合「TP/SL 互撤」OCO 列表时使用；参数、
    校验与异常同 ``build_oco_orders``。
    """
    return build_oco_orders(a, b, order_list_id=order_list_id)


def build_oto_chain(
    parent: Order,
    children: list[Order],
    *,
    order_list_id: str | None = None,
) -> OrderLegGroup:
    """OTO 链原语：父单成交后触发子单（bracket 的上层关系）.

    Parameters
    ----------
    parent : Order
        父单，构建期携带 ContingencyType.OTO。
    children : list[Order]
        子单列表（非空），每个子单须携带 ContingencyType.OUO 且
        parent_order_id == parent.client_order_id（NT 1.231 ``OrderList.is_bracket``
        契约：子单为 OUO + reduce-only）。
    order_list_id : str, optional
        显式 OrderListId；缺省生成 ``OTO-<uuid12>``。

    Returns
    -------
    OrderList
        单层列表 ``[parent, *children]``。1.231 OrderList 无嵌套两级表达（见模块
        docstring），bracket 的完整两级结构（entry 成交 → TP/SL OCO 互撤）须由
        Phase 3 manager 侧用两层 OrderList 组合（本函数提供上层，下层用
        build_oco_pair）。

    Raises
    ------
    ValueError
        children 为空、父单非 OTO、子单 parent_order_id/contingency_type 不符、
        子单与父单标的不一致。
    """
    if not children:
        raise ValueError("OTO 链 children 不能为空")
    if parent.contingency_type != ContingencyType.OTO:
        raise ValueError(
            f"OTO 父单必须携带 ContingencyType.OTO（构建期写入），got {parent.contingency_type}"
        )
    for child in children:
        if child.instrument_id != parent.instrument_id:
            raise ValueError(
                f"OTO 链子单标的 {child.instrument_id} 与父单 {parent.instrument_id} 不一致"
            )
        if child.parent_order_id != parent.client_order_id:
            raise ValueError(
                f"OTO 子单 {child.client_order_id} 的 parent_order_id 必须为 {parent.client_order_id}"
            )
        if child.contingency_type != ContingencyType.OUO:
            raise ValueError(
                f"OTO 子单 {child.client_order_id} 必须携带 ContingencyType.OUO，"
                f"got {child.contingency_type}"
            )
    return build_leg_group(_order_list_id(order_list_id, "OTO"), [parent, *children])


def _order_reference_price(order: Order, *, required: bool, role: str) -> float | None:
    """取订单参与 bracket 价格关系校验的参考价（订单价优先，其次触发价）.

    ``required=True`` 且订单无任何价格字段时抛 ValueError。
    """
    price = getattr(order, "price", None)
    if price is None:
        price = getattr(order, "trigger_price", None)
    if price is None:
        if required:
            raise ValueError(f"{role} 无价格/触发价，无法校验 bracket 价格关系")
        return None
    value = float(price)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{role} 参考价非法(<=0/NaN/Inf): {price!r}")
    return value


def build_bracket_orders(
    entry: Order,
    take_profit: Order,
    stop_loss: Order,
    *,
    order_list_id: str | None = None,
) -> OrderLegGroup:
    """构建 rc7 逐腿 bracket 腿组（entry + TP + SL）.

    Parameters
    ----------
    entry / take_profit / stop_loss : Order
        已构建的三腿订单：entry 携带 OTO；TP/SL 携带 OUO、reduce-only 且
        parent_order_id 指向 entry（NT ``OrderList.is_bracket()`` 硬契约）。
    order_list_id : str, optional
        显式 OrderListId；缺省生成 ``BRKT-<uuid12>``。

    Returns
    -------
    OrderList
        单层 ``[entry, take_profit, stop_loss]``，包装后自检 ``is_bracket()`` 为 True。

    Raises
    ------
    ValueError
        - 三腿标的不一致
        - TP/SL 方向未与 entry 相反
        - TP/SL 数量超过 entry（超量对冲，O6；下限自由 = 部分止盈合法）
        - 价格关系非法（镜像 conditional_shared._validate_bracket_price_relationship
          语义：BUY 要求 tp > entry > sl；SELL 要求 tp < entry < sl；entry 市价时
          只比 tp vs sl）
        - 关联字段不符 is_bracket 契约（entry 非 OTO / TP/SL 非 OUO / parent 不对 /
          非 reduce-only）

    两级结构结论（1.231 wheel 实测）：OrderList 无嵌套两级表达，bracket 以单层
    3 单列表 + parent/child contingency 表达；TP/SL 间在 NT bracket 模型为 OUO
    （One-Updates-the-Other 比例联动），与自研 BracketOrder 规格「TP/SL 互撤」
    OCO 语义存在差异（D2 裁决：影子对照后再适配）。若须 OCO 语义，Phase 3 由
    manager 侧用 build_oco_pair 在列表外组合两层 OrderList。
    """
    for leg_role, leg in (("take_profit", take_profit), ("stop_loss", stop_loss)):
        if leg.instrument_id != entry.instrument_id:
            raise ValueError(
                f"{leg_role} 标的 {leg.instrument_id} 与 entry {entry.instrument_id} 不一致"
            )
    entry_side = entry.side
    if take_profit.side == entry_side or stop_loss.side == entry_side:
        raise ValueError(
            f"TP/SL 方向必须与 entry 相反 "
            f"(entry={entry_side}, tp={take_profit.side}, sl={stop_loss.side})"
        )

    # O6（2026-09-30）：腿量上限校验 —— TP/SL 数量超过 entry 属超量对冲形态
    # （触发时卖出将超过持仓，A 股无裸卖空通道必拒），构建期 fail-fast。
    # 下限不设：部分止盈/部分止损（腿量 < entry）是合法策略（NT 原生 OUO
    # 联动与 O7 缩量激活均按入场实际成交量管理腿量，不要求等量）。
    for leg_role, leg in (("take_profit", take_profit), ("stop_loss", stop_loss)):
        if leg.quantity > entry.quantity:
            raise ValueError(
                f"{leg_role} 数量 {int(leg.quantity)} 超过 entry {int(entry.quantity)} —— "
                f"超量对冲腿触发时卖出将超过持仓（通道必拒）；部分止盈请用更小腿量，"
                f"不得反向放大"
            )

    entry_price = _order_reference_price(entry, required=False, role="entry")
    tp_price = _order_reference_price(take_profit, required=True, role="take_profit")
    sl_price = _order_reference_price(stop_loss, required=True, role="stop_loss")
    assert tp_price is not None and sl_price is not None  # required=True 保证
    if entry_price is not None:
        if entry_side == OrderSide.BUY:
            if not (tp_price > entry_price > sl_price):
                raise ValueError(
                    f"多头 bracket 价格关系错误: 要求 tp({tp_price}) > "
                    f"entry({entry_price}) > sl({sl_price})"
                )
        elif not (tp_price < entry_price < sl_price):
            raise ValueError(
                f"空头 bracket 价格关系错误: 要求 tp({tp_price}) < "
                f"entry({entry_price}) < sl({sl_price})"
            )
    elif entry_side == OrderSide.BUY and tp_price <= sl_price:
        raise ValueError(f"多头 bracket 市价入场要求 tp({tp_price}) > sl({sl_price})")
    elif entry_side == OrderSide.SELL and tp_price >= sl_price:
        raise ValueError(f"空头 bracket 市价入场要求 tp({tp_price}) < sl({sl_price})")

    if entry.contingency_type != ContingencyType.OTO:
        raise ValueError(
            f"entry 必须携带 ContingencyType.OTO（构建期写入），got {entry.contingency_type}"
        )
    for leg_role, leg in (("take_profit", take_profit), ("stop_loss", stop_loss)):
        if leg.contingency_type != ContingencyType.OUO:
            raise ValueError(
                f"{leg_role} 必须携带 ContingencyType.OUO（构建期写入），got {leg.contingency_type}"
            )
        if leg.parent_order_id != entry.client_order_id:
            raise ValueError(
                f"{leg_role} 的 parent_order_id 必须为 entry 的 {entry.client_order_id}"
            )
        if not leg.is_reduce_only:
            raise ValueError(f"{leg_role} 必须为 reduce-only（is_bracket 契约）")

    order_list = build_leg_group(
        _order_list_id(order_list_id, "BRKT"),
        [entry, take_profit, stop_loss],
    )
    if not order_list.is_bracket():
        raise ValueError("bracket 腿组自检失败: is_bracket() 返回 False")
    return order_list


def build_order_emulator_config(*, debug: bool = False) -> OrderEmulatorConfig:
    """构建 1.231 OrderEmulator 配置实例.

    Parameters
    ----------
    debug : bool, default False
        是否开启 OrderEmulator 调试日志.

    Returns
    -------
    OrderEmulatorConfig
        1.231 存在独立 config 类 ``nautilus_trader.config.OrderEmulatorConfig``
        （wheel 实测：frozen dataclass，唯一字段 ``debug: bool = False``），直接返回
        配置实例；OrderEmulator 构造签名 ``OrderEmulator(portfolio, msgbus, cache,
        clock, config=None)`` 由 Phase 3 接线时使用。
    """
    return OrderEmulatorConfig(debug=debug)


def realign_order_strategy_id(order: Order, strategy_id: StrategyId) -> Order:
    """真实重建等价订单并把 ``strategy_id`` 对齐为给定值（不 hack 内部字段）.

    背景（nt_conditional_bridge 模块 docstring 结论 4）：NT 订单属性构造后只读（``model/orders/
    base.pxd`` ``cdef readonly StrategyId strategy_id`` 实测），strategy_id 无法
    事后修改；对齐只能构造**新的**等价订单。本函数按 ``OrderType`` 分发到对应
    真实构造器，保留原 client_order_id / 关联字段 / 价格与触发字段 / ts_init
    （审计可追溯）；``init_id`` 重新生成（新订单实例）。仅覆盖条件单域订单类型
    （``nt_order_from_spec`` / ``build_simple_trigger_order`` 产出：LIMIT /
    MARKET / STOP_MARKET / LIMIT_IF_TOUCHED / MARKET_IF_TOUCHED）；其余类型
    fail-closed 抛 ValueError（不猜测构造）。构造期字段按条件单工厂的实际写入
    集复制（GTC / 无 display_qty / 无 trigger_instrument_id / 无 expire_time），
    超出该集的字段不在此承接。
    """
    common: dict[str, Any] = dict(
        trader_id=order.trader_id,
        strategy_id=strategy_id,
        instrument_id=order.instrument_id,
        client_order_id=order.client_order_id,
        order_side=order.side,
        quantity=order.quantity,
        time_in_force=order.time_in_force,
        init_id=UUID4(),
        ts_init=order.ts_init,
        reduce_only=order.is_reduce_only,
        quote_quantity=order.is_quote_quantity,
        contingency_type=order.contingency_type,
        order_list_id=order.order_list_id,
        linked_order_ids=order.linked_order_ids,
        parent_order_id=order.parent_order_id,
        exec_algorithm_id=order.exec_algorithm_id,
        exec_algorithm_params=order.exec_algorithm_params,
        exec_spawn_id=order.exec_spawn_id,
        tags=order.tags,
    )
    order_type = order.order_type
    if order_type == OrderType.LIMIT:
        assert isinstance(order, LimitOrder)
        return LimitOrder(
            **common,
            price=order.price,
            post_only=order.is_post_only,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.MARKET:
        return MarketOrder(**common)
    if order_type == OrderType.STOP_MARKET:
        assert isinstance(order, StopMarketOrder)
        return StopMarketOrder(
            **common,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.LIMIT_IF_TOUCHED:
        assert isinstance(order, LimitIfTouchedOrder)
        return LimitIfTouchedOrder(
            **common,
            price=order.price,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            post_only=order.is_post_only,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.MARKET_IF_TOUCHED:
        assert isinstance(order, MarketIfTouchedOrder)
        return MarketIfTouchedOrder(
            **common,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            emulation_trigger=order.emulation_trigger,
        )
    raise ValueError(
        f"条件单桥 strategy_id 对齐不支持订单类型 {order.order_type} "
        f"(coid={order.client_order_id})，fail-closed 拒绝对齐"
    )


def rebuild_order_with_quantity(order: Order, quantity: int) -> Order:
    """真实重建等价订单并把 ``quantity`` 覆写为给定值（O7 缩量激活，2026-09-29）.

    与 :func:`realign_order_strategy_id` 同构（NT 订单属性构造后只读，只能
    构造新等价订单），保留 ``client_order_id`` / OCO·OTO 关联字段
    （``order_list_id`` / ``linked_order_ids`` / ``parent_order_id``）/ 价格与
    触发字段 / ``ts_init``；**因此账本 ``leg_coids`` 与桥 pending 簿记天然
    不变，无需回写**。数量精度继承原 ``Quantity`` 的 precision。

    缩量激活消费方统一经 :func:`shrink_order_to_filled_quantity` 调用，避免 O6
    允许的小退出腿被入场成交量放大。覆盖类型集与 realign 相同（条件单域五类），
    其余 fail-closed 抛 ValueError。
    """
    common: dict[str, Any] = dict(
        trader_id=order.trader_id,
        strategy_id=order.strategy_id,
        instrument_id=order.instrument_id,
        client_order_id=order.client_order_id,
        order_side=order.side,
        quantity=Quantity(quantity, precision=order.quantity.precision),
        time_in_force=order.time_in_force,
        init_id=UUID4(),
        ts_init=order.ts_init,
        reduce_only=order.is_reduce_only,
        quote_quantity=order.is_quote_quantity,
        contingency_type=order.contingency_type,
        order_list_id=order.order_list_id,
        linked_order_ids=order.linked_order_ids,
        parent_order_id=order.parent_order_id,
        exec_algorithm_id=order.exec_algorithm_id,
        exec_algorithm_params=order.exec_algorithm_params,
        exec_spawn_id=order.exec_spawn_id,
        tags=order.tags,
    )
    order_type = order.order_type
    if order_type == OrderType.LIMIT:
        assert isinstance(order, LimitOrder)
        return LimitOrder(
            **common,
            price=order.price,
            post_only=order.is_post_only,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.MARKET:
        return MarketOrder(**common)
    if order_type == OrderType.STOP_MARKET:
        assert isinstance(order, StopMarketOrder)
        return StopMarketOrder(
            **common,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.LIMIT_IF_TOUCHED:
        assert isinstance(order, LimitIfTouchedOrder)
        return LimitIfTouchedOrder(
            **common,
            price=order.price,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            post_only=order.is_post_only,
            emulation_trigger=order.emulation_trigger,
        )
    if order_type == OrderType.MARKET_IF_TOUCHED:
        assert isinstance(order, MarketIfTouchedOrder)
        return MarketIfTouchedOrder(
            **common,
            trigger_price=order.trigger_price,
            trigger_type=order.trigger_type,
            emulation_trigger=order.emulation_trigger,
        )
    raise ValueError(
        f"条件单桥数量覆写重建不支持订单类型 {order.order_type} "
        f"(coid={order.client_order_id})，fail-closed 拒绝重建"
    )


def shrink_order_to_filled_quantity(order: Order, filled_quantity: int) -> Order:
    """退出腿以原申报量和入场成交量的较小者提交，保留 NT 数量精度及关联字段。"""
    maximum = Quantity(filled_quantity, precision=order.quantity.precision)
    if order.quantity <= maximum:
        return order
    return rebuild_order_with_quantity(order, filled_quantity)
