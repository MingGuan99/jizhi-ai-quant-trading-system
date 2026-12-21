"""NT Order ↔ CTP 报单字段映射 + SPI 字段拷贝(M0,纯函数).

两类纯函数,均**不依赖** ``nautilus_trader`` / ``openctp_ctp``:

1. :func:`build_ctp_order_requests` —— 把一笔 NT 报单按持仓推导成一到多笔
   :class:`CtpOrderRequest`(开平拆单 + MARKET 合成限价),供 ``execution_sender``
   填进 ``CThostFtdcInputOrderField`` 调 ``ReqOrderInsert``;
2. :func:`ctp_order_field_to_report` / :func:`ctp_trade_field_to_report` ——
   在 SPI 回调 C++ 线程内把 Swig 字段拷进 dataclass(草案 §4:绝不持有
   Swig 指针跨线程),消费 duck-typed field(单测用 ``SimpleNamespace`` 复刻)。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from typing import Any

from my_trader_pkg.adapters.ctp.constants import (
    CTP_CC_IMMEDIATELY,
    CTP_FCC_NOT_FORCE_CLOSE,
    CTP_HEDGE_SPECULATION,
    CTP_OFFSET_OPEN,
    CTP_OSS_INSERT_REJECTED,
    CTP_OST_CANCELED,
    CTP_OST_NO_TRADE_NOT_QUEUEING,
    CTP_OST_NO_TRADE_QUEUEING,
    CTP_OST_PART_TRADED_NOT_QUEUEING,
    CTP_OST_PART_TRADED_QUEUEING,
    CTP_PRICE_TYPE_LIMIT,
    CTP_TC_IOC,
    map_nt_side_to_ctp_direction,
    map_nt_tif_to_ctp,
    normalize_nt_enum_name,
)
from my_trader_pkg.adapters.ctp.position_ledger import CtpPositionLedger
from my_trader_pkg.adapters.ctp.types import CtpOrderReport, CtpOrderRequest, CtpTradeReport

logger = logging.getLogger(__name__)

# 市价类 NT OrderType(期交所多不支持 AnyPrice,统一合成限价)
_MARKET_TYPE_NAMES = frozenset({"MARKET", "MOC", "MOO", "MARKET_TO_LIMIT"})


def is_market_order_type(order_type: object) -> bool:
    """是否市价类报单(含五档剩转限)。"""
    return normalize_nt_enum_name(order_type) in _MARKET_TYPE_NAMES


def build_ctp_order_requests(
    *,
    symbol: str,
    exchange_id: str,
    side: object,
    order_type: object,
    time_in_force: object,
    quantity: int,
    client_order_id: str,
    ledger: CtpPositionLedger,
    order_ref_alloc: Callable[[], str],
    limit_price: float | None = None,
    hedge_flag: str = CTP_HEDGE_SPECULATION,
    market_price_fn: Callable[[str], float] | None = None,
    close_today_first: bool = False,
    open_only: bool = False,
) -> list[CtpOrderRequest]:
    """把 NT 报单拆成一到多笔 ``CtpOrderRequest``。

    Parameters
    ----------
    symbol, exchange_id : str
        纯合约代码 + 交易所(SHFE/DCE/...)。
    side, order_type, time_in_force :
        NT 枚举或其 ``.name`` 字符串。
    quantity : int
        手数(> 0)。
    ledger : CtpPositionLedger
        当前持仓账本,用于开平今昨推导。
    order_ref_alloc : Callable[[], str]
        每笔子报单分配一个唯一 OrderRef(回报反查 client_order_id 的钥匙)。
    limit_price : float | None
        限价单价格;市价单可为 None(由 ``market_price_fn`` 合成)。
    market_price_fn : Callable[[str], float] | None
        市价单合成限价取价函数 ``(symbol) -> 对手价``(side-aware 对手价/涨跌停 —— 由调用方
        ``functools.partial`` 绑 ``order.side``,SELL→买一/跌停、BUY→卖一/涨停;无有效行情返
        ``NaN``,经下方 isnan 校验拒单);市价单时必须提供且返回有效价。
    open_only : bool
        强制开仓:跳过 ``ledger.plan_offsets`` 开平推导,直出单笔 ``Open(0)`` 报单。
        供高层「反手」开仓腿用 —— 平仓腿尚未成交时 ``ledger`` 仍含旧持仓,若再走
        ``plan_offsets`` 会把本该开仓的反向单误判成平仓(把刚平的仓又平一遍 / 平错)。
        见 ``execution.reverse_position``。默认 ``False``(走正常开平推导)。

    Raises
    ------
    ValueError
        quantity<=0;限价单缺/非法 limit_price;市价单缺 market_price_fn 或取价无效;
        未知 order_type / time_in_force / side(经底层 map_* fail-fast)。
    """
    if quantity <= 0:
        raise ValueError(f"quantity 必须 > 0,实得 {quantity}")

    ctp_direction = map_nt_side_to_ctp_direction(side)

    # 价格类型 + 价格 + 时间/数量条件
    if is_market_order_type(order_type):
        if market_price_fn is None:
            raise ValueError("市价单需提供 market_price_fn 以合成限价(期交所多不支持 AnyPrice)")
        # 市价合成取价:market_price_fn 已由调用方 functools.partial 绑 order.side(side-aware,
        # SELL→买一/跌停、BUY→卖一/涨停);无有效行情返 NaN,下方 isnan 校验拒单(不外泄垃圾价)。
        synth = float(market_price_fn(symbol))
        if math.isnan(synth) or math.isinf(synth) or synth <= 0:
            raise ValueError(f"市价单合成限价无效: {synth!r}(行情缺失/哨兵?)")
        price = synth
        price_type = CTP_PRICE_TYPE_LIMIT
        # §11 审计 P3-12:市价即时(IOC),但 volume_condition 尊重 TIF(FOK→全部成交 VC_ALL,
        # 其它→任意 VC_ANY),不再无视用户 FOK 原子性意图。
        _, volume_condition = map_nt_tif_to_ctp(time_in_force)
        time_condition = CTP_TC_IOC
        is_market_synth = True
    else:
        name = normalize_nt_enum_name(order_type)
        if name != "LIMIT":
            raise ValueError(f"不支持的 NT OrderType={name!r}(M0 仅支持 LIMIT 与市价类合成)")
        if limit_price is None or not math.isfinite(float(limit_price)) or float(limit_price) <= 0:
            raise ValueError(f"限价单 limit_price 非法: {limit_price!r}")
        price = float(limit_price)
        price_type = CTP_PRICE_TYPE_LIMIT
        time_condition, volume_condition = map_nt_tif_to_ctp(time_in_force)
        is_market_synth = False

    if open_only:
        # 反手开仓腿等高层路径:强制 Open,不查账本(避免平仓腿未成交致账本陈旧而误推平仓)。
        offset_plan: list[tuple[str, int]] = [(CTP_OFFSET_OPEN, quantity)]
    else:
        offset_plan = ledger.plan_offsets(
            symbol, exchange_id, side, quantity, close_today_first=close_today_first
        )

    requests: list[CtpOrderRequest] = []
    for offset_flag, vol in offset_plan:
        requests.append(
            CtpOrderRequest(
                instrument_id=symbol,
                exchange_id=exchange_id,
                direction=ctp_direction,
                offset_flag=offset_flag,
                hedge_flag=hedge_flag,
                order_price_type=price_type,
                limit_price=price,
                volume=vol,
                time_condition=time_condition,
                volume_condition=volume_condition,
                order_ref=order_ref_alloc(),
                client_order_id=client_order_id,
                contingent_condition=CTP_CC_IMMEDIATELY,
                force_close_reason=CTP_FCC_NOT_FORCE_CLOSE,
                min_volume=1,
                is_market_synthesized=is_market_synth,
            )
        )
    return requests


# ── SPI 字段 → dataclass 拷贝(C++ 线程内调用) ──────────────────


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, ArithmeticError):
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError, ArithmeticError):
        return default


def ctp_order_field_to_report(
    field: object,
    *,
    client_order_id_resolver: Callable[[int, int, str], str | None] | None = None,
) -> CtpOrderReport:
    """``CThostFtdcOrderField`` → :class:`CtpOrderReport`(纯字段拷贝).

    若提供 ``client_order_id_resolver``,用 ``(front_id, session_id, order_ref)``
    三层键还原 NT ClientOrderId(草案 §6.5);还原不到为 ``None``(幽灵单)。
    报单用 ``CombOffsetFlag``(组合开平),与成交的 ``OffsetFlag`` 字段名不同。
    """
    g = field
    front_id = _to_int(getattr(g, "FrontID", 0))
    session_id = _to_int(getattr(g, "SessionID", 0))
    order_ref = str(getattr(g, "OrderRef", "") or "")
    cid: str | None = None
    if client_order_id_resolver is not None:
        cid = client_order_id_resolver(front_id, session_id, order_ref)
    return CtpOrderReport(
        client_order_id=cid,
        order_ref=order_ref,
        front_id=front_id,
        session_id=session_id,
        order_sys_id=str(getattr(g, "OrderSysID", "") or ""),
        exchange_id=str(getattr(g, "ExchangeID", "") or ""),
        instrument_id=str(getattr(g, "InstrumentID", "") or ""),
        direction=str(getattr(g, "Direction", "") or ""),
        offset_flag=str(getattr(g, "CombOffsetFlag", "") or ""),
        order_status=str(getattr(g, "OrderStatus", "") or ""),
        order_submit_status=str(getattr(g, "OrderSubmitStatus", "") or ""),
        limit_price=_to_float(getattr(g, "LimitPrice", 0.0)),
        volume_total_original=_to_int(getattr(g, "VolumeTotalOriginal", 0)),
        volume_traded=_to_int(getattr(g, "VolumeTraded", 0)),
        volume_total=_to_int(getattr(g, "VolumeTotal", 0)),
        insert_time=str(getattr(g, "InsertTime", "") or ""),
        status_msg=str(getattr(g, "StatusMsg", "") or ""),
    )


def ctp_trade_field_to_report(
    field: object,
    *,
    client_order_id_resolver: Callable[[str, str], str | None] | None = None,
) -> CtpTradeReport:
    """``CThostFtdcTradeField`` → :class:`CtpTradeReport`(纯字段拷贝).

    成交字段**无** FrontID/SessionID,只有 OrderRef + OrderSysID;
    ``client_order_id_resolver(order_sys_id, order_ref)`` 以 OrderSysID 为主键反查。
    成交用单 ``OffsetFlag`` 字段(与报单的 ``CombOffsetFlag`` 不同)。
    """
    g = field
    order_ref = str(getattr(g, "OrderRef", "") or "")
    order_sys_id = str(getattr(g, "OrderSysID", "") or "")
    cid: str | None = None
    if client_order_id_resolver is not None:
        cid = client_order_id_resolver(order_sys_id, order_ref)
    return CtpTradeReport(
        trade_id=str(getattr(g, "TradeID", "") or ""),
        order_ref=order_ref,
        order_sys_id=order_sys_id,
        exchange_id=str(getattr(g, "ExchangeID", "") or ""),
        instrument_id=str(getattr(g, "InstrumentID", "") or ""),
        direction=str(getattr(g, "Direction", "") or ""),
        offset_flag=str(getattr(g, "OffsetFlag", "") or ""),
        hedge_flag=str(getattr(g, "HedgeFlag", "") or ""),
        price=_to_float(getattr(g, "Price", 0.0)),
        volume=_to_int(getattr(g, "Volume", 0)),
        trade_time=str(getattr(g, "TradeTime", "") or ""),
        trade_date=str(getattr(g, "TradeDate", "") or ""),
        client_order_id=cid,
    )


# ── 报单回报 → NT 事件动作分类(纯函数,无 NT 依赖) ──────────────
# 把 CTP ``OnRtnOrder`` 的 (OrderStatus, OrderSubmitStatus) 归类为应触发的 NT
# 事件动作。**成交(generate_order_filled)由 OnRtnTrade 单独驱动**,故 AllTraded /
# 中间态在此一律 IGNORE(不在报单回报里发 fill,对齐 huaxin 与设计 §6.5)。
NT_ACTION_ACCEPT: str = "ACCEPT"  # → generate_order_accepted(仅当 NT 订单仍 INITIALIZED)
NT_ACTION_CANCEL: str = "CANCEL"  # → generate_order_canceled
NT_ACTION_REJECT: str = "REJECT"  # → generate_order_rejected
NT_ACTION_IGNORE: str = "IGNORE"  # 中间态 / AllTraded(成交由 OnRtnTrade 驱动)→ 不发事件

# P1-1 审计修复: 柜台风控拒单关键词(非标准 CTP 契约,但某些柜台如 SimNow 在资金不足时
# 用 NoTradeNotQueueing('4') + Accepted('3') + StatusMsg 含拒单关键词表示风控拒单)。
# 标准 CTP 契约下交易所废单是 InsertRejected('4') + Canceled('5'),已在下方第一分支处理。
# 此列表用于在 '2'/'4' 分支中识别非标准柜台的风控拒单,避免误归 CANCEL。
_REJECT_KEYWORDS: tuple[str, ...] = (
    "废单",
    "资金不足",
    "权限不足",
    "合约不存在",
    "价格异常",
    "超过持仓限额",
    "保证金不足",
)


def classify_ctp_order_report(
    order_status: str,
    order_submit_status: str,
    status_msg: str = "",
) -> str:
    """把 CTP 报单回报状态归类为 NT 事件动作(``NT_ACTION_*``)。

    判定顺序(先 submit 拒绝,再 order 终态,最后在途):

    1. ``OrderSubmitStatus == InsertRejected('4')`` → ``REJECT``(柜台录入拒绝;此时
       OrderStatus 常为 Unknown('a')/Canceled('5'),故必须先判 submit)。
    2. ``OrderStatus == Canceled('5')`` → ``CANCEL``(TTS 实测撤单态)。
    3. ``OrderStatus ∈ {PartTradedNotQueueing('2'), NoTradeNotQueueing('4')}`` →
       默认 ``CANCEL``:**不在队列且未全成** = 余量已被撤/废,属终态撤单(成交腿由
       OnRtnTrade 驱动)。⚠ 各柜台对 '2'/'4' 口径略有差异,**M2 SimNow 必须实测核对**
       (草案 §6.5/§14);幂等由调用方 ``order.is_closed`` 兜底,误判不会重复发事件。

       P1-1 审计修复(防御性增强): 若 ``status_msg`` 含柜台风控拒单关键词(如"废单"/
       "资金不足"),则归 ``REJECT`` 而非 ``CANCEL``。标准 CTP 契约下交易所废单是
       ``InsertRejected('4')`` + ``Canceled('5')``,已在第一分支处理;此增强防御
       非标准柜台(如 SimNow)用 ``NoTradeNotQueueing('4')`` + ``Accepted('3')`` +
       ``StatusMsg`` 含拒单关键词表示风控拒单的场景。不传 ``status_msg`` 时向后兼容
       (缺省空字符串,无拒单关键词,仍归 ``CANCEL``)。
    4. ``OrderStatus ∈ {NoTradeQueueing('3'), PartTradedQueueing('1')}`` → ``ACCEPT``:
       在交易所队列中(已报/部分成交仍挂),NT 订单需 ≥ ACCEPTED。
    5. 其余(AllTraded('0') / Unknown('a') / NotTouched('b') / Touched('c'))→ ``IGNORE``。
    """
    if order_submit_status == CTP_OSS_INSERT_REJECTED:
        return NT_ACTION_REJECT
    if order_status == CTP_OST_CANCELED:
        return NT_ACTION_CANCEL
    if order_status in (CTP_OST_PART_TRADED_NOT_QUEUEING, CTP_OST_NO_TRADE_NOT_QUEUEING):
        # P1-24 审计修复: NoTradeNotQueueing('4') 可能是柜台废单(应发 REJECT)
        # 而非策略主动撤单(应发 CANCEL)。当前 INS_REJ 已在前面分支处理,
        # 抵达此处说明 submit_status 非 INSERT_REJECTED, 故按 CANCEL 终态处理。
        # 不可盲目改为 REJECT(会误杀柜台主动撤单的正常回报)。
        # 幂等由调用方 order.is_closed 兜底, 误判不会重复发事件。
        # 详见 CTP 适配器设计文档 §6.5/§14。
        #
        # P1-1 审计修复(防御性增强): 若 StatusMsg 含柜台风控拒单关键词,
        # 归 REJECT 而非 CANCEL。防御非标准柜台(SimNow 等)的风控拒单行为:
        # NoTradeNotQueueing('4') + Accepted('3') + StatusMsg 含"废单"/"资金不足"。
        # 不传 status_msg 时向后兼容(缺省空字符串 → 仍归 CANCEL)。
        if status_msg and any(kw in status_msg for kw in _REJECT_KEYWORDS):
            return NT_ACTION_REJECT
        return NT_ACTION_CANCEL
    if order_status in (CTP_OST_NO_TRADE_QUEUEING, CTP_OST_PART_TRADED_QUEUEING):
        return NT_ACTION_ACCEPT
    return NT_ACTION_IGNORE


__all__ = [
    "NT_ACTION_ACCEPT",
    "NT_ACTION_CANCEL",
    "NT_ACTION_IGNORE",
    "NT_ACTION_REJECT",
    "build_ctp_order_requests",
    "classify_ctp_order_report",
    "ctp_order_field_to_report",
    "ctp_trade_field_to_report",
    "is_market_order_type",
]
