"""CTP 交易数据类型 — 跨 market / execution 共享的纯数据 dataclass(Ctp 前缀隔离).

对齐 ``adapters/common/types.py`` 的组织方式:唯一外部依赖是标准库
``dataclasses`` / ``logging``,**不依赖** ``nautilus_trader`` / ``openctp_ctp`` /
交易侧模块。

**数据类型隔离铁律**(``.trae/rules/authority_sources.md``):CTP 私有结构一律加
``Ctp`` 前缀,禁止与 NautilusTrader 官方 ``QuoteTick`` / ``OrderEvent`` 或华鑫
``Huaxin*`` 同名。

字段命名直接对应 ``openctp_ctp`` 的 ``CThostFtdcXxxField`` 成员(snake_case 化),
便于 ``order_mapping`` 在 SPI 回调线程内把 Swig 字段拷进这些 dataclass 后再跨线程
投递(草案 §4:绝不把 Swig 指针跨线程持有)。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

_logger = logging.getLogger(__name__)


@dataclass
class CtpOrderRequest:
    """CTP 下单请求中间结构(NautilusTrader Order → ``CThostFtdcInputOrderField``).

    封装组报单字段所需的全部信息;由 ``order_mapping.build_ctp_order_request``
    从 NT Order + 持仓账本推导得到,再由 ``execution_sender`` 填进 Swig 结构体
    并调 ``ReqOrderInsert``。
    """

    instrument_id: str  # 纯合约代码(去 venue),填 InstrumentID
    exchange_id: str  # SHFE/DCE/... 填 ExchangeID
    direction: str  # CTP Direction("0"买/"1"卖)
    offset_flag: str  # CTP CombOffsetFlag(开/平/平今/平昨)
    hedge_flag: str  # CTP CombHedgeFlag(投机/套保)
    order_price_type: str  # CTP OrderPriceType(限价/市价)
    limit_price: float  # 限价(市价模拟时填涨跌停/对手价)
    volume: int  # 手数(VolumeTotalOriginal),非股数
    time_condition: str  # CTP TimeCondition(IOC/GFD/...)
    volume_condition: str  # CTP VolumeCondition(任意/全部/最小)
    order_ref: str  # 本地报单引用,回报反查 client_order_id 的钥匙
    client_order_id: str  # NT ClientOrderId
    contingent_condition: str  # CTP ContingentCondition(普通单=立即)
    force_close_reason: str  # CTP ForceCloseReason(非强平)
    min_volume: int = 1  # 最小成交量(FOK/FAK 用)
    is_market_synthesized: bool = False  # 是否由 MARKET 合成的限价单(审计用)


@dataclass
class CtpOrderReport:
    """CTP 报单状态回报中间结构(对应 ``OnRtnOrder`` 的 ``CThostFtdcOrderField``).

    ``client_order_id`` 可能为 ``None``:CTP 回报只带 ``OrderRef`` +
    ``FrontID`` + ``SessionID``(不带 NT CID),需由
    ``order_mapping`` 用三层映射 ``(front_id, session_id, order_ref)`` → CID
    还原;还原不到则为"幽灵单"(对齐华鑫 gotcha)。
    """

    client_order_id: str | None
    order_ref: str
    front_id: int
    session_id: int
    order_sys_id: str  # 交易所柜台编号(中间态可能为空,ACCEPTED 后落地)
    exchange_id: str
    instrument_id: str
    direction: str
    offset_flag: str
    order_status: str  # CTP OrderStatus 原值(转换前)
    order_submit_status: str  # CTP OrderSubmitStatus 原值
    limit_price: float
    volume_total_original: int
    volume_traded: int
    volume_total: int  # 剩余未成交
    insert_time: str = ""
    status_msg: str = ""


@dataclass
class CtpTradeReport:
    """CTP 成交回报中间结构(对应 ``OnRtnTrade`` 的 ``CThostFtdcTradeField``).

    注意:CTP ``TradeField`` **不含** ``FrontID`` / ``SessionID``,只有
    ``OrderRef`` + ``OrderSysID``。因此成交→CID 的反查以 ``order_sys_id`` 为可靠键
    (报单 ACCEPTED 时已登记 ``order_sys_id`` → CID);``order_ref`` 单独不跨 session
    唯一,仅作辅助。
    """

    trade_id: str
    order_ref: str
    order_sys_id: str
    exchange_id: str
    instrument_id: str
    direction: str
    offset_flag: str  # 平今/平昨/开 —— 仓位账本据此增减今昨仓
    hedge_flag: str
    price: float
    volume: int
    trade_time: str = ""
    trade_date: str = ""
    client_order_id: str | None = None  # 反查后回填


@dataclass
class CtpPosition:
    """CTP 持仓快照行(对应 ``CThostFtdcInvestorPositionField`` 的精简子集).

    用于 ``position_ledger`` 从 ``OnRspQryInvestorPosition`` 初始化今昨仓。
    CTP 按 (合约, 多空方向, 持仓日期[今/昨]) 拆分多行,故同一合约同一方向
    可能有今仓行 + 昨仓行两条。
    """

    instrument_id: str
    exchange_id: str
    posi_direction: str  # 持仓多空方向(净=1/多=2/空=3,Long/Short)
    position_date: str  # 持仓日期类型(今仓=1 / 昨仓=2)
    position: int  # 总持仓
    today_position: int  # 今仓
    yd_position: int  # 昨仓
    use_margin: float = 0.0  # 占用保证金
    position_cost: float = 0.0


__all__ = [
    "CtpOrderReport",
    "CtpOrderRequest",
    "CtpPosition",
    "CtpTradeReport",
]
