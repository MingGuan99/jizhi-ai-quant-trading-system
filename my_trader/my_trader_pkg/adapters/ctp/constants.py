"""CTP 期货柜台适配器共享常量与映射表(M0).

集中定义 NT ↔ CTP(上期技术 ``CThostFtdcXxx``)之间的纯字符串枚举映射,
供 ``order_mapping`` / ``execution`` / ``execution_reporter`` 等模块统一导入,
避免多处硬编码导致漂移(对齐 ``adapters/common/constants.py`` 的组织方式)。

**常量来源**:全部取自 ``openctp_ctp.thosttraderapi`` 真实 import 内省
(CTP API 6.7.11),并由 ``tests/test_ctp_constants.py`` 的交叉校验测试在
``openctp_ctp`` 可用时逐一比对 ``THOST_FTDC_*``,防止手抄漂移。

**刻意不依赖**:本模块只用标准库,**不导入** ``nautilus_trader`` /
``openctp_ctp`` —— 使纯函数层(映射 / 开平推导 / 门控)在没有这两个重依赖
的最小环境下也能 import + 单测(M0「不连柜台」)。NT 枚举一律以其 ``.name``
字符串(如 ``"LIMIT"`` / ``"BUY"``)参与映射。
"""

from __future__ import annotations

import logging
from typing import Final

# 2026-08-18 共享层迁移(A-25 裁决 B 彻底版):futures_helpers 迁至 adapters/common,
# SUPPORTED_FUTURES_EXCHANGES 定义随迁(平台级期货交易所清单,非 CTP wire 常量,
# 定义正文原位于下方 SHFE/DCE/... 常量区);此处 re-export 保持 ctp 包内消费面
# (execution_wiring 等)与既有测试不变。
from my_trader_pkg.adapters.common.futures_helpers import SUPPORTED_FUTURES_EXCHANGES

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# CTP 交易常量(镜像 openctp_ctp.thosttraderapi.THOST_FTDC_*)
# ═══════════════════════════════════════════════════════════════

# 买卖方向 TThostFtdcDirectionType
CTP_DIRECTION_BUY: Final = "0"  # THOST_FTDC_D_Buy
CTP_DIRECTION_SELL: Final = "1"  # THOST_FTDC_D_Sell

# 开平标志 TThostFtdcOffsetFlagType
CTP_OFFSET_OPEN: Final = "0"  # THOST_FTDC_OF_Open
CTP_OFFSET_CLOSE: Final = "1"  # THOST_FTDC_OF_Close
CTP_OFFSET_FORCE_CLOSE: Final = "2"  # THOST_FTDC_OF_ForceClose
CTP_OFFSET_CLOSE_TODAY: Final = "3"  # THOST_FTDC_OF_CloseToday(平今)
CTP_OFFSET_CLOSE_YESTERDAY: Final = "4"  # THOST_FTDC_OF_CloseYesterday(平昨)

# 投机套保标志 TThostFtdcHedgeFlagType
CTP_HEDGE_SPECULATION: Final = "1"  # THOST_FTDC_HF_Speculation
CTP_HEDGE_ARBITRAGE: Final = "2"  # THOST_FTDC_HF_Arbitrage
CTP_HEDGE_HEDGE: Final = "3"  # THOST_FTDC_HF_Hedge

# 报单价格条件 TThostFtdcOrderPriceTypeType(仅列 M0 用到的)
CTP_PRICE_TYPE_ANY: Final = "1"  # THOST_FTDC_OPT_AnyPrice(市价,多数交易所不支持)
CTP_PRICE_TYPE_LIMIT: Final = "2"  # THOST_FTDC_OPT_LimitPrice(限价)
CTP_PRICE_TYPE_BEST: Final = "3"  # THOST_FTDC_OPT_BestPrice(本方最优)

# 有效期类型 TThostFtdcTimeConditionType
CTP_TC_IOC: Final = "1"  # THOST_FTDC_TC_IOC(立即完成否则撤销)
CTP_TC_GFS: Final = "2"  # THOST_FTDC_TC_GFS(本节有效)
CTP_TC_GFD: Final = "3"  # THOST_FTDC_TC_GFD(当日有效)
CTP_TC_GTD: Final = "4"  # THOST_FTDC_TC_GTD(指定日期前有效)
CTP_TC_GTC: Final = "5"  # THOST_FTDC_TC_GTC(撤销前有效)
CTP_TC_GFA: Final = "6"  # THOST_FTDC_TC_GFA(集合竞价有效)

# 成交量类型 TThostFtdcVolumeConditionType
CTP_VC_ANY: Final = "1"  # THOST_FTDC_VC_AV(任何数量)
CTP_VC_MIN: Final = "2"  # THOST_FTDC_VC_MV(最小数量)
CTP_VC_ALL: Final = "3"  # THOST_FTDC_VC_CV(全部数量)

# 触发条件 TThostFtdcContingentConditionType
CTP_CC_IMMEDIATELY: Final = "1"  # THOST_FTDC_CC_Immediately(立即,普通单)

# 强平原因 TThostFtdcForceCloseReasonType
CTP_FCC_NOT_FORCE_CLOSE: Final = "0"  # THOST_FTDC_FCC_NotForceClose

# 撤单操作标志 TThostFtdcActionFlagType
CTP_ACTION_DELETE: Final = "0"  # THOST_FTDC_AF_Delete(撤单)

# 报单状态 TThostFtdcOrderStatusType
CTP_OST_ALL_TRADED: Final = "0"  # THOST_FTDC_OST_AllTraded(全部成交)
CTP_OST_PART_TRADED_QUEUEING: Final = "1"  # 部分成交还在队列中
CTP_OST_PART_TRADED_NOT_QUEUEING: Final = "2"  # 部分成交不在队列中(已撤余量)
CTP_OST_NO_TRADE_QUEUEING: Final = "3"  # 未成交还在队列中(已挂单)
CTP_OST_NO_TRADE_NOT_QUEUEING: Final = "4"  # 未成交不在队列中
CTP_OST_CANCELED: Final = "5"  # THOST_FTDC_OST_Canceled(已撤单)
CTP_OST_UNKNOWN: Final = "a"  # THOST_FTDC_OST_Unknown(未知,中间态)
CTP_OST_NOT_TOUCHED: Final = "b"  # 尚未触发(条件单)
CTP_OST_TOUCHED: Final = "c"  # 已触发(条件单)

# 报单提交状态 TThostFtdcOrderSubmitStatusType
CTP_OSS_INSERT_SUBMITTED: Final = "0"  # 已经提交(中间态,尚未到交易所)
CTP_OSS_CANCEL_SUBMITTED: Final = "1"
CTP_OSS_MODIFY_SUBMITTED: Final = "2"
CTP_OSS_ACCEPTED: Final = "3"  # 已经接受(交易所确认)
CTP_OSS_INSERT_REJECTED: Final = "4"  # 报单已经被拒绝
CTP_OSS_CANCEL_REJECTED: Final = "5"
CTP_OSS_MODIFY_REJECTED: Final = "6"

# 报单录入错误来源标签(§14 #6:区分两类录入失败回调,供 M2 SimNow 实测核对触发条件)。
# 非柜台枚举,本项目自定义:OnRspOrderInsert 是**请求级**同步应答(参数/资金校验失败),
# OnErrRtnOrderInsert 是**交易所级**错误回报;两者都映射 generate_order_rejected,但来源不同。
CTP_INSERT_ERR_SRC_RSP: Final = "rsp_order_insert"  # OnRspOrderInsert(请求级,API 同步应答)
CTP_INSERT_ERR_SRC_ERR_RTN: Final = "err_rtn_order_insert"  # OnErrRtnOrderInsert(交易所级回报)
CTP_INSERT_ERR_SRC_UNKNOWN: Final = "unknown"  # 未标注来源(旧调用方/裸测试默认哨兵)

# 持仓多空方向 TThostFtdcPosiDirectionType
CTP_PD_NET: Final = "1"  # THOST_FTDC_PD_Net(净持仓,部分品种)
CTP_PD_LONG: Final = "2"  # THOST_FTDC_PD_Long(多头)
CTP_PD_SHORT: Final = "3"  # THOST_FTDC_PD_Short(空头)

# 持仓日期类型 TThostFtdcPositionDateType
CTP_PSD_TODAY: Final = "1"  # THOST_FTDC_PSD_Today(今仓)
CTP_PSD_HISTORY: Final = "2"  # THOST_FTDC_PSD_History(昨仓/历史)

# 私有流 / 公有流订阅模式 TThostFtdcTeResumeType(整数)
CTP_TERT_RESTART: Final = 0  # THOST_TERT_RESTART(从本交易日开始重传)
CTP_TERT_RESUME: Final = 1  # THOST_TERT_RESUME(从上次收到的续传)
CTP_TERT_QUICK: Final = 2  # THOST_TERT_QUICK(只传登录后的)
CTP_TERT_NONE: Final = 3  # THOST_TERT_NONE(不传)


# ═══════════════════════════════════════════════════════════════
# 期货交易所(CTP ExchangeID)与平今/平昨规则
# ═══════════════════════════════════════════════════════════════
# CTP ExchangeID 是交易所英文简称字符串。NT 的 InstrumentId.venue 必须用这些
# **真实交易所**(对齐 venue_router 铁律:venue 禁用技术通道名 CTP)。
SHFE: Final = "SHFE"  # 上海期货交易所
DCE: Final = "DCE"  # 大连商品交易所
CZCE: Final = "CZCE"  # 郑州商品交易所
CFFEX: Final = "CFFEX"  # 中国金融期货交易所
INE: Final = "INE"  # 上海国际能源交易中心
GFEX: Final = "GFEX"  # 广州期货交易所

# SUPPORTED_FUTURES_EXCHANGES 定义已随 futures_helpers 迁至 adapters/common(见顶部 re-export)。

# 平仓必须显式区分平今(CloseToday)/平昨(CloseYesterday)的交易所。
# 上期所(SHFE)与能源中心(INE)按此规则;其余交易所统一用 Close(柜台自动匹配)。
# 依据:CTP 业务规则 + 草案 §6.2(落地需 M1/M2 仿真核对各品种手续费口径)。
EXCHANGES_REQUIRING_EXPLICIT_CLOSE_TODAY: Final[frozenset[str]] = frozenset({SHFE, INE})


# ═══════════════════════════════════════════════════════════════
# NT ↔ CTP 枚举映射
# ═══════════════════════════════════════════════════════════════

# NT OrderSide.name → CTP Direction
NT_SIDE_TO_CTP_DIRECTION: Final[dict[str, str]] = {
    "BUY": CTP_DIRECTION_BUY,
    "SELL": CTP_DIRECTION_SELL,
}
CTP_DIRECTION_TO_NT_SIDE: Final[dict[str, str]] = {
    CTP_DIRECTION_BUY: "BUY",
    CTP_DIRECTION_SELL: "SELL",
}

# §11 审计 P3-11:NT_ORDER_TYPE_TO_CTP_PRICE_TYPE 死代码已删 —— order_mapping 对非市价单
# 硬编码只认 LIMIT(不查本表),保留会构成"同语义双实现"漂移隐患。市价类由 order_mapping
# 合成(LimitPrice + 涨跌停/对手价 + IOC)。

# NT TimeInForce.name → (CTP TimeCondition, CTP VolumeCondition)
# FOK = IOC + 全部成交;FAK/IOC = IOC + 任意数量。
NT_TIF_TO_CTP: Final[dict[str, tuple[str, str]]] = {
    "GTC": (CTP_TC_GTC, CTP_VC_ANY),
    "DAY": (CTP_TC_GFD, CTP_VC_ANY),
    "GTD": (CTP_TC_GTD, CTP_VC_ANY),
    "IOC": (CTP_TC_IOC, CTP_VC_ANY),
    "FOK": (CTP_TC_IOC, CTP_VC_ALL),
    "AT_THE_OPEN": (CTP_TC_GFA, CTP_VC_ANY),
    "AT_THE_CLOSE": (CTP_TC_GFA, CTP_VC_ANY),
}

# CTP OrderStatus → 语义类别(供 execution_reporter FSM 分流)
# 仅做粗分类;精确 FSM 必须用 M1/M2 仿真真实回报时序对齐(草案 §6.5 / §14)。
CTP_STATUS_FINAL_FILLED: Final = "FILLED"
CTP_STATUS_FINAL_CANCELED: Final = "CANCELED"
CTP_STATUS_ACCEPTED: Final = "ACCEPTED"
CTP_STATUS_PARTIAL: Final = "PARTIALLY_FILLED"
CTP_STATUS_INTERMEDIATE: Final = "INTERMEDIATE"  # 中间态:不发 NT 事件(对齐华鑫)

CTP_ORDER_STATUS_CATEGORY: Final[dict[str, str]] = {
    CTP_OST_ALL_TRADED: CTP_STATUS_FINAL_FILLED,
    CTP_OST_PART_TRADED_QUEUEING: CTP_STATUS_PARTIAL,
    CTP_OST_PART_TRADED_NOT_QUEUEING: CTP_STATUS_PARTIAL,
    CTP_OST_NO_TRADE_QUEUEING: CTP_STATUS_ACCEPTED,
    CTP_OST_NO_TRADE_NOT_QUEUEING: CTP_STATUS_INTERMEDIATE,
    CTP_OST_CANCELED: CTP_STATUS_FINAL_CANCELED,
    CTP_OST_UNKNOWN: CTP_STATUS_INTERMEDIATE,
    CTP_OST_NOT_TOUCHED: CTP_STATUS_INTERMEDIATE,
    CTP_OST_TOUCHED: CTP_STATUS_INTERMEDIATE,
}


def normalize_nt_enum_name(value: object) -> str:
    """把 NT Enum / str / None 统一映射为大写名称(如 ``OrderType.LIMIT`` → ``"LIMIT"``).

    通用 NT 枚举名归一,语义等价于 ``adapters.common.constants.normalize_nt_enum_name``;
    此处 CTP 独立实现,刻意不 import huaxin 子包(避免 ctp→huaxin 跨适配器耦合,
    且保持纯函数层零重依赖)。

    - NT enum:返回 ``.name``;
    - str:去掉 ``"OrderType."`` 之类前缀、转大写;
    - None / 空:返回 ``""``。
    """
    if value is None:
        return ""
    name = getattr(value, "name", None)
    if name is not None:
        try:
            return str(name).upper()
        except Exception:  # pragma: no cover - 防御性
            logger.debug("NT 枚举名转大写失败，回退 str() 继续: %r", value, exc_info=True)
            pass
    text = str(value)
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text.upper()


def map_nt_side_to_ctp_direction(side: object) -> str:
    """NT OrderSide → CTP Direction. 缺失 / 未知一律 fail-fast。"""
    name = normalize_nt_enum_name(side)
    if name not in NT_SIDE_TO_CTP_DIRECTION:
        raise ValueError(f"无法把 NT OrderSide={name!r} 映射到 CTP Direction")
    return NT_SIDE_TO_CTP_DIRECTION[name]


def map_nt_tif_to_ctp(tif: object) -> tuple[str, str]:
    """NT TimeInForce → (CTP TimeCondition, CTP VolumeCondition).

    空 / None 视为 ``DAY``(最常见默认,与华鑫一致);未知 fail-fast。
    """
    name = normalize_nt_enum_name(tif)
    if not name:
        return NT_TIF_TO_CTP["DAY"]
    if name not in NT_TIF_TO_CTP:
        raise ValueError(f"不支持的 NT TimeInForce={name!r},请扩展 NT_TIF_TO_CTP")
    return NT_TIF_TO_CTP[name]


def is_close_today_exchange(exchange: str) -> bool:
    """该交易所平仓是否必须显式区分平今/平昨(SHFE / INE 为 True)。

    §11 审计 P3-1:入参 strip+upper 归一,与 ``futures_helpers.is_futures`` 的
    ``venue.upper()`` 口径一致 —— 防御非标准大小写 venue 误判致 SHFE/INE 平今走通用
    Close 被柜台拒(err1009)。
    """
    return exchange.strip().upper() in EXCHANGES_REQUIRING_EXPLICIT_CLOSE_TODAY


__all__ = [
    "CFFEX",
    "CTP_ACTION_DELETE",
    "CTP_CC_IMMEDIATELY",
    "CTP_DIRECTION_BUY",
    "CTP_DIRECTION_SELL",
    "CTP_DIRECTION_TO_NT_SIDE",
    "CTP_FCC_NOT_FORCE_CLOSE",
    "CTP_HEDGE_SPECULATION",
    "CTP_INSERT_ERR_SRC_ERR_RTN",
    "CTP_INSERT_ERR_SRC_RSP",
    "CTP_INSERT_ERR_SRC_UNKNOWN",
    "CTP_OFFSET_CLOSE",
    "CTP_OFFSET_CLOSE_TODAY",
    "CTP_OFFSET_CLOSE_YESTERDAY",
    "CTP_OFFSET_OPEN",
    "CTP_ORDER_STATUS_CATEGORY",
    "CTP_OSS_INSERT_REJECTED",
    "CTP_OST_ALL_TRADED",
    "CTP_OST_CANCELED",
    "CTP_PD_LONG",
    "CTP_PD_NET",
    "CTP_PD_SHORT",
    "CTP_PRICE_TYPE_ANY",
    "CTP_PRICE_TYPE_LIMIT",
    "CTP_PSD_HISTORY",
    "CTP_PSD_TODAY",
    "CTP_STATUS_ACCEPTED",
    "CTP_STATUS_FINAL_CANCELED",
    "CTP_STATUS_FINAL_FILLED",
    "CTP_STATUS_INTERMEDIATE",
    "CTP_STATUS_PARTIAL",
    "CTP_TC_GFD",
    "CTP_TC_IOC",
    "CTP_TERT_RESUME",
    "CTP_VC_ALL",
    "CTP_VC_ANY",
    "CZCE",
    "DCE",
    "EXCHANGES_REQUIRING_EXPLICIT_CLOSE_TODAY",
    "GFEX",
    "INE",
    "NT_SIDE_TO_CTP_DIRECTION",
    "NT_TIF_TO_CTP",
    "SHFE",
    "SUPPORTED_FUTURES_EXCHANGES",
    "is_close_today_exchange",
    "map_nt_side_to_ctp_direction",
    "map_nt_tif_to_ctp",
    "normalize_nt_enum_name",
]
