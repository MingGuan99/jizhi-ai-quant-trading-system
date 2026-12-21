"""CtpTraderSpi — CTP 交易 SPI 回调(M0,import-guarded).

继承 ``openctp_ctp.thosttraderapi.CThostFtdcTraderSpi``,在 C++ 回调线程内把
Swig 字段拷成 dataclass,经 :func:`spi_bridge.dispatch_to_loop` 投递到 asyncio
loop 线程交给 ``CtpExecutionClient`` 处理(草案 §4)。

**import-guard**:M0 最小环境未装 ``openctp-ctp`` 时,基类回退为 ``object``,
本模块仍可 import + 实例化(便于单测 ``OnRtnOrder`` / ``OnRtnTrade`` 桥接路径);
M1 装 ``openctp-ctp`` 后即用真实 SPI 基类。

数据回调(``OnRtnOrder`` / ``OnRtnTrade``)已实现真实桥接;连接/认证/登录/结算
确认/查询等回调为 M0 骨架(委托给 client 的对应 hook,缺失则记日志)。
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.adapters.ctp.constants import (
    CTP_INSERT_ERR_SRC_ERR_RTN,
    CTP_INSERT_ERR_SRC_RSP,
)
from my_trader_pkg.adapters.ctp.order_mapping import (
    ctp_order_field_to_report,
    ctp_trade_field_to_report,
)
from my_trader_pkg.adapters.ctp.spi_bridge import dispatch_to_loop
from my_trader_pkg.adapters.ctp.spi_bridge import snapshot_field as _snap

logger = logging.getLogger(__name__)


def _rsp_error_id(rsp: Any) -> int:
    """解析 pRspInfo.ErrorID:**保留 0**(成功/受理语义);缺失/None → -1(未知按错误)。

    审计 20260915 独立复核 must-fix:旧写法 ``int(getattr(rsp,"ErrorID",-1) or -1)`` 在
    ErrorID==0 时 ``0 or -1 → -1`` —— 柜台真发 0 到达 handler 前就被抹成 -1,下游
    ``handle_order_insert_error``/``handle_order_action_error`` 的 ``err_id == 0`` 早退
    (非失败语义不发拒单事件)在生产链路上**永不可达**。撤单路径旧写法是 ``or 0``
    (0 能透传)恰证明两处口径本应一致。
    """
    raw = getattr(rsp, "ErrorID", None)
    return -1 if raw is None else int(raw)


# ★ Swig 字段跨线程 use-after-free 防线(草案 §4;真机 TTS 实测必需):
# 连接期查询/登录回调经 dispatch_to_loop 投递到 loop 线程时,**绝不能**把原始 Swig
# pField/pRspInfo 指针带过去 —— C++ 回调返回后该对象即被释放/复用,loop 线程再读会读到
# 零值/垃圾(真机实测:OnRspQryInvestorPosition 异步派发下持仓字段间歇读成 0 → 账本与
# 柜台脱钩 → 开平推导出错)。故在 C++ 回调线程内**立即**用 _snap(=spi_bridge.snapshot_field,
# Md SPI 共用的唯一权威源)把字段拷成普通 SimpleNamespace(同名属性,connection hook 的
# getattr 不用改)再派发。OnRtnOrder/OnRtnTrade 早已这样做。下面是各回调实际读取的字段名。
_RSP_FIELDS = ("ErrorID", "ErrorMsg")
_LOGIN_FIELDS = ("FrontID", "SessionID", "TradingDay", "MaxOrderRef")
_ACCT_FIELDS = (
    "Available",
    "Balance",
    "CurrMargin",
    "FrozenMargin",
    "Commission",
    "CloseProfit",
    "PositionProfit",
)
_POS_FIELDS = (
    "InstrumentID",
    "ExchangeID",
    "PosiDirection",
    "PositionDate",
    "Position",
    "TodayPosition",
    "YdPosition",
    "UseMargin",
    "PositionCost",
)
_INST_FIELDS = (
    "InstrumentID",
    "ExchangeID",
    "ProductClass",
    "VolumeMultiple",
    "PriceTick",
    "ExpireDate",
)
_MARGIN_RATE_FIELDS = (
    "InstrumentID",
    "LongMarginRatioByMoney",
    "LongMarginRatioByVolume",
    "ShortMarginRatioByMoney",
    "ShortMarginRatioByVolume",
    "IsRelative",
)


# 后端经 _api 选择(openctp-ctp 真实柜台 / openctp-tts 仿真);两者皆无→基类回退 object
from my_trader_pkg.adapters.ctp._api import HAS_API as HAS_OPENCTP
from my_trader_pkg.adapters.ctp._api import tapi as _tapi

_TRADER_SPI_BASE: Any = _tapi.CThostFtdcTraderSpi if _tapi is not None else object


class CtpTraderSpi(_TRADER_SPI_BASE):
    """CTP 交易 SPI;把柜台回报桥接到 ``CtpExecutionClient``(在 loop 线程执行)。"""

    def __init__(self, client: Any) -> None:
        super().__init__()
        self._client = client

    def _loop(self) -> Any:
        return getattr(self._client, "_loop", None)

    # ── 数据回调(真实桥接) ──────────────────────────────────────
    # CID 反查(resolve_client_order_id_*)在 SPI 的 C++ 回调线程内执行,其 fallback
    # 会迭代 exec_state 的共享映射 dict,与 loop/主线程的 register_order_ref 写入并发。
    # M1 已给 exec_state 映射表加 RLock(锁内迭代快照),杜绝
    # "dictionary changed size during iteration"。更彻底的做法(回调只拷字段、把 CID
    # 反查移到 loop 线程,草案 §4)留 M1b 引擎装配阶段。
    def OnRtnOrder(self, pOrder: Any) -> None:
        """报单状态回报:拷字段 → 还原 CID → 派发到 loop。"""
        resolver = getattr(self._client, "resolve_client_order_id_by_order", None)
        report = ctp_order_field_to_report(pOrder, client_order_id_resolver=resolver)
        dispatch_to_loop(self._loop(), self._client.handle_order_report, report)

    def OnRtnTrade(self, pTrade: Any) -> None:
        """成交回报:拷字段 → 以 OrderSysID 还原 CID → 派发到 loop。"""
        resolver = getattr(self._client, "resolve_client_order_id_by_trade", None)
        report = ctp_trade_field_to_report(pTrade, client_order_id_resolver=resolver)
        dispatch_to_loop(self._loop(), self._client.handle_trade_report, report)

    def OnErrRtnOrderInsert(self, pInputOrder: Any, pRspInfo: Any) -> None:
        """报单录入错误回报 → 派发到 loop(交给 client 生成 OrderRejected)。"""
        handler = getattr(self._client, "handle_order_insert_error", None)
        if handler is None:
            logger.warning("CtpTraderSpi.OnErrRtnOrderInsert 无 client.handle_order_insert_error")
            return
        order_ref = str(getattr(pInputOrder, "OrderRef", "") or "")
        err_id = _rsp_error_id(pRspInfo)
        err_msg = str(getattr(pRspInfo, "ErrorMsg", "") or "")
        dispatch_to_loop(
            self._loop(), handler, order_ref, err_id, err_msg, CTP_INSERT_ERR_SRC_ERR_RTN
        )

    # ── 连接/认证/登录/结算 回调(M0 骨架:委托 client hook) ──────
    def OnFrontConnected(self) -> None:
        self._delegate("on_front_connected")

    def OnFrontDisconnected(self, nReason: int) -> None:
        self._delegate("on_front_disconnected", int(nReason))

    # ★ 以下连接期回调:在 C++ 线程内 _snap 拷字段再派发(防 Swig 跨线程 UAF,见模块顶注释)。
    def OnRspAuthenticate(self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool) -> None:
        self._delegate("on_rsp_authenticate", _snap(pRspInfo, _RSP_FIELDS))

    def OnRspUserLogin(self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool) -> None:
        self._delegate(
            "on_rsp_user_login", _snap(pField, _LOGIN_FIELDS), _snap(pRspInfo, _RSP_FIELDS)
        )

    def OnRspSettlementInfoConfirm(
        self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        self._delegate("on_rsp_settlement_confirm", _snap(pField, ()), _snap(pRspInfo, _RSP_FIELDS))

    # ── 查询回报(M1:委托 client hook,带 bIsLast 聚合标志) ──────
    def OnRspQryTradingAccount(
        self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        self._delegate(
            "on_rsp_qry_trading_account",
            _snap(pField, _ACCT_FIELDS),
            _snap(pRspInfo, _RSP_FIELDS),
            bool(bIsLast),
        )

    def OnRspQryInvestorPosition(
        self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        self._delegate(
            "on_rsp_qry_position",
            _snap(pField, _POS_FIELDS),
            _snap(pRspInfo, _RSP_FIELDS),
            bool(bIsLast),
        )

    def OnRspQryInstrument(self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool) -> None:
        self._delegate(
            "on_rsp_qry_instrument",
            _snap(pField, _INST_FIELDS),
            _snap(pRspInfo, _RSP_FIELDS),
            bool(bIsLast),
        )

    def OnRspQryInstrumentMarginRate(
        self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        """逐合约保证金率查询回报(§11 #4)→ 拷字段后委托 client 落 cache。"""
        self._delegate(
            "on_rsp_qry_instrument_margin_rate",
            _snap(pField, _MARGIN_RATE_FIELDS),
            _snap(pRspInfo, _RSP_FIELDS),
            bool(bIsLast),
        )

    def OnRspOrderInsert(self, pInputOrder: Any, pRspInfo: Any, nReqID: int, bIsLast: bool) -> None:
        """报单录入请求级错误回报(参数校验失败等,与 OnErrRtnOrderInsert 互补)。"""
        handler = getattr(self._client, "handle_order_insert_error", None)
        if handler is None:
            return
        # M-05:pInputOrder 在某些 CTP 错误场景下为 None —— getattr 带默认值对 None 安全,
        # 以空 order_ref 继续走 handler,保住 ErrorID/ErrorMsg 进日志/insert_errors/observer
        # 的可观测性(早退会把错误详情整个丢掉)。
        if pInputOrder is None:
            logger.warning(
                "CtpTraderSpi.OnRspOrderInsert: pInputOrder is None (ErrorID=%s ErrorMsg=%s)",
                getattr(pRspInfo, "ErrorID", "?"),
                getattr(pRspInfo, "ErrorMsg", "?"),
            )
        order_ref = str(getattr(pInputOrder, "OrderRef", "") or "")
        err_id = _rsp_error_id(pRspInfo)
        err_msg = str(getattr(pRspInfo, "ErrorMsg", "") or "")
        dispatch_to_loop(self._loop(), handler, order_ref, err_id, err_msg, CTP_INSERT_ERR_SRC_RSP)

    def OnRspOrderAction(
        self, pInputOrderAction: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        """撤单请求级错误回报(参数/状态校验失败)→ 拷字段后派发。"""
        self._dispatch_order_action_error(pInputOrderAction, pRspInfo)

    def OnErrRtnOrderAction(self, pOrderAction: Any, pRspInfo: Any) -> None:
        """撤单交易所级错误回报(已报到交易所后被拒)→ 同 handler。"""
        self._dispatch_order_action_error(pOrderAction, pRspInfo)

    def _dispatch_order_action_error(self, action: Any, rsp: Any) -> None:
        """拷 Swig 字段为基本类型(绝不持 Swig 指针跨线程,草案 §4)后派发到 loop。"""
        handler = getattr(self._client, "handle_order_action_error", None)
        if handler is None:
            return
        order_sys_id = str(getattr(action, "OrderSysID", "") or "")
        front_id = int(getattr(action, "FrontID", 0) or 0)
        session_id = int(getattr(action, "SessionID", 0) or 0)
        order_ref = str(getattr(action, "OrderRef", "") or "")
        err_id = int(getattr(rsp, "ErrorID", 0) or 0)
        err_msg = str(getattr(rsp, "ErrorMsg", "") or "")
        dispatch_to_loop(
            self._loop(), handler, order_sys_id, front_id, session_id, order_ref, err_id, err_msg
        )

    # ── 通用错误回报 ────────────────────────────────────────────
    # H-04 修复:CTP OnRspError 回调,报告非特定请求的通用错误(流控/内部错误等)
    def OnRspError(self, pRspInfo: Any, nRequestID: int, bIsLast: bool) -> None:
        err_id = int(getattr(pRspInfo, "ErrorID", -1) or -1)
        err_msg = str(getattr(pRspInfo, "ErrorMsg", "") or "")
        logger.error(
            "CtpTraderSpi.OnRspError: nRequestID=%d bIsLast=%s ErrorID=%d ErrorMsg=%s",
            int(nRequestID),
            bool(bIsLast),
            err_id,
            err_msg,
        )

    def _delegate(self, hook_name: str, *args: Any) -> None:
        """把启动期回调委托到 client 的同名 hook(M0 骨架,缺失则记日志)。"""
        hook = getattr(self._client, hook_name, None)
        if hook is None:
            logger.debug("CtpTraderSpi.%s 无对应 client hook(M0 骨架)", hook_name)
            return
        dispatch_to_loop(self._loop(), hook, *args)


__all__ = ["HAS_OPENCTP", "CtpTraderSpi"]
