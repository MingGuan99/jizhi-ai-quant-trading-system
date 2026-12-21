"""CtpMdSpi — CTP 行情 SPI 回调(M0,import-guarded).

继承 ``openctp_ctp.thostmduserapi.CThostFtdcMdSpi``,在 C++ 回调线程内把
``CThostFtdcDepthMarketDataField`` 拷成 :class:`CtpQuoteTick`(哨兵归一),经
:func:`spi_bridge.dispatch_to_loop` 投递到 loop 线程交给行情客户端
``_on_ctp_tick`` 处理(草案 §4 / §8)。

import-guard 同 ``trader_spi``:最小环境基类回退 ``object``,仍可实例化测试。
"""

from __future__ import annotations

import logging
import time
from typing import Any

from my_trader_pkg.adapters.ctp.quote_tick import CtpQuoteTick
from my_trader_pkg.adapters.ctp.spi_bridge import dispatch_to_loop, snapshot_field

logger = logging.getLogger(__name__)

# ★ Swig 字段跨线程 use-after-free 防线(与 trader_spi 同构,真机 TTS 实测必需):
# md SPI 的连接期回调经 dispatch_to_loop **异步**投递到 loop 线程(live_data_client 把
# conn._loop 设为运行中的 NT 事件 loop)。C++ 回调返回后原始 Swig pField/pRspInfo 即被
# 释放/复用,loop 线程再读会读到零值/垃圾 —— 登录回报 ErrorID 间歇读成非零垃圾 → _fatal
# 误置 → connect() 误判失败(行情间歇性连不上);订阅回报读错 → 日志失真。故在 C++ 线程内
# 立即用 spi_bridge.snapshot_field 拷成普通 SimpleNamespace 再派发(OnRtnDepthMarketData
# 早已用 CtpQuoteTick.from_ctp_field 这样做)。下面是 connection.on_md_* hook 实际读取的字段。
_RSP_FIELDS = ("ErrorID", "ErrorMsg")  # connection._is_error 读取
_SUB_FIELDS = ("InstrumentID",)  # on_md_rsp_sub 读取

# 后端经 _api 选择(openctp-ctp 真实柜台 / openctp-tts 仿真);两者皆无→基类回退 object
from my_trader_pkg.adapters.ctp._api import HAS_API as HAS_OPENCTP
from my_trader_pkg.adapters.ctp._api import mapi as _mapi

_MD_SPI_BASE: Any = _mapi.CThostFtdcMdSpi if _mapi is not None else object


class CtpMdSpi(_MD_SPI_BASE):
    """CTP 行情 SPI;把 depth tick 桥接到行情客户端(loop 线程执行)。"""

    def __init__(self, client: Any) -> None:
        super().__init__()
        self._client = client

    def _loop(self) -> Any:
        return getattr(self._client, "_loop", None)

    def OnRtnDepthMarketData(self, pDepthMarketData: Any) -> None:
        """行情推送:C++ 线程内拷成 CtpQuoteTick(哨兵归一)+ 打接收时刻 → 派发到 loop。"""
        # §11 审计 P2-10/11:C++ 回调线程内即打接收时刻(ns)作 ts_event —— 富行情新鲜度可测
        # (get_quote_timestamp 不再恒 0),且 NT QuoteTick ts 不受 loop 背压排队偏移。真实
        # 交易所事件时间(UpdateTime+TradingDay+CN_TZ)留 M2 解析。
        # 审计 INT-13(时钟源前瞻):此处 ts_event 用 time.time_ns()(系统**墙钟**接收时刻),而
        # 喂 NT 的 to_nautilus_quote_tick 的 ts_init 用 LiveClock.timestamp_ns()。两者均 UNIX
        # 墙钟纳秒、当前 get_quote_timestamp **无生产消费者**;**将来**若给下单路径加「富行情
        # 新鲜度校验」消费者,务必用**同一**时钟源(_clock.timestamp_ns())既作 ts_event 又作
        # 比对基准,避免极端时钟回拨/不同步下产生伪新鲜度差。
        recv_ns = time.time_ns()
        tick = CtpQuoteTick.from_ctp_field(pDepthMarketData, ts_event=recv_ns)
        dispatch_to_loop(self._loop(), self._client._on_ctp_tick, tick)

    def OnFrontConnected(self) -> None:
        self._delegate("on_md_front_connected")

    def OnFrontDisconnected(self, nReason: int) -> None:
        self._delegate("on_md_front_disconnected", int(nReason))

    # ★ 以下连接期回调:在 C++ 线程内 snapshot_field 拷字段再派发(防 Swig 跨线程 UAF,见模块顶注释)。
    def OnRspUserLogin(self, pField: Any, pRspInfo: Any, nReqID: int, bIsLast: bool) -> None:
        # connection.on_md_rsp_user_login 只读 pRspInfo(经 _is_error);pField 不读但仍拷空,
        # 杜绝把原始 Swig 指针带过线程。
        self._delegate(
            "on_md_rsp_user_login",
            snapshot_field(pField, ()),
            snapshot_field(pRspInfo, _RSP_FIELDS),
        )

    def OnRspSubMarketData(
        self, pSpecificInstrument: Any, pRspInfo: Any, nReqID: int, bIsLast: bool
    ) -> None:
        self._delegate(
            "on_md_rsp_sub",
            snapshot_field(pSpecificInstrument, _SUB_FIELDS),
            snapshot_field(pRspInfo, _RSP_FIELDS),
        )

    def _delegate(self, hook_name: str, *args: Any) -> None:
        hook = getattr(self._client, hook_name, None)
        if hook is None:
            logger.debug("CtpMdSpi.%s 无对应 client hook(M0 骨架)", hook_name)
            return
        dispatch_to_loop(self._loop(), hook, *args)

    # ── 通用错误回报 ────────────────────────────────────────────
    # H-04 修复:CTP OnRspError 回调,报告非特定请求的通用错误(流控/内部错误等)
    def OnRspError(self, pRspInfo: Any, nRequestID: int, bIsLast: bool) -> None:
        err_id = int(getattr(pRspInfo, "ErrorID", -1) or -1)
        err_msg = str(getattr(pRspInfo, "ErrorMsg", "") or "")
        logger.error(
            "CtpMdSpi.OnRspError: nRequestID=%d bIsLast=%s ErrorID=%d ErrorMsg=%s",
            int(nRequestID),
            bool(bIsLast),
            err_id,
            err_msg,
        )


__all__ = ["HAS_OPENCTP", "CtpMdSpi"]
