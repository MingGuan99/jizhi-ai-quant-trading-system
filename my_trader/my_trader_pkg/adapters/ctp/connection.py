"""CTP 真连驱动(M1)— 交易/行情前置连接、登录、结算确认、查询、订阅、下单。

把 M0 留的 ``NotImplementedError`` 连接逻辑落成真代码,直接驱动 ``openctp_ctp``
的 ``CThostFtdcTraderApi`` / ``CThostFtdcMdApi`` + M0 的 SPI 类(``CtpTraderSpi`` /
``CtpMdSpi``)+ 纯函数层(exec_state / position_ledger / quote_tick / order_mapping)。

**标准库 + openctp_ctp,不依赖 nautilus_trader** —— 可在最小环境直连 openctp TTS
仿真跑通,验证设计 §5 时序 / §6.5 回报 / §14 待核项。引擎装配(NT LiveExecutionClient
里跑)是后续子步。

回调编排:连接对象 ``_loop=None`` → SPI 经 ``dispatch_to_loop`` **同步**在 C++ 回调
线程调用本对象 hook;hook 内发下一个 Req 并 set ``threading.Event``,主线程 wait。
"""

from __future__ import annotations

import contextlib
import logging
import os
import tempfile
import threading
import time
from collections import OrderedDict, deque
from pathlib import Path
from typing import Any

from my_trader_pkg.adapters.ctp import constants as c
from my_trader_pkg.adapters.ctp._api import mapi, tapi
from my_trader_pkg.adapters.ctp.cancel_phases import cancel_pre_checks
from my_trader_pkg.adapters.ctp.connection_health import ConnectionHealthMonitor
from my_trader_pkg.adapters.ctp.exec_state import CtpExecState
from my_trader_pkg.adapters.ctp.live_trading_guard import is_live_trading_allowed
from my_trader_pkg.adapters.ctp.md_spi import CtpMdSpi
from my_trader_pkg.adapters.ctp.order_throttle import OrderRateThrottle
from my_trader_pkg.adapters.ctp.quote_tick import CtpQuoteTick
from my_trader_pkg.adapters.ctp.trader_spi import CtpTraderSpi
from my_trader_pkg.adapters.ctp.types import (
    CtpOrderReport,
    CtpOrderRequest,
    CtpPosition,
    CtpTradeReport,
)

logger = logging.getLogger(__name__)


def _is_error(rsp: Any) -> tuple[bool, int, str]:
    """CTP RspInfo 判错:None 或 ErrorID==0 视为成功。"""
    if rsp is None:
        return False, 0, ""
    err_id = int(getattr(rsp, "ErrorID", 0) or 0)
    err_msg = str(getattr(rsp, "ErrorMsg", "") or "")
    return err_id != 0, err_id, err_msg


def _flow_dir(prefix: str, base: str | None = None) -> str:
    # 审计 INT-6:base(用户 CTP_FLOW_PATH)作**基目录**,内部仍按 td_/md_ + user_id 子目录
    # 隔离 → exec(td)与 md 流的 .con 文件不冲突;base 空 → 系统临时目录(默认行为不变)。
    root = Path(base) if base else Path(tempfile.gettempdir())
    d = root / f"ctp_flow_{prefix}"
    d.mkdir(parents=True, exist_ok=True)
    # CTP 要求路径以分隔符结尾,且为本地编码;返回带尾分隔符的字符串
    # C-01 修复(与复核 NEW-8 同款,master 并行先行):硬编码 "\\" 在 Linux 上导致 flow
    # 路径非法,改用 os.sep 跨平台
    return str(d) + os.sep


class CtpTraderConnection(CtpExecState):
    """真连 CTP 交易前置的连接驱动(M1)。"""

    def __init__(
        self,
        *,
        broker_id: str,
        user_id: str,
        password: str,
        trader_front: str,
        app_id: str = "",
        auth_code: str = "",
        flow_path: str | None = None,
        subscribe_resume_mode: int = c.CTP_TERT_RESUME,
        order_throttle_per_sec: float = 0.0,
        order_throttle_burst: int = 0,
        degraded_after_sec: float = 0.0,
    ) -> None:
        super().__init__()
        self._loop: Any = None  # SPI 同步派发到本对象 hook
        # 回报观察者(M1b):CtpExecutionClient 注册自己,把柜台回报转成 NT 事件。
        # 连接本身的账本/反查 bookkeeping 永远先做,再通知 observer(失败隔离)。
        self._report_observer: Any = None
        self._broker_id = broker_id
        self._user_id = user_id
        self._password = password
        self._trader_front = trader_front
        self._app_id = app_id
        self._auth_code = auth_code
        # 审计 INT-6:flow_path(用户 CTP_FLOW_PATH)作基目录,内部用 td_<user_id> 子目录(与 md
        # 流隔离不冲突);空 → 系统临时目录。原"flow_path 直接作目录"语义因该字段从未被透传
        # (孤儿配置)无现存依赖,改基目录语义无破坏。
        self._flow_path = _flow_dir(f"td_{user_id}", base=flow_path)
        # 补-1:私有/公有流订阅续传模式。私有流(订单/成交回报)必须 RESUME(=1)续传 ——
        # 否则 CTP SDK 内部自动重连后只补登录后的回报(QUICK),**断线期**柜台产生的报单/
        # 成交回报永久丢失 → NT 订单状态与柜台脱钩(资金安全洞)。默认 CTP_TERT_RESUME,
        # 经 CtpExecClientConfig.subscribe_resume_mode(env CTP_SUBSCRIBE_RESUME_MODE)透传,
        # 去掉 connect() 里硬编码的 CTP_TERT_QUICK(原属调试/仿真取向)。重传回报由
        # handle_order_report / handle_trade_report 的 register_order_sys_id 幂等 +
        # CtpExecutionClient._ctp_seen_trades 去重消化(设计 §6.5)。
        self._subscribe_resume_mode = int(subscribe_resume_mode)

        self._api: Any = None
        self._spi: Any = None
        self._req_id = 0
        # _next_id 计数器锁:cancel_all_pending(紧急停机)经 run_in_executor 多线程并发扇出
        # 调 cancel_order → _next_id,裸 ``+=`` 跨线程非原子会产生重复 nRequestID;加锁消除
        # 该竞态(顺带覆盖 insert_order 共享路径)。锁极轻、不在行情热路径。
        self._req_id_lock = threading.Lock()

        # 会话标识(登录成功后由柜台返回)
        self.front_id: int = 0
        self.session_id: int = 0
        self.trading_day: str = ""

        # 编排事件
        self._ready = threading.Event()  # 登录+结算确认完成
        self._fatal: str | None = None  # 登录/认证致命错误
        # 默认 True=每日结算确认(生产路径);仅 §14 探针经 connect(confirm_settlement=False) 置 False
        self._confirm_settlement: bool = True
        # P1-1:区分首连 / 重连。首次结算确认由 connect()→CtpExecutionClient._connect 全量
        # 初始化驱动(查持仓/资金/合约 + 各 _wire_*);CTP SDK 内部自动重连只触发
        # OnFrontConnected→重登录→重确认结算,**不**重查持仓/资金/合约、也不通知 client →
        # 状态停留在断线前快照(跨交易日尤其致命:持仓今昨翻转、资金变化、合约新增/退市)。
        # 故在**非首次**结算确认成功时经 observer 通知 client 跑一次轻量重同步。本标志只在
        # on_rsp_settlement_confirm(loop 线程或 smoke C++ 线程,串行)读写,无需加锁。
        self._first_settlement_confirmed = False

        # 查询结果 + 事件
        self._acct_event = threading.Event()
        self.trading_account: dict[str, Any] | None = None
        self._pos_event = threading.Event()
        self._pos_rows: list[CtpPosition] = []
        self._inst_event = threading.Event()
        self.instruments: list[dict[str, Any]] = []

        # 回报观察(供 smoke/校准 FSM)。有界 deque(M-12 同款, maxlen=1000)替无界
        # list: 本对象随引擎长跑, SPI 每条 OnRtnOrder/OnRtnTrade 只写不读, 无界
        # list 跨日续跑线性吃内存 (2026-08-28 审计: MD 侧 M-12 已修, 交易侧漏修)
        self.order_reports: deque[CtpOrderReport] = deque(maxlen=1000)
        self.trade_reports: deque[CtpTradeReport] = deque(maxlen=1000)
        # (order_ref, err_id, err_msg, source);source ∈ CTP_INSERT_ERR_SRC_*(§14 #6)
        self.insert_errors: deque[tuple[str, int, str, str]] = deque(maxlen=1000)
        # 撤单错误观察:(order_sys_id, order_ref, err_id, err_msg)
        self.action_errors: deque[tuple[str, str, int, str]] = deque(maxlen=1000)

        # §11 #4:逐合约保证金率缓存(M1 实测 openctp TTS 暴露 ReqQryInstrumentMarginRate)。
        # key=裸合约码(rb2510,与下单 instrument_id.symbol.value / OnRsp 的 InstrumentID 一致);
        # value={"long_by_money","short_by_money","long_by_volume","short_by_volume","is_relative"}。
        # 由 on_rsp_qry_instrument_margin_rate 填充;_submit_order 经 get_cached_margin_rate 非阻塞读、
        # 缺失退静态 ctp.margin_rate_default。多线程访问(查询/回报/读在 loop/executor/C++ 线程)
        # 经 _margin_rate_lock 守护(check-then-fire 去重 + 写 + 读原子)。
        self._margin_rate_cache: dict[str, dict[str, Any]] = {}
        self._margin_rate_requested: set[str] = (
            set()
        )  # 已 fire 过查询的合约(每会话一次,避 CTP 查询限频)
        self._margin_rate_event = threading.Event()  # 阻塞版 query_instrument_margin_rate 用
        self._margin_rate_lock = threading.Lock()

        # 审计 G1:下单频率限流(令牌桶,默认关闭=零行为变更)。在 insert_order(ReqOrderInsert
        # 唯一咽喉)配速,防高频/并发连发触发经纪商流控被拒/断线。经 CtpExecClientConfig
        # (env CTP_ORDER_THROTTLE_PER_SEC / CTP_ORDER_THROTTLE_BURST)透传。
        self._order_throttle = OrderRateThrottle(order_throttle_per_sec, order_throttle_burst)

        # 审计 G2:连接健康监视(断开/恢复跟踪 + 降级拒新单,默认关闭=零行为变更)。SDK 持续
        # 重连失败时,结算闸门按 trading_day 判、断线期仍放行 → 据此降级拒新单兜底。只观测不
        # 重连(不与 #489 重连链竞态)。经 CtpExecClientConfig(env CTP_RECONNECT_DEGRADED_AFTER_SEC)
        # 透传;断开计数/快照始终跟踪供 Web 可观测。
        self._health = ConnectionHealthMonitor(degraded_after_sec)

        # 复核 NEW-2(成交去重上提):nt_events._ctp_seen_trades 只护 NT fill 事件,不护本层
        # 的 ledger.apply_trade 与下游 DailyLoss realized/commission 喂入 —— RESUME 私有流重传
        # 已收过的成交回报会**双改账本手数/成本 + 双喂日亏**(若重复的是盈利平仓,双计盈利会
        # 稀释日亏净额 = fail-open 方向)。在 handle_trade_report 触账本**之前**按
        # (trade_date, exchange_id, instrument_id, trade_id, direction) 去重(CTP TradeID
        # **仅当日**同交易所唯一,**跨日会重用** —— SDK 长连跨日续跑时键若不含日期,次日同
        # TradeID 的真成交会被误杀=账本漏记=敞口低估 fail-open,故键首元取
        # ``report.trade_date``(柜台 TradeDate,order_mapping 已拷)、空则退登录时柜台给的
        # ``self.trading_day`` 兜底;自成交双边同 TradeID 方向相反,键含 direction 不误杀;
        # 分笔成交 TradeID 互异)。OrderedDict LRU 有界(上限对齐 nt_events._CTP_SEEN_TRADES_MAX
        # 量级,防长跑无界)。空 TradeID(柜台必填,真空=数据异常)不参与去重直接放行(保留
        # 既有行为,宁可重复观察告警也不丢真成交)。锁:loop 线程串行为主,smoke/C++ 直调
        # 路径兜底加锁。
        self._seen_trade_keys: OrderedDict[tuple[str, str, str, str, str], None] = OrderedDict()
        self._seen_trade_keys_max = 20000
        self._seen_trade_lock = threading.Lock()

    def _next_id(self) -> int:
        # 加锁:紧急停机 cancel_all_pending 多线程并发调本计数器(见 __init__ 注释)。
        with self._req_id_lock:
            self._req_id += 1
            return self._req_id

    def set_report_observer(self, observer: Any) -> None:
        """注册回报观察者(``CtpExecutionClient``);回报落账本/反查后再通知它发 NT 事件。"""
        self._report_observer = observer

    def connection_health(self) -> dict[str, Any]:
        """连接健康快照(审计 G2):connected/degraded/disconnect_count/断开时长。供 Web 监控上报。"""
        return self._health.snapshot()

    def _notify_observer(self, method: str, *args: Any) -> None:
        """通知 observer 的同名 hook;**异常隔离** —— observer 报错绝不破坏连接侧 bookkeeping。"""
        obs = self._report_observer
        if obs is None:
            return
        hook = getattr(obs, method, None)
        if hook is None:
            return
        try:
            hook(*args)
        except Exception:
            logger.exception("CTP 回报 observer.%s 异常(non-fatal)", method)

    # ── 连接 ────────────────────────────────────────────────────
    def connect(self, timeout: float = 20.0, *, confirm_settlement: bool = True) -> bool:
        """建连并完成 登录→结算确认;成功返回 True(self._ready 置位)。

        ``confirm_settlement`` **keyword-only**,默认 True(每日必做结算单确认,生产/装配/
        smoke 一律走此路径)。**仅 §14 未结算错误码探针**(scripts/ctp_unsettled_error_probe.py)
        传 False:跳过 ``ReqSettlementInfoConfirm``、登录即 ready,以便在**未结算态**观察柜台
        对报单返回的真实错误码。keyword-only 是安全闸:防 ``connect(25.0, False)`` 把位置实参
        误落到 timeout 而静默关掉结算确认(此时会 TypeError 而非静默降级)。
        """
        self._confirm_settlement = confirm_settlement
        self._api = tapi.CThostFtdcTraderApi.CreateFtdcTraderApi(self._flow_path)
        self._spi = CtpTraderSpi(self)
        self._api.RegisterSpi(self._spi)
        # 补-1:私有流(订单/成交回报)+ 公有流用 RESUME 续传(默认),断线重连补回断线期回报;
        # 不再硬编码 QUICK(只补登录后→断线期回报丢失)。模式由 config 透传(见 __init__ 注释)。
        self._api.SubscribePrivateTopic(self._subscribe_resume_mode)
        self._api.SubscribePublicTopic(self._subscribe_resume_mode)
        self._api.RegisterFront(self._trader_front)
        self._api.Init()
        ok = self._ready.wait(timeout)
        if self._fatal:
            logger.error("CTP 交易连接失败: %s", self._fatal)
            return False
        if not ok:
            logger.error("CTP 交易连接超时(%.1fs):未到 ready", timeout)
        return ok and self._fatal is None

    def release(self) -> None:
        if self._api is not None:
            with contextlib.suppress(Exception):
                self._api.RegisterSpi(None)  # 防回调悬挂
            with contextlib.suppress(Exception):
                self._api.Release()
            self._api = None
        # DeepSeek-v2 审计 P2-A 修复: 对齐 MD 侧 HI-06,release() 清空
        # _report_observer,防止 SDK 残留回调通过 _notify_observer 访问已失效 observer.
        self._report_observer = None

    def on_front_connected(self) -> None:
        logger.info("CTP 交易前置已连接,开始认证/登录")
        if self._app_id:
            req = tapi.CThostFtdcReqAuthenticateField()
            req.BrokerID = self._broker_id
            req.UserID = self._user_id
            req.AppID = self._app_id
            req.AuthCode = self._auth_code
            self._api.ReqAuthenticate(req, self._next_id())
        else:
            self._do_login()

    def on_front_disconnected(self, reason: int) -> None:
        logger.warning("CTP 交易前置断开 reason=%d", reason)
        # 审计 G2:记断开(SDK 将自动重连;持续失败则 is_degraded 据时长判定拒新单)。
        self._health.mark_disconnected()
        # 自愈舰队 CTP 审计 P2-1:断线即作废上一会话的结算确认(fail-closed)。
        # CTP 结算确认是 per-session 的 —— 前置断开意味着会话已死,上一会话的
        # ``OnRspSettlementInfoConfirm`` 不应再被信任。若不 reset,断线→重连期间
        # ``require_confirmed(trading_day)`` 仍按旧确认态放行,存在"连接已断但结算闸门
        # 仍开"的窗口。重连后 ``on_rsp_settlement_confirm`` 会重新 ``mark_confirmed``,
        # 合法路径不受影响。与 ``_health.mark_disconnected`` 互补:health 据时长降级拒新单,
        # settlement.reset 立即把结算闸门也关上(双保险,fail-closed)。
        self.settlement.reset()

    def on_rsp_authenticate(self, rsp: Any) -> None:
        err, eid, emsg = _is_error(rsp)
        if err:
            self._fatal = f"认证失败 [{eid}] {emsg}"
            self._ready.set()
            return
        self._do_login()

    def _do_login(self) -> None:
        req = tapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.Password = self._password
        self._api.ReqUserLogin(req, self._next_id())

    def on_rsp_user_login(self, field: Any, rsp: Any) -> None:
        err, eid, emsg = _is_error(rsp)
        if err:
            self._fatal = f"登录失败 [{eid}] {emsg}"
            self._ready.set()
            return
        self.front_id = int(getattr(field, "FrontID", 0) or 0)
        self.session_id = int(getattr(field, "SessionID", 0) or 0)
        self.trading_day = str(getattr(field, "TradingDay", "") or "")
        self.seed_order_ref(getattr(field, "MaxOrderRef", 1))
        logger.info(
            "CTP 登录成功 front_id=%d session_id=%d trading_day=%s max_order_ref=%s",
            self.front_id,
            self.session_id,
            self.trading_day,
            getattr(field, "MaxOrderRef", ""),
        )
        # §14 探针模式:跳过结算确认,登录即 ready(让探针在未结算态观察柜台错误码)。
        # **绝不应出现在生产**——只有 connect(confirm_settlement=False) 才进此分支。
        # 注意:on_rsp_user_login 自身不 set _ready(正常由 on_rsp_settlement_confirm set),
        # 故探针分支必须显式 set,否则 connect 超时返 False。
        if not getattr(self, "_confirm_settlement", True):
            logger.warning(
                "CTP §14 探针模式:跳过 ReqSettlementInfoConfirm,登录即 ready(未结算态,绝不应出现在生产)"
            )
            self._ready.set()
            return
        # 每日必做:结算单确认
        req = tapi.CThostFtdcSettlementInfoConfirmField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        self._api.ReqSettlementInfoConfirm(req, self._next_id())

    def on_rsp_settlement_confirm(self, field: Any, rsp: Any) -> None:
        err, eid, emsg = _is_error(rsp)
        if err:
            self._fatal = f"结算单确认失败 [{eid}] {emsg}"
            self._ready.set()
            return
        # 每次(首连 + 重连)都重确认结算闸门:跨交易日重连时 trading_day 已由重登录刷新,
        # 必须按**新交易日**重新 mark,否则 _submit_order 的 require_confirmed(trading_day)
        # 会按旧日哈希 fail-closed 拦下全部下单。
        self.settlement.mark_confirmed(self.trading_day or "CONFIRMED")
        # 审计 G2:结算确认成功 = 登录+结算就绪 = 连接真恢复(首连/重连都到此),清降级。
        self._health.mark_connected()
        logger.info("CTP 结算单已确认,交易就绪")
        if not self._first_settlement_confirmed:
            # 首连:放行 connect() 阻塞等待,全量初始化由 CtpExecutionClient._connect 接力。
            self._first_settlement_confirmed = True
            self._ready.set()
            return
        # 重连(SDK 自动重连→重登录→重确认结算):connect() 早已返回、_connect 不再跑,
        # 柜台不会主动重推持仓/资金/合约 → 经 observer 通知 client 跑一次轻量重同步
        # (在 loop 线程内调度,阻塞查询走 run_in_executor)。_ready 早已置位,无需再 set。
        logger.warning(
            "CTP 交易重连后结算已重确认(front_id=%d session_id=%d trading_day=%s),"
            "触发轻量重同步(持仓/资金/合约/回撤基准)",
            self.front_id,
            self.session_id,
            self.trading_day,
        )
        self._notify_observer("on_ctp_trader_reconnected")

    # ── 查询 ────────────────────────────────────────────────────
    def query_trading_account(self, timeout: float = 5.0) -> dict[str, Any] | None:
        """查询柜台资金;rc≠0/超时 raise(对齐 query_positions R8 C2,审计 20260915 P1)。

        旧实现静默返 stale 值且 RetryPolicy 对它失效,stale Available 直达保证金校验。
        """
        self._acct_event.clear()
        req = tapi.CThostFtdcQryTradingAccountField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        rc = self._api.ReqQryTradingAccount(req, self._next_id())
        if rc != 0:
            logger.error("ReqQryTradingAccount 返回 rc=%d(请求未发出),资金快照保持原状", rc)
            raise ConnectionError(f"ReqQryTradingAccount rc={rc}(请求未发出)")
        if not self._acct_event.wait(timeout):
            logger.error("查资金超时(%.1fs):资金快照保持原状(raise 由调用方处置)", timeout)
            raise ConnectionError(f"query_trading_account 超时({timeout:.1f}s)")
        return self.trading_account

    def on_rsp_qry_trading_account(self, field: Any, rsp: Any, is_last: bool) -> None:
        if field is not None:
            self.trading_account = {
                "Available": float(getattr(field, "Available", 0.0) or 0.0),
                "Balance": float(getattr(field, "Balance", 0.0) or 0.0),
                "CurrMargin": float(getattr(field, "CurrMargin", 0.0) or 0.0),
                "FrozenMargin": float(getattr(field, "FrozenMargin", 0.0) or 0.0),
                "Commission": float(getattr(field, "Commission", 0.0) or 0.0),
                "CloseProfit": float(getattr(field, "CloseProfit", 0.0) or 0.0),
                "PositionProfit": float(getattr(field, "PositionProfit", 0.0) or 0.0),
            }
        if is_last:
            self._acct_event.set()

    def query_positions(self, timeout: float = 5.0) -> list[CtpPosition]:
        """查询并重建持仓账本;失败 raise ``ConnectionError`` (fail-visible)。

        R8 C2 (2026-09-06): 旧实现 rc 未接收 + 超时返回 ``[]`` —— rc≠0 (查询限频
        -3/网络 -1, 请求根本没发出) 或超时在**首连**路径 (账本为空) 会被静默当
        "无持仓"放行, 空账本使开平推导把任何平仓单全推成开仓 (反向双倍敞口,
        P1)。现两分支均 raise: 首连 fail-closed; 重连路径由既有 RetryPolicy
        (3 次退避) 捕获重试, 反而激活其设计。M-15 意图 (绝不用残缺数据重建账本)
        不变 —— 两个失败分支都在 ``load_snapshot`` 之前 raise, 账本保持原状。
        """
        self._pos_event.clear()
        self._pos_rows = []
        req = tapi.CThostFtdcQryInvestorPositionField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        # 审计 20260915 P2(RESUME 重放 vs 快照竞态):记录查询发出时刻 + 置「已开始」旗标,
        # 供 end_trade_buffering 判别(旗标优先,时刻仅留痕)。
        self._pos_query_sent_monotonic = time.monotonic()
        self._pos_query_started = True
        rc = self._api.ReqQryInvestorPosition(req, self._next_id())
        if rc != 0:
            # 请求未发出(限流/超量/网络) —— 回报永不来, 等待无意义; 对齐
            # insert_order / request_margin_rate 的 rc 语义处理。
            logger.error("ReqQryInvestorPosition 返回 rc=%d(请求未发出),账本保持原状", rc)
            raise ConnectionError(f"ReqQryInvestorPosition rc={rc}(请求未发出)")
        if not self._pos_event.wait(timeout):
            # 超时未收 is_last:持仓不完整,**绝不**用残缺数据重建账本(否则误导开平推导)。
            logger.error(
                "查持仓超时(%.1fs):未收 is_last,账本保持原状不重建(raise 由调用方处置)", timeout
            )
            raise ConnectionError(f"query_positions 超时({timeout:.1f}s):未收 is_last")
        self.ledger.load_snapshot(self._pos_rows)
        # 审计 20260915 P2:快照成功落地旗标 —— end_trade_buffering 据此才敢把查询前
        # 到达的回报判为"已在快照内"丢弃;查询失败/超时路径不置位 → 缓冲全补放。
        self._pos_snapshot_loaded = True
        return self._pos_rows

    def on_rsp_qry_position(self, field: Any, rsp: Any, is_last: bool) -> None:
        inst = str(getattr(field, "InstrumentID", "") or "") if field is not None else ""
        if inst:
            self._pos_rows.append(
                CtpPosition(
                    instrument_id=inst,
                    exchange_id=str(getattr(field, "ExchangeID", "") or ""),
                    posi_direction=str(getattr(field, "PosiDirection", "") or ""),
                    position_date=str(getattr(field, "PositionDate", "") or ""),
                    position=int(getattr(field, "Position", 0) or 0),
                    today_position=int(getattr(field, "TodayPosition", 0) or 0),
                    yd_position=int(getattr(field, "YdPosition", 0) or 0),
                    use_margin=float(getattr(field, "UseMargin", 0.0) or 0.0),
                    position_cost=float(getattr(field, "PositionCost", 0.0) or 0.0),
                )
            )
        if is_last:
            self._pos_event.set()

    def query_instruments(self, timeout: float = 30.0, limit: int = 0) -> list[dict[str, Any]]:
        """查询合约(空过滤=全市场;limit>0 只保留前 N 条样本,减小内存)。"""
        self._inst_event.clear()
        self.instruments = []
        self._inst_limit = limit
        req = tapi.CThostFtdcQryInstrumentField()
        self._api.ReqQryInstrument(req, self._next_id())
        if not self._inst_event.wait(timeout):
            # 超时未收 is_last:合约列表**不完整**。仍返回已收部分(调用方入 cache 后,未注册
            # 合约下单时风控 fail-closed 拒,降级安全);但记 warning 暴露不完整 —— 否则
            # "已注册 N 个合约"看似成功、掩盖了"部分活跃合约当日不可下单"这一运维异常
            # (对齐 query_positions 超时记 error 的可观测性,但此处不丢弃部分数据)。
            logger.warning(
                "查合约超时(%.1fs):未收 is_last,仅返回已收 %d 条(可能不完整,期货下单或受限)",
                timeout,
                len(self.instruments),
            )
        return self.instruments

    def on_rsp_qry_instrument(self, field: Any, rsp: Any, is_last: bool) -> None:
        limit = getattr(self, "_inst_limit", 0)
        if field is not None and (limit <= 0 or len(self.instruments) < limit):
            self.instruments.append(
                {
                    "InstrumentID": str(getattr(field, "InstrumentID", "") or ""),
                    "ExchangeID": str(getattr(field, "ExchangeID", "") or ""),
                    "ProductClass": str(getattr(field, "ProductClass", "") or ""),
                    "VolumeMultiple": int(getattr(field, "VolumeMultiple", 0) or 0),
                    "PriceTick": float(getattr(field, "PriceTick", 0.0) or 0.0),
                    "ExpireDate": str(getattr(field, "ExpireDate", "") or ""),
                }
            )
        if is_last:
            self._inst_event.set()

    # ── 逐合约保证金率(§11 #4,M1 实测 openctp TTS 暴露 ReqQryInstrumentMarginRate) ──
    def query_instrument_margin_rate(
        self,
        instrument_id: str,
        *,
        hedge_flag: str = c.CTP_HEDGE_SPECULATION,
        timeout: float = 5.0,
    ) -> dict[str, Any] | None:
        """阻塞查单合约保证金率,返回缓存条目(by_money/by_volume × long/short)或 None。

        供装配期预热 / 测试 / 手动校准;**下单热路径**用非阻塞的 :meth:`request_margin_rate`
        + :meth:`get_cached_margin_rate`(绝不在热路径阻塞等回报)。
        """
        if self._api is None:
            return None
        self._margin_rate_event.clear()
        req = tapi.CThostFtdcQryInstrumentMarginRateField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.InstrumentID = instrument_id
        req.HedgeFlag = hedge_flag
        self._api.ReqQryInstrumentMarginRate(req, self._next_id())
        self._margin_rate_event.wait(timeout)
        with self._margin_rate_lock:
            return self._margin_rate_cache.get(instrument_id)

    def request_margin_rate(
        self, instrument_id: str, *, hedge_flag: str = c.CTP_HEDGE_SPECULATION
    ) -> None:
        """非阻塞 fire 保证金率查询(下单热路径预热),响应异步落 cache 供**下一**单读。

        每合约每会话最多 fire 一次(``_margin_rate_requested`` 去重,避 CTP 查询限频);
        已缓存则跳过。ReqQry 返回 rc != 0(查询限流 -3 / 超量 -2 / 网络 -1,本次未发出)
        或抛异常时,移出已请求集 → 允许下次重试。最佳努力,绝不抛给调用方。
        """
        with self._margin_rate_lock:
            if (
                instrument_id in self._margin_rate_cache
                or instrument_id in self._margin_rate_requested
            ):
                return
            if self._api is None:
                return
            self._margin_rate_requested.add(instrument_id)
        rc = -1
        try:
            req = tapi.CThostFtdcQryInstrumentMarginRateField()
            req.BrokerID = self._broker_id
            req.InvestorID = self._user_id
            req.InstrumentID = instrument_id
            req.HedgeFlag = hedge_flag
            rc = self._api.ReqQryInstrumentMarginRate(req, self._next_id())
        except Exception:
            logger.debug("CTP 保证金率预热查询 fire 异常 inst=%s", instrument_id, exc_info=True)
        if rc != 0:
            # 本次没真发出(限流/网络/异常)→ 移出已请求集,允许下次重试,避免永久退静态。
            with self._margin_rate_lock:
                self._margin_rate_requested.discard(instrument_id)

    def get_cached_margin_rate(self, instrument_id: str, side: Any) -> float | None:
        """读缓存的逐合约**按金额**保证金率;仅 ∈ (0,1] 才用,否则 None(退静态默认)。

        ``side`` ∈ {BUY, SELL}(NT OrderSide 或字符串):BUY 开多用 long 费率、SELL 开空用
        short 费率(本 guard 统一按开仓保守校验,费率按方向取)。
        """
        with self._margin_rate_lock:
            entry = self._margin_rate_cache.get(instrument_id)
        if not entry:
            return None
        name = getattr(side, "name", None)
        text = str(name if name is not None else side).upper()
        key = "long_by_money" if text.endswith("BUY") else "short_by_money"
        rate = entry.get(key)
        # 仅 ByMoney ∈ (0,1] 才用柜台动态率:≤0 多为按手数定额(ByVolume,notional×rate 模型不
        # 适用);>1 是柜台异常值——若原样传给 guard 会被 _coerce_rate 判非法→该合约**所有**开仓
        # 单被持续拒(可用性 fail-open 的反面、误拒)。两种非法值统一 → None 退静态默认率
        # (保守且仍能交易),与 CtpMarginGuard 的 (0,1] 合法区间一致(auditor P2)。
        return float(rate) if isinstance(rate, (int, float)) and 0 < rate <= 1 else None

    def reset_margin_rate_cache(self) -> None:
        """清空逐合约保证金率缓存 + 已请求集(P1-1:重连重同步时调,允许重查最新费率)。

        ``_margin_rate_requested`` 是"每合约每会话只 fire 一次查询"的去重集 —— 若不一并清,
        重连后 ``request_margin_rate`` 对老合约直接 return、永不重查 → 跨交易日费率调整后仍
        沿用旧率。清空后下一单退静态默认率(保守 fail-back)并惰性重新预热(与首连同语义)。
        加锁与 query/读/回报路径互斥。
        """
        with self._margin_rate_lock:
            self._margin_rate_cache.clear()
            self._margin_rate_requested.clear()

    def on_rsp_qry_instrument_margin_rate(self, field: Any, rsp: Any, is_last: bool) -> None:
        """``OnRspQryInstrumentMarginRate`` 回报 → 落逐合约保证金率缓存(by SPI 派发)。"""
        if field is not None:
            inst = str(getattr(field, "InstrumentID", "") or "")
            if inst:
                entry = {
                    "long_by_money": float(getattr(field, "LongMarginRatioByMoney", 0.0) or 0.0),
                    "short_by_money": float(getattr(field, "ShortMarginRatioByMoney", 0.0) or 0.0),
                    "long_by_volume": float(getattr(field, "LongMarginRatioByVolume", 0.0) or 0.0),
                    "short_by_volume": float(
                        getattr(field, "ShortMarginRatioByVolume", 0.0) or 0.0
                    ),
                    "is_relative": int(getattr(field, "IsRelative", 0) or 0),
                }
                with self._margin_rate_lock:
                    self._margin_rate_cache[inst] = entry
                    self._margin_rate_requested.discard(inst)  # 已落 cache,清掉 in-flight 标记
        if is_last:
            self._margin_rate_event.set()

    # ── 回报 hooks(由 SPI 派发) ────────────────────────────────
    def handle_order_report(self, report: CtpOrderReport) -> None:
        self.order_reports.append(report)
        logger.info(
            "[OnRtnOrder] ref=%s sysid=%s status=%s submit=%s traded=%d total=%d msg=%s",
            report.order_ref,
            report.order_sys_id,
            report.order_status,
            report.order_submit_status,
            report.volume_traded,
            report.volume_total,
            report.status_msg,
        )
        # OrderSysID 落地时登记反查表(必须先于 observer:成交回报反查依赖它)
        if report.order_sys_id and report.client_order_id:
            self.register_order_sys_id(report.order_sys_id, report.client_order_id)
        # 通知 observer 转 NT 事件(在 loop 线程,_loop 已设为 client 的 NT loop)
        self._notify_observer("on_ctp_order_report", report)

    def handle_trade_report(self, report: CtpTradeReport) -> None:
        # 审计 20260915 P2(RESUME 重放 vs 快照竞态):重同步查询窗口内的回报先缓冲(在去重/
        # 记账之前),快照落地后按水位处置(见 exec_state.begin/end_trade_buffering)—— 否则
        # "已在快照内的重放成交"会在 load_snapshot 之后 apply_trade 双记账本。缓冲回报
        # 不消耗 _seen_trade_keys 去重键。
        if self._trade_buffer_active:
            self._trade_buffer.append((time.monotonic(), self._pos_query_started, report))
            return
        self.trade_reports.append(report)
        # 复核 NEW-2:成交去重**先于**账本/日亏喂入(键见 __init__ _seen_trade_keys 注释)。
        # 重复回报(RESUME 重传/柜台重发)完全 no-op:不 apply_trade(防手数/成本双记)、不通知
        # observer(防 DailyLoss realized/commission 双喂;NT fill 层另有 _ctp_seen_trades 把守,
        # 跳过 observer 零损失)。
        if report.trade_id:
            key = (
                # 跨日防误杀:TradeID 仅当日唯一,键含交易日(回报 TradeDate 优先,空退登录
                # trading_day)→ SDK 长连跨日时次日同 TradeID 新成交不会被昨日键误杀。
                str(report.trade_date or "") or str(self.trading_day or ""),
                str(report.exchange_id or ""),
                str(report.instrument_id or ""),
                str(report.trade_id),
                str(report.direction or ""),
            )
            with self._seen_trade_lock:
                if key in self._seen_trade_keys:
                    logger.warning(
                        "[OnRtnTrade] 重复成交回报已去重(不重记账本/不重喂日亏)"
                        " tradeid=%s inst=%s dir=%s vol=%d",
                        report.trade_id,
                        report.instrument_id,
                        report.direction,
                        report.volume,
                    )
                    return
                self._seen_trade_keys[key] = None
                while len(self._seen_trade_keys) > self._seen_trade_keys_max:
                    self._seen_trade_keys.popitem(last=False)
        # §11 D2:apply_trade 返回本笔已实现盈亏增量(原始价差口径,**不含乘数**),
        # 透传给 observer(CtpExecutionClient)乘乘数后喂 DailyLossGuard(决策 4)。
        # 开仓恒 0;既有忽略返回值的调用方不受影响。
        realized = self.ledger.apply_trade(report)
        logger.info(
            "[OnRtnTrade] tradeid=%s ref=%s sysid=%s dir=%s offset=%s price=%s vol=%d",
            report.trade_id,
            report.order_ref,
            report.order_sys_id,
            report.direction,
            report.offset_flag,
            report.price,
            report.volume,
        )
        # OrderSysID 落地时登记反查表(与 handle_order_report 对齐):成交回报可能先于/无对应
        # ACCEPTED 报单帧到达(乱序,见 nt_events._ensure_nt_order_accepted 承认的场景),此时真
        # sysid 经成交回报首次出现并被 emit_trade_report 写进 NT 订单 venue_order_id;若不在此登记,
        # 撤单发送侧 is_registered_order_sys_id 会误判该真 sysid 为合成占位号而降级。幂等(同键
        # 覆盖同值),且须先于 observer(成交反查 resolve_client_order_id_by_trade 依赖此表)。
        if report.order_sys_id and report.client_order_id:
            self.register_order_sys_id(report.order_sys_id, report.client_order_id)
        # §11 D2:realized 作为附加位置实参透传(observer 签名带默认值,既有/测试调用兼容)。
        self._notify_observer("on_ctp_trade_report", report, realized)

    def handle_order_insert_error(
        self, order_ref: str, err_id: int, err_msg: str, source: str = c.CTP_INSERT_ERR_SRC_UNKNOWN
    ) -> None:
        """录入错误回报落账本 + 透传 observer。

        ``source`` 标注来源(``CTP_INSERT_ERR_SRC_*``):``OnRspOrderInsert``(请求级)/
        ``OnErrRtnOrderInsert``(交易所级),供 §14 #6 实测核对触发条件。带默认值,既有
        调用方/裸测试不传也兼容。**observer hook 必须同步加 source 形参**(否则 _notify_observer
        多传一个位置实参 → TypeError 被本类异常隔离静默吞 → 拒单事件丢失)。

        审计 20260915 P3(对称防御):``err_id == 0`` 早退,对齐 handle_order_action_error ——
        标准柜台 OnRspOrderInsert 仅失败回调,但非标柜台若在报单**成功**时也回调
        (ErrorID=0),旧实现会把活单误标 REJECTED → 策略重发 → 双敞口。
        """
        if err_id == 0:
            logger.info("[OrderInsertError] err_id=0(非失败语义),忽略 ref=%s", order_ref)
            return
        self.insert_errors.append((order_ref, err_id, err_msg, source))
        logger.warning(
            "[OrderInsertError] src=%s ref=%s [%d] %s", source, order_ref, err_id, err_msg
        )
        self._notify_observer("on_ctp_order_insert_error", order_ref, err_id, err_msg, source)

    def handle_order_action_error(
        self,
        order_sys_id: str,
        front_id: int,
        session_id: int,
        order_ref: str,
        err_id: int,
        err_msg: str,
    ) -> None:
        """撤单错误回报(OnRspOrderAction / OnErrRtnOrderAction)→ 记录 + 通知 observer。

        ``err_id == 0`` 表示撤单请求已受理(真正撤单成功由 OnRtnOrder status=Canceled
        驱动 generate_order_canceled),**不发** cancel_rejected;``err_id != 0`` 才是撤单被拒
        → observer 转 generate_order_cancel_rejected。
        """
        if err_id == 0:
            logger.info(
                "[OnRspOrderAction] 撤单请求已受理 sysid=%s ref=%s", order_sys_id, order_ref
            )
            return
        self.action_errors.append((order_sys_id, order_ref, err_id, err_msg))
        logger.warning(
            "[撤单错误] sysid=%s ref=%s [%d] %s", order_sys_id, order_ref, err_id, err_msg
        )
        self._notify_observer(
            "on_ctp_cancel_reject", order_sys_id, front_id, session_id, order_ref, err_id, err_msg
        )

    # ── 下单 / 撤单(M1,经实盘门控 fail-closed) ──────────────────
    def insert_order(self, req: CtpOrderRequest) -> tuple[bool, str]:
        """提交一笔报单(CtpOrderRequest → CThostFtdcInputOrderField → ReqOrderInsert)。

        先过实盘门控(``CTP_ALLOW_LIVE_TRADING`` 严格 ==1,fail-closed),再登记三层
        反查表 (front_id, session_id, order_ref) → client_order_id。返回 ``(ok, info)``。
        """
        allowed, reason = is_live_trading_allowed(front_address=self._trader_front)
        if not allowed:
            logger.warning("下单被实盘门控拦截: %s", reason)
            return False, reason
        # 结算确认 ready 闸门(草案 §5):每日须 ReqSettlementInfoConfirm 成功才放行,
        # 与实盘门控并列,fail-closed;跨日/重连后结算失效即在此拦下。
        confirmed, sreason = self.settlement.require_confirmed(self.trading_day)
        if not confirmed:
            logger.warning("下单被结算确认闸门拦截: %s", sreason)
            return False, sreason
        # 审计 G2:连接降级拒新单(默认关闭)。SDK 持续重连失败、断线超阈值未恢复时,结算闸门
        # 仍按 trading_day 放行(它不知连接已断)→ 在此 fail-closed 拒新单,避免发给已死会话。
        # degraded_reason 单次加锁原子取"是否降级 + 断开时长"(防日志撕裂)。
        degraded = self._health.degraded_reason()
        if degraded is not None:
            reason = f"CTP 连接降级:{degraded},拒绝新单(等待 SDK 重连恢复)"
            logger.warning(reason)
            return False, reason
        # 审计 G1:下单频率限流(默认关闭)。放在门控之后、登记三层反查 + ReqOrderInsert 之前
        # —— 被限流的腿不登记 order_ref、不占用 nRequestID。拒而不阻(返回 False 让上层走失败
        # 处理:_submit_order 中 sent==0 整单安全 REJECT;多腿单已有腿发出则不 REJECT,缺口
        # 留对账,与现有部分发送处理一致)。
        if not self._order_throttle.try_acquire():
            reason = (
                f"CTP 下单限流:超过 {self._order_throttle.rate:.4g} 单/秒"
                "(本笔未发出,防经纪商流控拒单/断线)"
            )
            logger.warning(reason)
            return False, reason

        f = tapi.CThostFtdcInputOrderField()
        f.BrokerID = self._broker_id
        f.InvestorID = self._user_id
        f.UserID = self._user_id
        f.InstrumentID = req.instrument_id
        f.ExchangeID = req.exchange_id
        f.OrderRef = req.order_ref
        f.Direction = req.direction
        f.CombOffsetFlag = req.offset_flag
        f.CombHedgeFlag = req.hedge_flag
        f.OrderPriceType = req.order_price_type
        f.LimitPrice = req.limit_price
        f.VolumeTotalOriginal = req.volume
        f.TimeCondition = req.time_condition
        f.VolumeCondition = req.volume_condition
        f.MinVolume = req.min_volume
        f.ContingentCondition = req.contingent_condition
        f.ForceCloseReason = req.force_close_reason
        f.IsAutoSuspend = 0
        f.UserForceClose = 0

        self.register_order_ref(self.front_id, self.session_id, req.order_ref, req.client_order_id)
        rc = self._api.ReqOrderInsert(f, self._next_id())
        ok = rc == 0
        if not ok:
            # 审计 20260915 P3(幻影腿):请求未发出时回滚本腿登记 —— 否则该腿永久留在
            # 正向映射,多腿撤单会对从未发出的腿发注定失败的撤单(cancel_rejected 噪音),
            # 且抬高「多腿」腿数误判(录入错误连坐判定按腿数算)。
            self.unregister_order_ref(
                self.front_id, self.session_id, req.order_ref, req.client_order_id
            )
            logger.warning("ReqOrderInsert 返回 rc=%d(请求未发出,已回滚本腿登记)", rc)
        return ok, f"rc={rc}"

    def cancel_order(
        self,
        *,
        order_ref: str,
        exchange_id: str,
        instrument_id: str,
        order_sys_id: str = "",
        front_id: int | None = None,
        session_id: int | None = None,
    ) -> tuple[bool, str]:
        """撤单(ReqOrderAction=Delete)。先过撤单 Gate 0(fail-closed)。

        优先用 (ExchangeID + OrderSysID) 定位;无 OrderSysID 时用
        (FrontID + SessionID + OrderRef)。``front_id`` / ``session_id`` 缺省取当前会话;
        撤「下单时已登记」的单时由调用方喂入**登记时**的 front/session(跨重连定位正确,
        因 OrderRef 命名空间随 SessionID 变),见 :meth:`resolve_order_keys_by_client`。
        """
        allowed, reason = cancel_pre_checks(front_address=self._trader_front)
        if not allowed:
            return False, reason

        a = tapi.CThostFtdcInputOrderActionField()
        a.BrokerID = self._broker_id
        a.InvestorID = self._user_id
        a.UserID = self._user_id
        a.ActionFlag = c.CTP_ACTION_DELETE
        a.InstrumentID = instrument_id
        a.ExchangeID = exchange_id
        if order_sys_id:
            a.OrderSysID = order_sys_id
        else:
            a.FrontID = self.front_id if front_id is None else int(front_id)
            a.SessionID = self.session_id if session_id is None else int(session_id)
            a.OrderRef = order_ref
        rc = self._api.ReqOrderAction(a, self._next_id())
        return rc == 0, f"rc={rc}"


class CtpMdConnection:
    """真连 CTP 行情前置:登录 → 订阅 → 收 OnRtnDepthMarketData(M1)。"""

    def __init__(
        self,
        *,
        broker_id: str,
        user_id: str,
        password: str,
        md_front: str,
        flow_path: str | None = None,
    ) -> None:
        self._loop: Any = None
        self._broker_id = broker_id
        self._user_id = user_id
        self._password = password
        self._md_front = md_front
        # 审计 INT-6:flow_path 作基目录,md_<user_id> 子目录(与 td 流隔离不冲突);空 → 系统临时。
        self._flow_path = _flow_dir(f"md_{user_id}", base=flow_path)

        self._api: Any = None
        self._spi: Any = None
        self._req_id = 0
        # §11 审计 P3-3:对齐 CtpTraderConnection,_next_id 加锁(防未来并发订阅/查询扇出
        # 撞计数器产生重复 nRequestID)。
        self._req_id_lock = threading.Lock()

        self._logged_in = threading.Event()
        self._fatal: str | None = None
        # M-12 修复:有界 deque(maxlen=1000) 替无界 list,防 smoke/调试长跑 OOM
        self.ticks: deque[CtpQuoteTick] = deque(maxlen=1000)
        self._subscribed: set[str] = set()
        # P1-2:`_subscribed` 由 subscribe/unsubscribe(NT loop 经 run_in_executor 的线程池)写,
        # 又被 on_md_rsp_user_login(重连重订阅,loop/C++ 线程)快照读 → 加锁防并发迭代时
        # "Set changed size during iteration"(对齐 huaxin quote_subscription 的 _subscribed_lock)。
        self._subscribed_lock = threading.Lock()
        # M1b #18:行情 tick 观察者(CtpLiveMarketDataClient)。设了就转发、不再囤
        # self.ticks(防长跑内存泄漏);未设时落 ticks 供 smoke/调试读取。
        self._tick_observer: Any = None

    def _next_id(self) -> int:
        with self._req_id_lock:  # §11 审计 P3-3:对齐交易侧加锁
            self._req_id += 1
            return self._req_id

    def set_tick_observer(self, observer: Any) -> None:
        """注册行情 tick 观察者(M1b #18);``_on_ctp_tick`` 经它转发,异常隔离。"""
        self._tick_observer = observer

    def connect(self, timeout: float = 15.0) -> bool:
        self._api = mapi.CThostFtdcMdApi.CreateFtdcMdApi(self._flow_path)
        self._spi = CtpMdSpi(self)
        self._api.RegisterSpi(self._spi)
        self._api.RegisterFront(self._md_front)
        self._api.Init()
        ok = self._logged_in.wait(timeout)
        return ok and self._fatal is None

    def subscribe(self, instrument_ids: list[str]) -> None:
        # openctp SubscribeMarketData(ppInstrumentID, nCount):需显式传数量
        # §11 审计 P3-15:_api None 守卫(对齐 unsubscribe),防 disconnect/release 后残留
        # subscribe 命令撞 None._api 抛 AttributeError。
        if self._api is None:
            logger.warning("CTP 行情未连接(_api is None),跳过订阅 %s", instrument_ids)
            return
        ids = [s.encode() for s in instrument_ids]
        self._api.SubscribeMarketData(ids, len(ids))
        with self._subscribed_lock:
            self._subscribed.update(instrument_ids)

    def unsubscribe(self, instrument_ids: list[str]) -> None:
        # UnSubscribeMarketData(ppInstrumentID, nCount):同 subscribe 显式传数量。
        if self._api is None:
            return
        ids = [s.encode() for s in instrument_ids]
        self._api.UnSubscribeMarketData(ids, len(ids))
        with self._subscribed_lock:
            self._subscribed.difference_update(instrument_ids)

    def release(self) -> None:
        if self._api is not None:
            with contextlib.suppress(Exception):
                self._api.RegisterSpi(None)
            with contextlib.suppress(Exception):
                self._api.Release()
            self._api = None
            # HI-06 修复 (2026-06-12): release() 清空 _api 后残留 _tick_observer，
            # 若 SDK 仍有残留回调触发可能访问已失效的 observer → 抛异常。
            self._tick_observer = None

    # ── md SPI hooks ────────────────────────────────────────────
    def on_md_front_connected(self) -> None:
        logger.info("CTP 行情前置已连接,登录")
        req = mapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.Password = self._password
        self._api.ReqUserLogin(req, self._next_id())

    def on_md_front_disconnected(self, reason: int) -> None:
        logger.warning("CTP 行情前置断开 reason=%d", reason)

    def on_md_rsp_user_login(self, field: Any, rsp: Any) -> None:
        err, eid, emsg = _is_error(rsp)
        if err:
            self._fatal = f"行情登录失败 [{eid}] {emsg}"
            self._logged_in.set()
            return
        logger.info("CTP 行情登录成功")
        self._logged_in.set()
        # P1-2:重连重订阅。CTP SDK 内部自动重连后重新触发 OnFrontConnected→重登录,但
        # **不**自动恢复订阅 → 行情永久停推(_subscribed 此前只写不读)。登录成功后对
        # `_subscribed` 快照重新 SubscribeMarketData:
        #   - 首连:`_subscribed` 为空(NT 尚未经 _subscribe_quote_ticks 主动订阅)→ 不做,
        #     等 NT 主动 subscribe(对齐设计 §5 时序:登录→SubscribeMarketData(已加载合约));
        #   - 重连:`_subscribed` 非空 → 主动重订阅恢复行情流(对齐 huaxin
        #     connection_manager 的 _resubscribe_instruments)。
        self._resubscribe_all()

    def _resubscribe_all(self) -> None:
        """重连后重放 `_subscribed` 全部合约(首连为空则 no-op)。

        在 `_subscribed_lock` 内拍快照再调 SubscribeMarketData,避免与并发
        subscribe/unsubscribe race(对齐 huaxin S-01 收敛)。`_api` 未就绪 / 调用抛异常
        只记日志、绝不冒泡破坏登录回调链(最佳努力,失败留下次重连兜底)。
        """
        with self._subscribed_lock:
            syms = sorted(self._subscribed)
        if not syms:
            return
        if self._api is None:  # pragma: no cover - 登录回调时 _api 必已建,防御性
            logger.warning("CTP 行情重订阅跳过:_api 未就绪")
            return
        try:
            ids = [s.encode() for s in syms]
            self._api.SubscribeMarketData(ids, len(ids))
            logger.info("CTP 行情重连重订阅:已重放 %d 个合约 %s", len(syms), syms)
        except Exception:
            logger.exception("CTP 行情重连重订阅失败(留下次重连兜底)")

    def on_md_rsp_sub(self, spec: Any, rsp: Any) -> None:
        inst = str(getattr(spec, "InstrumentID", "") or "")
        err, eid, emsg = _is_error(rsp)
        if err:
            logger.warning("订阅失败 %s [%d] %s", inst, eid, emsg)
        else:
            logger.info("订阅成功 %s", inst)

    def _on_ctp_tick(self, tick: CtpQuoteTick) -> None:
        # 已在 loop 线程(MdSpi 经 dispatch_to_loop 投递;_loop 设为 client 的 NT loop)。
        obs = self._tick_observer
        if obs is None:
            self.ticks.append(tick)  # 无观察者:smoke/调试模式
            return
        try:
            obs(tick)
        except Exception:
            logger.exception("CTP 行情 observer 异常(non-fatal)")


__all__ = ["CtpMdConnection", "CtpTraderConnection"]
