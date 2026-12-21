"""CtpExecutionClient — CTP 交易执行客户端(M1b:正式接 NautilusTrader 引擎).

``class CtpExecutionClient(CtpExecState, LiveExecutionClient)`` —— 与华鑫
``HuaxinExecutionClient(ExecutionClientMixin, LiveExecutionClient)`` 同构(Python
mixin + Cython 基类,华鑫生产已验证可行)。

**M1b 第一增量**:正式 ``super().__init__`` 接 NT,``_connect`` 组合驱动
:class:`CtpTraderConnection` 真连 openctp,把 conn 的 ``_loop`` 设为本 client 的 NT
事件 loop(**坐实审计 P2-1**),下单经实盘门控 + 结算闸门 + 开平拆单发柜台。

**M1b 第二增量(本文件当前实现)**:把柜台回报转成 NT 事件 ——
- ``_connect`` 里 ``conn.set_report_observer(self)``;``CtpTraderConnection`` 收到
  ``OnRtnOrder``/``OnRtnTrade``/录入错误后(已在 loop 线程)回调本 client 的
  ``on_ctp_order_report`` / ``on_ctp_trade_report`` / ``on_ctp_order_insert_error``;
- 这些方法委托 :mod:`adapters.ctp.nt_events`,经 cache 查 NT Order 取
  strategy_id/side/type,发 ``generate_order_accepted/filled/canceled/rejected``;
- **补 fill 前先补 ACCEPTED**(``INITIALIZED→FILLED`` 静默丢失坑,华鑫已踩);
- 成交按 ``(coid, trade_id)`` 去重;``generate_*`` 失败入 DLQ + 重试 worker。

撤单错误回报(``OnRspOrderAction``/``OnErrRtnOrderAction``)→ ``generate_order_cancel_rejected``
(``on_ctp_cancel_reject`` 委托 nt_events,已接通)。

**M1b 第三增量(本文件当前实现)**:``_connect`` 登录后调
:meth:`reload_instruments_into_cache` —— 用 ``CtpInstrumentProvider`` 经
``ReqQryInstrument``(交易 API)拉全市场期货 → 建 ``FuturesContract`` → 推进**共享 NT
cache**,让期货风控(NEG / margin 乘数、涨跌停)取得到合约元数据(否则期货单全
fail-closed 拒)。``CtpLiveMarketDataClient`` + 工厂 / 引擎装配(venue_router alias)
已由 #18 / #19 落地。

import-guard:无 nautilus 时基类回退 ``object``,本模块仍可 import(M0 纯测)。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
import time
from collections import OrderedDict
from decimal import Decimal
from typing import Any

from my_trader_pkg.adapters.ctp import nt_events
from my_trader_pkg.adapters.ctp.constants import (
    CTP_INSERT_ERR_SRC_UNKNOWN,
    CTP_OFFSET_OPEN,
    CTP_TERT_RESUME,
    normalize_nt_enum_name,
)
from my_trader_pkg.adapters.ctp.exec_state import CtpExecState
from my_trader_pkg.adapters.ctp.execution_utils import (
    compute_futures_net_realized,
    estimate_ctp_commission,
    sanitize_web_order_id,
    split_symbol_venue,
)
from my_trader_pkg.adapters.ctp.execution_utils import (
    is_nan as _is_nan,
)
from my_trader_pkg.adapters.ctp.execution_wiring import CtpExecutionWiringMixin
from my_trader_pkg.adapters.common.futures_helpers import get_multiplier, is_futures
from my_trader_pkg.adapters.ctp.live_trading_guard import is_live_trading_allowed
from my_trader_pkg.adapters.ctp.order_mapping import (
    NT_ACTION_ACCEPT,
    NT_ACTION_CANCEL,
    NT_ACTION_REJECT,
    build_ctp_order_requests,
    classify_ctp_order_report,
)

logger = logging.getLogger(__name__)

try:  # rc7 单源：公共 live.clients 导出
    from nautilus_trader.live.clients import ExecutionClient as LiveExecutionClient

    _EXEC_BASE: Any = LiveExecutionClient
    HAS_NAUTILUS = True
except ImportError:  # pragma: no cover - 无 nautilus 的最小环境（导入仍需可用）
    _EXEC_BASE = object
    HAS_NAUTILUS = False
_NT_RC7 = True


def _resolve_nt_attr(name: str, *module_paths: str) -> Any:
    """按候选模块链解析 NT 公开符号（rc7 public surface 与 1.231 位置不同）。"""
    from importlib import import_module
    from importlib.util import find_spec

    for module_path in module_paths:
        if find_spec(module_path) is None:
            continue
        module = import_module(module_path)
        if hasattr(module, name):
            return getattr(module, name)
    raise ImportError(f"nautilus_trader 缺少 {name}（已尝试 {module_paths}）")


class CtpExecutionClient(CtpExecutionWiringMixin, CtpExecState, _EXEC_BASE):
    """CTP 期货执行客户端(M1b)。"""

    # M-03 修复:override dead ledger 属性,指向 conn.ledger(唯一活账本)
    @property
    def ledger(self) -> Any:
        if self._conn is not None:
            return self._conn.ledger
        return self.__dict__.get("_ledger")

    @ledger.setter
    def ledger(self, value: Any) -> None:
        self.__dict__["_ledger"] = value

    def __init__(
        self,
        *,
        broker_id: str,
        user_id: str,
        password: str,
        trader_front: str,
        app_id: str = "",
        auth_code: str = "",
        subscribe_resume_mode: int = CTP_TERT_RESUME,
        order_throttle_per_sec: float = 0.0,
        order_throttle_burst: int = 0,
        degraded_after_sec: float = 0.0,
        flow_path: str = "",
        trader_id: Any = None,
        loop: asyncio.AbstractEventLoop | None = None,
        client_id: Any = None,
        venue: Any = None,
        oms_type: Any = None,
        account_type: Any = None,
        base_currency: Any = None,
        instrument_provider: Any = None,
        msgbus: Any = None,
        cache: Any = None,
        clock: Any = None,
        config: Any = None,
    ) -> None:
        CtpExecState.__init__(self)
        if not HAS_NAUTILUS:
            raise ImportError("nautilus_trader 未安装,无法创建 CtpExecutionClient(M1b)")

        # 延迟 import NT 类型(保持模块在无 nautilus 时可 import)
        # 供给端类型经 ``provider_cls: Any`` 中转绑定（对齐 #9780 手法），
        # 不再给 import 绑定的类型名重新赋值。
        # NT 公开符号经候选链解析：rc7 public surface 与 1.231 位置不定；
        # 直接 import 绑定名后再赋值会触发 misc/assignment，故统一走解析器。
        provider_cls: Any = _resolve_nt_attr(
            "InstrumentProvider", "nautilus_trader.live.providers", "nautilus_trader.live"
        )
        Cache: Any = _resolve_nt_attr(
            "Cache", "nautilus_trader.common", "nautilus_trader.common.component"
        )
        Clock: Any = _resolve_nt_attr(
            "Clock", "nautilus_trader.common.component", "nautilus_trader.common"
        )
        MessageBus: Any = _resolve_nt_attr(
            "MessageBus", "nautilus_trader.common", "nautilus_trader.common.component"
        )
        LiveClock = Clock
        AccountId: Any = _resolve_nt_attr("AccountId", "nautilus_trader.model")
        AccountType: Any = _resolve_nt_attr("AccountType", "nautilus_trader.model")
        ClientId: Any = _resolve_nt_attr("ClientId", "nautilus_trader.model")
        Currency: Any = _resolve_nt_attr("Currency", "nautilus_trader.model")
        OmsType: Any = _resolve_nt_attr("OmsType", "nautilus_trader.model")
        TraderId: Any = _resolve_nt_attr("TraderId", "nautilus_trader.model")
        Venue: Any = _resolve_nt_attr("Venue", "nautilus_trader.model")

        safe_trader_id = trader_id or TraderId("CTP-TRADER-001")
        if clock is not None:
            nt_clock = clock
        elif hasattr(LiveClock, "new_test"):
            nt_clock = LiveClock.new_test()
        else:  # pragma: no cover - 1.231 旧分支
            nt_clock = LiveClock()
        if msgbus is None:  # 独立测试模式
            logger.warning("CtpExecutionClient:未提供 MessageBus,自建默认实例(独立测试模式)")
            msgbus = MessageBus(trader_id=safe_trader_id, clock=nt_clock)
        if cache is None:
            cache = Cache()
        if loop is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.new_event_loop()

        # 期货:保证金账户 + 双向持仓 + 人民币。
        # rc7 replaced LiveExecutionClient with the public ExecutionClient and
        # moved lifecycle identity into the owning node.  Keep the v1 call shape
        # as fallback for the currently pinned 1.231 runtime.
        if _NT_RC7:
            # rc7-only export (absent from the 1.231 wheel); resolved dynamically.
            from importlib import import_module

            try:
                from nautilus_trader.model import AccountId
            except ImportError:  # rc7 flattened model identifiers into nautilus_trader.model
                from nautilus_trader.model import AccountId

            ExecutionClientConfig = import_module("nautilus_trader.config").ExecutionClientConfig

            LiveExecutionClient.__init__(
                self,
                name=getattr(client_id or ClientId("CTP"), "value", str(client_id or "CTP")),
                config=(
                    config if isinstance(config, ExecutionClientConfig) else ExecutionClientConfig()
                ),
                cache=cache,
                clock=nt_clock,
                trader_id=safe_trader_id,
                venue=venue or Venue("SHFE"),
                account_id=AccountId(f"CTP-{user_id}"),
                account_type=account_type or AccountType.MARGIN,
                oms_type=oms_type or OmsType.HEDGING,
                base_currency=base_currency or Currency.from_str("CNY"),
                instrument_provider=instrument_provider or provider_cls(),
            )
            self._loop = loop
            # rc7 Component 不再保存 msgbus 引用；测试/兼容面需要时显式镜像（只读槽不可写则跳过）。
            # ``_cache``/``_clock`` 与 NT 基类 ``cdef readonly`` 槽同名
            # （ExecutionClient._cache、Component._clock），Python 层赋值会抛
            # 「attribute ... is not writable」；两个槽已由上面的基类构造参数
            # （cache=/clock=）写入真值，读取沿 MRO 命中即取同一对象，
            # 无需（也不得）镜像赋值（对齐 xtquant 侧 #9763 同型修复）。
        else:
            # 1.231 旧调用形状（loop/client_id/msgbus）不在 rc7 ExecutionClient stub 内；
            # _NT_RC7 恒真时该分支不可达，仅为保留旧运行时的调用形状。
            # 经 Any 局部变量调用（对齐上方 provider_cls 手法），不新增 ignore。
            legacy_init: Any = LiveExecutionClient.__init__
            legacy_init(
                self,
                loop=loop,
                client_id=client_id or ClientId("CTP"),
                venue=venue or Venue("SHFE"),
                oms_type=oms_type or OmsType.HEDGING,
                account_type=account_type or AccountType.MARGIN,
                base_currency=base_currency or Currency.from_str("CNY"),
                instrument_provider=instrument_provider or provider_cls(),
                msgbus=msgbus,
                cache=cache,
                clock=nt_clock,
            )
            # 与 rc7 分支对称显式落位（``_loop`` 非 NT readonly 槽）：保证
            # ``CtpExecutionWiringMixin._connect`` 可直接判 ``self._loop``，
            # 无需防御性 ``getattr``。
            self._loop = loop

        # NT 账户标识(generate_account_state / 事件都需要):CTP-<资金账号>
        account_id = AccountId(f"CTP-{user_id}")
        if hasattr(self, "_set_account_id"):
            self._set_account_id(account_id)
        else:
            self.account_id = account_id

        self._broker_id = broker_id
        self._user_id = user_id
        self._password = password
        self._front_address = trader_front
        self._app_id = app_id
        self._auth_code = auth_code
        self._ctp_config = config
        self._conn: Any = None  # CtpTraderConnection,_connect 时建

        # §11 期货风控 C 收尾:开仓保证金硬门槛守卫(CtpMarginGuard)。
        # 默认 None(未注入即不校验,fail-open 不阻塞);复核 NEW-9 修过时注释:由
        # run_hft_engine._inject_ctp_margin_guard 在启动期**独立旁路**注入(CTP exec client
        # 不进 exec_clients_by_account、不走 wire_multi_account_guards,见 set_margin_guard
        # docstring / INT-7)。
        self._margin_guard: Any = None
        # §11 D2:日内亏损硬限制守卫(DailyLossGuard)。默认 None;经 set_daily_loss_guard
        # 注入 —— CTP exec client 不进 exec_clients_by_account(不走 wire_multi_account_guards
        # 的 per-account 注入),由 run_hft_engine._inject_ctp_daily_loss_guard 在启动期独立注入
        # **per-account 专属实例**(account_id=CTP-<user_id>;复核 NEW-9 修过时注释:P1H-017/
        # PR#507 起不再用全局单例,防与单账户 HX 'default' 共写 daily_pnl 行互洗)。
        # 注入后成交回报链把期货平仓已实现盈亏(× 乘数)喂给它(决策 4)。
        self._daily_loss_guard: Any = None

        # §11 期货敞口逐单硬限制:组合级 NetExposureGuard 引用(净/总敞口 + 回撤前向校验)。
        # 默认 None(未 wire 即不逐单校验);由 _connect 的 _wire_futures_exposure_to_neg
        # 在绑定实时账本到 NEG 后存引用(与 _margin_guard 同构,镜像其下单热路径接法)。
        self._net_exposure_guard: Any = None

        # §11 A 接线:单标的持仓硬上限守卫(EnginePositionGuard)。默认 None(未注入即不
        # 校验);由 run_hft_engine._inject_ctp_engine_position_guard 在启动期独立注入(CTP exec
        # client 不进 exec_clients_by_account,故不走 wire_multi_account_guards 的 per-account
        # 注入,与 _margin_guard 经 _inject_ctp_margin_guard 同构)。NEG 是组合级净/总敞口,
        # 本 guard 是**单标的**绝对持仓上限(防单品种过度集中),两者正交。期货走 check(纯
        # 持仓上限,不含 A 股 T+1/可卖量/在途预扣 —— 那些对期货 T+0 双向不适用、会误拒卖开空)。
        self._engine_position_guard: Any = None

        # §11 D #5「另一半」:FatFingerGuard 引用(期货穿涨跌停/乌龙指硬拒)。默认 None
        # (未 wire 即不校验);由 _connect 的 _wire_fat_finger_guard 自连全局单例后存引用
        # (与 _net_exposure_guard 同范式 —— 涨跌停校验无需 per-connection 状态)。
        self._fat_finger_guard: Any = None
        # 本任务:注册进全局 MarketDataView 的期货 venue 富行情 provider 的 bound 引用,
        # 供 _disconnect 身份守卫注销(多 CTP 账户 last-wins 同 venue 时不误删他人)。
        # 默认 None;_connect 的 _wire_ctp_rich_quote_provider 注册时填入。
        self._mdv_rich_quote_fn: Any = None

        # web 持仓展示(账本驱动):CTP 期货持仓的 web 行由本 client 按 conn.ledger 逐 side
        # 发布(替代被抑制的 NT 原生 PositionEvent 路径,覆盖 Web 手动平/反手单 + 隔夜仓 +
        # 今/昨仓 + 对冲多空双行,杜绝 NT net 折叠/漏带外单的背离)。默认 None(未注入即不发,
        # 不阻塞);由 run_hft_engine._inject_ctp_position_publisher 在 _connect 前注入
        # bridge.publish_position_update(与 _margin_guard / _engine_position_guard 同款旁路)。
        self._position_publish_cb: Any = None

        # M1b 回报→NT 事件:成交去重 + 失败事件 DLQ + 重试 worker
        from my_trader_pkg.adapters.ctp.event_dlq import CtpEventDLQ

        # §11 审计 P2-8:有界 LRU(OrderedDict)替无界 set —— CTP TradeID 当日唯一,但 client
        # 进程级复用跨多交易日累积会内存泄漏;对齐 huaxin order_events 的 LRU 淘汰(见 nt_events)。
        # 审计 20260915 P3:键补 trade_date(TradeID 跨日复用,长连跨日续跑防次日真成交误杀)。
        self._ctp_seen_trades: OrderedDict[tuple[str, str, str], None] = (
            OrderedDict()
        )  # (coid,trade_date,trade_id)去重
        self._event_dlq: Any = CtpEventDLQ()
        self._dlq_retry_running = False
        self._dlq_task: Any = None
        # 审计 20260915 P1(多腿录入错误不连坐):cid → 已录入失败 OrderRef 集合,配合
        # nt_events.emit_order_insert_error(全腿失败才整单 REJECTED)。有界上限在 nt_events 侧。
        self._ctp_insert_error_refs: dict[str, set[str]] = {}
        # 审计 20260915 P2(资金快照日内陈旧):成交后台节流刷新柜台 Available 的上次刷新时刻
        # (time.monotonic,见 _refresh_trading_account_bg)。
        self._acct_refresh_last = 0.0
        # 重连轻量重同步 task 的强引用槽:asyncio event loop 仅对 Task 持弱引用,
        # fire-and-forget task 若不被强引用持有可能在运行前被 GC 回收 → _resync_in_progress
        # 永久卡 True → 重连重同步永久失效。对齐上面的 _dlq_task 范式,持强引用防 GC。
        self._resync_task: Any = None

        # BUG-001 修复:client_order_id 去重集合,防止 ExecEngine 超时重试导致重复下单。
        # 有界 LRU(OrderedDict)替无界 set —— 与 _ctp_seen_trades 同款,防内存泄漏。
        self._submitted_coids: OrderedDict[str, None] = OrderedDict()

        # 补-1:私有/公有流订阅续传模式(透传给 CtpTraderConnection;见 _connect)。
        # 默认 RESUME(续传,避免断线期回报丢失);由工厂经 config.subscribe_resume_mode 注入。
        self._subscribe_resume_mode = int(subscribe_resume_mode)
        # 审计 G1:下单频率限流参数(默认关闭),透传给 CtpTraderConnection(见 _connect)。
        self._order_throttle_per_sec = float(order_throttle_per_sec)
        self._order_throttle_burst = int(order_throttle_burst)
        # 审计 G2:连接降级拒新单阈值(默认关闭),透传给 CtpTraderConnection(见 _connect)。
        self._degraded_after_sec = float(degraded_after_sec)
        # 审计 INT-6:.con 流目录(透传给 CtpTraderConnection;空串 → connection 按 user_id 生成
        # 默认 td_<user_id>)。自定义目录便于多实例隔离 / 持久化(经 config.flow_path 注入)。
        self._flow_path = flow_path or ""
        # P1-1:重连轻量重同步防重入标志(单 loop 线程串行读写,无需锁)。
        self._resync_in_progress = False

    # ── 下单 / 撤单(NT 协议:async) ──────────────────────────────
    def _run_pretrade_guards(
        self,
        *,
        instrument_id: Any,
        side: Any,
        quantity: Any,
        price: Any,
        force_open: bool = False,
        order_id: str = "",
    ) -> tuple[bool, str]:
        """五道逐单 pre-trade 风控(FatFinger→margin→NEG→EPG→DailyLoss)。

        全过返回 ``(True, "")``;任一 deny / 校验异常一律 **fail-closed** 返回
        ``(False, reason)``。**不**发 NT 事件,仅返裁决(调用方决定 reject/拒绝方式)。

        §11 审计 P2-17:从 ``_submit_order`` 抽出,供 NT 报单热路径与 Web 管控
        ``reverse_position`` 的反向**开仓腿**复用(后者此前 ``_send_web_order`` 直发柜台、
        绕过全部逐单风控 → 日亏熔断 / 保证金不足 / 超敞口时仍能反向开仓)。逐道顺序、
        fail-closed 语义、未注入跳过与抽取前**逐字等价**(详尽设计注释见 git history /
        各 guard 模块 docstring)。参数:``instrument_id``=NT InstrumentId;``side``=NT
        OrderSide | str;``quantity``=int | NT Quantity;``price``=NT Price | float | None(市价腿)。

        ``force_open``(审计 INT-4):本笔是**强制开仓**(reverse 反向开腿)。reverse 先发的
        平腿尚未成交、账本仍含旧仓 → margin 段 ``plan_offsets`` 会把本强制开腿误判为平仓而
        **少算开仓保证金**。``force_open=True`` 时 margin 段直接按全量开仓校验,堵住该弱化。
        """
        symbol = instrument_id.symbol.value
        exchange = instrument_id.venue.value  # plan_offsets 拆腿按交易所(SHFE/INE 平今昨)需用
        # FatFinger 穿涨跌停硬拒(乌龙指,放 margin 前)+ 绝对数量 sanity(abs_max_qty 天花板)。
        ffg = getattr(self, "_fat_finger_guard", None)
        if ffg is not None:
            try:
                ffg_res = ffg.check_price_limit(
                    str(instrument_id),
                    float(price) if price is not None else None,
                )
            except Exception as ffg_exc:
                return False, f"涨跌停校验异常,fail-closed 拒单: {ffg_exc}"
            if not ffg_res.allowed:
                return False, ffg_res.reason
            try:
                ffg_qty_res = ffg.check_abs_qty(float(quantity))
            except Exception as ffq_exc:
                return False, f"数量上限校验异常,fail-closed 拒单: {ffq_exc}"
            if not ffg_qty_res.allowed:
                return False, ffg_qty_res.reason

        # 开仓保证金硬门槛:动态逐合约率优先(get_cached_margin_rate),未命中退静态 + 惰性预热
        # 下一单;整段包 try fail-closed。
        #
        # 资金不变式 G3b(2026-09-17 资金不变式清单审计 / 裁决建议书 §2.1):**real 模式下
        # 守卫未装配必须 fail-closed 拒单**。原实现 `if self._margin_guard is not None:` 无
        # else —— 注入失败被吞(`_wire_ctp_margin_guard` 静默 return None)时整段保证金校验
        # 静默跳过、开仓单直接放行,穿仓风险。此处补 else:real 拒单,非 real 放行+warning
        # (仿真/dry-run/回放本就不碰真柜台,不误伤)。real 判定复用本类既有
        # `live_trading_allowed()`(CTP_ALLOW_LIVE_TRADING 严格 ==1 + 非占位前置地址),
        # 与下单门控同源,不引入第二套生产语义。
        if self._margin_guard is None:
            _mg_live, _mg_live_reason = self.live_trading_allowed()
            if _mg_live:
                logger.critical(
                    "CTP real 模式下 CtpMarginGuard 未装配,开仓保证金硬门槛缺席 -> "
                    "fail-closed 拒单(资金不变式 G3b)。请检查 run_hft_engine."
                    "_inject_ctp_margin_guard 是否成功注入。"
                )
                return False, (
                    "保证金门槛未装配(real 模式下 fail-closed 拒单):"
                    f"CtpMarginGuard 未注入,{_mg_live_reason or '实盘已放行'}"
                )
            logger.warning(
                "CTP 非 real 模式(%s)下 CtpMarginGuard 未装配,跳过保证金校验并放行"
                "(不碰真柜台);real 部署下同场景将 fail-closed 拒单。",
                _mg_live_reason or "未开启实盘",
            )
        else:
            try:
                nt_inst = self.cache.instrument(instrument_id) if self.cache is not None else None
                available = (getattr(self._conn, "trading_account", None) or {}).get("Available")
                dyn_rate = None
                get_rate = getattr(self._conn, "get_cached_margin_rate", None)
                if get_rate is not None:
                    dyn_rate = get_rate(symbol, side)
                    if dyn_rate is None and hasattr(self._conn, "request_margin_rate"):
                        # fire-and-forget 预热(内部吞异常、绝不抛);不 await、不占 loop 线程。
                        self._loop.run_in_executor(None, self._conn.request_margin_rate, symbol)
                # §11 #4 市价腿保证金(#495 P1-A):市价单 price=None → 用**按方向**合成的可成交价
                # (_market_price_for 已 side-aware);取不到行情返 NaN → guard _to_decimal 归 None →
                # fail-closed deny。限价单仍用 price 原值。
                mg_price = price
                if mg_price is None:
                    mg_price = self._market_price_for(symbol, side)
                # P1 修复(自愈舰队 CTP 审计 2026-06-20):mg_price 须归一化为 NT Price 对象
                # 传给 margin_guard.check → instrument.notional_value(quantity, price)。原实现
                # 市价单/反手开腿 mg_price 为 float(来自 _market_price_for / float(price)),
                # NT Cython notional_value 强类型要求 Price 对象,收到 float 抛 TypeError →
                # 被 margin_guard.py:176 except 捕获 → deny **所有市价开仓单 + 反手开腿**
                # (fail-closed 误触发,正常单也拒)。与 P0-1 quantity 归一化同根(入口统一
                # 归一化,使 NT Price | float | None 入参均支持,对齐 docstring 契约)。
                # NaN(无行情)不归一,保留 float 让 margin_guard._to_decimal 返 None →
                # 清晰 deny "非法委托价"(而非"保证金校验异常")。
                from nautilus_trader.model import Price as _NTPrice

                if mg_price is not None and not hasattr(mg_price, "as_decimal"):
                    _mg_px_float = float(mg_price)
                    if not math.isnan(_mg_px_float):
                        # 优先用 instrument 的 price_precision(对齐 nt_events._make_price);
                        # 缺失(测试 SimpleNamespace fake / 非 NT 合约)退 Price.from_str。
                        _px_prec = getattr(nt_inst, "price_precision", None)
                        if _px_prec is not None:
                            mg_price = _NTPrice(_mg_px_float, _px_prec)
                        else:
                            from my_trader_pkg.adapters.ctp.nt_events import _fmt_float

                            mg_price = _NTPrice.from_str(_fmt_float(_mg_px_float))
                # P1-B(#495)修:按 plan_offsets 拆腿,**仅对开仓腿**校验保证金。原 is_open=True 写死
                # 把平仓/减仓单也按开仓校验 → 保证金紧张时误拒降险平仓单(最需平仓时减不了仓)。
                # 纯平仓单 open_vol==0 → is_open=False → 放行;混合单只对开仓腿量校验。无账本(旧
                # stub/裸跑;生产 conn.ledger 恒为 CtpPositionLedger)→ 保守退回按开仓校验。
                # P0-1 修复(2026-06-18 DeepSeek-V4-Pro 审计 + Kimi-K2.7 复审补全):
                # mg_qty 须保留 NT Quantity 对象传给 margin_guard.check →
                # instrument.notional_value(quantity, price)。原实现 ``mg_qty = int(quantity)``
                # 把 NT Quantity 转 Python int,NT Cython notional_value 强类型要求 Quantity 对象,
                # 收到 int 抛 TypeError → 被 margin_guard.py:176 except 捕获 → deny **所有期货开仓单**
                # (fail-closed 误触发,正常单也拒)。单测盲区:test_ctp_margin_guard.py 传 _qty(1)
                # (NT Quantity)不经过 int() 转换;test_ctp_execution_margin_wiring.py 用
                # SimpleNamespace fake lambda 不抛 TypeError。
                # 复审补全:调用方 _submit_order 传 NT Quantity(order.quantity),reverse_position
                # 传 int(new_qty,L1583)——入口统一归一化为 NT Quantity,使三分支均支持
                # int | NT Quantity 入参(对齐 docstring 契约),否则 force_open 分支 mg_qty=quantity
                # 在 int 入参时仍触发原 bug(reverse_position 反手开腿被误拒)。
                from nautilus_trader.model import Quantity as _NTQuantity

                if not hasattr(quantity, "as_decimal"):
                    quantity = _NTQuantity.from_int(int(quantity))
                if force_open:
                    # 审计 INT-4:reverse 反向开腿是**强制开仓**(close 腿先平、本腿带 Open)。reverse
                    # 先发的平腿尚未成交、账本仍含旧仓 → plan_offsets 会把本开腿误判为平仓
                    # (open_vol==0)→ mg_is_open=False 跳过开仓保证金校验。force_open 时直接按
                    # **全量开仓**校验,堵住该弱化。NEG/EPG 的投影同样有此误判(各自在 guard 内
                    # 按账本「先平反向」投影),故 force_open 也透传给两者(下方 neg.check /
                    # epg.check);FatFinger(纯价/量)与 DailyLoss(整单级,不投影开平)不受
                    # 该误判影响,无需透传。
                    mg_is_open = True
                    mg_qty = quantity  # 已归一化为 NT Quantity(P0-1 修复)
                else:
                    _ledger = getattr(self._conn, "ledger", None)
                    if _ledger is not None:
                        offset_plan = _ledger.plan_offsets(symbol, exchange, side, int(quantity))
                        open_vol = sum(v for flag, v in offset_plan if flag == CTP_OFFSET_OPEN)
                        mg_is_open = open_vol > 0
                        # open_vol 来自 plan_offsets(int 累加),需转回 NT Quantity 传给 margin_guard
                        mg_qty = _NTQuantity.from_int(open_vol) if mg_is_open else quantity
                    else:
                        mg_is_open = True
                        mg_qty = quantity  # 已归一化为 NT Quantity(P0-1 修复)
                mg_res = self._margin_guard.check(
                    instrument=nt_inst,
                    side=side,
                    quantity=mg_qty,
                    price=mg_price,
                    available_cash=available,
                    margin_rate=dyn_rate,
                    is_open=mg_is_open,
                )
            except Exception as mg_exc:
                return False, f"保证金校验异常,fail-closed 拒单: {mg_exc}"
            if not mg_res.allowed:
                return False, mg_res.reason

        # 组合级净/总敞口 + 最大回撤前向校验(NEG,期货经账本多空×乘数算增量)。
        neg = getattr(self, "_net_exposure_guard", None)
        if neg is not None:
            account_id = f"CTP-{self._user_id}"
            try:
                neg_res = neg.check(
                    instrument_id=str(instrument_id),
                    side=normalize_nt_enum_name(side),
                    qty=int(quantity),
                    price=(Decimal(str(price)) if price is not None else None),
                    account_id=account_id,
                    force_open=force_open,  # INT-4 补全:反手开腿按真实 Open 终态投影
                )
            except Exception as neg_exc:
                return False, f"净敞口校验异常,fail-closed 拒单: {neg_exc}"
            if not neg_res.allowed:
                return False, neg_res.reason

        # 单标的绝对持仓上限(EnginePositionGuard,期货按账本 gross 口径,T+0 双向 check_can_open)。
        epg = getattr(self, "_engine_position_guard", None)
        if epg is not None:
            try:
                epg_res = epg.check(
                    instrument_id=str(instrument_id),
                    side=normalize_nt_enum_name(side),
                    quantity=int(quantity),
                    account_id=f"CTP-{self._user_id}",
                    force_open=force_open,  # INT-4 补全:反手开腿按真实 Open 终态投影
                    order_id=order_id,  # 方案 A(2026-08-13): 有 coid 才预扣在途
                )
            except Exception as epg_exc:
                return False, f"单标的持仓上限校验异常,fail-closed 拒单: {epg_exc}"
            if not epg_res.allowed:
                return False, epg_res.reason

        # 日内亏损硬限制逐单拒新单(DailyLoss,整单级、不拆腿)。
        dlg = getattr(self, "_daily_loss_guard", None)
        if dlg is not None:
            try:
                dl_allowed, dl_reason = dlg.check_can_trade(
                    int(quantity),
                    instrument_id=str(instrument_id),
                    side=normalize_nt_enum_name(side),
                    price=(Decimal(str(price)) if price is not None else None),
                )
            except Exception as dl_exc:
                return False, f"日内亏损校验异常,fail-closed 拒单: {dl_exc}"
            if not dl_allowed:
                return False, f"日内亏损硬限制拒单: {dl_reason}"

        return True, ""

    async def _submit_order(self, command: Any) -> None:
        order = command.order
        instrument_id = order.instrument_id
        symbol = instrument_id.symbol.value
        exchange = instrument_id.venue.value
        coid = order.client_order_id.value

        # Composer-2.5 审计 BUG-A01 (2026-06-19):B-3 急停常驻拦截补 CTP 腿。
        # emergency_stop / 日亏·回撤熔断触发 halt_trading() 后,所有新单一律 fail-closed 拒绝
        # (在"撤单+停策略"之外的纵深防御)。此前 huaxin `_submit_order_impl` / xtquant submit
        # 均已接入,唯 CTP `_submit_order` 漏接 → 急停后 CTP 期货腿仍能向柜台发新单。与
        # huaxin/xtquant **同口径**:急停只拦"策略下单热路径",不拦 Web 带外 close/reverse
        # (那是运维手动降险通道,三适配器一致不接急停)。放在去重登记之前,避免被急停拒掉的
        # coid 污染 _submitted_coids、阻断恢复后的合法重试。
        from my_trader_pkg.risk.trading_halt import is_trading_halted

        _halted, _halt_reason = is_trading_halted()
        if _halted:
            logger.warning("[B-3] CTP 下单被急停拦截: coid=%s reason=%s", coid, _halt_reason)
            self._reject_order(command, f"交易已急停(emergency_stop): {_halt_reason}")
            return

        # BUG-001 修复:client_order_id 去重,防止 ExecEngine 超时重试导致重复下单。
        # 华鑫链路在 phase05_zero_cost_validators 有 validate_client_order_id,CTP 链路此前缺失。
        _MAX_SUBMITTED_COIDS = 10000
        if coid in self._submitted_coids:
            self._reject_order(command, f"重复 client_order_id: {coid}")
            logger.warning("[BUG-001] CTP 重复提交拦截: coid=%s", coid)
            return
        self._submitted_coids[coid] = None
        if len(self._submitted_coids) > _MAX_SUBMITTED_COIDS:
            self._submitted_coids.popitem(last=False)

        allowed, reason = self.live_trading_allowed()
        if not allowed:
            # 审计 20260915 P3(coid 回滚):门控/连接/结算/守卫四类**本地**拒单不代表柜台见过
            # 该单,回滚 coid 登记 —— ExecEngine 合法重试不应被"重复 coid"拦截(对齐组单失败/
            # 全腿未发两处既有回滚;急停拒在登记之前故无需回滚)。
            self._submitted_coids.pop(coid, None)
            self._reject_order(command, reason)
            return
        if self._conn is None:
            self._submitted_coids.pop(coid, None)
            self._reject_order(command, "CTP 未连接")
            return
        confirmed, sreason = self._conn.settlement.require_confirmed(self._conn.trading_day)
        if not confirmed:
            self._submitted_coids.pop(coid, None)
            self._reject_order(command, sreason)
            return

        # §11 D #5「另一半」:FatFinger 穿涨跌停硬拒(乌龙指)—— **放在 margin/NEG 之前**。
        # 理由:它是最便宜的 sanity check;且穿涨跌停的垃圾价会让 margin 先算出天文名义
        # 金额、以误导性的「保证金不足」拒单(掩盖真因)。先验价、再验资金/敞口,对齐
        # huaxin risk_pipeline 把 validate_price 置于 Layer 0.5、FatFinger 期货半边即 CTP
        # 链路的价格校验。只调 check_price_limit(纯涨跌停维度):数量/历史窗口维度需
        # record() 积累基线 + strict_on_insufficient,期货数量基准是 §11 #6 另一块工作,
        # 贸然全量 check 会因期货无历史样本拒掉每一笔单。取价统一走 G0(全局
        # market_data_view.get_rich_quote);limit 缺失(停牌/哨兵/**CTP 富行情 provider 尚
        # 未注册进全局 view** —— 全 §11 价格线共享 blocker,详见 _wire_fat_finger_guard)→
        # check_price_limit 内部跳过、绝不 deny(故纯 CTP 节点本校验暂 no-op、待 blocker 修
        # 复自动生效)。校验异常 fail-closed 拒单(风控宁停勿漏)。未 wire(None)→ 跳过
        # (裸跑/降级容忍)。不触碰 *_ALLOW_LIVE_TRADING。
        # §11 审计 P2-17:五道逐单风控(FatFinger→margin→NEG→EPG→DailyLoss)抽出为
        # _run_pretrade_guards 复用 —— 既供本热路径,又供 Web 管控 reverse 反向开仓腿
        # (后者此前直发柜台、绕过全部逐单风控,日亏熔断后仍能反向开仓)。逐道 fail-closed
        # 语义、顺序、未注入跳过等与抽取前逐字等价(test_ctp_execution_*_wiring 守护)。
        ok, reason = self._run_pretrade_guards(
            instrument_id=instrument_id,
            side=order.side,
            quantity=order.quantity,
            price=getattr(order, "price", None),
            order_id=coid,
        )
        if not ok:
            self._submitted_coids.pop(coid, None)
            self._reject_order(command, reason)
            return

        try:
            limit_price = float(order.price) if getattr(order, "price", None) is not None else None
            reqs = build_ctp_order_requests(
                symbol=symbol,
                exchange_id=exchange,
                side=order.side,
                order_type=order.order_type,
                time_in_force=order.time_in_force,
                quantity=round(float(order.quantity)),
                client_order_id=order.client_order_id.value,
                ledger=self._conn.ledger,
                order_ref_alloc=self._conn.alloc_order_ref,
                limit_price=limit_price,
                # P1-A 修:绑 order.side,让市价单合成价**按方向**取对手价(SELL→买一,BUY→卖一);
                # 原 market_price_fn 不带 side → 市价 SELL 合成不可成交限价 + IOC → 静默不成交。
                market_price_fn=functools.partial(self._market_price_for, side=order.side),
            )
        except Exception as exc:
            # A-P1-6 修复: 组单失败时回滚去重登记, 允许 ExecEngine 合法重试
            self._submitted_coids.pop(coid, None)
            self._reject_order(command, f"组单失败: {exc}")
            return

        sent = 0
        failures: list[str] = []
        for req in reqs:
            ok, info = await self._loop.run_in_executor(None, self._conn.insert_order, req)
            if ok:
                sent += 1
            else:
                failures.append(info)

        if failures:
            if sent == 0:
                # 无任何腿发出 → 交易所无在途,REJECT 整单安全。
                # P2-A 修复(2026-06-22): 回滚去重登记,允许 ExecEngine 合法重试。
                # 对齐 L1172 build 异常分支的 pop 逻辑。
                self._submitted_coids.pop(coid, None)
                self._reject_order(command, f"ReqOrderInsert 未发出: {'; '.join(failures)}")
                return
            # ★审计 P1:已有腿真发出柜台,**绝不** REJECT 整单 —— 否则 NT 订单
            # INITIALIZED→REJECTED 后,已发腿的真实成交回 OnRtnTrade 时 NT
            # REJECTED→FILLED 非法 → 成交被 ExecEngine 静默丢弃 → 持仓/PnL 失真。
            # 已发腿的状态由回报驱动(_ensure_nt_order_accepted 会补 ACCEPTED 再 fill);
            # 未发腿造成的数量缺口留对账兜底(开平拆单原子性见设计 §11,后续增量)。
            logger.critical(
                "[M1b] 多腿报单部分发送失败(已发=%d/%d 失败=%s);未 REJECT 整单防成交丢失,"
                "缺口留对账:coid=%s",
                sent,
                len(reqs),
                failures,
                order.client_order_id.value,
            )
            return
        # NT generate_order_accepted/filled/canceled/rejected 由回报 observer 驱动
        # (on_ctp_order_report / on_ctp_trade_report,M1b 第二增量已接通)。
        logger.info(
            "[M1b] 已发 %d 笔 CTP 报单(coid=%s);NT 事件由柜台回报驱动",
            len(reqs),
            order.client_order_id.value,
        )

    async def _cancel_order(self, command: Any) -> None:
        # NT 命令路径(策略 / ExecEngine 发起的单笔撤单):薄包装,撤单核心走
        # :meth:`_cancel_resolved`(与 cancel_all_pending 共用,撤单逻辑单一权威)。
        # 失败(一笔请求都没发出)时本地发 OrderCancelRejected,否则 NT 订单卡 PENDING_CANCEL 无感。
        # P0-11 修复（2026-06-11）：补实盘门控检查（与下单口径 align，fail-closed）。
        # 旧实现仅检查 self._conn is None，dry-run 下若占位地址误设为真实前端，
        # 撤单会被真发到柜台。
        allowed, reason = self.live_trading_allowed()
        if not allowed:
            self._reject_cancel(command, reason)
            return
        if self._conn is None:
            # BUG-002 修复 (GLM-5.1 审计 2026-06-15): 断连时本地发 OrderCancelRejected,
            # 与 _submit_order 断连时发 OrderRejected 口径对齐。旧实现静默 return →
            # NT 撤单请求得不到任何事件、订单卡 PENDING_CANCEL 无感,策略永远不知撤单失败。
            self._reject_cancel(command, "CTP 未连接 (_conn is None)")
            return
        venue_order_id = getattr(command, "venue_order_id", None)
        raw_vid = venue_order_id.value if venue_order_id is not None else ""
        instrument_id = command.instrument_id
        ok, reason = await self._cancel_resolved(
            exchange_id=instrument_id.venue.value,
            symbol=instrument_id.symbol.value,
            cid=command.client_order_id.value,
            raw_vid=raw_vid,
        )
        if not ok:
            self._reject_cancel(command, reason)

    async def _cancel_resolved(
        self,
        *,
        exchange_id: str,
        symbol: str,
        cid: str,
        raw_vid: str,
    ) -> tuple[bool, str]:
        """撤单核心:sysid 解析 / 合成占位号降级 / 三层键 → ReqOrderAction。

        从 :meth:`_cancel_order`(NT 命令路径,单笔)与 :meth:`cancel_all_pending`(批量 /
        紧急停机)**共用**,撤单逻辑单一权威(避免同语义双实现,``authority_sources.md``
        硬约束 #1)。

        返回 ``(sent_ok, reason)``:``sent_ok=True`` 表示**至少一笔**撤单请求已发出(无需
        reject);``False`` 表示一笔都没发出,``reason`` 为拒因。**本方法不发 NT 事件**——
        reject 反馈由调用方按场景决定:命令路径要(发 OrderCancelRejected),批量路径不要
        (只把 reason 计入 errors 聚合)。
        """
        conn = self._conn
        if conn is None:
            return False, "连接未就绪 (_conn is None)"

        # ★审计 P2(合成占位号撤单缺陷):NT 订单的 venue_order_id 不一定是真柜台委托号,
        # 还可能是 nt_events._ensure_nt_order_accepted / emit_trade_report 在「柜台 ACCEPT /
        # 成交回报未带 OrderSysID」时合成的占位号(PENDING-{coid} / UNRESOLVED-{tradeid});
        # 它被 ExecEngine 写进订单 venue_order_id 后随撤单命令回流。若误当真 OrderSysID 填进
        # CThostFtdcInputOrderActionField.OrderSysID 发 ReqOrderAction,柜台收非法 OrderSysID
        # 必拒(OnRspOrderAction 仅 warning,策略无感)。故只信 exec_state 登记过的真实 sysid
        # (register_order_sys_id,见 connection.py);不按 "PENDING-"/"UNRESOLVED-" 前缀脆弱
        # 嗅探(占位前缀属 nt_events 实现细节,易漂移)。
        if raw_vid and conn.is_registered_order_sys_id(raw_vid):
            order_sys_id = raw_vid
        else:
            order_sys_id = ""
            if raw_vid:
                # venue_order_id 非空却非已登记委托号 = 合成占位号回流;降级走正向映射撤单。
                # 此 warning 若在生产触发,即坐实「柜台 ACCEPT 帧确可不带 OrderSysID」——
                # 合成占位号路径可达(设计待核项),应据此回填实测结论。
                logger.warning(
                    "[撤单] venue_order_id=%s 非已登记柜台委托号(疑为合成占位号),"
                    "降级走正向映射撤单 coid=%s",
                    raw_vid,
                    cid,
                )

        # 审计 20260915 P0(多腿撤单裸腿):sysid 快速路径只按 (ExchangeID, OrderSysID) 撤
        # **一根腿**。plan_offsets 拆的多腿单,NT venue_order_id 只固化首腿 sysid → 走快速
        # 路径只撤首腿,其余腿裸挂柜台且 NT 订单随即 CANCELED 失明(裸腿后续成交永久丢失,
        # 紧急停机 cancel_all_pending 同路径同病)。故:多腿单一律走正向映射逐腿撤(下方
        # 循环,部分腿失败语义齐备);sysid 快速路径仅保留给单腿单与正向映射缺失(仅剩
        # sysid 可定位)的兜底场景。
        legs = conn.resolve_order_keys_by_client(cid)
        if order_sys_id and len(legs) <= 1:
            # 有柜台委托号(OrderSysID 已落地):直接按 (ExchangeID + OrderSysID) 撤单(最可靠)。
            ok, info = await self._loop.run_in_executor(
                None,
                lambda: conn.cancel_order(
                    order_ref="",
                    exchange_id=exchange_id,
                    instrument_id=symbol,
                    order_sys_id=order_sys_id,
                ),
            )
            if not ok:
                # 撤单 Gate 0 拒绝(门控关闭等)/ ReqOrderAction rc!=0 → 请求未发出。
                return False, f"撤单请求未发出: {info}"
            return True, ""

        if not legs:
            # 确实无法定位(无 sysid 且正向映射缺失)→ 调用方据此 reject / 计 error,
            # 不发空 order_ref 的注定失败请求(修复方向 ③)。
            return False, "无法定位原单:无 OrderSysID 且正向映射缺失"
        if order_sys_id:
            logger.info(
                "[撤单] 多腿单 coid=%s legs=%d 放弃 sysid 单腿快速路径,逐腿撤防裸挂柜台",
                cid,
                len(legs),
            )
        sent = 0
        failures: list[str] = []
        for front_id, session_id, order_ref in legs:

            def _cancel_one_leg(
                fid: Any = front_id, sid: Any = session_id, oref: Any = order_ref
            ) -> tuple[bool, str]:
                # 具名闭包 + 默认参数绑定当次腿键（语义与原 lambda 等价，
                # 显式签名让执行器调度不再依赖 lambda 推断）。
                return conn.cancel_order(
                    order_ref=oref,
                    exchange_id=exchange_id,
                    instrument_id=symbol,
                    order_sys_id="",
                    front_id=fid,
                    session_id=sid,
                )

            ok, info = await self._loop.run_in_executor(None, _cancel_one_leg)
            if ok:
                sent += 1
            else:
                failures.append(info)
        if sent == 0:
            # 所有腿都未发出(门控拒绝 / rc!=0)。
            return False, f"撤单请求未发出: {'; '.join(failures)}"
        if failures:
            # 部分腿发出、部分失败:已发腿由回报驱动 NT 事件,缺口留对账(多腿撤单原子性见 §11)。
            logger.critical(
                "[撤单] 多腿部分失败(已发=%d/%d 失败=%s)coid=%s",
                sent,
                len(legs),
                failures,
                cid,
            )
        return True, ""

    async def cancel_all_pending(self) -> dict[str, Any]:
        """撤销本 CTP 账户全部未成交挂单(紧急停机撤单统一入口)。

        契约对齐华鑫 ``cancel_all_pending``(``adapters/huaxin/execution_algo.py``):返回
        ``{"canceled_count": int, "errors": list[str]}``。``canceled_count`` = **成功发出**
        撤单请求的挂单数(柜台真正撤成由 ``OnRtnOrder status=Canceled`` 回报驱动
        generate_order_canceled,与华鑫同语义)。

        - **枚举走 NT ``cache.orders_open()`` 权威源**:generate_order_accepted/canceled/
          filled FSM 事件已让 NT cache 同步,``orders_open()`` 天然只含非终态单,无需自建
          在途登记表(``conn`` 只有 append-only 报告日志 + 反查表)。
        - **必须用 :func:`is_futures` 过滤到 CTP 期货交易所**:NT cache 全节点共享,混合
          部署含华鑫 A 股单,不过滤会拿 A 股单走 CTP conn 撤单(错通道)。
        - 逐单复用 :meth:`_cancel_resolved`(继承 sysid 解析 / 合成占位号降级 / Gate0
          ``CTP_ALLOW_LIVE_TRADING`` 门控),**不**为每笔发 OrderCancelRejected
          (批量语义,只聚合 errors)。注:CTP 撤单路径只有 live-trading 闸、无速率限。
        - 有界并发 + 单单失败隔离:紧急停机要尽量多撤,一笔异常绝不中断其余。

        装配:由 ``engine_assembly.wire_emergency_stop_and_alert`` 在 NEG/DailyLoss 触发
        紧急停机时,对 ``cross_cut_clients`` 内每个 client 并发调用(CTP 经 run_hft_engine
        的 cross_cut_clients 超集纳入;huaxin/XTQUANT 走各自实现)。Web 端 cancel_all
        命令回调**已接线 CTP**(经 ``wire_execution_callbacks(cross_cut_clients, dispatcher)``
        注入 CommandDispatcher,见 run_hft_engine.py:910-917);本方法同时由紧急停机和
        Web cancel_all_orders 触发。
        """
        if self._conn is None:
            return {"canceled_count": 0, "errors": ["连接未就绪 (_conn is None)"]}
        try:
            open_orders = [o for o in self.cache.orders_open() if is_futures(o.instrument_id)]
        except Exception as exc:
            logger.exception("cancel_all_pending: 枚举 NT 挂单失败")
            return {"canceled_count": 0, "errors": [f"枚举挂单失败: {exc!r}"]}
        if not open_orders:
            return {"canceled_count": 0, "errors": []}

        try:
            from my_trader_pkg.configs import get_config

            concurrency = get_config().get_int("execution.cancel_concurrency", 50)
        except Exception:
            concurrency = 50
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        errors: list[str] = []
        sent_flags: list[bool] = []

        async def _cancel_one(order: Any) -> None:
            iid = order.instrument_id
            cid = order.client_order_id.value
            vid = getattr(order, "venue_order_id", None)
            raw_vid = vid.value if vid is not None else ""
            try:
                async with sem:
                    ok, reason = await self._cancel_resolved(
                        exchange_id=iid.venue.value,
                        symbol=iid.symbol.value,
                        cid=cid,
                        raw_vid=raw_vid,
                    )
            except Exception as exc:
                errors.append(f"{cid}: {exc!r}")
                sent_flags.append(False)
                return
            sent_flags.append(ok)
            if not ok:
                errors.append(f"{cid}: {reason}")

        await asyncio.gather(*[_cancel_one(o) for o in open_orders], return_exceptions=True)
        canceled = sum(1 for f in sent_flags if f)
        logger.critical(
            "CTP cancel_all_pending: 已发送撤单 %d 笔,失败 %d 笔(共 %d 挂单)",
            canceled,
            len(errors),
            len(open_orders),
        )
        return {"canceled_count": canceled, "errors": errors}

    # ── Web 管控 API（对齐 huaxin/xtquant 同名契约,§11 期货 follow-up 轨A·PR-2）──────
    # close_position / reverse_position / cancel_order_by_id 由
    # engine_assembly.wire_execution_callbacks 注入 CommandDispatcher,解锁 Web 端对 CTP
    # 期货持仓的平仓 / 反手 / 单笔撤单(原只覆盖华鑫/XTQUANT;CTP 经 run_hft_engine 的
    # cross_cut_clients 超集纳入)。均返 dict(契约对齐华鑫)。
    #
    # 发单走「高层直发路径」:build_ctp_order_requests(plan_offsets 据 conn.ledger 今/昨仓推
    # 开平 CombOffsetFlag)+ conn.insert_order(发送层 Gate0)。dry-run 门控
    # CTP_ALLOW_LIVE_TRADING(严格 ==1,is_live_trading_allowed)在方法入口 + conn.insert_order
    # 双层 fail-closed,不触碰 *_ALLOW_LIVE_TRADING 语义。这些单不经 NT ExecEngine 建单(Web
    # 带外直发):成交回报反查到合成 cid 时 NT cache 无单 → emit_trade_report 优雅跳过(WARN,
    # 不发 NT fill),但持仓由 conn.ledger.apply_trade 正确更新(与华鑫 close/reverse 同款带外
    # 语义)。注:margin/NEG/EPG 逐单 pre-check 在 _submit_order 的 NT 命令路径,本直发路径只过
    # Gate0 + 结算闸(平仓降险无需 margin;反手开腿增险靠 NEG 周期 check_all_limits 兜,逐单
    # pre-check 留后续增量)。

    def _marketable_limit_price(self, bare_symbol: str, order_side: str) -> float | None:
        """取可成交对手价(``SELL``→买一价 / ``BUY``→卖一价),缺则退跌停/涨停价,均无效返回 None。

        对齐 huaxin ``_close_order_price`` / xtquant ``_opposite_price``:平仓 / 反手默认以对手价
        限价单提交(限价单不变市价,但价落对手盘 → 正常盘口即时成交)。富行情走客户端自身
        :meth:`get_rich_quote`(裸码键,由 MD client ``update_quote`` 写入)。
        """
        tick = self.get_rich_quote(bare_symbol)
        if tick is None:
            return None
        if order_side == "SELL":
            px = tick.best_bid()
            if _is_nan(px):
                px = tick.lower_limit
        else:  # BUY
            px = tick.best_ask()
            if _is_nan(px):
                px = tick.upper_limit
        if _is_nan(px) or px <= 0:
            return None
        return float(px)

    def _new_web_order_id(self, prefix: str, bare_symbol: str) -> str:
        return sanitize_web_order_id(prefix, bare_symbol, int(self.clock.timestamp_ns()))

    async def _send_web_order(
        self,
        *,
        bare_symbol: str,
        exchange_id: str,
        order_side: str,
        quantity: int,
        limit_price: float,
        client_order_id: str,
        open_only: bool,
    ) -> dict[str, Any]:
        """组单(``build_ctp_order_requests``;``open_only`` 控是否走 plan_offsets 开平推导)逐腿直发。

        返回 ``{"success", "error", "qty", "price", "client_order_id", "legs"}``;``success`` =
        **至少一腿**发出(已发腿由回报驱动,部分失败缺口留对账,对齐 ``_submit_order``)。
        """
        try:
            reqs = build_ctp_order_requests(
                symbol=bare_symbol,
                exchange_id=exchange_id,
                side=order_side,
                order_type="LIMIT",
                time_in_force="DAY",
                quantity=int(quantity),
                client_order_id=client_order_id,
                ledger=self._conn.ledger,
                order_ref_alloc=self._conn.alloc_order_ref,
                limit_price=float(limit_price),
                open_only=open_only,
            )
        except Exception as exc:
            return {
                "success": False,
                "error": f"组单失败: {exc}",
                "qty": int(quantity),
                "price": float(limit_price),
                "client_order_id": client_order_id,
                "legs": 0,
                "legs_total": 0,
            }
        sent = 0
        failures: list[str] = []
        for req in reqs:
            ok, info = await self._loop.run_in_executor(None, self._conn.insert_order, req)
            if ok:
                sent += 1
            else:
                failures.append(info)
        if sent == 0:
            return {
                "success": False,
                "error": f"报单未发出: {'; '.join(failures)}",
                "qty": int(quantity),
                "price": float(limit_price),
                "client_order_id": client_order_id,
                "legs": 0,
                "legs_total": len(reqs),
            }
        if failures:
            logger.critical(
                "[Web管控] 多腿部分失败(已发=%d/%d 失败=%s)coid=%s",
                sent,
                len(reqs),
                failures,
                client_order_id,
            )
        return {
            "success": True,
            "error": None,
            "qty": int(quantity),
            "price": float(limit_price),
            "client_order_id": client_order_id,
            "legs": sent,
            "legs_total": len(reqs),
        }

    async def close_position(
        self,
        symbol: str,
        side: str,
        quantity: int | None = None,
        price: float | None = None,
    ) -> dict[str, Any]:
        """期货平仓:以反方向单平掉 ``side`` 持仓(全部或指定 ``quantity``)。

        ``side`` ∈ {``"LONG"``, ``"SHORT"``} 为**持仓方向**;平多发 SELL、平空发 BUY。
        ``quantity=None`` 平全部可平;否则夹到 ``min(请求, 可平)``(绝不超额 → 绝不开反向仓)。
        ``price=None`` 取对手价(:meth:`_marketable_limit_price`)。开平今昨 ``CombOffsetFlag`` 由
        ``plan_offsets`` 据 ``conn.ledger`` 今/昨仓推导(SHFE/INE 显式平今/平昨,默认平昨优先;
        其它交易所通用 ``Close``)。契约对齐 huaxin/xtquant ``close_position``(返 dict)。
        """
        allowed, reason = self.live_trading_allowed()
        if not allowed:
            return {"success": False, "error": reason}
        if self._conn is None:
            return {"success": False, "error": "CTP 未连接 (_conn is None)"}
        side = (side or "").upper().strip()
        if side not in ("LONG", "SHORT"):
            return {"success": False, "error": f"非法 side: {side!r}(应为 LONG/SHORT)"}
        bare, exchange = self._split_symbol_venue(symbol)
        if not bare or not exchange:
            return {
                "success": False,
                "error": f"symbol 需带交易所后缀(如 rb2410.SHFE),实得 {symbol!r}",
            }
        if price is not None and (not math.isfinite(float(price)) or float(price) <= 0):
            return {
                "success": False,
                "error": f"非法 price: {price!r}(不能为负/0/NaN/inf)",
            }
        if quantity is not None and int(quantity) < 0:
            return {"success": False, "error": f"非法 quantity: {quantity!r}(不能为负)"}

        led_side = "long" if side == "LONG" else "short"
        today, yd = self._conn.ledger.position(bare, led_side)
        avail = today + yd
        if avail <= 0:
            return {
                "success": False,
                "error": f"标的 {symbol} 无可平 {side} 持仓 (available={avail})",
            }
        requested = 0 if quantity is None else int(quantity)
        qty = avail if requested <= 0 else min(requested, avail)
        if qty <= 0:
            return {
                "success": False,
                "error": f"平仓数量计算后 <= 0 (avail={avail}, quantity={quantity})",
            }

        order_side = "SELL" if side == "LONG" else "BUY"
        if price is not None:
            limit_px = float(price)
        else:
            opp = self._marketable_limit_price(bare, order_side)
            if opp is None:
                return {"success": False, "error": f"无可用行情确定平仓限价 ({order_side})"}
            limit_px = opp

        return await self._send_web_order(
            bare_symbol=bare,
            exchange_id=exchange,
            order_side=order_side,
            quantity=qty,
            limit_price=limit_px,
            client_order_id=self._new_web_order_id("ctpclose", bare),
            open_only=False,
        )

    async def reverse_position(
        self,
        symbol: str,
        current_side: str,
        quantity: int | None = None,
        price: float | None = None,
    ) -> dict[str, Any]:
        """反手:先平 ``current_side`` 持仓,再以等额反向开新仓(forced ``Open`` 腿)。

        契约对齐 huaxin/xtquant ``reverse_position``,返 ``{success, error, close, open}``。
        平腿走 :meth:`close_position`;开腿走 :meth:`_send_web_order` 的 ``open_only=True``(强制
        ``Open`` —— 平腿尚未成交时 ``ledger`` 仍含旧仓,若开腿再走 ``plan_offsets`` 会被误推成平仓)。
        开腿量 = 平腿实际委托量(``close["qty"]`` = ``min(请求, 可平)``);平腿失败则放弃开腿。
        """
        allowed, reason = self.live_trading_allowed()
        if not allowed:
            return {
                "success": False,
                "error": reason,
                "close": {"success": False, "error": reason},
                "open": {"success": False, "error": reason},
            }

        close_result = await self.close_position(
            symbol=symbol, side=current_side, quantity=quantity, price=price
        )
        if not close_result.get("success"):
            return {
                "success": False,
                "error": f"close leg failed: {close_result.get('error')}",
                "close": close_result,
                "open": {"success": False, "error": "skipped (close failed)"},
            }

        # 审计 20260915 P2(reverse 裸敞口):平腿**部分发送**(throttle 拒腿/rc!=0)时
        # success 仍 True,但已发腿量 < 请求量 —— 开腿若按全量发,反向敞口超出反手意图。
        # 放弃开腿(缺口留对账),绝不放大敞口。
        sent_legs = int(close_result.get("legs") or 0)
        total_legs = int(close_result.get("legs_total") or sent_legs)
        if total_legs > 0 and sent_legs < total_legs:
            logger.critical(
                "[Web管控] reverse 平腿部分发送(%d/%d),放弃开腿防反向敞口错配,缺口留对账",
                sent_legs,
                total_legs,
            )
            return {
                "success": False,
                "error": f"平腿部分发送({sent_legs}/{total_legs}),放弃开腿防敞口错配",
                "close": close_result,
                "open": {"success": False, "error": "skipped (close partial send)"},
            }
        new_qty = int(close_result.get("qty") or 0)
        if new_qty <= 0:
            return {
                "success": False,
                "error": "反手开腿无有效数量",
                "close": close_result,
                "open": {"success": False, "error": "qty<=0"},
            }
        bare, exchange = self._split_symbol_venue(symbol)
        order_side = "SELL" if (current_side or "").upper().strip() == "LONG" else "BUY"
        if price is not None:
            open_px = float(price)
        else:
            opp = self._marketable_limit_price(bare, order_side)
            if opp is None:
                return {
                    "success": False,
                    "error": f"反手开腿无可用行情确定限价 ({order_side})",
                    "close": close_result,
                    "open": {"success": False, "error": "无对手价"},
                }
            open_px = opp
        # §11 审计 P2-17:反向**开仓腿**过五道逐单风控(FatFinger/margin/NEG/EPG/DailyLoss)——
        # Web reverse 此前 _send_web_order 直发柜台、绕过全部逐单风控,日亏熔断/超敞口/保证金
        # 不足时仍能反向开仓。平腿(close_position,降险)不过开仓类风控;仅本开仓腿校验。
        # deny → 不发开腿(平腿已发,缺口留对账,与 _send_web_order 部分失败同范式)。
        from nautilus_trader.model import InstrumentId, Symbol, Venue

        open_iid = InstrumentId(Symbol(bare), Venue(exchange))
        guard_ok, guard_reason = self._run_pretrade_guards(
            instrument_id=open_iid,
            side=order_side,
            quantity=new_qty,
            price=open_px,
            force_open=True,  # 审计 INT-4:强制开仓,堵 plan_offsets 把反手开腿误判平仓少算保证金
        )
        if not guard_ok:
            logger.warning(
                "[Web管控] 反手开腿被逐单风控拒绝(平腿已发,缺口留对账)inst=%s: %s",
                bare,
                guard_reason,
            )
            return {
                "success": False,
                "error": f"反手开腿被风控拒绝: {guard_reason}",
                "close": close_result,
                "open": {"success": False, "error": guard_reason},
            }
        open_result = await self._send_web_order(
            bare_symbol=bare,
            exchange_id=exchange,
            order_side=order_side,
            quantity=new_qty,
            limit_price=open_px,
            client_order_id=self._new_web_order_id("ctprev", bare),
            open_only=True,
        )
        top_success = bool(open_result.get("success"))
        return {
            "success": top_success,
            "error": None if top_success else f"open leg failed: {open_result.get('error')}",
            "close": close_result,
            "open": open_result,
        }

    async def cancel_order_by_id(self, order_id: str) -> dict[str, Any]:
        """单笔撤单(Web ``cancel_order`` 入口):按 ``order_id`` 查 NT ``cache.order``,复用
        :meth:`_cancel_resolved` 撤单核心。

        命名后缀 ``_by_id`` 区别于 NT ``LiveExecutionClient.cancel_order(command: CancelOrder)
        -> None`` 同步框架契约(对齐 huaxin)。``order_id`` = NT ``ClientOrderId`` 字符串。共享 NT
        cache 含华鑫 A 股单,故必须 ``is_futures`` 守卫:绝不把非期货单走 CTP conn 撤(错通道)。
        契约返 dict ``{success, error, order_id}``。
        """
        if self._conn is None:
            return {"success": False, "error": "CTP 未连接 (_conn is None)", "order_id": order_id}
        try:
            from nautilus_trader.model import ClientOrderId

            order = self.cache.order(ClientOrderId(order_id)) if self.cache is not None else None
        except Exception as exc:
            return {"success": False, "error": f"order_id 解析失败: {exc}", "order_id": order_id}
        if order is None:
            return {"success": False, "error": f"未找到订单 {order_id}", "order_id": order_id}
        iid = order.instrument_id
        if not is_futures(iid):
            return {
                "success": False,
                "error": f"订单 {order_id} 非 CTP 期货单(交易所 {iid.venue.value}),拒经 CTP conn 撤",
                "order_id": order_id,
            }
        vid = getattr(order, "venue_order_id", None)
        raw_vid = vid.value if vid is not None else ""
        ok, reason = await self._cancel_resolved(
            exchange_id=iid.venue.value,
            symbol=iid.symbol.value,
            cid=order.client_order_id.value,
            raw_vid=raw_vid,
        )
        return {"success": ok, "error": None if ok else reason, "order_id": order_id}

    async def _modify_order(self, command: Any) -> None:
        # CTP 无原生改单(无 ReqOrderModify)。NT 命令契约要求**必有终态回执**:发
        # OrderModifyRejected(对齐 xtquant._modify_order / huaxin),否则策略发 ModifyOrder
        # 后收不到任何回执、NT 订单卡原态、永远不知改单被拒(静默吞没——本适配器此前唯一
        # 只 log 不发事件者)。完整 cancel+replace(撤原单→等确认→重报)是后续增量;此处
        # 先消除契约违反,明确告知策略请撤单重报(撤后重报会丢队列优先级)。
        ts_event = self.clock.timestamp_ns()
        _order = self.cache.order(command.client_order_id)
        if _order is None:
            raise RuntimeError(f"改单拒绝无法定位 NT 订单: {command.client_order_id}")
        self.generate_order_modify_rejected(
            _order,
            command.venue_order_id,
            "CTP 不支持原生改单(请撤单重报)",
            ts_event,
        )

    # ── 柜台回报 → NT 事件(observer 回调,在 loop 线程执行) ──────
    # CtpTraderConnection 收到 SPI 回报、落账本/反查后,经 _notify_observer 回调本组
    # 方法(已在 NT loop 线程,见 _connect 把 conn._loop 设为本 client 的 loop)。
    def on_ctp_order_report(self, report: Any) -> None:
        """``OnRtnOrder`` → generate_order_accepted/canceled/rejected。"""
        nt_events.emit_order_report(self, report)
        # 方案 A(2026-08-13): 终态显式 release + mark_order_active, 补上 CTP 期货 reserve
        # 生命周期的完整闭环。ACCEPT → 标记活动单(防 _expire_pending 的 TTL 兜底误清已挂单
        # 预扣);CANCEL/REJECT → 显式 release 预扣(撤/拒后立即归还额度, 不再等 TTL 60s,
        # 避免超时窗口内对该单在途量偏严误拒后续开仓)。IGNORE(中间态/AllTraded)→ 不动,
        # 成交递减由 on_ctp_trade_report 的 on_trade 钩子处理。
        # best-effort: cache 反查失败 / 任意异常都跳过, 由 _expire_pending TTL 兜底
        # (绝不波及报单回报主链)。
        _epg = getattr(self, "_engine_position_guard", None)
        if _epg is None:
            return
        _cid = getattr(report, "client_order_id", "") or ""
        if not _cid:
            return
        _cache = getattr(self, "_cache", None)
        _nt_order = None
        try:
            if _cache is not None:
                from nautilus_trader.model import ClientOrderId

                _nt_order = _cache.order(ClientOrderId(_cid))
        except Exception:
            # best-effort: 反查异常必须留痕（与内层 EPG 异常日志对齐，不静默），
            # 仍由 _expire_pending TTL 兜底（绝不波及报单回报主链）。
            logger.warning(
                "CTP on_ctp_order_report: cache 反查失败(非致命, TTL 兜底): cid=%s",
                _cid,
                exc_info=True,
            )
            _nt_order = None
        if _nt_order is None:
            return
        try:
            _action = classify_ctp_order_report(
                getattr(report, "order_status", "") or "",
                getattr(report, "order_submit_status", "") or "",
                status_msg=getattr(report, "status_msg", "") or "",
            )
            _iid = str(_nt_order.instrument_id)
            if _action == NT_ACTION_ACCEPT:
                _epg.mark_order_active(_iid, _cid)
            elif _action in (NT_ACTION_CANCEL, NT_ACTION_REJECT):
                _epg.release(_iid, _cid)
        except Exception:
            logger.exception(
                "CTP on_ctp_order_report: EPG 终态 release/mark_order_active 失败(非致命, TTL 兜底)"
            )

    def on_ctp_trade_report(self, report: Any, realized: Any = None) -> None:
        """``OnRtnTrade`` → generate_order_filled(含补 ACCEPTED + 去重)。

        ``realized``(§11 D2):``CtpPositionLedger.apply_trade`` 返回的本笔已实现盈亏
        增量(原始价差口径,**不含乘数**;开仓为 0)。由 ``connection.handle_trade_report``
        透传;乘乘数后喂 ``DailyLossGuard``(决策 4)。默认 ``None`` 保持既有/测试调用兼容。
        """
        # §11 审计 P2-4:本笔手续费算**一次**(CommissionManager 唯一权威源,按交易所最低费用),
        # 同时喂 NT fill 的 commission(替旧硬编码 0)与 DailyLoss 日内亏损(开/平腿都付费)。
        commission_cny = self._estimate_ctp_commission(report)
        # 自愈舰队 CTP 审计 P2-1:隔离 emit_trade_report,确保下游 _feed_daily_loss /
        # _publish_ledger_position 不被 NT 事件构造异常逃逸跳过。
        # ``nt_events.emit_trade_report`` 内部 L159-172 的 NT 构造(ClientOrderId/
        # VenueOrderId/_safe_trade_id/_make_quantity/_make_price)在 ``_emit_nt_event_safely``
        # 的 DLQ 保护**之外**,可能抛异常(如 _make_price 对非法价格字段抛 ValueError)。
        # 若不隔离:异常逃逸 → ``_feed_daily_loss_futures_realized`` 被跳过 → 日内亏损漏算
        # → 可能误判 breach/漏触急停;``_publish_ledger_position`` 也被跳过(web 持仓不更新)。
        # 对比:``_estimate_ctp_commission`` 已有 try/except 退 0;此处对齐隔离哲学。
        # NT 事件丢失是 best-effort(NT 侧有 DLQ/重放兜底),日内亏损漏算是资金安全洞。
        try:
            nt_events.emit_trade_report(self, report, commission_cny=commission_cny)
        except Exception:
            logger.exception(
                "CTP on_ctp_trade_report: nt_events.emit_trade_report 异常(NT 事件可能丢失,"
                "继续喂 DailyLoss/持仓以避免日内亏损漏算) trade_id=%s",
                getattr(report, "trade_id", ""),
            )
        self._feed_daily_loss_futures_realized(report, realized, commission_cny=commission_cny)
        # 审计 20260915 P2(资金快照日内陈旧):成交后保证金/可用资金已变,后台节流刷新柜台
        # Available(conn.trading_account 的唯一写入源,margin 守卫日内全靠它)。fire-and-forget
        # 绝不阻塞成交主链;失败仅 warning(沿用旧快照,柜台资金校验兜底)。
        self._refresh_trading_account_bg()
        # web 持仓展示(账本驱动):账本已由 connection.handle_trade_report 的 apply_trade
        # 更新(含 Web 手动平/反手带外单),此处按更新后的账本逐 side 重发本合约持仓,使 web
        # 即时反映真实持仓。best-effort:发布异常绝不波及成交→NT 事件 / DailyLoss 主链。
        self._publish_ledger_position(
            getattr(report, "instrument_id", "") or "",
            getattr(report, "exchange_id", "") or "",
        )
        # 方案 A(2026-08-13): 成交递减 EPG 在途预扣(否则 pending 直到 TTL 才清, 造成 ~60s 偏严误拒)。
        # best-effort: cache 反查失败 / 任意异常都跳过, 由 _expire_pending TTL 兜底(绝不波及成交主链)。
        _epg = getattr(self, "_engine_position_guard", None)
        if _epg is not None:
            _cid = getattr(report, "client_order_id", "") or ""
            if _cid:
                _cache = getattr(self, "_cache", None)
                _nt_order = None
                try:
                    if _cache is not None:
                        from nautilus_trader.model import ClientOrderId

                        _nt_order = _cache.order(ClientOrderId(_cid))
                except Exception:
                    # best-effort: 反查异常必须留痕（与内层 EPG 异常日志对齐，不静默），
                    # 仍由 _expire_pending TTL 兜底（绝不波及成交主链）。
                    logger.warning(
                        "CTP on_ctp_trade_report: cache 反查失败(非致命, TTL 兜底): cid=%s",
                        _cid,
                        exc_info=True,
                    )
                    _nt_order = None
                if _nt_order is not None:
                    try:
                        _epg.on_trade(
                            str(_nt_order.instrument_id),
                            normalize_nt_enum_name(_nt_order.side),
                            int(getattr(report, "volume", 0) or 0),
                            getattr(report, "price", None),
                            0,
                            str(getattr(report, "trade_id", "") or ""),
                            _cid,
                        )
                    except Exception:
                        logger.exception(
                            "CTP on_ctp_trade_report: EPG 在途预扣递减失败(非致命, TTL 兜底)"
                        )

    _split_symbol_venue = staticmethod(split_symbol_venue)
    _estimate_ctp_commission = estimate_ctp_commission

    _ACCT_REFRESH_MIN_INTERVAL_S = 30.0

    def _refresh_trading_account_bg(self) -> None:
        """成交回报后节流触发柜台资金快照后台刷新(fire-and-forget,绝不阻塞成交主链)。

        审计 20260915 P2:trading_account 原本只在首连/重连重同步时查询,盘中开平后的
        保证金变动不刷新 → margin 守卫对第 2..N 笔单系统性偏松(柜台资金校验兜底,但本地
        闸失效)。此处按 30s 节流后台重查,失败仅 warning。
        """
        conn = self._conn
        if conn is None or self._loop is None:
            return
        now = time.monotonic()
        if now - self._acct_refresh_last < self._ACCT_REFRESH_MIN_INTERVAL_S:
            return
        self._acct_refresh_last = now

        def _do_refresh() -> None:
            try:
                conn.query_trading_account(5.0)
            except Exception:
                logger.warning(
                    "CTP 资金快照后台刷新失败(非致命,沿用旧快照,柜台资金校验兜底)",
                    exc_info=True,
                )

        # loop 已关(停机窗口)时 run_in_executor 抛 RuntimeError —— 吞掉,刷新本就是 best-effort。
        with contextlib.suppress(RuntimeError):
            self._loop.run_in_executor(None, _do_refresh)

    def _feed_daily_loss_futures_realized(
        self, report: Any, realized: Any, commission_cny: float = 0.0
    ) -> None:
        """把期货已实现盈亏(× 乘数)**减手续费**后喂 ``DailyLossGuard``(§11 D2 决策 4 + 审计 P2-4)。"""
        dlg = self._daily_loss_guard
        if dlg is None:
            return
        net = compute_futures_net_realized(
            realized=realized,
            instrument_id=getattr(report, "instrument_id", ""),
            exchange_id=getattr(report, "exchange_id", ""),
            commission_cny=commission_cny,
            cache=getattr(self, "_cache", None),
            get_multiplier_fn=get_multiplier,
        )
        if net != 0:
            dlg.add_futures_realized(net)

    # ── web 持仓展示(账本驱动,§web 持仓)──────────────────────────
    def _mark_price_for_unrealized(self, bare_symbol: str) -> float | None:
        """取算未实现盈亏的 mark 价:富行情 ``last_price`` 优先,缺则买一/卖一中值,均无效 None。

        纯 best-effort 展示用(缺价 → unrealized 记 0,不假 breach);不走下单对手价口径。
        """
        try:
            tick = self.get_rich_quote(bare_symbol)
        except Exception:
            return None
        if tick is None:
            return None
        last = getattr(tick, "last_price", None)
        if last is not None and not _is_nan(float(last)) and float(last) > 0:
            return float(last)
        bids = getattr(tick, "bid_price", None) or []
        asks = getattr(tick, "ask_price", None) or []
        if bids and asks:
            b, a = float(bids[0]), float(asks[0])
            if not _is_nan(b) and not _is_nan(a) and b > 0 and a > 0:
                return (b + a) / 2.0
        return None

    def _publish_ledger_position(self, bare_symbol: str, exchange_id: str) -> None:
        """把账本里某合约的**多 / 空两侧**持仓按 wire schema 发往 web(账本驱动)。

        Web 持仓展示对 CTP 期货改由本路径驱动(NT 原生 PositionEvent 路径已在
        ``nt_position_event_to_wire`` 对 CTP 账户抑制,避免两源竞写):

        - 逐 side(LONG/SHORT)各发一行,``quantity`` = 该侧今+昨,附 ``today_qty`` /
          ``yesterday_qty``(单源 ``CtpPositionLedger``,与 ``position_today_yd`` 同口径);
        - **两侧都发**:某侧归零时发 ``quantity=0`` —— 前端 DataStore 按
          ``instrument_id_side`` 键、``quantity==0`` 即 pop 清行(web_monitor/schemas.
          ``update_position``),故平光一侧必须发 0 才能让 web 抹掉该行;
        - ``unrealized_pnl`` 逐侧 best-effort(账本 ``unrealized_side`` × G0 乘数 × mark 价,
          任一取不到 → 0,**绝不**阻断发布);``avg_entry_price`` / ``realized_pnl`` /
          ``margin_used`` 暂 0(逐仓 realized 账本不累计,展示精度同 PositionFeed 路径,留后续)。

        best-effort:``cb`` 未注入 / ``conn`` 未就绪 / 任意异常都**绝不**波及成交→账本主链。
        """
        cb = self._position_publish_cb
        conn = self._conn
        if cb is None or conn is None:
            return
        ledger = getattr(conn, "ledger", None)
        if ledger is None or not bare_symbol:
            return
        # venue 优先取**账本记录**的交易所(load_snapshot/apply_trade 喂入,不依赖 NT cache):
        # 成交路径与快照路径都经此取**同一**交易所 → 发往 web 的 instrument_id 一致,杜绝
        # 「裸码行 + 全 id 行」并存。账本未记录时回退入参 hint(成交回报的 exchange_id)。
        exchange = ""
        try:
            exchange = ledger.exchange_of(bare_symbol) or (exchange_id or "")
        except Exception:
            exchange = exchange_id or ""
        full_id = f"{bare_symbol}.{exchange}" if exchange else bare_symbol
        account_id = f"CTP-{self._user_id}"
        ts = int(self.clock.timestamp_ns())
        # 逐侧未实现 best-effort 的共用 mark 价 + 乘数(取不到 → 不算 unrealized,记 0)
        price = self._mark_price_for_unrealized(bare_symbol)
        mult: float | None = None
        if price is not None:
            try:
                mult = get_multiplier(full_id, cache=getattr(self, "_cache", None))
            except Exception:
                mult = None
        for wire_side, led_side in (("LONG", "long"), ("SHORT", "short")):
            try:
                today, yd = ledger.position(bare_symbol, led_side)
            except Exception:
                logger.debug(
                    "账本持仓读取失败跳过该侧: symbol=%r side=%r",
                    bare_symbol,
                    led_side,
                    exc_info=True,
                )
                continue
            qty = int(today) + int(yd)
            upnl = 0.0
            if price is not None and mult is not None and qty > 0:
                try:
                    upnl = float(ledger.unrealized_side(bare_symbol, led_side, price, mult))
                except Exception:
                    upnl = 0.0
            try:
                cb(
                    {
                        "instrument_id": full_id,
                        "side": wire_side,
                        "quantity": qty,
                        "avg_entry_price": 0.0,
                        "unrealized_pnl": upnl,
                        "realized_pnl": 0.0,
                        "margin_used": 0.0,
                        "today_qty": int(today),
                        "yesterday_qty": int(yd),
                        "timestamp_ns": ts,
                        "account_id": account_id,
                    }
                )
            except Exception:
                logger.exception(
                    "CTP 账本驱动持仓发布失败 inst=%s side=%s(非致命)", full_id, wire_side
                )

    def on_ctp_order_insert_error(
        self, order_ref: str, err_id: int, err_msg: str, source: str = CTP_INSERT_ERR_SRC_UNKNOWN
    ) -> None:
        """``OnRspOrderInsert``(请求级)/ ``OnErrRtnOrderInsert``(交易所级)→ generate_order_rejected。

        ``source`` 标注录入错误来源(§14 #6),带默认值。**必须保留此形参**:connection
        的 ``_notify_observer`` 会把 source 作第 4 位置实参传入,缺形参则 TypeError 被
        connection 异常隔离静默吞 → 拒单事件丢失、订单卡 INITIALIZED(真实资金风险)。
        """
        nt_events.emit_order_insert_error(self, order_ref, err_id, err_msg, source)

    def on_ctp_cancel_reject(
        self,
        order_sys_id: str,
        front_id: int,
        session_id: int,
        order_ref: str,
        err_id: int,
        err_msg: str,
    ) -> None:
        """``OnRspOrderAction`` / ``OnErrRtnOrderAction`` → generate_order_cancel_rejected。"""
        nt_events.emit_cancel_reject(
            self, order_sys_id, front_id, session_id, order_ref, err_id, err_msg
        )

    # ── 辅助 ────────────────────────────────────────────────────
    def _market_price_for(self, symbol: str, side: object) -> float:
        """市价合成取价(**按方向**取可成交对手价):委托权威 side-aware
        :meth:`_marketable_limit_price`(SELL→买一/跌停,BUY→卖一/涨停),把 ``None`` 归一为
        ``NaN`` 以契合 ``build_ctp_order_requests`` 的 isnan 校验 + MarginGuard 的 fail-closed。

        修复 P1-A:原实现不接 ``side``、对所有方向恒取 ``best_ask``(卖一价),致**市价 SELL**
        合成出高于买一的限价 + IOC → 挂卖一档不吃单 → 立即撤 → **静默不成交**(止损/平多/开空
        失效)。``side`` 归一(``normalize_nt_enum_name``)兼容 NT ``OrderSide`` 枚举与字符串
        —— 否则 ``OrderSide.SELL == "SELL"`` 为 False 会让 ``_marketable_limit_price`` 误走 BUY 分支。
        """
        px = self._marketable_limit_price(symbol, normalize_nt_enum_name(side))
        return float("nan") if px is None else px

    def _reject_order(self, command: Any, reason: str) -> None:
        logger.warning("CtpExecutionClient 拒单 coid=%s: %s", command.order.client_order_id, reason)
        # 方案 A(2026-08-13): 本地拒单(守卫拒/组单失败/ReqOrderInsert 未发出)显式 release
        # 在途预扣。EPG reserve 发生在 DailyLoss 之前, 后续守卫拒单/组单异常/发单失败时订单
        # 未达柜台(终态回报不会来), 若不 release → 预扣残留直到 TTL 60s, 期间同向开仓被偏严
        # 误拒。release 幂等(未预留的 coid pop 是 no-op); 已发腿的终态由 on_ctp_order_report
        # 的 CANCEL/REJECT 分支 release。best-effort: 异常仅告警, 由 TTL 兜底(绝不波及拒单主链)。
        _epg = getattr(self, "_engine_position_guard", None)
        if _epg is not None:
            _coid = getattr(command.order, "client_order_id", None)
            _iid = getattr(command.order, "instrument_id", None)
            if _coid is not None and _iid is not None:
                try:
                    _epg.release(str(_iid), getattr(_coid, "value", None) or str(_coid))
                except Exception:
                    logger.exception("CTP _reject_order: EPG 在途预扣释放失败(非致命, TTL 兜底)")
        # rc7: generate_order_rejected 新签名 (order, reason, ts_event, due_post_only)；不再吞异常
        self.generate_order_rejected(
            command.order,
            reason,
            self.clock.timestamp_ns(),
            False,
        )

    def _reject_cancel(self, command: Any, reason: str) -> None:
        """本地发 ``OrderCancelRejected``:确实无法在柜台定位原单时给策略明确反馈。

        无 OrderSysID 的 INITIALIZED 单本就没有 venue_order_id;NT 的 OrderCancelRejected
        对未处于 PENDING_CANCEL 的单是纯通知不改状态,合成一个定长哨兵 venue_order_id 即可
        (避免超 36 字符触发 NT identifier abort)。
        """
        from nautilus_trader.model import VenueOrderId

        logger.warning("CtpExecutionClient 撤单拒绝 coid=%s: %s", command.client_order_id, reason)
        void = getattr(command, "venue_order_id", None) or VenueOrderId("CTP-CANCEL-REJECTED")
        _order = self.cache.order(command.client_order_id)
        if _order is None:
            raise RuntimeError(f"撤单拒绝无法定位 NT 订单: {command.client_order_id}")
        # rc7: generate_order_cancel_rejected(order, venue_order_id, reason, ts_event)；不吞异常
        self.generate_order_cancel_rejected(
            _order,
            void,
            reason,
            self.clock.timestamp_ns(),
        )

    def live_trading_allowed(self) -> tuple[bool, str]:
        return is_live_trading_allowed(front_address=self._front_address)


__all__ = ["HAS_NAUTILUS", "CtpExecutionClient"]
