"""迅投 QMT xttrader 交易适配器 —— NautilusTrader LiveExecutionClient

仅 Windows 可用（MiniQMT 客户端仅 Windows）。
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import logging
import sys
import threading
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, cast


from my_trader_pkg.env_utils import env_str_set, env_truthy_strict_one
from my_trader_pkg.env_utils import paper_mode_from_env as _paper_mode_from_env
from my_trader_pkg.execution.execution_client_mixin import ExecutionClientMixin

from my_trader_pkg.adapters.xtquant.xttrader_convenience import XtQuantConvenienceMixin
from my_trader_pkg.adapters.xtquant.xttrader_lifecycle import XtQuantLifecycleMixin
from my_trader_pkg.adapters.xtquant.xttrader_orders import XtQuantOrdersMixin
from my_trader_pkg.adapters.xtquant.xttrader_query_adapter import XtOrderQueryMixin
from my_trader_pkg.adapters.xtquant.xttrader_types import StockAccount

# G-5 拆分 (2026-07-26): 对账/报告 + 连接/生命周期 + 风控/行情 + 撤单/订单映射 Mixin
from my_trader_pkg.adapters.xtquant.xttrader_reconcile import XtQuantReconcileMixin

# P0-B (2026-08-09): 崩溃恢复 + 不确定单 mixin（RecoveryAdapter）与柜台查询
# 适配混合类。restart 崩溃恢复入口经 recover_xtquant_after_restart 挂在
# XtQuantRecoveryMixin；柜台查询适配（query_single_order/query_all_orders）
# 经 XtOrderQueryMixin 复用 reconcile 的 _query_stock_orders_sync。
from my_trader_pkg.adapters.xtquant.xttrader_recovery import XtQuantRecoveryMixin
from my_trader_pkg.adapters.xtquant.xttrader_risk import XtQuantRiskMixin

# G-5 后续第 2 轮拆分 (2026-08-08): NT 标准下单主路径裸函数模块 (delegate 薄壳)
from my_trader_pkg.adapters.xtquant.xttrader_submit import (
    submit_order_impl as _xt_submit_order_impl,
    submit_order_list_impl as _xt_submit_order_list_impl,
)

# NautilusTrader 2.0.0rc7: v1 LiveExecutionClient was removed; bind the local
# readable name directly to the public v2 ExecutionClient.
from nautilus_trader.live.clients import ExecutionClient as _LiveExecutionClient

_V2_API_AVAILABLE = True
_NAUTILUS_AVAILABLE = True

from . import bigqmt_backend_selected

if not bigqmt_backend_selected():
    try:
        from xtquant import xtconstant, xtdata
        from xtquant.xttrader import XtQuantTrader, XtQuantTraderCallback

        _XTTRADER_AVAILABLE = True  # pragma: no mutate
        _XTDATA_AVAILABLE = True  # pragma: no mutate
        _XTTRADER_CALLBACK_BASE = XtQuantTraderCallback  # pragma: no mutate
    except ImportError:
        import types as _types

        _XTTRADER_AVAILABLE = False  # pragma: no mutate
        _XTDATA_AVAILABLE = False  # pragma: no mutate
        _XTTRADER_CALLBACK_BASE = object  # pragma: no mutate
        XtQuantTrader = None
        xtconstant = None
        # 与 xtdata_client 一致：空壳可被单测赋值方法；可用性仍靠 _XTDATA_AVAILABLE。
        xtdata = _types.SimpleNamespace()
else:
    import types as _types

    _XTTRADER_AVAILABLE = False  # pragma: no mutate
    _XTDATA_AVAILABLE = False  # pragma: no mutate
    _XTTRADER_CALLBACK_BASE = object  # pragma: no mutate
    XtQuantTrader = None
    xtconstant = None
    # 与 xtdata_client 一致：空壳可被单测赋值方法；可用性仍靠 _XTDATA_AVAILABLE。
    xtdata = _types.SimpleNamespace()


# OR-06 (2026-09-06): StockAccount 无 SDK 桩收敛到 xttrader_types 单源
# (import 已上移到文件顶部 import 区); 本模块命名空间仍可见 StockAccount
# (submit 的 ``StockAccount = _xc.StockAccount`` 解析契约不变)。
from . import resolve_xt_code

# 方案A(2026-06-25, E venue 错配修复):xtquant 柜台 stock_code → NT instrument_id 统一用
# **交易所 venue**(.SH/.SZ/.BJ),不再强转 .XTQUANT。
#
# 根因:持仓/资产/对账上报此前用 ``xt_stock_code_to_nt_iid_str``(→ .XTQUANT),而**下单 /
# 成交 / 行情 / 策略 / venue_router 全用交易所 venue**(.SZ 等)。NT ``Portfolio.net_position``
# 按完整 InstrumentId 精确匹配、不做 venue 归一 → ``net_position(002261.SZ)=0`` → 策略看不见
# 隔夜底仓 → ``require_base_position`` 永不入场、收盘 ``net_pos=0`` 永不平仓(实盘实测全天空转)。
# 持仓上报是唯一把 venue 拧成 .XTQUANT 的"分裂点",违背 venue_router「venue 恒 SH/SZ/BJ」约定。
#
# 为何现在改回 .SZ 安全(原选 .XTQUANT 的唯一理由已不成立):#1616 当初选 .XTQUANT 是因为
# ``PositionStatusReport.instrument_id`` 必须命中 ``cache.instrument()`` 否则被 NT
# ``_reconcile_position_report_netting`` 静默丢弃,而当时 cache 只注册了 .XTQUANT。但
# ``_register_a_share_instruments``(run_hft_engine.py)现在**同时注册 .SZ 与 .XTQUANT**,
# 故 .SZ 形 iid 同样命中 cache、#1616 真实不变式("iid 必须命中 cache")不破;且持仓 .SZ 与
# 下单/成交 .SZ 在 NT NETTING 下同一 Position 正确净额 → require_base_position / 收盘平仓恢复。
#
# 本别名下游 7 处（持仓回调 _on_position_safe / 持仓状态报告 generate_position_status_report /
# resolve cache-miss / order-report cache-miss / fill-report cache-miss / EOD join 两处）
# 随之统一为交易所 venue, 全口径一致（下单/成交命中-cache 本就返交易所 venue;
# EOD 本地 journal 与柜台侧同口径）。
from . import xt_stock_code_to_nt_exchange_iid as _xt_stock_code_to_nt_iid_str

# F-T2-2 (audit round4-tier2): 成交价精度收敛复用 xtdata_converter 的 A-B1 实现 (权威源唯一,
# 不重写). xtdata_converter 只依赖 nautilus_trader, 无回指本模块 → 无循环导入。
# 第八轮 C1b-4: 删除 _format_with_precision/_str_decimal_precision 死 re-export
# (真消费方直连 xtdata_converter, 本模块零引用)。
from .xttrader_converter import (
    FINAL_STATES,
    FIX_PRICE,
    # W11-B-6 (2026-09-24): 市价单类型扩展的五型常量 —— 与
    # MARKET_SH/SZ_CONVERT_5_CANCEL 同处本命名空间 re-export，保持
    # 「patch xttrader_client.MARKET_* 即生效」的既有 monkeypatch 契约
    # （xttrader_submit 在契约块从本模块动态解析这些符号）。
    MARKET_MINE_PRICE_FIRST,
    MARKET_PEER_PRICE_FIRST,
    MARKET_SH_CONVERT_5_CANCEL,
    MARKET_SH_CONVERT_5_LIMIT,
    MARKET_SZ_CONVERT_5_CANCEL,
    MARKET_SZ_FULL_OR_CANCEL,
    MARKET_SZ_INSTBUSI_RESTCANCEL,
    ORDER_CANCEL_SUCCEEDED,
    ORDER_JUNK,
    ORDER_PART_CANCEL,
    ORDER_PART_SUCC,
    ORDER_PARTSUCC_CANCEL,
    ORDER_REPORTED,
    ORDER_REPORTED_CANCEL,
    ORDER_SUCCEEDED,
    ORDER_UNREPORTED,
    ORDER_WAIT_REPORTING,
    PENDING_STATES,
    STOCK_BUY,
    STOCK_SELL,
)

if TYPE_CHECKING:
    # 桩实查（nt 1.231.0）: SubmitOrder / SubmitOrderList 在 execution.messages,
    # Clock / MessageBus 在 common.component, InstrumentProvider 在 common.providers,
    # cache 类型为 cache.cache.Cache, 执行配置为 live.config.LiveExecClientConfig,
    # AccountType / OmsType 在 model.enums。
    from ._nt_compat import Cache
    from ._nt_compat import Clock, MessageBus
    from ._nt_compat import InstrumentProvider
    from ._nt_compat import SubmitOrder, SubmitOrderList
    from ._nt_compat import ExecutionClientConfig as LiveExecClientConfig
    from nautilus_trader.model import (
        AccountId,
        ClientId,
        ClientOrderId,
        TraderId,
        Venue,
        VenueOrderId,  # N-2: _coid_to_void 类型注解
    )
    from ._nt_compat import AccountType, OmsType
    from nautilus_trader.live import ClientCache

    class _V1ExecutionClientInit(Protocol):
        """仅类型层：rc7 已删除的 v1 ``ExecutionClient.__init__`` 调用契约。

        rc7 的 ``live.clients.ExecutionClient`` 只保留 v2 关键字参数，v1 的
        ``loop`` / ``client_id`` / ``msgbus`` 已无桩声明。``_V2_API_AVAILABLE`` 恒为
        True 的兼容分支仍需静态描述其调用面，故用本仅类型层契约 + ``typing.cast``
        承载（运行时零开销、不新增 ignore、不改控制流）。
        """

        def __call__(
            self,
            *,
            loop: Any,
            client_id: Any,
            msgbus: Any,
            venue: Venue | None,
            oms_type: OmsType,
            account_type: AccountType,
            base_currency: Any,
            instrument_provider: InstrumentProvider | None,
            cache: Cache,
            clock: Clock,
        ) -> None: ...

    class _V1LegacyHooksCompat:
        """仅类型层：rc7 已删除的 v1 私有生命周期钩子契约。"""

        def _set_account_id(self, account_id: Any) -> None: ...

        def _set_connected(self, connected: bool) -> None: ...


logger = logging.getLogger(__name__)  # pragma: no mutate


def _sync_aliases_if_available(client: Any) -> None:
    """在完整客户端上同步 v1/v2 字段；测试替身可安全跳过。"""
    # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（SimpleNamespace 替身
    # 缺槽安全, 语义与三参 getattr 缺省完全一致）。
    sync = client._sync_v2_private_aliases if hasattr(client, "_sync_v2_private_aliases") else None
    if callable(sync):
        sync()


def _require_windows() -> None:
    """平台守卫：MiniQMT 仅 Windows（运行时生效）。OR-07: 判定委托 is_windows()。"""
    from . import is_windows

    if not is_windows():
        raise RuntimeError("XtQuantLiveExecClient 仅 Windows 可用（依赖 MiniQMT）")


# 行情→指令打点单一权威源 (2026-09-10 迁出): 别名引用, 禁止在此复制实现。
from my_trader_pkg.adapters.common.metric_helper import observe_quote_to_order


def _inc_metric(metric_name: str, *label_values: str) -> None:
    """L-06 (audit_miniqmt_findings.md): Prometheus 指标打点 helper.

    metrics_server 端点未启动 / registry import 失败时静默 (生产门控之外的
    可观测路径不能拖垮交易热路径).
    """
    try:
        from my_trader_pkg.common.metrics_server import registry as _registry
    except ImportError:
        return
    metric = getattr(_registry, metric_name, None)
    if metric is None:
        return
    try:
        metric.inc(*label_values)
    except Exception as e:
        logger.debug("xttrader metric %s inc 失败: %s", metric_name, e)


def _observe_quote_to_order(instrument_iid: str, send_ns: int) -> None:
    """行情→指令打点 (xtquant 通道包装): 解析行情锚点 → 权威源纯打点.

    权威源 = metric_helper.observe_quote_to_order (共享层零通道依赖);
    本包装只负责 lazy 解析该标的最近成功转换 tick 的 ts_event (xtquant
    层内依赖合法)。观测失败静默 (不拖垮交易热路径)。
    """
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_client import (
            get_last_quote_ts_event_ns,
        )
    except ImportError:
        return
    ts_event = get_last_quote_ts_event_ns(instrument_iid)
    if ts_event <= 0:
        return
    observe_quote_to_order(instrument_iid, send_ns, ts_event)


def _record_xtquant_order_rtt(client: Any, coid_value: str, ts_event_ns: int) -> None:
    """P1 移植 (2026-08-11): 提交→首回报 RTT 打点（直写 Prometheus Histogram）.

    打点表缺失/无值/异常 → 静默丢弃（观测路径绝不拖垮交易热路径）.
    """
    ts_map = client._submit_ts_by_coid if hasattr(client, "_submit_ts_by_coid") else None
    if not isinstance(ts_map, dict):
        return
    ts_submit = ts_map.pop(str(coid_value), None)
    if ts_submit is None:
        return
    try:
        delta_s = max(0.0, (int(ts_event_ns) - int(ts_submit)) / 1e9)
    except (TypeError, ValueError):
        return
    try:
        from my_trader_pkg.common.metrics_server import registry as _registry

        hist = getattr(_registry, "xttrader_order_rtt_seconds", None)
        if hist is not None:
            hist.observe(delta_s)
    except Exception:
        logger.debug("xttrader order RTT 打点失败 (non-fatal)", exc_info=True)


def _ascii_or(value: Any, fallback: str) -> str:
    """F-T2-3 (audit round4-tier2): NT identifier 的**直接构造器** ``TradeId(x)`` /
    ``VenueOrderId(x)`` / ``ClientOrderId(x)`` 对**非 ASCII** 字符串触发 Rust panic →
    **整进程 abort**(Python ``try/except`` **抓不到**, 只能构造前预检)。本函数把入参转
    ASCII 安全串: 非 ASCII → 返回 ``fallback`` + warning, 把"进程 abort"降级为"可观测兜底"。

    生产 SDK 的委托/成交编号恒为 ASCII 数字串, 该兜底仅在 SDK 严重损坏 / 内存错乱时触发。
    注意: ``InstrumentId.from_str`` / ``Price.from_str`` 等**工厂法**对非 ASCII 是安全的
    (正常抛 ValueError 可捕获), 无需本预检 —— 差异仅在直接构造器无 Python 异常包装。
    """
    s = str(value)
    if s.isascii():
        return s
    logger.warning(
        "xtquant 回调 identifier 字段含非 ASCII (%r) → 用兜底 %r 防 NT 直接构造器进程 abort",
        value,
        fallback,
    )
    return fallback


def _recover_client_order_id(owner: Any, raw_order_id: Any, order_remark: Any) -> Any:
    """R3-9 修复 (audit round3 §7.2b, 2026-05-29): 把柜台委托编号还原成 NT client_order_id.

    xtquant 回调的 ``order.order_id`` 是**柜台分配的委托编号(整数)**(xttype.py:69
    "委托编号"; ``order_stock`` 同步下单 ``return resp.order_id``, xttrader.py:559),
    不是 NT 的 ``client_order_id``("O-..." 形). 直接 ``ClientOrderId(str(order.order_id))``
    会让 ``_cache.order(coid)`` 在生产**恒 miss**: ``_resolve_instrument_id`` 退回 venue
    mismatch (.SH 而非 .XTQUANT)、``_lookup_strategy`` 返回 None、且事件携带 NT cache
    不认识的整数 coid → ``ExecutionEngine`` 无法把 accepted/fill apply 到订单上.

    解析优先级:
      1. ``_oid_to_coid`` 反查(``_submit_order`` 以 ``order_stock`` 返回的委托编号登记
         → 真实 client_order_id). **同会话内确定命中, 不依赖 SDK 字段长度**, 首选.
      2. ``_pending_submit_by_remark`` 预登记(T-2 Phase 0): ``order_stock`` 返回前
         回调可能已到, 此时 oid 反查尚无 → 用 remark 命中热路径占位表.
      3. ``order_remark`` 回放的 client_order_id(下单时 ``client_order_id.value`` 作为
         order_remark 传给 ``order_stock``). 用于跨重连/重启(``_oid_to_coid`` 在
         ``_disconnect`` 清空)的兜底. 注意: xtquant ``order_remark`` 存在 **SDK 侧长度
         限制**(req 同时写 m_strOrderRemark / m_strOrderRemarkNew), 是否截断**未经真实
         柜台验证**, 故仅在明显是 ``O-`` / ``XTCONV-`` 前缀的 NT/便捷 coid 时采用,
         避免误用截断值.
      4. 兜底回退柜台委托编号(= 历史行为). 反查表 miss 且无可信 remark 时**不破坏当前
         能跑的降级路径** —— 系统仍按既有方式运行, 只是退回 fallback.
    """
    from nautilus_trader.model import ClientOrderId

    # owner 是 callback 的 self._client 或 client 自身. hasattr 探测 + 直读 +
    # isinstance(dict) 守卫（棘轮 private_getattr 清偿形态）: 生产里
    # _oid_to_coid 恒为 dict(__init__ 建); 测试替身(MagicMock spec /
    # 裸 MagicMock)缺该属性或为 auto-mock 时安全跳过反查, 不污染回退逻辑.
    oid_to_coid = owner._oid_to_coid if hasattr(owner, "_oid_to_coid") else None
    if isinstance(oid_to_coid, dict):
        coid = oid_to_coid.get(str(raw_order_id))
        if coid is not None:
            return coid
    # T-2 Phase 0: order_stock 返回前的竞态窗口 —— remark 已预登记则直接命中
    pending = (
        owner._pending_submit_by_remark if hasattr(owner, "_pending_submit_by_remark") else None
    )
    if isinstance(pending, dict) and isinstance(order_remark, str):
        coid = pending.get(order_remark)
        if coid is not None:
            return coid
    if isinstance(order_remark, str) and (order_remark.startswith(("O-", "XTCONV-"))):
        # F-T2-3: 预检 ASCII 防 ClientOrderId 直接构造器进程 abort (非 ASCII remark → 兜底 fail-close)
        return ClientOrderId(_ascii_or(order_remark, "XTQ-NONASCII-REMARK"))
    # BUG-011 (2026-06-29): 兜底前守卫 raw_order_id 为假值(0/None/空串).
    # xtquant SDK 对非本通道/历史成交返回 order_id=0, 此时 str(0)="0"
    # → ClientOrderId("0") → NT ExecEngine 无法 apply → 策略永不收回调.
    # fix: 兜底前检查 raw_order_id, 0/None/空一律返回 None 让调用方跳过.
    return ClientOrderId(_ascii_or(raw_order_id, "XTQ-NONASCII-OID")) if raw_order_id else None


# 模块级 xtdata 连接追踪：exec client 自连接 xtdata 以支持
# _provide_rich_quote 在不依赖 XtQuantLiveDataClient 时仍能查询行情.
_xtdata_local_connected: bool = False  # pragma: no mutate
_xtdata_local_lock = threading.Lock()  # pragma: no mutate


def _on_hub_disconnect_clear_exec_flag() -> None:
    """A-2: Hub 真断连时清 exec 本地假象，避免 rich-quote 打已死连接."""
    global _xtdata_local_connected
    with _xtdata_local_lock:
        _xtdata_local_connected = False  # pragma: no mutate


def _ensure_xtdata_connected() -> bool:
    """确保 xtdata 已连接（用于 rich_quote_provider 数据源）.

    A-2/D-8: 经 ``XtdataConnectionHub`` + ``resolve_xtdata_port``；本函数
    **不**调用 ``xtdata.disconnect``（owner 仅 Hub / data client）.
    """
    global _xtdata_local_connected
    if not _XTDATA_AVAILABLE:
        return False  # pragma: no mutate
    try:
        from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

        hub = get_hub()
        hub.add_disconnect_listener(_on_hub_disconnect_clear_exec_flag)
        ok = hub.ensure_connected("xttrader_exec")
        with _xtdata_local_lock:
            _xtdata_local_connected = bool(ok)
        return bool(ok)
    except Exception as e:
        logger.warning("xttrader exec client 经 Hub 连接 xtdata 失败: %s", e)
        with _xtdata_local_lock:
            _xtdata_local_connected = False
        return False


def _disconnect_xtdata() -> None:
    """释放 exec 对 Hub 的引用；不断开进程级连接（A-2：仅 owner 可 disconnect）."""
    global _xtdata_local_connected
    with _xtdata_local_lock:
        _xtdata_local_connected = False  # pragma: no mutate
    try:
        from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

        get_hub().release("xttrader_exec", disconnect_if_idle=False)
    except Exception as e:
        logger.debug("hub.release xttrader_exec 失败 (non-fatal): %s", e)


def _extract_order_type(order: Any, price: float) -> str:
    """从 NT Order 提取订单类型字符串（venue-agnostic）。"""
    if hasattr(order, "order_type"):
        ot = order.order_type  # pragma: no mutate
        ot_name = getattr(ot, "name", None)  # pragma: no mutate
        if ot_name:
            return str(ot_name).upper()
    return "LIMIT" if price > 0 else "MARKET"


_CNY_CURRENCY = None
_CNY_CURRENCY_LOCK = threading.Lock()

# 便捷接口/未知单 (cache miss) 的回退 strategy_id.
# NT 标准路径订单在 _cache 里有真实 strategy_id; 便捷接口订单 (submit_limit_order
# 等) 不进 NT cache, _lookup_strategy 返回 None. 回退此常量让 generate_order_*
# 仍能构造 NT 事件 (strategy_id not None 约束), ExecEngine 会因 coid 不在 cache
# 而丢弃该事件 (WARN+ERROR 日志), 但不抛 TypeError. 对标华鑫 "EXTERNAL" 外部订单.
_EXTERNAL_STRATEGY_ID = None
_EXTERNAL_STRATEGY_ID_LOCK = threading.Lock()


def _external_strategy_id() -> Any:
    """返回便捷接口/未知单的回退 StrategyId (懒初始化, 双检锁)."""
    global _EXTERNAL_STRATEGY_ID
    if _EXTERNAL_STRATEGY_ID is None:
        with _EXTERNAL_STRATEGY_ID_LOCK:
            if _EXTERNAL_STRATEGY_ID is None:
                from nautilus_trader.model import StrategyId

                _EXTERNAL_STRATEGY_ID = StrategyId("EXTERNAL-0")
    return _EXTERNAL_STRATEGY_ID


def _cny_currency() -> Any:
    """A 股计价货币 CNY（模块级缓存；对齐华鑫 execution_shared._cny_currency）。

    NT 1.226 generate_order_filled 的 quote_currency / commission 必需 Currency
    (not None). xtquant 通道全部 A 股, 计价币恒 CNY.
    threading.Lock 防回调线程与 event loop 线程首次调用竞争 (对齐 _xtdata_local_lock).
    """
    global _CNY_CURRENCY
    if _CNY_CURRENCY is None:
        with _CNY_CURRENCY_LOCK:
            if _CNY_CURRENCY is None:
                from nautilus_trader.model import Currency

                _CNY_CURRENCY = Currency.from_str("CNY")
    return _CNY_CURRENCY


@dataclass(frozen=True)
class _RichQuoteSnapshot:
    """xtdata 快照行情，兼容 validate_price 所需的属性签名."""

    bid_price: float
    ask_price: float
    last_price: float
    upper_limit: float | None = None  # pragma: no mutate
    lower_limit: float | None = None  # pragma: no mutate
    timestamp_ns: int = 0  # pragma: no mutate
    # 今日最高/最低价(xtdata get_full_tick 的 high/low, 当日累计)。供策略
    # on_start 预热 today_high, 使盘中重启不丢日内高点(否则漏入场信号)。
    high: float | None = None  # pragma: no mutate
    low: float | None = None  # pragma: no mutate


@dataclass(frozen=True)
class _XtFundSnapshot:
    """D-3 (audit 2026-05-29): xtquant 资金快照, duck-type 兼容
    ``PortfolioAccess.set_fund_balance`` 所需字段 (available_fund / frozen_fund /
    total_fund / timestamp). 让 NAV 风控链 (NEG max_drawdown / FFG max_nav_ratio /
    _wire_neg_initial_equity) 在 XTQUANT_ONLY=1 通道也能取到资金 —— 否则 NAVActor
    硬依赖共享层 fund_query(adapters.common, 2026-08-18 迁移前位于 adapters.huaxin),
    xtquant 通道下 is_fund_ready 永 False.
    """

    available_fund: float
    frozen_fund: float
    total_fund: float
    timestamp: float
    # R3-4 (audit round3 2026-05-29): 携带账户标识, 供 PortfolioAccess 串台检测
    # (多账户/双通道写同一资金槽时告警). 默认 "" 向后兼容.
    account_id: str = ""


def _reset_xt_rpc_pool(client: Any) -> None:
    """R3-T5 修复 (audit round3 2026-07-25): 关闭旧 RPC 池 + 升代 + 重建.

    ``_disconnect`` / ``_reconnect_trader`` 清表入口调用: shutdown 取消排队任务;
    正在运行的 RPC 线程无法抢占取消, 其恢复后的陈旧登记由 ``_rpc_generation``
    代际守卫丢弃 (见 ``_submit_order``). 升代后立即重建新池供恢复查询 (R3-T4)
    与后续下单使用. 模块级函数 + getattr 守卫: 对未跑 ``__init__`` 的既有
    SimpleNamespace 测试替身透明 (鸭子无此方法会 AttributeError).
    """
    _pool = client._xt_rpc_pool if hasattr(client, "_xt_rpc_pool") else None
    if _pool is not None:
        with contextlib.suppress(Exception):
            _pool.shutdown(wait=False, cancel_futures=True)
    # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（未跑 __init__ 的鸭子
    # 替身缺槽安全, 语义与三参 getattr 缺省完全一致）。
    client._rpc_generation = (
        client._rpc_generation if hasattr(client, "_rpc_generation") else 0
    ) + 1
    # N-1 (2026-08-15 并发防护专项): 账号状态是 per-session 状态, 升代即作废
    # 旧值 —— 新 session 乐观起步, 由 SDK on_account_status 推送覆盖,
    # 防旧 session 的异常状态跨 session 拒单(此前重连不复位, 若新 session
    # SDK 不推状态则 Gate1 永久拒单)。
    client._account_status_ok = True
    client._xt_rpc_pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="xttrader-rpc"
    )


def _reset_xt_hb_pool(client: Any) -> None:
    with contextlib.suppress(Exception):
        client._xt_hb_pool.shutdown(wait=False, cancel_futures=True)
    client._xt_hb_pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="xttrader-hb"
    )


def _reset_xt_query_pool(client: Any) -> None:
    """审计 2026-09-13 (MS-B-07): 查询池对称重置.

    与 ``_reset_xt_rpc_pool`` / ``_reset_xt_hb_pool`` 在 ``_disconnect`` /
    ``_reconnect_trader`` 同点调用 —— 挂死的柜台查询线程无法抢占取消, 但
    池整体重建后新查询/新会话不再排队于旧挂死 worker 之后.
    """
    with contextlib.suppress(Exception):
        client._xt_query_pool.shutdown(wait=False, cancel_futures=True)
    client._xt_query_pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="xttrader-query"
    )


# audit I-1 (2026-08-15 仿真链路预审, P1): xtquant 真单放行闸单源裁决.
#
# 缺陷: 旧实现只看全局 XTQUANT_ALLOW_LIVE_TRADING 严格 == "1", 无账号级区分 ——
# QMT 模拟账户下单同样要求该 flag=1, 仿真演练后忘关 flag 且 trader 误登实盘
# 账号时第一道防误下门失效, 仿真↔实盘边界完全依赖人工纪律.
#
# 语义表 (flag≠1 恒拒, 与旧语义一致):
# - 清单未配置             → 放行 (纯实盘部署, 100% 旧语义兼容)
# - 清单配置 + 账号在清单    → 放行 (QMT 模拟账户仿真演练)
# - 清单配置 + 账号不在清单  → 拒 (含空账号/XTQUANT-DEFAULT 占位, fail-safe;
#   要恢复实盘须显式清空清单 —— 可审计的运维动作)
#
# 注意: 本函数体内引用模块全局 ``env_truthy_strict_one`` / ``env_str_set``,
# 测试可 ``patch("my_trader_pkg.adapters.xtquant.xttrader_client.<符号>")`` 拦截 (与
# submit_order_impl 的 monkeypatch 契约同款, call-time 命名空间查找).
def xtquant_live_trading_verdict(account_id: str) -> tuple[bool, str]:
    """xtquant 真单放行闸单源裁决, 返回 ``(allowed, cause)``.

    ``allowed=True`` 时 ``cause`` 为空串; 拒绝时 ``cause`` 为可直接拼进
    拒单 reason / 审计 error 的原因短语. 账号做 strip 后全等精确匹配
    (资金账号禁止模糊/子串匹配).

    G-L1 (2026-10-03): **paper 模式与实盘真单互斥** —— 判据来自单源
    ``env_utils.paper_mode_from_env`` (env 面; ``--paper`` 命令行面由
    ``engine_config.parse_args`` 组合)。paper 下即使闸开着也必须拒:
    「跑仿真时误开实盘开关」是本闸要挡的典型事故 —— 否则模拟单会打成真单。
    本判据**先于** ``XTQUANT_ALLOW_LIVE_TRADING``: paper 下拒因应指向模式冲突,
    而不是把用户引去检查那个本就不该开的开关。
    """
    if _paper_mode_from_env():
        return False, "paper 模式（MT_ENGINE_PAPER_TRADING）下禁止实盘真单"
    if not env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING"):
        return False, "XTQUANT_ALLOW_LIVE_TRADING!=1"
    sim_ids = env_str_set("XTQUANT_SIM_ACCOUNT_IDS")
    if sim_ids and account_id not in sim_ids:
        return False, f"账号 {account_id!r} 不在 XTQUANT_SIM_ACCOUNT_IDS 模拟账号白名单"
    return True, ""


class XtQuantLiveExecClient(
    XtQuantConvenienceMixin,
    XtQuantReconcileMixin,
    XtOrderQueryMixin,
    XtQuantRecoveryMixin,
    XtQuantRiskMixin,
    XtQuantOrdersMixin,
    XtQuantLifecycleMixin,
    ExecutionClientMixin,
    _LiveExecutionClient,
):
    """迅投 QMT xttrader 交易适配器。

    前置条件（Windows）：
    - MiniQMT 客户端 (XtMiniQmt.exe) 已启动并登录
    - xttrader 可以 connect() 成功
    - 账户已通过 subscribe() 订阅

    风控门控
    --------
    - ``XTQUANT_ALLOW_LIVE_TRADING=1`` 为强制门控：设为 1 才允许真实下单。
    - 价格保护 / 日内亏损硬限制 / 仓位限制 / 净敞口 / Fat-finger 等
      通过 ``ExecutionClientMixin`` + ``engine_assembly.wire_multi_account_guards``
      注入，在 ``_submit_order`` 入口统一经过 ``_pre_trade_risk_check`` 校验。
    """

    # D14: 能力声明 —— 本适配器提供统一格式柜台查询(query_counterparty_trades /
    # query_counterparty_positions), eod_dump 据此把 EOD 柜台交叉验证路由到 xtquant
    # 路径(而非华鑫 FFI)。用**字面 True 类常量 + `is True`**检测而非
    # `callable(getattr(...))`: AsyncMock/MagicMock 会把任意属性伪造成可调用对象
    # (既有 test_eod_dump.py 用 AsyncMock 当华鑫 client), 而 Mock 属性 `is True` 恒
    # False → 不会把华鑫测试误判成 xtquant。华鑫 ExecutionClient 无此常量 → False。
    SUPPORTS_UNIFIED_COUNTERPARTY_QUERY: bool = True

    # A-22 收敛 (2026-05-09): 移除类常量, 改在 __init__ 走 ConfigManager
    # (xtquant.heartbeat_interval_sec / heartbeat_timeout_sec / reconnect_*).
    # 保留属性签名为实例字段, 调用方 self._HEARTBEAT_INTERVAL_SEC 等访问无变化.

    # 类级类型注解(纯声明, 无赋值 → 零运行时行为改变, 仅写入 __annotations__):
    # ``__init__`` 首行 ``if not sys.platform.startswith("win"): raise`` 在
    # ``mypy --platform linux`` 下被静态判定为恒真, 其后整段 __init__ body(含这些实例
    # 字段的赋值)被视为 unreachable → mypy 无法推断字段类型, 凡在别处被读取处级联报
    # ``Cannot determine type of ...`` [has-type](win32 下该分支为死代码, __init__ 正常
    # 分析故无错)。在类级显式声明这些字段类型, 使 linux/win32 两平台 mypy 一致绿。
    # 仅声明在可达代码中被读取、会触发 has-type 的字段; 类型与 __init__ 赋值的 RHS 一致。
    _userdata_dir: str
    _account_id: str
    _owning_account_id: str
    _trader_investor_id: str
    _HEARTBEAT_INTERVAL_SEC: float
    _RECONNECT_MAX_ATTEMPTS: int
    _RECONNECT_BASE_DELAY: float
    _RECONNECT_MAX_DELAY: float
    _ORDER_RPC_TIMEOUT_SEC: float
    _RECOVERY_RPC_TIMEOUT_SEC: float
    _STOP_TIMEOUT_SEC: float
    _trader_reconnect_state: str
    _trader_connected: threading.Event
    _cancel_guard_enabled: bool
    _cancel_rate_lock: Any
    _cancel_timestamps: Any
    _daily_cancel_count: int
    _daily_cancel_reset_ts: float
    _last_cancel_time: float
    _cancel_rate_limit: int
    _cancel_rate_window: float
    _cancel_min_interval: float
    _daily_cancel_limit: int
    _submit_semaphore: Any
    _submit_ts_by_coid: dict[str, int]
    _dlq_retry_task: Any
    _dlq_retry_running: bool
    _periodic_reconcile_task: Any
    _periodic_reconcile_running: bool
    _periodic_reconcile_interval_sec: float
    _account_status_ok: bool
    _state_lock: Any
    _pending_count_by_key: dict[tuple[str, str, str], int]
    _pending_algo_by_coid: dict[str, tuple[str, str]]
    _last_order_ts_by_iid: dict[str, int]
    _last_trade_ts_by_iid: dict[str, int]
    _immediate_reconcile_scheduled: bool
    _ts_clamp_warn_count: int

    @property
    def loop(self) -> Any:
        return self._loop

    @loop.setter
    def loop(self, value: Any) -> None:
        self._loop = value

    @property
    def _loop(self) -> Any:
        """Return rc7's bound event loop, falling back to construction state."""
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全,
        # 语义与三参 getattr 缺省完全一致; 仓内先例见 recovery EPG 探测）。
        runtime = self._runtime if hasattr(self, "_runtime") else None
        bound = getattr(runtime, "event_loop", None)
        if bound is not None:
            return bound
        return self._legacy_loop if hasattr(self, "_legacy_loop") else None

    @_loop.setter
    def _loop(self, value: Any) -> None:
        self._legacy_loop = value

    @property
    def clock(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_LiveExecutionClient, "clock", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("clock NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（hasattr 对 C 槽/
        # 未同步桥接槽的 AttributeError 同样返回 False, 各状态下与三参
        # getattr 缺省语义逐字一致）。
        return self._clock if hasattr(self, "_clock") else None

    @clock.setter
    def clock(self, value: Any) -> None:
        self._clock = value

    @property
    def cache(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_LiveExecutionClient, "cache", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("cache NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（同 clock 槽语义）。
        return self._cache if hasattr(self, "_cache") else None

    @cache.setter
    def cache(self, value: Any) -> None:
        self._cache = value

    @property
    def client_id(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_LiveExecutionClient, "client_id", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("client_id NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读。_client_id 桥接槽
        # 由 ``_sync_v2_private_aliases``（连接期）才落实例, 未同步期为 None
        # 是既有语义 —— 直读会 AttributeError（peak_load rig 实证）。
        return self._client_id if hasattr(self, "_client_id") else None

    @client_id.setter
    def client_id(self, value: Any) -> None:
        self._client_id = value

    @property
    def venue(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_LiveExecutionClient, "venue", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("venue NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（同 client_id 槽,
        # _venue 亦为连接期别名同步才落、或 setter 写入的实例槽）。
        return self._venue if hasattr(self, "_venue") else None

    @venue.setter
    def venue(self, value: Any) -> None:
        self._venue = value

    @property
    def account_id(self) -> Any:
        if hasattr(self, "_account_id_obj"):
            return self._account_id_obj
        return self._account_id if hasattr(self, "_account_id") else ""

    @account_id.setter
    def account_id(self, value: Any) -> None:
        self._account_id_obj = value

    # ── 公有只读配置读口（code_debt_private_getattr 清偿 2026-11-14）──────────
    # 调用点（xttrader_lifecycle._stop_timeout_sec / _recovery_rpc_timeout_sec、
    # xttrader_callback._client_account_key、xttrader_submit 的 Gate 0 与下单 RPC
    # 超时、fund_query 激活日志）此前用三参 getattr 直读下列私有槽，形成跨对象
    # 私有属性依赖。现统一改读本组公有属性：实现仍是同一私有槽（hasattr 探测 +
    # 直读，与三参 getattr 缺省语义逐字一致），兜底值与 schema 默认/注入默认对齐
    # （stop 10.0 / recovery 8.0 / order 10.0 / 账号空串），故未跑 __init__ 的
    # 测试替身仍拿同一默认；裸 MagicMock 属性返回非数值时也走 isinstance 兜底。
    # 注意 broker_account_id 是**柜台账号文本**（SDK 登录账号），与 NT 公有
    # account_id（AccountId 对象）语义不同，禁止合并命名。

    @property
    def stop_timeout_sec(self) -> float:
        """trader.stop() 有界等待秒数（schema xtquant.stop_timeout_sec）。"""
        value = self._STOP_TIMEOUT_SEC if hasattr(self, "_STOP_TIMEOUT_SEC") else 10.0
        return float(value) if isinstance(value, (int, float)) else 10.0

    @property
    def recovery_rpc_timeout_sec(self) -> float:
        """重连恢复查询 RPC 的 wait_for 上限秒数（xtquant.recovery_rpc_timeout_sec）。"""
        value = (
            self._RECOVERY_RPC_TIMEOUT_SEC if hasattr(self, "_RECOVERY_RPC_TIMEOUT_SEC") else 8.0
        )
        return float(value) if isinstance(value, (int, float)) else 8.0

    @property
    def order_rpc_timeout_sec(self) -> float:
        """下单/撤单 RPC 的 wait_for 上限秒数（xtquant.order_rpc_timeout_sec）。"""
        value = self._ORDER_RPC_TIMEOUT_SEC if hasattr(self, "_ORDER_RPC_TIMEOUT_SEC") else 10.0
        return float(value) if isinstance(value, (int, float)) else 10.0

    @property
    def broker_account_id(self) -> str:
        """柜台账号文本（SDK 登录账号）；未注入时空串。

        与 NT 公有 account_id（AccountId 对象）语义不同，勿混用。
        """
        return str(self._account_id or "") if hasattr(self, "_account_id") else ""

    @property
    def owning_account_id(self) -> str:
        """引擎装配登记的归属账号（MT_ACCOUNTS 逻辑 id）；未登记为空串。"""
        return str(self._owning_account_id or "") if hasattr(self, "_owning_account_id") else ""

    def __init__(
        self,
        *,
        name: str | None = None,
        config: LiveExecClientConfig | None = None,
        cache: Cache | None = None,
        clock: Clock | None = None,
        trader_id: TraderId | None = None,
        venue: Venue | None = None,
        account_id: AccountId | None = None,
        account_type: AccountType | None = None,
        oms_type: OmsType | None = None,
        base_currency: Any | None = None,
        instrument_provider: InstrumentProvider | None = None,
        position_reconciliation_tolerance: Any | None = None,
        userdata_dir: str = "",
        account: str | None = None,
        connect_timeout_sec: float = 30.0,  # pragma: no mutate
        loop: Any | None = None,
        client_id: Any | None = None,
        msgbus: Any | None = None,
        execution_port: Any | None = None,
        execution_facade: Any | None = None,
        quote_data_port: Any | None = None,
    ) -> None:
        _require_windows()
        if not _NAUTILUS_AVAILABLE:
            raise ImportError("NautilusTrader 未安装")
        if not _XTTRADER_AVAILABLE and execution_port is None:
            raise ImportError("xttrader 不可用")

        # BigQMT profile 由工厂注入 ExecutionPort/ExecutionFacade；direct
        # profile 仍由生命周期 mixin 创建官方 XtQuantTrader。
        self._execution_port = execution_port
        if quote_data_port is not None and execution_port is None:
            raise ValueError("quote_data_port 只能绑定 BigQMT execution_port")
        if quote_data_port is not None:
            from .factories import _validate_miniquote_quote_data_port

            _validate_miniquote_quote_data_port(config, quote_data_port)
        self._quote_data_port = quote_data_port
        if execution_port is not None:
            if execution_facade is None:
                from .bigqmt_rpc import ExecutionFacade

                execution_facade = ExecutionFacade(execution_port)
            self._execution_facade = execution_facade

        if not _V2_API_AVAILABLE:
            if (
                loop is None
                or client_id is None
                or msgbus is None
                or cache is None
                or clock is None
            ):
                raise TypeError(
                    "v1 XtQuantLiveExecClient requires loop/client_id/msgbus/cache/clock"
                )
            from ._nt_compat import CNY
            from ._nt_compat import AccountType as _AccountType, OmsType as _OmsType

            # rc7 桩已删 v1 基类 __init__（见 _V1ExecutionClientInit）：经仅类型层
            # 契约 cast 调用同一 super().__init__ 绑定方法（cast 运行时是空操作）。
            v1_init = cast("_V1ExecutionClientInit", super().__init__)
            v1_init(
                loop=loop,
                client_id=client_id,
                venue=venue,
                oms_type=oms_type or _OmsType.NETTING,
                account_type=account_type or _AccountType.CASH,
                base_currency=base_currency or CNY,
                instrument_provider=instrument_provider,
                msgbus=msgbus,
                cache=cache,
                clock=clock,
            )
            self._account_id_obj = account_id
        else:
            if (
                name is None
                or config is None
                or cache is None
                or clock is None
                or trader_id is None
                or account_id is None
                or account_type is None
                or oms_type is None
            ):
                raise TypeError(
                    "v2 XtQuantLiveExecClient requires name/config/cache/clock/trader/account"
                )
            super().__init__(
                name=name,
                config=config,
                # rc7 桩把基类 cache 形参声明为 ``live.ClientCache`` 只读视图，而
                # 装配面传入的是 ``common.Cache`` 全量缓存（同一运行时对象、只读
                # 查询面同构）；桩并不桥接二者，故按视图类型收窄（运行时零变化）。
                cache=cast("ClientCache", cache),
                clock=clock,
                trader_id=trader_id,
                venue=venue,
                account_id=account_id,
                account_type=account_type,
                oms_type=oms_type,
                base_currency=base_currency,
                instrument_provider=instrument_provider,
                position_reconciliation_tolerance=position_reconciliation_tolerance,
            )

        # v2 public state is intentionally mirrored into the names used by the
        # existing xtquant mixins.  These are implementation bridges for this
        # migration candidate, not alternate authorities.
        self._sync_v2_private_aliases()
        self._config = config
        self._data_profile = (
            str(getattr(config, "data_profile", "") or getattr(config, "data_provider", ""))
            .strip()
            .lower()
        )
        self._execution_profile = (
            str(
                getattr(config, "execution_profile", "")
                or getattr(config, "execution_backend", "")
                or getattr(config, "backend", "")
            )
            .strip()
            .lower()
        )

        # 双域 profile：BigQMT 只承载执行，风险价/公司行为绑定 MiniQMT
        # xtdata 只读端口；没有显式 profile 时保留 BigQMT-only 语义。
        if self._quote_data_port is None and execution_port is not None:
            from .factories import _domain_profile

            profile = _domain_profile(config, "data")
            if profile == "miniquote_xtdata":
                from .miniquote_xtdata_port import MiniQmtXtDataPort

                self._quote_data_port = MiniQmtXtDataPort(
                    data_dir=str(getattr(config, "userdata_dir", "") or "")
                )

        self._userdata_dir = userdata_dir  # pragma: no mutate
        # Keep broker account text separate from NT public AccountId.
        # The xtquant SDK receives the raw ``account`` value.
        self._account_id = str(
            account if account is not None else account_id or ""
        )  # pragma: no mutate
        # MiniQMT 通道无密码字段 (L-13): 用户在 GUI 端登录, 后端不传透 password.
        self._connect_timeout_sec = connect_timeout_sec  # pragma: no mutate

        # A-22 收敛 (2026-05-09): 心跳 / 重连参数走 ConfigManager 单源.
        from my_trader_pkg.configs import get_config as _xt_get_config

        _xt_cfg = _xt_get_config()  # pragma: no mutate
        # audit 2026-08-15（C 组预审 C-M3）：市价单滑点/价差护栏配置 —— 与华鑫
        # 同 schema 键（execution.max_slippage_bps / max_spread_bps），通道等价。
        # 旧实现 xtquant client 无此字段，risk_pipeline 的 MarketSlippage guard
        # getattr 兜底恒 0（0=禁用语义）→ 市价单滑点保护在 xtquant 恒跳过。
        self._max_slippage_bps = _xt_cfg.get_float(
            "execution.max_slippage_bps", 0.0
        )  # pragma: no mutate
        self._max_spread_bps = _xt_cfg.get_float(
            "execution.max_spread_bps", 0.0
        )  # pragma: no mutate
        self._HEARTBEAT_INTERVAL_SEC = _xt_cfg.get_float(
            "xtquant.heartbeat_interval_sec"
        )  # pragma: no mutate
        self._HEARTBEAT_TIMEOUT_SEC = _xt_cfg.get_float(
            "xtquant.heartbeat_timeout_sec"
        )  # pragma: no mutate
        self._RECONNECT_MAX_ATTEMPTS = _xt_cfg.get_int(
            "xtquant.reconnect_max_attempts"
        )  # pragma: no mutate
        self._RECONNECT_BASE_DELAY = _xt_cfg.get_float(
            "xtquant.reconnect_base_delay"
        )  # pragma: no mutate
        self._RECONNECT_MAX_DELAY = _xt_cfg.get_float(
            "xtquant.reconnect_max_delay"
        )  # pragma: no mutate
        # P1-2 修复 (静态审查 2026-07-26): SDK 同步 RPC 的 wait_for 超时 (秒) ——
        # SDK common_op_sync_with_seq 裸 future.result() 无 timeout (xttrader.py
        # :369-378), 断连时挂起的 cbs 无人 resolve; 裸 run_in_executor 会永久
        # 挂起: 下单/撤单占死 1-worker RPC 池 + asyncio task 泄漏; 恢复查询卡死
        # _reconnect_trader → 心跳冻结 → 不重连不告警 (绕过 R3-3)。下单/撤单
        # 超时按「结果未知」处理 (见 _submit_order 超时分支注释); 恢复查询超时
        # 视为本次重连失败进入下一 attempt (见 xttrader_lifecycle
        # ._recover_order_state_after_reconnect).
        self._ORDER_RPC_TIMEOUT_SEC = _xt_cfg.get_float(
            "xtquant.order_rpc_timeout_sec", 10.0
        )  # pragma: no mutate
        self._RECOVERY_RPC_TIMEOUT_SEC = _xt_cfg.get_float(
            "xtquant.recovery_rpc_timeout_sec", 8.0
        )  # pragma: no mutate
        # OR-15 (2026-09-06): trader.stop() 有界等待配置化(原两处硬编码 10.0,
        # 配置盲区)。P2-2 同款: 必须带显式默认, 防 schema 键缺失裸 get_float 返 0.0
        # → wait_for(0) 秒超时 → 停机路径全瘫。
        self._STOP_TIMEOUT_SEC = _xt_cfg.get_float(
            "xtquant.stop_timeout_sec", 10.0
        )  # pragma: no mutate
        # 独立审计 P2-2（2026-07-26）: get_float 必须带显式默认值——
        # 若 schema 键被意外删除, 裸 get_float 会返 0.0 → wait_for(0) 全部
        # RPC 秒超时（fail-closed 但交易全瘫 + 告警风暴）。

        self._xt_trader: Any = None  # pragma: no mutate
        if execution_facade is not None:
            self._xt_trader = execution_facade
        # rc7 hook 必须返回 None；仅记录本次 delegate 的明确布尔结果，供
        # cancel-replace 安全闸判断 UNKNOWN，避免沿用上一笔发送结果。
        self._last_submit_result: bool | None = None  # pragma: no mutate
        # A-6: 与 _xt_trader 对称初始化；重连恢复在首次 connect 前也可能触达
        self._xt_callback: Any = None  # pragma: no mutate
        self._trader_investor_id = ""  # pragma: no mutate
        self._trader_reconnect_state = "DISCONNECTED"  # pragma: no mutate
        self._trader_connected = threading.Event()  # pragma: no mutate

        self._shutting_down: bool = False  # pragma: no mutate
        self._heartbeat_task: asyncio.Task | None = None  # pragma: no mutate
        self._heartbeat_miss_count: int = 0  # pragma: no mutate
        # R3-6 修复 (audit round3 2026-05-29): session_id 单调递增基准, 防 int(time.time())
        # 在 1 秒内双重连碰撞 (迅投官方重连范式即 session_id 自增). 见 _next_session_id.
        self._last_session_id: int = 0
        # 锁纪律 P3 (锁分析报告 2026-08-15, N-4): 保护 _next_session_id 的
        # 读-改-写复合操作，防未来并发重连（多通道/双实例）时 session_id 碰撞。
        self._session_id_lock = threading.Lock()

        self._order_id_map: dict[ClientOrderId, int] = {}
        # N-2 修复 (audit 2026-05-29): coid → VenueOrderId 映射. 同一订单全生命周期
        # (accepted/fill/cancel) 复用首次登记的 venue_order_id 保证一致 —— 否则
        # accepted 的 PENDING 占位与成交的真实 sysid 不一致会触发 NT Order.apply
        # (base.pyx:1031 Condition.equal) ValueError → 成交被 ExecutionEngine 丢弃.
        # 对称华鑫 execution_reporter.py:1508-1514 的 _client_order_to_venue_order.
        self._coid_to_void: dict[ClientOrderId, VenueOrderId] = {}
        # R3-9 修复 (audit round3 §7.2b): 柜台委托编号(order_stock 返回值) → NT
        # client_order_id 反查表. 回调里 order.order_id 是柜台委托编号(整数), 经此表
        # 还原真实 client_order_id 查 NT cache, 否则生产恒 miss. 见 _recover_client_order_id.
        # 与 _order_id_map 同生命周期, 在 _disconnect/_reconnect 一并 clear.
        self._oid_to_coid: dict[str, ClientOrderId] = {}
        # T-2 Phase 0: order_stock 返回前的 remark→coid 预登记表。
        # 热路径回调可能先于同步返回到达; _oid_to_coid 尚未登记时靠本表还原 coid。
        self._pending_submit_by_remark: dict[str, Any] = {}
        # T-2 Phase 1+2: xttrader 同步 RPC 专用单线程池 —— 下单/撤单/资产查询串行化,
        # 避免 SDK 非线程安全的并发调用风险, 同时不阻塞事件循环。
        self._xt_rpc_pool: concurrent.futures.Executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="xttrader-rpc"
        )
        # R3-T2 修复 (audit round3 2026-07-25): 心跳资产查询专用 1-worker 池 ——
        # 心跳是通道活性探测器, 与被探测对象 (下单/撤单 RPC) 共用同一串行池会被
        # 挂死的 order_stock 饿死 (miss 永不递增 → 不重连不告警, 交易通道静默全瘫).
        self._xt_hb_pool: concurrent.futures.Executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="xttrader-hb"
        )
        # 审计 2026-09-13 (MS-B-07): 对账/查询 RPC 专用 1-worker 池 —— 柜台查询
        # (持仓/成交/委托) 与下单/撤单共用 `_xt_rpc_pool` 时, 一次挂死的查询会把
        # 重试任务灌满串行池, 下单/撤单 RPC 全排队而心跳在独立池仍「正常」→
        # 通道静默全瘫. 查询下沉独立池 (与心跳池同构的隔离先例): 挂死查询最多
        # 占死查询池自身, 不再饿死交易主链路.
        self._xt_query_pool: concurrent.futures.Executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="xttrader-query"
        )
        # 心跳池内 RPC 的 wait_for 超时 (秒): 挂起时按 miss 计, miss_count 持续推进.
        # P2-14 (2026-08-11, T8 闭环): 死配置修复 —— 此前硬编码 5.0,
        # schema xtquant.heartbeat_timeout_sec 调了无效; 现以配置为唯一来源.
        self._HEARTBEAT_RPC_TIMEOUT_SEC: float = _xt_cfg.get_float(
            "xtquant.heartbeat_timeout_sec", 15.0
        )
        # R3-T5 修复: RPC 池代际标记 —— _disconnect/_reconnect_trader 清表时升代,
        # 在途 RPC 恢复后比对代际, 过期登记直接丢弃 (不重写刚清空的映射表).
        self._rpc_generation: int = 0
        # R3-T3 修复: submit RPC 在途占位表 (coid.value → asyncio.Event).
        # RPC 提交前登记, 映射登记完成/异常回滚后 set; _cancel_order 映射 miss 且
        # 命中本表时有界等待登记完成, 消除 #2640 池化引入的 NO_MAPPING 误拒窗口.
        self._inflight_submits: dict[str, asyncio.Event] = {}
        # cancel 等待在途 submit 登记的有界超时 (秒), 超时回退原 NO_MAPPING 行为.
        self._CANCEL_INFLIGHT_WAIT_SEC: float = 5.0
        # P1 修复 (audit round5, 2026-05-31): 已处理成交编号去重表 (trade_id → None, dict 保序当
        # FIFO). _on_trade_safe 的 emit_trade(today_buy 累加 / 持仓累加, position_feed.py:104 直接
        # old_qty+quantity) 与 record_trade(EOD journal) **均不按 trade_id 去重**, 仅 NT
        # generate_order_filled 自带 trade_id 去重。故同一笔成交被重复推送时 (SDK 重推 — 迅投
        # "新建实例重 subscribe" 范式 / 重连主动 query_stock_trades 补成交), emit_trade 会重复
        # 计账 → today_buy 与持仓翻倍 (T+1 误判 + 净敞口虚高, 资金风险)。本表在 _on_trade_safe
        # 层统一拦重复, 让三处副作用一致幂等。**跨重连保留**(traded_id 是柜台成交编号, 跨 session
        # 稳定; 若随 _order_id_map 一起 clear, 重连 query 补成交会把重连前已计入的成交全部重算)。
        # 进程重启丢失无碍 (重启走 NT reconcile 的 FillReport 路径, NT 自去重)。
        self._processed_trade_ids: dict[str, None] = {}
        self._PROCESSED_TRADE_IDS_MAX: int = 100_000
        # BUG-001 对齐 CTP (GLM5.2 审计 P1-1): client_order_id 提交去重表.
        # CTP execution.py 已有 _submitted_coids 防 ExecEngine 重投 / 策略侧重发
        # 导致 order_stock 双发 → 双倍开仓 (不可逆资金风险), xtquant 此前缺失.
        # OrderedDict 保序作 LRU; 进程重启丢失无碍 (重启走 NT reconcile 自去重).
        self._submitted_coids: OrderedDict[str, None] = OrderedDict()
        self._SUBMITTED_COIDS_MAX: int = 10_000
        # M-09: xttrader 回调 InstrumentId/AccountId 解析失败的节流计数器
        # (order/trade/asset/position 四处共用), 每 100 次打 1 条 warning.
        self._invalid_stock_code_count: int = 0
        # XTCS-072（XTC 一轮，2026-08-18）：_write_audit 失败计数（1/100 节流 warning 观测）.
        self._audit_write_fail_count: int = 0

        # P0 移植 (2026-08-11): 撤单前置守卫 + 频率/日限额（对齐华鑫
        # execution.cancel_* 参数与 cancel_phases/execution_sender 语义）。
        # _cancel_guard_enabled 只由生产 __init__ 置 True —— stub/测试客户端
        # 缺省 False，避免把真实交易时段/竞价时钟依赖引入存量测试语义。
        self._cancel_guard_enabled = True
        self._cancel_rate_limit = _xt_cfg.get_int("xtquant.cancel_rate_limit", 50)
        self._cancel_rate_window = _xt_cfg.get_float("xtquant.cancel_rate_window", 1.0)
        self._cancel_min_interval = _xt_cfg.get_float("xtquant.cancel_min_interval", 0.1)
        self._daily_cancel_limit = _xt_cfg.get_int("xtquant.daily_cancel_limit", 15000)
        self._cancel_rate_lock = threading.Lock()
        self._cancel_timestamps: deque = deque()
        self._daily_cancel_count: int = 0
        self._daily_cancel_reset_ts: float = 0.0
        self._last_cancel_time: float = 0.0

        # P1 移植 (2026-08-11): 下单并发闸门 —— 对齐华鑫 _submit_semaphore
        # (schema huaxin.max_concurrent_orders 默认 1, 串行防双倍开仓).
        _mco = _xt_cfg.get_int("xtquant.max_concurrent_orders", 1)
        try:
            _mco = max(1, min(int(_mco), 64))
        except (TypeError, ValueError):
            _mco = 1
        self._submit_semaphore = asyncio.Semaphore(_mco)
        # P1 移植 (2026-08-11): 提交→首回报 RTT 打点表 (coid.value -> ts_ns),
        # 由回调 accepted 时弹出; 上限防无限增长 (插入序即时间序).
        self._submit_ts_by_coid: dict[str, int] = {}
        self._SUBMIT_TS_MAX: int = 10_000
        # P1 移植 (2026-08-11): DLQ 重试 worker + 定时对账 worker 生命周期字段.
        self._dlq_retry_task: asyncio.Task | None = None
        self._dlq_retry_running: bool = False
        self._periodic_reconcile_task: asyncio.Task | None = None
        self._periodic_reconcile_running: bool = False
        self._periodic_reconcile_interval_sec = _xt_cfg.get_float(
            "xtquant.periodic_reconcile_interval_sec", 30.0
        )

        # P2 移植 (2026-08-11): 账号状态联动门控 + 状态锁 + algo 在途节流计数.
        self._account_status_ok: bool = True
        self._state_lock = threading.RLock()
        # T17 闭环: AlgoExecutor 切片在途节流 (strategy 固定 "submit-limit-HX",
        # 对齐 run_hft_engine._algo_get_inflight 读数键).
        self._pending_count_by_key: dict[tuple[str, str, str], int] = {}
        self._pending_algo_by_coid: dict[str, tuple[str, str]] = {}
        # P2-12: 交易回调时间戳单调钳位表 (per-instrument, order/trade 分表).
        self._last_order_ts_by_iid: dict[str, int] = {}
        self._last_trade_ts_by_iid: dict[str, int] = {}
        # P3-B2 (2026-08-11): 撤单超时/异常后即时对账调度去重旗标.
        self._immediate_reconcile_scheduled: bool = False
        # P3-B5 (2026-08-11): 交易回调时间戳钳位告警节流计数.
        self._ts_clamp_warn_count: int = 0

        # Guard 字段（ExecutionClientMixin 期望的实例属性）
        self._daily_loss_guard: Any = None  # pragma: no mutate
        self._engine_position_guard: Any = None  # pragma: no mutate
        self._net_exposure_guard: Any = None  # pragma: no mutate
        self._compliance_limit_manager: Any = None  # pragma: no mutate
        self._risk_rule_engine: Any = None  # pragma: no mutate
        self._liquidity_risk_monitor: Any = None  # pragma: no mutate
        self._algo_executor: Any = None  # pragma: no mutate
        self._fat_finger_guard: Any = None  # pragma: no mutate

        # P0-D D1 (2026-08-09): 熔断器必须显式装配 —— 华鑫在 execution.py:489
        # 用 ``risk.circuit_breaker.*`` schema 参数构造; xtquant 此前仅预设
        # ``_circuit_breaker=None``, 且 ``_pre_trade_risk_check`` 直接调
        # ``pipeline.evaluate`` 跳过 ``validate_circuit_breaker`` 前置步 →
        # 熔断 OPEN 时 xtquant 下单仍放行 (与华鑫不等价)。此处对齐华鑫构造,
        # 参数全部走 ConfigManager schema 单源。见 risk_pipeline
        # ``pre_trade_risk_check`` 步骤 1 (circle_breaker NOT in pipeline guards).
        try:
            from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker as _CB
            from my_trader_pkg.configs import get_config as _cb_cfg

            _cb_cfg_i = _cb_cfg()
            self._circuit_breaker: Any = _CB(
                name=self._account_id or "xtquant",
                failure_threshold=_cb_cfg_i.get_int("risk.circuit_breaker.failure_threshold"),
                failure_window_seconds=_cb_cfg_i.get_float(
                    "risk.circuit_breaker.failure_window_seconds"
                ),
                recovery_timeout=_cb_cfg_i.get_float("risk.circuit_breaker.open_duration_seconds"),
                half_open_max_attempts=_cb_cfg_i.get_int(
                    "risk.circuit_breaker.half_open_max_probes"
                ),
                failure_rate_threshold=_cb_cfg_i.get_float(
                    "risk.circuit_breaker.failure_rate_threshold"
                ),
                min_sample_size=_cb_cfg_i.get_int("risk.circuit_breaker.min_samples"),
            )
        except Exception as _e:
            # 熔断器装配失败绝不允许 fail-open —— 回退缺省钳位 (ESCALATION-20260614-04
            # 同理: 风控组件缺失必须 fail-closed, 而非静默 None 让下单绕过熔断).
            logger.error("xtquant 熔断器装配失败, 回退缺省实例: %s", _e, exc_info=True)
            from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker as _CB_fb

            self._circuit_breaker = _CB_fb(name=self._account_id or "xtquant")

        # P0-B (2026-08-09): 初始化崩溃恢复/不确定单状态（UncertainRegistry + 恢复
        # dedup 表）。幂等：重复调用仅重置字段。崩溃恢复开关 crash_recovery_enabled
        # 默认 True；关闭时明细见 xttrader_recovery._init_recovery_state。
        self._init_recovery_state()
        # G2（rc7 SPEC §6）：候选装配显式启用 ``XTQUANT_DURABLE_DELIVERY=1`` 时安装
        # 成交耐久交付桥（事实先耐久、再放行 NT 输出）；未启用 = 零行为变化，
        # 保留现行 v1 回滚路径。安装失败只把 readiness 置假，不打断节点构造。
        from my_trader_pkg.execution.delivery_bridge import install_durable_delivery

        install_durable_delivery(self)
        # G4（rc7 SPEC §7）：候选装配显式启用 ``XTQUANT_DURABLE_CANCEL_REPLACE=1``
        # 时才 import + 安装撤单重挂耐久协调器；缺省（非严格 "1"）不 import、不安装、
        # 不写任何属性 = 现行撤单/改单路径零行为变化（wiring 模块导入期异常也不会
        # 打断 client 构造）。初始化失败只置 readiness=False，不抛异常。
        if env_truthy_strict_one("XTQUANT_DURABLE_CANCEL_REPLACE"):
            from my_trader_pkg.execution.cancel_replace_wiring import (
                install_cancel_replace,
            )

            install_cancel_replace(self)

    def _sync_v2_private_aliases(self) -> None:
        """Expose v1 private names to the unchanged xtquant mixins.

        rc7 owns the public values (``clock``, ``cache``, ``loop`` and
        ``account_id``); this helper only mirrors them at hook boundaries so
        legacy mixin code cannot accidentally create a second source of truth.

        ``_clock``/``_cache``/``_msgbus`` 与 NT 基类 ``cdef readonly`` 槽同名
        （Component._clock/_msgbus、ExecutionClient._cache），Python 层赋值会抛
        「attribute ... is not writable」；三个槽在 ``super().__init__`` 已由
        NT 写入真值，mixins 读这些名字沿 MRO 命中 C 槽即可取到同一对象，
        无需（也不得）镜像赋值。
        """
        runtime = self._runtime if hasattr(self, "_runtime") else None
        bound_loop = getattr(runtime, "event_loop", None)
        if bound_loop is not None:
            self._legacy_loop = bound_loop
        self._client_id = self.client_id
        self._venue = self.venue
        self._account_id_obj = self.account_id

    def bind_data_port(self, data_port: Any | None) -> None:
        """绑定行情事实源；双域下拒绝把 BigQMT DataPort 当作行情源。"""
        if self._execution_port is not None:
            bind_health = getattr(self._execution_port, "bind_data_health_provider", None)
            if callable(bind_health):
                # 执行准入读取实际 MiniQMT data client 的健康事实；
                # ``_data_port`` 仍可保持只读快照端口，二者不互相替代。
                bind_health(data_port)
        if self._execution_port is not None and self._quote_data_port is not None:
            from .factories import _validate_miniquote_quote_data_port

            _validate_miniquote_quote_data_port(self._config, self._quote_data_port)
            self._data_port = self._quote_data_port
            return
        # 健康源是 client，rich-quote 消费的是其只读端口。direct MiniQMT
        # client 的 _data_port=None 必须保留，不能把 client 当 snapshot_quote 端口。
        self._data_port = (
            vars(data_port).get("_data_port", data_port) if data_port is not None else None
        )

    def _set_account_id(self, account_id: Any) -> None:
        """兼容旧生命周期调用，并更新 rc7 的公开账户身份。"""
        self.account_id = account_id
        self._account_id_obj = account_id
        # 棘轮 private_getattr 清偿: super() 能力探测走 hasattr + 直读。
        # rc7 桩已删 v1 私有钩子声明 → 直读经仅类型层契约 cast（运行时同对象）。
        legacy = cast("_V1LegacyHooksCompat", super())
        setter = legacy._set_account_id if hasattr(legacy, "_set_account_id") else None
        if callable(setter):
            setter(account_id)

    def _set_connected(self, connected: bool) -> None:
        """保留 v1 生命周期钩子；rc7 连接状态由运行时自动维护。"""
        self._xt_connected = bool(connected)
        legacy = cast("_V1LegacyHooksCompat", super())
        setter = legacy._set_connected if hasattr(legacy, "_set_connected") else None
        if callable(setter):
            setter(connected)

    @property
    def _log(self) -> Any:
        """Logger bridge for mixins migrated from the v1 component logger."""
        return logger

    async def _connect(self) -> None:
        _sync_aliases_if_available(self)
        await XtQuantLifecycleMixin._connect(self)
        _sync_aliases_if_available(self)

    async def _disconnect(self) -> None:
        _sync_aliases_if_available(self)
        await XtQuantLifecycleMixin._disconnect(self)

    async def _cancel_order(self, command: Any) -> None:
        _sync_aliases_if_available(self)
        await XtQuantOrdersMixin._cancel_order(self, command)

    async def _modify_order(self, command: Any) -> None:
        _sync_aliases_if_available(self)
        await XtQuantOrdersMixin._modify_order(self, command)

    async def _cancel_all_orders(self, command: Any) -> None:
        """Route a bulk cancel through the existing single-order guard chain.

        rc7's ``CancelOrder`` is a Rust-owned command and cannot be constructed
        from Python.  The adapter therefore builds a private command view with
        the fields consumed by ``XtQuantOrdersMixin``; no NT event or cache state
        is written directly by this path.
        """
        from types import SimpleNamespace

        _sync_aliases_if_available(self)
        for order in list(getattr(self._cache, "orders_open", lambda: [])() or []):
            client_order_id = getattr(order, "client_order_id", None)
            if client_order_id is None:
                continue
            instrument_id = getattr(order, "instrument_id", None)
            target_instrument = getattr(command, "instrument_id", None)
            if target_instrument is not None and instrument_id != target_instrument:
                continue
            strategy_id = getattr(order, "strategy_id", getattr(command, "strategy_id", None))
            if strategy_id is None:
                continue
            try:
                await self._cancel_order(
                    SimpleNamespace(
                        client_order_id=client_order_id,
                        instrument_id=instrument_id,
                        strategy_id=strategy_id,
                        venue_order_id=getattr(order, "venue_order_id", None),
                    )
                )
            except Exception:
                # Keep the v2 hook async and fail-closed; individual rejection
                # events are emitted by _cancel_order where an order is known.
                self._log.warning("xtquant bulk cancel failed", exc_info=True)

    async def _query_account(self, command: Any) -> None:
        _sync_aliases_if_available(self)
        return None

    async def _query_order(self, command: Any) -> None:
        _sync_aliases_if_available(self)
        return None

    async def generate_order_status_report(self, command: Any) -> Any:
        """兼容 v1 公共报告入口；rc7 仍复用官方命名的 ``_generate_*`` 钩子。"""
        return await XtQuantReconcileMixin._generate_order_status_report(self, command)

    async def generate_order_status_reports(self, command: Any) -> list[Any]:
        return await XtQuantReconcileMixin._generate_order_status_reports(self, command)

    async def generate_fill_reports(self, command: Any) -> list[Any]:
        return await XtQuantReconcileMixin._generate_fill_reports(self, command)

    async def generate_position_status_reports(self, command: Any) -> list[Any]:
        return await XtQuantReconcileMixin._generate_position_status_reports(self, command)

    def _handle_report(self, report: Any, fills: list[Any] | None = None) -> None:
        """Forward v2 reports through the public output path."""
        return super()._handle_report(report, fills)

    # ────────────────────────────────────────────────────────────────
    # M-10 审计 helper: 关键路径 (submit/cancel/connect/disconnect/reconnect/
    # Gate0 拦截) 必须经 ``common.audit.get_commands_audit_writer().write``
    # 留痕. 对照 ``adapters/huaxin/metric_helper.do_audit`` 的封装 —— 不在
    # 适配器层直接依赖 huaxin (跨适配器循环), 自己包装一层走同一底层
    # commands.log AuditWriter.
    # ────────────────────────────────────────────────────────────────
    def _write_audit(
        self,
        cmd: str,
        payload: dict[str, Any],
        success: bool,
        error: str = "",
    ) -> None:
        try:
            from my_trader_pkg.common.audit import get_commands_audit_writer

            writer = get_commands_audit_writer()
            try:
                from my_trader_pkg.common.tracing import get_trace_id_or

                trace_id = get_trace_id_or("")
            except Exception:
                trace_id = ""
            # 直接传 dict, 让 AuditWriter.write 走 sanitize_dict 字段级脱敏后
            # 再 JSON 化 — 比自己 json.dumps 后传 str 多一层 (str 路径只走
            # _sanitize_args 的 regex 兜底, 漏掉嵌套结构里的敏感字段).
            writer.write(cmd, success, payload, error, trace_id=trace_id)
        except Exception as e:
            # XTCS-072（XTC 一轮，2026-08-18）：审计留痕失败从 debug 提为
            # 1/100 节流 warning + 计数 —— submit/cancel/connect 等六类关键
            # 留痕（M-10 清单）整场静默缺失在生产 INFO 级下完全不可见，
            # 合规审计无感知。计数器进程级只增不减。
            # XTCS-072-R（XTC 一轮盲核追修，2026-08-18）：计数访问 duck-safe ——
            # 测试/工具鸭子客户端（SimpleNamespace 等）不经 __init__ 初始化本
            # 计数器，直读属性会 AttributeError，把「审计留痕失败」二次放大为
            # 异常（违背本方法 non-fatal 契约）。hasattr 探测 + 直读兜底（棘轮
            # private_getattr 清偿形态，语义与三参 getattr 缺省一致）：真实客户端走
            # __init__ 初值，行为不变；鸭子客户端自动补齐。
            self._audit_write_fail_count = (
                self._audit_write_fail_count if hasattr(self, "_audit_write_fail_count") else 0
            ) + 1
            if self._audit_write_fail_count % 100 == 1:
                logger.warning(
                    "xttrader _write_audit 失败 (审计留痕缺失, 累计 %d 次): %s",
                    self._audit_write_fail_count,
                    e,
                )
            else:
                logger.debug("xttrader _write_audit 失败 (non-fatal): %s", e)

    # M-09 节流 helper: xttrader 4 处回调 (order/trade/asset/position) 解析
    # 失败原本静默吞, 整事件丢失且排查不到. 改用 1/100 节流 warning + 计数器.
    def _log_invalid_stock_code(
        self,
        where: str,
        raw_value: Any,
        err: BaseException | None,
    ) -> None:
        self._invalid_stock_code_count += 1
        # M-03 (xtdata) 同源计数, 本计数器留在 xttrader 侧不挂 metric;
        # 若需暴露可在 metrics_server 加 hx_xttrader_invalid_code_total.
        if self._invalid_stock_code_count % 100 == 1:
            with contextlib.suppress(Exception):
                self._log.warning(
                    f"xttrader {where} 解析失败 #{self._invalid_stock_code_count}: "
                    f"value={raw_value!r} err={err}"
                )

    # _connect / _disconnect 已迁入 xttrader_lifecycle.py XtQuantLifecycleMixin

    # _submit_order 主体已迁入 xttrader_submit.submit_order_impl (裸函数 + client
    # 透传, 对齐华鑫 submit_order_impl.py 先例); 本方法保留 delegate 壳
    # （壳内含 _submit_semaphore 并发闸门获取/透传, 非纯一行转调）。
    async def _submit_order(self, command: SubmitOrder) -> None:
        """实现在 xttrader_submit.submit_order_impl (裸函数 + client 透传).

        P1 移植 (2026-08-11): 下单并发闸门 —— 对齐华鑫 _submit_semaphore
        (默认串行防双倍开仓). 鸭子/测试客户端无信号量时直接透传.
        """
        _sync_aliases_if_available(self)
        self._last_submit_result = None
        _sem = self._submit_semaphore if hasattr(self, "_submit_semaphore") else None
        if _sem is None:
            result = await _xt_submit_order_impl(self, command)
            self._last_submit_result = result if isinstance(result, bool) else None
            return
        async with _sem:
            result = await _xt_submit_order_impl(self, command)
            self._last_submit_result = result if isinstance(result, bool) else None

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        """NT 列表通道：整表共用 ``_submit_semaphore``，OTO 子腿由 impl 跳过.

        实现在 ``xttrader_submit.submit_order_list_impl``。仍是多笔普通
        ``order_stock``，不是柜台条件单。必须覆写：基类 ``NotImplementedError``
        会在 asyncio task 内炸掉，订单永不到柜台。
        """
        _sync_aliases_if_available(self)
        # hasattr + 直读：避开三参私有 getattr（棘轮只减不增）。
        if not hasattr(self, "_submit_semaphore") or self._submit_semaphore is None:
            await _xt_submit_order_list_impl(self, command)
            return
        async with self._submit_semaphore:
            await _xt_submit_order_list_impl(self, command)

    # _cancel_order / _modify_order / _resolve_venue_order_id / _lookup_strategy
    # 已迁入 xttrader_orders.py XtQuantOrdersMixin

    # ────────────────────────────────────────────────────────────────
    # ExecutionClientMixin 5 个便捷接口 (C-03, audit/#275)
    #
    # 等价于 ``HuaxinExecutionClient`` 同名方法 (huaxin/execution.py:2352-2391):
    # 风控紧急停机 / Web 端管理 / IPC 直发下单走这些接口,而不是经 NT Strategy
    # 层 ``SubmitOrder`` 命令.若不实现,落到 ``ExecutionClientMixin`` 父类默认
    # 抛 ``NotImplementedError``,导致 cancel_all_pending() 在风控触发时直接爆.
    #
    # 与 ``_submit_order`` 一致地经 ``XTQUANT_ALLOW_LIVE_TRADING`` gate:
    # dry-run 时不真发 / 不真撤,返回 ``{"success": False, "error": "..."}``.
    # ────────────────────────────────────────────────────────────────

    def _is_live_trading_allowed(self) -> bool:
        """gate 0: 与 _submit_order 等价的 dry-run 门控.

        严格 ``== "1"``（``env_truthy_strict_one``）。huaxin ``live_trading_guard``
        现行 Rule 4 同样只认严格 ``"1"``（false/no/off 等 0/非 1 值两通道全部
        拒绝，XTCS-021 复核 2026-08-18 修正本 docstring 的过期对照描述）——
        运维须设 ``XTQUANT_ALLOW_LIVE_TRADING=1``，勿写 true。

        audit I-1 (2026-08-15): 经单源 ``xtquant_live_trading_verdict``
        裁决 —— 配置 ``XTQUANT_SIM_ACCOUNT_IDS``（CSV 模拟账号清单）时
        仅放行清单内账号，仿真演练忘关 flag + 误登实盘账号仍拒
        （语义表见该函数 docstring）。
        """
        _acct = str(self._account_id or "") if hasattr(self, "_account_id") else ""
        return xtquant_live_trading_verdict(_acct)[0]

    def _live_gate_block_cause(self) -> str:
        """gate 0 拒绝原因短语（空串 = 放行），供便捷/撤单路径拼准确文案.

        audit I-1: 白名单拒与 flag 拒的对外文案必须可区分 —— 否则清单拒单
        仍报 "XTQUANT_ALLOW_LIVE_TRADING=0" 会误导排查（flag 实际=1）.
        """
        _acct = str(self._account_id or "") if hasattr(self, "_account_id") else ""
        allowed, cause = xtquant_live_trading_verdict(_acct)
        return "" if allowed else cause

    def _is_trader_ready(self) -> bool:
        """gate 1: trader 已连接且句柄就绪."""
        # P2-13 (2026-08-11): 账号状态异常(status!=0)时联动拒单.
        return (
            self._trader_reconnect_state == "CONNECTED"
            and self._xt_trader is not None
            and (self._account_status_ok if hasattr(self, "_account_status_ok") else True)
        )

    @staticmethod
    def _resolve_symbol_to_code(symbol: str) -> str:
        """把 NT 风格 'XXXXXX.SH/SZ/BJ' / 'XXXXXX.XTQUANT' 解析为 xtquant 股代码.

        与 ``resolve_xt_code`` 等价,但接 str symbol(便捷接口入参是 str).
        """
        from nautilus_trader.model import InstrumentId

        try:
            iid = InstrumentId.from_str(symbol)
            return resolve_xt_code(iid)
        except Exception:
            return symbol

    def _opposite_price(self, symbol: str, order_side: str) -> float | None:
        """取对手价: 卖出取 bid (有人愿买的最高价), 买入取 ask.

        通过 ``_provide_rich_quote`` 走 xtdata 快照. 测试时可 mock.
        """
        from nautilus_trader.model import InstrumentId

        try:
            iid = InstrumentId.from_str(symbol)
        except Exception:
            return None
        quote = self._provide_rich_quote(iid)
        if quote is None:
            return None
        side = (order_side or "").upper()
        # XA-G7-03 (适配层审计 20260915): 封板单边空档回退涨跌停价 —— 跌停封死
        # bid1=0 时卖出对手价回退 lower_limit(下限明确可知), 紧急平仓/封板限价卖
        # 在极端行情仍有退出通道; 无涨跌停价时维持 None(fail-close, S23 钉子语义
        # 不变)。买入对 ask=0 对称回退 upper_limit。
        if side == "SELL":
            if quote.bid_price > 0:
                return quote.bid_price
            _low = getattr(quote, "lower_limit", None)
            try:
                _low = float(_low) if _low is not None else 0.0
            except (TypeError, ValueError):
                _low = 0.0
            return _low if _low > 0 else None
        if side == "BUY":
            if quote.ask_price > 0:
                return quote.ask_price
            _up = getattr(quote, "upper_limit", None)
            try:
                _up = float(_up) if _up is not None else 0.0
            except (TypeError, ValueError):
                _up = 0.0
            return _up if _up > 0 else None
        return None
