"""CTP 客户端工厂与配置(M1b #19:正式接 NautilusTrader 装配).

对齐 ``adapters/huaxin/factories.py`` / ``adapters/xtquant/factories.py`` 的工厂模式:
引擎装配期经 ``node.add_data_client_factory`` / ``add_exec_client_factory`` 注册
(草案 §12),``node.build()`` 时 rc8 NT 以关键字 ``name/config/cache/clock`` 调
``Factory.create``(exec 另传 ``trader_id``);msgbus 不再注入——rc8 把 msgbus 移至
节点级 ``LiveNodeBuilder.with_msgbus_config`` / ``with_external_msgbus_factory``。

Config 继承 NT ``LiveExecClientConfig`` / ``LiveDataClientConfig``(frozen/kw_only,
msgspec Struct)——与 huaxin/xtquant 一致,使 ``TradingNodeConfig`` 能正确校验;
凭证字段 ``__repr__`` 脱敏。**无 nautilus 环境**回退为纯 ``dataclass`` + stub 工厂
(保持最小环境可 import,对齐 execution/live_data_client 的 import-guard)。

**门控**:``allow_live_trading_env`` 默认 ``"CTP_ALLOW_LIVE_TRADING"``,独立于
华鑫 / xtquant;真实交易须该环境变量严格 ``=1``(``live_trading_guard``)。
通道启用门控(``CTP_DATA_ENABLED`` / ``CTP_TRADER_ENABLED``)与资金门控正交。
"""

from __future__ import annotations

import logging
from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from nautilus_trader.common import Cache
    from typing import Any as LiveClock
    from nautilus_trader.common import MessageBus
    from nautilus_trader.live.data_client import LiveMarketDataClient
    from nautilus_trader.live.execution_client import LiveExecutionClient


logger = logging.getLogger(__name__)

# rc7 public adapter surface: clients/factory bases moved out of the v1
# ``live.*_client`` and ``live.factories`` modules.  Resolve rc7 first and
# retain the project fallback for the pinned 1.231 runtime.  The rc7-only
# exports are resolved dynamically so the probe stays a runtime capability
# check (the 1.231 wheel does not export these names statically either).
# The explicit ``Any`` declarations keep the resolved classes usable as base
# classes for the config/factory definitions below.
LiveDataClientConfig: Any
LiveExecClientConfig: Any
LiveDataClientFactory: Any
LiveExecClientFactory: Any
try:  # pragma: no cover - selected by installed Nautilus version
    _nt_config_mod = import_module("nautilus_trader.config")
    _nt_clients_mod = import_module("nautilus_trader.live.clients")
    LiveDataClientConfig = _nt_config_mod.DataClientConfig
    LiveExecClientConfig = _nt_config_mod.ExecutionClientConfig
    LiveDataClientFactory = _nt_clients_mod.DataClientFactory
    LiveExecClientFactory = _nt_clients_mod.ExecutionClientFactory

    # Rust ``pyclass`` bases reject msgspec/dataclass class keywords used by
    # the v1 declarations.  These thin Python bases consume those keywords and
    # apply dataclass fields so CTP credentials remain available to factories.
    from dataclasses import dataclass

    class _Rc7DataClientConfig(LiveDataClientConfig):
        def __init_subclass__(cls, **kwargs: Any) -> None:
            kwargs.pop("frozen", None)
            kwargs.pop("kw_only", None)
            super().__init_subclass__(**kwargs)
            dataclass(cls, frozen=True, kw_only=True)

    class _Rc7ExecClientConfig(LiveExecClientConfig):
        def __init_subclass__(cls, **kwargs: Any) -> None:
            kwargs.pop("frozen", None)
            kwargs.pop("kw_only", None)
            super().__init_subclass__(**kwargs)
            dataclass(cls, frozen=True, kw_only=True)

    LiveDataClientConfig = _Rc7DataClientConfig
    LiveExecClientConfig = _Rc7ExecClientConfig
except (ImportError, AttributeError) as exc:  # pragma: no cover - 运行时损坏即 fail-closed
    raise ImportError(
        "rc7 NautilusTrader 公共适配面缺失（DataClientConfig/ExecutionClientConfig/"
        "DataClientFactory/ExecutionClientFactory 必须由 rc7 提供）"
    ) from exc

# 凭证字段(__repr__ 脱敏,禁明文入日志/快照)
_SENSITIVE_FIELDS: frozenset[str] = frozenset({"password", "auth_code"})


def _redact_repr(obj: Any) -> str:
    safe = {}
    slots = getattr(obj.__class__, "__slots__", ())
    for f_name in slots if slots else dir(obj):
        if f_name.startswith("_"):
            continue
        try:
            val = getattr(obj, f_name)
        except AttributeError:
            logger.debug("脱敏 repr 跳过不可读字段: field=%r", f_name, exc_info=True)
            continue
        if callable(val):
            continue
        safe[f_name] = "<redacted>" if f_name in _SENSITIVE_FIELDS else val
    return f"{obj.__class__.__name__}({safe})"


class CtpExecClientConfig(LiveExecClientConfig):
    """CTP 执行客户端配置(凭证由用户/经纪商在部署时提供,走 env 不落 yaml)。

    ``venue`` 仅作 ClientId 占位(NT 单 client 必须绑一个 venue);真实下单
    venue 走 InstrumentId.venue(SHFE/DCE/CZCE/CFFEX/INE/GFEX),经 venue_router
    alias。期货 OmsType.HEDGING / AccountType.MARGIN 硬编码在 CtpExecutionClient,
    不经 config 传(对齐 xtquant 删死字段)。
    """

    trader_front: str = ""  # 交易前置地址 tcp://...:port
    broker_id: str = ""
    user_id: str = ""
    password: str = ""
    investor_id: str = ""  # M1b 预留:connection 用 user_id 兼任 InvestorID,create 暂未透传
    app_id: str = ""  # 穿透式监管:终端认证 AppID(TTS 可空)
    auth_code: str = ""  # 穿透式监管:终端认证 AuthCode(TTS 可空)
    venue: str = "CTP"
    flow_path: str = (
        ""  # 审计 INT-6:.con 流目录,create 已透传到 client→connection(空→默认 td_<user_id>)
    )
    # 补-1:私有/公有流订阅续传模式(CTP_TERT_RESUME=1)。私有流(订单/成交回报)是**交易**
    # 通道概念,故配置落在 exec config 并透传到 CtpTraderConnection。RESUME 续传断线期回报,
    # 避免 SDK 自动重连后丢失断线期间柜台产生的报单/成交回报(资金安全)。env
    # CTP_SUBSCRIBE_RESUME_MODE 经 node_builder._build_ctp_exec_config 注入。
    subscribe_resume_mode: int = 1
    # 审计 G1:下单频率限流(令牌桶,默认 0=关闭,零行为变更)。运维按经纪商报单频率限制
    # 经 env CTP_ORDER_THROTTLE_PER_SEC / CTP_ORDER_THROTTLE_BURST opt-in,透传到
    # CtpTraderConnection.insert_order(ReqOrderInsert 唯一咽喉)防流控被拒/断线。
    order_throttle_per_sec: float = 0.0
    order_throttle_burst: int = 0
    # 审计 G2:连接降级拒新单阈值(秒,默认 0=关闭)。SDK 持续重连失败、前置断开超此秒数
    # 未恢复 → insert_order fail-closed 拒新单(env CTP_RECONNECT_DEGRADED_AFTER_SEC)。
    degraded_after_sec: float = 0.0
    allow_live_trading_env: str = "CTP_ALLOW_LIVE_TRADING"

    def __repr__(self) -> str:
        return _redact_repr(self)


class CtpDataClientConfig(LiveDataClientConfig):
    """CTP 行情客户端配置。``venue`` 作 ClientId 占位(同 exec)。"""

    md_front: str = ""  # 行情前置地址
    broker_id: str = ""
    user_id: str = ""
    password: str = ""
    flow_path: str = ""  # 审计 INT-6:.con 流基目录,create 已透传到 client→md connection(空→默认)
    venue: str = "CTP"
    connect_timeout_sec: float = 15.0

    def __repr__(self) -> str:
        return _redact_repr(self)


class CtpLiveExecClientFactory(LiveExecClientFactory):
    """构造 :class:`CtpExecutionClient` 给 TradingNode(M1b #19)。"""

    @staticmethod
    def create(
        loop: Any = None,
        name: str | None = None,
        config: CtpExecClientConfig | None = None,
        msgbus: MessageBus | None = None,
        cache: Cache | None = None,
        clock: LiveClock | None = None,
        trader_id: Any = None,
    ) -> LiveExecutionClient:
        # 延迟 import:无 nautilus/openctp 时不在模块级崩溃(对齐 huaxin:232)
        try:
            from nautilus_trader.model import ClientId, Venue
        except ImportError:  # rc7 public model surface
            from nautilus_trader.model import ClientId, Venue

        from my_trader_pkg.adapters.ctp.execution import CtpExecutionClient

        # TraderId 须含 '-'(NT Rust 硬约束);name='CTP' 无 '-',从 msgbus 取全局 trader_id。
        if config is None:
            raise TypeError("config is required")
        if name is None:
            name = "CTP"
        if trader_id is None and msgbus is not None:
            trader_id = msgbus.trader_id
        return CtpExecutionClient(
            broker_id=config.broker_id,
            user_id=config.user_id,
            password=config.password,
            trader_front=config.trader_front,
            app_id=config.app_id,
            auth_code=config.auth_code,
            subscribe_resume_mode=config.subscribe_resume_mode,
            order_throttle_per_sec=config.order_throttle_per_sec,
            order_throttle_burst=config.order_throttle_burst,
            degraded_after_sec=config.degraded_after_sec,
            flow_path=config.flow_path,  # 审计 INT-6:透传 .con 流目录(原孤儿配置已接通)
            trader_id=trader_id,
            clock=clock,
            loop=loop,
            client_id=ClientId(name),
            venue=Venue(config.venue),
            msgbus=msgbus,
            cache=cache,
            config=config,
        )


class CtpLiveDataClientFactory(LiveDataClientFactory):
    """构造 :class:`CtpLiveMarketDataClient` 给 TradingNode(M1b #19)。

    ``exec_client`` 留 ``None``,装配层(engine_assembly)在 build 后用
    ``set_exec_client`` 回填(两个 client 由独立工厂 create,create 时拿不到对方)。
    """

    @staticmethod
    def create(
        loop: Any = None,
        name: str | None = None,
        config: CtpDataClientConfig | None = None,
        msgbus: MessageBus | None = None,
        cache: Cache | None = None,
        clock: LiveClock | None = None,
    ) -> LiveMarketDataClient:
        if config is None:
            raise TypeError("config is required")
        if name is None:
            name = "CTP"
        # 供给端类型经 ``provider_cls: Any`` 中转绑定（对齐 #9780 手法）。
        provider_cls: Any
        try:
            from nautilus_trader.live import InstrumentProvider

            provider_cls = InstrumentProvider
        except ImportError:  # rc7 public provider location (dynamic for 1.231 stubs)
            from importlib import import_module

            provider_cls = import_module("nautilus_trader.live.providers").InstrumentProvider
        try:
            from nautilus_trader.model import ClientId, Venue
        except ImportError:  # rc7 public model surface
            from nautilus_trader.model import ClientId, Venue

        from my_trader_pkg.adapters.ctp.live_data_client import CtpLiveMarketDataClient

        # rc8 装配期只注入 name/config/cache/clock（exec 另有 trader_id），不再注入
        # msgbus（msgbus 移至节点级 LiveNodeBuilder.with_msgbus_config /
        # with_external_msgbus_factory，rc7+ Component 由节点注入）。对齐 xtquant
        # 工厂在 #10013 的处理：msgbus 形参保留为可选并原样透传（仅 1.231 旧调用
        # 形状消费该值）；cache 缺席仍 fail-closed，不把 None 透传给要求
        # 非 Optional 的客户端构造。
        if cache is None:
            raise TypeError("cache is required")
        return CtpLiveMarketDataClient(
            loop,
            ClientId(name),
            Venue(config.venue),
            msgbus,
            cache,
            clock,
            provider_cls(),
            broker_id=config.broker_id,
            user_id=config.user_id,
            password=config.password,
            md_front=config.md_front,
            exec_client=None,  # 装配后由 set_exec_client 回填
            connect_timeout_sec=config.connect_timeout_sec,
            flow_path=config.flow_path,  # 审计 INT-6:透传 .con 流基目录(原孤儿配置已接通)
            config=config,
        )


__all__ = [
    "CtpDataClientConfig",
    "CtpExecClientConfig",
    "CtpLiveDataClientFactory",
    "CtpLiveExecClientFactory",
]
