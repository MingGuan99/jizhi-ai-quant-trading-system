"""rc7 LiveNode 装配接缝（单路径，无 1.231 ``TradingNode`` 分支）.

NautilusTrader 2.0.0rc7 用 ``LiveNode`` / ``LiveNodeBuilder`` 取代了 1.231 的
``TradingNode`` 与 ``add_*_client_factory`` 注册方法。本模块把 rc7 装配所需的
公共接缝收在一处（装配封装 / 工厂名匹配 / 缺失工厂聚合校验 / 合成合约投递），
不再保留任何 1.231 版本探测或旧入口翻译：

- 旧 ``is_rc7_runtime()`` 双栈探测已删除（P1-b 起 rc7 是唯一受支持运行时）；
- 旧 ``TradingNode`` 直连、``node.trader`` 兼容视图已删除；
- 旧 ``SandboxLiveExecClientFactory`` / 1.231 Sandbox Python 子类路径已删除。

通道、CTP、paper/sim 行为由各自的装配代码保持，本模块只做 rc7 公共契约接线。
"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from nautilus_trader.common import Clock
    from nautilus_trader.config import DataClientConfig
    from nautilus_trader.live import ClientCache

logger = logging.getLogger(__name__)

#: rc7 合成合约（A 股手工构造的 Equity）投递客户端的注册键。
SYNTHETIC_INSTRUMENT_CLIENT_KEY = "A_SHARE_INSTR"


def client_factory_name(client_key: str) -> str:
    """客户端配置键 → 工厂名（rc7 ``configured_clients`` 的 ``"-"`` 前缀匹配）.

    ``HUAXIN-{account}`` 等多账户键按前缀找到 ``HUAXIN`` 工厂，故工厂映射校验
    必须用同一口径，不能整键精确匹配。
    """

    return str(client_key).partition("-")[0]


def missing_client_factories(
    config: Any,
    data_factories: dict[str, Any],
    exec_factories: dict[str, Any],
) -> dict[str, list[str]]:
    """列出 config 中缺少工厂的 client 键（装配前 fail-closed 聚合校验）。

    rc7 ``LiveNodeBuilder.from_config`` 只会对**第一个**缺失 client 抛
    ``ValueError``；此处按同一前缀口径一次性聚合出全部缺口，便于启动期一次看清
    是哪个通道/venue 没注册工厂。
    """

    data_clients = getattr(config, "data_clients", None) or {}
    exec_clients = getattr(config, "exec_clients", None) or {}
    missing_data = sorted(
        str(key) for key in data_clients if client_factory_name(key) not in data_factories
    )
    missing_exec = sorted(
        str(key) for key in exec_clients if client_factory_name(key) not in exec_factories
    )
    missing: dict[str, list[str]] = {}
    if missing_data:
        missing["data"] = missing_data
    if missing_exec:
        missing["exec"] = missing_exec
    return missing


def split_sandbox_exec_clients(
    exec_clients: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """把 exec client 配置拆成「普通 factory」与「Sandbox 模拟 client」两组。

    rc7 的 ``LiveNodeConfig.exec_clients`` 只接受普通 exec factory 对应的配置；
    Sandbox（paper / 纸交易 sidecar）必须从 config 摘出，改经
    ``LiveNodeBuilder.add_simulated_exec_client`` 注册——本模块统一经
    ``engine_assembly.build_rc7_live_node_builder(..., simulated_exec_clients=...)``
    完成。

    判据用配置的**真实类型**（``SandboxExecutionClientConfig``）而非键名：
    键在 paper 模式是 venue（SH/SZ/BJ）、sidecar 模式也是 venue，但真实通道
    client 配置与 Sandbox 配置可能同名场景应由类型决定，避免误摘真实通道。
    """

    from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig

    standard: dict[str, Any] = {}
    simulated: dict[str, Any] = {}
    for name, config in (exec_clients or {}).items():
        if isinstance(config, SandboxExecutionClientConfig):
            simulated[str(name)] = config
        else:
            standard[str(name)] = config
    return standard, simulated


class LiveNodeAssembly:
    """rc7 节点装配封装（``LiveNodeBuilder`` → ``LiveNode``）.

    工厂/策略/actor/执行算法均先登记到本封装，``build()`` 时按 rc7 公共契约
    一次性交给 ``LiveNodeBuilder.from_config`` / ``add_data_client`` /
    ``add_simulated_exec_client``，再构建 ``LiveNode`` 并把排队项注册进去。
    """

    def __init__(self, name: str, config: Any) -> None:
        self._builder_name = name
        self._config = config
        self._strategies: list[Any] = []
        self._actors: list[Any] = []
        self._exec_algorithms: list[Any] = []
        self._node: Any = None
        self._builder: Any = None
        self._data_factories: dict[str, Any] = {}
        self._exec_factories: dict[str, Any] = {}
        # rc8 LiveNode 不公开 data/exec client 注册表。装配期由工厂出口捕获真 client，
        # 供应用层 venue routing 接缝读取；不把 NT 私有 kernel 暴露回业务层。
        self.runtime_data_clients: dict[str, Any] = {}
        self.runtime_exec_clients: dict[str, Any] = {}
        # 追加 data client（不在 ``LiveNodeConfig.data_clients`` 里的客户端，
        # 例如合成合约投递源）：builder 阶段经公共 ``LiveNodeBuilder.add_data_client`` 注册。
        self._extra_data_clients: dict[str, tuple[Any, Any]] = {}
        # 沙箱模拟 exec client：name -> (factory, config)。它们不进
        # ``LiveNodeConfig.exec_clients``，build() 时经 ``add_simulated_exec_client`` 注册。
        self._simulated_exec_clients: dict[str, tuple[Any, Any]] = {}

    @property
    def portfolio(self) -> Any:
        """rc7 ``LiveNode.portfolio``（``_portfolio`` 旧读面已删除）。"""

        return self._node.portfolio

    def add_data_client_factory(self, name: str, factory: Any) -> Any:
        if self._node is not None:
            raise RuntimeError("数据客户端工厂必须在 build() 之前注册")
        self._data_factories[name] = factory
        return self

    def add_exec_client_factory(self, name: str, factory: Any) -> Any:
        if self._node is not None:
            raise RuntimeError("执行客户端工厂必须在 build() 之前注册")
        self._exec_factories[name] = factory
        return self

    def add_extra_data_client(self, name: str, factory: Any, config: Any) -> Any:
        """注册**不在** ``LiveNodeConfig.data_clients`` 里的追加 data client。

        rc7 ``LiveNodeBuilder.from_config`` 只为 config 中声明的 client 建实例；
        合成合约投递这类「纯本地、无 config 键」的客户端必须经公共
        ``LiveNodeBuilder.add_data_client(name, factory, config)`` 追加。
        与其它工厂同一延迟契约：只能在 :meth:`build` 之前登记。
        """

        if self._node is not None:
            raise RuntimeError("追加 data client 必须在 build() 之前登记")
        self._extra_data_clients[str(name)] = (factory, config)
        return self

    def add_simulated_exec_client(self, name: str, factory: Any, config: Any) -> Any:
        """注册 rc7 沙箱模拟执行客户端（paper / 纸交易 sidecar 专用）。

        rc7 原生 Sandbox 不是普通 exec factory：传 ``exec_factories`` 会报
        ``NotImplementedError: No execution factory extractor registered for
        'SANDBOX'``，必须经 ``LiveNodeBuilder.add_simulated_exec_client``。
        注册延迟到 :meth:`build`，只登记不启动。
        """

        if self._node is not None:
            raise RuntimeError("模拟执行客户端必须在 build() 之前注册")
        self._simulated_exec_clients[name] = (factory, config)
        return self

    def add_strategy(self, strategy: Any) -> Any:
        self._strategies.append(strategy)
        if self._node is not None:
            self._node.add_strategy(strategy)
        return self

    def add_actor(self, actor: Any) -> Any:
        self._actors.append(actor)
        if self._node is not None:
            self._node.add_actor(actor)
        return self

    def add_exec_algorithm(self, exec_algorithm: Any) -> Any:
        """注册 rc7 执行算法（``LiveNode.add_exec_algorithm``）。"""

        if self._node is not None:
            self._node.add_exec_algorithm(exec_algorithm)
        else:
            self._exec_algorithms.append(exec_algorithm)
        return self

    def build(self) -> Any:
        if self._node is None:
            missing = missing_client_factories(
                self._config, self._data_factories, self._exec_factories
            )
            if missing:
                # 显式 fail-closed：rc7 原生只报第一个缺失 client，这里一次列全。
                raise RuntimeError(
                    "节点装配缺少客户端工厂（需在 build() 前注册）: "
                    f"data={missing.get('data', [])} exec={missing.get('exec', [])}"
                )
            # 统一走 engine_assembly 的 rc7 builder 入口：与独立 paper 入口
            # 共用同一聚合预校验 + ``simulated_exec_clients`` 注册实现。
            from my_trader_pkg.engine.engine_assembly import (
                build_rc7_live_node_builder,
            )

            captured_data: dict[str, Any] = {}
            captured_exec: dict[str, Any] = {}
            restorers: list[tuple[Any, Any]] = []

            def _capture_factory(factory: Any, target: dict[str, Any]) -> None:
                """临时包装工厂 create，记录 rc8 builder 真正构造的 client。"""

                original = getattr(factory, "create", None)
                if not callable(original):
                    return

                def _create(*args: Any, **kwargs: Any) -> Any:
                    client = original(*args, **kwargs)
                    name = kwargs.get("name")
                    if name is None and len(args) > 1:
                        name = args[1]
                    if name is None:
                        name = getattr(client, "client_id", None) or getattr(client, "id", None)
                    target[str(name or "")] = client
                    return client

                try:
                    factory.create = staticmethod(_create)
                except (AttributeError, TypeError):
                    # 某些第三方扩展工厂的 ``create`` 属性只读；这类工厂仍按
                    # rc8 公共契约正常装配，但不能强行改写其类型对象。
                    return
                restorers.append((factory, original))

            for _factory in self._data_factories.values():
                _capture_factory(_factory, captured_data)
            for _factory in self._exec_factories.values():
                _capture_factory(_factory, captured_exec)
            try:
                self._builder = build_rc7_live_node_builder(
                    self._builder_name,
                    config=self._config,
                    data_factories=self._data_factories,
                    exec_factories=self._exec_factories,
                    simulated_exec_clients=self._simulated_exec_clients,
                )
                # config 之外的追加 data client（合成合约投递等）：rc7 公共
                # ``add_data_client`` 契约，必须在 ``build()`` 之前逐个挂上。
                for extra_name, (extra_factory, extra_config) in self._extra_data_clients.items():
                    self._builder = self._builder.add_data_client(
                        extra_name, extra_factory, extra_config
                    )
                self._node = self._builder.build()
            finally:
                for _factory, _original in reversed(restorers):
                    _factory.create = staticmethod(_original)
            self.runtime_data_clients = captured_data
            self.runtime_exec_clients = captured_exec
            for strategy in self._strategies:
                self._node.add_strategy(strategy)
            for actor in self._actors:
                self._node.add_actor(actor)
            for exec_algorithm in self._exec_algorithms:
                self._node.add_exec_algorithm(exec_algorithm)
        return self._node

    @property
    def cache(self) -> Any:
        return self._node.cache

    @property
    def is_running(self) -> bool:
        return bool(self._node is not None and self._node.is_running)

    def strategies(self) -> Iterable[Any]:
        return tuple(self._strategies)

    def actors(self) -> Iterable[Any]:
        """已登记 actor 对象序列（只读快照，供诊断采集读 ``.state.name``）。"""
        return tuple(self._actors)

    def exec_algorithms(self) -> Iterable[Any]:
        """已登记执行算法对象序列（只读快照，供诊断采集读 ``.state.name``）。"""
        return tuple(self._exec_algorithms)

    async def stop_async(self) -> Any:
        """rc7 停止入口：经 ``node.handle().stop()`` 发停止信号.

        rc7 的 ``LiveNode.stop()`` 在 ``run_async()`` 驱动时**不可直调**（抛
        ``RuntimeError: LiveNode is being run by run_async``），必须经
        ``node.handle().stop()`` 发停止信号（生产入口与关停通知同款路径）；
        否则关停只剩 warning、节点永不退出，要靠 watchdog 强杀。空闲态下
        ``handle().stop()`` 同样是幂等无副作用的。
        """

        if self._node is None:
            return None
        handle = self._node.handle()
        stopper = getattr(handle, "stop", None)
        result = stopper() if callable(stopper) else self._node.stop()
        if inspect.isawaitable(result):
            return await result
        return result

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if self._node is None:
            raise AttributeError(name)
        return getattr(self._node, name)


#: 运行期按需构造合成合约：入参为 InstrumentId 字符串，返回应送入 DataEngine 的
#: NT ``Instrument`` 序列（可含同标的的别名 venue 副本）；不可构造时返回空序列。
SyntheticInstrumentBuilder = Callable[[str], Sequence[Any]]


def make_synthetic_instrument_factory(
    instruments: Sequence[Any],
    *,
    build_on_request: SyntheticInstrumentBuilder | None = None,
) -> Any:
    """构造 rc7 合成合约投递工厂（``DataClientFactory`` 实例）。

    rc7 ``Cache`` 已移除 ``add_instrument``，且 ``LiveNode`` 没有公开的合约写入口
    —— **DataEngine 的 instrument 事件是唯一公开落 cache 路径**。工厂在
    ``_connect`` 时把合约经 ``_handle_instrument`` 送入 DataEngine；node 的客户端
    连接先于策略 ``on_start``，因此策略启动时 ``cache.instrument()`` 已可读。

    运行期补注册（2026-11-24）：启动标的之外的 A 股（如前端临时查看的个股）不在
    cache，行情桥接因此不订阅、界面「行情断流」。给出 ``build_on_request`` 时，本
    客户端响应 ``request_instrument``：按需构造合成合约送入 DataEngine，并以
    ``InstrumentResponse`` 结束该请求。运行期补注册的合约一律登记为只供行情
    （``adapters/common/market_only_instruments``），风控与策略桥接据此拒单。

    不覆盖真值：逐个先查 ``ClientCache.instrument()``，已存在（真 provider 注册）
    的一律跳过。

    Parameters
    ----------
    instruments : Sequence[Any]
        NT ``Instrument`` 实例（本项目为手工构造的 ``Equity``）。
    build_on_request : SyntheticInstrumentBuilder | None
        运行期按需构造器；``None`` 时运行期请求只回已在 cache / 启动登记的合约，
        其余告警后不回包（不合成、不登记）。

    Returns
    -------
    DataClientFactory
        rc7 ``nautilus_trader.live.clients.DataClientFactory`` 子类实例。
    """

    from nautilus_trader.live.clients import DataClient, DataClientFactory

    pending = tuple(instruments)

    class _SyntheticInstrumentDataClient(DataClient):
        """投递合成合约、不订阅行情也不连柜台的 data client。"""

        def __init__(self, **kwargs: Any) -> None:
            self._pending_instruments = pending
            self._build_on_request = build_on_request
            super().__init__(**kwargs)

        async def _request_instrument(self, request: Any) -> None:
            from my_trader_pkg.adapters.common.market_only_instruments import mark_market_only

            iid = request.instrument_id
            target = self.cache.instrument(iid)
            startup = {instrument.id: instrument for instrument in self._pending_instruments}
            if target is None and iid in startup:
                # 启动标的已在 connect 期投递但尚未落 cache（入队异步，启动期竞态）：
                # 只重投、不登记只供行情 —— 启动标的必须保持可交易。
                target = startup[iid]
                self._handle_instrument(target)
            elif target is None and self._build_on_request is not None:
                for instrument in self._build_on_request(str(iid)):
                    if self.cache.instrument(instrument.id) is not None:
                        continue
                    # 用户裁决（2026-11-24）：运行期补注册只供行情、不可下单。
                    # 先登记再送入 DataEngine，杜绝「已在 cache、未登记」的窗口。
                    mark_market_only(str(instrument.id))
                    self._handle_instrument(instrument)
                    if instrument.id == iid:
                        target = instrument
            if target is None:
                # 不可合成（非股票代码段等）：不回包，请求方按「未注册」处理，
                # 绝不伪造合约。
                logger.warning("合成合约按需注册跳过：%s 不在可合成范围", iid)
                return
            from nautilus_trader.live import InstrumentResponse

            self._handle_response(
                InstrumentResponse(
                    client_id=self.client_id,
                    instrument_id=iid,
                    data=target,
                    correlation_id=request.request_id,
                    ts_init=self.clock.timestamp_ns(),
                )
            )
            logger.info("合成合约按需注册：%s 已送入 DataEngine", iid)

        async def _connect(self) -> None:
            registered = 0
            for instrument in self._pending_instruments:
                if self.cache.instrument(instrument.id) is not None:
                    continue
                self._handle_instrument(instrument)
                registered += 1
            logger.info(
                "rc7 合成合约投递: %d 个 instrument 已送入 DataEngine（跳过已有真值 %d 个）",
                registered,
                len(self._pending_instruments) - registered,
            )

        async def _disconnect(self) -> None:
            return None

    class _SyntheticInstrumentFactory(DataClientFactory):
        # rc7 基类 DataClientFactory.create 是 staticmethod（同步 keyword-only），
        # 覆盖必须同形；此前写成实例方法破坏 LSP 且被 mypy [override] 判红。
        @staticmethod
        def create(
            *,
            name: str,
            config: DataClientConfig,
            cache: ClientCache,
            clock: Clock,
        ) -> DataClient:
            return _SyntheticInstrumentDataClient(
                name=name, config=config, cache=cache, clock=clock
            )

    return _SyntheticInstrumentFactory()


def add_synthetic_instrument_data_client(
    assembly: LiveNodeAssembly,
    instruments: Sequence[Any],
    *,
    client_key: str = SYNTHETIC_INSTRUMENT_CLIENT_KEY,
    build_on_request: SyntheticInstrumentBuilder | None = None,
) -> bool:
    """把合成合约投递客户端登记到尚未 build 的 rc7 节点装配上。"""

    if not instruments:
        return False
    from nautilus_trader.live import DataClientConfig

    factory = make_synthetic_instrument_factory(instruments, build_on_request=build_on_request)
    assembly.add_extra_data_client(client_key, factory, DataClientConfig())
    return True


__all__ = [
    "LiveNodeAssembly",
    "SYNTHETIC_INSTRUMENT_CLIENT_KEY",
    "SyntheticInstrumentBuilder",
    "add_synthetic_instrument_data_client",
    "client_factory_name",
    "make_synthetic_instrument_factory",
    "missing_client_factories",
    "split_sandbox_exec_clients",
]
