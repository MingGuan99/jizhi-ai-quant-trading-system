"""迅投 QMT xtquant 适配器 Factory + Config（rc8 单路径）.

注意：
- 顶层只导入不依赖 xtquant 的类型
- XtQuantLiveExecClient 在 create() 内延迟导入（Linux 安全）
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from nautilus_trader.config import DataClientConfig
from nautilus_trader.config import ExecutionClientConfig
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import ExecutionClientFactory
from nautilus_trader.model import Venue

from my_trader_pkg.common.bigqmt_redis_auth import resolve_bigqmt_redis_password

from ._nt_compat import AccountType, ClientId, InstrumentProvider, OmsType

#: rc8 config/factory 边界（1.231 子模块布局、v1 类族与版本分支已删除）。
LiveDataClientConfig = DataClientConfig
LiveExecClientConfig = ExecutionClientConfig
LiveDataClientFactory = DataClientFactory
LiveExecClientFactory = ExecutionClientFactory


def _config_value(config: Any, name: str, default: Any = None, *aliases: str) -> Any:
    """读取工厂配置属性，兼容 ConfigManager 注入的别名字段。"""
    for key in (name, *aliases):
        value = getattr(config, key, None)
        if value is not None:
            return value
    return default


def _backend_for(config: Any) -> str:
    """返回单一 canonical backend；空值保持历史 direct profile。"""
    value = _config_value(config, "backend", "")
    if not str(value).strip():
        from . import xtquant_backend

        value = xtquant_backend()
    backend = str(value or "").strip().lower()
    if backend in {"", "direct", "xtquant", "miniqmt", "xtquant_direct"}:
        return "direct"
    if backend in {"bigqmt_rpc", "bigqmt"}:
        return "bigqmt_rpc"
    raise ValueError(f"不支持的 xtquant backend: {value!r}")


def _domain_profile(config: Any, domain: str) -> str:
    """解析显式域 profile；旧字段只作兼容别名，不做隐式跨域回退。"""
    if domain == "data":
        value = _config_value(config, "data_profile", None, "data_provider")
        aliases = {
            "miniquote_xtdata": "miniquote_xtdata",
            "miniquote_xtdata_realtime": "miniquote_xtdata",
            "miniqmt_xtdata": "miniquote_xtdata",
            "bigqmt_rpc": "bigqmt_rpc",
            "bigqmt": "bigqmt_rpc",
        }
    else:
        value = _config_value(config, "execution_profile", None, "execution_backend")
        aliases = {"bigqmt_rpc": "bigqmt_rpc", "bigqmt": "bigqmt_rpc", "direct": "direct"}
    if value is None or not str(value).strip():
        backend = _backend_for(config)
        if domain == "data" and backend == "bigqmt_rpc":
            raise ValueError(
                "BigQMT execution profile 必须显式配置 MiniQMT data_profile；"
                "禁止从 backend 推导 BigQMT 行情 profile"
            )
        return "bigqmt_rpc" if backend == "bigqmt_rpc" else "direct"
    canonical = aliases.get(str(value).strip().lower())
    if canonical is None:
        raise ValueError(f"不支持的 xtquant {domain} profile: {value!r}")
    if domain == "data" and canonical == "bigqmt_rpc":
        raise ValueError("BigQMT 仅允许 execution_profile；data_profile 禁止使用 bigqmt_rpc")
    return canonical


def _validate_miniquote_quote_data_port(config: Any, quote_data_port: Any | None) -> None:
    """验证执行域注入的行情端口确实是受控 MiniQMT xtdata 只读端口。"""
    if quote_data_port is None:
        return
    if _domain_profile(config, "data") != "miniquote_xtdata":
        raise ValueError("quote_data_port 必须绑定显式 MiniQMT data_profile")
    if getattr(quote_data_port, "domain", None) != "data":
        raise ValueError("quote_data_port domain 必须为 data")
    if getattr(quote_data_port, "source_profile", None) != "miniquote_xtdata":
        raise ValueError("quote_data_port source_profile 必须为 miniquote_xtdata")
    required = (
        "connect",
        "disconnect",
        "snapshot_quote",
        "get_instrument_detail",
        "get_dividend_factors",
    )
    missing = [name for name in required if not callable(getattr(quote_data_port, name, None))]
    if missing:
        raise ValueError(f"quote_data_port 缺少 MiniQMT 生命周期/行情能力: {missing}")


def _redis_client_from_config(config: Any) -> Any:
    """按显式注入优先构造 Redis 客户端，不在模块导入期引入 redis。"""
    client = config.redis_client
    if client is not None:
        return client() if callable(client) and not hasattr(client, "xadd") else client

    url = config.redis_url
    host = config.redis_host
    port = config.redis_port
    db = config.redis_db
    password = config.redis_password
    # 口令引用语义唯一实现见 common.bigqmt_redis_auth（launcher 启动期 Redis 体检同源复用）；
    # 未配置任何引用时返回 None，沿用上面的显式口令。
    resolved = resolve_bigqmt_redis_password(config.redis_password_ref, config.password_env)
    if resolved is not None:
        password = resolved
    try:
        import redis
    except ImportError as exc:
        raise RuntimeError("BigQMT backend 需要显式 redis_client，或安装可选 redis 依赖") from exc
    try:
        if str(url).strip():
            kwargs = {"password": password} if password is not None else {}
            return redis.Redis.from_url(str(url), **kwargs)
        return redis.Redis(host=str(host), port=int(port), db=int(db), password=password)
    except Exception as exc:
        raise RuntimeError("BigQMT Redis 客户端构造失败") from exc


def _bigqmt_transport(config: Any, *, domain: str, name: str) -> Any:
    """构造一个 domain 隔离的 RedisStreamsTransport。"""
    from .bigqmt_rpc import CursorStore, Domain, RedisStreamsTransport

    transport_name = "data_transport" if domain == "data" else "execution_transport"
    explicit = getattr(config, transport_name, None)
    if explicit is not None:
        actual_domain = getattr(explicit, "domain", None)
        if actual_domain is not None and str(actual_domain).lower() not in {
            domain,
            f"domain.{domain}",
        }:
            raise ValueError(f"BigQMT {domain} transport domain 不匹配: {actual_domain!r}")
        return explicit

    client = _redis_client_from_config(config)
    bridge_id = str(config.bridge_id or "").strip()
    account_id = str(config.account_id or "").strip()
    client_id = str(config.client_id or name).strip()
    namespace = str(config.redis_namespace or "bigqmt").strip()
    if namespace != "bigqmt":
        raise ValueError("BigQMT RPC 当前只支持 redis_namespace='bigqmt'")
    if not bridge_id or not account_id or not client_id:
        raise ValueError("BigQMT backend 必须配置 bridge_id/account_id/client_id")
    cursor_store = config.cursor_store
    if cursor_store is None:
        cursor_path = config.cursor_path
        if not cursor_path:
            cursor_dir = config.cursor_dir
            if cursor_dir is None:
                cursor_dir = "state/bigqmt-only/cursors"
            cursor_path = str(Path(str(cursor_dir)) / f"{domain}.cursor.json")
        cursor_store = CursorStore(cursor_path) if cursor_path else CursorStore()
    response_timeout_s = config.response_timeout_s
    if response_timeout_s is None and domain == "exec":
        response_timeout_s = config.execution_rpc_timeout_sec
        if response_timeout_s is None:
            response_timeout_s = 3.0
    if response_timeout_s is None:
        response_timeout_s = 2.0
    return RedisStreamsTransport(
        client,
        domain=Domain(domain),
        bridge_id=bridge_id,
        account_id=account_id,
        client_id=client_id,
        cursor_store=cursor_store,
        response_timeout_s=float(response_timeout_s),
    )


def _build_bigqmt_data_port(config: Any, *, name: str) -> Any:
    from .bigqmt_rpc import DataPort

    explicit = _config_value(config, "data_port", None, "bigqmt_data_port")
    if explicit is not None:
        return explicit
    transport = _bigqmt_transport(config, domain="data", name=name)
    return DataPort(
        transport,
        bridge_id=config.bridge_id,
        account_id=config.account_id,
        client_id=config.client_id,
        freshness_ns=max(1, int(float(getattr(config, "data_stale_sec", 3.0)) * 1e9)),
        heartbeat_sec=float(getattr(config, "data_heartbeat_sec", 1.0)),
        stale_sec=float(getattr(config, "data_stale_sec", 3.0)),
        recovery_timeout_sec=float(getattr(config, "recovery_timeout_sec", 15.0)),
        reconnect_backoff_sec=tuple(
            getattr(config, "reconnect_backoff_sec", (0.5, 1.0, 2.0, 5.0, 10.0, 30.0))
        ),
    )


def _build_bigqmt_execution_port(config: Any, *, name: str) -> tuple[Any, Any]:
    from .bigqmt_rpc import ExecutionFacade, ExecutionPort

    explicit_port = config.execution_port
    if explicit_port is None:
        explicit_port = _bigqmt_transport(config, domain="exec", name=name)
        explicit_port = ExecutionPort(
            explicit_port,
            heartbeat_sec=float(config.execution_heartbeat_sec),
            rpc_timeout_sec=float(config.execution_rpc_timeout_sec),
            recovery_timeout_sec=float(config.recovery_timeout_sec),
            reconnect_backoff_sec=tuple(config.reconnect_backoff_sec),
        )
    facade = config.execution_facade
    return explicit_port, facade or ExecutionFacade(explicit_port)


def _require_windows() -> None:
    """MiniQMT 仅 Windows：非 Windows 平台直接拒绝（平台守卫，运行时生效）。

    OR-07: 判定委托包内唯一权威 ``is_windows()`` —— 原精确匹配
    ``!= "win32"`` 与域内主流 ``startswith("win")`` 写法漂移。"""
    from . import is_windows

    if not is_windows():
        raise RuntimeError("XtQuantLiveExecClientFactory 仅在 Windows 上可用（MiniQMT 仅 Windows）")


def _init_rc8_config(base: Any, instance: Any, kwargs: dict[str, Any]) -> None:
    """Initialize an rc8 PyO3 config base from a Python subclass.

    rc8 exposes the config constructor as ``object.__init__`` on the
    Python-facing class.  It still writes the native fields before the
    wrapper raises its final ``object.__init__`` arity error when keyword
    values are supplied.  Calling it explicitly and ignoring only that
    known wrapper error preserves the official fields (including routing
    and instrument-provider config) without reimplementing the config
    contract in this adapter.
    """

    try:
        base.__init__(instance, **kwargs)
    except TypeError as exc:
        if "object.__init__() takes exactly one argument" not in str(exc):
            raise


class XtQuantDataClientConfig(DataClientConfig):
    """NautilusTrader rc8 data configuration."""

    def __init__(
        self,
        *,
        backend: str = "",
        data_profile: str = "",
        data_provider: str = "",
        bridge_id: str = "",
        account_id: str = "",
        client_id: str = "",
        redis_client: Any | None = None,
        redis_url: str = "",
        redis_host: str = "127.0.0.1",
        redis_port: int = 6379,
        redis_db: int = 0,
        redis_password: str | None = None,
        redis_password_ref: str | None = None,
        password_env: str | None = None,
        data_transport: Any | None = None,
        data_port: Any | None = None,
        cursor_store: Any | None = None,
        cursor_path: str | None = None,
        response_timeout_s: float = 2.0,
        data_heartbeat_sec: float = 1.0,
        data_stale_sec: float = 3.0,
        execution_heartbeat_sec: float = 1.0,
        execution_rpc_timeout_sec: float = 3.0,
        recovery_timeout_sec: float = 15.0,
        reconnect_backoff_sec: tuple[float, ...] = (0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
        required_capabilities: tuple[str, ...] = (),
        history_mode: str = "disabled",
        redis_namespace: str = "bigqmt",
        cursor_dir: str = "state/bigqmt-only/cursors",
        conn_mode: str = "local",
        token: str = "",
        port: int = 0,
        subscribe_mode: str = "callback",
        snapshot_interval_s: float = 3.0,
        venue: str = "XTQUANT",
        connect_timeout_sec: float = 30.0,
        whole_market_enabled: bool = False,
        whole_markets: tuple[str, ...] = ("SH", "SZ", "BJ"),
        whole_filter_enabled: bool = True,
        depth_mode: str = "L1",
        **kwargs: Any,
    ) -> None:
        _init_rc8_config(LiveDataClientConfig, self, kwargs)
        self.backend = backend
        self.data_profile = data_profile or data_provider
        self.data_provider = data_provider or data_profile
        self.bridge_id, self.account_id, self.client_id = bridge_id, account_id, client_id
        self.redis_client, self.redis_url = redis_client, redis_url
        self.redis_host, self.redis_port, self.redis_db = redis_host, redis_port, redis_db
        self.redis_password = redis_password
        self.redis_password_ref = redis_password_ref
        self.password_env = password_env
        self.data_transport, self.data_port = data_transport, data_port
        self.cursor_store, self.cursor_path = cursor_store, cursor_path
        self.response_timeout_s = response_timeout_s
        self.data_heartbeat_sec = data_heartbeat_sec
        self.data_stale_sec = data_stale_sec
        self.execution_heartbeat_sec = execution_heartbeat_sec
        self.execution_rpc_timeout_sec = execution_rpc_timeout_sec
        self.recovery_timeout_sec = recovery_timeout_sec
        self.reconnect_backoff_sec = tuple(reconnect_backoff_sec)
        self.required_capabilities = tuple(required_capabilities)
        self.history_mode = history_mode
        self.redis_namespace = redis_namespace
        self.cursor_dir = cursor_dir
        self.conn_mode, self.token, self.port = conn_mode, token, port
        self.subscribe_mode, self.snapshot_interval_s = subscribe_mode, snapshot_interval_s
        self.venue, self.connect_timeout_sec = venue, connect_timeout_sec
        self.whole_market_enabled, self.whole_markets = (
            whole_market_enabled,
            tuple(whole_markets),
        )
        self.whole_filter_enabled, self.depth_mode = whole_filter_enabled, depth_mode

    def domain_profile(self, domain: str = "data") -> str:
        """返回此配置在指定域的 canonical profile。"""
        return _domain_profile(self, domain)


class XtQuantExecClientConfig(ExecutionClientConfig):
    """NautilusTrader rc8 execution configuration."""

    def __init__(
        self,
        *,
        backend: str = "",
        execution_profile: str = "",
        execution_backend: str = "",
        data_profile: str = "",
        data_provider: str = "",
        quote_data_port: Any | None = None,
        bridge_id: str = "",
        client_id: str = "",
        redis_client: Any | None = None,
        redis_url: str = "",
        redis_host: str = "127.0.0.1",
        redis_port: int = 6379,
        redis_db: int = 0,
        redis_password: str | None = None,
        redis_password_ref: str | None = None,
        password_env: str | None = None,
        execution_transport: Any | None = None,
        execution_port: Any | None = None,
        execution_facade: Any | None = None,
        cursor_store: Any | None = None,
        cursor_path: str | None = None,
        response_timeout_s: float = 2.0,
        execution_heartbeat_sec: float = 1.0,
        execution_rpc_timeout_sec: float = 3.0,
        recovery_timeout_sec: float = 15.0,
        reconnect_backoff_sec: tuple[float, ...] = (0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
        required_capabilities: tuple[str, ...] = (),
        history_mode: str = "disabled",
        redis_namespace: str = "bigqmt",
        cursor_dir: str = "state/bigqmt-only/cursors",
        userdata_dir: str = "",
        account_id: str = "",
        venue: str = "XTQUANT",
        connect_timeout_sec: float = 30.0,
        **kwargs: Any,
    ) -> None:
        _init_rc8_config(LiveExecClientConfig, self, kwargs)
        self.backend = backend
        self.execution_profile = execution_profile or execution_backend
        self.execution_backend = execution_backend or execution_profile
        self.data_profile = data_profile or data_provider
        self.data_provider = data_provider or data_profile
        self.quote_data_port = quote_data_port
        self.bridge_id, self.client_id = bridge_id, client_id
        self.redis_client, self.redis_url = redis_client, redis_url
        self.redis_host, self.redis_port, self.redis_db = redis_host, redis_port, redis_db
        self.redis_password = redis_password
        self.redis_password_ref = redis_password_ref
        self.password_env = password_env
        self.execution_transport = execution_transport
        self.execution_port, self.execution_facade = execution_port, execution_facade
        self.cursor_store, self.cursor_path = cursor_store, cursor_path
        self.response_timeout_s = response_timeout_s
        self.execution_heartbeat_sec = execution_heartbeat_sec
        self.execution_rpc_timeout_sec = execution_rpc_timeout_sec
        self.recovery_timeout_sec = recovery_timeout_sec
        self.reconnect_backoff_sec = tuple(reconnect_backoff_sec)
        self.required_capabilities = tuple(required_capabilities)
        self.history_mode = history_mode
        self.redis_namespace = redis_namespace
        self.cursor_dir = cursor_dir
        self.userdata_dir, self.account_id = userdata_dir, account_id
        self.venue, self.connect_timeout_sec = venue, connect_timeout_sec

    def domain_profile(self, domain: str = "execution") -> str:
        """返回此配置在指定域的 canonical profile。"""
        return _domain_profile(self, domain)


class XtQuantLiveDataClientFactory(DataClientFactory):
    """行情适配器工厂（rc8 ``DataClientFactory`` 契约）。"""

    @staticmethod
    def create(
        *,
        loop: Any = None,
        name: str,
        config: DataClientConfig,
        msgbus: Any = None,
        cache: Any,
        clock: Any,
    ) -> Any:
        # 参数按 rc8 超类契约声明（DataClientConfig），实现内再窄化回本通道配置：
        # 只做类型层收敛，不改运行时取值（rc8 只会传本通道 config 实例）。
        channel_config = cast(XtQuantDataClientConfig, config)
        data_profile = _domain_profile(channel_config, "data")
        # 配置代理可能在适配器包首次导入后才完成加载；双域 profile
        # 显式要求 MiniQMT 时重新探测一次，避免误留 BigQMT-only 的缓存结果。
        if data_profile == "miniquote_xtdata":
            from . import _check_xtquant

            _check_xtquant(data_only=True)
        from .xtdata_client import XtQuantLiveDataClient

        if data_profile == "bigqmt_rpc":
            raise RuntimeError("BigQMT 仅允许用于实盘交易执行；主行情必须使用 MiniQMT/xtdata")
        provider = InstrumentProvider(getattr(channel_config, "instrument_provider", None))
        return XtQuantLiveDataClient(
            loop=loop,
            name=name,
            client_id=ClientId(name),
            config=channel_config,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            venue=Venue(channel_config.venue),
            instrument_provider=provider,
            conn_mode=channel_config.conn_mode,
            token=channel_config.token,
            port=channel_config.port,
            subscribe_mode=channel_config.subscribe_mode,
            snapshot_interval_s=channel_config.snapshot_interval_s,
            connect_timeout_sec=channel_config.connect_timeout_sec,
            whole_market_enabled=channel_config.whole_market_enabled,
            whole_markets=channel_config.whole_markets,
            whole_filter_enabled=channel_config.whole_filter_enabled,
            depth_mode=channel_config.depth_mode,
        )


class XtQuantLiveExecClientFactory(ExecutionClientFactory):
    """交易适配器工厂（延迟导入 xttrader_client，Linux 安全）。"""

    @staticmethod
    def create(
        *,
        loop: Any = None,
        name: str,
        config: ExecutionClientConfig,
        msgbus: Any = None,
        cache: Any,
        clock: Any,
        trader_id: Any = None,
    ) -> Any:
        _require_windows()
        from nautilus_trader.model import AccountId

        # 参数按 rc8 超类契约声明（ExecutionClientConfig），实现内再窄化回本通道配置：
        # 只做类型层收敛，不改运行时取值（rc8 只会传本通道 config 实例）。
        channel_config = cast(XtQuantExecClientConfig, config)
        _validate_miniquote_quote_data_port(
            channel_config, getattr(channel_config, "quote_data_port", None)
        )
        execution_profile = _domain_profile(channel_config, "execution")
        try:
            from .xttrader_client import XtQuantLiveExecClient
        except ImportError as exc:
            raise RuntimeError(f"xttrader 不可用，请确认已安装 xtquant 包: {exc}") from exc
        if execution_profile == "bigqmt_rpc":
            execution_port, execution_facade = _build_bigqmt_execution_port(
                channel_config, name=name
            )
            from nautilus_trader.model import AccountId

            account_value = str(channel_config.account_id)
            if not account_value.strip():
                raise ValueError("XtQuantExecClientConfig.account_id 不能为空")
            account_id = AccountId(
                account_value if "-" in account_value else f"{name}-{account_value}"
            )
            return XtQuantLiveExecClient(
                loop=loop,
                name=name,
                client_id=ClientId(name),
                config=cast(Any, channel_config),
                msgbus=msgbus,
                cache=cache,
                clock=clock,
                trader_id=trader_id,
                venue=Venue(channel_config.venue),
                account_id=account_id,
                account_type=AccountType.CASH,
                oms_type=OmsType.NETTING,
                instrument_provider=InstrumentProvider(
                    getattr(channel_config, "instrument_provider", None)
                ),
                execution_port=execution_port,
                execution_facade=execution_facade,
                quote_data_port=getattr(channel_config, "quote_data_port", None),
                userdata_dir=channel_config.userdata_dir,
                connect_timeout_sec=channel_config.connect_timeout_sec,
                account=channel_config.account_id,
            )
        account_value = str(channel_config.account_id)
        if not account_value.strip():
            raise ValueError("XtQuantExecClientConfig.account_id 不能为空")
        account_id = AccountId(account_value if "-" in account_value else f"{name}-{account_value}")
        return XtQuantLiveExecClient(
            loop=loop,
            name=name,
            client_id=ClientId(name),
            config=cast(Any, channel_config),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            trader_id=trader_id,
            venue=Venue(channel_config.venue),
            account_id=account_id,
            account_type=AccountType.CASH,
            oms_type=OmsType.NETTING,
            instrument_provider=InstrumentProvider(
                getattr(channel_config, "instrument_provider", None)
            ),
            userdata_dir=channel_config.userdata_dir,
            connect_timeout_sec=channel_config.connect_timeout_sec,
            account=channel_config.account_id,
            quote_data_port=getattr(channel_config, "quote_data_port", None),
        )


__all__ = [
    "XtQuantDataClientConfig",
    "XtQuantExecClientConfig",
    "XtQuantLiveDataClientFactory",
    "XtQuantLiveExecClientFactory",
]
