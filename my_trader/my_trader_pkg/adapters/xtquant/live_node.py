"""NautilusTrader v2/rc8 LiveNode assembly for the xtquant adapter.

The existing ``run_hft_engine`` path intentionally remains on the v1
``TradingNode`` API.  Callers opting into rc8 can use :func:`build_xtquant_live_node`
or register the two factories on an already-created ``LiveNodeBuilder``.
"""

from __future__ import annotations

from typing import Any

from nautilus_trader.live import RoutingConfig

from .factories import (
    XtQuantDataClientConfig,
    XtQuantExecClientConfig,
    XtQuantLiveDataClientFactory,
    XtQuantLiveExecClientFactory,
    _domain_profile,
)


def register_xtquant_clients(
    builder: Any,
    *,
    name: str = "XTQUANT",
    data_config: XtQuantDataClientConfig | None = None,
    exec_config: XtQuantExecClientConfig | None = None,
    routing: Any | None = None,
) -> Any:
    """Register xtquant data and execution factories on an rc8 builder.

    ``LiveNodeBuilder.add_*_client`` returns the builder, so returning it here
    keeps the helper chainable and makes the registration easy to probe with a
    test double.  The execution config owns ``account_id``; the node supplies
    ``trader_id`` to the execution factory during build.
    """

    data_config = data_config or XtQuantDataClientConfig(
        backend="bigqmt_rpc",
        data_profile="miniquote_xtdata",
    )
    exec_config = exec_config or XtQuantExecClientConfig()
    if _domain_profile(exec_config, "execution") == "bigqmt_rpc":
        _domain_profile(data_config, "data")
    if routing is None:
        routing = RoutingConfig(default=False, venues=["SH", "SZ", "BJ"])
    builder.add_data_client(name, XtQuantLiveDataClientFactory, data_config, routing)
    builder.add_exec_client(name, XtQuantLiveExecClientFactory, exec_config, routing)
    return builder


def build_xtquant_live_node(
    name: str = "XTQUANT",
    *,
    node_config: Any | None = None,
    data_config: XtQuantDataClientConfig | None = None,
    exec_config: XtQuantExecClientConfig | None = None,
    routing: Any | None = None,
) -> Any:
    """Build an rc8 ``LiveNode`` with both xtquant factories registered."""

    import importlib

    try:
        # 桩实查: nt 1.231.0 的 nautilus_trader.live 不导出 LiveNodeBuilder,
        # v1 轮子运行期在此显式失败; 静态期经 getattr 动态解析避免 attr-defined。
        _builder_attr = "LiveNodeBuilder"
        builder_cls: Any = getattr(importlib.import_module("nautilus_trader.live"), _builder_attr)
    except (ImportError, AttributeError) as exc:  # v1 environments should fail at explicit use
        raise RuntimeError("xtquant LiveNode helper requires NautilusTrader 2.x/rc8") from exc

    builder = builder_cls.from_config(name, node_config)
    return register_xtquant_clients(
        builder,
        name=name,
        data_config=data_config,
        exec_config=exec_config,
        routing=routing,
    ).build()


__all__ = ["build_xtquant_live_node", "register_xtquant_clients"]
