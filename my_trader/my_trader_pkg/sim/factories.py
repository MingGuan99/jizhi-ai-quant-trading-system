"""Paper Trading public DataClient factory.

Production paper execution is provided by Nautilus Sandbox.  This module only
owns the synthetic quote DataClient used by ``--fake-quotes``.
"""

from __future__ import annotations

import asyncio
from importlib import import_module
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from nautilus_trader.common import Cache
    from typing import Any as LiveClock
    from nautilus_trader.common import MessageBus
    from nautilus_trader.live.clients import MarketDataClient as LiveMarketDataClient

from nautilus_trader.config import DataClientConfig as _V2DataClientConfig
from nautilus_trader.config import ExecutionClientConfig as LiveDataClientConfig
from nautilus_trader.live.clients import DataClientFactory as _V2DataClientFactory
from nautilus_trader.live.clients import ExecutionClientFactory as LiveDataClientFactory


def _init_rc7_config(base: Any, instance: Any, kwargs: dict[str, Any]) -> None:
    """Initialize an rc7 PyO3 config while retaining native public fields."""
    try:
        base.__init__(instance, **kwargs)
    except TypeError as exc:
        if "object.__init__() takes exactly one argument" not in str(exc):
            raise


# Public names dispatched per installed Nautilus layout (rc7 vs v1); declared
# once and aliased from the layout-specific classes below.
PaperTradingDataClientConfig: Any
PaperTradingDataClientFactory: Any


class PaperTradingDataClientConfigV2(_V2DataClientConfig):
    """rc7 DataClientConfig plus synthetic quote routing fields."""

    def __init__(
        self,
        *,
        venue: str = "SH",
        instruments: tuple[str, ...] = (),
        **kwargs: Any,
    ) -> None:
        _init_rc7_config(_V2DataClientConfig, self, kwargs)
        self.venue = venue
        self.instruments = tuple(instruments)


PaperTradingDataClientConfig = PaperTradingDataClientConfigV2


class PaperTradingDataClientFactoryV2(_V2DataClientFactory):
    @staticmethod
    def create(*, name: str, config: PaperTradingDataClientConfig, cache: Any, clock: Any) -> Any:
        from nautilus_trader.model import Venue
        from my_trader_pkg.sim.data_client import PaperTradingMarketDataClient

        # rc7-only export (absent from the 1.231 wheel); resolved dynamically.
        InstrumentProvider = import_module("nautilus_trader.live").InstrumentProvider

        provider = InstrumentProvider(config.instrument_provider)
        return PaperTradingMarketDataClient(
            name=name,
            config=config,
            cache=cache,
            clock=clock,
            venue=Venue(config.venue),
            instrument_provider=provider,
        )


PaperTradingDataClientFactory = PaperTradingDataClientFactoryV2


__all__ = ["PaperTradingDataClientConfig", "PaperTradingDataClientFactory"]
