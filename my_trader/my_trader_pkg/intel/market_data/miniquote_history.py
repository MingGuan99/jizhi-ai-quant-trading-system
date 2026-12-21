"""受控 MiniQuote/xtdata 历史下载适配器。

该适配器只负责在 pack 生产阶段触发同步历史下载；不提供实时订阅、全推或下单能力。
xtdata 模块由调用方显式注入，避免业务模块散落导入官方 SDK。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from collections.abc import Mapping
from typing import Any, Callable, Sequence

from .errors import MarketDataContractError

SOURCE_KIND = "miniquote_xtdata_history"
REALTIME_SOURCE_KIND = "miniquote_xtdata_realtime"


@dataclass(frozen=True, slots=True)
class HistoryDownloadRequest:
    symbols: tuple[str, ...]
    period: str
    start_time: str
    end_time: str
    data_dir: str
    fill_data: bool = False
    price_basis: str = "none"
    business_day: date | None = None

    def __post_init__(self) -> None:
        if not self.symbols or any(not str(symbol).strip() for symbol in self.symbols):
            raise MarketDataContractError("历史下载 symbols 必须非空")
        if not self.period or not self.data_dir:
            raise MarketDataContractError("历史下载 period/data_dir 必填")
        if self.fill_data is not False:
            raise MarketDataContractError("历史下载必须显式 fill_data=False")
        if not self.price_basis:
            raise MarketDataContractError("历史下载 price_basis 必填")


@dataclass(frozen=True, slots=True)
class HistoryDownloadReceipt:
    source_kind: str
    method: str
    symbols: tuple[str, ...]
    period: str
    start_time: str
    end_time: str
    data_dir: str
    fill_data: bool
    price_basis: str


@dataclass(frozen=True, slots=True)
class RealtimeSubscriptionReceipt:
    """MiniQuote 实时连接/全推/首 tick 的运行收据。"""

    source_kind: str
    method: str
    markets: tuple[str, ...]
    sequence: int
    connected: bool
    tick_count: int
    first_tick_observed: bool


def download_history(
    xtdata: Any,
    request: HistoryDownloadRequest,
    *,
    batch_method: str = "download_history_data2",
) -> HistoryDownloadReceipt:
    """调用显式注入的 MiniQuote 批量下载方法并返回可入 receipt 的身份。"""

    method = getattr(xtdata, batch_method, None)
    if not callable(method):
        raise MarketDataContractError(f"xtdata 缺少受控历史下载方法: {batch_method}")
    method(
        list(request.symbols),
        request.period,
        request.start_time,
        request.end_time,
    )
    return HistoryDownloadReceipt(
        source_kind=SOURCE_KIND,
        method=batch_method,
        symbols=request.symbols,
        period=request.period,
        start_time=request.start_time,
        end_time=request.end_time,
        data_dir=request.data_dir,
        fill_data=request.fill_data,
        price_basis=request.price_basis,
    )


def subscribe_realtime(
    xtdata: Any | None = None,
    *,
    markets: Sequence[str] = ("SH", "SZ", "BJ"),
    callback: Callable[[Any], None] | None = None,
    receipt: Mapping[str, object] | None = None,
) -> RealtimeSubscriptionReceipt:
    """通过显式注入的 MiniQuote ``xtdata`` 建立全推订阅。

    不传 ``xtdata`` 仍保持 fail-closed；该函数不会发现终端、启动进程或回退
    BigQMT。生产调用应先提供交易时段实时 receipt，确保连接/全推能力已验收。
    """

    if xtdata is None:
        raise MarketDataContractError("实时订阅/全推需要显式注入 MiniQuote xtdata")
    from .providers.miniquote import MiniquoteRealtimeProvider
    from .provider import validate_realtime_profile

    if receipt is None:
        raise MarketDataContractError("实时订阅/全推需要交易时段实时 provider receipt")
    validate_realtime_profile(REALTIME_SOURCE_KIND, receipt, role="primary")
    provider = MiniquoteRealtimeProvider(xtdata, receipt=receipt)
    provider.connect()
    sequence = provider.subscribe_whole_quote(markets, callback=callback)
    health = provider.health_snapshot()
    return RealtimeSubscriptionReceipt(
        source_kind=REALTIME_SOURCE_KIND,
        method="subscribe_whole_quote",
        markets=tuple(str(item) for item in markets),
        sequence=sequence,
        connected=bool(health["connected"]),
        tick_count=int(health["tick_count"]),
        first_tick_observed=int(health["tick_count"]) > 0,
    )


__all__ = [
    "HistoryDownloadReceipt",
    "HistoryDownloadRequest",
    "REALTIME_SOURCE_KIND",
    "RealtimeSubscriptionReceipt",
    "SOURCE_KIND",
    "download_history",
    "subscribe_realtime",
]
