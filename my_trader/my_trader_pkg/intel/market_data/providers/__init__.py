"""行情 provider 薄适配层。

MiniQuote/xtdata 是历史与实时生产行情唯一入口。BigQMT RPC/HistoryPort 仅作为
执行链或历史能力诊断适配器导出，不能作为生产 MarketInputPack 或 fallback。
适配层不下载数据、不写库、不写池，也不在模块导入期引入官方 ``xtquant``。
"""

from ..provider import (
    CANONICAL_HISTORY_SOURCE_KIND,
    CANONICAL_REALTIME_SOURCE_KIND,
    LEGACY_SOURCE_KINDS,
)

from .bigqmt import (
    BIGQMT_HISTORY_CAPABILITIES,
    BIGQMT_RPC_CAPABILITIES,
    BigQmtHistoryPortProvider,
    BigQmtRpcProvider,
    CapabilityEvidenceError,
    load_capability_evidence,
)
from .miniquote import MINIQUOTE_REALTIME_CAPABILITIES, MiniquoteRealtimeProvider

__all__ = [
    "BIGQMT_HISTORY_CAPABILITIES",
    "BIGQMT_RPC_CAPABILITIES",
    "CANONICAL_HISTORY_SOURCE_KIND",
    "CANONICAL_REALTIME_SOURCE_KIND",
    "LEGACY_SOURCE_KINDS",
    "MINIQUOTE_REALTIME_CAPABILITIES",
    "BigQmtHistoryPortProvider",
    "BigQmtRpcProvider",
    "CapabilityEvidenceError",
    "load_capability_evidence",
    "MiniquoteRealtimeProvider",
]
