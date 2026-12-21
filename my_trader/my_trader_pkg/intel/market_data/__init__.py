"""统一行情数据网关 P0 契约。

生产历史/实时行情唯一使用 MiniQMT + xtquant；BigQMT RPC/HistoryPort 仅保留
为执行链与历史能力诊断证据，不能进入生产 MarketInputPack、required dataset
或实时 fallback。
"""

from .caller import MarketInputInvocation, preflight_market_input
from .pack import LANE_CUTOFF_IDS
from .provider import REGISTERED_PROVIDER_PAIRS

from .errors import MarketDataContractError, MarketInputError, UnsupportedProviderError
from .business_hash import business_payload, business_payload_hash, compare_business_payloads
from .receipt_compare import compare_provider_receipts
from .lane_resolver import (
    JSON_ROWS_ADAPTER,
    LANE_BATCHES,
    LaneInputResolution,
    market_input_evidence,
    resolve_lane_input,
)
from .models import Coverage, DatasetRequest, DatasetResult, DatasetStatus, ErrorClass
from .miniquote_history import (
    SOURCE_KIND as MINIQUOTE_HISTORY_SOURCE_KIND,
    REALTIME_SOURCE_KIND as MINIQUOTE_REALTIME_SOURCE_KIND,
    HistoryDownloadReceipt,
    HistoryDownloadRequest,
    RealtimeSubscriptionReceipt,
    download_history,
    subscribe_realtime,
)
from .pack import (
    MarketInputPack,
    canonical_json_bytes,
    canonical_sha256,
    file_sha256,
    validate_pack,
    validate_pack_for_batch,
    validate_pack_quality_for_batch,
)
from .collection_snapshot import (
    RECEIPT_SCHEMA_VERSION,
    SNAPSHOT_SCHEMA_VERSION,
    build_collection_snapshot,
    validate_collection_receipt,
)
from .producer import build_market_input_pack
from .producer_runtime import publish_market_input_pack_from_stage
from .historyport_evidence import (
    DATASET_CAPABILITIES,
    HISTORYPORT_BLOCKED_RC,
    HISTORYPORT_BLOCKED_STATE_SCHEMA_VERSION,
    HISTORYPORT_EVIDENCE_SCHEMA_VERSION,
    HISTORYPORT_PROVIDER_ID,
    HistoryPortEvidenceDecision,
    HistoryPortEvidenceError,
    check_historyport_evidence,
    require_historyport_evidence,
    write_historyport_blocked_state,
)
from .provider import (
    ALLOWED_SOURCE_KINDS,
    BIGQMT_REALTIME_FALLBACK_SOURCE_KIND,
    CANONICAL_HISTORY_SOURCE_KIND,
    CANONICAL_REALTIME_SOURCE_KIND,
    CANONICAL_SOURCE_KINDS,
    FORBIDDEN_PROVIDER_IDS,
    FakeProvider,
    LEGACY_SOURCE_KINDS,
    MarketDataProvider,
    PRIMARY_REALTIME_SOURCE_KIND,
    PRODUCTION_SOURCE_KINDS,
    REALTIME_SOURCE_KINDS,
    RealtimeProviderSelection,
    is_legacy_source_kind,
    select_realtime_provider,
    validate_provider_binding,
    validate_production_source_kind,
    validate_provider_id,
    validate_production_input_source,
    validate_realtime_fallback,
    validate_realtime_profile,
    validate_source_kind,
)
from .universe_contract import UNIVERSE_FIELDS, normalize_universe_rows, universe_business_hash
from .registry import BATCH_REQUIREMENTS, BatchRequirement, get_batch_requirement

__all__ = [
    "ALLOWED_SOURCE_KINDS",
    "BIGQMT_REALTIME_FALLBACK_SOURCE_KIND",
    "CANONICAL_HISTORY_SOURCE_KIND",
    "CANONICAL_REALTIME_SOURCE_KIND",
    "CANONICAL_SOURCE_KINDS",
    "BATCH_REQUIREMENTS",
    "BatchRequirement",
    "Coverage",
    "DatasetRequest",
    "DatasetResult",
    "DatasetStatus",
    "ErrorClass",
    "FORBIDDEN_PROVIDER_IDS",
    "LEGACY_SOURCE_KINDS",
    "FakeProvider",
    "JSON_ROWS_ADAPTER",
    "LANE_BATCHES",
    "MarketDataContractError",
    "MarketDataProvider",
    "MarketInputError",
    "MarketInputPack",
    "MINIQUOTE_HISTORY_SOURCE_KIND",
    "MINIQUOTE_REALTIME_SOURCE_KIND",
    "PRIMARY_REALTIME_SOURCE_KIND",
    "PRODUCTION_SOURCE_KINDS",
    "REGISTERED_PROVIDER_PAIRS",
    "validate_production_input_source",
    "RealtimeProviderSelection",
    "HistoryDownloadReceipt",
    "HistoryDownloadRequest",
    "RealtimeSubscriptionReceipt",
    "LaneInputResolution",
    "UnsupportedProviderError",
    "canonical_json_bytes",
    "canonical_sha256",
    "file_sha256",
    "business_payload",
    "business_payload_hash",
    "compare_business_payloads",
    "compare_provider_receipts",
    "RECEIPT_SCHEMA_VERSION",
    "SNAPSHOT_SCHEMA_VERSION",
    "build_collection_snapshot",
    "build_market_input_pack",
    "publish_market_input_pack_from_stage",
    "DATASET_CAPABILITIES",
    "HISTORYPORT_BLOCKED_RC",
    "HISTORYPORT_BLOCKED_STATE_SCHEMA_VERSION",
    "HISTORYPORT_EVIDENCE_SCHEMA_VERSION",
    "HISTORYPORT_PROVIDER_ID",
    "HistoryPortEvidenceDecision",
    "HistoryPortEvidenceError",
    "check_historyport_evidence",
    "get_batch_requirement",
    "is_legacy_source_kind",
    "resolve_lane_input",
    "market_input_evidence",
    "validate_pack",
    "validate_pack_for_batch",
    "validate_pack_quality_for_batch",
    "validate_collection_receipt",
    "require_historyport_evidence",
    "write_historyport_blocked_state",
    "REALTIME_SOURCE_KINDS",
    "select_realtime_provider",
    "validate_provider_binding",
    "validate_production_source_kind",
    "validate_provider_id",
    "validate_realtime_fallback",
    "validate_realtime_profile",
    "validate_source_kind",
    "download_history",
    "subscribe_realtime",
    "UNIVERSE_FIELDS",
    "normalize_universe_rows",
    "universe_business_hash",
]

__all__ += [
    "LANE_CUTOFF_IDS",
    "REGISTERED_PROVIDER_PAIRS",
    "MarketInputInvocation",
    "preflight_market_input",
]
