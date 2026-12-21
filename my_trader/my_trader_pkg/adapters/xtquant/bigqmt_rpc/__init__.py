"""BigQMT RPC 独立端口实现。

该包只依赖标准库和 xtquant 适配器内的接口，不导入官方 xtquant。
"""

from .protocol import (
    Domain,
    ErrorCategory,
    BigQmtRpcError,
    ProtocolError,
    ValidationError,
    TransportError,
    TimeoutError,
    DisconnectedError,
    UnsupportedCapability,
    UnknownOutcome,
    WireEnvelope,
    make_request_id,
    make_operation_id,
    key_for_request,
    key_for_response,
    key_for_event,
    consumer_group,
    validate_method,
    request_key,
    response_key,
    event_key,
    SCHEMA_VERSION,
    ProtocolAdapter,
    HandshakeResult,
)
from .dto import (
    QuoteDTO,
    SubscriptionDTO,
    SnapshotDTO,
    InstrumentDetailDTO,
    DividendFactorsDTO,
    AccountInfoDTO,
    AssetDTO,
    PositionDTO,
    OrderDTO,
    TradeDTO,
    RequestOutcomeDTO,
    RpcResponseDTO,
    ChannelAdmissionContext,
    ChannelAdmissionDecision,
)
from .redis_transport import (
    CursorStore,
    InMemoryRedis,
    FakeRedis,
    RedisStreamsTransport,
    RedisTransport,
    StreamEntry,
)
from .data_port import BigQmtRpcDataPort, DataPort
from .execution_port import BigQmtRpcExecutionPort, ExecutionPort, ExecutionResponse
from .execution_facade import ExecutionFacade
from .execution_admission import ExecutionAdmission
from .health import HealthState, TransportObservation, HealthMonitor

__all__ = [name for name in globals() if not name.startswith("_")]
