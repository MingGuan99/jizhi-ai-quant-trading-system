"""HFT Engine ↔ Strategy Worker 双进程协议数据类.

设计原则
--------
- 全部 ``frozen=True``：不可变 + 紧凑内存
- 仅基础类型字段（int/float/str/bool/dict）：保证 JSON / msgpack 双向往返
- D-30 收敛 P1 (2026-05-10): ``to_dict()`` / ``from_dict()`` 由
  ``common.serializable_mixin.SerializableMixin`` 提供默认实现；
  仅 ``OrderIntentPayload.from_dict`` 因校验需求保留 override
- 时间戳统一 ``int ns``（与 NT 内部一致），由调用方传入；本模块不依赖 ``clock``

字段权威源
----------
A-23 / F-20 阶段 3 (2026-05-09): 每个 dataclass 字段名集合
**必须**等于 ``ipc/wire_schema.py`` 中对应的 ``*_WIRE_FIELDS`` frozenset.
漂移由 ``tests/test_strategy_protocol_wire_schema.py`` fail-fast.

  ``BarPayload``                ↔  ``BAR_FEED_WIRE_FIELDS``
  ``QuoteFeedPayload``          ↔  ``QUOTE_FEED_WIRE_FIELDS``
  ``PositionSyncPayload``       ↔  ``POSITION_SYNC_WIRE_FIELDS``
  ``OrderResultPayload``        ↔  ``ORDER_RESULT_WIRE_FIELDS``
  ``OrderIntentPayload``        ↔  ``ORDER_INTENT_WIRE_FIELDS``
  ``CancelIntentPayload``       ↔  ``CANCEL_INTENT_WIRE_FIELDS``
  ``SubscribeBarsPayload``      ↔  ``SUBSCRIBE_BARS_WIRE_FIELDS``
  ``SubscribeQuotesPayload``    ↔  ``SUBSCRIBE_QUOTES_WIRE_FIELDS``
  ``RegisterStrategyPayload``   ↔  ``REGISTER_STRATEGY_WIRE_FIELDS``
  ``QueryPositionPayload``      ↔  ``QUERY_POSITION_WIRE_FIELDS``
  ``AccountBalancePayload``     ↔  ``ACCOUNT_BALANCE_WIRE_FIELDS``
  ``InstrumentMetaPayload``     ↔  ``INSTRUMENT_META_WIRE_FIELDS``

每个数据类对应 ``ipc/messages.py`` 中的一个常量：

================  ====================================  ============================
常量              数据类                                 方向
================  ====================================  ============================
EVT_BAR_FEED      :class:`BarPayload`                    HFT → Worker
EVT_QUOTE_FEED    :class:`QuoteFeedPayload`              HFT → Worker
EVT_POSITION_SYNC :class:`PositionSyncPayload`           HFT → Worker
EVT_ORDER_RESULT  :class:`OrderResultPayload`            HFT → Worker
CMD_ORDER_INTENT  :class:`OrderIntentPayload`            Worker → HFT
================  ====================================  ============================

协议设计的历史快照参考 ``docs/audit-archive/MIGRATION_STEP_B_PROCESS_ISOLATION_20260504.md``;
当前实现以本模块及 ``ipc/messages.py`` 为准.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.num_utils import coerce_int_quantity
from my_trader_pkg.common.serializable_mixin import SerializableMixin

# ──────────────────────────────────────────────────────────────────
# C4-01 收敛 (2026-05-09): HFT↔Worker 协议版本协商
# ──────────────────────────────────────────────────────────────────
# V3 审计 C4-01: HFT↔Worker IPC 协议历史无 version 协商
# (strategy_server docstring 第 37 行明确 "Phase 2 联调时按需加"),
# 升级窗口下 OrderIntentPayload 加字段会被旧 Worker 静默 .get(k, default)
# 吃掉, 线上无法判断 Worker 版本.
#
# 设计:
# - 独立 STRATEGY_PROTOCOL_VERSION (与 wire_schema.PROTOCOL_VERSION 不同,
#   后者是 Engine↔Web 协议).
# - MIN_STRATEGY_PEER_VERSION 为兼容窗口下界 (HFT 接受的最旧 Worker / Worker
#   接受的最旧 HFT).
# - 必须先发 HELLO；完整订单/持仓恢复契约要求双方至少版本 4，旧端明确拒接。

STRATEGY_PROTOCOL_VERSION: int = 4
"""HFT↔Worker IPC 协议当前版本。每次新增/修改 payload 字段时递增。

版本历史:
- 1: C4-01 初始版本 (HELLO 握手协商)
- 2: IPC-P0-02 心跳 (EVT_STRATEGY_PING / CMD_STRATEGY_PONG)。仅对
  版本 >= HEARTBEAT_MIN_VERSION 的对端发 PING / 判 idle / 设读超时,
  当时保持 v1 兼容。
- 3: 完整持仓快照请求关联、Bridge 会话标识和递增序号。
- 4: 订单结果稳定身份及待意图恢复查询；双方最低版本同步为 4。
"""

MIN_STRATEGY_PEER_VERSION: int = 4
"""HFT 接受的最旧 Worker 版本 (含); Worker 接受的最旧 HFT 版本 (含)。"""

# C4-01 握手帧常量 (与 wire_schema.EVT_HELLO 区分: 后者是 Engine↔Web 协议).
CMD_STRATEGY_HELLO: str = "strategy_hello"
"""Worker → HFT 握手请求, payload 是 HelloPayload(role='worker', ...)."""

EVT_STRATEGY_HELLO_ACK: str = "strategy_hello_ack"
"""HFT → Worker 握手响应, payload 是 HelloPayload(role='hft', ...)."""

# ──────────────────────────────────────────────────────────────────
# IPC-P0-02 (2026-06-12): 心跳帧常量
# ──────────────────────────────────────────────────────────────────
# 审计复核坐实: 原"TCP keepalive 保底"的缓解并不存在 (Linux 生产走 UDS
# 根本不适用、全仓无一处 SO_KEEPALIVE)。对端进程死亡内核会送 EOF/RST 可
# 检测; 真实盲区是"对端挂死"(进程活着但 event loop 卡死) —— 双向均无
# read 超时, 僵尸会话永不被踢、Worker 在途下单意图无限悬挂。

EVT_STRATEGY_PING: str = "strategy_ping"
"""HFT → Worker 心跳探测, payload ``{"ts": wall_sec}``. 仅发给 v>=2 对端。"""

CMD_STRATEGY_PONG: str = "strategy_pong"
"""Worker → HFT 心跳应答, 原样回送 PING payload. 不回 ack。"""

HEARTBEAT_MIN_VERSION: int = 2
"""对端协议版本 >= 此值才启用心跳 (发 PING / 判 idle / 读超时)。"""

# ──────────────────────────────────────────────────────────────────
# 信任边界专项 (2026-09-15, F-2): HMAC 挑战-响应帧
# ──────────────────────────────────────────────────────────────────
# 服务端配置了 IPC 密钥（或处于生产/强制 HMAC 环境）时，在收到 HELLO 之后、
# 发 HELLO_ACK 之前先做 HMAC 挑战-响应；非生产无密钥部署跳过（dev 兼容，
# 旧 Worker 零回归）。与 Engine↔Web / HFT↔AI 通道认证同构。

EVT_STRATEGY_HMAC_CHALLENGE: str = "strategy_hmac_challenge"
"""HFT → Worker: HMAC 挑战帧, payload ``{"challenge": <hex>}``."""

CMD_STRATEGY_HMAC_RESPONSE: str = "strategy_hmac_response"
"""Worker → HFT: HMAC 响应帧, payload ``{"hmac": <hex>}``. 不回 ack。"""


@dataclass(frozen=True, slots=True)
class HelloPayload(SerializableMixin):
    """C4-01 握手帧 — Worker 连上后第一帧, HFT 用同结构 ack 回应.

    Worker → HFT (CMD_HELLO):
      ``HelloPayload(role="worker", protocol_version=3, min_peer_version=3)``

    HFT → Worker (EVT_HELLO_ACK):
      ``HelloPayload(role="hft", protocol_version=3, min_peer_version=3)``

    字段
    ----
    role : str
        ``"worker"`` (Worker 发起) / ``"hft"`` (HFT 响应).
    protocol_version : int
        本端当前协议版本.
    min_peer_version : int
        本端接受的最旧对端版本 (含).
    build_info : str
        可选: build hash / git sha / 部署时间, 仅供 logging 用.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    role: str
    protocol_version: int
    min_peer_version: int
    build_info: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HelloPayload:
        error = _strategy_version_type_error(
            data.get("protocol_version"), data.get("min_peer_version")
        )
        if error:
            raise ValueError(error)
        # slots dataclass 会重建类，显式传类给 super，避免零参数 super 的旧类闭包。
        return super(HelloPayload, cls).from_dict(data)


def _strategy_version_type_error(version: object, minimum: object) -> str:
    for name, value in (("protocol_version", version), ("min_peer_version", minimum)):
        if type(value) is not int:
            return f"{name} 必须是整数，不能使用 {type(value).__name__}"
    return ""


def check_strategy_version(peer: HelloPayload) -> tuple[bool, str]:
    """C4-01 版本兼容性检查 (双向通用, 由 server/client 在 hello 收到时调).

    规则:
    - 对端 protocol_version 必须 ∈ [MIN_STRATEGY_PEER_VERSION,
      STRATEGY_PROTOCOL_VERSION] (兼容窗口).
    - 对端 min_peer_version 必须 ≤ STRATEGY_PROTOCOL_VERSION (本端版本
      不能比对端要求的更旧).

    Returns
    -------
    tuple[bool, str]
        ``(ok, reason)``. ok=False 时 reason 含 critical 日志可用文本,
        调用方应关闭连接.
    """
    error = _strategy_version_type_error(peer.protocol_version, peer.min_peer_version)
    if error:
        return False, error
    if peer.protocol_version < MIN_STRATEGY_PEER_VERSION:
        return False, (
            f"对端版本 {peer.protocol_version} 低于本端最低接受版本 "
            f"{MIN_STRATEGY_PEER_VERSION}; 请升级对端"
        )
    if peer.protocol_version > STRATEGY_PROTOCOL_VERSION:
        return False, (
            f"对端版本 {peer.protocol_version} 高于本端当前版本 "
            f"{STRATEGY_PROTOCOL_VERSION}; 请升级本端或对端降级"
        )
    if peer.min_peer_version > STRATEGY_PROTOCOL_VERSION:
        return False, (
            f"本端版本 {STRATEGY_PROTOCOL_VERSION} 低于对端要求的最低版本 "
            f"{peer.min_peer_version}; 请升级本端"
        )
    return True, "ok"


# ──────────────────────────────────────────────────────────────────
# HFT → Worker：行情 / 持仓 / 订单结果
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class BarPayload(SerializableMixin):
    """聚合后的 Bar 推送.Worker 端按 ``bar_type`` 分发到 RemoteStrategy.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    instrument_id: str
    bar_type: str  # 例 "600000.SH-1-MINUTE-LAST-EXTERNAL"
    open: float
    high: float
    low: float
    close: float
    volume: float
    ts_event_ns: int
    ts_init_ns: int


@dataclass(frozen=True, slots=True)
class QuoteFeedPayload(SerializableMixin):
    """节流后的行情快照（可选订阅；默认 Worker 只用 Bar）.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    instrument_id: str
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    last_price: float
    ts_event_ns: int


@dataclass(frozen=True, slots=True)
class PositionSyncPayload(SerializableMixin):
    """单标的持仓快照（增量推送，每次 NT Portfolio 变化即 emit）.

    Worker 端 PortfolioMirror 据此维护本地视图.account_id 用于多账户场景，
    单账户时填默认值即可.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    instrument_id: str
    quantity: int  # 净仓（多 +、空 -）
    avg_px: float  # 持仓均价；0 表示无持仓
    realized_pnl: float
    unrealized_pnl: float
    timestamp_ns: int
    account_id: str = ""  # D-30 P1: 默认空字符串，兼容 from_dict 缺省场景
    strategy_id: str = ""  # 持仓归属策略；空串表示未归属仓。
    position_stream_id: str = ""  # Bridge 实例的唯一会话标识。
    position_sequence: int = 0  # 同会话持仓序号；快照行使用完整快照水位。


@dataclass(frozen=True, slots=True)
class OrderResultPayload(SerializableMixin):
    """订单状态变更回执 —— Worker 端 RemoteStrategy.on_order_result 接收.

    intent_id 是 Worker 端发起 OrderIntent 时生成的本地 ID；
    venue_order_id 是柜台返回的 ID（仅 ACCEPTED 之后才有）.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    intent_id: str
    venue_order_id: str  # ACCEPTED 前为空
    client_order_id: str  # NT 内部 ID（可空）
    status: str  # ACCEPTED / REJECTED / FILLED / PARTIALLY_FILLED / CANCELED / EXPIRED
    filled_quantity: int
    avg_fill_price: float
    rejection_reason: str
    timestamp_ns: int
    event_id: str = ""  # 正式传输必填，消费方按此持久去重


# ──────────────────────────────────────────────────────────────────
# Worker → HFT：下单意图 / 撤单 / 订阅 / 查询
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class OrderIntentPayload(SerializableMixin):
    """Worker 端策略发起的下单意图.

    intent_id 由 Worker 自行生成（建议格式：``{strategy}-{nanosec_ts}-{counter}``）.
    HFT 端走完 8 层 pre-trade 风控后转换为 NT SubmitOrder；
    最终结果通过 :class:`OrderResultPayload` 异步回送.

    D-30 收敛 P1 (2026-05-10): to_dict 由 SerializableMixin 提供；
    from_dict 保留自定义校验逻辑.
    """

    intent_id: str
    strategy_id: str
    instrument_id: str
    side: str  # BUY / SELL
    order_type: str  # MARKET / LIMIT / STOP_LIMIT / ...
    quantity: int
    price: float  # LIMIT 必填；MARKET 单可设 0
    time_in_force: str  # DAY / IOC / FOK / GTD
    post_only: bool
    account_id: str  # 多账户路由；空字符串走默认账户
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OrderIntentPayload:
        _required = (
            "intent_id",
            "strategy_id",
            "instrument_id",
            "side",
            "order_type",
            "quantity",
            "price",
        )
        _missing = [k for k in _required if k not in data]
        if _missing:
            raise ValueError(f"OrderIntentPayload.from_dict: missing required keys {_missing}")
        side_val = str(data["side"]).upper()
        if side_val not in ("BUY", "SELL"):
            raise ValueError(f"OrderIntentPayload: invalid side={side_val!r}, expected BUY/SELL")
        ot_val = str(data["order_type"]).upper()
        # C-M4 修复: 白名单与 dataclass 注释 (MARKET / LIMIT / STOP_LIMIT / ...)
        # 对齐，支持 NT OrderType 全集，避免新增类型被静态校验误拒。
        # 二次审计修正: 补充 MARKET_TO_LIMIT (华鑫 A 股五档剩转限核心类型) +
        # TRAILING_STOP_MARKET / TRAILING_STOP_LIMIT (追踪止损)。
        _valid_order_types = (
            "MARKET",
            "LIMIT",
            "STOP_LIMIT",
            "STOP_MARKET",
            "MARKET_TO_LIMIT",
            "MARKET_IF_TOUCHED",
            "LIMIT_IF_TOUCHED",
            "TRAILING_STOP_MARKET",
            "TRAILING_STOP_LIMIT",
        )
        if ot_val not in _valid_order_types:
            raise ValueError(
                f"OrderIntentPayload: invalid order_type={ot_val!r}, "
                f"expected one of {_valid_order_types}"
            )
        if not str(data.get("instrument_id", "")).strip():
            raise ValueError("OrderIntentPayload: instrument_id must be non-empty")
        # F1（第四批独立审计 2026-09-29）：旧裸 ``int(data["quantity"])`` 把
        # ``200.5`` 静默截断为 200、``True`` 变 1 股成单 —— 与 I1 及 D6 在便捷链/
        # 工厂/REST 建立的 fail-closed 口径分叉（策略单是 Worker→HFT 真金路径）。
        qty_val, _qty_err = coerce_int_quantity(data.get("quantity"), name="quantity")
        if qty_val is None or qty_val > 10_000_000:
            raise ValueError(
                f"OrderIntentPayload: invalid quantity={data.get('quantity')!r}, "
                "must be integer 1..10,000,000"
            )
        price_val = float(data["price"])
        if not math.isfinite(price_val):
            raise ValueError(f"OrderIntentPayload: invalid price={price_val}, NaN/Inf not allowed")
        if price_val < 0:
            raise ValueError(f"OrderIntentPayload: invalid price={price_val}, must be >= 0")
        return cls(
            intent_id=str(data["intent_id"]),
            strategy_id=str(data["strategy_id"]),
            instrument_id=str(data["instrument_id"]),
            side=side_val,
            order_type=ot_val,
            quantity=qty_val,
            price=price_val,
            time_in_force=str(data.get("time_in_force", "DAY")),
            post_only=bool(data.get("post_only", False)),
            account_id=str(data.get("account_id", "")),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(frozen=True, slots=True)
class CancelIntentPayload(SerializableMixin):
    """撤单意图.intent_id 引用要撤掉的原始下单意图.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    intent_id: str
    strategy_id: str
    venue_order_id: str = ""  # 可选；HFT 端可据此或本地 intent 映射定位订单


@dataclass(frozen=True, slots=True)
class SubscribeBarsPayload(SerializableMixin):
    """D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    tuple[str, ...] 字段的 list→tuple 自动转换由增强版 from_dict 处理.
    """

    strategy_id: str
    bar_types: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SubscribeQuotesPayload(SerializableMixin):
    """D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供."""

    strategy_id: str
    instrument_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RegisterStrategyPayload(SerializableMixin):
    """Worker 启动时调用一次：把 RemoteStrategy 元数据登记到 HFT 端.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    strategy_id: str
    instrument_ids: tuple[str, ...] = ()
    bar_types: tuple[str, ...] = ()
    account_id: str = ""


@dataclass(frozen=True, slots=True)
class QueryPositionPayload(SerializableMixin):
    """Worker 主动拉取持仓（启动初始化 / 心跳兜底）.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    strategy_id: str
    instrument_ids: tuple[str, ...] = ()  # 空集合 = 拉取所有标的
    snapshot_request_id: str = ""  # 非空时以 ACK 原子返回完整快照
    pending_intent_ids: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QueryPositionPayload:
        result = super(QueryPositionPayload, cls).from_dict(data)
        pending = result.pending_intent_ids
        if not isinstance(pending, tuple) or any(
            not isinstance(intent_id, str) or not intent_id.strip() for intent_id in pending
        ):
            raise ValueError("pending_intent_ids 必须是非空意图标识的列表")
        if len(pending) != len(set(pending)):
            raise ValueError("pending_intent_ids 不得重复")
        if pending and not result.snapshot_request_id:
            raise ValueError("订单恢复查询必须关联 snapshot_request_id")
        return result


@dataclass(frozen=True, slots=True)
class AccountBalancePayload(SerializableMixin):
    """账户余额快照 —— HFT → Worker.

    Worker 端 RemoteStrategy 读 ``self.portfolio.balance(currency)`` 拿到这里推送的值.
    HFT 端在账户成交 / 资金划转后发一次（RD-011, 2026-09-22：原宣称的
    Worker 主动 ``CMD_QUERY_ACCOUNT`` 拉取通道零生产者已退役，feed 推送为唯一路径）.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    account_id: str
    currency: str  # 例 "CNY"
    cash: float  # 可用现金
    equity: float  # 净值 = cash + 持仓市值
    margin: float  # 占用保证金（A 股可填 0）
    timestamp_ns: int


@dataclass(frozen=True, slots=True)
class InstrumentMetaPayload(SerializableMixin):
    """合约元数据 —— HFT → Worker.

    Worker 端 RemoteStrategy 通过 ``self.instrument_meta(instrument_id)`` 查 lot_size /
    tick_size 等下单必需字段.HFT 端在 Worker 注册策略时一次性推送相关合约的元数据.

    D-30 收敛 P1 (2026-05-10): to_dict / from_dict 由 SerializableMixin 提供.
    """

    instrument_id: str
    lot_size: int  # A 股 100；ETF / 港股可不同
    tick_size: float
    min_qty: int = 0
    max_qty: int = 0
    multiplier: float = 1.0  # 期货 / 期权时使用


__all__ = [
    "AccountBalancePayload",
    "BarPayload",
    "CancelIntentPayload",
    "InstrumentMetaPayload",
    "OrderIntentPayload",
    "OrderResultPayload",
    "PositionSyncPayload",
    "QueryPositionPayload",
    "QuoteFeedPayload",
    "RegisterStrategyPayload",
    "SubscribeBarsPayload",
    "SubscribeQuotesPayload",
]
