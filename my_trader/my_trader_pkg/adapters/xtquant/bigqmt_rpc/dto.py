"""BigQMT 端口内部不可变 DTO。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any, Mapping, Sequence, TypeVar


def _decimal(value: Any, default: Decimal = Decimal("0")) -> Decimal:
    if value is None:
        return default
    try:
        result = Decimal(str(value))
    except Exception as exc:
        raise ValueError(f"invalid decimal: {value!r}") from exc
    if not result.is_finite():
        raise ValueError("decimal must be finite")
    return result


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _first_value(record: Mapping[str, Any], *names: str) -> Any:
    """按候选列名取第一个有效值。

    桥接端只把宿主 DataFrame 透传成 records，列名随方法/券商版本漂移，
    因此列名兼容集中在本函数，DTO 不各自散写 ``get`` 链。
    """
    for name in names:
        if name in record and record[name] is not None:
            return record[name]
    return None


def _optional_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    return _decimal(value)


def _optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(_decimal(value))
    except (ArithmeticError, ValueError) as exc:
        raise ValueError(f"invalid integer: {value!r}") from exc


T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class QuoteDTO:
    symbol: str
    last_price: Decimal
    source_ts_ns: int
    recv_ts_ns: int
    event_id: str = ""
    seq: int = 0
    epoch: str = ""
    bid_price: Decimal | None = None
    ask_price: Decimal | None = None
    bid_size: Decimal | None = None
    ask_size: Decimal | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, recv_ts_ns: int | None = None) -> QuoteDTO:
        return cls(
            symbol=str(raw.get("symbol") or raw.get("stock_code") or ""),
            last_price=_decimal(raw.get("last_price", raw.get("price"))),
            source_ts_ns=int(raw.get("source_ts_ns", raw.get("timestamp_ns", 0))),
            recv_ts_ns=int(recv_ts_ns if recv_ts_ns is not None else raw.get("recv_ts_ns", 0)),
            event_id=str(raw.get("event_id", "")),
            seq=int(raw.get("seq", 0)),
            epoch=str(raw.get("epoch", "")),
            bid_price=_decimal(raw["bid_price"]) if raw.get("bid_price") is not None else None,
            ask_price=_decimal(raw["ask_price"]) if raw.get("ask_price") is not None else None,
            bid_size=_decimal(raw["bid_size"]) if raw.get("bid_size") is not None else None,
            ask_size=_decimal(raw["ask_size"]) if raw.get("ask_size") is not None else None,
        )

    def as_dict(self) -> dict[str, Any]:
        result = asdict(self)
        for key, value in list(result.items()):
            if isinstance(value, Decimal):
                result[key] = str(value)
        return result

    @property
    def stock_code(self) -> str:
        return self.symbol

    @property
    def avg_price(self) -> Decimal:
        return self.last_price

    @property
    def traded_price(self) -> Decimal:
        return self.last_price


@dataclass(frozen=True, slots=True)
class SubscriptionDTO:
    subscription_id: str
    symbols: tuple[str, ...]
    epoch: str
    seq: int
    accepted: bool = True


@dataclass(frozen=True, slots=True)
class SnapshotDTO:
    symbol: str
    quote: QuoteDTO | None = None
    asof_ts_ns: int = 0
    complete: bool = True


@dataclass(frozen=True, slots=True)
class InstrumentDetailDTO:
    symbol: str
    exchange: str = ""
    price_tick: Decimal = Decimal("0")
    lot_size: int = 100
    upper_limit: Decimal | None = None
    lower_limit: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class DividendFactorsDTO:
    symbol: str
    ex_date: str = ""
    cash: Decimal = Decimal("0")
    share_ratio: Decimal = Decimal("0")
    # 官方 get_divid_factors 按除权日返回多行记录（#10155 起逐行保留），
    # 消费方 apply_xtdata_factors 按记录集消费，故 raw 是行序列而非单个映射。
    raw: Sequence[Mapping[str, Any]] = field(default_factory=tuple)


@dataclass(frozen=True, slots=True)
class PeriodBarDTO:
    """HistoryPort ``period_query`` 的单行记录。

    桥接端只把宿主 DataFrame 透传成 records（列名随 period/券商版本漂移），
    因此核心数值列按官方 K 线列名映射、缺失即 ``None``，原始行完整保留在
    ``raw``；非 K 线的 period 型数据（公告/互动易/涨跌停表现）只能靠 ``raw`` 读。
    """

    symbol: str = ""
    period: str = ""
    time: str = ""
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None
    volume: Decimal | None = None
    amount: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(
        cls, raw: Mapping[str, Any], *, symbol: str = "", period: str = ""
    ) -> PeriodBarDTO:
        record = dict(raw)
        return cls(
            symbol=symbol or _text(_first_value(record, "stock_code", "symbol")),
            period=period or _text(record.get("period")),
            time=_text(_first_value(record, "time", "date", "trade_date")),
            open=_optional_decimal(record.get("open")),
            high=_optional_decimal(record.get("high")),
            low=_optional_decimal(record.get("low")),
            close=_optional_decimal(record.get("close")),
            volume=_optional_decimal(record.get("volume")),
            amount=_optional_decimal(record.get("amount")),
            raw=record,
        )


@dataclass(frozen=True, slots=True)
class HistoryBarDTO:
    """标准 K 线单行（``history_data``）。

    与 ``PeriodBarDTO`` 的分工：本 DTO 只承载 QMT 标准周期 K 线，``time`` 由桥接端
    从 DataFrame index 还原（不是列），数值列缺失即 ``None``，原始行完整留在 ``raw``。
    """

    symbol: str = ""
    period: str = ""
    time: str = ""
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None
    volume: Decimal | None = None
    amount: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(
        cls, raw: Mapping[str, Any], *, symbol: str = "", period: str = ""
    ) -> HistoryBarDTO:
        record = dict(raw)
        return cls(
            symbol=symbol or _text(_first_value(record, "stock_code", "symbol")),
            period=period or _text(record.get("period")),
            time=_text(_first_value(record, "time", "date", "trade_date")),
            open=_optional_decimal(record.get("open")),
            high=_optional_decimal(record.get("high")),
            low=_optional_decimal(record.get("low")),
            close=_optional_decimal(record.get("close")),
            volume=_optional_decimal(record.get("volume")),
            amount=_optional_decimal(record.get("amount")),
            raw=record,
        )


@dataclass(frozen=True, slots=True)
class LonghubangDTO:
    """龙虎榜一行；席位/成交明细字段待双源对拍（HP-3）后按 ``raw`` 补齐。"""

    symbol: str = ""
    trade_date: str = ""
    reason: str = ""
    close: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, symbol: str = "") -> LonghubangDTO:
        record = dict(raw)
        return cls(
            symbol=symbol or _text(_first_value(record, "stock_code", "symbol")),
            trade_date=_text(_first_value(record, "trade_date", "date", "time")),
            reason=_text(_first_value(record, "reason", "lhb_reason")),
            close=_optional_decimal(record.get("close")),
            raw=record,
        )


@dataclass(frozen=True, slots=True)
class NorthFinanceDTO:
    """北向资金一行；列名以宿主 ``get_north_finance_change`` 实际返回为准。"""

    trade_date: str = ""
    period: str = ""
    net_buy: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, period: str = "") -> NorthFinanceDTO:
        record = dict(raw)
        return cls(
            trade_date=_text(_first_value(record, "trade_date", "date", "time")),
            period=period or _text(record.get("period")),
            net_buy=_optional_decimal(_first_value(record, "netBuy", "net_buy")),
            raw=record,
        )


@dataclass(frozen=True, slots=True)
class HolderNumDTO:
    """股东户数。

    桥接端按报告期返回多行，而本 DTO 是单一对象：``raw`` 取首行，
    ``history`` 保留全部报告期行，避免多期数据被静默截断。
    """

    symbol: str = ""
    report_date: str = ""
    holder_num: int | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)
    history: Sequence[Mapping[str, Any]] = field(default_factory=tuple)

    @classmethod
    def from_records(
        cls, records: Sequence[Mapping[str, Any]], *, symbol: str = ""
    ) -> HolderNumDTO | None:
        rows = [dict(row) for row in records]
        if not rows:
            return None
        first = rows[0]
        return cls(
            symbol=symbol or _text(_first_value(first, "stock_code", "symbol")),
            report_date=_text(_first_value(first, "report_date", "end_date", "date", "time")),
            holder_num=_optional_int(_first_value(first, "holdNum", "holder_num", "hold_num")),
            raw=first,
            history=tuple(rows),
        )


@dataclass(frozen=True, slots=True)
class Top10HolderDTO:
    """十大（流通）股东一行；列名待双源对拍（HP-3）后按 ``raw`` 补齐。"""

    symbol: str = ""
    report_date: str = ""
    rank: int | None = None
    holder_name: str = ""
    hold_num: Decimal | None = None
    hold_ratio: Decimal | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, symbol: str = "") -> Top10HolderDTO:
        record = dict(raw)
        return cls(
            symbol=symbol or _text(_first_value(record, "stock_code", "symbol")),
            report_date=_text(_first_value(record, "report_date", "end_date", "date", "time")),
            rank=_optional_int(_first_value(record, "rank", "holder_rank")),
            holder_name=_text(
                _first_value(record, "traderName", "holder_name", "shareholder_name", "name")
            ),
            hold_num=_optional_decimal(_first_value(record, "holdNum", "hold_num", "volume")),
            hold_ratio=_optional_decimal(_first_value(record, "holdRatio", "hold_ratio", "ratio")),
            raw=record,
        )


@dataclass(frozen=True, slots=True)
class AccountInfoDTO:
    account_id: str
    account_type: str = "STOCK"
    status: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AssetDTO:
    account_id: str
    cash: Decimal = Decimal("0")
    frozen_cash: Decimal = Decimal("0")
    market_value: Decimal = Decimal("0")
    total_asset: Decimal = Decimal("0")
    raw: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PositionDTO:
    account_id: str
    symbol: str
    volume: int = 0
    can_use_volume: int = 0
    open_price: Decimal = Decimal("0")
    market_value: Decimal = Decimal("0")
    raw: Mapping[str, Any] = field(default_factory=dict)

    @property
    def stock_code(self) -> str:
        return self.symbol

    @property
    def avg_price(self) -> Decimal:
        return self.open_price


@dataclass(frozen=True, slots=True)
class OrderDTO:
    account_id: str
    symbol: str
    order_id: str = ""
    client_order_id: str = ""
    order_status: str = ""
    order_type: str = ""
    side: str = ""
    price: Decimal = Decimal("0")
    volume: int = 0
    traded_volume: int = 0
    order_seq: int = 0
    event_id: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)

    @property
    def stock_code(self) -> str:
        """兼容 xttrader 回调读取的字段名。"""
        return self.symbol

    @property
    def avg_price(self) -> Decimal:
        """兼容 xttrader 订单对象的均价字段。"""
        return self.price

    @property
    def traded_price(self) -> Decimal:
        """兼容 xttrader 订单对象的成交价字段。"""
        return self.price

    @property
    def order_volume(self) -> int:
        return self.volume

    @property
    def order_sysid(self) -> str:
        return str(self.raw.get("order_sysid", self.order_id))


@dataclass(frozen=True, slots=True)
class TradeDTO:
    account_id: str
    symbol: str
    trade_id: str = ""
    order_id: str = ""
    client_order_id: str = ""
    side: str = ""
    price: Decimal = Decimal("0")
    volume: int = 0
    trade_ts_ns: int = 0
    event_id: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)

    @property
    def stock_code(self) -> str:
        """兼容 xttrader 成交回调读取的字段名。"""
        return self.symbol

    @property
    def traded_price(self) -> Decimal:
        return self.price

    @property
    def traded_volume(self) -> int:
        return self.volume

    @property
    def avg_price(self) -> Decimal:
        return self.price

    @property
    def order_sysid(self) -> str:
        return str(self.raw.get("order_sysid", self.order_id))

    @property
    def traded_id(self) -> str:
        return self.trade_id


@dataclass(frozen=True, slots=True)
class RequestOutcomeDTO:
    request_id: str
    status: str
    order_id: str | None = None
    message: str = ""
    operation_id: str | None = None
    raw: Mapping[str, Any] = field(default_factory=dict)

    @property
    def is_not_executed(self) -> bool:
        return self.status.upper() == "NOT_EXECUTED"

    @property
    def is_unknown(self) -> bool:
        return self.status.upper() in {"UNKNOWN", "PENDING", "TIMEOUT"}


@dataclass(frozen=True, slots=True)
class RpcResponseDTO:
    request_id: str
    ok: bool
    result: Any = None
    error_code: str | None = None
    error_message: str = ""
    event_id: str = ""


@dataclass(frozen=True, slots=True)
class ChannelAdmissionContext:
    """通道层最小输入；不携带 RiskEngine/RiskPipeline 对象。"""

    bridge_id: str
    account_id: str
    client_id: str
    execution_health: str
    data_health: str = "HEALTHY"
    capabilities: frozenset[str] = frozenset()
    lease_valid: bool = True
    requires_fresh_data: bool = False
    operation: str = "submit"


@dataclass(frozen=True, slots=True)
class ChannelAdmissionDecision:
    allowed: bool
    decision_domain: str
    rule_id: str
    cause: str
    request_id: str | None = None
    operation_id: str | None = None


__all__ = [name for name in globals() if not name.startswith("_")]
