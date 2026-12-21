"""成交交付账本的契约与 SQLite schema（拆分自 execution_delivery_repo，大文件棘轮）。

内容
----
- 自建 ``execution_delivery_*`` 表 DDL / 索引 / 独立 schema 版本常量；
- 柜台事实契约（``TradeFact`` / ``FactRecord``）与确定性 TradeId 映射工具；
- 金额/价格 Decimal 安全字符串规范化与指纹序列化。

``execution_delivery_repo`` 在本模块之上只保留账本方法与 SQL 读写；公共可见名由
其 re-export，外部导入路径（``my_trader_pkg.engine.execution_delivery_repo``）不变。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

#: 身份字段规范 join 的分隔符（不可打印，避免与字段内容混淆）。
_IDENTITY_DELIM = "\x1f"

#: Crockford base32 字母表（去掉 I/L/O/U，避免人工抄录歧义）。
_CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

#: TradeId 固定长度：``XT`` + 32 字符 base32 = 34，留 2 字符余量。
_TRADE_ID_BODY_LEN = 32

#: 成交交付自建表的独立 schema 版本（与 ``persistence.SCHEMA_VERSION`` 解耦；
#: 只增不改，供 G6 候选安装树快照与安装后读回核对）。
DELIVERY_SCHEMA_VERSION = 2

#: 自建表统一前缀：``schema_snapshot()`` 只暴露本模块拥有的表/索引。
_TABLE_PREFIX = "execution_delivery_"

#: 费用最终性 P0（2026-10-27）：已有库的幂等列迁移（ALTER TABLE ADD COLUMN）。
#: 新库由 CREATE TABLE 直接带上同名列；迁移对每个缺列仅执行一次。
FEE_COLUMN_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("fees_status", "TEXT NOT NULL DEFAULT 'UNVERIFIED'"),
    ("fees_source", "TEXT NOT NULL DEFAULT ''"),
    ("fee_evidence_ref", "TEXT NOT NULL DEFAULT ''"),
)

#: 费用状态（单向状态机：UNVERIFIED → DERIVED → BROKER；不允许回退）。
FEE_STATUSES: tuple[str, ...] = ("UNVERIFIED", "DERIVED", "BROKER")
_FEE_STATUS_RANK: dict[str, int] = {status: rank for rank, status in enumerate(FEE_STATUSES)}

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_meta (
        key     TEXT PRIMARY KEY,
        value   TEXT NOT NULL
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_fact (
        fact_key            TEXT PRIMARY KEY,
        trade_id            TEXT NOT NULL UNIQUE,
        fingerprint         TEXT NOT NULL,
        stage               TEXT NOT NULL,
        stage_detail        TEXT NOT NULL DEFAULT '',
        account_id          TEXT NOT NULL,
        broker_order_id     TEXT NOT NULL,
        instrument_id       TEXT NOT NULL,
        side                TEXT NOT NULL,
        quantity            INTEGER NOT NULL,
        price               TEXT NOT NULL,
        traded_time_ns      INTEGER NOT NULL,
        synthetic           INTEGER NOT NULL,
        fees                TEXT NOT NULL DEFAULT '0',
        fees_status         TEXT NOT NULL DEFAULT 'UNVERIFIED',
        fees_source         TEXT NOT NULL DEFAULT '',
        fee_evidence_ref    TEXT NOT NULL DEFAULT '',
        quarantined         INTEGER NOT NULL DEFAULT 0,
        quarantine_reason   TEXT NOT NULL DEFAULT '',
        payload             TEXT NOT NULL,
        created_at_ns       INTEGER NOT NULL,
        updated_at_ns       INTEGER NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_exec_delivery_fact_stage ON execution_delivery_fact(stage);",
    "CREATE INDEX IF NOT EXISTS idx_exec_delivery_fact_order ON execution_delivery_fact("
    "account_id, broker_order_id);",
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_conflict (
        fact_key                TEXT NOT NULL,
        incoming_fingerprint    TEXT NOT NULL,
        seen_at_ns              INTEGER NOT NULL,
        PRIMARY KEY (fact_key, incoming_fingerprint)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_fee (
        fact_key            TEXT NOT NULL,
        correction_version  INTEGER NOT NULL,
        delta               TEXT NOT NULL,
        applied_at_ns       INTEGER NOT NULL,
        PRIMARY KEY (fact_key, correction_version)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_participant (
        fact_key        TEXT NOT NULL,
        participant     TEXT NOT NULL,
        payload         TEXT NOT NULL DEFAULT '',
        created_at_ns   INTEGER NOT NULL,
        PRIMARY KEY (fact_key, participant)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_reservation (
        reservation_id      TEXT PRIMARY KEY,
        account_id          TEXT NOT NULL,
        instrument_id       TEXT NOT NULL,
        order_id            TEXT NOT NULL,
        lineage_id          TEXT NOT NULL,
        quantity            INTEGER NOT NULL,
        funds               TEXT NOT NULL,
        consumed_quantity   INTEGER NOT NULL DEFAULT 0,
        version             INTEGER NOT NULL DEFAULT 0,
        released            INTEGER NOT NULL DEFAULT 0,
        release_reason      TEXT NOT NULL DEFAULT '',
        created_at_ns       INTEGER NOT NULL,
        updated_at_ns       INTEGER NOT NULL
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_reservation_fact (
        fact_key        TEXT PRIMARY KEY,
        reservation_id  TEXT NOT NULL,
        quantity        INTEGER NOT NULL,
        consumed_at_ns  INTEGER NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_exec_delivery_reservation_fact_rsv ON "
    "execution_delivery_reservation_fact(reservation_id);",
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_baseline (
        baseline_id     TEXT PRIMARY KEY,
        account_id      TEXT NOT NULL,
        instrument_id   TEXT NOT NULL,
        trading_day     TEXT NOT NULL,
        source          TEXT NOT NULL,
        query_start_ns  INTEGER NOT NULL,
        query_end_ns    INTEGER NOT NULL,
        fact_keys       TEXT NOT NULL,
        complete        INTEGER NOT NULL,
        created_at_ns   INTEGER NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_exec_delivery_baseline_scope ON "
    "execution_delivery_baseline(account_id, instrument_id, trading_day);",
    """
    CREATE TABLE IF NOT EXISTS execution_delivery_coverage (
        fact_key        TEXT PRIMARY KEY,
        baseline_id     TEXT NOT NULL,
        covered_at_ns   INTEGER NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_exec_delivery_coverage_baseline ON "
    "execution_delivery_coverage(baseline_id);",
)


class DeliveryDbUnavailable(RuntimeError):
    """状态库不可用（连接/事务/DDL 失败）。

    上层必须 fail-closed：保留有界待处理快照、停止增加风险的新单并告警，
    不得把异常降级成「0 条成交」或「无待确认」。
    """


def _canonical_decimal(value: Any, *, field: str) -> str:
    """把 Decimal 安全值规范化为稳定字符串；显式拒绝 float。"""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{field} 必须是 Decimal 安全字符串（禁 float/其他类型）: {value!r}")
    text = str(value).strip()
    if not text:
        raise ValueError(f"{field} 不能为空")
    try:
        decimal_value = Decimal(text)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field} 不是合法 Decimal 字符串: {value!r}") from exc
    if not decimal_value.is_finite():
        raise ValueError(f"{field} 必须是有限 Decimal: {value!r}")
    return format(decimal_value.normalize(), "f")


def _crockford_base32(data: bytes, length: int) -> str:
    """把字节串前 ``length * 5`` 位编码为 Crockford base32（大端定长）。"""
    if length <= 0:
        raise ValueError("length 必须为正整数")
    bits = int.from_bytes(data, "big")
    total_bits = len(data) * 8
    chars: list[str] = []
    for index in range(length):
        shift = total_bits - 5 * (index + 1)
        value = ((bits >> shift) & 0x1F) if shift >= 0 else ((bits << (-shift)) & 0x1F)
        chars.append(_CROCKFORD_ALPHABET[value])
    return "".join(chars)


def trade_id_for(fact_key: str) -> str:
    """默认的确定性 NT ``TradeId`` 映射（长度 34，<=36），仅首写且调用方未显式指定时使用。

    注意：适配器已有自己的确定性 TradeId 解析（原始 ``traded_id`` 或
    ``XT-<oid>-<digest>``）。为满足 SPEC §6.2「同一事实只分配一个 TradeId，
    回调/报告/DLQ/重启共用」，``record_fact`` 允许调用方显式传入稳定 id 并首写胜出；
    本函数只作为未传入时的默认映射，不覆盖已持久化的 id。
    """
    if not isinstance(fact_key, str) or not fact_key:
        raise ValueError(f"fact_key 必须是非空字符串: {fact_key!r}")
    digest = hashlib.sha256(b"execution-delivery-trade-id:" + fact_key.encode("utf-8")).digest()
    return "XT" + _crockford_base32(digest, _TRADE_ID_BODY_LEN)


def _validate_explicit_trade_id(trade_id: Any) -> str:
    """校验调用方显式传入的稳定 TradeId（非空 ASCII，长度 <= NT 的 36 上限）。"""
    if not isinstance(trade_id, str) or not trade_id.strip():
        raise ValueError(f"trade_id 必须是非空字符串: {trade_id!r}")
    if len(trade_id) > 36:
        raise ValueError(f"trade_id 超过 NT 上限 36 字符: {trade_id!r}")
    if not trade_id.isascii() or any(char.isspace() for char in trade_id):
        raise ValueError(f"trade_id 必须是 ASCII 且不含空白: {trade_id!r}")
    return trade_id


@dataclass(frozen=True, slots=True)
class TradeFact:
    """一笔柜台成交的不可变事实快照。

    ``trading_day`` 取柜台成交时间（``XtTrade.traded_time``）推导出的交易日，
    不用接收时间或钳制后的 ``ts_event``。``synthetic`` 区分真实成交与对账/模拟
    合成事实，两者永不合并。
    """

    broker_namespace: str
    account_type: str
    account_id: str
    trading_day: str
    venue: str
    broker_order_id: str
    broker_trade_id: str
    instrument_id: str
    side: str
    quantity: int
    price: str
    traded_time_ns: int
    synthetic: bool = False
    fees: str = "0"
    fees_status: str = "UNVERIFIED"
    fees_source: str = ""
    fee_evidence_ref: str = ""
    currency: str = "CNY"

    def __post_init__(self) -> None:
        for name in (
            "broker_namespace",
            "account_type",
            "account_id",
            "venue",
            "broker_order_id",
            "broker_trade_id",
            "instrument_id",
            "currency",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"TradeFact.{name} 必须是非空字符串: {value!r}")
        trading_day = self.trading_day
        if not isinstance(trading_day, str) or len(trading_day) != 8 or not trading_day.isdigit():
            raise ValueError(f"TradeFact.trading_day 必须是 YYYYMMDD: {trading_day!r}")
        if self.side not in ("BUY", "SELL"):
            raise ValueError(f"TradeFact.side 必须是 BUY/SELL: {self.side!r}")
        if self.fees_status not in FEE_STATUSES:
            raise ValueError(f"TradeFact.fees_status 非法: {self.fees_status!r}")
        if not isinstance(self.fees_source, str) or not isinstance(self.fee_evidence_ref, str):
            raise ValueError("TradeFact.fees_source/fee_evidence_ref 必须是字符串")
        if isinstance(self.quantity, bool) or not isinstance(self.quantity, int):
            raise ValueError(f"TradeFact.quantity 必须是整数股: {self.quantity!r}")
        if self.quantity <= 0:
            raise ValueError(f"TradeFact.quantity 必须为正: {self.quantity!r}")
        if isinstance(self.traded_time_ns, bool) or not isinstance(self.traded_time_ns, int):
            raise ValueError(f"TradeFact.traded_time_ns 必须为纳秒整数: {self.traded_time_ns!r}")
        if self.traded_time_ns <= 0:
            raise ValueError(f"TradeFact.traded_time_ns 必须为正: {self.traded_time_ns!r}")
        price = _canonical_decimal(self.price, field="TradeFact.price")
        if Decimal(price) <= 0:
            raise ValueError(f"TradeFact.price 必须为正: {self.price!r}")
        fees = _canonical_decimal(self.fees, field="TradeFact.fees")
        if not isinstance(self.synthetic, bool):
            raise ValueError(f"TradeFact.synthetic 必须是 bool: {self.synthetic!r}")
        object.__setattr__(self, "price", price)
        object.__setattr__(self, "fees", fees)

    @property
    def fact_key(self) -> str:
        """柜台事实身份键：身份字段规范 join 后 SHA-256（改名/重启不改变）。"""
        identity = _IDENTITY_DELIM.join(
            (
                self.broker_namespace,
                self.account_type,
                self.account_id,
                self.trading_day,
                self.venue,
                self.broker_order_id,
                self.broker_trade_id,
            )
        )
        return hashlib.sha256(identity.encode("utf-8")).hexdigest()

    @property
    def trade_id(self) -> str:
        """本事实唯一的 NT TradeId（回调/报告/DLQ/重启共用）。"""
        return trade_id_for(self.fact_key)

    def fingerprint(self) -> tuple[str, ...]:
        """不可变字段指纹；真实与合成也参与，保证两种事实永不互相覆盖。"""
        return (
            self.instrument_id,
            self.side,
            str(self.quantity),
            self.price,
            str(self.traded_time_ns),
            "SYNTHETIC" if self.synthetic else "REAL",
        )

    def to_payload(self) -> dict[str, Any]:
        """完整字段快照（JSON 落库，供重启后重建 TradeFact）。"""
        return {
            "broker_namespace": self.broker_namespace,
            "account_type": self.account_type,
            "account_id": self.account_id,
            "trading_day": self.trading_day,
            "venue": self.venue,
            "broker_order_id": self.broker_order_id,
            "broker_trade_id": self.broker_trade_id,
            "instrument_id": self.instrument_id,
            "side": self.side,
            "quantity": self.quantity,
            "price": self.price,
            "traded_time_ns": self.traded_time_ns,
            "synthetic": self.synthetic,
            "fees": self.fees,
            "fees_status": self.fees_status,
            "fees_source": self.fees_source,
            "fee_evidence_ref": self.fee_evidence_ref,
            "currency": self.currency,
        }


@dataclass(frozen=True, slots=True)
class FactRecord:
    """账本中的事实摘要（不含大 payload）。"""

    fact_key: str
    trade_id: str
    stage: str
    duplicate: bool = False
    conflict: bool = False
    fees_status: str = "UNVERIFIED"
    fees_source: str = ""
    fee_evidence_ref: str = ""


def _dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _fingerprint_json(fact: TradeFact) -> str:
    return _dumps(list(fact.fingerprint()))


def _row_get(row: Any, key: str | int, index: int) -> Any:
    """兼容 sqlite3.Row 与普通 tuple（测试/替身）；``key`` 为整数时按位置取列。"""
    if isinstance(key, int):
        return row[key]
    try:
        return row[key]
    except (IndexError, KeyError, TypeError):
        return row[index]
