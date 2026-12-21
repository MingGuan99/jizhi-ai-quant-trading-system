"""4 张表的 Iceberg Schema (Phase 2 S2.2 PR-A, 2026-05-15).

表 → topic 映射 (与 ``infra/redpanda/topics.yaml`` 对齐)
=====================================================
- ``quotes``    ← ``md.quote.snap.v1``   (聚合行情快照, EVT_QUOTE_UPDATE)
- ``bars_1m``   ← ``md.bar.1m.v1``        (1 分钟 K 线, EVT_BAR_FEED)
- ``orders``    ← ``oms.order.v1`` (filter EVT_ORDER_UPDATE)
- ``positions`` ← ``oms.order.v1`` (filter EVT_POSITION_UPDATE)

Schema 设计原则
==============
1. **frame_* 前缀**: 来自 IPC 帧元数据 (``ver``/``type``/``trace_id``/``ts``/``seq``),
   每张表通用; 便于跨表 JOIN trace_id 做决策溯源。
2. **payload 字段展开**: 业务字段直接落表, 避免 DuckDB 查询时 JSON_EXTRACT。
   payload 中**已知字段**进列, **未知字段**全部塞 ``extras`` (JSON 字符串)
   做向前兼容 — 这是"先严后宽"策略, 后续按 OLAP 实际需求 schema-evolve 提取。
3. **field_id 严格分配**: Iceberg 用 field_id 而非 name 做 schema 演化,
   一旦发布**不可改 id**。本文件统一从 1 开始, 每张表独立编号空间。
4. **TimestampType**: 帧 ``ts`` 是 Unix 秒 (含亚秒小数), 写入时转换为
   ``timestamp(microseconds)``。
5. **partition spec 不在本文件**: 后续 writer (PR-B) 决定 partition 策略
   (典型 `day(frame_ts) + bucket(instrument_id, 16)`); schema 与 partition
   是 Iceberg 两个独立维度。

Schema evolution 约定
=====================
- **加列**: 直接在末尾追加 `NestedField`, 自增 field_id (要保留 highest+1)。
- **删列**: 标记 deprecated 但不删 field_id 占位; pyiceberg 支持 drop_column 但
  下游必须先升级查询。
- **改类型**: 仅允许 widening (int → long, float → double); 其他需新建列。
- 每次改动**必须同步**升级 ``SCHEMA_VERSION`` 常量 + 写入器 header 的 ``schema_version``。
"""

from __future__ import annotations

from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow

from pyiceberg.schema import Schema
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)

# 同步增长: 每个 schema 改动一次, +1
SCHEMA_VERSION: int = 1


# ──────────────────────────────────────────────────────────────────
# quotes ← md.quote.snap.v1 (EVT_QUOTE_UPDATE)
# 字段 id: 1-19 帧元数据, 20-49 quote 业务, 50 extras
# ──────────────────────────────────────────────────────────────────

QUOTES_SCHEMA: Schema = Schema(
    # ── 帧元数据 ──
    NestedField(1, "frame_ver", IntegerType(), required=True, doc="IPC 协议版本"),
    NestedField(2, "frame_type", StringType(), required=True, doc="事件类型 (= 'quote_update')"),
    NestedField(3, "frame_trace_id", StringType(), required=False, doc="决策链 trace_id"),
    NestedField(
        4,
        "frame_ts",
        TimestampType(),
        required=True,
        doc="帧落地时刻 (Unix 秒转换到 us)",
    ),
    NestedField(5, "frame_seq", LongType(), required=False, doc="EngineIPCServer 全局单调 seq"),
    NestedField(6, "frame_message_id", StringType(), required=False, doc="IPC message id"),
    NestedField(7, "via_channel", StringType(), required=False, doc="huaxin / xtquant"),
    # ── quote payload ──
    NestedField(20, "instrument_id", StringType(), required=True, doc="600519.SH 风格"),
    NestedField(21, "bid", DoubleType(), required=False),
    NestedField(22, "ask", DoubleType(), required=False),
    NestedField(23, "bid_size", LongType(), required=False),
    NestedField(24, "ask_size", LongType(), required=False),
    NestedField(25, "last", DoubleType(), required=False),
    NestedField(26, "volume", LongType(), required=False),
    NestedField(27, "open", DoubleType(), required=False),
    NestedField(28, "high", DoubleType(), required=False),
    NestedField(29, "low", DoubleType(), required=False),
    NestedField(30, "close", DoubleType(), required=False),
    NestedField(31, "turnover", DoubleType(), required=False, doc="成交额 (¥)"),
    NestedField(32, "quote_ts", TimestampType(), required=False, doc="交易所原始时间戳 (如有)"),
    # ── 兼容性兜底 ──
    NestedField(
        50, "extras", StringType(), required=False, doc="未识别 payload 字段 (JSON 字符串)"
    ),
    identifier_field_ids=[],  # 不设主键; Iceberg 暂不支持 row-level upsert
)


# ──────────────────────────────────────────────────────────────────
# bars_1m ← md.bar.1m.v1 (EVT_BAR_FEED)
# ──────────────────────────────────────────────────────────────────

BARS_1M_SCHEMA: Schema = Schema(
    # ── 帧元数据 ──
    NestedField(1, "frame_ver", IntegerType(), required=True),
    NestedField(2, "frame_type", StringType(), required=True, doc="= 'bar_feed'"),
    NestedField(3, "frame_trace_id", StringType(), required=False),
    NestedField(4, "frame_ts", TimestampType(), required=True),
    NestedField(5, "frame_seq", LongType(), required=False),
    NestedField(6, "frame_message_id", StringType(), required=False),
    NestedField(7, "via_channel", StringType(), required=False),
    # ── bar payload ──
    NestedField(20, "instrument_id", StringType(), required=True),
    NestedField(21, "bar_open_ts", TimestampType(), required=True, doc="K 线起始时刻"),
    NestedField(22, "bar_close_ts", TimestampType(), required=False, doc="K 线截止时刻 (open+1m)"),
    NestedField(23, "open", DoubleType(), required=False),
    NestedField(24, "high", DoubleType(), required=False),
    NestedField(25, "low", DoubleType(), required=False),
    NestedField(26, "close", DoubleType(), required=False),
    NestedField(27, "volume", LongType(), required=False),
    NestedField(28, "turnover", DoubleType(), required=False),
    NestedField(29, "trades", LongType(), required=False, doc="本根 bar 内成交笔数"),
    NestedField(30, "vwap", DoubleType(), required=False),
    # ── 兼容性兜底 ──
    NestedField(50, "extras", StringType(), required=False),
)


# ──────────────────────────────────────────────────────────────────
# orders ← oms.order.v1 (EVT_ORDER_UPDATE)
# ──────────────────────────────────────────────────────────────────

ORDERS_SCHEMA: Schema = Schema(
    # ── 帧元数据 ──
    NestedField(1, "frame_ver", IntegerType(), required=True),
    NestedField(2, "frame_type", StringType(), required=True, doc="= 'order_update'"),
    NestedField(3, "frame_trace_id", StringType(), required=False),
    NestedField(4, "frame_ts", TimestampType(), required=True),
    NestedField(5, "frame_seq", LongType(), required=False),
    NestedField(6, "frame_message_id", StringType(), required=False),
    NestedField(7, "via_channel", StringType(), required=False),
    # ── order payload ──
    NestedField(20, "client_order_id", StringType(), required=True),
    NestedField(21, "venue_order_id", StringType(), required=False, doc="交易所返回单号"),
    NestedField(22, "instrument_id", StringType(), required=True),
    NestedField(23, "side", StringType(), required=False, doc="BUY / SELL"),
    NestedField(24, "order_type", StringType(), required=False, doc="LIMIT / MARKET / STOP / ..."),
    NestedField(25, "time_in_force", StringType(), required=False, doc="GTC / IOC / FOK / DAY"),
    NestedField(26, "qty", LongType(), required=False, doc="原始委托数量"),
    NestedField(27, "price", DoubleType(), required=False, doc="委托价 (市价单可空)"),
    NestedField(
        28, "status", StringType(), required=False, doc="SUBMITTED / FILLED / CANCELED / ..."
    ),
    NestedField(29, "filled_qty", LongType(), required=False),
    NestedField(30, "avg_fill_price", DoubleType(), required=False),
    NestedField(31, "leaves_qty", LongType(), required=False),
    NestedField(32, "commission", DoubleType(), required=False),
    NestedField(33, "strategy_id", StringType(), required=False, doc="发起策略名"),
    NestedField(34, "account_id", StringType(), required=False),
    # ── 兼容性兜底 ──
    NestedField(50, "extras", StringType(), required=False),
)


# ──────────────────────────────────────────────────────────────────
# positions ← oms.order.v1 (EVT_POSITION_UPDATE)
# ──────────────────────────────────────────────────────────────────

POSITIONS_SCHEMA: Schema = Schema(
    # ── 帧元数据 ──
    NestedField(1, "frame_ver", IntegerType(), required=True),
    NestedField(2, "frame_type", StringType(), required=True, doc="= 'position_update'"),
    NestedField(3, "frame_trace_id", StringType(), required=False),
    NestedField(4, "frame_ts", TimestampType(), required=True),
    NestedField(5, "frame_seq", LongType(), required=False),
    NestedField(6, "frame_message_id", StringType(), required=False),
    NestedField(7, "via_channel", StringType(), required=False),
    # ── position payload ──
    NestedField(20, "instrument_id", StringType(), required=True),
    NestedField(21, "account_id", StringType(), required=False),
    NestedField(22, "qty", LongType(), required=False, doc="净持仓数量 (正=多 / 负=空)"),
    NestedField(23, "avg_price", DoubleType(), required=False),
    NestedField(24, "realized_pnl", DoubleType(), required=False),
    NestedField(25, "unrealized_pnl", DoubleType(), required=False),
    NestedField(26, "market_value", DoubleType(), required=False),
    NestedField(27, "available_qty", LongType(), required=False, doc="可用 (T+1 之前的不可卖)"),
    NestedField(28, "frozen_qty", LongType(), required=False, doc="冻结数量"),
    NestedField(29, "strategy_id", StringType(), required=False),
    # ── 兼容性兜底 ──
    NestedField(50, "extras", StringType(), required=False),
)


# ──────────────────────────────────────────────────────────────────
# factor_signals ← S2.3 PR-C (因子研究产物)
# 权威 = research 域 publisher 的 parquet（实盘策略在读）; 其 Iceberg
# additive 副本随湖仓重设计 A4 退役（同数据第二份副本, 生产零调用方）。
# 本 schema 保留: 经 batch_writer 写分析表时仍是列契约。
# ──────────────────────────────────────────────────────────────────

FACTOR_SIGNALS_SCHEMA: Schema = Schema(
    # 帧元数据 (因子发布时刻, 非 Kafka 帧)
    NestedField(1, "frame_ver", IntegerType(), required=True),
    NestedField(2, "frame_type", StringType(), required=True, doc="= 'factor_signal'"),
    NestedField(3, "frame_ts", TimestampType(), required=True, doc="发布时刻"),
    NestedField(4, "frame_message_id", StringType(), required=False),
    # 因子元数据
    NestedField(20, "factor_id", StringType(), required=True, doc="因子唯一 ID"),
    NestedField(21, "factor_expression", StringType(), required=False, doc="因子表达式 (可选)"),
    NestedField(22, "model_id", StringType(), required=False, doc="模型/版本 ID (可选)"),
    NestedField(23, "trade_date", StringType(), required=True, doc="交易日 YYYY-MM-DD"),
    NestedField(24, "universe", StringType(), required=False, doc="股票池 (e.g. csi300)"),
    # signal payload
    NestedField(30, "instrument_id", StringType(), required=True),
    NestedField(31, "signal_score", DoubleType(), required=False, doc="标准化后排序分数"),
    NestedField(32, "signal_score_raw", DoubleType(), required=False, doc="原始模型/因子分数"),
    NestedField(33, "signal_rank", IntegerType(), required=False, doc="当日截面 rank (1=最强)"),
    NestedField(34, "signal_score_norm", DoubleType(), required=False, doc="当日截面 z-score"),
    NestedField(35, "industry", StringType(), required=False, doc="申万一级行业 (中性化用)"),
    NestedField(50, "extras", StringType(), required=False),
)


# ──────────────────────────────────────────────────────────────────
# 表注册表 (与 catalog 创建 / writer 路由共用)
# ──────────────────────────────────────────────────────────────────

ICEBERG_SCHEMAS: dict[str, Schema] = {
    "quotes": QUOTES_SCHEMA,
    "bars_1m": BARS_1M_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "positions": POSITIONS_SCHEMA,
    "factor_signals": FACTOR_SIGNALS_SCHEMA,
}


# Kafka topic → Iceberg 表名映射。一个 topic 可能落多张表 (e.g. oms.order.v1
# 同时落 orders 和 positions, 按事件类型分流)。
ICEBERG_TOPIC_TO_TABLE: dict[str, tuple[str, ...]] = {
    "md.quote.snap.v1": ("quotes",),
    "md.bar.1m.v1": ("bars_1m",),
    "oms.order.v1": ("orders", "positions"),
}


# 帧 type 字段 → 落 哪张表 (用于 oms.order.v1 内部分流)
EVENT_TYPE_TO_TABLE: dict[str, str] = {
    "quote_update": "quotes",
    "EVT_QUOTE_UPDATE": "quotes",
    "bar_feed": "bars_1m",
    "EVT_BAR_FEED": "bars_1m",
    "order_update": "orders",
    "EVT_ORDER_UPDATE": "orders",
    "position_update": "positions",
    "EVT_POSITION_UPDATE": "positions",
}


# ──────────────────────────────────────────────────────────────────
# 工具: Iceberg Schema → Arrow Schema 转换
#   pyiceberg.Table.schema().as_arrow() 已有此功能, 这里只是个 thin wrapper
#   让调用方不必直接持有 Schema 对象。
# ──────────────────────────────────────────────────────────────────


def iceberg_to_arrow_schema(table_name: str) -> pyarrow.Schema:
    """返回指定表的 Arrow Schema, 用于 writer 构造 RecordBatch。"""
    if table_name not in ICEBERG_SCHEMAS:
        raise KeyError(f"unknown lakehouse table: {table_name!r}")
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    return schema_to_pyarrow(ICEBERG_SCHEMAS[table_name])


__all__ = [
    "BARS_1M_SCHEMA",
    "EVENT_TYPE_TO_TABLE",
    "FACTOR_SIGNALS_SCHEMA",
    "ICEBERG_SCHEMAS",
    "ICEBERG_TOPIC_TO_TABLE",
    "ORDERS_SCHEMA",
    "POSITIONS_SCHEMA",
    "QUOTES_SCHEMA",
    "SCHEMA_VERSION",
    "iceberg_to_arrow_schema",
]


def _strip_field_metadata(schema: Any) -> Any:
    """剥掉 ``PARQUET:field_id`` 之类的字段级 metadata。

    pyiceberg 的 ``schema_to_pyarrow()`` 会给每个 field 加 ``PARQUET:field_id``
    metadata, 但 ``iceberg_table.scan().to_arrow()`` 返回的 schema 没这个 key。
    ``Table.append()`` 内部用严格 schema 比较, metadata 不一致会被拒。

    湖仓重设计 A4（2026-10-03）: 自退役的 Kafka sidecar（``iceberg_writer.py``
    退役件）迁入 —— append 链（batch_writer / 测试造数）都要这层剥离, 它属于
    schema 换算家族, 权威家在本模块。
    """
    import pyarrow as pa  # 与本模块其余入口同款惰性 import

    new_fields = []
    for f in schema:
        # 仅保留 doc 等真正 schema-level metadata, 砍掉 parquet-specific id 注解
        new_fields.append(pa.field(f.name, f.type, nullable=f.nullable))
    return pa.schema(new_fields)
