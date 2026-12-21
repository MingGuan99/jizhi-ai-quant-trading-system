"""标准 FeatureView 定义 (Phase 2 S2.3 PR-B, 2026-05-15).

定义 Iceberg 表上的"开箱即用"FeatureView, 供训练 / 推理 / Agent 调用方
直接引用。S2.3 PR-C 接入因子时把 ``factor_signals`` 也注册进来。

设计原则
========
- **一个 source_table 一个 FeatureView**。多源 JOIN 由调用方在 SQL 里做,
  不在 FeatureView 层耦合。
- **frame_ts 是统一的 event_time**。所有 view 都用同一列, point-in-time
  join 在多 view 链式 JOIN 时也保持一致语义。
- **TTL 按业务真实可用窗口**, 不要无限大也不要太短:
  * 实时类 (quotes / bars_1m): 1 小时 (盘中信号不会用到 1h 前的 bid)
  * 状态类 (positions): 7 天 (T+1 + 节假日)
- **schema 字段是"特征列", 不含 frame_*** 元数据。元数据用 frame_ts 等做
  point-in-time, 业务列才是要 join 进 entity 的数据。

使用
====
::

    from my_trader_pkg.lakehouse import FeatureStore
    from my_trader_pkg.lakehouse.feature_views import register_standard_views

    store = FeatureStore()
    register_standard_views(store)

    # 训练侧
    df = store.get_historical_features(
        entity_df=labels,
        features=[
            "quote_features:bid",
            "quote_features:ask",
            "bar_1m_features:vwap",
            "position_features:qty",
        ],
    )

    # 推理侧
    store.materialize("quote_features")
    feats = store.get_online_features(
        entity_rows=[{"instrument_id": "600519.SH"}],
        features=["quote_features:bid", "quote_features:ask"],
    )
"""

from __future__ import annotations

from my_trader_pkg.lakehouse.feature_server import Entity, FeatureStore, FeatureView, Field

# ──────────────────────────────────────────────────────────────────
# Entities (跨 view 共享)
# ──────────────────────────────────────────────────────────────────


INSTRUMENT_ENTITY = Entity(
    name="instrument",
    join_key="instrument_id",
    description="股票/期货标的 (e.g. 600519.SH / IF2509)",
)


FACTOR_ENTITY = Entity(
    name="factor",
    join_key="factor_id",
    description="因子 ID (在 factor_store 注册)",
)


# ──────────────────────────────────────────────────────────────────
# Standard FeatureViews
# ──────────────────────────────────────────────────────────────────


QUOTE_FEATURES = FeatureView(
    name="quote_features",
    entities=(INSTRUMENT_ENTITY,),
    schema=(
        Field("bid", "double", "买一价"),
        Field("ask", "double", "卖一价"),
        Field("bid_size", "long", "买一量 (股)"),
        Field("ask_size", "long", "卖一量 (股)"),
        Field("last", "double", "最新成交价"),
        Field("volume", "long", "累计成交量 (股)"),
        Field("turnover", "double", "累计成交额 (¥)"),
    ),
    source_table="quotes",
    timestamp_column="frame_ts",
    ttl_seconds=3600,  # 1h
    description="聚合行情快照特征（来自 Iceberg quotes 表的批量/快照写入）",
)


BAR_1M_FEATURES = FeatureView(
    name="bar_1m_features",
    entities=(INSTRUMENT_ENTITY,),
    schema=(
        Field("open", "double", "1m bar 开盘价"),
        Field("high", "double", "1m bar 最高价"),
        Field("low", "double", "1m bar 最低价"),
        Field("close", "double", "1m bar 收盘价"),
        Field("volume", "long", "1m bar 成交量"),
        Field("turnover", "double", "1m bar 成交额"),
        Field("trades", "long", "1m bar 成交笔数"),
        Field("vwap", "double", "1m bar VWAP"),
    ),
    source_table="bars_1m",
    timestamp_column="frame_ts",
    ttl_seconds=3600,  # 1h
    description="1 分钟 K 线特征（来自 Iceberg bars_1m 表的批量写入）",
)


POSITION_FEATURES = FeatureView(
    name="position_features",
    entities=(INSTRUMENT_ENTITY,),
    schema=(
        Field("qty", "long", "净持仓数量"),
        Field("avg_price", "double", "持仓均价"),
        Field("realized_pnl", "double", "已实现 PnL"),
        Field("unrealized_pnl", "double", "未实现 PnL"),
        Field("market_value", "double", "持仓市值"),
        Field("available_qty", "long", "可用数量 (T+1 后)"),
        Field("frozen_qty", "long", "冻结数量"),
    ),
    source_table="positions",
    timestamp_column="frame_ts",
    ttl_seconds=86400 * 7,  # 7d (T+1 + 节假日)
    description="持仓状态特征（来自 Iceberg positions 表的 OMS 快照批量写入）",
)


# S2.3 PR-C: 复合 entity (instrument + factor) 的因子信号 view。
# 调用方的 entity_df 必须同时含 ``instrument_id`` 和 ``factor_id`` 列,
# 然后才能 join 到具体某个因子在某个标的的当时分数。
FACTOR_SIGNAL_FEATURES = FeatureView(
    name="factor_signal_features",
    entities=(INSTRUMENT_ENTITY, FACTOR_ENTITY),
    schema=(
        Field("signal_score", "double", "标准化后排序分数"),
        Field("signal_score_raw", "double", "原始模型/因子分数"),
        Field("signal_rank", "int", "当日截面 rank (1=最强)"),
        Field("signal_score_norm", "double", "当日截面 z-score"),
        Field("industry", "string", "申万一级行业 (中性化用)"),
    ),
    source_table="factor_signals",
    timestamp_column="frame_ts",
    # 单一交易日内的信号有效期一天即可。次日再算次日的信号。
    ttl_seconds=86400,  # 1d
    description="因子研究信号 (权威 = research/factor_signal_publisher parquet)",
)


# ──────────────────────────────────────────────────────────────────
# 注册表 + bootstrap helper
# ──────────────────────────────────────────────────────────────────


STANDARD_FEATURE_VIEWS: tuple[FeatureView, ...] = (
    QUOTE_FEATURES,
    BAR_1M_FEATURES,
    POSITION_FEATURES,
    FACTOR_SIGNAL_FEATURES,
)


def register_standard_views(store: FeatureStore) -> None:
    """把 4 个标准 view 一次性注册到 ``store``。

    包含:
    - quote_features / bar_1m_features / position_features (Iceberg 表的批量/快照写入)
    - factor_signal_features (研究产物落表; 复合 entity)
    """
    store.apply(list(STANDARD_FEATURE_VIEWS))


__all__ = [
    "BAR_1M_FEATURES",
    "FACTOR_ENTITY",
    "FACTOR_SIGNAL_FEATURES",
    "INSTRUMENT_ENTITY",
    "POSITION_FEATURES",
    "QUOTE_FEATURES",
    "STANDARD_FEATURE_VIEWS",
    "register_standard_views",
]
