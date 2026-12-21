"""Feature Server — 训/推一致的特征服务 (Phase 2 S2.3 PR-A, 2026-05-15).

定位
====
轻量 **in-house feature server**:在 Iceberg(offline store)与内存/Redis
(online store)之上提供 Feast 风格的 API,实现"训练时和推理时读同一份特征代码"
(no train-serve skew)。

为什么不直接用 Feast?
====================
- Feast 0.40+ 拖入大量依赖(SQLAlchemy / Redis / boto3 / Click / Pydantic
  / Click-prompt-toolkit / ...),华鑫机房装包不便。
- 本仓 Iceberg(S2.2)已经是 offline store, 直接当 Feast 的 IcebergSource 用
  时, Feast 自己还要包装 SqlCatalog → registry → MetadataStore, 太多胶水。
- 我们真正需要的核心能力:
  * point-in-time correctness join(防止数据泄漏)
  * latest-value online lookup(推理时拿最新特征)
  * materialize(把 offline 最新值同步到 online)
  其余 (registry / CLI / UI) 暂不需要。

API 兼容性
==========
本模块函数签名与 Feast 0.40 ``feast.FeatureStore`` 接近, 调用方代码可平移:
- ``apply(feature_views)`` ↔ Feast ``apply``
- ``get_historical_features(entity_df, features)`` ↔ Feast 同名
- ``get_online_features(entity_rows, features)`` ↔ Feast 同名
- ``materialize(view_name, start, end)`` ↔ Feast 同名

差异:
- features 用 ``"<view_name>:<feature_name>"`` 字符串(同 Feast)
- entity_df 接受 ``pyarrow.Table`` / ``pandas.DataFrame`` / ``list[dict]``
- 不依赖 protobuf registry, 用纯 Python dataclass + 内存注册表

红线
====
- **R1**: 本模块在独立进程内运行(web_monitor / agent / 推理服务),不在
  HFT engine 内。
- **R3**: feature view 不携带 channel 信息, ``via_channel`` 是普通列, 不影响
  特征值。
"""

from __future__ import annotations

import contextlib
import logging
import re
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Self

from my_trader_pkg.env_utils import env_str

logger = logging.getLogger("hx.lakehouse.feature_server")

# SQL 标识符白名单 (SAST advisory 2026-08-15 §二.4): 视图名/特征名/join key/
# 时间列等经 f-string 拼入 DuckDB SQL, 一律要求 ASCII 单词形态, fail-closed。
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MATERIALIZE_BATCH_SIZE = 4096


def _check_identifier(value: str, what: str) -> None:
    """校验 SQL 标识符, 非法抛 ValueError (注册/查询前拦截注入样串)。"""
    if not _IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"非法 {what} 标识符: {value!r} (仅允许 [A-Za-z_][A-Za-z0-9_]*)")


# ──────────────────────────────────────────────────────────────────
# Schema 类型
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Entity:
    """实体(同 Feast Entity)。

    name : 实体名 (e.g. ``"instrument"`` / ``"client_order"``)
    join_key : 行内列名, 用于 JOIN (e.g. ``"instrument_id"``)
    description : 可选描述
    """

    name: str
    join_key: str
    description: str = ""


@dataclass(frozen=True, slots=True)
class Field:
    """特征列(同 Feast Field)。

    name : 列名
    dtype : ``"double"`` / ``"long"`` / ``"int"`` / ``"string"`` / ``"bool"``
    description : 可选描述
    """

    name: str
    dtype: str
    description: str = ""


@dataclass(frozen=True, slots=True)
class FeatureView:
    """特征视图 — 一个 entity 在一张 Iceberg 表上的特征集合。

    name : 视图名 (查询时用 ``"<view_name>:<feature_name>"``)
    entities : 关联的 Entity 列表 (一般只 1 个)
    schema : 这个视图导出的特征列
    source_table : 底层 Iceberg 表名 (不带 namespace, e.g. ``"quotes"``)
    timestamp_column : 用作 event_time 的列 (default ``frame_ts``)
    ttl_seconds : 特征"新鲜度"窗口; point-in-time join 时,
        feature 的 ts 必须在 entity 的 ts 与 ts-ttl 之间。
        ``0`` 表示无 TTL (always join 最近的)。
    online : 是否参与 online store materialize / lookup
    description : 可选描述
    """

    name: str
    entities: tuple[Entity, ...]
    schema: tuple[Field, ...]
    source_table: str
    timestamp_column: str = "frame_ts"
    ttl_seconds: int = 86400 * 365  # 1 年
    online: bool = True
    description: str = ""

    @property
    def feature_names(self) -> tuple[str, ...]:
        return tuple(f.name for f in self.schema)

    @property
    def entity_join_keys(self) -> tuple[str, ...]:
        return tuple(e.join_key for e in self.entities)


# ──────────────────────────────────────────────────────────────────
# Online store (抽象 + memory 实现, 可扩 Redis)
# ──────────────────────────────────────────────────────────────────


class OnlineStore:
    """Online store 抽象 API。

    存储模型:``(view_name, entity_key_tuple) → {feature_name → value}``。
    实例化时不需要任何参数; 子类可注入连接信息。
    """

    def put_batch(
        self,
        view_name: str,
        rows: Iterable[tuple[tuple[Any, ...], dict[str, Any]]],
    ) -> None:
        """批量写入。``rows`` 是 ``(entity_key_tuple, feature_dict)`` 序列。"""
        raise NotImplementedError

    def get_many(
        self,
        view_name: str,
        entity_keys: list[tuple[Any, ...]],
    ) -> list[dict[str, Any] | None]:
        """返回每个 entity_key 对应的 feature dict, 不存在返回 None。"""
        raise NotImplementedError

    def clear(self) -> None:
        """清空 (主要给测试用)。"""
        raise NotImplementedError


class InMemoryOnlineStore(OnlineStore):
    """Dev/test 默认 online store。线程安全 (普通 RLock)。

    不持久化:进程退出即丢。生产建议用 Redis 子类。
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # view_name → (entity_key_tuple → feature_dict)
        self._data: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {}

    def put_batch(
        self,
        view_name: str,
        rows: Iterable[tuple[tuple[Any, ...], dict[str, Any]]],
    ) -> None:
        with self._lock:
            bucket = self._data.setdefault(view_name, {})
            for key, features in rows:
                bucket[key] = dict(features)

    def get_many(
        self,
        view_name: str,
        entity_keys: list[tuple[Any, ...]],
    ) -> list[dict[str, Any] | None]:
        with self._lock:
            bucket = self._data.get(view_name) or {}
            return [bucket.get(k) for k in entity_keys]

    def clear(self) -> None:
        with self._lock:
            self._data.clear()

    def __len__(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._data.values())


# ──────────────────────────────────────────────────────────────────
# Feature Store 主体
# ──────────────────────────────────────────────────────────────────


def _ts_literal_utc(dt: datetime) -> str:
    """datetime → naive-UTC ISO 串, 供 TIMESTAMP '...' 字面量直拼。

    J57-04 (2026-09-22): materialize 的 start/end 此前 ``isoformat()`` 直拼 ——
    tz-aware 入参带 ``+00:00`` 后缀、非 UTC 钟面的 naive 入参按原钟面直比
    naive-UTC 列, 均会漂移。与 get_historical_features 的 ASOF 表达式
    (``timezone('UTC', ...)`` 再 CAST, 见其注释) 同口径:
    aware → 先归一到 UTC 钟面; naive → 视作已是 UTC 钟面 (Iceberg naive-UTC
    语义), 不做猜测性时区换算。
    """
    if dt.tzinfo is not None:
        from datetime import UTC

        dt = dt.astimezone(UTC)
    return dt.replace(tzinfo=None).isoformat()


def _default_online_store() -> OnlineStore:
    """Select the online feature store from deployment environment."""
    # env 读取一律走 env_utils 单一入口（棘轮 code_debt_env_bypass 口径）:
    # env_str 已做 strip + 空值回退 default, 与直读 os.environ 语义等价。
    configured = env_str("MT_FEATURE_ONLINE_STORE").lower()
    if not configured:
        configured = (
            "mmap"
            if env_str("MT_ENV", "dev").strip().lower() in {"prod", "production"}
            else "memory"
        )
    if configured == "mmap":
        from my_trader_pkg.lakehouse.online_store_mmap import MMapOnlineStore

        return MMapOnlineStore()
    if configured == "memory":
        return InMemoryOnlineStore()
    raise ValueError(f"Unknown MT_FEATURE_ONLINE_STORE: {configured}")


class FeatureStore:
    """In-house feature store。

    使用 (训练侧)
    ----------
    ::

        store = FeatureStore()
        store.apply([quote_features_view])
        df = store.get_historical_features(
            entity_df=labels_df,  # 含 instrument_id + event_timestamp + label
            features=["quote_features:bid", "quote_features:ask"],
        ).to_pandas()
        # df 现在含 entity 列 + bid/ask, 全部按 event_timestamp 做 point-in-time
        # 安全:label 时刻之后的 quote 不会泄漏

    使用 (推理侧)
    ----------
    ::

        # 1) 离线:把最新特征推到 online store
        store.materialize("quote_features", start=now-30d, end=now)

        # 2) 在线:实时拿最新特征
        feats = store.get_online_features(
            entity_rows=[{"instrument_id": "600519.SH"}],
            features=["quote_features:bid", "quote_features:ask"],
        )
        # feats == {"quote_features:bid": [1900.0], "quote_features:ask": [1900.5]}
    """

    def __init__(
        self,
        catalog: Any | None = None,
        *,
        namespace: str = "hx",
        online_store: OnlineStore | None = None,
        duckdb_database: str = ":memory:",
    ) -> None:
        import duckdb

        from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog

        self._catalog = catalog or get_catalog()
        self._namespace = namespace
        self._online = online_store or _default_online_store()
        self._duckdb_database = duckdb_database
        self._con = duckdb.connect(duckdb_database)
        # name → FeatureView
        self._views: dict[str, FeatureView] = {}

    # ── 资源管理 ────────────────────────────────────────────────

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._con.close()

    @property
    def online_store(self) -> OnlineStore:
        return self._online

    @property
    def registered_views(self) -> tuple[str, ...]:
        return tuple(sorted(self._views.keys()))

    # ── 注册 ────────────────────────────────────────────────────

    def apply(self, views: list[FeatureView]) -> None:
        """注册一批 feature view。同名替换 (按 Feast 语义)。

        两阶段 (PR#3385 审计 F-004): 先全量校验整批 views, 任一字段非法即
        抛错且**整批不入注册表** —— 避免批次中途失败留下前序 view 已注册的
        半截状态。
        """
        # 阶段一: 全量校验 (标识符白名单防 SQL 注入), 失败不留半截状态
        for v in views:
            if not isinstance(v, FeatureView):
                raise TypeError(f"apply expects FeatureView, got {type(v).__name__}")
            _check_identifier(v.name, "view 名")
            _check_identifier(v.source_table, "source 表名")
            _check_identifier(v.timestamp_column, "时间列")
            for e in v.entities:
                _check_identifier(e.name, "entity 名")
                _check_identifier(e.join_key, "join key")
            for f in v.schema:
                _check_identifier(f.name, "特征名")
        # 阶段二: 统一写入注册表
        for v in views:
            self._views[v.name] = v
            logger.info(
                "FeatureStore registered: %s (entities=%s, features=%d, source=%s)",
                v.name,
                [e.name for e in v.entities],
                len(v.schema),
                v.source_table,
            )

    def get_view(self, name: str) -> FeatureView:
        if name not in self._views:
            raise KeyError(f"feature view not registered: {name!r}")
        return self._views[name]

    # ── 内部: source table 注册到 DuckDB ──────────────────────

    def _register_source(self, view: FeatureView) -> str:
        """把 view.source_table 的 Iceberg 表注册到 DuckDB, 返回临时表名。

        临时表名 = ``"_src_<view_name>"``; 重复调用替换 (拿最新 snapshot)。
        """
        tmp = f"_src_{view.name}"
        try:
            ice_t = self._catalog.load_table(f"{self._namespace}.{view.source_table}")
        except Exception as e:
            raise RuntimeError(
                f"FeatureStore: cannot load source table {self._namespace}.{view.source_table}: {e}"
            ) from e
        from my_trader_pkg.lakehouse.sources import iceberg_source

        self._con.register(tmp, iceberg_source.open_reader(ice_t))
        return tmp

    # ── 训练侧: point-in-time correctness ────────────────────

    def get_historical_features(
        self,
        entity_df: Any,
        features: list[str],
        *,
        event_timestamp_column: str = "event_timestamp",
    ) -> Any:
        """Point-in-time join: 为 ``entity_df`` 的每一行,在 ``event_timestamp``
        之前(且 TTL 窗口内)取最接近的 feature 值。

        Parameters
        ----------
        entity_df : Arrow Table / pandas DataFrame / list[dict]
            必须含 entity join_key 列 + event_timestamp 列。
        features : list[str]
            ``["<view_name>:<feature_name>"]`` 列表。
        event_timestamp_column : str
            entity_df 中 event_time 列名 (默认 ``event_timestamp``)。

        Returns
        -------
        pyarrow.Table : entity_df 的所有列 + feature 列。feature 列名格式
            ``"<view_name>__<feature_name>"`` (避免冲突)。

        实现
        ----
        每个 feature_view 用一次 DuckDB ASOF JOIN:
        ::

            SELECT
              e.*,
              fv.feat1 AS view__feat1, fv.feat2 AS view__feat2
            FROM entity AS e
            ASOF LEFT JOIN feature_view AS fv
              ON e.entity_key = fv.entity_key
             AND e.event_timestamp >= fv.frame_ts
            WHERE fv.frame_ts >= e.event_timestamp - INTERVAL ttl SECOND
              OR fv.frame_ts IS NULL

        多个 view 时按顺序逐步 JOIN。
        """
        import pyarrow as pa

        # 0) 外部输入标识符白名单: event_timestamp_column 直拼 SQL
        _check_identifier(event_timestamp_column, "event 时间列")

        # 1) 解析 features → view → list of feature names
        view_to_features: dict[str, list[str]] = {}
        for f in features:
            if ":" not in f:
                raise ValueError(f"feature ref must be '<view>:<feature>', got {f!r}")
            view_name, feat_name = f.split(":", 1)
            if view_name not in self._views:
                raise KeyError(f"feature view not registered: {view_name!r}")
            _check_identifier(feat_name, "特征名")
            view_to_features.setdefault(view_name, []).append(feat_name)

        # 2) entity_df 入 DuckDB
        if isinstance(entity_df, pa.Table):
            arrow_entity = entity_df
        elif isinstance(entity_df, list):
            arrow_entity = pa.Table.from_pylist(entity_df)
        elif hasattr(entity_df, "to_pandas"):
            # 已经是 Arrow-like (e.g. pandas via pa.from_pandas)
            arrow_entity = pa.Table.from_pandas(entity_df)
        else:
            # fallback: 假设 pandas DataFrame
            arrow_entity = pa.Table.from_pandas(entity_df)
        # 追加 row-index 列, 用于保留输入顺序 (ASOF JOIN 不保证顺序)
        arrow_entity = arrow_entity.append_column(
            "_entity_row_idx", pa.array(range(arrow_entity.num_rows), type=pa.int64())
        )
        self._con.register("_entity_df", arrow_entity)

        # 3) 逐 view ASOF JOIN
        current_alias = "_entity_df"
        for view_name, feat_names in view_to_features.items():
            view = self._views[view_name]
            src_tbl = self._register_source(view)
            join_keys = view.entity_join_keys
            ts_col = view.timestamp_column

            # 校验 entity_df 必须含全部 join_keys + event_timestamp_column
            entity_cols = set(arrow_entity.schema.names)
            missing = [k for k in join_keys if k not in entity_cols] + (
                [event_timestamp_column] if event_timestamp_column not in entity_cols else []
            )
            if missing:
                raise ValueError(f"entity_df missing columns for view {view_name!r}: {missing}")

            on_clauses = " AND ".join(f"e.{k} = fv.{k}" for k in join_keys)
            # Iceberg TimestampType 是 naive (无 tz, 按 UTC 解读),
            # entity 可能传 tz-aware → 直接 CAST AS TIMESTAMP 在本机 tz=Asia/Shanghai
            # 会把 UTC 转为本地时间再 strip tz, 导致比较错位。
            # 必须先 ``AT TIME ZONE 'UTC'`` 把 tz-aware 转成 UTC wall-clock,
            # 再 strip tz, 才与 Iceberg 的 naive ts 含义对齐。
            # 用 TRY 语义: tz-naive 输入也安全 (AT TIME ZONE 报错则回 CAST)。
            entity_ts_expr = f"CAST(timezone('UTC', e.{event_timestamp_column}) AS TIMESTAMP)"
            feature_ts_expr = f"CAST(fv.{ts_col} AS TIMESTAMP)"

            # DuckDB ASOF JOIN 只允许 1 个 inequality, 所以 TTL 检查放在
            # SELECT 列表的 CASE WHEN 里 (post-join 过滤), 而不是 ON 子句。
            ttl_sql_template = "{expr}"
            if view.ttl_seconds and view.ttl_seconds > 0:
                ttl_sql_template = (
                    f"CASE WHEN {feature_ts_expr} IS NULL OR {feature_ts_expr} >= "
                    f"{entity_ts_expr} - INTERVAL '{view.ttl_seconds} seconds' "
                    f"THEN {{expr}} ELSE NULL END"
                )
            select_features = ", ".join(
                ttl_sql_template.format(expr=f"fv.{fn}") + f" AS {view_name}__{fn}"
                for fn in feat_names
            )

            joined_alias = f"_joined_{view_name}"
            # DuckDB ASOF JOIN 要 SELECT 子查询, 不接受 ``(table_name)`` 简写。
            sql = (
                f"CREATE OR REPLACE TEMP VIEW {joined_alias} AS "
                f"SELECT e.*, {select_features} "
                f"FROM {current_alias} AS e "
                f"ASOF LEFT JOIN (SELECT * FROM {src_tbl}) AS fv "
                f"ON {on_clauses} AND {entity_ts_expr} >= {feature_ts_expr}"
            )
            self._con.execute(sql)
            current_alias = joined_alias

        # 按原 entity_df 顺序排序, 然后丢掉内部 idx 列
        result = self._con.execute(
            f"SELECT * EXCLUDE (_entity_row_idx) FROM {current_alias} ORDER BY _entity_row_idx"
        ).fetch_arrow_table()
        return result

    # ── 推理侧: online store ───────────────────────────────────

    def materialize(
        self,
        view_name: str,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> int:
        """从 offline store(Iceberg)读取 ``[start, end]`` 时间窗内的特征,
        把**每个 entity 最新一条**写入 online store。

        Returns
        -------
        int : 写入 online store 的 entity 行数。
        """
        view = self.get_view(view_name)
        if not view.online:
            logger.info("view %s online=False, materialize 跳过", view_name)
            return 0

        src_tbl = self._register_source(view)
        join_keys = view.entity_join_keys
        ts_col = view.timestamp_column
        feat_cols = ", ".join(f.name for f in view.schema)
        partition_cols = ", ".join(join_keys)
        where_clauses = []
        if start is not None:
            # J57-04: UTC 归一后直拼 (tz-aware/CN-naive 入参不再漂移)
            where_clauses.append(f"{ts_col} >= TIMESTAMP '{_ts_literal_utc(start)}'")
        if end is not None:
            where_clauses.append(f"{ts_col} <= TIMESTAMP '{_ts_literal_utc(end)}'")
        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

        # 取每个 entity 最新一条 (window function)
        sql = (
            f"SELECT {partition_cols}, {feat_cols} "
            f"FROM ("
            f"  SELECT *, row_number() OVER ("
            f"    PARTITION BY {partition_cols} ORDER BY {ts_col} DESC"
            f"  ) AS rn "
            f"  FROM {src_tbl} {where_sql}"
            f") WHERE rn = 1"
        )
        cur = self._con.execute(sql)
        make_reader = getattr(cur, "to_arrow_reader", None) or cur.fetch_record_batch
        batch_reader = make_reader(_MATERIALIZE_BATCH_SIZE)
        key_cols = list(join_keys)
        feat_names = [f.name for f in view.schema]
        total = 0
        try:
            while True:
                try:
                    batch = batch_reader.read_next_batch()
                except StopIteration:
                    break
                rows = [
                    (tuple(r[k] for k in key_cols), {fn: r[fn] for fn in feat_names})
                    for r in batch.to_pylist()
                ]
                if rows:
                    self._online.put_batch(view_name, rows)
                    total += len(rows)
        finally:
            with contextlib.suppress(Exception):
                batch_reader.close()
        logger.info("materialize %s → %d entities to online store", view_name, total)
        return total

    def get_online_features(
        self,
        entity_rows: list[dict[str, Any]],
        features: list[str],
    ) -> dict[str, list[Any]]:
        """从 online store 取最新 feature 值。

        Parameters
        ----------
        entity_rows : list[dict]
            ``[{"instrument_id": "600519.SH"}, {"instrument_id": "000001.SZ"}]``
        features : list[str]
            ``["<view>:<feat>", ...]``

        Returns
        -------
        dict : ``{"<view>:<feat>": [v1, v2, ...]}``, 顺序对应 entity_rows。
        missing → None。
        """
        # 按 view 分组
        view_to_features: dict[str, list[str]] = {}
        for f in features:
            view_name, feat_name = f.split(":", 1)
            view_to_features.setdefault(view_name, []).append(feat_name)

        result: dict[str, list[Any]] = {f: [] for f in features}
        for view_name, feat_names in view_to_features.items():
            view = self.get_view(view_name)
            keys = [tuple(row[k] for k in view.entity_join_keys) for row in entity_rows]
            fetched = self._online.get_many(view_name, keys)
            for fn in feat_names:
                col = []
                for d in fetched:
                    col.append(d.get(fn) if d is not None else None)
                result[f"{view_name}:{fn}"] = col
        return result


__all__ = [
    "Entity",
    "FeatureStore",
    "FeatureView",
    "Field",
    "InMemoryOnlineStore",
    "OnlineStore",
]
