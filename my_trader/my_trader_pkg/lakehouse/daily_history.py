"""私有日线表：SDK 真实柱、原生 Iceberg 幂等更新与快照，不参与实盘热路径。"""

from __future__ import annotations

import datetime as dt
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

TABLE_NAME = "stock_daily"
KEYS = ["instrument_id", "business_date"]
PRICES = ["open", "high", "low", "close", "preClose"]
VALUES = ["time", *PRICES, "volume", "amount", "suspendFlag"]


def ensure_table(catalog: Any, namespace: str) -> Any:
    """在既有 catalog 新建独立日线表；不迁移或改写既有行情/交易表。"""
    from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DateType, DoubleType, LongType, NestedField, StringType

    ident = f"{namespace}.{TABLE_NAME}"
    try:
        return catalog.load_table(ident)
    except NoSuchTableError:
        catalog.create_namespace_if_not_exists(namespace)
    fields = [
        NestedField(1, KEYS[0], StringType(), required=True),
        NestedField(2, KEYS[1], DateType(), required=True),
        NestedField(3, "time", LongType(), required=True),
    ]
    fields += [
        NestedField(i, name, DoubleType(), required=True)
        for i, name in enumerate([*PRICES, "volume", "amount"], 4)
    ]
    fields.append(NestedField(11, "suspendFlag", LongType(), required=True))
    fields.append(NestedField(12, "business_month", StringType(), required=True))
    schema = Schema(*fields, identifier_field_ids=[1, 2])
    spec = PartitionSpec(PartitionField(12, 1000, IdentityTransform(), "month"))
    try:
        return catalog.create_table(
            ident,
            schema=schema,
            partition_spec=spec,
            properties={
                "format-version": "2",
                "write.parquet.compression-codec": "zstd",
                "daily.schema-version": "1",
                "daily.price-basis": "none",
                "daily.fill-data": "false",
            },
        )
    except TableAlreadyExistsError:
        return catalog.load_table(ident)


def normalize(frame: Any, *, symbols: set[str], cutoff: dt.date) -> Any:
    """校验原始字段和日期一致性；不填空、不插日期、不复权、不静默去重。"""
    import numpy as np
    import pandas as pd
    import pyarrow as pa

    needed = ["stock_code", "business_date", *VALUES]
    missing = set(needed) - set(frame.columns)
    if missing:
        raise ValueError(f"真实日线缺字段: {sorted(missing)}")
    data = frame.loc[frame.stock_code.isin(symbols), needed].copy()
    if data.empty:
        return None
    if data.isna().any().any():
        raise ValueError("日线存在空值，拒绝填充")
    for name in VALUES:
        data[name] = pd.to_numeric(data[name], errors="raise")
        if not np.isfinite(data[name].to_numpy()).all():
            raise ValueError(f"日线非有限值: {name}")
    if (data.close <= 0).any() or (data[[*PRICES, "volume", "amount"]] < 0).any().any():
        raise ValueError("日线存在无效价格或负成交量/成交额")
    if not data.suspendFlag.isin([-1, 0, 1]).all():
        raise ValueError("未知官方停牌标记")
    if ((data.time % 1) != 0).any():
        raise ValueError("行情时间必须为整数毫秒")
    stamps = pd.to_datetime(data.time, unit="ms", utc=True).dt.tz_convert(CN_TZ)
    if not (stamps.dt.strftime("%Y%m%d") == data.business_date).all():
        raise ValueError("business_date 与真实 time 不符")
    data["business_date"] = stamps.dt.date
    data["business_month"] = stamps.dt.strftime("%Y%m")
    if (data.business_date > cutoff).any():
        raise ValueError("拒绝写入截止日之后的行情")
    data = data.rename(columns={"stock_code": "instrument_id"})
    if data.duplicated(KEYS).any():
        raise ValueError("同股同日重复，拒绝静默选择")
    fields = [
        pa.field(KEYS[0], pa.string(), nullable=False),
        pa.field(KEYS[1], pa.date32(), nullable=False),
        pa.field("time", pa.int64(), nullable=False),
    ]
    fields += [pa.field(n, pa.float64(), nullable=False) for n in [*PRICES, "volume", "amount"]]
    fields.append(pa.field("suspendFlag", pa.int64(), nullable=False))
    fields.append(pa.field("business_month", pa.string(), nullable=False))
    return pa.Table.from_pandas(
        data[KEYS + VALUES + ["business_month"]], schema=pa.schema(fields), preserve_index=False
    )


def write_batch(table: Any, data: Any, *, evidence: dict[str, str]) -> dict[str, int]:
    """新增键直接 append；既有键的修订优先按范围覆盖，否则使用原生 upsert。

    调用方须持有 job 的库级单写锁；Iceberg 承担提交与历史快照。
    两次提交可部分成功，重跑时已提交的相同行跳过，未完成的改动继续写入。
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.expressions import (
        And,
        EqualTo,
        GreaterThanOrEqual,
        In,
        LessThanOrEqual,
        Or,
        Reference,
    )
    from pyiceberg.expressions.literals import literal

    if data is None or data.num_rows == 0:
        return {"inserted": 0, "updated": 0}
    incoming = data.to_pandas().set_index(KEYS)
    if incoming.index.has_duplicates:
        raise ValueError("同批主键重复")
    predicate = And(
        In(
            term=Reference("instrument_id"),
            values={literal(x) for x in pc.unique(data["instrument_id"]).to_pylist()},
        ),
        In(
            term=Reference("business_month"),
            values={literal(x) for x in pc.unique(data["business_month"]).to_pylist()},
        ),
        GreaterThanOrEqual(
            term=Reference("business_date"), value=literal(pc.min(data["business_date"]).as_py())
        ),
        LessThanOrEqual(
            term=Reference("business_date"), value=literal(pc.max(data["business_date"]).as_py())
        ),
    )
    previous = table.scan(row_filter=predicate).to_arrow()
    if previous.num_rows == 0:
        table.append(data, snapshot_properties=evidence)
        return {"inserted": data.num_rows, "updated": 0}
    prior = previous.to_pandas().set_index(KEYS)
    if prior.index.has_duplicates:
        raise ValueError("既有表主键重复，禁止继续导入")
    existing = incoming.index.isin(prior.index)
    added = data.filter(pa.array(~existing))
    unchanged = (incoming == prior.reindex(incoming.index)[incoming.columns]).all(axis=1)
    changed = data.filter(pa.array(existing & (~unchanged).to_numpy()))
    if changed.num_rows and callable(getattr(table, "overwrite", None)):
        overwritten = _overwrite_changed_partitions(
            table,
            incoming=incoming.loc[existing],
            changed=changed,
            prior=prior,
            prior_schema=previous.schema,
            evidence=evidence,
            and_expression=And,
            equal_to=EqualTo,
            in_expression=In,
            greater_equal=GreaterThanOrEqual,
            less_equal=LessThanOrEqual,
            or_expression=Or,
            reference=Reference,
            literal=literal,
        )
        if overwritten is not None:
            # 范围覆盖使用首次扫描的旧行，必须先提交覆盖再追加新增键。
            if added.num_rows:
                table.append(added, snapshot_properties=evidence)
            return {"inserted": added.num_rows, "updated": overwritten}
    if added.num_rows:
        table.append(added, snapshot_properties=evidence)
    if not changed.num_rows:
        return {"inserted": added.num_rows, "updated": 0}
    result = table.upsert(changed, join_cols=KEYS, snapshot_properties=evidence)
    return {"inserted": added.num_rows + result.rows_inserted, "updated": result.rows_updated}


def _overwrite_changed_partitions(
    table: Any,
    *,
    incoming: Any,
    changed: Any,
    prior: Any,
    prior_schema: Any,
    evidence: dict[str, str],
    and_expression: Any,
    equal_to: Any,
    in_expression: Any,
    greater_equal: Any,
    less_equal: Any,
    or_expression: Any,
    reference: Any,
    literal: Any,
) -> int | None:
    """复用首轮扫描结果按月/标的/日期范围替换，避免再次读取完整月分区。"""
    import pyarrow as pa

    changed_frame = changed.to_pandas()
    incoming_frame = incoming
    months = sorted({str(value) for value in changed_frame["business_month"].tolist()})
    transaction_factory = getattr(table, "transaction", None)
    if not callable(transaction_factory):
        return None
    pending: list[tuple[Any, Any]] = []
    total_updated = 0
    if prior.index.has_duplicates:
        raise ValueError("既有分区主键重复，禁止分区替换")
    for month in months:
        month_changed = changed_frame.loc[changed_frame["business_month"].astype(str) == month]
        symbols = set(month_changed["instrument_id"].tolist())
        if not symbols:
            return None
        month_incoming = incoming_frame.loc[
            (incoming_frame["business_month"].astype(str) == month)
            & incoming_frame.index.get_level_values("instrument_id").isin(symbols)
        ]
        if month_incoming.empty:
            return None
        incoming_dates = month_incoming.index.get_level_values("business_date")
        date_min = incoming_dates.min()
        date_max = incoming_dates.max()
        instrument_index = prior.index.get_level_values("instrument_id")
        date_index = prior.index.get_level_values("business_date")
        subset_mask = (
            prior["business_month"].astype(str).eq(month)
            & instrument_index.isin(symbols)
            & (date_index >= date_min)
            & (date_index <= date_max)
        )
        partition = prior.loc[subset_mask]
        updates = incoming_frame.loc[
            (incoming_frame["business_month"].astype(str) == month)
            & incoming_frame.index.get_level_values("instrument_id").isin(symbols)
            & (incoming_frame.index.get_level_values("business_date") >= date_min)
            & (incoming_frame.index.get_level_values("business_date") <= date_max)
        ]
        if partition.empty:
            return None
        if partition.index.has_duplicates:
            raise ValueError("既有分区主键重复，禁止分区替换")
        if not set(updates.index).issubset(set(prior.index)):
            return None
        merged = partition.copy()
        merged.update(updates)
        # 分区键由筛选月决定；显式回写统一 dtype，防止 pandas/Arrow 字符串类型漂移。
        merged["business_month"] = month
        if merged.index.has_duplicates:
            raise ValueError("分区替换后主键重复，禁止继续导入")
        if set(merged["business_month"].astype(str).tolist()) != {month}:
            raise ValueError("分区替换后 business_month 越界")
        if len(merged) != len(partition):
            raise ValueError("分区替换改变行数，拒绝覆盖")
        if merged.sort_index().equals(partition.sort_index()):
            continue
        columns = list(prior_schema.names)
        replacement = pa.Table.from_pandas(
            merged.reset_index()[columns],
            schema=prior_schema,
            preserve_index=False,
        )
        overwrite_filter = and_expression(
            equal_to("business_month", literal(month)),
            in_expression(
                term=reference("instrument_id"),
                values={literal(symbol) for symbol in symbols},
            ),
            greater_equal(term=reference("business_date"), value=literal(date_min)),
            less_equal(term=reference("business_date"), value=literal(date_max)),
        )
        pending.append((replacement, overwrite_filter))
        total_updated += int(
            (updates != prior.reindex(updates.index)[updates.columns]).any(axis=1).sum()
        )
    if not pending:
        return total_updated
    replacements = pa.concat_tables([replacement for replacement, _ in pending])
    filters = [overwrite_filter for _, overwrite_filter in pending]
    combined_filter = filters[0] if len(filters) == 1 else or_expression(*filters)
    transaction = transaction_factory()
    transaction.overwrite(
        replacements,
        overwrite_filter=combined_filter,
        snapshot_properties=evidence,
    )
    transaction.commit_transaction()
    return total_updated
