"""批写入器：批任务直接 ``table.append()``，不经 Kafka（湖仓重设计 A3, SPEC §2.3）。

替代已退役的 Kafka sidecar 写链（湖仓重设计 A4 退役件）的**批回填**场景:
模板 = 退役件时代的直接 append 形态。

**写侧幂等是本件的存在理由**（SPEC §5.5）：原 sidecar 是 at-least-once、
靠查询侧 ``GROUP BY (frame_message_id, frame_seq)`` 去重；换批回填后去重
必须移到写侧 —— ``append(table, df, dedup_keys=...)`` 同批重跑行数不翻倍
（钉子 ``test_append_idempotent_with_dedup_keys``）。

原子性由 Iceberg 提交保证（1 次 append = 1 个 snapshot, 零自研锁 —— 库提供）。
"""

from __future__ import annotations

import contextlib
import logging
from typing import Any, Sequence

logger = logging.getLogger("hx.lakehouse.batch_writer")


def append(
    table: Any,
    data: Any,
    *,
    dedup_keys: Sequence[str],
) -> dict[str, Any]:
    """幂等 append：``data`` 中与表内既有行 ``dedup_keys`` 相同的行被丢弃。

    Parameters
    ----------
    table : pyiceberg Table
    data : pyarrow.Table（列需含 ``dedup_keys``）
    dedup_keys : 幂等键（如 ``("frame_message_id", "frame_seq")``）。
        键列含 null 的行不参与去重（Iceberg 主键语义之外的诚实口径：
        null 键无法判重, 直接 append）。

    Returns
    -------
    dict
        ``{"appended": n, "skipped_existing": n, "null_key_rows": n}``。
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    if not dedup_keys:
        raise ValueError("dedup_keys 必须非空（写侧幂等是本入口的语义前提）")
    missing = [k for k in dedup_keys if k not in data.schema.names]
    if missing:
        raise ValueError(f"data 缺幂等键列: {missing}")

    # 表内既有键集（只投影键列 —— 大表下仍需全扫, 这正是「读侧去重」换成
    # 「写侧去重」的代价转移; 键集只在批重跑时付一次）
    existing: set[tuple[Any, ...]] = set()
    key_cols = list(dedup_keys)
    batch_reader = table.scan(selected_fields=tuple(key_cols)).to_arrow_batch_reader()
    try:
        for batch in batch_reader:
            cols = [batch.column(k).to_pylist() for k in key_cols]
            existing.update(zip(*cols, strict=True))
    finally:
        with contextlib.suppress(Exception):
            batch_reader.close()

    key_lists = [data.column(k).to_pylist() for k in key_cols]
    rows = list(zip(*key_lists, strict=True)) if key_lists else []
    null_key_rows = sum(1 for r in rows if any(v is None for v in r))
    skipped_existing = sum(1 for r in rows if all(v is not None for v in r) and r in existing)
    # 写入口径: null 键行直写（无法判重）; 非 null 且表内已存在 → 跳过。
    to_write_idx = [i for i, r in enumerate(rows) if any(v is None for v in r) or r not in existing]
    if not to_write_idx:
        logger.info("[batch_writer] 幂等跳过全部 %d 行（dedup_keys=%s）", len(rows), key_cols)
        return {
            "appended": 0,
            "skipped_existing": len(rows) - null_key_rows,
            "null_key_rows": null_key_rows,
        }

    keep_arr = pa.array(to_write_idx, type=pa.int64())
    sliced = data.take(keep_arr)
    table.append(sliced)
    appended = sliced.num_rows
    logger.info(
        "[batch_writer] append %d 行（跳过既有 %d, null 键直写 %d; dedup_keys=%s）",
        appended,
        skipped_existing,
        null_key_rows,
        key_cols,
    )
    return {
        "appended": appended,
        "skipped_existing": skipped_existing,
        "null_key_rows": null_key_rows,
    }


__all__ = ["append"]
