"""Iceberg 表 → 流式 Arrow batch reader（pyiceberg）。

**这一层的全部价值 = 用对流式 API**（SPEC §1.2 实测）：既有
``duckdb_reader.py:126`` 用的是 ``scan().to_arrow()`` —— **整表物化**
（其 docstring 自述「加载 Iceberg 表的当前 snapshot 到内存」），3 年 tick 必 OOM；
换成 ``to_arrow_batch_reader()`` 后，100 万行在 ``enable_external_access=false`` +
``memory_limit=64MB`` 的锁定 DuckDB 里聚合 **0.09 s** 通过。

**版本口径（V-2 已核实）**：``to_arrow_batch_reader`` 在 pyiceberg **0.11.1**
（``uv.lock`` 钉的版本，``pyiceberg/table/__init__.py:2160``）与 **0.12.0**
（dev venv 实测版本）**都存在** ⇒ 发行包按 lock 供给不会静默退回整表物化。
护栏钉：``tests/test_lakehouse_a0_release_provision_20260926.py::
test_a0_pyiceberg_has_streaming_batch_reader``。

**惰性 import pyiceberg**：本模块顶层不得 import pyiceberg —— hive 与 sqlite 两类源
不需要它，缺库时它们必须仍可用（盲审 P2-11：``lakehouse/__init__.py`` 的 eager
import 会让「缺 pyiceberg」连累整个分析面 503）。
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger("hx.lakehouse.iceberg_source")

#: pyiceberg ``scan()`` 的「全列」哨兵（不能传 None，会当成空选择）
_ALL_FIELDS: tuple[str, ...] = ("*",)


def open_reader(
    table: Any,
    *,
    columns: Sequence[str] | None = None,
    row_filter: str | None = None,
    snapshot_id: int | None = None,
    batch_size: int = 65_536,
) -> Any:
    """返回 ``pyarrow.RecordBatchReader``（流式；**单次消费**，每次查询必须重建）。

    ``row_filter`` 是 pyiceberg 的表达式字符串（如 ``"sym = '600000.SH'"``），
    由**服务端**构造，不接受终端用户 SQL 透传（用户 SQL 只作用于 register 之后的
    DuckDB 视图，仍受 ``routers/lakehouse.py:321-419`` 全套校验约束）。
    实测下推有效：100 万行 + ``row_filter`` 精确筛出 250 行 / 0.04 s。

    ``snapshot_id`` 用于快照隔离读（实测：按第 2 个快照读 = 400,000 行、
    ``max(ts)=399999`` 精确）；缺省读当前快照。
    """
    scan_kwargs: dict[str, Any] = {
        "selected_fields": tuple(columns) if columns else _ALL_FIELDS,
    }
    if row_filter:
        scan_kwargs["row_filter"] = row_filter
    if snapshot_id is not None:
        scan_kwargs["snapshot_id"] = snapshot_id
    try:
        return table.scan(**scan_kwargs, batch_size=batch_size).to_arrow_batch_reader()
    except TypeError:
        # pyiceberg 0.11.1（uv.lock 钉的版本）的 ``scan()`` 没有 ``batch_size``
        # 参数（0.12.0 才引入）——V-2 只核实了 ``to_arrow_batch_reader`` 在
        # 两个版本都存在, 未覆盖此参数（A2 实测补齐）。流式语义不变
        # （``to_arrow_batch_reader`` 自带分批）, 仅批大小取库默认。
        return table.scan(**scan_kwargs).to_arrow_batch_reader()


def table_names(catalog: Any, namespace: str = "hx") -> list[str] | Unknown:
    """枚举实际表名；空清单是确定无表，读取失败保留Unknown。"""
    try:
        return [
            t if isinstance(t, str) else ".".join(str(part) for part in t)
            for t in catalog.list_tables(namespace)
        ]
    except Exception as exc:
        return Unknown(f"Iceberg catalog不可枚举 ({namespace}): {exc}")


def file_stats(table: Any) -> dict[str, Any] | Unknown:
    """manifest 级文件统计（V-1 已证实：库提供，零自研）。

    ``inspect.files()`` 返回 **pyarrow Table**（不是行对象列表 —— 迭代它得到的是
    **列** ChunkedArray，这是本轮 v1.0 探针读成 ``N/A`` 的原因），故必须
    ``.to_pylist()`` 或按列取。可用列含 ``record_count`` / ``lower_bounds`` /
    ``upper_bounds`` / ``file_size_in_bytes`` / ``split_offsets`` / ``readable_metrics``。
    """
    try:
        files = table.inspect.files().to_pylist()
    except Exception as exc:
        return Unknown(f"Iceberg manifest统计不可用: {exc}")
    return {
        "data_files": len(files),
        "total_records": sum(int(f.get("record_count") or 0) for f in files),
        "total_bytes": sum(int(f.get("file_size_in_bytes") or 0) for f in files),
    }
