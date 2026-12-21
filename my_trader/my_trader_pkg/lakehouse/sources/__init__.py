"""湖仓挂载层的三个存储适配器（hive parquet / sqlite / Iceberg）。

设计口径（``docs/湖仓分析面重设计_SPEC_20260926.md`` §2.3）：

- 三个 Source **只做一件事**：把某个物理存储变成 ``pyarrow.RecordBatchReader``，
  由 ``source_registry`` 统一 ``con.register()`` 进**同一个锁定 DuckDB 连接**。
- **禁在本层做任何 SQL 拼接**：过滤一律走结构化参数（分区字典 / 日期区间 /
  Iceberg ``row_filter``），因为实测 ``enable_external_access=false`` 下 DuckDB
  无法自行读文件（SPEC §1.1 案 2/3/4），裁剪必须在 Python 侧完成 —— 否则
  SQL ``WHERE`` 只在**全量流完之后**才生效（盲审 P0-5 实测数据搬运 10×）。
- **本层不得 import pyiceberg**（``iceberg_source`` 内部惰性 import）：hive 与
  sqlite 两类源不依赖湖仓库，缺 pyiceberg 时它们必须仍可用（盲审 P2-11）。
"""

from __future__ import annotations

__all__ = ["hive_source", "iceberg_source", "sqlite_source"]
