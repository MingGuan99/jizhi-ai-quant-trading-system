"""hive 分区 parquet → 流式 Arrow reader（pyarrow dataset scanner）。

为什么要这一层（SPEC §1.1 案 1/7/10/11 实测）：DuckDB 在
``enable_external_access=false``（被 33 个 router 测试钉死的安全控制）下
**不能** ``read_parquet``、**不能**建 parquet 视图；唯一可行路径是 Python 侧
``scanner(...).to_reader()`` → ``con.register()``。换来的能力是**真流式**：
60 万行无界聚合在 ``memory_limit=64MB`` 下 0.02 s 通过，且分区裁剪生效
（只读命中分区，案 10 实测 20 万行而非 60 万行）。

**裁剪必须走结构化参数**（``partitions`` / ``date_range``），不得指望调用方的
SQL ``WHERE``：reader 是流式源，DuckDB 只能在**读完全部 batch 后**再过滤
（盲审 P0-5 实测：同一 SQL 下 ``read_parquet`` 原生裁剪读 20 万行，
``register(无 filter 的 scanner)`` 则扫 200 万行，搬运 10×）。

复用（SPEC §3.1，禁另抄）：路径解析一律走 ``market.historical._root_dir()``
（``MT_HIST_DIR`` → 缺省代码根 ``data/quotes``；A0 已把该键注入发行态状态根）。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger("hx.lakehouse.hive_source")

#: hive 分区列口径（``market_recorder.py:161,171`` 写侧权威：``symbol=<id>/date=<YYYY-MM-DD>``）
PARTITION_COLUMNS: tuple[str, ...] = ("symbol", "date")


def hive_root() -> Path:
    """行情 hive 根目录（唯一权威 = ``market.historical._root_dir``，禁另立第二套拼装）。"""
    from my_trader_pkg.market.historical import _root_dir  # 惰性 import：避免与 market 包成环

    return _root_dir()


def _build_filter(
    partitions: dict[str, str | Sequence[str]] | None,
    date_range: tuple[str | None, str | None] | None,
) -> Any:
    """把结构化过滤条件翻译成 pyarrow Expression（None = 不过滤）。

    ``date`` 分区在写侧是字符串（``YYYY-MM-DD``，``market_recorder.py:74`` 用 UTC 日界），
    故按字符串比较；调用方传 ``date``/``datetime`` 时统一 ``str()``。
    """
    import pyarrow.dataset as pds

    expr: Any = None
    for key, value in (partitions or {}).items():
        values = list(value) if isinstance(value, (list, tuple, set, frozenset)) else [value]
        clause = pds.field(key).isin([str(v) for v in values])
        expr = clause if expr is None else (expr & clause)
    if date_range:
        low, high = date_range
        field = pds.field("date")
        if low is not None:
            clause = field >= str(low)
            expr = clause if expr is None else (expr & clause)
        if high is not None:
            clause = field <= str(high)
            expr = clause if expr is None else (expr & clause)
    return expr


def dataset(root: Path | None = None) -> Any:
    """打开 hive 数据集（``partitioning="hive"`` ⇒ symbol/date 成为可谓词下推的分区列）。"""
    import pyarrow.dataset as pds

    base = Path(root) if root is not None else hive_root()
    if not base.exists():
        raise FileNotFoundError(f"行情 hive 根目录不存在: {base}")
    return pds.dataset(str(base), format="parquet", partitioning="hive")


def open_reader(
    root: Path | None = None,
    *,
    columns: Iterable[str] | None = None,
    partitions: dict[str, str | Sequence[str]] | None = None,
    date_range: tuple[str | None, str | None] | None = None,
    batch_size: int = 65_536,
) -> Any:
    """返回 ``pyarrow.RecordBatchReader``（流式；**单次消费**，每次查询必须重建）。

    ⚠ 单次消费是实测约束（SPEC §1.2 / §5.4）：同一 reader 连查两次 = N → 0。
    """
    cols = tuple(columns) if columns else None
    scanner = dataset(root).scanner(
        columns=list(cols) if cols else None,
        filter=_build_filter(partitions, date_range),
        batch_size=batch_size,
    )
    return scanner.to_reader()


def columns_of(root: Path | None = None) -> list[str]:
    """hive 列清单（含分区列），供 ``/catalog`` 与 ``/tables/{}/stats`` 用。"""
    return [str(name) for name in dataset(root).schema.names]


def list_partition_values(root: Path | None = None, column: str = "date") -> list[str] | Unknown:
    """某个分区列的**已存在**取值（升序）。用于覆盖度诚实披露（禁只给 min/max，SPEC §8 R-9）。"""
    try:
        table = dataset(root).to_table(columns=[column])
    except Exception as exc:
        logger.warning("读取 hive 分区列失败: %s", column, exc_info=True)
        return Unknown(f"hive分区列 {column} 读取失败: {exc}")
    values = {str(v) for v in table.column(column).to_pylist() if v is not None}
    return sorted(values)


def count_fragments(root: Path | None = None) -> int:
    """物理文件数（小文件治理的观测量，SPEC §8 LH-001：60s flush ⇒ 十万文件/日量级）。"""
    return sum(1 for _ in dataset(root).get_fragments())
