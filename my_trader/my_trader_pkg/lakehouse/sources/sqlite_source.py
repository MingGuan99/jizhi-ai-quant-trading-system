"""sqlite 表 → 分批 Arrow reader（只读 URI）。

为什么不能 ATTACH（SPEC §1.1 案 4/6 实测）：DuckDB 的 ``sqlite_scanner`` 扩展
**不在 wheel 内**，实测是运行期联网下载到 ``~/.duckdb/extensions/v1.5.5/windows_amd64/``；
``windows_installer.md:299`` 铁律「禁安装中途下载」⇒ 客户机断网即失效，且扩展目录名
带版本号（``uv.lock`` 1.5.4 ↔ venv 1.5.5 已实测漂移）⇒ 版本一动就静默失效。
故唯一可行路径 = Python ``sqlite3`` 只读读出 → Arrow → ``register``（案 5 实测 OK）。

三条硬纪律（都是仓内踩过的坑，禁再犯）：

1. **只读 URI ``file:...?mode=ro``**：口径复用 ``intel/store.py:812 read_only_rows``
   （intel.sqlite 只读的唯一授权入口，绕开 ``IntelStore.__init__`` 的
   ``ensure_schema``/``_migrate`` 写副作用）。
2. **禁设 WAL、禁复用 ``engine/persistence.py`` 的连接池**：``PRAGMA journal_mode=WAL``
   本身是**写操作**，另一进程持写锁时会抛（pitfall T-05）；池的高频取用-归还会把
   锁争用放大（pitfall P1-01）。
3. **标识符白名单校验**：表名/列名一律先对 ``sqlite_master`` 与 ``PRAGMA table_info``
   核验再拼接（``PRAGMA`` 不支持 ``?`` 绑定，见 ``store.py:4858`` 先例）。
   **本层不接受任何调用方传入的 SQL 片段**——过滤交给上层 DuckDB。
"""

from __future__ import annotations

import logging
import math
import re
import sqlite3
from collections.abc import Iterator, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.lakehouse.sqlite_source")

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
#: 标识符长度上界 —— SQLite 对标识符无硬上限, 本层标识符全部取自库内
#: sqlite_master/PRAGMA; 加界只为让「已校验」的白名单语义更紧 (2026-09-27 SAST 漂移)。
_MAX_IDENT_LEN = 128

#: sqlite 声明类型 → Arrow 类型（未识别一律 string，**禁猜**：猜错会让聚合结果静默失真）
_TYPE_MAP = {
    "INTEGER": "int64",
    "INT": "int64",
    "BIGINT": "int64",
    "SMALLINT": "int64",
    "TINYINT": "int64",
    "BOOLEAN": "bool",
    "REAL": "float64",
    "FLOAT": "float64",
    "DOUBLE": "float64",
    "NUMERIC": "float64",
    "DECIMAL": "float64",
    "BLOB": "binary",
    "TEXT": "string",
    "VARCHAR": "string",
    "CHAR": "string",
    "CLOB": "string",
    "DATE": "string",
    "DATETIME": "string",
    "TIMESTAMP": "string",
    "JSON": "string",
}


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    """只读连接（``mode=ro`` URI，口径同 ``intel/store.py:812``）。

    ``check_same_thread=False`` 是**必需**的，不是放松纪律：DuckDB 从**它自己的
    扫描线程**拉 ``RecordBatchReader`` 的 batch（实测报错
    ``SQLite objects created in a thread can only be used in that same thread``）。
    安全性由三条既有约束保证：① ``mode=ro`` ⇒ 连接**不可能**写；② reader 单次消费、
    由 DuckDB 串行拉取（同一时刻只有一个线程在用该 cursor）；③ router 侧把所有
    reader 操作串行到 ``max_workers=1`` 线程池（``routers/lakehouse.py:56-77``，
    既有约束：DuckDBReader 线程不安全）。
    """
    uri = f"file:{Path(db_path).resolve().as_posix()}?mode=ro"
    con = sqlite3.connect(uri, uri=True, check_same_thread=False)
    con.row_factory = sqlite3.Row
    return con


def _check_ident(value: str, kind: str) -> str:
    """标识符白名单校验(表名/列名不能走 ? 绑定 ⇒ 必须先校验再内插)。"""
    if not _IDENT_RE.match(value or "") or len(value) > _MAX_IDENT_LEN:
        raise ValueError(
            f"非法{kind}名（只允许 [A-Za-z_][A-Za-z0-9_]*, 长度≤{_MAX_IDENT_LEN}）: {value!r}"
        )
    return value


def list_tables(db_path: Path) -> list[str]:
    """库内全部表名（权威 = ``sqlite_master``，禁正则抽 DDL 文本，SPEC §3.1）。"""
    if not Path(db_path).exists():
        return []
    con = _connect_readonly(Path(db_path))
    try:
        rows = con.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        ).fetchall()
    finally:
        con.close()
    names = [str(r[0]) for r in rows]
    # sqlite 内部表（索引/触发器自动建的 sqlite_sequence 等）不进分析面
    return [n for n in names if not n.startswith("sqlite_")]


def table_columns(db_path: Path, table: str) -> list[tuple[str, str]]:
    """``[(列名, Arrow 类型名)]``（权威 = ``PRAGMA table_info``，先例 ``store.py:4858``）。"""
    _check_ident(table, "表")
    con = _connect_readonly(Path(db_path))
    try:
        # PRAGMA 不支持标识符绑定；这里只拼接校验后的表名。
        rows = con.execute(  # nosemgrep: trader-invariant.sql-fstring-execute
            f"PRAGMA table_info({_check_ident(table, '表')})"
        ).fetchall()
    finally:
        con.close()
    out: list[tuple[str, str]] = []
    for row in rows:
        declared = str(row["type"] or "").upper().strip()
        # 声明可能带长度（VARCHAR(32)）或复合（DECIMAL(10,2)）⇒ 取括号前的基名
        base = declared.split("(")[0].strip()
        out.append((str(row["name"]), _TYPE_MAP.get(base, "string")))
    return out


def _arrow_schema(cols: Sequence[tuple[str, str]]) -> Any:
    import pyarrow as pa

    return pa.schema([(name, pa.type_for_alias(atype)) for name, atype in cols])


def _batches(
    con: sqlite3.Connection,
    sql: str,
    cols: Sequence[tuple[str, str]],
    schema: Any,
    batch_rows: int,
) -> Iterator[Any]:
    import pyarrow as pa

    cur = con.execute(sql)
    try:
        while True:
            rows = cur.fetchmany(batch_rows)
            if not rows:
                break
            arrays = []
            for idx, (_name, atype) in enumerate(cols):
                values = [r[idx] for r in rows]
                if atype == "binary":
                    values = [
                        v if isinstance(v, bytes | bytearray) or v is None else str(v).encode()
                        for v in values
                    ]
                elif atype in ("int64", "float64", "bool"):
                    # sqlite 是动态类型：声明 INTEGER 的列里可能混进字符串（历史迁移遗留）
                    # 显式NULL保留；坏数值终止读取，禁止聚合静默漏掉转换失败值。
                    values = [_coerce(v, atype) for v in values]
                else:
                    values = [v if v is None or isinstance(v, str) else str(v) for v in values]
                arrays.append(pa.array(values, type=pa.type_for_alias(atype)))
            yield pa.RecordBatch.from_arrays(arrays, schema=schema)
    finally:
        cur.close()
        con.close()


def _coerce(value: Any, atype: str) -> Any:
    """NULL保留；整数不得截断，浮点必须有限，布尔仅接受确定的0/1。"""
    if value is None:
        return None
    try:
        if atype == "int64":
            numeric = Decimal(str(int(value) if isinstance(value, bool) else value))
            if not numeric.is_finite() or numeric != numeric.to_integral_value():
                raise ValueError("整数列存在非有限值或小数")
            return int(numeric)
        if atype == "float64":
            number = float(value)
            if not math.isfinite(number):
                raise ValueError("浮点列存在非有限值")
            return number
        if atype == "bool":
            if isinstance(value, (bool, int, float)) and value in (0, 1):
                return value == 1
            raise ValueError("布尔列只接受确定的0/1，不按非空对象推断真值")
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise ValueError(
            f"sqlite 值无法无损转 {atype}，拒绝产生漏值聚合（原值类型 {type(value).__name__}）"
        ) from exc
    return value


def open_reader(
    db_path: Path,
    table: str,
    *,
    columns: Sequence[str] | None = None,
    batch_rows: int = 50_000,
    limit: int | None = None,
) -> Any:
    """返回 ``pyarrow.RecordBatchReader``（分批流式；**单次消费**）。

    ``columns`` 必须全部存在于 ``PRAGMA table_info``（白名单校验，防注入）。
    ``limit`` 只作**行数上限**（不做谓词过滤）；条件过滤交给上层 DuckDB SQL。
    """
    import pyarrow as pa

    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(f"sqlite 库不存在: {path}")
    _check_ident(table, "表")
    available = table_columns(path, table)
    if not available:
        raise ValueError(f"表不存在或无列: {table}")
    if columns:
        known = {name for name, _ in available}
        unknown = [c for c in columns if c not in known]
        if unknown:
            raise ValueError(f"列不在 {table} 的 PRAGMA table_info 内: {unknown}")
        cols = [(c, dict(available)[c]) for c in columns]
    else:
        cols = list(available)
    select_list = ", ".join(_check_ident(name, "列") for name, _ in cols)
    # 表、列均经标识符校验，列还需存在于实际schema。
    sql = f"SELECT {select_list} FROM {_check_ident(table, '表')}"  # nosec B608 — 仅校验后的标识符
    if limit is not None and limit > 0:
        sql += f" LIMIT {int(limit)}"
    schema = _arrow_schema(cols)
    con = _connect_readonly(path)
    return pa.RecordBatchReader.from_batches(schema, _batches(con, sql, cols, schema, batch_rows))
