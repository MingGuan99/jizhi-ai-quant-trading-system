"""DuckDB Reader — Iceberg 历史查询入口 (Phase 2 S2.2 PR-C, 2026-05-15).

定位
====
对 Iceberg 历史表做 OLAP 风格查询。通过 ``pyiceberg → Arrow → DuckDB.register``
把 4 张表暴露成 DuckDB views, 然后跑标准 SQL。

为什么 DuckDB 而不是直接 pyiceberg?
==================================
- pyiceberg 的 ``table.scan().to_arrow()`` 是个 in-memory 加载, 适合一次性
  读全表。OLAP 风格的 GROUP BY / WINDOW / JOIN 用 DuckDB 表达更顺手且更快。
- DuckDB Arrow 集成是零拷贝；流式 reader 每次消费后需重建，避免整表物化。
- 后续 S2.3 接 Feast 时, Feast 也可以拿 DuckDB connection 做 point-in-time
  join, 接口统一。

两种使用模式
============
**1. 一次性 ad-hoc 查询 (推荐)**::

    with DuckDBReader() as r:
        r.register_all()
        df = r.query_df("SELECT instrument_id, last FROM quotes ORDER BY frame_ts DESC LIMIT 10")

**2. 长驻 reader (供兼容调用方复用)**::

    reader = DuckDBReader()
    reader.register_all()  # 启动期挂载一次
    # 流式 reader 单次消费；下一次查询前必须 refresh() 重建 reader
    reader.refresh()
    df = reader.query_df(...)

预设查询
========
为常用决策溯源 + PnL 分析提供 Python 包装, 不必每次写 SQL:

- ``latest_quote(instrument_id)``    — 取标的最近一次 quote
- ``orders_by_trace_id(trace_id)``  — 一个决策链对应的所有 orders
- ``positions_at(ts)``               — 某时刻的持仓快照 (取 ts 之前最近一条)

更复杂的 PnL / 因子查询走原始 SQL, 不在这里强行封装。

红线对应
========
- R1 HFT 延迟: DuckDB 在 reader 进程内运行, 不在 HFT engine 进程内,
  不影响热路径。
- R3 双通道无感: 查询不区分 channel, via_channel 是普通列。
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from typing import Any, Self

logger = logging.getLogger("hx.lakehouse.reader")


def query_arrow_limited_rows(
    con: Any,
    sql: str,
    max_rows: int,
    params: Any = None,
    *,
    rows_per_batch: int = 4096,
) -> tuple[Any, bool]:
    """**存储无关**的有界流式取数（湖仓重设计 A1 从 ``DuckDBReader`` 抽出）。

    为什么要抽出来：挂载层（``source_registry``）与 ``DuckDBReader`` 都要「跑 SQL
    并只物化前 ``max_rows`` 行」，两处各写一份就是第二实现（audit BUG-05 的教训：
    连接级 ``memory_limit`` 只管 DuckDB 内部算子，**管不住**结果经 Arrow C 接口导出的
    物化 ⇒ 取数侧必须有界）。抽出后只有一份实现，``DuckDBReader.query_arrow_limited``
    变成薄委托，既有 24 + 40 个测试的行为逐字不变。

    返回 ``(pyarrow.Table, truncated)``；物化上界 ≈ ``max_rows`` 向上取整到
    ``rows_per_batch``。reader 在本函数内取完即关，不跨调用持有。
    """
    if max_rows <= 0:
        raise ValueError(f"max_rows 必须为正: {max_rows}")
    import pyarrow as pa

    cur = con.execute(sql, params) if params else con.execute(sql)
    # duckdb 1.5+ deprecated fetch_record_batch(); to_arrow_reader() 行为等价
    make_reader = getattr(cur, "to_arrow_reader", None) or cur.fetch_record_batch
    batch_reader = make_reader(rows_per_batch)
    schema = batch_reader.schema
    batches: list[Any] = []
    fetched = 0
    try:
        # 多取过 max_rows 一行才能区分 "恰好 max_rows" 与 "被截断"
        while fetched <= max_rows:
            try:
                batch = batch_reader.read_next_batch()
            except StopIteration:
                break
            batches.append(batch)
            fetched += batch.num_rows
    finally:
        with suppress(Exception):
            batch_reader.close()
    tbl = pa.Table.from_batches(batches, schema=schema)
    truncated = tbl.num_rows > max_rows
    if truncated:
        tbl = tbl.slice(0, max_rows)
    return tbl, truncated


# ──────────────────────────────────────────────────────────────────
# 主体
# ──────────────────────────────────────────────────────────────────


class DuckDBReader:
    """Iceberg ↔ DuckDB 桥接 reader。

    线程不安全:每个线程应有独立实例 (DuckDB connection 不能跨线程共用)。

    生命周期
    --------
    ``__init__`` → ``register_all()`` → ``query*()`` → ``refresh()`` → ``close()``

    Context manager 用法 (自动 close)::

        with DuckDBReader() as r:
            r.register_all()
            ...
    """

    def __init__(
        self,
        catalog: Any | None = None,
        *,
        namespace: str = "hx",
        duckdb_database: str = ":memory:",
    ) -> None:
        import duckdb

        from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog

        self._catalog = catalog or get_catalog()
        self._namespace = namespace
        self._con = duckdb.connect(duckdb_database)
        self._registered: set[str] = set()

    # ── 资源管理 ────────────────────────────────────────────────

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        with suppress(Exception):
            self._con.close()

    @property
    def connection(self) -> Any:
        """暴露底层 duckdb.Connection (高级用户用)。"""
        return self._con

    # ── 表注册 ──────────────────────────────────────────────────

    def register_table(self, table_name: str) -> None:
        """注册 Iceberg 表为 DuckDB view —— **流式**（湖仓重设计 A2 D-4 翻面）。

        历史实现是 ``ice_t.scan().to_arrow()`` 整表物化（docstring 自述「加载
        当前 snapshot 到内存」），3 年 tick 量级必 OOM；本方法与
        :meth:`register_table_streaming` 同批翻面为
        ``to_arrow_batch_reader()`` —— 逐批拉取, 不全量物化（实测 100 万行在
        ``memory_limit=64MB`` 的锁定连接里聚合 0.09 s 通过）。

        ⚠ **单次消费**（SPEC §1.2 实测：同一 reader 连查两次 = N → 0）⇒
        「注册一次、反复查」的旧语义**不再成立**；每次查询前都必须重新调用
        本方法（重复调用会替换之前的注册 = 丢弃旧 reader, 拿最新 snapshot）。
        :meth:`refresh` 的语义随之变为「丢弃全部旧 reader 并重挂」。
        新代码（router / MCP 工具）走 ``source_registry.mount()``。

        缺表保留「warn + skip」的旧容错（与 register_table_streaming 的
        保留异常不同, 供启动期 register_all 容忍未 bootstrap 的表）。
        """
        ident = f"{self._namespace}.{table_name}"
        try:
            ice_t = self._catalog.load_table(ident)
        except Exception:
            logger.warning("Iceberg table not found: %s; skipped", ident)
            return
        from my_trader_pkg.lakehouse.sources import iceberg_source

        self._con.register(table_name, iceberg_source.open_reader(ice_t))
        self._registered.add(table_name)
        logger.debug("DuckDB registered (streaming) %s", table_name)

    def register_all(self) -> None:
        """注册所有 Iceberg 表 (quotes / bars_1m / orders / positions)。

        A2 起内部为流式注册 ⇒ 注册后**每个表只够消费一次查询**；
        连续第二次查询前必须 :meth:`refresh`（或重新 register_all）。
        """
        from my_trader_pkg.lakehouse.iceberg_schemas import ICEBERG_SCHEMAS

        for name in ICEBERG_SCHEMAS:
            self.register_table(name)

    def refresh(self) -> None:
        """丢弃全部旧 reader 并按最新 snapshot 重挂（单次消费约束下的新语义）。

        流式 reader 单次消费（连查两次 = N → 0）⇒ 本方法不再是「轻量重扫」,
        而是「每次查询要复用连接时必须先调用的重建步骤」。
        """
        for name in list(self._registered):
            self.register_table(name)

    @property
    def registered_tables(self) -> frozenset[str]:
        # 快照语义: 返回不可变集合, 修正原 set[str] 声明与真实返回值的类型不符
        # (原 return-value 行内豁免的成因)。
        return frozenset(self._registered)

    # ── 查询 ────────────────────────────────────────────────────

    def query(self, sql: str, params: Any = None) -> list[tuple]:
        """跑 SQL, 返回行 list[tuple]。"""
        cur = self._con.execute(sql, params) if params else self._con.execute(sql)
        return cur.fetchall()

    def query_df(self, sql: str, params: Any = None) -> Any:
        """跑 SQL, 返回 pandas DataFrame。"""
        cur = self._con.execute(sql, params) if params else self._con.execute(sql)
        return cur.fetch_df()

    def query_arrow(self, sql: str, params: Any = None) -> Any:
        """跑 SQL, 返回 pyarrow.Table。"""
        cur = self._con.execute(sql, params) if params else self._con.execute(sql)
        # duckdb 1.5+ deprecated fetch_arrow_table(); to_arrow_table() 行为等价
        return cur.to_arrow_table()

    def register_table_streaming(self, table_name: str) -> bool:
        """**流式**注册（D-4 的修法，湖仓重设计 A1）：``to_arrow_batch_reader()``。

        与 :meth:`register_table` 的区别＝**不全量物化**：既有实现是
        ``ice_t.scan().to_arrow()``（其 docstring 自述「加载 Iceberg 表的当前
        snapshot 到内存」），3 年 tick 量级必 OOM；batch reader 逐批拉，实测
        100 万行在 ``memory_limit=64MB`` 的锁定连接里聚合 0.09 s 通过。

        ⚠ **单次消费**（实测：同一 reader 连查两次 = N → 0）⇒ 每次查询都必须重新
        调用本方法。这也是 :meth:`register_all` / :meth:`refresh` 的「注册一次、
        反复查」语义在流式下不成立的原因；新代码走
        ``source_registry.mount()``（每次查询重建 reader）。

        成功返回True；缺表与catalog故障保留原异常，调用方据异常类型决定降级。
        """
        ident = f"{self._namespace}.{table_name}"
        ice_t = self._catalog.load_table(ident)
        from my_trader_pkg.lakehouse.sources import iceberg_source

        self._con.register(table_name, iceberg_source.open_reader(ice_t))
        self._registered.add(table_name)
        return True

    def query_arrow_limited(
        self, sql: str, max_rows: int, params: Any = None, *, rows_per_batch: int = 4096
    ) -> tuple[Any, bool]:
        """跑 SQL, 流式取前 ``max_rows`` 行, 返回 ``(pyarrow.Table, truncated)``。

        与 ``query_arrow`` 的区别: 不全量物化 — 逐 batch 拉取, 凑满 max_rows
        即停, pull-based 管道随之停止计算 (audit BUG-05: ``SELECT * FROM
        range(1e10)`` 类无界结果会在截断前耗尽进程内存; 连接级 memory_limit
        只管 DuckDB 内部算子, 管不住结果经 Arrow C 接口导出的物化, 必须取数侧
        有界)。物化上界 ≈ max_rows 向上取整到 rows_per_batch。

        流式 reader 在本方法内取完即关, 不跨调用持有 — 同一 connection 的
        下一次 execute 才安全 (本类线程不安全的前提不变)。

        实现已抽成存储无关的 :func:`query_arrow_limited_rows`（湖仓重设计 A1：
        挂载层与 router 共用同一份有界取数逻辑，禁第二份）。
        """
        return query_arrow_limited_rows(
            self._con, sql, max_rows, params, rows_per_batch=rows_per_batch
        )

    def query_one(self, sql: str, params: Any = None) -> tuple | None:
        """跑 SQL, 返回第一行 (None 表示 empty)。"""
        rows = self.query(sql, params)
        return rows[0] if rows else None

    # ── 预设查询 (常用 OLAP 模式) ──────────────────────────────

    def latest_quote(self, instrument_id: str) -> dict[str, Any] | None:
        """取标的最近一次 quote。"""
        sql = "SELECT * FROM quotes WHERE instrument_id = ? ORDER BY frame_ts DESC LIMIT 1"
        df = self.query_df(sql, [instrument_id])
        if df.empty:
            return None
        return df.iloc[0].to_dict()

    def orders_by_trace_id(self, trace_id: str) -> Any:
        """一个决策链对应的所有 orders, 按 frame_ts 升序。

        返回 pandas DataFrame (空也返回 empty df, 不返 None)。
        """
        sql = "SELECT * FROM orders WHERE frame_trace_id = ? ORDER BY frame_ts ASC"
        return self.query_df(sql, [trace_id])

    def positions_at(self, instrument_id: str, ts: Any) -> dict[str, Any] | None:
        """取标的在某时刻的持仓 (即 ts 之前最近一条 position_update)。

        ``ts`` 接受 datetime 或 ISO 字符串。
        """
        sql = (
            "SELECT * FROM positions "
            "WHERE instrument_id = ? AND frame_ts <= ? "
            "ORDER BY frame_ts DESC LIMIT 1"
        )
        df = self.query_df(sql, [instrument_id, ts])
        if df.empty:
            return None
        return df.iloc[0].to_dict()

    def daily_volume(self, instrument_id: str) -> Any:
        """按交易日聚合的成交量 (从 bars_1m 取)。

        返回 pandas DataFrame columns=['date', 'volume', 'turnover']。
        """
        sql = (
            "SELECT "
            "  date_trunc('day', bar_open_ts) AS date, "
            "  SUM(volume) AS volume, "
            "  SUM(turnover) AS turnover "
            "FROM bars_1m "
            "WHERE instrument_id = ? "
            "GROUP BY date "
            "ORDER BY date"
        )
        return self.query_df(sql, [instrument_id])


# ──────────────────────────────────────────────────────────────────
# 便捷函数 (一次性 ad-hoc 查询)
# ──────────────────────────────────────────────────────────────────


@contextmanager
def reader(catalog: Any | None = None, *, namespace: str = "hx") -> Iterator[DuckDBReader]:
    """便捷 context manager。

    用法::

        from my_trader_pkg.lakehouse.duckdb_reader import reader

        with reader() as r:
            r.register_all()
            df = r.query_df("SELECT count(*) FROM quotes")
    """
    r = DuckDBReader(catalog=catalog, namespace=namespace)
    try:
        yield r
    finally:
        r.close()


__all__ = ["DuckDBReader", "reader"]
