"""K 线 DuckDB 聚合实现（自 kline_aggregator.py 拆出，2026-12-09）。

拆出原因：master 存量红清偿——``kline_aggregator.py`` 经 ruff format 后超过 1000 行
阈值（python_large_files 棘轮）。本模块只放 DuckDB 数据源聚合，主模块保留公开入口/
缓存/回退编排并再导出 ``_aggregate_duckdb``，调用面与测试 patch 面不变。
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def _aggregate_duckdb(
    instrument_id: str,
    period: str,
    root: Path,
    start_date: str | None,
    end_date: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    from my_trader_pkg.market.kline_aggregator import (
        _aggregate_pyarrow,
        _df_to_bars,
    )
    import duckdb

    pattern = str(root / "date=*" / "*.parquet")

    where: list[str] = []
    params: list[Any] = []
    if start_date:
        where.append("date >= ?")
        params.append(start_date)
    if end_date:
        where.append("date <= ?")
        params.append(end_date)
    where_clause = ("WHERE " + " AND ".join(where)) if where else ""

    if period == "1d":
        # date 列由 hive_partitioning 注入为 'YYYY-MM-DD' VARCHAR;直接当 t 输出
        # 会让 fetch_df() 把 DATE/VARCHAR 转成 pandas Timestamp, _df_to_bars
        # 的 int(row.t) 抛 TypeError → 1d 接口 500. 这里显式 CAST 到 DATE 再
        # epoch_ms, 保证 t 是 ms epoch int, 与 minute / 1w / 1M / 1y 分支
        # 以及 _aggregate_pyarrow 对偶一致.
        bucket_expr = "epoch_ms(CAST(date AS DATE))"
    elif period in ("1w", "1M", "1y"):
        # ISO 周 (周一为首) / 月初 / 年初, t 输出为该周/月/年起始日的 ms epoch.
        # dict lookup 限定 trunc_unit,内嵌 SQL 安全;date 列是 hive_partitioning
        # 注入的 'YYYY-MM-DD' 字符串,先 CAST 成 DATE 再 trunc.
        trunc_unit = {"1w": "week", "1M": "month", "1y": "year"}[period]
        bucket_expr = f"epoch_ms(date_trunc('{trunc_unit}', CAST(date AS DATE)))"
    else:
        minutes = int(period.replace("m", ""))
        ms_bucket = minutes * 60_000
        bucket_expr = f"(timestamp_ns // 1_000_000) // {ms_bucket} * {ms_bucket}"

    sql = """
        WITH raw AS (
            SELECT timestamp_ns, last_price, volume,
                   date
            FROM read_parquet(?, hive_partitioning=true)
            __WHERE__
        ),
        bucketed AS (
            SELECT
                __BUCKET__ AS t,
                last_price,
                volume,
                ROW_NUMBER() OVER (PARTITION BY __BUCKET__ ORDER BY timestamp_ns) AS rn,
                COUNT(*) OVER (PARTITION BY __BUCKET__) AS cnt
            FROM raw
            WHERE last_price > 0 AND last_price IS NOT NULL
        )
        SELECT t, o, h, l, c, v FROM (
            SELECT
                t,
                MAX(CASE WHEN rn = 1 THEN last_price END) AS o,
                MAX(last_price) AS h,
                MIN(last_price) AS l,
                MAX(CASE WHEN rn = cnt THEN last_price END) AS c,
                MAX(volume) - MIN(volume) AS v
            FROM bucketed
            GROUP BY t
            -- P2-20260520-02 FIX: 旧实现 `ORDER BY t LIMIT ?` 取最旧 N 根 (升序前 N),
            -- 与 _aggregate_pyarrow 的 .sort_values("t").tail(limit) 和 xtdata fallback
            -- 的「最新 N 根」契约相反 (姊妹 test_limit_truncates_to_latest_n 也明确
            -- 期望「最新 N」). 现在内层先 DESC 取最新 N, 外层 ASC 重排, 保持
            -- get_kline_bars 文档承诺的「按时间升序」输出.
            ORDER BY t DESC
            LIMIT ?
        ) AS latest
        ORDER BY t ASC
    """
    # 占位替换仅拼接内部白名单/整数片段; 外部值全部走 ? 参数, 不做字符串插值.
    sql = sql.replace("__WHERE__", where_clause).replace("__BUCKET__", bucket_expr)
    try:
        conn = duckdb.connect(database=":memory:", read_only=False)
        try:
            df = conn.execute(sql, [pattern, *params, limit]).fetch_df()
        finally:
            conn.close()
    except Exception as e:
        logger.warning(f"DuckDB K线查询失败，退回 pyarrow: {e}")
        return _aggregate_pyarrow(instrument_id, period, root, start_date, end_date, limit)

    if df.empty:
        return []
    return _df_to_bars(df)
