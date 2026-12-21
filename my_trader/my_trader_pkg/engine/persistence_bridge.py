"""Parquet 归档桥接：将 SQLite 时间序列数据定期导出为 Parquet 列存文件.

设计原则
--------
- **热-冷分层**：SQLite 保留 7 天热数据（频繁读写），Parquet 永久归档（列存查询）
- **整日覆盖写入**：每天一个文件；同日重复归档**覆盖**该日文件（PB-01,
  audit 2026-09-16 校正 —— 旧文案「不覆盖已有 Parquet」与实现 tmp+replace
  覆盖矛盾, 幂等性由整日重导覆盖保证, tca purge 后重归档旧日仍安全）
- **零额外依赖**：pyarrow 已由 nautilus_trader 引入
- **幂等**：重复调用 archive_day(date) 不会产生重复数据
- **可选**：如果 pyarrow 不可用，归档静默跳过（不阻塞主流程）

目录结构
--------
data/archive/
  ├── nav_snapshots/
  │   ├── 2026-04-01.parquet
  │   └── 2026-04-02.parquet
  ├── attribution_snapshots/
  │   └── ...
  └── tca_records/
      └── ...
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str
from my_trader_pkg.market.trading_session import previous_trading_day
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)

_PYARROW_AVAILABLE = False
pa: Any = None
pq: Any = None
try:
    import pyarrow as _pa
    import pyarrow.parquet as _pq

    pa = _pa
    pq = _pq
    _PYARROW_AVAILABLE = True
except ImportError:
    logger.debug("pyarrow 不可用，归档按无 Parquet 能力降级: %r", _PYARROW_AVAILABLE, exc_info=True)
    pass

DEFAULT_ARCHIVE_DIR = "data/archive"
SQLITE_HOT_DAYS = 7


def _archive_root() -> Path:
    """archive 根目录，可由 MT_ARCHIVE_DIR 环境变量覆盖."""
    explicit = env_str("MT_ARCHIVE_DIR")
    if explicit:
        return Path(explicit).expanduser()
    project_root = Path(__file__).resolve().parent.parent.parent
    return project_root / DEFAULT_ARCHIVE_DIR


_archive_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Schema definitions (aligns with SQLite table schemas in persistence.py)
# Only defined when pyarrow is available; otherwise None to avoid NameError.
# ---------------------------------------------------------------------------

if _PYARROW_AVAILABLE:
    _NAV_SCHEMA = pa.schema(
        [
            pa.field("snapshot_at_ms", pa.int64()),
            pa.field("trade_date", pa.string()),
            pa.field("nav_total", pa.float64()),
            pa.field("nav_per_unit", pa.float64()),
            pa.field("total_assets", pa.float64()),
            pa.field("total_liabilities", pa.float64()),
            pa.field("total_units", pa.float64()),
            pa.field("cash_balance", pa.float64()),
            pa.field("positions_market_value", pa.float64()),
            pa.field("estimated_fees", pa.float64()),
            pa.field("daily_return_pct", pa.float64()),
            pa.field("intraday_return_pct", pa.float64()),
            pa.field("intraday_drawdown_pct", pa.float64()),
            pa.field("annualized_volatility", pa.float64()),
            pa.field("valuation_summary", pa.string()),
            pa.field("position_details", pa.string()),
        ]
    )

    _ATTRIBUTION_SCHEMA = pa.schema(
        [
            pa.field("snapshot_at_ms", pa.int64()),
            pa.field("trade_date", pa.string()),
            pa.field("total_pnl", pa.float64()),
            pa.field("realized_pnl", pa.float64()),
            pa.field("unrealized_pnl", pa.float64()),
            pa.field("long_pnl", pa.float64()),
            pa.field("short_pnl", pa.float64()),
            pa.field("by_strategy", pa.string()),
            pa.field("by_symbol", pa.string()),
            pa.field("by_sector", pa.string()),
        ]
    )

    _TCA_SCHEMA = pa.schema(
        [
            pa.field("order_id", pa.string()),
            pa.field("symbol", pa.string()),
            pa.field("side", pa.string()),
            pa.field("filled_qty", pa.int64()),
            pa.field("avg_fill_price", pa.float64()),
            pa.field("decision_price", pa.float64()),
            pa.field("arrival_price", pa.float64()),
            pa.field("vwap_in_window", pa.float64()),
            pa.field("is_bps", pa.float64()),
            pa.field("vwap_slippage_bps", pa.float64()),
            pa.field("effective_spread_bps", pa.float64()),
            pa.field("commission", pa.float64()),
            pa.field("notional", pa.float64()),
            pa.field("created_at_ms", pa.int64()),
            pa.field("finished_at_ms", pa.int64()),
        ]
    )
    _DAILY_PNL_SCHEMA = pa.schema(
        [
            pa.field("trade_date", pa.string()),
            pa.field("account_id", pa.string()),
            pa.field("realized_pnl", pa.string()),
            pa.field("breached", pa.int8()),
            pa.field("breach_time", pa.float64()),
            pa.field("position_costs", pa.string()),
        ]
    )
else:
    _NAV_SCHEMA = None
    _ATTRIBUTION_SCHEMA = None
    _TCA_SCHEMA = None
    _DAILY_PNL_SCHEMA = None


def _cell_for_parquet(value: Any, field: Any) -> Any:
    """Repo 视图里 JSON 列已是 dict/list，Parquet schema 按建表写 string.

    不序列化则 ``pa.table`` 抛 ``ArrowTypeError: Expected bytes, got a 'dict'``，
    当日 NAV/归因归档失败，7 天后热库 purge 即永久丢失。
    """
    if value is None:
        return None
    if pa is not None and pa.types.is_string(field.type) and isinstance(value, (dict, list)):
        # 读侧兜底：库内旧 NaN token 经 json.loads 会变成 float('nan')，
        # 直接 dumps(allow_nan=False) 会让整日归档失败。复用写路径 sanitize。
        from my_trader_pkg.engine.persistence import _sanitize_for_json

        return json.dumps(
            _sanitize_for_json(value),
            ensure_ascii=False,
            allow_nan=False,
        )
    return value


def _write_parquet(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    dest: Path,
) -> None:
    """将 rows 按 schema 写入 Parquet 文件（覆盖已有同日期文件）."""
    if not _PYARROW_AVAILABLE:
        logger.debug("[archive] pyarrow 不可用，跳过写入 %s", dest.name)
        return
    if not rows:
        logger.debug("[archive] 无数据，跳过写入 %s", dest.name)
        return

    dest.parent.mkdir(parents=True, exist_ok=True)
    columns: dict[str, list[Any]] = {field.name: [] for field in schema}
    for row in rows:
        for field in schema:
            columns[field.name].append(_cell_for_parquet(row.get(field.name), field))

    table = pa.table(columns, schema=schema)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    try:
        pq.write_table(table, str(tmp), compression="zstd")
        tmp.replace(dest)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise
    logger.info(
        "[archive] 写入 %s: %d 行, %d bytes",
        dest.name,
        len(rows),
        dest.stat().st_size,
    )


# ---------------------------------------------------------------------------
# Export functions (one per table)
# ---------------------------------------------------------------------------


def _export_nav_snapshots(trade_date: str) -> None:
    """从 daily_pnl 和 nav_snapshots 表读取指定日期的 NAV 快照，写入 Parquet."""
    try:
        from my_trader_pkg.engine.persistence import NavSnapshotRepo, get_pool
    except ImportError:
        logger.warning("[archive] persistence 模块不可用，跳过 NAV 导出")
        return

    rows = NavSnapshotRepo.for_archive(trade_date)
    if not rows:
        return
    dest = _archive_root() / "nav_snapshots" / f"{trade_date}.parquet"
    _write_parquet(rows, _NAV_SCHEMA, dest)


def _export_attribution_snapshots(trade_date: str) -> None:
    """从 attribution_snapshots 表读取指定日期的归因快照，写入 Parquet."""
    try:
        from my_trader_pkg.engine.persistence import AttributionSnapshotRepo
    except ImportError:
        logger.warning("[archive] persistence 模块不可用，跳过归因导出")
        return

    rows = AttributionSnapshotRepo.for_archive(trade_date)
    if not rows:
        return
    dest = _archive_root() / "attribution_snapshots" / f"{trade_date}.parquet"
    _write_parquet(rows, _ATTRIBUTION_SCHEMA, dest)


def _export_tca_records(trade_date: str) -> None:
    """从 tca_records 表读取指定日期的 TCA 记录，写入 Parquet."""
    try:
        from my_trader_pkg.engine.persistence import get_pool
    except ImportError:
        logger.warning("[archive] persistence 模块不可用，跳过 TCA 导出")
        return

    try:
        # AUDIT-BUG-004 注: get_pool().get() 返回 thread-local 缓存连接，
        # 同一线程内复用，无需显式归还。若未来改为 QueuePool 风格需注意归还。
        conn = get_pool().get()
        from datetime import datetime as _dt

        from my_trader_pkg.common.tz_utils import CN_TZ

        day_start = _dt.strptime(trade_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
        day_start_ms = int(day_start.timestamp() * 1000)
        day_end_ms = day_start_ms + 86400000

        rows = conn.execute(
            "SELECT * FROM tca_records "
            "WHERE finished_at_ms >= ? AND finished_at_ms < ? "
            "ORDER BY finished_at_ms ASC",
            (day_start_ms, day_end_ms),
        ).fetchall()
        if not rows:
            return
        rows_dict = [dict(r) for r in rows]
        dest = _archive_root() / "tca_records" / f"{trade_date}.parquet"
        _write_parquet(rows_dict, _TCA_SCHEMA, dest)
    except Exception:
        logger.exception("[archive] TCA 导出失败")
        raise


def _export_daily_pnl(trade_date: str) -> None:
    """归档指定交易日的账户级日损益快照，避免热库清理后不可追溯。"""
    try:
        from my_trader_pkg.engine.persistence import get_pool

        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT trade_date, account_id, realized_pnl, breached, breach_time, position_costs "
                "FROM daily_pnl WHERE trade_date=? ORDER BY account_id",
                (trade_date,),
            )
            .fetchall()
        )
        if not rows:
            return
        dest = _archive_root() / "daily_pnl" / f"{trade_date}.parquet"
        _write_parquet([dict(r) for r in rows], _DAILY_PNL_SCHEMA, dest)
    except Exception:
        logger.exception("[archive] daily_pnl 导出失败")
        raise


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def archive_day(trade_date: str) -> dict[str, bool]:
    """将指定交易日的数据从 SQLite 导出到 Parquet 归档.

    Parameters
    ----------
    trade_date : str
        ISO 日期 "YYYY-MM-DD"。

    Returns
    -------
    dict[str, bool]
        各表导出结果 {table_name: success}。
    """
    if not _PYARROW_AVAILABLE:
        logger.debug("[archive] pyarrow 不可用，跳过归档 %s", trade_date)
        return {"available": False}

    results: dict[str, bool] = {}
    with _archive_lock:
        for name, fn in [
            ("daily_pnl", _export_daily_pnl),
            ("nav_snapshots", _export_nav_snapshots),
            ("attribution_snapshots", _export_attribution_snapshots),
            ("tca_records", _export_tca_records),
        ]:
            try:
                fn(trade_date)
                results[name] = True
            except Exception:
                logger.exception("[archive] %s 导出失败", name)
                results[name] = False

    logger.info("[archive] 归档完成 %s: %s", trade_date, results)
    return results


def archive_yesterday(ref_date: str) -> dict[str, bool]:
    """归档 ref_date 之前一个交易日的数据.

    由 DailyLossGuard._check_date_roll() 在新交易日首次触发时调用。
    ref_date 是新的 trade_date（"today"）。周末回退到周五
    （周一开盘归档周五，而不是空的周日）。法定节假日经
    ``previous_trading_day`` 交易日历回退（债-09 收敛）。
    """
    from datetime import datetime as _dt

    try:
        day = _dt.strptime(ref_date, "%Y-%m-%d").replace(tzinfo=CN_TZ).date()
        yesterday = previous_trading_day(day).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        # PB-02 (audit 2026-09-16): 非 str 入参（None 等）strptime 抛 TypeError,
        # 原 except ValueError 漏接导致上抛；消费方虽已兜底, 本入口按「无法解析
        # 即跳过」契约收口。
        logger.warning("[archive] 无法解析日期 %s，跳过归档", ref_date)
        return {}
    return archive_day(yesterday)


def read_archive(
    table: str,
    start_date: str,
    end_date: str | None = None,
) -> pa.Table | None:
    """读取归档的 Parquet 数据，返回合并后的 pyarrow Table.

    Parameters
    ----------
    table : str
        "nav_snapshots" / "attribution_snapshots" / "tca_records"
    start_date : str
        "YYYY-MM-DD" 起始日期（含）
    end_date : str, optional
        "YYYY-MM-DD" 结束日期（含），默认同 start_date。

    Returns
    -------
    pyarrow.Table or None
    """
    if not _PYARROW_AVAILABLE:
        return None

    table_dir = _archive_root() / table
    if not table_dir.exists():
        return None

    from datetime import datetime as _dt
    from datetime import timedelta

    end = end_date or start_date
    try:
        start_dt = _dt.strptime(start_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
        end_dt = _dt.strptime(end, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    except (TypeError, ValueError):
        return None

    files = []
    current = start_dt
    while current <= end_dt:
        f = table_dir / f"{current.strftime('%Y-%m-%d')}.parquet"
        if f.exists():
            files.append(str(f))
        current += timedelta(days=1)

    if not files:
        return None

    return pq.read_table(files)


__all__ = [
    "archive_day",
    "archive_yesterday",
    "read_archive",
]
