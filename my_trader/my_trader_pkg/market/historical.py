"""历史行情池查询层（DuckDB / pyarrow fallback）

数据布局
--------
``data/quotes/symbol=XXX.SH/date=YYYY-MM-DD/part-N.parquet``

由 ``scripts/market_recorder.py`` 实时录制；本模块提供查询 API，
供 BacktestRunner / Scanner / 数据 catalog 使用.

依赖
----
- 优先用 ``duckdb``（一条 SQL 跨 Parquet 分区秒级聚合）
- 退回 ``pyarrow`` + ``pandas`` 手工合并（duckdb 装不上时）
- 都没有 → 返回空 DataFrame + WARNING

设计
----
- 只读：本模块绝不写文件（写由 market_recorder 负责）
- 路径白名单：用户传入的 symbol / date 必须匹配格式正则，杜绝路径穿越
- 缓存：DuckDB 连接进程级单例（in-memory，零额外资源）
"""

from __future__ import annotations

import logging
import re
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)


_SYMBOL_RE = re.compile(r"^[A-Za-z0-9._-]{1,40}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _root_dir() -> Path:
    explicit = env_str("MT_HIST_DIR")
    if explicit:
        return Path(explicit).expanduser()
    return Path(__file__).resolve().parent.parent.parent / "data" / "quotes"


def _validate_symbol(symbol: str) -> str:
    if not _SYMBOL_RE.match(symbol):
        raise ValueError(f"invalid symbol: {symbol!r}")
    return symbol


def _validate_date(d: str) -> str:
    if not _DATE_RE.match(d):
        raise ValueError(f"invalid date: {d!r} (need YYYY-MM-DD)")
    # BUG-E2-406 (E 组二轮审计 2026-08-17): 正则放行日历非法日期
    # (2026-02-30 / 2026-13-01), 深层 datetime.strptime 才崩且 list_missing_dates
    # 无防御。边界即拒, 单源堵住
    # ValueError 逃逸 (接线后即 API 500 路径)。
    try:
        datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    except ValueError:
        raise ValueError(f"invalid date: {d!r} (need YYYY-MM-DD)") from None
    return d


# DuckDB 连接（in-memory；进程内单例）
_duckdb_conn: Any = None
_duckdb_lock = threading.Lock()


def _get_duckdb() -> Any:
    global _duckdb_conn
    if _duckdb_conn is not None:
        return _duckdb_conn
    with _duckdb_lock:
        _conn: Any = _duckdb_conn
        if _conn is not None:
            return _conn
        try:
            import duckdb
        except ImportError:
            return None
        # L-05 修复：本连接只用于 SELECT read_parquet，绝不写库；优先 read_only=True
        # 表达只读意图.某些 DuckDB 版本不允许 :memory: + read_only=True，此时退回
        # read_only=False（仍只读使用，不影响业务正确性）.
        try:
            _duckdb_conn = duckdb.connect(database=":memory:", read_only=True)
        except Exception as e:
            logger.debug(f"DuckDB :memory: + read_only=True 不支持, 退回可写连接: {e}")
            _duckdb_conn = duckdb.connect(database=":memory:", read_only=False)
        return _duckdb_conn


def list_symbols() -> list[str]:
    """data/quotes/ 下已录制的 symbol 列表."""
    root = _root_dir()
    if not root.exists():
        return []
    out: list[str] = []
    for child in root.iterdir():
        if child.is_dir() and child.name.startswith("symbol="):
            out.append(child.name[len("symbol=") :])
    return sorted(out)


def list_dates(symbol: str) -> list[str]:
    """指定 symbol 已录制的 date 列表."""
    sym = _validate_symbol(symbol)
    root = _root_dir() / f"symbol={sym}"
    if not root.exists():
        return []
    out: list[str] = []
    for child in root.iterdir():
        if child.is_dir() and child.name.startswith("date="):
            d = child.name[len("date=") :]
            if _DATE_RE.match(d):
                out.append(d)
    return sorted(out)


def list_missing_dates(
    symbol: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    skip_weekends: bool = True,
) -> list[str]:
    """列出 ``[start_date, end_date]`` 内缺 ``date=`` 分片的日历日（E-B6）。

    - 区间越界部分按实际覆盖范围（min..max 分片日）收窄——覆盖之外的
      「尚未录制」不是缺口，只报覆盖范围内的洞;
    - ``skip_weekends=True`` 跳过周六/周日（非交易日恒缺，不算缺口）;
    - 法定节假日无离线日历，无法排除——本函数是**提示性**告警源;
    - symbol 无任何分片返回 ``[]``（调用方已单独处理「无历史数据」）。
    """
    sym = _validate_symbol(symbol)
    if start_date is not None:
        start_date = _validate_date(start_date)
    if end_date is not None:
        end_date = _validate_date(end_date)
    if start_date and end_date and start_date > end_date:
        raise ValueError("start_date > end_date")
    existing = list_dates(sym)
    if not existing:
        return []
    lo = max(start_date or existing[0], existing[0])
    hi = min(end_date or existing[-1], existing[-1])
    existing_set = set(existing)
    missing: list[str] = []
    cur = datetime.strptime(lo, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    end_dt = datetime.strptime(hi, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    while cur <= end_dt:
        if skip_weekends and cur.weekday() >= 5:
            cur += timedelta(days=1)
            continue
        d = cur.strftime("%Y-%m-%d")
        if d not in existing_set:
            missing.append(d)
        cur += timedelta(days=1)
    return missing


# SED-BT-301 清偿 (2026-08-19): load_quotes 死层已整删 (原 165-240).
# 生产零消费方: kline_aggregator.py 注释自认「该函数生产零调用方」;
# extras.py 只消费 coverage_summary/list_symbols/list_dates/_get_duckdb/_root_dir.
# 随之级联删除的零消费 helper: _date_dirs_in_range / _load_with_pyarrow / _empty_df
# (三者唯一调用链均在本函数内). E-B6 缺日提示的实效承载在
# kline_aggregator._warn_missing_days (BUG-E2-401), 日期校验契约由
# list_missing_dates 继续承载 (BUG-E2-406).
# [risk-reviewed: 测试重接线 test_historical*.py / test_xtquant_egroup_fixes.py, 基线155P→删后绿]


def coverage_summary() -> dict[str, Any]:
    """快速汇总：每 symbol 的天数 + 总文件大小."""
    root = _root_dir()
    if not root.exists():
        return {"symbols": [], "total_bytes": 0, "root": str(root)}
    out_symbols: list[dict[str, Any]] = []
    total_bytes = 0
    for sym_dir in sorted(root.glob("symbol=*")):
        sym = sym_dir.name[len("symbol=") :]
        dates = list_dates(sym)
        size = sum(f.stat().st_size for f in sym_dir.rglob("*.parquet"))
        total_bytes += size
        out_symbols.append(
            {
                "symbol": sym,
                "n_dates": len(dates),
                "first_date": dates[0] if dates else None,
                "last_date": dates[-1] if dates else None,
                "size_bytes": size,
            }
        )
    return {"symbols": out_symbols, "total_bytes": total_bytes, "root": str(root)}


# ════════════════════════════════════════════════════════════════════════
# V2.9.3 Parquet Catalog 浏览器 — 给前端 BacktestView Catalog 面板用
# 把单纯的 symbol×date 覆盖范围扩展为 data_type / file_count / 时间范围细分
# ════════════════════════════════════════════════════════════════════════


def _infer_data_type_from_columns(columns: list[str]) -> str:
    """根据 parquet 列名推断 NT 数据类型 (启发式).

    Returns
    -------
    "quote_tick" | "trade_tick" | "bar" | "orderbook_deltas" | "unknown"
    """
    cs = {c.lower() for c in columns}
    if {"bid_price", "ask_price"} <= cs or {"bid", "ask"} <= cs:
        return "quote_tick"
    if {"open", "high", "low", "close"} <= cs:
        return "bar"
    if {"price", "size", "aggressor_side"} <= cs:
        return "trade_tick"
    if {"order_id", "side", "action"} <= cs or {"order_id", "level"} <= cs:
        return "orderbook_deltas"
    if {"price", "size"} <= cs:
        return "trade_tick"
    return "unknown"


def _read_parquet_schema_columns(path: Path) -> list[str]:
    """读 parquet schema 列名 (不读数据). 失败返回 []."""
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return []
    try:
        schema = pq.read_schema(str(path))
        return [f.name for f in schema]
    except Exception as e:
        logger.debug(f"读 parquet schema 失败 path={path}: {e}")
        return []


def _instrument_meta(sym_dir: Path) -> dict[str, Any]:
    """对单个 symbol 目录做深度元数据扫描."""
    sym = sym_dir.name[len("symbol=") :]
    files = list(sym_dir.rglob("*.parquet"))
    if not files:
        return {
            "symbol": sym,
            "n_dates": 0,
            "n_files": 0,
            "size_bytes": 0,
            "data_types": [],
            "first_date": None,
            "last_date": None,
        }

    total_size = sum(f.stat().st_size for f in files)
    dates = sorted(
        {f.parent.name[len("date=") :] for f in files if f.parent.name.startswith("date=")}
    )

    # 推断 data_type — 只读首个文件的 schema 即可 (假设同 symbol 下数据类型一致)
    data_types: list[str] = []
    if files:
        cols = _read_parquet_schema_columns(files[0])
        if cols:
            dt = _infer_data_type_from_columns(cols)
            if dt != "unknown":
                data_types.append(dt)

    return {
        "symbol": sym,
        "n_dates": len(dates),
        "n_files": len(files),
        "size_bytes": total_size,
        "data_types": data_types,
        "first_date": dates[0] if dates else None,
        "last_date": dates[-1] if dates else None,
    }


def catalog_stats() -> dict[str, Any]:
    """V2.9.3: 全局 catalog 统计 — 总览级面板用 (BacktestView Catalog Browser).

    Returns
    -------
    {
        "root": str,
        "n_instruments": int,
        "n_files": int,
        "total_bytes": int,
        "by_data_type": {dt: {"instruments": [...], "files": int, "bytes": int}},
        "instruments": [{symbol, n_dates, n_files, size_bytes, data_types, first_date, last_date}],
    }
    """
    root = _root_dir()
    if not root.exists():
        return {
            "root": str(root),
            "n_instruments": 0,
            "n_files": 0,
            "total_bytes": 0,
            "by_data_type": {},
            "instruments": [],
        }

    instruments: list[dict[str, Any]] = []
    by_dt: dict[str, dict[str, Any]] = {}
    total_files = 0
    total_bytes = 0

    for sym_dir in sorted(root.glob("symbol=*")):
        meta = _instrument_meta(sym_dir)
        instruments.append(meta)
        total_files += meta["n_files"]
        total_bytes += meta["size_bytes"]
        for dt in meta["data_types"] or ["unknown"]:
            slot = by_dt.setdefault(dt, {"instruments": [], "files": 0, "bytes": 0})
            slot["instruments"].append(meta["symbol"])
            slot["files"] += meta["n_files"]
            slot["bytes"] += meta["size_bytes"]

    return {
        "root": str(root),
        "n_instruments": len(instruments),
        "n_files": total_files,
        "total_bytes": total_bytes,
        "by_data_type": by_dt,
        "instruments": instruments,
    }


def catalog_browse(symbol: str, date: str | None = None) -> dict[str, Any]:
    """V2.9.3: 浏览某 symbol (可选指定 date) 下的所有 parquet 文件元数据.

    Returns
    -------
    {
        "symbol": str,
        "date": str | None,
        "files": [{path, size_bytes, schema_columns, data_type}],
    }
    """
    sym = _validate_symbol(symbol)
    if date is not None:
        _validate_date(date)
    sym_dir = _root_dir() / f"symbol={sym}"
    if not sym_dir.exists():
        return {"symbol": sym, "date": date, "files": []}

    pattern = f"date={date}/*.parquet" if date else "date=*/*.parquet"
    out_files: list[dict[str, Any]] = []
    for f in sorted(sym_dir.glob(pattern)):
        cols = _read_parquet_schema_columns(f)
        out_files.append(
            {
                "path": str(f.relative_to(_root_dir())),
                "date": f.parent.name[len("date=") :]
                if f.parent.name.startswith("date=")
                else None,
                "size_bytes": f.stat().st_size,
                "schema_columns": cols,
                "data_type": _infer_data_type_from_columns(cols) if cols else "unknown",
            }
        )
    return {"symbol": sym, "date": date, "files": out_files}


# ════════════════════════════════════════════════════════════════════════
# B3 复权与分红除权 (2026-07-19) — 复权因子加载 / 前复权 / 后复权 / 数据校验
# ════════════════════════════════════════════════════════════════════════
#
# 数据布局
# --------
# ``data/adjust_factors/symbol=XXX.SH/factors.parquet``（或单文件
# ``data/adjust_factors/symbol=XXX.SH.parquet``），列:
#
# - ``date``       : str (YYYY-MM-DD) 或 int64 纳秒时间戳
# - ``factor``     : float 复权因子（可选，缺省时由 dividend/split 推导）
# - ``dividend``   : float 每股现金分红（元），除权除息日生效
# - ``split``      : float 送股/拆股比例，1.0 表示无变动，0.5 表示 10 送 10
#   （股本翻倍，价格减半）
#
# 语义约定
# --------
# - 因子表只含「除权除息事件日」的行（也可以是逐日累计因子行，两种布局都支持，
#   只要保持按日期升序、factor 非降即可）；
# - 后复权 (back)  : 以因子表最早日为基准，factor_base 取首日 factor，
#   ``P_adj(t) = P_raw(t) * factor(t) / factor_base``，基准日之后价格随分红
#   再投资不断抬升，历史价不变、最新价 > 原始价；
# - 前复权 (front) : 以因子表最新日为基准（对齐最新原始价），
#   ``P_adj(t) = P_raw(t) * factor(t) / factor_latest``，最新价不变、历史价
#   被下压，消除除权日的价格跳变，保证序列连续性；
# - 仅有 dividend/split 原始事件时，按 ``f(t) = f(t-1) * P_prev / (P_prev - d)
#   / split`` 递推累计因子（分红再投资口径，累计因子非降；需要参考前收价，
#   见 ``derive_cumulative_factors``）。
#
# 数据源缺失时返回空 list + WARNING（graceful 降级风格, 原 load_quotes 同款, 该死层已于 SED-BT-301 删除）。


# 复权因子文件可覆盖根目录（env 优先），默认 <repo>/data/adjust_factors
def _adjust_root_dir() -> Path:
    explicit = env_str("MT_ADJUST_DIR")
    if explicit:
        return Path(explicit).expanduser()
    return Path(__file__).resolve().parent.parent.parent / "data" / "adjust_factors"


def _normalize_factor_date(value: Any) -> str | None:
    """把因子表里的 date 字段统一成 ``YYYY-MM-DD`` 字符串.

    支持两种存储格式：字符串日期 / int64 纳秒时间戳（UTC）。
    非法值返回 None（由调用方丢弃并告警）。

    MKT-006 (anchor-wave3): 加**量级哨兵** —— 写入方若误用毫秒时间戳
    （1.76e12），按 ns 解释得 1970-01-01 且旧实现静默通过（DATE 正则满足、
    无告警）⇒ 复权因子全部错挂 1970、build_adjusted_series 全指标错位。

    IND-08 (独立审计 #6874): 阈值取 **1e17**（= 1973-03-03，与本函数下一行
    既有注释「> 1e17 大约是 1973 年之后的 ns 时间戳」同口径），不用 MKT-006
    原选的 1e15 —— 1e15 只挡住 ms（1.76e12），**µs 时间戳（1.78e15）照样穿透**
    并被静默映射到 1970-01-21（实测），即 MKT-006 要防的同一形态只是高一个单位。
    A 股最早除权日 1990-12-19 的 ns 值 = 6.6e17，对 1e17 有 6.6× 余量，
    合法值零误伤。
    """
    if value is None:
        return None
    if isinstance(value, str):
        v = value.strip()[:10]
        return v if _DATE_RE.match(v) else None
    try:
        ts = int(value)
    except (TypeError, ValueError):
        return None
    # 纳秒时间戳（粗判: > 1e17 大约是 1973 年之后的 ns 时间戳）
    if ts <= 0:
        return None
    if ts < 100_000_000_000_000_000:  # < 1e17: 不可能是真实除权日的 ns 值
        # 常见形态 = 秒/毫秒/微秒时间戳误当 ns（1e9 / 1e12 / 1e15 量级）——
        # 必须是非法行而非 1970 复权日
        logger.warning(
            "[historical] 复权因子 date 量级非法（疑似 s/ms/µs 时间戳误作 ns）: %r → 剔除", value
        )
        return None
    try:
        # BUG-BT-302 (BT-BE-3 round1 审计 2026-08-19): utcfromtimestamp 自
        # 3.12 起 DeprecationWarning（计划移除），改 timezone-aware 等价写法。
        # 语义保持 UTC 口径不变（写入方格式不受控，时区歧义走 DQ-BT-304 登记）。
        return datetime.fromtimestamp(ts / 1_000_000_000, tz=UTC).strftime("%Y-%m-%d")
    except (OverflowError, OSError, ValueError):
        return None


def _read_factors_frame(path: Path) -> list[dict[str, Any]]:
    """读取单个因子 parquet 文件为 ``[{date, factor, dividend, split}]`` 行列表."""
    import pyarrow.parquet as pq

    table = pq.read_table(str(path))
    names = {c.lower(): c for c in table.column_names}
    date_col = names.get("date") or names.get("trade_date") or names.get("ex_date")
    if date_col is None:
        logger.warning(f"[historical] 复权因子文件缺 date 列: {path}")
        return []
    factor_col = names.get("factor") or names.get("adjust_factor") or names.get("cum_factor")
    dividend_col = names.get("dividend") or names.get("cash_dividend")
    split_col = names.get("split") or names.get("split_ratio") or names.get("bonus_ratio")

    rows: list[dict[str, Any]] = []
    for raw in table.to_pylist():
        d = _normalize_factor_date(raw.get(date_col))
        if d is None:
            logger.warning(f"[historical] 复权因子行 date 非法, 已跳过: {raw.get(date_col)!r}")
            continue
        row: dict[str, Any] = {"date": d}
        if factor_col is not None and raw.get(factor_col) is not None:
            row["factor"] = float(raw[factor_col])
        if dividend_col is not None and raw.get(dividend_col) is not None:
            row["dividend"] = float(raw[dividend_col])
        if split_col is not None and raw.get(split_col) is not None:
            row["split"] = float(raw[split_col])
        rows.append(row)
    return rows


def load_adjust_factors(symbol: str) -> list[dict[str, Any]]:
    """加载某 symbol 的复权因子事件表（按日期升序）.

    数据源（按优先级）:
    1. ``$MT_ADJUST_DIR/symbol=XXX/factors.parquet``（或目录下任意 *.parquet）
    2. ``$MT_ADJUST_DIR/symbol=XXX.parquet``（单文件布局）
    3. 以上都没有 → mock 兜底：尝试读 quotes 池
       ``data/quotes/symbol=XXX/date=*/factors.parquet``

    返回 ``[{date, factor?, dividend?, split?}]``，无数据返回空 list。
    """
    sym = _validate_symbol(symbol)
    root = _adjust_root_dir()

    candidates: list[Path] = []
    sym_dir = root / f"symbol={sym}"
    if sym_dir.is_dir():
        preferred = sym_dir / "factors.parquet"
        if preferred.exists():
            candidates.append(preferred)
        else:
            candidates.extend(sorted(sym_dir.glob("*.parquet")))
    single = root / f"symbol={sym}.parquet"
    if not candidates and single.exists():
        candidates.append(single)
    if not candidates:
        # mock 兜底：quotes 池内联因子文件（无独立 adjust_factors 库时用）
        quotes_dir = _root_dir() / f"symbol={sym}"
        if quotes_dir.is_dir():
            candidates.extend(sorted(quotes_dir.glob("date=*/factors.parquet")))

    if not candidates:
        logger.info(f"[historical] symbol {sym!r} 无复权因子数据 (root={root})")
        return []

    try:
        rows: list[dict[str, Any]] = []
        for path in candidates:
            rows.extend(_read_factors_frame(path))
    except ImportError:
        logger.warning("[historical] pyarrow 未安装，无法加载复权因子")
        return []

    # 同一除权日可能出现多条记录（分红 + 送股同日），合并为单行
    merged: dict[str, dict[str, Any]] = {}
    for row in rows:
        slot = merged.setdefault(row["date"], {"date": row["date"]})
        for key in ("factor", "dividend", "split"):
            if key in row:
                slot[key] = row[key]
    return [merged[d] for d in sorted(merged)]


def derive_cumulative_factors(
    events: list[dict[str, Any]],
    *,
    prev_close_by_date: dict[str, float] | None = None,
    initial_factor: float = 1.0,
) -> list[dict[str, Any]]:
    """由分红/拆股原始事件递推累计复权因子.

    除权日递推式（分红再投资口径，与本模块 validate/build 采用的
    「累计因子非降」约定一致）::

        f(t) = f(t-1) * P_prev / (P_prev - dividend) / split

    其中 ``P_prev`` 为除权日前一交易日原始收盘价：现金分红后每 1 元
    除权前市值对应 ``P_prev / (P_prev - d)`` 元含分红再投资的市值，
    故因子按该比例抬升；``split`` 为「除权后每 1 股对应的原股数」，
    split=0.5（股本翻倍）时因子 ×2。缺参考价的现金分红事件无法确定
    抬升比例，会被跳过并告警；纯拆股事件无需参考价。

    输入行若已含 ``factor`` 字段则直接采用（不累乘）。
    返回 ``[{date, factor}]`` 升序列表。
    """
    if not events:
        return []
    out: list[dict[str, Any]] = []
    factor = float(initial_factor)
    prev_close: float | None = None
    sorted_events = sorted(events, key=lambda r: r["date"])
    for i, row in enumerate(sorted_events):
        if "factor" in row:
            factor = float(row["factor"])
        else:
            # BUG-BT-304: split=0 是非法数据（除权后 1 股对应 0 原股），
            # 旧写法 ``or 1.0`` 把 0 吞成 1.0，下方 ``split <= 0`` 告警分支
            # 对 0 永不可达（仅负数可达），静默放过脏数据。显式 None 判断，
            # 让 0 落入告警分支按 1.0 处理（对齐 validate_adjust_factors 口径）。
            split_raw = row.get("split")
            split = float(split_raw) if split_raw is not None else 1.0
            dividend = float(row.get("dividend") or 0.0)
            if split <= 0:
                logger.warning(f"[historical] 复权事件 split<=0, 已按 1.0 处理: {row}")
                split = 1.0
            ratio = 1.0 / split
            if dividend > 0:
                # 参考前收价：优先显式映射，其次上一事件日记录的前收
                ref = (prev_close_by_date or {}).get(row["date"])
                if ref is None and i > 0:
                    ref = prev_close
                if ref is None or ref <= dividend:
                    logger.warning(f"[historical] 现金分红事件缺有效前收价, 跳过价格调整: {row}")
                    ratio = 1.0 / split
                else:
                    # 分红再投资口径: 因子抬升 P_prev/(P_prev-d), 保持累计非降
                    ratio = ref / (ref - dividend) / split
            factor = factor * ratio
        out.append({"date": row["date"], "factor": factor})
        # 记录本事件日参考价供下一事件递推（若调用方提供了逐日前收映射）
        if prev_close_by_date is not None:
            pc = prev_close_by_date.get(row["date"])
            if pc is not None and pc > 0:
                prev_close = pc
    return out


def build_adjusted_series(
    bars: list[dict[str, Any]],
    factors: list[dict[str, Any]],
    mode: str = "none",
) -> list[dict[str, Any]]:
    """按复权口径调整日线序列（前复权/后复权/不复权）.

    参数
    ----
    bars : list[dict]
        原始日线，至少含 ``date``(YYYY-MM-DD) 与 ``close``；
        ``open/high/low/close`` 均按比例调整，``volume`` 反向调整
        （后复权数量随股本放大、前复权历史数量放大），其他字段原样保留。
    factors : list[dict]
        复权因子表（``[{date, factor}]``，升序），通常来自
        ``load_adjust_factors`` + 校验，或 ``derive_cumulative_factors``。
    mode : str
        ``"none"`` 原样返回；``"front"`` 前复权（以最新因子为基准）；
        ``"back"`` 后复权（以最早因子为基准）。

    返回
    ----
    list[dict] 新的调整序列（不修改入参）。
    """
    if mode not in ("none", "front", "back"):
        raise ValueError(f"未知复权模式: {mode!r} (需 none/front/back)")
    if mode == "none" or not bars or not factors:
        return [dict(b) for b in bars]

    factors = sorted(factors, key=lambda r: r["date"])
    dates = [f["date"] for f in factors]
    base_factor = float(factors[-1]["factor"]) if mode == "front" else float(factors[0]["factor"])
    if base_factor <= 0:
        logger.warning(f"[historical] 复权基准因子非正 ({base_factor}), 返回原始序列")
        return [dict(b) for b in bars]

    out: list[dict[str, Any]] = []
    import bisect

    for bar in bars:
        d = bar.get("date")
        if not isinstance(d, str):
            out.append(dict(bar))
            continue
        # 取 <= 当日的最新因子（除权日当日起生效）；早于首行因子的 bar 按
        # 初始因子 1.0 处理 —— 事件表首行已含首个除权事件的跳变，不能回灌到
        # 事件日之前，否则前复权会在首个除权日前制造新的不连续。
        idx = bisect.bisect_right(dates, d) - 1
        f = float(factors[idx]["factor"]) if idx >= 0 else 1.0
        ratio = f / base_factor
        new_bar = dict(bar)
        for key in ("open", "high", "low", "close"):
            if key in new_bar and new_bar[key] is not None:
                new_bar[key] = float(new_bar[key]) * ratio
        if "volume" in new_bar and new_bar["volume"] is not None and ratio > 0:
            new_bar["volume"] = float(new_bar["volume"]) / ratio
        out.append(new_bar)
    return out


def validate_adjust_factors(
    factors: list[dict[str, Any]],
    *,
    max_factor_jump: float = 10.0,
) -> dict[str, Any]:
    """复权因子数据校验：连续性、单调性、异常值检测.

    校验项
    ------
    - 日期格式与升序（连续性）
    - factor > 0（异常值）
    - factor 非降（分红/拆股只会抬升或持平累计因子，下降即数据错误）
    - 单日因子跳变倍数 <= ``max_factor_jump``（防 10 倍错误数据混入）

    返回
    ----
    dict: ``{"ok": bool, "errors": [...], "warnings": [...], "n_rows": int}``
    ``errors`` 非空时 ok=False，调用方应拒绝使用该因子表。
    """
    errors: list[str] = []
    warnings: list[str] = []

    if not factors:
        return {"ok": True, "errors": [], "warnings": ["因子表为空"], "n_rows": 0}

    prev_date: str | None = None
    prev_factor: float | None = None
    for i, row in enumerate(factors):
        d = row.get("date")
        if not isinstance(d, str) or not _DATE_RE.match(d):
            errors.append(f"第 {i} 行 date 非法: {d!r}")
            continue
        if prev_date is not None and d <= prev_date:
            errors.append(f"第 {i} 行日期未严格升序: {d} <= {prev_date} (连续性破坏)")
        prev_date = d

        f = row.get("factor")
        if f is None:
            # 纯 dividend/split 事件行：拆分比例必须为正，分红不得为负
            split = row.get("split")
            if split is not None and float(split) <= 0:
                errors.append(f"第 {i} 行 split 非正: {split}")
            dividend = row.get("dividend")
            if dividend is not None and float(dividend) < 0:
                errors.append(f"第 {i} 行 dividend 为负: {dividend}")
            continue
        f = float(f)
        if f <= 0:
            errors.append(f"第 {i} 行 factor 非正: {f} (异常值)")
            continue
        if prev_factor is not None:
            if f < prev_factor:
                errors.append(f"第 {i} 行 factor 下降: {prev_factor} -> {f} (违反非降单调性)")
            elif f / prev_factor > max_factor_jump:
                warnings.append(
                    f"第 {i} 行 factor 单日跳变 {f / prev_factor:.2f}x "
                    f"超过阈值 {max_factor_jump}x (疑似异常数据)"
                )
        prev_factor = f

    return {"ok": not errors, "errors": errors, "warnings": warnings, "n_rows": len(factors)}


__all__ = [
    "build_adjusted_series",
    "catalog_browse",
    # V2.9.3
    "catalog_stats",
    "coverage_summary",
    "derive_cumulative_factors",
    "list_dates",
    "list_missing_dates",
    "list_symbols",
    # B3 复权与分红除权
    "load_adjust_factors",
    "validate_adjust_factors",
]
