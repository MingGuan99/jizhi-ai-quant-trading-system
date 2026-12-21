"""QMT daily-bars export payload (read-only, one-shot, py3.6).

Purpose
-------
Export 1d bars for the whole A-share market from Big QMT's embedded Python 3.6
runtime to a single JSON file on disk, so the investment-research platform can
ingest the bars without MiniQMT, without any message bus and without
starting/stopping any service. See the ops SPEC
``my_trader/docs/ops/`` (file name contains CN characters, dated 20261104) for
the operating procedure and the downstream lakehouse hand-off.

Contract
--------
* Pure ASCII source (the QMT strategy loader rejects non-ASCII-clean sources).
* Python 3.6 compatible, no third-party imports at module import time.
* Read-only: only ContextInfo.get_stock_list_in_sector / get_market_data_ex.
  No download calls, no message-bus calls, no trade/order APIs.
* One-shot: work happens on the first handlebar/adjust call; later calls return.
  Reload the strategy to run a second export.
* Streaming JSON writer: per market, per QMT_DUMP_BATCH symbols, flushed often,
  so a large export never builds one huge in-memory string.
* Per-batch exceptions are recorded and never abort the whole run.
* Soft budget ``QMT_DUMP_BUDGET_S``: stop starting new batches after that wall
  time and mark the run truncated instead of blocking the terminal thread.

Configuration (environment variables, all optional)
---------------------------------------------------
  QMT_DUMP_OUT_DIR   output directory, default ``D:\\temp\\qmt_daily_dump``
  QMT_DUMP_START     first bar date YYYYMMDD, default = END minus 30 days
  QMT_DUMP_END       last bar date YYYYMMDD, default = the current CN date
  QMT_DUMP_PERIOD    bar period, default ``1d``
  QMT_DUMP_BATCH     symbols per get_market_data_ex batch, default 500
  QMT_DUMP_BUDGET_S  soft wall-clock budget in seconds, default 450

Output
------
  <out_dir>/daily_<END>.json.part -> renamed to daily_<END>.json
  <out_dir>/done_<END>.txt        -> ASCII JSON summary
The data file layout is the ``qmt_daily_dump.v1`` schema::

  {"schema":"qmt_daily_dump.v1","period":"1d","start":"20260915",
   "end":"20261104","generated_at":"...","data":{"INDEX":{code:[rec,...]},
   "SH":{...},"SZ":{...},"BJ":{...},"OTHER":{...}}}

Each record keeps a "time" key plus every column the host returned
(open/high/low/close/preClose/volume/amount/suspendFlag/stime/...). Index codes
and newly listed codes are left as returned by the host; the downstream
converter decides how to map them and never fabricates metadata here.
"""

import contextlib
import datetime
import json
import math
import os
import time
import traceback

PAYLOAD_VERSION = "qmt_daily_dump.v1"

DEFAULT_OUT_DIR = "D:\\temp\\qmt_daily_dump"
DEFAULT_PERIOD = "1d"
DEFAULT_BATCH_SIZE = 500
DEFAULT_SOFT_BUDGET_S = 450.0
DEFAULT_WINDOW_DAYS = 30

ENV_OUT_DIR = "QMT_DUMP_OUT_DIR"
ENV_START = "QMT_DUMP_START"
ENV_END = "QMT_DUMP_END"
ENV_PERIOD = "QMT_DUMP_PERIOD"
ENV_BATCH = "QMT_DUMP_BATCH"
ENV_BUDGET_S = "QMT_DUMP_BUDGET_S"

# Fields that should stay JSON integers when the host returns them as float
# (pandas widens mixed rows to float64, which would turn 20261104 into
# 20261104.0).
INT_KEYS = ("stime", "time", "timetag", "timestamp", "suspendFlag", "volume")

# Sector names are kept as \\uXXXX escapes so the whole file stays pure ASCII.
# Names: Hu-Shen A shares / Hu-Shen-Jing A shares / A shares / Hu-Shen-Jing.
SECTORS = (
    "\u6caa\u6df1A\u80a1",
    "\u6caa\u6df1\u4eacA\u80a1",
    "A\u80a1",
    "\u6caa\u6df1\u4eac",
)

INDEX_CODES = (
    "000300.SH",
    "000001.SH",
    "000905.SH",
    "000016.SH",
    "000852.SH",
    "399001.SZ",
    "399006.SZ",
    "399005.SZ",
    "899050.BJ",
)

MARKET_ORDER = ("INDEX", "SH", "SZ", "BJ", "OTHER")

_G = {"done": False, "C": None}


def _log(msg):
    with contextlib.suppress(Exception):
        print("[daily-dump] {}".format(msg))


def _now_text():
    try:
        return time.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return ""


def _text_env(name):
    """Return a stripped environment string, or "" when unset/unusable."""
    try:
        value = os.environ.get(name)
    except Exception:
        return ""
    if value is None:
        return ""
    try:
        return str(value).strip()
    except Exception:
        return ""


def _int_env(name, default):
    text = _text_env(name)
    if not text:
        return default
    try:
        value = int(float(text))
    except Exception:
        return default
    if value <= 0:
        return default
    return value


def _float_env(name, default):
    text = _text_env(name)
    if not text:
        return default
    try:
        value = float(text)
    except Exception:
        return default
    if value <= 0.0 or value != value:
        return default
    return value


def _today_text():
    try:
        return time.strftime("%Y%m%d")
    except Exception:
        return "19700101"


def _window_start(end_text):
    """Default START = END minus DEFAULT_WINDOW_DAYS calendar days."""
    try:
        end_date = datetime.date(int(end_text[0:4]), int(end_text[4:6]), int(end_text[6:8]))
    except Exception:
        return end_text
    start_date = end_date - datetime.timedelta(days=DEFAULT_WINDOW_DAYS)
    return start_date.strftime("%Y%m%d")


def _resolve_config():
    out_dir = _text_env(ENV_OUT_DIR) or DEFAULT_OUT_DIR
    end_text = _text_env(ENV_END) or _today_text()
    start_text = _text_env(ENV_START) or _window_start(end_text)
    period = _text_env(ENV_PERIOD) or DEFAULT_PERIOD
    batch_size = _int_env(ENV_BATCH, DEFAULT_BATCH_SIZE)
    budget_s = _float_env(ENV_BUDGET_S, DEFAULT_SOFT_BUDGET_S)
    return {
        "out_dir": out_dir,
        "start": start_text,
        "end": end_text,
        "period": period,
        "batch_size": batch_size,
        "budget_s": budget_s,
        "out_name": "daily_{}.json".format(end_text),
        "done_name": "done_{}.txt".format(end_text),
    }


CONFIG = _resolve_config()
OUT_DIR = CONFIG["out_dir"]
START_TIME = CONFIG["start"]
END_TIME = CONFIG["end"]
PERIOD = CONFIG["period"]
BATCH_SIZE = CONFIG["batch_size"]
SOFT_BUDGET_S = CONFIG["budget_s"]
OUT_NAME = CONFIG["out_name"]
DONE_NAME = CONFIG["done_name"]


def _clean(value):
    """Convert a DataFrame cell to a JSON-safe Python value."""
    if value is None:
        return None
    if isinstance(value, bool):
        return bool(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        return value
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except Exception:
            try:
                return value.decode("latin-1")
            except Exception:
                return str(value)
    if isinstance(value, str):
        text = value
        # Recover numeric cells that arrive as text; keep non-numeric text as-is.
        try:
            number = float(text)
        except Exception:
            return text
        if number != number or number in (float("inf"), float("-inf")):
            return None
        if abs(number) < 1e15 and number.is_integer():
            return int(number)
        return number
    # numpy / pandas scalar types (duck-typed, no numpy import needed here).
    try:
        name = type(value).__name__
        if name.startswith("bool"):
            return bool(value)
        if name.startswith("int") or name.startswith("uint"):
            return int(value)
        if name.startswith("float"):
            number = float(value)
            if number != number or number in (float("inf"), float("-inf")):
                return None
            return number
    except Exception:
        pass
    try:
        number = float(value)
        if number != number or number in (float("inf"), float("-inf")):
            return None
        if abs(number) < 1e15 and number.is_integer():
            return int(number)
        return number
    except Exception:
        pass
    return str(value)


def _columns_of(frame):
    try:
        return [str(col) for col in list(getattr(frame, "columns", []))]
    except Exception:
        return []


def _frame_to_records(frame):
    """DataFrame-like -> list of dict records (time first, then every column)."""
    if frame is None:
        return []
    try:
        row_count = int(len(frame))
    except Exception:
        return []
    if row_count <= 0:
        return []
    columns = _columns_of(frame)
    if not columns:
        return []
    try:
        values = frame.values
    except Exception:
        values = None
    if values is None:
        rows = []
        try:
            rows = list(frame.itertuples(index=True))
        except Exception:
            return []
        records = []
        for row in rows:
            record = {}
            try:
                record["time"] = _clean(getattr(row, "Index", None))
            except Exception:
                record["time"] = None
            for col in columns:
                try:
                    record[col] = _clean(getattr(row, col, None))
                except Exception:
                    record[col] = None
            records.append(_normalize_record(record))
        return records

    try:
        index_values = list(frame.index)
    except Exception:
        index_values = []
    time_col = -1
    for candidate in ("stime", "time", "timetag", "timestamp"):
        if candidate in columns:
            time_col = columns.index(candidate)
            break
    records = []
    for row_index in range(row_count):
        record = {}
        time_value = None
        try:
            if time_col >= 0:
                time_value = _clean(values[row_index][time_col])
        except Exception:
            time_value = None
        if time_value is None and row_index < len(index_values):
            time_value = _clean(index_values[row_index])
        record["time"] = time_value
        for col_index, col in enumerate(columns):
            try:
                record[col] = _clean(values[row_index][col_index])
            except Exception:
                record[col] = None
        records.append(_normalize_record(record))
    return records


def _normalize_record(record):
    """Keep id/count fields integral: float 20261104.0 -> int 20261104."""
    for key in INT_KEYS:
        value = record.get(key)
        if (
            isinstance(value, float)
            and value == value
            and abs(value) < 9.0e15
            and value.is_integer()
        ):
            record[key] = int(value)
    return record


def _call_sector(C, name):
    """Return the stock list of a sector via ContextInfo or the injected global."""
    getter = getattr(C, "get_stock_list_in_sector", None)
    if callable(getter):
        return getter(name)
    try:
        host_globals = C.__dict__.get("_G") or {}
        getter = host_globals.get("get_stock_list_in_sector")
    except Exception:
        getter = None
    if getter is None:
        getter = globals().get("get_stock_list_in_sector")
    if callable(getter):
        return getter(name)
    raise RuntimeError("get_stock_list_in_sector unavailable")


def _market_of(code):
    text = str(code).upper()
    if text.endswith(".SH"):
        return "SH"
    if text.endswith(".SZ"):
        return "SZ"
    if text.endswith(".BJ"):
        return "BJ"
    return "OTHER"


def _collect_symbols(C, stats):
    symbols = []
    seen = set()
    for name in SECTORS:
        try:
            items = _call_sector(C, name)
        except Exception as exc:
            stats["errors"].append("sector {} failed: {}".format(name, exc))
            _log("sector unavailable: {} ({})".format(name, exc))
            continue
        if not items:
            stats["errors"].append("sector {} empty".format(name))
            _log("sector empty: {}".format(name))
            continue
        count = 0
        for raw in list(items):
            code = str(raw).strip().upper()
            if not code or code in seen:
                continue
            seen.add(code)
            symbols.append(code)
            count += 1
        stats["sectors"].append({"name": name, "new_codes": count})
        _log("sector {} -> {} new codes".format(name, count))
    for code in INDEX_CODES:
        if code not in seen:
            seen.add(code)
            symbols.append(code)
    return symbols


def _group_symbols(symbols):
    groups = {}
    for market in MARKET_ORDER:
        groups[market] = []
    for code in symbols:
        groups[_market_of(code)].append(code)
    for market in MARKET_ORDER:
        if not groups[market]:
            groups.pop(market)
    return groups


def _write_done(stats, files, out_dir):
    payload = {
        "schema": PAYLOAD_VERSION,
        "generated_at": _now_text(),
        "period": PERIOD,
        "start_time": START_TIME,
        "end_time": END_TIME,
        "batch_size": BATCH_SIZE,
        "soft_budget_s": SOFT_BUDGET_S,
        "stocks_count": stats.get("stocks_count", 0),
        "bars_count": stats.get("bars_count", 0),
        "codes_with_bars": stats.get("codes_with_bars", 0),
        "market_counts": stats.get("market_counts", {}),
        "sectors": stats.get("sectors", []),
        "errors": stats.get("errors", [])[:200],
        "error_count": len(stats.get("errors", [])),
        "elapsed_s": round(stats.get("elapsed_s", 0.0), 3),
        "truncated": bool(stats.get("truncated", False)),
        "out_dir": out_dir,
        "files": list(files),
    }
    path = os.path.join(out_dir, DONE_NAME)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=True, indent=1, sort_keys=True)
    return path


def _write_markets(writer, C, groups, stats, started):
    """Stream market -> code -> records JSON into the open output file."""
    writer.write('{"schema":"' + PAYLOAD_VERSION + '"')
    writer.write(',"period":"' + PERIOD + '"')
    writer.write(',"start":"' + START_TIME + '"')
    writer.write(',"end":"' + END_TIME + '"')
    writer.write(',"generated_at":"' + _now_text() + '"')
    writer.write(',"data":{')
    first_market = True
    for market in MARKET_ORDER:
        batch_list = groups.get(market) or []
        if not batch_list:
            continue
        writer.write(("" if first_market else ",") + json.dumps(market) + ":{")
        first_market = False
        stats["market_counts"][market] = len(batch_list)
        first_code = True
        total_batches = (len(batch_list) + BATCH_SIZE - 1) // BATCH_SIZE
        for batch_index in range(total_batches):
            if time.time() - started > SOFT_BUDGET_S:
                stats["truncated"] = True
                stats["errors"].append("soft budget reached, remaining batches skipped")
                _log("soft budget reached, truncated")
                break
            start_at = batch_index * BATCH_SIZE
            batch = batch_list[start_at : start_at + BATCH_SIZE]
            _log(
                "{} batch {}/{} codes={}".format(market, batch_index + 1, total_batches, len(batch))
            )
            frames = {}
            try:
                frames = C.get_market_data_ex(
                    [], batch, PERIOD, START_TIME, END_TIME, -1, "none", False
                )
            except Exception as exc:
                stats["errors"].append(
                    "market {} batch {} failed: {}: {}".format(
                        market, batch_index, type(exc).__name__, exc
                    )
                )
                _log("batch failed: {}".format(exc))
                continue
            if not isinstance(frames, dict):
                stats["errors"].append(
                    "market {} batch {} returned {}".format(
                        market, batch_index, type(frames).__name__
                    )
                )
                continue
            for code in batch:
                frame = frames.get(code)
                try:
                    records = _frame_to_records(frame)
                except Exception as exc:
                    stats["errors"].append("{} convert failed: {}".format(code, exc))
                    continue
                if not records:
                    continue
                try:
                    encoded = json.dumps(records, ensure_ascii=True, allow_nan=False)
                except Exception as exc:
                    stats["errors"].append("{} encode failed: {}".format(code, exc))
                    continue
                writer.write(
                    ("" if first_code else ",")
                    + json.dumps(code, ensure_ascii=True)
                    + ":"
                    + encoded
                )
                first_code = False
                stats["bars_count"] += len(records)
                stats["codes_with_bars"] += 1
            writer.flush()
        writer.write("}")
    writer.write("}}")
    writer.flush()


def _run_once(C):
    if _G["done"]:
        return
    _G["done"] = True
    started = time.time()
    stats = {
        "errors": [],
        "sectors": [],
        "stocks_count": 0,
        "bars_count": 0,
        "codes_with_bars": 0,
        "market_counts": {},
        "truncated": False,
    }
    _log(
        "start v{} {}..{} period={} batch={} budget={}s".format(
            PAYLOAD_VERSION, START_TIME, END_TIME, PERIOD, BATCH_SIZE, SOFT_BUDGET_S
        )
    )
    try:
        os.makedirs(OUT_DIR, exist_ok=True)
    except Exception as exc:
        _log("cannot create out dir: {}".format(exc))
        return

    data_path = os.path.join(OUT_DIR, OUT_NAME)
    part_path = data_path + ".part"
    done_written = []
    writer = None
    try:
        symbols = _collect_symbols(C, stats)
        stats["stocks_count"] = len(symbols)
        groups = _group_symbols(symbols)
        _log(
            "symbols={} groups={}".format(
                len(symbols),
                ",".join("{}:{}".format(k, len(groups[k])) for k in MARKET_ORDER if k in groups),
            )
        )
        with open(part_path, "w", encoding="utf-8") as writer:
            _write_markets(writer, C, groups, stats, started)
        with contextlib.suppress(OSError):
            os.remove(data_path)
        os.replace(part_path, data_path)
        done_written.append(data_path)
        stats["elapsed_s"] = time.time() - started
        done_path = _write_done(stats, done_written, OUT_DIR)
        _log(
            "done stocks={} codes_with_bars={} bars={} elapsed={:.1f}s".format(
                stats["stocks_count"],
                stats["codes_with_bars"],
                stats["bars_count"],
                stats["elapsed_s"],
            )
        )
        _log("data={} summary={}".format(data_path, done_path))
    except Exception as exc:
        stats["errors"].append("fatal: {}: {}".format(type(exc).__name__, exc))
        _log("fatal error: {}".format(exc))
        _log(traceback.format_exc())
        stats["elapsed_s"] = time.time() - started
        with contextlib.suppress(Exception):
            _write_done(stats, done_written, OUT_DIR)


def init(C):
    """QMT strategy entry: record the host context only."""
    _G["C"] = C
    _log("init v{} out_dir={} window={}..{}".format(PAYLOAD_VERSION, OUT_DIR, START_TIME, END_TIME))


def handlebar(C):
    """One-shot worker: full export on the first bar callback."""
    if C is not None:
        _G["C"] = C
    _run_once(C)


def adjust(C):
    """Alias entry used by some QMT strategy modes."""
    handlebar(C)
