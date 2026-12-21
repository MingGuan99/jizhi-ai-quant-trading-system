"""BigQMT broker-edition data permission probe (read-only).

SPEC: BQMT-DATA-PERM-PROBE-20261103 (see repo docs, data-permission probe)

Runs INSIDE the BigQMT embedded python 3.6 as a normal strategy file:
init(C) records context, first handlebar(C) runs all probes once, writes a
JSON receipt to D:/temp/bigqmt_perm_probe/ and prints a summary. Later bars
return immediately (single-threaded host, must not hog the pump thread).

Constraints honored:
- python 3.6 syntax only, pure ASCII source (2026-11-03 field evidence: a
  non-clean-encoded strategy file makes QMT fail with utf-8 SyntaxError).
- read-only: no order/cancel/trade callbacks, no redis, no gate writes.
- the only datadir side effect: download_history_data for ONE stock over ONE
  week for vip/research period probes (KB-scale).

Chinese literals are written as \\uXXXX escapes to keep source ASCII clean.
"""

import datetime
import json
import os
import time
import traceback
import contextlib

PROBE_VERSION = "1.0"
OUT_DIR = r"D:\temp\bigqmt_perm_probe"
SAMPLE_CODE = "000001.SZ"
LHB_CODE = "000002.SZ"
D_START = "20261026"
D_END = "20261103"
LHB_START = "20261020"
FIN_START = "20240101"
SECTOR_A = "\u6caa\u6df1A\u80a1"  # "quan-shen A shares" board name

_G = {"done": False}


def _log(msg):
    with contextlib.suppress(Exception):
        print("[perm-probe] {}".format(msg))


def _sample(value, depth=0):
    """Recursively truncate any payload into a small JSON-safe sample."""
    try:
        if value is None or isinstance(value, (bool, int, float, str)):
            if isinstance(value, str) and len(value) > 200:
                return value[:200] + "...<trunc>"
            return value
        if depth >= 3:
            return "<depth-cap:{}>".format(type(value).__name__)
        if isinstance(value, (list, tuple)):
            return [_sample(v, depth + 1) for v in list(value)[:2]] + (
                ["<%d more>" % (len(value) - 2)] if len(value) > 2 else []
            )
        if isinstance(value, dict):
            out = {}
            for i, k in enumerate(list(value.keys())[:4]):
                if i >= 4:
                    break
                out[str(k)[:48]] = _sample(value[k], depth + 1)
            if len(value) > 4:
                out["<more-keys>"] = len(value) - 4
            return out
        name = type(value).__name__
        if hasattr(value, "shape"):  # pandas DataFrame / ndarray
            try:
                return {"__type__": name, "shape": list(value.shape)}
            except Exception:
                return {"__type__": name}
        if hasattr(value, "head"):  # DataFrame-ish without shape
            try:
                return {"__type__": name, "head": _sample(value.head(2), depth + 1)}
            except Exception:
                return {"__type__": name}
        return {"__type__": name, "__repr__": repr(value)[:120]}
    except Exception:
        return "<unserializable>"


def _rows(value):
    """Best-effort row count for common return shapes."""
    try:
        if value is None:
            return 0
        if isinstance(value, dict):
            for v in value.values():
                if hasattr(v, "shape"):
                    return int(v.shape[0])
            return len(value)
        if hasattr(value, "shape"):
            return int(value.shape[0])
        if isinstance(value, (list, tuple)):
            return len(value)
        return 1
    except Exception:
        return -1


def _gfn(name):
    """Find a QMT-injected global function: builtins, then module globals."""
    try:
        import builtins as _b

        f = getattr(_b, name, None)
        if callable(f):
            return f
    except Exception:
        pass
    f = _G.get(name)
    if callable(f):
        return f
    try:
        f = globals().get(name)
        if callable(f):
            return f
    except Exception:
        pass
    return None


def _run(name, api, variants):
    """Run probe variants in order; first non-error wins, errors recorded."""
    rec = {
        "item": name,
        "api": api,
        "status": "error",
        "rows": 0,
        "sample": None,
        "error": None,
        "duration_ms": 0,
        "variant_used": None,
    }
    errors = []
    for idx, fn in enumerate(variants):
        t0 = time.time()
        try:
            value = fn()
            rec["duration_ms"] = int((time.time() - t0) * 1000)
            rec["status"] = "ok" if _rows(value) > 0 else "empty"
            rec["rows"] = _rows(value)
            rec["sample"] = _sample(value)
            rec["variant_used"] = idx
            rec["error"] = errors if errors else None
            _log(
                "%-22s %-9s rows=%-6d v%d %dms"
                % (name, rec["status"], rec["rows"], idx, rec["duration_ms"])
            )
            return rec
        except Exception:
            err = traceback.format_exc()
            errors.append("variant%d: %s" % (idx, err[-600:]))
            rec["duration_ms"] = int((time.time() - t0) * 1000)
    rec["error"] = errors
    _log("%-22s ERROR v0..%d (see receipt)" % (name, len(variants) - 1))
    return rec


# ---------------------------------------------------------------- namespace scan


def _namespace_scan(C):
    """Snapshot the full API surface: dir(ContextInfo) + injected builtins."""
    rec = {
        "item": "namespace_scan",
        "api": "dir(C)/builtins",
        "status": "error",
        "rows": 0,
        "sample": None,
        "error": None,
        "duration_ms": 0,
        "variant_used": None,
    }
    t0 = time.time()
    try:
        ctx_names = sorted(n for n in dir(C) if not n.startswith("__"))
        injected = []
        try:
            import builtins as _b

            for n in dir(_b):
                if n.startswith("_"):
                    continue
                v = getattr(_b, n, None)
                if callable(v) and not isinstance(v, type):
                    injected.append(n)
        except Exception:
            injected.append("<builtins-scan-failed: {}>".format(traceback.format_exc()[-200:]))
        ours = sorted(n for n in globals() if not n.startswith("_") and callable(globals()[n]))
        rec["status"] = "ok"
        rec["rows"] = len(ctx_names)
        rec["sample"] = {
            "contextinfo_attrs": ctx_names,
            "builtins_callable_nonsystem_guess": sorted(set(injected)),
            "strategy_module_callables": ours,
        }
        rec["duration_ms"] = int((time.time() - t0) * 1000)
        _log(
            "namespace_scan          ok        ctx_attrs=%d builtins=%d"
            % (len(ctx_names), len(injected))
        )
    except Exception:
        rec["error"] = [traceback.format_exc()[-600:]]
        _log("namespace_scan          ERROR")
    return rec


# ---------------------------------------------------------------- probe builders


def _p_basic(C):
    code = SAMPLE_CODE
    return [
        _run(
            "daily_kline_local",
            "C.get_market_data_ex(1d)",
            [
                lambda: C.get_market_data_ex(
                    ["close", "volume"],
                    [code],
                    period="1d",
                    start_time=D_START,
                    end_time=D_END,
                    count=-1,
                    dividend_type="none",
                    subscribe=False,
                ),
                lambda: C.get_market_data_ex([], [code], period="1d", count=10),
            ],
        ),
        _run(
            "full_tick",
            "C.get_full_tick",
            [
                lambda: C.get_full_tick([code]),
            ],
        ),
        _run(
            "instrument_detail",
            "C.get_instrument_detail",
            [
                lambda: C.get_instrument_detail(code),
            ],
        ),
    ]


def _p_finance(C):
    code = SAMPLE_CODE
    fin_fields = ["m_timetag", "m_anntime", "tot_assets", "cap_stk"]
    return [
        _run(
            "financial_list",
            "C.get_financial_data(list)",
            [
                lambda: C.get_financial_data(fin_fields, [code], FIN_START, D_END, "report_time"),
                lambda: C.get_financial_data(fin_fields, [code], FIN_START, D_END),
            ],
        ),
        _run(
            "financial_single",
            "C.get_financial_data(single)",
            [
                lambda: C.get_financial_data(
                    "Balance", "tot_assets", "SZ", "000001", "report_time", getattr(C, "barpos", -1)
                ),
            ],
        ),
        _run(
            "raw_financial",
            "C.get_raw_financial_data",
            [
                lambda: C.get_raw_financial_data([code], FIN_START, D_END, "report_time"),
                lambda: C.get_raw_financial_data(
                    fin_fields, [code], FIN_START, D_END, "report_time"
                ),
            ],
        ),
        _run(
            "last_volume",
            "C.get_last_volume",
            [
                lambda: C.get_last_volume(code),
            ],
        ),
        _run(
            "total_share",
            "C.get_total_share",
            [
                lambda: C.get_total_share(code),
            ],
        ),
        _run(
            "turnover_rate",
            "C.get_turnover_rate",
            [
                lambda: C.get_turnover_rate(code),
            ],
        ),
    ]


def _p_lhb(C):
    return [
        _run(
            "longhubang",
            "C.get_longhubang",
            [
                lambda: C.get_longhubang([LHB_CODE], LHB_START, D_END),
                lambda: C.get_longhubang([LHB_CODE], LHB_START, D_END, True),
            ],
        ),
    ]


def _p_north(C):
    code = SAMPLE_CODE
    return [
        _run(
            "north_finance",
            "C.get_north_finance_change",
            [
                lambda: C.get_north_finance_change("1d", LHB_START, D_END),
                lambda: C.get_north_finance_change("northfinancechange1d", LHB_START, D_END),
            ],
        ),
        _run(
            "hkt_details",
            "C.get_hkt_details",
            [
                lambda: C.get_hkt_details(code, "1d", LHB_START, D_END),
                lambda: C.get_hkt_details(code),
            ],
        ),
        _run(
            "hkt_statistics",
            "C.get_hkt_statistics",
            [
                lambda: C.get_hkt_statistics(code, "1d", LHB_START, D_END),
                lambda: C.get_hkt_statistics(code),
            ],
        ),
    ]


def _p_period(C, item, period, code=SAMPLE_CODE, start=D_START):
    """download_history_data + get_market_data_ex(period=...) two-step probe."""
    rec = {
        "item": item,
        "api": "download+get({})".format(period),
        "status": "error",
        "rows": 0,
        "sample": None,
        "error": None,
        "duration_ms": 0,
        "variant_used": None,
    }
    t0 = time.time()
    dl_err = None
    try:
        dl = _gfn("download_history_data")
        if dl is None:
            raise RuntimeError("download_history_data not injected")
        dl(code, period, start, D_END)
    except Exception:
        dl_err = traceback.format_exc()[-400:]
    get_err = None
    get_variants = (
        lambda: C.get_market_data_ex(
            [],
            [code],
            period=period,
            start_time=start,
            end_time=D_END,
            count=-1,
            dividend_type="none",
            subscribe=False,
        ),
        lambda: C.get_market_data_ex([], [code], period, start, D_END, -1, "none", False),
        lambda: C.get_market_data_ex([], [code], period=period, count=20),
    )
    value = None
    for vi, vf in enumerate(get_variants):
        try:
            value = vf()
            rec["variant_used"] = vi
            break
        except Exception:
            get_err = traceback.format_exc()[-400:]
    if value is not None or rec["variant_used"] is not None:
        rec["duration_ms"] = int((time.time() - t0) * 1000)
        rec["rows"] = _rows(value) if value is not None else 0
        rec["status"] = "ok" if rec["rows"] > 0 else ("need_download" if dl_err else "empty")
        rec["sample"] = _sample(value) if value is not None else None
        rec["error"] = {"download": dl_err, "get": None} if dl_err else None
        _log(
            "%-22s %-12s rows=%-6d %dms%s"
            % (item, rec["status"], rec["rows"], rec["duration_ms"], " (dl_err)" if dl_err else "")
        )
    else:
        rec["duration_ms"] = int((time.time() - t0) * 1000)
        rec["status"] = "error"
        rec["error"] = {"download": dl_err, "get": get_err}
        _log("%-22s ERROR (see receipt)" % item)
    return rec


def _p_misc(C):
    out = [
        _run(
            "st_history",
            "C.get_his_st_data",
            [
                lambda: C.get_his_st_data(SAMPLE_CODE),
            ],
        ),
        _run(
            "etf_info",
            "get_etf_info()",
            [
                lambda: _gfn("get_etf_info")(),
            ],
        ),
        _run(
            "sector_stocks",
            "get_stock_list_in_sector",
            [
                lambda: _gfn("get_stock_list_in_sector")(SECTOR_A),
            ],
        ),
    ]
    out.append(_p_period(C, "north_period", "northfinancechange1d", "FFFFFF.SGT", LHB_START))
    return out


def _p_featured(C):
    return [
        _p_period(C, "stoppricedata", "stoppricedata"),
        _p_period(C, "snapshotindex", "snapshotindex"),
        _p_period(C, "limitupperformance", "limitupperformance"),
        _p_period(C, "announcement", "announcement"),
        _p_period(C, "interactiveqa", "interactiveqa"),
        _p_period(C, "transactioncount1d", "transactioncount1d"),
    ]


# ---------------------------------------------------------------- strategy entry


def init(C):
    _log(
        "init version={} stockcode={} period={}".format(
            PROBE_VERSION, getattr(C, "stockcode", "?"), getattr(C, "period", "?")
        )
    )


def handlebar(C):
    if _G["done"]:
        return
    _G["done"] = True
    t0 = time.time()
    receipt = {
        "probe_version": PROBE_VERSION,
        "started_at": datetime.datetime.now().astimezone().isoformat(),
        "context": {
            "python": "unknown",
            "stockcode": str(getattr(C, "stockcode", "")),
            "period": str(getattr(C, "period", "")),
            "barpos": str(getattr(C, "barpos", "")),
            "timetag": str(getattr(C, "timetag", "")),
        },
        "params": {
            "sample_code": SAMPLE_CODE,
            "lhb_code": LHB_CODE,
            "range": [D_START, D_END],
            "lhb_range": [LHB_START, D_END],
        },
        "results": [],
    }
    try:
        import sys

        receipt["context"]["python"] = sys.version
    except Exception:
        pass

    _log("probe start (one-shot on first bar)")
    results = receipt["results"]
    results.append(_namespace_scan(C))
    for group in (_p_basic, _p_finance, _p_lhb, _p_north, _p_featured, _p_misc):
        try:
            results.extend(group(C))
        except Exception:
            results.append(
                {
                    "item": "group_{}".format(getattr(group, "__name__", "?")),
                    "api": None,
                    "status": "error",
                    "rows": 0,
                    "sample": None,
                    "duration_ms": 0,
                    "variant_used": None,
                    "error": [traceback.format_exc()[-600:]],
                }
            )

    receipt["finished_at"] = datetime.datetime.now().astimezone().isoformat()
    receipt["total_ms"] = int((time.time() - t0) * 1000)
    ok = sum(1 for r in results if r["status"] == "ok")
    empty = sum(1 for r in results if r["status"] in ("empty", "need_download"))
    err = sum(1 for r in results if r["status"] == "error")
    receipt["summary"] = {"ok": ok, "empty_or_need_dl": empty, "error": err, "total": len(results)}

    try:
        os.makedirs(OUT_DIR, exist_ok=True)
        path = os.path.join(
            OUT_DIR,
            "result_{}.json".format(datetime.datetime.now().astimezone().strftime("%Y%m%d_%H%M%S")),
        )
        with open(path, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=True, indent=1, default=str)
        _G["result_path"] = path
        _log("receipt saved: {}".format(path))
    except Exception:
        _log("receipt save FAILED: {}".format(traceback.format_exc()[-300:]))
    _log(
        "done ok=%d empty=%d error=%d total=%d in %dms"
        % (ok, empty, err, len(results), receipt["total_ms"])
    )
