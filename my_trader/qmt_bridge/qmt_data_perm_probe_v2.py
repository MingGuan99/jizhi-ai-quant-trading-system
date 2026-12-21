"""BigQMT data permission probe v2 (incremental, read-only).

SPEC: BQMT-DATA-PERM-PROBE-20261103. Fixes v1 signature errors using exact
signatures read from <QMT>/python/_PyContextInfo.py (2026-11-03 field read),
adds newly-discovered APIs absent from official docs. No downloads, no
orders, runs once on first bar then idles. Pure ASCII source, py3.6 only.
"""

import datetime
import json
import os
import time
import traceback
import contextlib

PROBE_VERSION = "2.0"
OUT_DIR = r"D:\temp\bigqmt_perm_probe"
CODE = "000001.SZ"
ETF = "510300.SH"
D_SHORT_S = "20261020"
D_SHORT_E = "20261103"
FIN_S = "20250101"
LHB_S = "20260601"
LHB_CODES = ["000002.SZ", "300059.SZ", "600030.SH", "601127.SZ", "300750.SZ"]

_G = {"done": False}


def _log(msg):
    with contextlib.suppress(Exception):
        print("[perm-probe2] {}".format(msg))


def _sample(value, depth=0):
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
            for k in list(value.keys())[:4]:
                out[str(k)[:48]] = _sample(value[k], depth + 1)
            if len(value) > 4:
                out["<more-keys>"] = len(value) - 4
            return out
        name = type(value).__name__
        if hasattr(value, "shape"):
            try:
                return {"__type__": name, "shape": list(value.shape)}
            except Exception:
                return {"__type__": name}
        if hasattr(value, "columns"):
            try:
                return {"__type__": name, "columns": [str(c) for c in list(value.columns)[:12]]}
            except Exception:
                return {"__type__": name}
        return {"__type__": name, "__repr__": repr(value)[:120]}
    except Exception:
        return "<unserializable>"


def _rows(value):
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
    f = globals().get(name)
    if callable(f):
        return f
    try:
        import builtins as _b

        f = getattr(_b, name, None)
        if callable(f):
            return f
    except Exception:
        pass
    return None


def _run(name, api, variants):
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
            errors.append("v%d: %s" % (idx, traceback.format_exc()[-500:]))
            rec["duration_ms"] = int((time.time() - t0) * 1000)
    rec["error"] = errors
    _log("%-22s ERROR v0..%d" % (name, len(variants) - 1))
    return rec


def _probes(C):
    return [
        # --- v1 signature fixes (exact signatures from _PyContextInfo.py) ---
        _run(
            "longhubang_multi",
            "C.get_longhubang(5codes)",
            [
                lambda: C.get_longhubang(LHB_CODES, LHB_S, D_SHORT_E),
            ],
        ),
        _run(
            "north_finance_1d",
            "C.get_north_finance_change(1d)",
            [
                lambda: C.get_north_finance_change("1d"),
                lambda: C.get_north_finance_change("1m"),
            ],
        ),
        _run(
            "turnover_rate_v2",
            "C.get_turnover_rate(s,s,e)",
            [
                lambda: C.get_turnover_rate(CODE, D_SHORT_S, D_SHORT_E),
                lambda: C.get_turnover_rate([CODE], D_SHORT_S, D_SHORT_E),
            ],
        ),
        _run(
            "etf_info_v2",
            "get_etf_info(code)",
            [
                lambda: _gfn("get_etf_info")(ETF),
            ],
        ),
        # --- newly discovered APIs (not in official data dict) ---
        _run(
            "holder_num",
            "C.get_holder_num",
            [
                lambda: C.get_holder_num([CODE], FIN_S, D_SHORT_E, "report_time"),
                lambda: C.get_holder_num([CODE], FIN_S, D_SHORT_E),
            ],
        ),
        _run(
            "top10_holder",
            "C.get_top10_share_holder(holder)",
            [
                lambda: C.get_top10_share_holder([CODE], "holder", FIN_S, D_SHORT_E, "report_time"),
            ],
        ),
        _run(
            "top10_flow_holder",
            "C.get_top10_share_holder(flow)",
            [
                lambda: C.get_top10_share_holder(
                    [CODE], "flow_holder", FIN_S, D_SHORT_E, "report_time"
                ),
            ],
        ),
        _run(
            "factor_data",
            "C.get_factor_data",
            [
                lambda: C.get_factor_data(["pe_ttm"], [CODE], FIN_S, D_SHORT_E),
                lambda: C.get_factor_data([], [CODE], D_SHORT_S, D_SHORT_E),
                lambda: C.get_factor_data(
                    ["pe_ttm", "pb_lf", "turnover"], [CODE], FIN_S, D_SHORT_E
                ),
            ],
        ),
        _run(
            "risk_free_rate",
            "C.get_risk_free_rate",
            [
                lambda: C.get_risk_free_rate("10y"),
                lambda: C.get_risk_free_rate("1"),
            ],
        ),
        _run(
            "get_finance_legacy",
            "C.get_finance",
            [
                lambda: C.get_finance(CODE),
            ],
        ),
        _run(
            "float_caps",
            "C.get_float_caps",
            [
                lambda: C.get_float_caps(CODE),
            ],
        ),
        _run(
            "caps_small",
            "C.get_smallcap",
            [
                lambda: C.get_smallcap(),
            ],
        ),
        _run(
            "caps_mid",
            "C.get_midcap",
            [
                lambda: C.get_midcap(),
            ],
        ),
        _run(
            "caps_large",
            "C.get_largecap",
            [
                lambda: C.get_largecap(),
            ],
        ),
        _run(
            "turn_over_rate_old",
            "C.get_turn_over_rate",
            [
                lambda: C.get_turn_over_rate(CODE),
            ],
        ),
        # --- v1 empty-item retries with tuned args ---
        _run(
            "financial_list_v2",
            "C.get_financial_data(list)",
            [
                lambda: C.get_financial_data(
                    ["tot_assets"], [CODE], FIN_S, D_SHORT_E, "report_time"
                ),
                lambda: C.get_financial_data(
                    ["tot_assets", "tot_liab", "cap_stk"], [CODE], FIN_S, D_SHORT_E, "report_time"
                ),
            ],
        ),
        _run(
            "raw_financial_v2",
            "C.get_raw_financial_data",
            [
                lambda: C.get_raw_financial_data(
                    ["tot_assets"], [CODE], FIN_S, D_SHORT_E, "report_time", "dict"
                ),
                lambda: C.get_raw_financial_data(
                    ["tot_assets"], [CODE], FIN_S, D_SHORT_E, "report_time", "df"
                ),
            ],
        ),
        _run(
            "st_history_v2",
            "C.get_his_st_data",
            [
                lambda: C.get_his_st_data(CODE),
                lambda: C.get_his_st_data([CODE]),
            ],
        ),
        _run(
            "hkt_details_v2",
            "C.get_hkt_details(code)",
            [
                lambda: C.get_hkt_details(CODE),
            ],
        ),
        _run(
            "transactioncount_v2",
            "get(transactioncount1d)",
            [
                lambda: C.get_market_data_ex(
                    [],
                    [CODE],
                    period="transactioncount1d",
                    start_time=D_SHORT_S,
                    end_time=D_SHORT_E,
                    count=-1,
                    dividend_type="none",
                    subscribe=False,
                ),
            ],
        ),
    ]


def init(C):
    _log("init v2 stockcode={}".format(getattr(C, "stockcode", "?")))


def handlebar(C):
    if _G["done"]:
        return
    _G["done"] = True
    t0 = time.time()
    receipt = {
        "probe_version": PROBE_VERSION,
        "started_at": datetime.datetime.now().astimezone().isoformat(),
        "results": [],
    }
    for p in _probes(C):
        try:
            receipt["results"].append(p)
        except Exception:
            receipt["results"].append(
                {
                    "item": "<builder-error>",
                    "status": "error",
                    "error": [traceback.format_exc()[-400:]],
                }
            )
    receipt["finished_at"] = datetime.datetime.now().astimezone().isoformat()
    receipt["total_ms"] = int((time.time() - t0) * 1000)
    ok = sum(1 for r in receipt["results"] if r["status"] == "ok")
    empty = sum(1 for r in receipt["results"] if r["status"] in ("empty", "need_download"))
    err = sum(1 for r in receipt["results"] if r["status"] == "error")
    receipt["summary"] = {"ok": ok, "empty": empty, "error": err, "total": len(receipt["results"])}
    try:
        os.makedirs(OUT_DIR, exist_ok=True)
        path = os.path.join(
            OUT_DIR,
            "result_v2_{}.json".format(
                datetime.datetime.now().astimezone().strftime("%Y%m%d_%H%M%S")
            ),
        )
        with open(path, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=True, indent=1, default=str)
        _log("receipt saved: {}".format(path))
    except Exception:
        _log("receipt save FAILED: {}".format(traceback.format_exc()[-300:]))
    _log("done ok=%d empty=%d error=%d in %dms" % (ok, empty, err, receipt["total_ms"]))
