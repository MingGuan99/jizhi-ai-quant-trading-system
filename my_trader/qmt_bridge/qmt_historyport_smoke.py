"""HistoryPort HP-2 real-machine smoke probe (read-only, no redis).

SPEC: BQMT-HISTORYPORT-20261103 (see repo docs, HP-2 gate)
HP-2 gate: verify the five new bridge data methods on the real BigQMT embedded
python 3.6 runtime, WITHOUT touching the in-flight BIGQMT_BRIDGE deployment
and WITHOUT redis. Loads the candidate bridge payload by explicit file path
(bigqmt_stream_bridge_py36_hp.py - a renamed copy of the PR1 bridge), pins
bridge.context = ContextInfo, then calls dispatch_data directly for each new
method and writes a JSON receipt to D:/temp/bigqmt_perm_probe/.

The receipt alone cannot pass the intel ``historyport_evidence`` gate: that
gate requires one capability evidence JSON per capability (``capability`` +
``status`` declared in the file, plus path/sha256 referenced by the pack).
This probe therefore also folds its own receipt into
``historyport_evidence_<capability>_<ts>.json`` documents and writes a
``historyport_evidence_manifest_<ts>.json`` mapping capability -> {path, sha256}
so the pack producer can reference them without re-deriving anything.

Pure ASCII source, py3.6 only, one-shot on first handlebar.
"""

import contextlib
import datetime
import hashlib
import importlib.util
import json
import os
import re
import time
import traceback

SMOKE_VERSION = "1.3"
RECEIPT_SCHEMA_VERSION = "bigqmt-historyport-smoke-receipt.v2"
EVIDENCE_SCHEMA_VERSION = "bigqmt-historyport-capability-evidence.v1"
MANIFEST_SCHEMA_VERSION = "bigqmt-historyport-evidence-manifest.v1"
_SHA1_RE = re.compile(r"^[0-9a-fA-F]{40}$")
OUT_DIR = r"D:\temp\bigqmt_perm_probe"
# QMT strategy code is exec'd without __file__ (2026-11-04 field evidence:
# NameError at load). Resolve the candidate bridge by explicit deploy dir,
# overridable via env for non-standard installs. Path kept as \\uXXXX escapes
# so the whole source stays pure ASCII (QMT load-time encoding guard).
_BRIDGE_DIR_DEFAULT = (
    "D:\\\u8fc5\u6295\u6781\u901f\u7b56\u7565\u4ea4\u6613\u7cfb\u7edf"
    "\u4ea4\u6613\u7ec8\u7aef \u534e\u946b\u8bc1\u5238QMT\u5b9e\u76d8\\python"
)
_BRIDGE_DIR = os.environ.get("BIGQMT_HP_BRIDGE_DIR") or _BRIDGE_DIR_DEFAULT
BRIDGE_CANDIDATE = os.path.join(_BRIDGE_DIR, "bigqmt_stream_bridge_py36_hp.py")
CODE = "000001.SZ"
LHB_CODES = ["000002.SZ", "300059.SZ"]
D_START = "20261026"
D_END = "20261103"
LHB_START = "20260901"

_G = {"done": False}

# (capability, bridge method, payload) triples: capability names must stay
# identical to intel historyport_evidence.DATASET_CAPABILITIES and
# providers/bigqmt.BIGQMT_HISTORY_CAPABILITIES; data.holder is proven by the
# holder_num/top10_holder pair and is not registered as a pack dataset yet.
_CASES = (
    (
        "data.longhubang",
        "longhubang",
        {
            "stock_codes": LHB_CODES,
            "start_time": LHB_START,
            "end_time": D_END,
            "max_rows": 20,
        },
    ),
    (
        "data.period_query",
        "period_query",
        {
            "stock_code": CODE,
            "period": "limitupperformance",
            "start_time": D_START,
            "end_time": D_END,
            "download": True,
            "max_rows": 20,
        },
    ),
    (
        "data.period_query",
        "period_query",
        {
            "stock_code": CODE,
            "period": "announcement",
            "start_time": D_START,
            "end_time": D_END,
            "max_rows": 20,
        },
    ),
    ("data.north_finance", "north_finance", {"period": "1d", "max_rows": 20}),
    (
        "data.history_data",
        "history_data",
        {
            "codes": [CODE],
            "period": "1d",
            "start_time": D_START,
            "end_time": D_END,
            "max_rows": 20,
        },
    ),
    (
        "data.holder",
        "holder_num",
        {
            "stock_codes": [CODE],
            "start_time": "20250101",
            "end_time": D_END,
            "max_rows": 20,
        },
    ),
    (
        "data.holder",
        "top10_holder",
        {
            "stock_codes": [CODE],
            "data_name": "holder",
            "start_time": "20250101",
            "end_time": D_END,
            "max_rows": 20,
        },
    ),
)

_REQUIRED_CAPABILITIES = tuple(sorted(set(case[0] for case in _CASES)))


def _log(msg):
    with contextlib.suppress(Exception):
        print("[hp2-smoke] {}".format(msg))


def _smoke_one(bridge, method, payload, capability):
    t0 = time.time()
    try:
        resp = bridge.dispatch_data(method, payload, "hp2-{}".format(method))
        return {
            "capability": capability,
            "method": method,
            "status": "ok" if resp.get("ok") else "error",
            "rows": resp.get("rows", 0),
            "empty_result": resp.get("empty_result"),
            "truncated": resp.get("truncated"),
            "duration_ms": int((time.time() - t0) * 1000),
            "error": resp.get("error"),
            "error_code": resp.get("error_code"),
            "columns": resp.get("columns"),
            "sample": (resp.get("records") or [])[:1],
        }
    except Exception:
        return {
            "capability": capability,
            "method": method,
            "status": "exception",
            "rows": 0,
            "duration_ms": int((time.time() - t0) * 1000),
            "error": traceback.format_exc()[-500:],
        }


def _load_candidate():
    spec = importlib.util.spec_from_file_location("bigqmt_stream_bridge_py36_hp", BRIDGE_CANDIDATE)
    if spec is None or spec.loader is None:
        raise RuntimeError("candidate bridge spec missing: {}".format(BRIDGE_CANDIDATE))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _build_bridge(module, C):
    bridge = module.BigQmtStreamsBridge(
        config={
            "bridge_id": "hp2-smoke",
            "account_id": "hp2-smoke",
            "client_id": "hp2-smoke",
        }
    )
    bridge.context = C
    return bridge


def _sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_revision():
    """Return an explicit source revision supplied by the launch environment.

    MiniQMT's embedded Python process does not have a reliable repository root,
    so the probe never guesses a revision from the current directory.  The
    operator may bind the receipt to the installed candidate with either
    ``BIGQMT_HP_SOURCE_REVISION`` or the launcher-provided ``GIT_COMMIT``.
    """
    return os.environ.get("BIGQMT_HP_SOURCE_REVISION") or os.environ.get("GIT_COMMIT") or ""


def _bridge_identity():
    """Return the candidate path and byte identity without hiding failures."""
    identity = {
        "path": BRIDGE_CANDIDATE,
        "sha256": None,
        "status": "NOT_OBSERVED",
    }
    try:
        identity["sha256"] = _sha256_file(BRIDGE_CANDIDATE)
        identity["status"] = "OBSERVED"
    except Exception as exc:
        identity["error"] = str(exc)
    return identity


def _evaluate_verdict(receipt):
    """Derive a conservative top-level verdict from all HP-2 prerequisites.

    ``summary.ok`` alone is intentionally insufficient: the bridge bytes and
    source revision must be bound, every required case must succeed, and the
    candidate must expose the complete capability set.  Missing revision is a
    provenance gap (``NOT_VERIFIED``), while execution or identity failures
    remain ``BLOCKED``.
    """
    summary = receipt.get("summary") or {}
    bridge = receipt.get("bridge_identity") or {}
    if receipt.get("load_error"):
        return "BLOCKED"
    if bridge.get("status") != "OBSERVED" or not bridge.get("sha256"):
        return "BLOCKED"
    if not summary.get("required_cases_ok") or not summary.get("required_capabilities_ok"):
        return "BLOCKED"
    source_revision = receipt.get("source_revision")
    if not isinstance(source_revision, str) or _SHA1_RE.fullmatch(source_revision) is None:
        return "NOT_VERIFIED"
    return "PROVEN"


def _build_capability_evidence(receipt):
    """Fold one HP-2 receipt into per-capability evidence documents.

    Contract expected by intel providers.bigqmt.load_capability_evidence:
    the document itself must declare ``capability`` and ``status`` (a pack
    self-declared status is not accepted by the gate).
    """
    results = receipt.get("results") or []
    grouped = {}
    order = []
    for result in results:
        capability = result.get("capability") or ""
        if not capability:
            continue
        if capability not in grouped:
            grouped[capability] = []
            order.append(capability)
        grouped[capability].append(result)
    documents = {}
    for capability in order:
        cases = grouped[capability]
        methods = []
        for case in cases:
            method = case.get("method")
            if method and method not in methods:
                methods.append(method)
        ok_cases = [case for case in cases if case.get("status") == "ok"]
        # Per-capability evidence remains independently useful when another
        # capability fails; the top-level verdict carries the aggregate gate
        # decision and provenance completeness.
        proven = bool(ok_cases)
        documents[capability] = {
            "schema_version": EVIDENCE_SCHEMA_VERSION,
            "capability": capability,
            "method": methods[0] if methods else "",
            "methods": methods,
            "status": "PROVEN" if proven else "BLOCKED",
            "verified_at": receipt.get("finished_at") or receipt.get("started_at"),
            "smoke_version": receipt.get("smoke_version"),
            "receipt_schema_version": receipt.get("receipt_schema_version"),
            "bridge_candidate": receipt.get("bridge_candidate"),
            "bridge_sha256": (receipt.get("bridge_identity") or {}).get("sha256"),
            "source_revision": receipt.get("source_revision"),
            "verdict": receipt.get("verdict"),
            "bridge_data_capabilities": list(receipt.get("data_capabilities") or []),
            "cases": [
                {
                    "method": case.get("method"),
                    "status": case.get("status"),
                    "rows": case.get("rows"),
                    "empty_result": case.get("empty_result"),
                    "truncated": case.get("truncated"),
                    "error_code": case.get("error_code"),
                }
                for case in cases
            ],
            "notes": "folded from HP-2 receipt; proves bridge dispatch, not HP-3 fields",
        }
    return documents


def _write_evidence_documents(receipt, receipt_path):
    """Write per-capability evidence files plus a manifest with path/sha256.

    The manifest is the handoff artifact for the pack producer: each entry
    carries the evidence path and SHA-256 already computed over the exact
    bytes, so the pack ``capability_evidence`` block can reference them
    without re-deriving capability or status.
    """
    stamp = datetime.datetime.now().astimezone().strftime("%Y%m%d_%H%M%S")
    documents = _build_capability_evidence(receipt)
    entries = []
    for capability in sorted(documents):
        document = documents[capability]
        safe_name = capability.replace(".", "_")
        path = os.path.join(OUT_DIR, "historyport_evidence_{}_{}.json".format(safe_name, stamp))
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(document, handle, ensure_ascii=True, indent=1, default=str)
        entries.append(
            {
                "capability": capability,
                "method": document.get("method"),
                "status": document.get("status"),
                "path": path,
                "sha256": _sha256_file(path),
            }
        )
    manifest = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "generated_at": datetime.datetime.now().astimezone().isoformat(),
        "smoke_version": receipt.get("smoke_version"),
        "receipt_schema_version": receipt.get("receipt_schema_version"),
        "verdict": receipt.get("verdict"),
        "bridge_candidate": receipt.get("bridge_candidate"),
        "bridge_sha256": (receipt.get("bridge_identity") or {}).get("sha256"),
        "source_revision": receipt.get("source_revision"),
        "receipt": {"path": receipt_path or "", "sha256": _sha256_file(receipt_path)},
        "evidence": entries,
        "proven": [entry["capability"] for entry in entries if entry["status"] == "PROVEN"],
        "blocked": [entry["capability"] for entry in entries if entry["status"] != "PROVEN"],
    }
    manifest_path = os.path.join(OUT_DIR, "historyport_evidence_manifest_{}.json".format(stamp))
    with open(manifest_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, ensure_ascii=True, indent=1, default=str)
    _log("evidence manifest saved: {}".format(manifest_path))
    return manifest_path


def init(C):
    _log("init v{} stockcode={}".format(SMOKE_VERSION, getattr(C, "stockcode", "?")))


def handlebar(C):
    if _G["done"]:
        return
    _G["done"] = True
    t0 = time.time()
    bridge_identity = _bridge_identity()
    receipt = {
        "receipt_schema_version": RECEIPT_SCHEMA_VERSION,
        "smoke_version": SMOKE_VERSION,
        "started_at": datetime.datetime.now().astimezone().isoformat(),
        "bridge_candidate": BRIDGE_CANDIDATE,
        "bridge_identity": bridge_identity,
        "source_revision": _source_revision(),
        "results": [],
    }
    try:
        module = _load_candidate()
        caps = list(getattr(module, "DATA_CAPABILITIES", ()))
        receipt["data_capabilities"] = caps
        bridge = _build_bridge(module, C)
        for capability, method, payload in _CASES:
            receipt["results"].append(_smoke_one(bridge, method, payload, capability))
        ok = sum(1 for r in receipt["results"] if r["status"] == "ok")
        required_case_count = len(_CASES)
        seen_capabilities = set(caps)
        receipt["summary"] = {
            "ok": ok,
            "total": len(receipt["results"]),
            "capabilities_expected": 8,
            "capabilities_seen": len(caps),
            "required_cases": required_case_count,
            "passed_cases": ok,
            "required_cases_ok": ok == required_case_count
            and len(receipt["results"]) == required_case_count,
            "required_capabilities": list(_REQUIRED_CAPABILITIES),
            "required_capabilities_ok": set(_REQUIRED_CAPABILITIES).issubset(seen_capabilities),
        }
    except Exception:
        receipt["load_error"] = traceback.format_exc()[-600:]
        receipt["summary"] = {
            "ok": 0,
            "total": 0,
            "fatal": True,
            "required_cases": len(_CASES),
            "passed_cases": 0,
            "required_cases_ok": False,
            "required_capabilities": list(_REQUIRED_CAPABILITIES),
            "required_capabilities_ok": False,
        }
    receipt["finished_at"] = datetime.datetime.now().astimezone().isoformat()
    receipt["total_ms"] = int((time.time() - t0) * 1000)
    receipt["verdict"] = _evaluate_verdict(receipt)
    try:
        os.makedirs(OUT_DIR, exist_ok=True)
        path = os.path.join(
            OUT_DIR,
            "historyport_smoke_{}.json".format(
                datetime.datetime.now().astimezone().strftime("%Y%m%d_%H%M%S")
            ),
        )
        with open(path, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=True, indent=1, default=str)
        _log("receipt saved: {}".format(path))
        try:
            _write_evidence_documents(receipt, path)
        except Exception:
            _log("evidence documents FAILED: {}".format(traceback.format_exc()[-300:]))
    except Exception:
        _log("receipt save FAILED: {}".format(traceback.format_exc()[-300:]))
    s = receipt.get("summary", {})
    _log(
        "done ok=%s total=%s caps=%s in %dms"
        % (s.get("ok"), s.get("total"), s.get("capabilities_seen"), receipt.get("total_ms", 0))
    )
