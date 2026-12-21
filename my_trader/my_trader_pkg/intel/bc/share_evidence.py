"""股本/流通市值与作顶读数的逐票证据（2026-11-29 BC-N08）。

审计形态：``bc/scan_helpers.py`` 只对「作顶腿整体缺失」留一条整面文案，个股股本
缺失既无独立读数也无计数；``bc/pools.py`` 把缺流通市值的作顶值静默算成 ``None``，
与「未到作顶档」同形。本模块把这些读数从扫描宿主外置，保证：

- 逐票：每只票的股本/市值状态（ready / 未取数 / 无效 / 缺收盘）带受控 reason；
- 聚合：全可投域计数 + 候选作顶不可算计数，按原因分桶；
- 可区分「未取数」与「真实空域」：``not_fetched`` 与 ``empty`` 是两个状态，
  未取数不得输出通过/OK 结论，调用方据此降级。
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from typing import Any

from my_trader_pkg.intel.bc.params import BcParams

#: 股本/流通市值数据面的聚合状态（区分整面未取数、坏值、缺收盘与真实空域）
SHARE_DATA_OK = "ok"
SHARE_DATA_PARTIAL = "partial"
SHARE_DATA_NOT_FETCHED = "not_fetched"
SHARE_DATA_INVALID = "invalid"
SHARE_DATA_CLOSE_MISSING = "close_missing"
SHARE_DATA_EMPTY = "empty"
SHARE_DATA_UNAVAILABLE = "unavailable"

#: 单票股本/市值状态
SHARE_READY = "ready"
SHARE_MISSING = "share_capital_missing"
SHARE_INVALID = "share_capital_invalid"
SHARE_CLOSE_MISSING = "close_missing"

#: 单票作顶值状态
TOP_TURNOVER_READY = "ready"
TOP_TURNOVER_FLOAT_MV_MISSING = "float_mv_missing"
TOP_TURNOVER_FLOAT_MV_INVALID = "float_mv_invalid"
TOP_TURNOVER_TABLE_MISSING = "top_turnover_table_missing"
TOP_TURNOVER_CELL_MISSING = "top_turnover_cell_missing"

#: 逐票缺失码清单落库上限（整面未取数时只留样例 + 截断标记，防日文件膨胀）
SHARE_EVIDENCE_LIST_LIMIT = 50

_HARD_GAP_STATUSES = frozenset(
    {
        SHARE_DATA_NOT_FETCHED,
        SHARE_DATA_INVALID,
        SHARE_DATA_CLOSE_MISSING,
        SHARE_DATA_UNAVAILABLE,
    }
)


def _finite_positive(value: Any) -> float | None:
    """有限正数才可消费；NaN/Inf/0/负数/非数值 → None（不静默降零）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) and out > 0 else None


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def share_capital_readout(
    code: str,
    *,
    float_shares: Any,
    float_mv: Any,
    close: Any,
    dataset_present: bool,
) -> dict[str, Any]:
    """单票股本/流通市值读数证据。

    状态：
    - ``ready``：已有可用流通市值，或股本 + 当日收盘可派生市值；
    - ``share_capital_missing``：股本与市值均未取到。``dataset_present`` 为假时
      表示整面未提供，否则是该票未取到；两者都**不是**「该票没有股本」的事实；
    - ``share_capital_invalid``：上游给了值但非有限/≤0（坏值不降零、不冒充可用）；
    - ``close_missing``：有股本但当日收盘缺失，市值仍无法派生（作顶不可算）。
    """
    share_ok = _finite_positive(float_shares)
    mv_ok = _finite_positive(float_mv)
    close_ok = _finite_positive(close)
    if mv_ok is not None or (share_ok is not None and close_ok is not None):
        status, reason = SHARE_READY, ""
    elif (float_shares is not None and share_ok is None) or (
        float_mv is not None and mv_ok is None
    ):
        status = SHARE_INVALID
        reason = "share_capital_invalid" if float_shares is not None else "float_mv_invalid"
    elif share_ok is not None:
        status, reason = SHARE_CLOSE_MISSING, "close_missing"
    else:
        status = SHARE_MISSING
        reason = "share_capital_not_fetched" if dataset_present else "dataset_not_fetched"
    return {
        "code": code,
        "status": status,
        "reason": reason,
        "has_float_shares": share_ok is not None,
        "has_float_mv": mv_ok is not None,
        "has_close": close_ok is not None,
    }


def collect_share_capital(
    market: dict[str, Any],
    *,
    investable: Iterable[str],
    closes_today: dict[str, Any],
) -> dict[str, Any]:
    """全可投域股本/流通市值证据：逐票状态 + 聚合计数。

    聚合状态与单票状态同一判据，且把「真实空域」（``empty``，无标的可判）与
    「整面未取数」（``not_fetched``）分开；调用方据此决定降级强度，禁把未取数
    写成「无缺失/通过」。
    """
    codes = sorted({str(c) for c in investable})
    raw_shares = market.get("float_shares_by_code")
    raw_mv = market.get("float_mv_by_code")
    shares = _as_dict(raw_shares)
    mv = _as_dict(raw_mv)
    dataset_present = isinstance(raw_shares, dict) or isinstance(raw_mv, dict)
    counts = {SHARE_READY: 0, SHARE_MISSING: 0, SHARE_INVALID: 0, SHARE_CLOSE_MISSING: 0}
    missing_codes: list[str] = []
    invalid_codes: list[str] = []
    close_missing_codes: list[str] = []
    for code in codes:
        readout = share_capital_readout(
            code,
            float_shares=shares.get(code),
            float_mv=mv.get(code),
            close=closes_today.get(code),
            dataset_present=dataset_present,
        )
        status = str(readout["status"])
        counts[status] += 1
        if status == SHARE_MISSING:
            missing_codes.append(code)
        elif status == SHARE_INVALID:
            invalid_codes.append(code)
        elif status == SHARE_CLOSE_MISSING:
            close_missing_codes.append(code)
    ready_n = counts[SHARE_READY]
    scope_n = len(codes)
    unready_n = scope_n - ready_n
    if scope_n == 0:
        status = SHARE_DATA_EMPTY
    elif ready_n == scope_n:
        status = SHARE_DATA_OK
    elif counts[SHARE_MISSING] == scope_n:
        status = SHARE_DATA_NOT_FETCHED
    elif counts[SHARE_INVALID] == scope_n:
        status = SHARE_DATA_INVALID
    elif counts[SHARE_CLOSE_MISSING] == scope_n:
        status = SHARE_DATA_CLOSE_MISSING
    elif ready_n:
        status = SHARE_DATA_PARTIAL
    else:
        status = SHARE_DATA_UNAVAILABLE
    return {
        "status": status,
        "scope_n": scope_n,
        "close_n": len(closes_today),
        "ready_n": ready_n,
        "unready_n": unready_n,
        "share_capital_missing_n": counts[SHARE_MISSING],
        "share_capital_invalid_n": counts[SHARE_INVALID],
        "close_missing_n": counts[SHARE_CLOSE_MISSING],
        "float_shares_dataset_present": isinstance(raw_shares, dict),
        "float_mv_dataset_present": isinstance(raw_mv, dict),
        "missing_codes": missing_codes[:SHARE_EVIDENCE_LIST_LIMIT],
        "invalid_codes": invalid_codes[:SHARE_EVIDENCE_LIST_LIMIT],
        "close_missing_codes": close_missing_codes[:SHARE_EVIDENCE_LIST_LIMIT],
        "codes_truncated": unready_n > SHARE_EVIDENCE_LIST_LIMIT,
    }


def collect_with_note(
    market: dict[str, Any],
    *,
    investable: Iterable[str],
    closes_today: dict[str, Any],
) -> tuple[dict[str, Any], str, bool]:
    """``(证据, 留痕文案, 是否整面不可用)`` —— 扫描宿主单点接线。"""
    evidence = collect_share_capital(market, investable=investable, closes_today=closes_today)
    return evidence, share_capital_note(evidence), share_gap_is_hard(evidence)


def share_gap_is_hard(evidence: dict[str, Any]) -> bool:
    """整面不可用（未取数/全坏值/全缺收盘）→ 必须降级；部分缺失仍逐票标记。"""
    return str(evidence.get("status") or "") in _HARD_GAP_STATUSES


def share_capital_note(evidence: dict[str, Any]) -> str:
    """股本/流通市值证据 → 留痕文案；无缺失/真实空域返回空串。"""
    status = str(evidence.get("status") or "")
    if status in (SHARE_DATA_OK, SHARE_DATA_EMPTY, ""):
        return ""
    if status == SHARE_DATA_NOT_FETCHED:
        return (
            f"流通市值面整体缺失（当日收盘 {int(evidence.get('close_n') or 0)} 只、"
            "流通股本 0 只）：作顶闸与小市值送转腿不判定（未取数，降级）"
        )
    unready_n = int(evidence.get("unready_n") or 0)
    scope_n = int(evidence.get("scope_n") or 0)
    missing_n = int(evidence.get("share_capital_missing_n") or 0)
    invalid_n = int(evidence.get("share_capital_invalid_n") or 0)
    close_n = int(evidence.get("close_missing_n") or 0)
    return (
        f"流通市值/股本逐票读数不完整 {unready_n}/{scope_n} 只"
        f"（未取数 {missing_n}、无效 {invalid_n}、缺当日收盘 {close_n}）："
        "相关个股作顶闸与小市值送转腿不判定（未取数不视为通过）"
    )


def top_turnover_readout(
    code: str,
    *,
    float_mv: dict[str, Any],
    top_table: dict[str, Any],
    p: BcParams,
) -> dict[str, Any]:
    """单票作顶分档值读数证据：值 / 桶 / 不可算原因三件套。

    ``top_turnover_value`` 缺失必须带原因，不能与「未到作顶档」同形：
    - ``float_mv_missing``：股本/市值未取数 → 作顶值不可派生；
    - ``float_mv_invalid``：上游给了市值但非有限/≤0（坏值不降零）；
    - ``top_turnover_table_missing``：周批校准表整体缺失/未过 PIT 闸；
    - ``top_turnover_cell_missing``：该票所在分档没有可用 turnover 读数。
    """
    raw_mv = float_mv.get(code)
    mv_ok = _finite_positive(raw_mv)
    if mv_ok is None:
        return {
            "code": code,
            "status": (
                TOP_TURNOVER_FLOAT_MV_INVALID
                if raw_mv is not None
                else TOP_TURNOVER_FLOAT_MV_MISSING
            ),
            "bucket": "unknown",
            "value": None,
        }
    bucket = p.bucket_of(mv_ok)
    if not top_table:
        return {
            "code": code,
            "status": TOP_TURNOVER_TABLE_MISSING,
            "bucket": bucket,
            "value": None,
        }
    cell = top_table.get(bucket)
    turnover = cell.get("turnover") if isinstance(cell, dict) else None
    turnover_ok = _finite_positive(turnover)
    if turnover_ok is None:
        return {
            "code": code,
            "status": TOP_TURNOVER_CELL_MISSING,
            "bucket": bucket,
            "value": None,
        }
    return {
        "code": code,
        "status": TOP_TURNOVER_READY,
        "bucket": bucket,
        "value": turnover_ok * mv_ok,
    }


def candidate_readouts(
    market: dict[str, Any],
    code: str,
    *,
    close: Any,
    top_table: dict[str, Any],
    p: BcParams,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """候选票的 (股本/市值读数, 作顶读数) —— 扫描宿主单点接线。"""
    raw_shares = market.get("float_shares_by_code")
    shares = _as_dict(raw_shares)
    raw_mv = market.get("float_mv_by_code")
    mv = _as_dict(raw_mv)
    dataset_present = isinstance(raw_shares, dict) or isinstance(raw_mv, dict)
    return (
        share_capital_readout(
            code,
            float_shares=shares.get(code),
            float_mv=mv.get(code),
            close=close,
            dataset_present=dataset_present,
        ),
        top_turnover_readout(code, float_mv=mv, top_table=top_table, p=p),
    )


def top_turnover_aggregate(readouts: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """作顶逐票读数 → 聚合计数（不可算总数 + 按原因分桶）。"""
    by_status: dict[str, int] = {}
    scope_n = 0
    ready_n = 0
    for readout in readouts:
        status = str(readout.get("status") or "")
        by_status[status] = by_status.get(status, 0) + 1
        scope_n += 1
        if status == TOP_TURNOVER_READY:
            ready_n += 1
    return {
        "scope_n": scope_n,
        "ready_n": ready_n,
        "uncomputable_n": scope_n - ready_n,
        "by_status": dict(sorted(by_status.items())),
    }


def top_turnover_note(evidence: dict[str, Any]) -> str:
    """作顶不可算的聚合留痕；无不可算票返回空串。"""
    uncomputable_n = int(evidence.get("uncomputable_n") or 0)
    if not uncomputable_n:
        return ""
    return (
        f"作顶值逐票不可算 {uncomputable_n}/"
        f"{int(evidence.get('scope_n') or 0)} 只（{evidence.get('by_status')}）："
        "相关形态/作顶闸按不可判处理，未取数不视为通过"
    )


def row_fields(share_readout: dict[str, Any], top_readout: dict[str, Any]) -> dict[str, Any]:
    """因子/入场行要落的逐票证据字段。"""
    return {"share_capital": share_readout, "top_turnover": top_readout}


def stats_fields(share_evidence: dict[str, Any], top_evidence: dict[str, Any]) -> dict[str, Any]:
    """批 stats 要落的聚合证据字段（逐票计数 + 原因分桶）。"""
    return {
        "top_turnover_evidence": top_evidence,
        "top_turnover_uncomputable_n": top_evidence["uncomputable_n"],
        "top_turnover_by_status": top_evidence["by_status"],
        "share_capital_evidence": share_evidence,
        "share_capital_ready_n": share_evidence["ready_n"],
        "share_capital_missing_n": share_evidence["share_capital_missing_n"],
    }


__all__ = [
    "SHARE_DATA_CLOSE_MISSING",
    "SHARE_DATA_EMPTY",
    "SHARE_DATA_INVALID",
    "SHARE_DATA_NOT_FETCHED",
    "SHARE_DATA_OK",
    "SHARE_DATA_PARTIAL",
    "SHARE_DATA_UNAVAILABLE",
    "SHARE_EVIDENCE_LIST_LIMIT",
    "SHARE_INVALID",
    "SHARE_MISSING",
    "SHARE_READY",
    "TOP_TURNOVER_CELL_MISSING",
    "TOP_TURNOVER_FLOAT_MV_INVALID",
    "TOP_TURNOVER_FLOAT_MV_MISSING",
    "TOP_TURNOVER_READY",
    "TOP_TURNOVER_TABLE_MISSING",
    "candidate_readouts",
    "collect_share_capital",
    "collect_with_note",
    "row_fields",
    "share_capital_note",
    "share_capital_readout",
    "share_gap_is_hard",
    "stats_fields",
    "top_turnover_aggregate",
    "top_turnover_note",
    "top_turnover_readout",
]
