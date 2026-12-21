"""盘后深窗引用生产者（ARC-02c，2026-11-30）。

背景：生产日包 ``stock_daily`` 默认只封 22 根（涨停池/当日截面口径），而 lt_core
的 PE 3 年分位需 ``_PCTILE_3Y_MIN_BARS=726`` 根、回撤峰窗口需
``PRICE_LOOKBACK_DAYS=1100`` 根。把 1100 根逐票写进每日包实测会膨胀到约 1.1GB
（5.74M 行，见 ARC-02c 实测），不可接受；因此本模块只生产一份**深窗引用**：

- 与 ``daily_snapshot_ref`` 指向**同一份全深湖仓快照**（path + sha256）；
- 在盘后封包时用少量长上市标的做**探针读取**（默认 10 只）核验快照实际能提供
  ≥1100 个交易日（并集下限，探针 ≥1100 即证明并集 ≥1100）；
- 把探针读数、窗口、快照身份写成一份小 JSON（约 1KB）封进 pack run 目录，
  由 pack 的 ``capability_evidence.deep_window_ref`` 显式声明。

失败语义：探针读失败或深度不足时**不伪造 READY**，写入 ``INSUFFICIENT`` /
``ERROR`` 状态与原因；消费侧据此 fail-closed（返回 Unknown，不退回 22 根冒充
3 年）。盘后包仍可为其他泳道发布，深窗能力缺口只阻断需要深窗的泳道。
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: 深窗引用 schema 版本（独立于 pack schema）。
DEEP_WINDOW_SCHEMA_VERSION = 1
#: 深窗请求跨度：覆盖 ≥1100 个交易日（与 ``lt.factors.PRICE_LOOKBACK_DAYS`` 同口径，
#: 1700 自然日在 A 股约 1128 个交易日；契约测试钉住三者相等）。
DEEP_WINDOW_LOOKBACK_DAYS = 1700
#: 深窗引用 READY 的最低交易日数（= PRICE_LOOKBACK_DAYS，峰窗口口径）。
DEEP_WINDOW_MIN_BARS = 1100
#: PE 3 年分位最低交易日数（= _PCTILE_3Y_MIN_BARS；只用于声明/诊断口径）。
DEEP_WINDOW_PE_MIN_BARS = 726
#: 探针标的数：长上市标的最多取 10 只；真实快照上探针读取实测 9–12 秒
#: （10 只 9.5s、60 只 11.6s），按 9–12 秒预算。
DEEP_WINDOW_SAMPLE_SIZE = 10
#: 深窗引用的输出文件名（与 pack.json 同一 run 目录）。
DEEP_WINDOW_FILE_NAME = "stock-daily-deep-window.json"

STATUS_READY = "READY"
STATUS_INSUFFICIENT = "INSUFFICIENT"
STATUS_ERROR = "ERROR"

_EMPTY_DEPTH: dict[str, Any] = {
    "available_trading_days": 0,
    "first_trading_day": None,
    "last_trading_day": None,
    "probe_symbols_n": 0,
    "bars_min": 0,
    "bars_median": 0,
    "bars_max": 0,
    "symbols_ge_min_bars": 0,
}


def _as_date(value: Any) -> dt.date | None:
    """帧索引/文本日期 → 日期；非法值返回 None（不猜、不补）。"""
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    text = str(value).strip()
    try:
        if len(text) == 8 and text.isdigit():
            return dt.date(int(text[:4]), int(text[4:6]), int(text[6:]))
        if len(text) >= 10:
            return dt.datetime.fromisoformat(text[:10]).date()
    except ValueError:
        logger.debug("日期文本非法，忽略: %r", value)
    return None


def _open_date(market: Any, symbol: str) -> str:
    """上市日文本（升序键）；缺失按最晚处理，避免新上市标的占用探针名额。"""
    details = getattr(market, "details", None)
    item = details.get(symbol) if isinstance(details, Mapping) else None
    raw = str(item.get("OpenDate") or "").strip() if isinstance(item, Mapping) else ""
    return raw or "99999999"


def select_probe_symbols(market: Any, limit: int = DEEP_WINDOW_SAMPLE_SIZE) -> list[str]:
    """选长上市标的作深窗探针；探针并集深度是全市场并集的下界证明。"""
    codes = [
        str(code).strip() for code in (getattr(market, "codes", None) or []) if str(code).strip()
    ]
    ordered = sorted(codes, key=lambda code: (_open_date(market, code), code))
    return ordered[:limit]


def _probe_depth(frames: Mapping[str, Any]) -> dict[str, Any]:
    """探针帧 → 深窗深度证据；只统计业务日以内的收盘 bar 日期。"""
    per_symbol: dict[str, list[dt.date]] = {}
    for symbol, frame in frames.items():
        if frame is None or getattr(frame, "empty", True):
            continue
        index = getattr(frame, "index", None)
        if index is None:
            continue
        days = {day for stamp in index if (day := _as_date(stamp)) is not None}
        if days:
            per_symbol[str(symbol)] = sorted(days)
    available = sorted({day for days in per_symbol.values() for day in days})
    counts = sorted(len(days) for days in per_symbol.values())
    return {
        "available_trading_days": len(available),
        "first_trading_day": available[0].isoformat() if available else None,
        "last_trading_day": available[-1].isoformat() if available else None,
        "probe_symbols_n": len(per_symbol),
        "bars_min": counts[0] if counts else 0,
        "bars_median": counts[len(counts) // 2] if counts else 0,
        "bars_max": counts[-1] if counts else 0,
        "symbols_ge_min_bars": sum(1 for value in counts if value >= DEEP_WINDOW_MIN_BARS),
    }


def build_deep_window_evidence(
    market: Any,
    business_day: dt.date,
    *,
    snapshot_ref: Mapping[str, Any],
    producer_run_id: str,
    observed_at: dt.datetime,
    sample_symbols: Sequence[str] | None = None,
    lookback_days: int = DEEP_WINDOW_LOOKBACK_DAYS,
) -> dict[str, Any]:
    """从已打开的全深快照生成深窗证据；读失败/深度不足如实记状态，不抛给发布链。"""
    if lookback_days <= 0:
        raise ValueError("深窗回看自然日数必须为正整数")
    path = str(snapshot_ref.get("path") or "")
    digest = str(snapshot_ref.get("sha256") or "")
    start = business_day - dt.timedelta(days=lookback_days)
    symbols = (
        [str(item) for item in sample_symbols]
        if sample_symbols is not None
        else select_probe_symbols(market)
    )
    evidence: dict[str, Any] = {
        "schema_version": DEEP_WINDOW_SCHEMA_VERSION,
        "business_day": business_day.isoformat(),
        "producer_run_id": str(producer_run_id),
        "snapshot_ref": {"path": path, "sha256": digest},
        "window": {
            "lookback_days": lookback_days,
            "start": start.isoformat(),
            "end": business_day.isoformat(),
        },
        "requirements": {
            "peak_window_bars": DEEP_WINDOW_MIN_BARS,
            "pe_pctile_3y_min_bars": DEEP_WINDOW_PE_MIN_BARS,
        },
        "probe": {"symbols": symbols, "size": len(symbols)},
        "verified_at": observed_at.isoformat(),
        "depth": dict(_EMPTY_DEPTH),
    }
    if not path or not digest:
        evidence.update(
            status=STATUS_ERROR,
            reason="深窗引用缺少全深快照 path/sha256（未声明快照身份）",
        )
        return evidence
    if not symbols:
        evidence.update(status=STATUS_INSUFFICIENT, reason="快照缺少可作为深窗探针的标的")
        return evidence
    try:
        frames = market.get_market_data_ex(
            ["close"],
            symbols,
            start_time=start.isoformat(),
            end_time=business_day.isoformat(),
            fill_data=False,
        )
    except Exception as exc:  # 只读探针失败：如实记 ERROR，由消费侧 fail-closed
        logger.warning("深窗探针读取失败，标 ERROR: %s", str(exc)[:160])
        evidence.update(
            status=STATUS_ERROR,
            reason=f"深窗探针读取失败: {type(exc).__name__}: {exc}"[:300],
        )
        return evidence
    depth = _probe_depth(frames if isinstance(frames, Mapping) else {})
    evidence["depth"] = depth
    if depth["available_trading_days"] >= DEEP_WINDOW_MIN_BARS:
        evidence["status"] = STATUS_READY
    else:
        evidence.update(
            status=STATUS_INSUFFICIENT,
            reason=(
                f"深窗仅 {depth['available_trading_days']} 个交易日 < "
                f"{DEEP_WINDOW_MIN_BARS}（探针 {depth['probe_symbols_n']} 只）"
            ),
        )
    return evidence


def seal_deep_window_ref(
    write_new: Any,
    market: Any,
    business_day: dt.date,
    output_dir: Path,
    *,
    producer_run_id: str,
    observed_at: dt.datetime,
) -> dict[str, Any]:
    """生成证据并封存为 pack run 目录内的小 JSON，返回 capability 声明。

    ``write_new`` 由调用方注入（``daily_inputs._write_new``），避免反向依赖；
    快照身份直接取 ``market.evidence``（与 pack 的 ``daily_snapshot_ref`` 同一来源）。
    证据文件与 ``stock_daily.json`` 同一 run 目录，pack 只存 path/sha256 绑定。
    """
    source = getattr(market, "evidence", None)
    snapshot_ref = {
        "path": str(source.get("input_path") or "") if isinstance(source, Mapping) else "",
        "sha256": str(source.get("input_sha256") or "") if isinstance(source, Mapping) else "",
    }
    evidence = build_deep_window_evidence(
        market,
        business_day,
        snapshot_ref=snapshot_ref,
        producer_run_id=producer_run_id,
        observed_at=observed_at,
    )
    reference = write_new(output_dir / DEEP_WINDOW_FILE_NAME, evidence)
    return {
        "reference": reference,
        "status": evidence["status"],
        "snapshot_ref": evidence["snapshot_ref"],
        "window": evidence["window"],
        "depth": evidence["depth"],
        **({"reason": evidence["reason"]} if "reason" in evidence else {}),
    }


__all__ = [
    "DEEP_WINDOW_FILE_NAME",
    "DEEP_WINDOW_LOOKBACK_DAYS",
    "DEEP_WINDOW_MIN_BARS",
    "DEEP_WINDOW_PE_MIN_BARS",
    "DEEP_WINDOW_SAMPLE_SIZE",
    "STATUS_ERROR",
    "STATUS_INSUFFICIENT",
    "STATUS_READY",
    "build_deep_window_evidence",
    "seal_deep_window_ref",
    "select_probe_symbols",
]
