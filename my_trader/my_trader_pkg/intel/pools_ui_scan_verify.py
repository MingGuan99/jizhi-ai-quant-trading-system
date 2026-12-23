"""盘后扫描池投影核验的公开入口（2026-12-19 股票池顶层架构收敛 R-04）。

产出哨兵 ``scripts/batch_output_sentinel.py`` 判定「本排程槽的池投影是否健康」时，
只经本函数复用界面族的读面判定（路径、摘要、身份核对与 ``_verify_dated_projection``），
不再直连私有判定，也不再自带中线读面的近似复制。中线一支走 ``_read_mt_preopen`` 的
``strict`` 形态：不沿用上期，读错误原样上抛由调用方分类。

经 ``pools_ui_registry`` → ``pools_ui`` 薄壳 re-export；外部只经 ``pools_ui`` 引用。
"""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig


def _mt_scan_projection(
    cfg: IntelConfig, scan_day: date, now: datetime
) -> tuple[date, dict[str, Any]]:
    """中线发布键为扫描日的次交易日；日历不能确认业务日时抛 ``ValueError``。"""
    from my_trader_pkg.intel.pools_ui_registry import _read_mt_preopen
    from my_trader_pkg.market import trading_session as ts

    pool_day = ts.next_trading_day(scan_day)
    if ts.calendar_degraded_for(pool_day) or not ts.is_trading_day_strict(pool_day):
        raise ValueError("中线业务日无法由交易日历确认")
    _entries, meta = _read_mt_preopen(cfg, scan_day, pool_day, now, strict=True)
    day = date.fromisoformat(meta.get("source_biz_date") or meta["expected_source_biz_date"])
    return day, meta


def verify_scan_projection(
    lane: str, cfg: IntelConfig, scan_day: date, now: datetime
) -> tuple[date, dict[str, Any]]:
    """核验 ``lane``（st/ms/bc/lt/mt）在扫描日 ``scan_day`` 的盘后投影。

    返回 ``(实际核验的业务日, meta)``，``meta["read_status"]`` 为 ``PoolReadStatus`` 值。
    中线发布读错误（``PublicationError`` / ``sqlite3.Error`` / ``OSError``）原样上抛。
    """
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path, payload_hash as bc_hash
    from my_trader_pkg.intel.lt.pools import lt_pool_file_path
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash as ms_hash
    from my_trader_pkg.intel.pools_ui_members import (
        _bc_projection_matches,
        _st_projection_matches,
    )
    from my_trader_pkg.intel.pools_ui_registry import (
        _read_json_document,
        _verify_dated_projection,
    )
    from my_trader_pkg.intel.st.pools import payload_hash as st_hash, st_pool_file_path

    if lane == "mt":
        return _mt_scan_projection(cfg, scan_day, now)
    day = scan_day
    path_of = {
        "st": st_pool_file_path,
        "ms": ms_pool_file_path,
        "bc": bc_pool_file_path,
        "lt": lt_pool_file_path,
    }[lane]
    path = path_of(cfg, "primary" if lane == "lt" else f"{lane}.scan", day)
    payload, error, digest = _read_json_document(path)
    meta: dict[str, Any] = {
        "exists": path.exists(),
        "payload": payload,
        "load_error": error,
        "raw_sha256": digest,
        "source_path": str(path),
        "degraded": bool(payload and payload.get("degraded")),
    }
    if lane in {"st", "bc"} and meta.get("exists") and not meta.get("load_error"):
        meta["scan_id"] = (meta.get("payload") or {}).get("scan_id")
        matches = _st_projection_matches if lane == "st" else _bc_projection_matches
        matches(cfg, day, meta)
    digest_of = {"st": st_hash, "ms": ms_hash, "bc": bc_hash}.get(lane)
    _verify_dated_projection(meta, day, now, digest_of)
    return day, meta


__all__ = ["verify_scan_projection"]
