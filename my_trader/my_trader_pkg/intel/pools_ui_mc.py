"""动能确认池的 UI 路径与当前发布读取。"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.momentum_confirm._chain_attempt import ChainAttempt
from my_trader_pkg.intel.momentum_confirm.config import McConfig
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus
from my_trader_pkg.intel.pool_universe_provider import load_universe
from my_trader_pkg.intel.pools_ui_registry import PoolUiError, _read_json_document

_SERIES_PREFIX = "mc.series."


def _mc_attempt(d: date) -> ChainAttempt:
    return ChainAttempt(McConfig.from_env(), d)


def _load_mc_advanced_members(d: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.pools_ui_members import _load_json_members

    attempt = _mc_attempt(d)
    doc, reason, digest = attempt.read_advanced_for_web_document()
    error = reason if reason in {"advanced_unreadable", "attempt_unreadable"} else None
    rows, meta = _load_json_members(attempt.advanced, d, document=(doc, error, digest))
    if reason:
        meta.update(note=reason, degraded=reason != "advanced_empty")
    return rows, meta


def _mc_path(pool_id: str, d: date) -> Path:
    mc = McConfig.from_env()
    ds = d.strftime("%Y%m%d")
    if pool_id == "mc.primary":
        # 24h 审计 2026-08-30 F1: #4589 债-05 消歧后 pool_chain.build_primary
        # 落盘 mc_primary_* (禁再写旧名 primary_*), 本读取点漏同步致 Web 端恒空。
        return mc.pool_dir / f"mc_primary_{ds}.json"
    if pool_id == "mc.intermediate":
        return mc.pool_dir / f"intermediate_{ds}.json"
    if pool_id == "mc.advanced":
        return mc.pool_dir / f"advanced_{ds}.json"
    if pool_id.startswith("mc.series."):
        k = pool_id.rsplit(".", 1)[-1]
        return mc.series_dir / f"series_{k}_{ds}.json"
    raise PoolUiError(f"非 MC 池: {pool_id}")


def _mc_series_document(
    pool_id: str, d: date, as_of: datetime
) -> tuple[Path, tuple[dict[str, Any] | None, str | None, str | None], dict[str, Any]]:
    """序列池按裁决④取请求时点前最新有效发布；页面、目录与预览共用同一份结果。

    选不出可用版本（坏摘要、降级、过期、不可读）时不回退规范文件，显式带错误阻断。
    """
    if not pool_id.startswith(_SERIES_PREFIX):
        raise PoolUiError(f"非 MC 序列池: {pool_id}")
    source = "mc_series_" + pool_id[len(_SERIES_PREFIX) :]
    canonical = _mc_path(pool_id, d)
    result = load_universe(
        source, d, as_of=as_of, selection="as_of", series_dir=McConfig.from_env().series_dir
    )
    path = result.path if result.path is not None else canonical
    latest = result.latest_publication.get("provenance", {})
    provenance = result.provenance if result.usable else {}
    extra: dict[str, Any] = {
        "read_status": result.status.value,
        "read_as_of": as_of.isoformat(),
        "snapshot_id": provenance.get("snapshot_id"),
        "snapshot_payload_hash": provenance.get("payload_hash"),
        "latest_snapshot_id": latest.get("snapshot_id"),
        "latest_read_status": result.latest_publication.get("status"),
    }
    if result.usable:
        doc, err, digest = _read_json_document(path)
        if err is None and doc != result.payload:
            # 选择与摘要必须出自同一份发布；读到不同字节即视为发布被改动。
            doc, err = None, "selected_publication_changed"
        return path, (doc, err, digest), extra
    if result.status == PoolReadStatus.MISSING:
        return path, (None, None, None), extra
    return path, (None, f"{result.status.value}: {result.note}", None), extra


def _load_mc_json_members(
    pool_id: str, d: date, as_of: datetime
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """MC JSON 池成员；序列池经 provider 选版本，其余池沿用固定文件名。"""
    from my_trader_pkg.intel.pools_ui_members import _load_json_members

    if not pool_id.startswith(_SERIES_PREFIX):
        return _load_json_members(_mc_path(pool_id, d), d)
    path, document, read_meta = _mc_series_document(pool_id, d, as_of)
    rows, meta = _load_json_members(path, d, document=document)
    meta.update(read_meta)
    return rows, meta
