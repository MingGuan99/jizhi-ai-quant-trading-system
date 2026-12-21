"""ms.scan 质量/缺口字段 → UI meta 投影 (A5-01 / 路线 A).

从 ``pools_ui_registry`` 下沉 (python_large_files 棘轮): 只做纯字段归一, 无 IO。
"""

from __future__ import annotations

from typing import Any


def _project_ms_primary_quality(meta: dict[str, Any]) -> None:
    """分开保留板侧维度状态与合并后的可用性，旧文件缺证据时标未知。"""
    payload = (
        {} if meta.get("load_error") or meta.get("note") == "stale" else meta.get("payload") or {}
    )
    raw_dims = payload.get("missing_file_dimensions")
    dimensions = (
        raw_dims
        if isinstance(raw_dims, list) and all(isinstance(item, str) for item in raw_dims)
        else None
    )
    # A5-01: upstream_gaps 是 ms 侧唯一诚实的上游缺口信号, 必须投影给 UI 读面。
    raw_gaps = payload.get("upstream_gaps")
    gaps = (
        raw_gaps
        if isinstance(raw_gaps, list) and all(isinstance(item, str) for item in raw_gaps)
        else None
    )
    raw_pack = payload.get("market_input_pack")
    raw_optional = payload.get("optional_missing_dimensions")
    optional_dims = (
        raw_optional
        if isinstance(raw_optional, list) and all(isinstance(item, str) for item in raw_optional)
        else None
    )
    raw_lhb_status = payload.get("lhb_status")
    raw_lhb_available = payload.get("lhb_available")
    # 路线 A：ms 真实存在的快照/缺口字段逐键投影；ST 专有字段不在此合成。
    raw_phase = payload.get("snapshot_id")
    snapshot_phase = (
        raw_phase if raw_phase in ("preopen", "daily_observation", "midday", "close") else None
    )
    composite = meta.get("composite_sources")
    leg = composite[0] if isinstance(composite, list) and composite else None
    leg_shadow = leg.get("shadow") if isinstance(leg, dict) else None
    payload_meta = payload.get("meta")
    if isinstance(leg_shadow, bool):
        shadow: bool | None = leg_shadow
    elif isinstance(payload_meta, dict) and isinstance(payload_meta.get("shadow"), bool):
        shadow = payload_meta["shadow"]
    else:
        shadow = None
    meta.update(
        missing_file_dimensions=dimensions,
        upstream_gaps=gaps,
        market_input_pack=raw_pack if isinstance(raw_pack, dict) else None,
        optional_missing_dimensions=optional_dims,
        lhb_status=raw_lhb_status if isinstance(raw_lhb_status, str) else None,
        lhb_available=raw_lhb_available if isinstance(raw_lhb_available, bool) else None,
        snapshot_phase=snapshot_phase,
        shadow=shadow,
    )
    # 质量状态只由真降级 (degraded / missing_file_dimensions) 决定; SW1/lhb 属
    # MS-03/MS-06b 裁决缺口, 只可见不翻 degraded (否则 UI 每天 degraded)。
    if dimensions or payload.get("degraded") is True:
        meta["degraded"] = True
        quality_status = "degraded"
    elif dimensions == [] and payload.get("degraded") is False:
        quality_status = "complete"
    else:
        quality_status = "unknown"
    meta["primary_quality_status"] = quality_status
    meta["quality_status"] = quality_status


__all__ = ["MS_META_KEYS", "_project_ms_primary_quality"]

# ms.scan 质量/缺口字段的 UI 白名单 (catalog 与 registry 单源)。
MS_META_KEYS = (
    "primary_quality_status",
    "missing_file_dimensions",
    "quality_status",
    "upstream_gaps",
    "optional_missing_dimensions",
    "lhb_status",
    "lhb_available",
    "snapshot_phase",
    "shadow",
    "market_input_pack",
)
