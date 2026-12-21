"""显式历史补件的共同读取校验，供重建编排和研究成员视图复用。"""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.unknown import Unknown, is_unknown

_SHA256 = re.compile(r"[0-9a-fA-F]{64}")


def _valid_sha256(value: Any) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def historical_pool_path(canonical: Path) -> Path:
    return canonical.with_name(f"{canonical.stem}.historical.json")


def historical_available_time(value: Any) -> datetime | Unknown:
    if not isinstance(value, str):
        return Unknown("可得时间缺少 ISO 时间戳")
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return Unknown("可得时间不是合法的 ISO 时间戳")
    if stamp.utcoffset() is None:
        return Unknown("可得时间缺少时区")
    return stamp


_LANE_ENGINES = {
    "st.scoring": "st",
    "bc.scoring": "bc",
    "ms.board_series": "ms",
    "lt.factors": "lt",
    "mt.factors": "mt",
}
_HISTORICAL_RUN_ID = re.compile(r"(st|bc|ms)-hist-.+")


def _lane_matches(lane: str, payload: dict[str, Any], run_id: str) -> bool:
    meta = payload.get("meta")
    meta = meta if isinstance(meta, dict) else {}
    purpose = meta.get("purpose")
    engine = meta.get("engine")
    engine_lane = _LANE_ENGINES.get(engine) if isinstance(engine, str) else None
    run = _HISTORICAL_RUN_ID.fullmatch(run_id)
    run_lane = run.group(1) if run else None
    return (
        purpose in (None, f"{lane}_historical_backfill")
        and engine_lane in (None, lane)
        and run_lane in (None, lane)
        and (purpose is not None or lane in (engine_lane, run_lane))
    )


def _source_manifest_error(
    day: date, source: dict[str, Any], *, bc_available: datetime | None = None
) -> str | None:
    from my_trader_pkg.intel.common.historical_pack import (
        HistoricalBackfillError,
        verify_sealed_backfill_manifest,
    )

    path = Path(str(source.get("path") or ""))
    if not path.is_absolute() or path.anchor.startswith("\\\\"):
        return "历史补件缺少本地来源包路径"
    try:
        manifest, _, _ = verify_sealed_backfill_manifest(
            path, day, expected_sha=source["sha256"], expected_file_sha=source["file_sha256"]
        )
    except (OSError, ValueError, RecursionError, HistoricalBackfillError) as exc:
        return f"历史补件来源包未验证：{exc}"
    source_id = source.get("pack_id")
    if source_id != (manifest.get("pack_id") or path.parent.name):
        return "历史补件来源包标识不符"
    scope = manifest["expected_scope"]
    if source.get("snapshot_id") and source["snapshot_id"] != scope.get("snapshot_id"):
        return "历史补件来源快照标识不符"
    # BC 历史写方沿用封存包的可得时刻，原件没有回补 computed_at。
    if bc_available is not None:
        source_available = historical_available_time(scope.get("historical_available_at"))
        if is_unknown(source_available) or source_available != bc_available:
            return "爱在冰川补件可得时间与封存来源不符"
        if "historical_available_at" in source:
            copied_available = historical_available_time(source["historical_available_at"])
            if is_unknown(copied_available) or copied_available != source_available:
                return "爱在冰川补件的来源可得时间抄录不符"
    return None


def historical_identity_error(lane: str, day: date, payload: Any) -> str | None:
    """核泳道、业务日、来源清单和各泳道业务摘要。"""
    if not isinstance(payload, dict):
        return "历史补件的 JSON 根必须是对象"
    dates = (day.isoformat(), day.strftime("%Y%m%d"))
    if payload.get("date") not in dates:
        return "历史补件业务日不符"
    entries = payload.get("entries")
    if not isinstance(entries, list) or any(
        not isinstance(entry, dict)
        or not isinstance(entry.get("code"), str)
        or not entry["code"].strip()
        for entry in entries
    ):
        return "历史补件 entries 或证券代码非法"
    if payload.get("conclusion_valid") is False or (
        not entries and payload.get("retract_guard") == "market_unavailable"
    ):
        return "历史补件是上游失败标记，无有效池结论"
    run_id = payload.get("run_id")
    if (
        payload.get("historical_backfill") is not True
        or payload.get("execution_blocked") is not True
        or payload.get("promotion_eligible") is not False
        or payload.get("run_kind") != "backfill"
        or not isinstance(run_id, str)
        or not run_id.strip()
    ):
        return "历史补件运行身份非法"
    available = historical_available_time(payload.get("historical_available_at"))
    if is_unknown(available):
        return f"历史补件{available.reason}"
    if not _lane_matches(lane, payload, run_id):
        return "历史补件泳道身份不明或不符"
    if lane != "bc" and payload.get("snapshot_id") != f"backfill:{run_id}":
        return "历史补件快照标识与运行标识不符"
    source = payload.get("source_pack")
    if (
        not isinstance(source, dict)
        or source.get("business_day") not in dates
        or not _valid_sha256(source.get("sha256"))
        or not _valid_sha256(source.get("file_sha256"))
    ):
        return "历史补件的来源包业务日或摘要非法"
    if lane != "bc":
        backfill = payload.get("backfill")
        if not isinstance(backfill, dict):
            return "历史补件缺少补算时间留痕"
        computed = historical_available_time(backfill.get("computed_at"))
        if is_unknown(computed) or computed != available:
            return "历史补件可得时间与补算时间不符"
        if lane == "st" and not all(
            isinstance(backfill.get(key), str) and backfill[key].strip()
            for key in ("operator", "reason")
        ):
            return "短线补件缺少回补留痕"

    try:
        if lane == "st":
            from my_trader_pkg.intel.st.pool_artifacts import payload_hash
        elif lane == "bc":
            from my_trader_pkg.intel.bc.pools import payload_hash
        elif lane == "ms":
            from my_trader_pkg.intel.ms.pools import payload_hash
        elif lane == "lt":
            from my_trader_pkg.intel.lt.pools import payload_hash
        elif lane == "mt":
            from my_trader_pkg.intel.mt.publication_contract import payload_hash
        else:
            raise ValueError(f"未知泳道：{lane}")
        if payload.get("payload_hash") != payload_hash(entries):
            return "历史补件业务载荷摘要不符"
    except (TypeError, ValueError, OverflowError, RecursionError):
        return "历史补件业务载荷不可计算摘要"
    return _source_manifest_error(day, source, bc_available=available if lane == "bc" else None)


def _historical_target(production_cfg: Any, sandbox_cfg: Any, src: Path) -> Path:
    """沙箱产物路径 → 生产侧 ``*.historical.json`` 目标路径（同相对目录、不同名）。"""
    rel = src.relative_to(Path(sandbox_cfg.data_dir))
    canonical = Path(production_cfg.data_dir) / rel
    return historical_pool_path(canonical)


def seal_historical(
    production_cfg: Any,
    sandbox_cfg: Any,
    *,
    src: Path,
    day: date,
    run_id: str,
    purpose: str,
    identity: dict[str, Any],
    extra: dict[str, Any],
) -> Path:
    """把沙箱规范产物发布为显式历史产物（原子封存，不覆盖已存在的产物）。"""
    payload = json.loads(src.read_text(encoding="utf-8"))
    target = _historical_target(production_cfg, sandbox_cfg, src)
    target.parent.mkdir(parents=True, exist_ok=True)
    product = dict(payload)
    product.update(
        {
            "date": day.isoformat(),
            "original_snapshot_id": payload.get("snapshot_id"),
            "snapshot_id": f"backfill:{run_id}",
            "historical_backfill": True,
            "historical_available_at": extra["computed_at"],
            "execution_blocked": True,
            "promotion_eligible": False,
            "run_kind": "backfill",
            "run_id": run_id,
            "backfill": extra,
            "source_pack": {
                "pack_id": identity["pack_id"],
                "path": str(identity["pack_path"]),
                "sha256": identity["pack_sha256"],
                "file_sha256": identity["pack_file_sha256"],
                "business_day": day.isoformat(),
                "snapshot_id": identity["snapshot_id"],
            },
            "meta": {
                **(payload.get("meta") if isinstance(payload.get("meta"), dict) else {}),
                "purpose": purpose,
                "snapshot_phase": "historical_backfill",
                "formal_sample": False,
            },
        }
    )
    # 长线规范文件没有业务摘要，历史封存时才绑定原 entries。
    if purpose == "lt_historical_backfill" and "payload_hash" not in product:
        from my_trader_pkg.intel.lt.pools import payload_hash

        product["payload_hash"] = payload_hash(product["entries"])
    atomic_write_json(target, product, overwrite=False)
    return target
