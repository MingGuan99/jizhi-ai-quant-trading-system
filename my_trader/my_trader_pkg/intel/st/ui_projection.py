"""短线核心池沿用（首签故障或上一业务日初筛缺失）时的研究只读投影。"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any, Callable

from my_trader_pkg.intel.pool_universe_provider import load_universe


def project_review_failure(
    signed: Any,
    rows: list[dict[str, Any]],
    meta: dict[str, Any],
    cfg: Any,
    member_base: Callable[..., dict[str, Any]],
    observe_only_fields: Callable[[Any], dict[str, Any]],
    *,
    as_of: datetime,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if signed.status.value != "DEGRADED":
        meta.update(degraded=True, empty=True, note="st_core_signature_unreadable")
        return [], meta
    latest = signed.latest_publication.get("provenance")
    latest = latest if isinstance(latest, dict) else signed.provenance
    latest_id = latest.get("snapshot_id") if isinstance(latest, dict) else None
    try:
        latest_day = date.fromisoformat(str(latest.get("biz_date")))
    except (AttributeError, ValueError):
        latest_day = None

    def unreadable() -> tuple[list[dict[str, Any]], dict[str, Any]]:
        meta.update(degraded=True, empty=True, note="st_core_signature_unreadable")
        return [], meta

    if not isinstance(latest_id, str) or latest_day is None:
        return unreadable()
    diagnostic = (
        signed
        if signed.provenance.get("snapshot_id") == latest_id
        else load_universe(
            "st_core",
            latest_day,
            as_of=as_of,
            selection="snapshot",
            snapshot_id=latest_id,
            data_dir=cfg.data_dir,
        )
    )
    diagnostic_meta = diagnostic.payload.get("meta")
    diagnostic_meta = diagnostic_meta if isinstance(diagnostic_meta, dict) else {}
    retained = diagnostic_meta.get("retained_core")
    retained = retained if isinstance(retained, dict) else {}
    review_unavailable = diagnostic_meta.get("review_unavailable") is True
    carry_reason = diagnostic_meta.get("carry_reason")
    env_carry = (
        not review_unavailable
        and diagnostic_meta.get("env_missing") is True
        and isinstance(carry_reason, str)
        and carry_reason.startswith("env_")
    )
    reason = (
        diagnostic_meta.get("review_failure_reason")
        if review_unavailable
        else f"上一业务日初筛无有效结论（{carry_reason}）"
        if env_carry
        else None
    )
    source_day = retained.get("source_biz_date")
    source_id = retained.get("source_snapshot_id")
    source_valid = source_day is None and source_id is None
    source_codes: set[str] = set()
    if isinstance(source_day, str) and isinstance(source_id, str):
        try:
            source_date = date.fromisoformat(source_day)
        except ValueError:
            source_date = None
        valid_id = (
            source_date is not None
            and re.fullmatch(
                rf"st_core_{source_date:%Y%m%d}(?:__r\d+)?__v_[A-Za-z0-9_]+", source_id
            )
            is not None
        )
        if valid_id and source_date is not None:
            try:
                source = load_universe(
                    "st_core",
                    source_date,
                    as_of=as_of,
                    selection="snapshot",
                    snapshot_id=source_id,
                    data_dir=cfg.data_dir,
                )
            except ValueError:
                source = None
            if source is not None:
                source_valid = (
                    source.usable
                    and source.provenance.get("biz_date") == source_day
                    and source.provenance.get("snapshot_id") == source_id
                )
                if source_valid:
                    source_codes = {
                        entry["code"]
                        for entry in source.entries
                        if entry.get("final", {}).get("admitted") is True
                    }
    entries = list(diagnostic.entries)
    codes = [entry.get("code") for entry in entries]
    valid = (
        diagnostic.status.value == "DEGRADED"
        and diagnostic.conclusion_valid is False
        and diagnostic.provenance.get("snapshot_id") == latest_id
        and (review_unavailable or env_carry)
        and diagnostic_meta.get("execution_blocked") is True
        and diagnostic_meta.get("carried_forward", source_day is not None)
        is (source_day is not None)
        and isinstance(reason, str)
        and bool(reason.strip())
        and source_valid
        and (source_day is not None or not entries)
        and all(isinstance(code, str) and code in source_codes for code in codes)
        and all(
            entry.get("final", {}).get("admitted") is False
            and entry.get("final", {}).get("needs_review") is True
            for entry in entries
        )
    )
    if not valid:
        return unreadable()

    active = {row["code"]: row for row in rows}
    rows = [
        member_base(
            entry["code"],
            {
                **active[entry["code"]],
                **entry["final"],
                **observe_only_fields(True),
                "admitted": False,
                "needs_review": True,
            },
        )
        for entry in entries
        if entry["code"] in active
    ]
    meta.update(
        exists=True,
        empty=not rows,
        degraded=True,
        read_status="DEGRADED",
        conclusion_valid=False,
        source_path=str(diagnostic.path),
        generated_at=diagnostic.payload.get("generated_at"),
        snapshot_id=latest_id,
        source_biz_date=source_day,
        retained_core_source_date=source_day,
        retained_core_snapshot_id=source_id,
        env_stage=diagnostic_meta.get("env_stage"),
        review_unavailable=review_unavailable,
        review_failure_reason=str(reason).strip(),
        review_pending=True,
        execution_blocked=True,
        promotion_eligible=False,
        carried_forward=source_day is not None,
        carry_reason=carry_reason if isinstance(carry_reason, str) else None,
        carry_source_date=source_day,
        carried_trading_days=diagnostic_meta.get("carried_trading_days"),
        carry_limit_trading_days=diagnostic_meta.get("carry_limit_trading_days"),
        carry_stale_source_date=retained.get("stale_source_biz_date"),
        note="st_core_review_unavailable" if review_unavailable else "st_core_carried_forward",
        degrade_reasons=[str(reason).strip()],
    )
    return rows, meta


def _real_core_summary(signed: Any) -> dict[str, Any]:
    """当日真实生产作战清单不是有效结论时的展示摘要（状态 / 原因 / 原件路径与条目）。

    裁决（总控 2026-11-27）：降级件本身没有结论，照样展示事后补评，但同一处必须看得到
    「当日真实生产件：降级（原因）」并能展开原件，不得让人误以为当日没有生产件。
    """
    payload = signed.payload if isinstance(signed.payload, dict) else {}
    raw_meta = payload.get("meta")
    meta = raw_meta if isinstance(raw_meta, dict) else {}
    reason = (
        meta.get("review_failure_reason")
        or (
            f"环境读数 {meta['env_status']}"
            if meta.get("env_status") not in (None, "valid")
            else ""
        )
        or signed.note
        or signed.status.value
    )
    entries = [
        {
            "code": str(entry.get("code") or ""),
            "admitted": (entry.get("final") or {}).get("admitted"),
            "notes": str((entry.get("final") or {}).get("notes") or "")[:80],
        }
        for entry in signed.entries
        if isinstance(entry, dict)
    ][:20]
    return {
        "status": signed.status.value,
        "reason": str(reason)[:160],
        "path": str(signed.path) if signed.path else None,
        "snapshot_id": signed.provenance.get("snapshot_id"),
        "generated_at": payload.get("generated_at"),
        "conclusion_valid": payload.get("conclusion_valid"),
        "entries": entries,
    }


def _real_review_failure_summary(cfg: Any, d: date) -> dict[str, Any] | None:
    """当日生产首签只落了故障收据（无评审产物）时的展示摘要。"""
    import json

    path = cfg.st_dir / "reviews" / f"st_review_failure_{d:%Y%m%d}.json"
    if not path.exists():
        return None
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
        reason = receipt.get("reason") if isinstance(receipt, dict) else None
    except (OSError, ValueError):
        reason = None
    return {
        "status": "REVIEW_FAILED",
        "reason": str(reason or "首签故障收据不可读")[:160],
        "path": str(path),
        "snapshot_id": None,
        "generated_at": None,
        "conclusion_valid": False,
        "entries": [],
    }


def load_st_historical_layer(
    cfg: Any,
    d: date,
    layer: str,
    *,
    include_posthoc: bool,
    load_json_members: Callable[..., tuple[list[dict[str, Any]], dict[str, Any]]],
    project_members: Callable[[list[Any], Any], list[dict[str, Any]]],
    as_of: datetime,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """st.watch / st.core 历史日：按日文件读（常驻表无历史版本，绝不冒充今天成员）。

    顺序 = 真实生产按日产物优先（watch = 当日首签 ``reviews/st_review_D.json``；core =
    ``load_universe`` 选中的有效发布版本）→ 缺席才回退一次性事后补评产物（裁决 r125，
    标「事后补评，非当时结论」，身份不符即 fail-closed）→ 都没有如实 unavailable。
    """
    from my_trader_pkg.intel.st import posthoc_artifacts as posthoc

    real_status: dict[str, Any] = {}
    if layer == "watch":
        real = posthoc.real_review_path(cfg, d)
        if real.exists():
            rows, meta = load_json_members(real, d)
            if not meta.get("load_error") and meta.get("note") != "stale":
                meta.update(note=posthoc.DAILY_FILE_NOTE, read_only=True)
                return rows, meta
        failure = _real_review_failure_summary(cfg, d)
        if failure is not None:
            real_status = {"real_production": failure}
    else:
        signed = load_universe("st_core", d, as_of=as_of, selection="as_of", data_dir=cfg.data_dir)
        if signed.usable:
            meta = {
                "exists": True,
                "empty": not signed.entries,
                "degraded": False,
                "source_path": str(signed.path),
                "generated_at": signed.payload.get("generated_at"),
                "snapshot_id": signed.provenance.get("snapshot_id"),
                "conclusion_valid": True,
                "note": posthoc.DAILY_FILE_NOTE,
                "read_only": True,
            }
            return project_members(list(signed.entries), signed.payload), meta
        if signed.status.value != "MISSING":
            # 当日真实产物存在但不是有效结论：回退展示时如实带出，不让补评冒充当日唯一产物
            real_status = {"real_production": _real_core_summary(signed)}
    kind = posthoc.KIND_REVIEW if layer == "watch" else posthoc.KIND_CORE
    path = posthoc.posthoc_path(cfg, kind, d)
    if include_posthoc and path.exists():
        rows, meta = load_json_members(path, d)
        if not posthoc.apply_posthoc_meta(kind, d, meta):
            rows = []
        meta.update(real_status)
        return rows, meta
    return [], {
        "exists": False,
        "empty": True,
        "degraded": True,
        "source_path": str(cfg.db_path),
        "note": "historical_snapshot_unavailable",
        **real_status,
    }
