"""MS 只读双来源身份及状态归约，不改变各来源的选择规则。"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from pathlib import Path
import tomllib
from typing import Any


def _source_text(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def ms_daily_required(day: date, current_at: datetime | None, meta: dict[str, Any]) -> bool:
    """默认当前页在正式日扫描槽前只查看周腿；显式日期保留日腿应有性。"""
    from my_trader_pkg.common.project_schedule import slot_window, task_schedules
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    if not is_trading_day_strict(day):
        return False
    if current_at is None or day != current_at.date() or meta.get("exists"):
        return True
    try:
        path = Path(__file__).resolve().parents[2] / "configs" / "scheduled_tasks.toml"
        with path.open("rb") as handle:
            task = tomllib.load(handle)["tasks"]["mynautilustrader_intel_ms_scan"]
        return any(slot_window(spec, current_at) is not None for spec in task_schedules(task))
    except (OSError, KeyError, TypeError, ValueError) as exc:
        meta.update(degraded=True, load_error=f"MS 日扫描排程不可验证：{exc}")
        return True


def _leg(
    role: str, meta: dict[str, Any], rows: list[dict[str, Any]], day: date | None, required: bool
) -> dict[str, Any]:
    payload = meta.get("payload") or {}
    quality = payload.get("meta") or {}
    quality = quality if isinstance(quality, dict) else {}
    shadow = quality.get("shadow")
    env = payload.get("env")
    env = env if isinstance(env, dict) else {}
    flags = {
        key: env[key] if isinstance(env.get(key), bool) else None
        for key in ("daily_observation", "stage_uncertain", "stage_score_is_lower_bound")
    }
    status = meta.get("read_status")
    if status is None:
        status = (
            "MISSING"
            if not meta.get("exists")
            else "INVALID"
            if meta.get("load_error")
            else "STALE"
            if meta.get("note") == "stale"
            else "DEGRADED"
            if meta.get("degraded")
            else "VALID_NONEMPTY"
            if rows
            else "VALID_EMPTY"
        )
    invalid_identity = any(
        key in payload and payload[key] is not None and not isinstance(payload[key], str)
        for key in ("snapshot_id", "scan_id", "generated_at", "payload_hash")
    )
    if invalid_identity:
        status = "INVALID"
    return {
        "role": role,
        "required": required,
        "selected_source_date": day.isoformat() if day is not None else None,
        "source_date": meta.get("source_biz_date")
        or (
            day.isoformat()
            if day is not None and (status.startswith("VALID_") or status == "DEGRADED")
            else None
        ),
        "snapshot_id": _source_text(
            meta.get("snapshot_id") or payload.get("snapshot_id") or payload.get("scan_id")
        ),
        "sha256": meta.get("raw_sha256"),
        "payload_hash": _source_text(payload.get("payload_hash")),
        "source_generation": meta.get("source_generation"),
        "status": status,
        "available_at": _source_text(meta.get("historical_available_at"))
        or _source_text(meta.get("published_at"))
        or _source_text(payload.get("generated_at")),
        "generated_at": _source_text(payload.get("generated_at")),
        "degraded": bool(meta.get("degraded")),
        "execution_blocked": True
        if shadow is True
        or any(value is True for value in flags.values())
        or meta.get("read_as_of") is None
        or not status.startswith("VALID_")
        else meta.get("execution_blocked", payload.get("execution_blocked")),
        "shadow": shadow if isinstance(shadow, bool) else None,
        **flags,
        "read_only": meta.get("read_as_of") is None,
        "diagnostic_only": role == "weekly"
        and (
            meta.get("trend_week_status") in {"stale", "unknown"}
            or bool(meta.get("trend_failures"))
        ),
        "promotion_eligible": meta.get("promotion_eligible"),
        "historical_backfill": meta.get("historical_backfill"),
        "source_path": meta.get("source_path"),
        "error": "来源身份字段类型非法"
        if invalid_identity
        else meta.get("load_error") or (meta.get("note") if meta.get("degraded") else None),
        "rejected_sources": meta.get("trend_failures", []),
    }


def compose_ms(
    rows: list[dict[str, Any]],
    meta: dict[str, Any],
    trend_rows: list[dict[str, Any]],
    trend_meta: dict[str, Any],
    day: date,
    *,
    trend_day: date | None,
    daily_required: bool,
    weekly_required: bool,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """只归约已选定的腿；非法腿拒绝消费，有效另一腿保留展示。"""
    sources = [
        _leg("daily", meta, rows, day, daily_required),
        _leg("weekly", trend_meta, trend_rows, trend_day, weekly_required),
    ]
    by_code: dict[str, dict[str, Any]] = {}
    for source, members in zip(sources, (rows, trend_rows), strict=True):
        if source["status"] not in {"VALID_EMPTY", "VALID_NONEMPTY", "DEGRADED"} and not (
            source["status"] == "STALE" and source["diagnostic_only"]
        ):
            continue
        # 只有有效状态腿可给准入：过期诊断周线腿只作观察，不能把日线腿的
        # admitted=False 顶成 True，也不能单独抬高 admitted_n。
        authoritative = source["status"].startswith("VALID_")
        for raw_row in members:
            row = (
                {**raw_row, "admitted": False}
                if not authoritative and raw_row.get("admitted") is True
                else raw_row
            )
            code = str(row["code"])
            previous = by_code.get(code)
            chosen = (
                row
                if previous is None
                or row.get("admitted") is True
                and previous.get("admitted") is not True
                else previous
            )
            provenance = list(previous.get("composite_sources", [])) if previous else []
            provenance.append(
                {
                    "role": source["role"],
                    "snapshot_id": source["snapshot_id"],
                    "sha256": source["sha256"],
                    "admitted": row.get("admitted"),
                }
            )
            by_code[code] = {**chosen, "composite_sources": provenance}
    merged = [by_code[code] for code in sorted(by_code)]
    required = [source for source in sources if source["required"]]
    statuses = [source["status"] for source in required]
    if "INVALID" in statuses or "UNREADABLE" in statuses:
        status = "INVALID"
    elif statuses and all(s == "MISSING" for s in statuses):
        status = "MISSING"
    elif statuses and all(s == "STALE" for s in statuses):
        status = "STALE"
    elif any(not s.startswith("VALID_") for s in statuses):
        status = "DEGRADED"
    else:
        status = "VALID_NONEMPTY" if merged else "VALID_EMPTY"
    errors = [
        {"role": source["role"], "status": source["status"], "reason": source["error"]}
        for source in sources
        if source["error"] or source["required"] and not source["status"].startswith("VALID_")
    ]
    identity = {"hash_contract": "ms_ui_composite_v1", "sources": sources}
    meta.update(
        composite_sources=sources,
        composite_hash_contract=identity["hash_contract"],
        composite_sha256=hashlib.sha256(
            json.dumps(
                identity, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
        ).hexdigest(),
        source_sha256_role="daily",
        primary_source_date=sources[0]["source_date"],
        trend_source_date=sources[1]["source_date"],
        primary_source_path=sources[0]["source_path"],
        trend_source_path=sources[1]["source_path"],
        trend_read_status=sources[1]["status"],
        exists=bool(meta.get("exists") or trend_meta.get("exists")),
        empty=status == "VALID_EMPTY",
        read_status=status,
        degraded=not status.startswith("VALID_"),
        execution_blocked=True
        if not daily_required or any(source["execution_blocked"] is True for source in required)
        else False
        if all(source["execution_blocked"] is False for source in required)
        else None,
        read_only=not daily_required or all(source["read_only"] for source in required),
        source_errors=errors,
        # 另一腿仍有可读成员时保留局部展示，逐腿错误已在 source_errors 留痕；
        # 无成员且必需来源非法时透出真实错误；非必需来源不改变合成结论。
        load_error=next(
            (
                source["error"]
                for source in required
                if source["status"] in {"INVALID", "UNREADABLE"} and source["error"]
            ),
            None,
        )
        if status == "INVALID" and not merged
        else None,
    )
    if not sources[0]["source_date"]:
        meta.update(
            sla_state="缺失" if sources[0]["status"] == "MISSING" else "不可用",
            generated_at=trend_meta.get("generated_at"),
        )
    if errors:
        meta["note"] = (
            meta.get("note") or trend_meta.get("note") or "ms_composite_partial_or_unavailable"
        )
    if sources[0]["status"] == "MISSING" and sources[1]["source_date"]:
        meta["note"] = (
            f"当日日线池缺失，仅展示趋势池历史快照（{sources[1]['source_date']}），不代表当日生产成功"
        )
    if not daily_required:
        meta["note"] = "当前查看时段仅展示周趋势快照，不代表当日日扫描成功"
    for key in ("expected_trend_source_date", "trend_week_status", "trend_schedule_error"):
        if key in trend_meta:
            meta[key] = trend_meta[key]
    meta["source_path"] = ";".join(str(source["source_path"] or "") for source in sources)
    return merged, meta
