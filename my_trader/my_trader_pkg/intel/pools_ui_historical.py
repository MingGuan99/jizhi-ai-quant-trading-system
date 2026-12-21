"""股票池成员的显式历史补件与周批窗口选择。"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import date, datetime, timedelta
import tomllib
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.historical_pool_artifacts import (
    historical_available_time,
    historical_identity_error,
    historical_pool_path,
)
from my_trader_pkg.intel.source_registry import _latest_weekly_upstream_day

logger = logging.getLogger(__name__)


def _load_historical_members(
    path: Path, day: date, lane: str, *, cutoff: datetime | None = None
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.common.tz_utils import as_cn
    from my_trader_pkg.intel.pools_ui import now_cn
    from my_trader_pkg.intel.pools_ui_members import _load_json_members

    rows, meta = _load_json_members(path, day)
    payload = meta.get("payload") or {}
    error = meta.get("load_error") or historical_identity_error(lane, day, payload)
    if error:
        meta.update(
            note=f"{lane}_historical_unverified", degraded=True, empty=True, load_error=error
        )
        return [], meta
    available = historical_available_time(payload["historical_available_at"])
    if is_unknown(available):
        meta.update(
            note=f"{lane}_historical_unverified",
            degraded=True,
            empty=True,
            load_error=available.reason,
        )
        return [], meta
    # RD-V2-01：补件可见性按请求时点判定，不用查看时墙钟；显式 PIT 请求不得看到未来补件。
    request_at = as_cn(cutoff) if cutoff is not None else as_cn(now_cn())
    if available > request_at:
        meta.update(
            note=f"{lane}_historical_not_available",
            degraded=True,
            empty=True,
            historical_available_at=payload["historical_available_at"],
            read_as_of=request_at.isoformat(),
        )
        return [], meta
    meta.update(
        historical_backfill=True,
        historical_available_at=payload["historical_available_at"],
        run_kind=payload["run_kind"],
        run_id=payload["run_id"],
        snapshot_id=payload["snapshot_id"],
        execution_blocked=True,
        promotion_eligible=False,
        source_pack=payload["source_pack"],
        source_biz_date=day.isoformat(),
        generated_at=payload["historical_available_at"],
        generated_at_source="historical_available_at",
        source_sha256=meta.get("raw_sha256"),
        read_as_of=request_at.isoformat(),
        sla_state="缺失",
        note=f"{lane}_historical_backfill",
    )
    return rows, meta


def _latest_trading_weekly_upstream_day(day: date) -> date | None:
    """沿既有周五锚选择实际开市的最新周批。"""
    from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

    candidate = _latest_weekly_upstream_day(day)
    while not is_trading_day_strict(candidate):
        previous = previous_trading_day(candidate)
        if previous >= candidate or not is_trading_day_strict(previous):
            return None
        candidate = _latest_weekly_upstream_day(previous)
    return candidate


def _ms_expected_trend_anchor(
    expected: date | None, current_at: datetime | None
) -> date | None | Unknown:
    from my_trader_pkg.common.project_schedule import slot_window, task_schedules

    if expected is None or current_at is None or current_at.date() != expected:
        return expected
    try:
        path = Path(__file__).resolve().parents[2] / "configs" / "scheduled_tasks.toml"
        with path.open("rb") as handle:
            task = tomllib.load(handle)["tasks"]["mynautilustrader_intel_ms_trend"]
        if not isinstance(task, dict):
            raise TypeError("MS 趋势周批任务必须是表")
        scheduled = any(slot_window(spec, current_at) is not None for spec in task_schedules(task))
    except (OSError, KeyError, TypeError, ValueError) as exc:
        return Unknown(f"MS 趋势周批排程不可用：{exc}")
    return (
        expected if scheduled else _latest_trading_weekly_upstream_day(expected - timedelta(days=1))
    )


def _ms_trend_visible_success(
    cfg: IntelConfig,
    expected: date,
    cutoff: datetime | None,
    rows: list[dict[str, Any]],
    meta: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """选截止时点已发布且通过既有完整性校验的最新同日成功原件。"""
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash
    from my_trader_pkg.intel.pools_ui_members import _load_json_members
    from my_trader_pkg.intel.pools_ui_registry import _verify_dated_projection

    if cutoff is not None and cutoff.utcoffset() is None:
        return rows, meta
    canonical = ms_pool_file_path(cfg, "trend", expected)
    selected_time = historical_available_time((meta.get("payload") or {}).get("generated_at"))
    valid = meta.get("read_status") in {"VALID_EMPTY", "VALID_NONEMPTY"}
    for snapshot in canonical.parent.glob(f"{canonical.stem}.success.*.json"):
        candidate_rows, candidate = _load_json_members(snapshot, expected)
        artifact = candidate.get("payload") or {}
        identity = snapshot.stem.removeprefix(f"{canonical.stem}.success.")
        if len(identity) == 32:
            identity_valid = (
                all(c in "0123456789abcdef" for c in identity)
                and artifact.get("snapshot_id") == identity
            )
        else:
            # 无事件标识的旧原件用内容摘要命名并核对原始字节。
            identity_valid = (
                len(identity) == 64
                and all(c in "0123456789abcdef" for c in identity)
                and candidate.get("raw_sha256") == identity
            )
        if not identity_valid or not _verify_dated_projection(
            candidate, expected, None, payload_hash, require_digest=True
        ):
            logger.warning("周趋势历史成功原件身份或摘要不可核验: %s", snapshot.name)
            candidate.update(
                read_status="INVALID",
                degraded=True,
                execution_blocked=True,
                promotion_eligible=False,
                trend_week_status="unreadable",
                note="周趋势历史原件身份或摘要不可核验",
                load_error=f"周趋势历史原件身份或摘要不可核验: {snapshot.name}",
            )
            return [], candidate
        stamp = historical_available_time(candidate["payload"].get("generated_at"))
        if is_unknown(stamp):
            continue
        if cutoff is not None and stamp > cutoff:
            continue
        if (
            valid
            and meta.get("source_biz_date") == expected.isoformat()
            and not is_unknown(selected_time)
            and stamp <= selected_time
        ):
            continue
        rows, meta, selected_time, valid = candidate_rows, candidate, stamp, True
    return rows, meta


def _ms_retained_source_valid(meta: dict[str, Any]) -> bool:
    """对实际保留来源先验完整载荷，旧件同样必须有摘要。"""
    from my_trader_pkg.intel.ms.pools import payload_hash
    from my_trader_pkg.intel.pools_ui_registry import _verify_dated_projection

    if not meta.get("source_path") or not meta.get("source_biz_date"):
        return True
    payload = meta.get("payload") or {}
    identity = payload.get("snapshot_id")
    if "snapshot_id" in payload and not (
        isinstance(identity, str)
        and len(identity) == 32
        and all(c in "0123456789abcdef" for c in identity)
    ):
        return False
    source_day: date | Unknown
    try:
        source_day = date.fromisoformat(meta["source_biz_date"])
    except (TypeError, ValueError) as exc:
        logger.warning("周趋势保留来源业务日不可核验: %s", exc)
        source_day = Unknown(f"周趋势保留来源业务日不可核验: {exc}")
    if is_unknown(source_day):
        return False
    verified = dict(meta)
    _verify_dated_projection(verified, source_day, None, payload_hash, require_digest=True)
    return verified.get("read_status") in {"VALID_EMPTY", "VALID_NONEMPTY", "DEGRADED"}


def _ms_trend_after_input_failure(
    cfg: IntelConfig,
    expected: date | None,
    cutoff: datetime | None,
    rows: list[dict[str, Any]],
    meta: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """按时点叠加周批失败收据，周池成员仍由既有签验读口选择。"""
    from my_trader_pkg.intel.ms.trend_engine import MS_TREND_FAILURE_REASONS, ms_trend_failure_path
    from my_trader_pkg.intel.pools_ui_members import _load_ms_trend_members

    if expected is None:
        return rows, meta
    # 先完整核验当前周件，再判断其可得时间；未来坏件不能以 STALE 跳过。
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash
    from my_trader_pkg.intel.pools_ui_members import _load_json_members
    from my_trader_pkg.intel.pools_ui_registry import _verify_dated_projection

    canonical = ms_pool_file_path(cfg, "trend", expected)
    if canonical.exists():
        _, current = _load_json_members(canonical, expected)
        current_payload = current.get("payload") or {}
        identity = current_payload.get("snapshot_id")
        modern = "snapshot_id" in current_payload
        identity_valid = not modern or (
            isinstance(identity, str)
            and len(identity) == 32
            and all(c in "0123456789abcdef" for c in identity)
        )
        # 新版件，或同周留有新写入端成功原件时，正式件必须带可核验摘要，删去身份与
        # 摘要不能冒充旧版件；纯旧版件交既有读口按有摘要才校验处理。
        digest_required = modern or any(canonical.parent.glob(f"{canonical.stem}.success.*.json"))
        if digest_required and (
            not identity_valid
            or not _verify_dated_projection(
                current, expected, None, payload_hash, require_digest=True
            )
        ):
            current.update(
                read_status="INVALID",
                degraded=True,
                execution_blocked=True,
                promotion_eligible=False,
                trend_week_status="unreadable",
                note="周趋势当前原件身份或摘要不可核验",
                load_error="周趋势当前原件的身份或载荷摘要不可核验",
            )
            return [], current
    if meta.get("read_status") in {"INVALID", "UNREADABLE"}:
        meta = dict(meta)
        meta.update(
            read_status="INVALID",
            degraded=True,
            execution_blocked=True,
            promotion_eligible=False,
        )
        meta["note"] = meta.get("note") or "周趋势原件不可核验"
        return [], meta
    payload = meta.get("payload") or {}
    if meta.get("read_status") in {"VALID_EMPTY", "VALID_NONEMPTY"} and "snapshot_id" in payload:
        identity = payload.get("snapshot_id")
        identity_valid = (
            isinstance(identity, str)
            and len(identity) == 32
            and all(c in "0123456789abcdef" for c in identity)
        )
        source_day = date.fromisoformat(meta.get("source_biz_date") or expected.isoformat())
        verified = dict(meta)
        if not identity_valid or not _verify_dated_projection(
            verified, source_day, cutoff, payload_hash, require_digest=True
        ):
            meta = dict(meta)
            meta.update(
                read_status="INVALID",
                degraded=True,
                execution_blocked=True,
                promotion_eligible=False,
                trend_week_status="unreadable",
                note="周趋势当前原件身份或摘要不可核验",
                load_error="新版周趋势原件的事件标识或载荷摘要无效",
            )
            return [], meta
    rows, meta = _ms_trend_visible_success(cfg, expected, cutoff, rows, meta)
    if meta.get("read_status") in {"INVALID", "UNREADABLE"}:
        return [], meta
    path = ms_trend_failure_path(cfg, expected)
    candidates: list[tuple[datetime, bytes, str]] = []
    invalid = cutoff is not None and cutoff.utcoffset() is None
    diagnostic = "查询截止时点缺少时区" if invalid else None
    seen: set[str] = set()
    observed_at: datetime | Unknown | None = None
    item = path
    try:
        paths = list(path.parent.glob(f"{path.stem}.*.json"))
        if path.exists():
            paths.append(path)
        for item in paths:
            raw = item.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            if digest in seen:
                continue
            seen.add(digest)
            receipt = json.loads(raw)
            if not isinstance(receipt, dict) or receipt.get("date") != expected.isoformat():
                raise ValueError(f"业务日无法核验: {item.name}")
            reason = receipt.get("reason")
            observed_at = historical_available_time(receipt.get("generated_at"))
            if (
                not isinstance(reason, str)
                or reason not in MS_TREND_FAILURE_REASONS
                or is_unknown(observed_at)
            ):
                raise ValueError(f"时点或原因无法核验: {item.name}")
            if cutoff is None or (not invalid and observed_at <= cutoff):
                candidates.append((observed_at, raw, reason))
    except (OSError, ValueError) as exc:
        logger.warning("周趋势失败收据不可核验: %s", exc)
        invalid = True
        diagnostic = f"{item.name}: {exc}"
    if not invalid and not candidates:
        return rows, meta
    if invalid:
        raw, reason = b"", None
        observed_at = None
    else:
        observed_at, raw, reason = max(candidates, key=lambda entry: entry[0])

    payload = meta.get("payload") or {}
    published_at = historical_available_time(payload.get("generated_at"))
    if (
        meta.get("read_status") in {"VALID_EMPTY", "VALID_NONEMPTY"}
        and payload.get("date") in {expected.isoformat(), expected.strftime("%Y%m%d")}
        and not is_unknown(published_at)
        and observed_at is not None
        and published_at > observed_at
        and (cutoff is None or published_at <= cutoff)
    ):
        return rows, meta

    retained_rows, retained = rows, dict(meta)
    if (cutoff is None or cutoff.utcoffset() is not None) and not (
        retained.get("source_biz_date") == expected.isoformat()
        and retained.get("read_status") in {"VALID_EMPTY", "VALID_NONEMPTY"}
    ):
        before = expected
        while True:
            retained_rows, retained = _load_ms_trend_members(cfg, before, current_at=cutoff)
            if not _ms_retained_source_valid(retained):
                retained.update(
                    read_status="INVALID",
                    degraded=True,
                    execution_blocked=True,
                    promotion_eligible=False,
                    note="周趋势保留原件身份或摘要不可核验",
                )
                return [], retained
            retained_day = retained.get("source_biz_date")
            source_payload = retained.get("payload") or {}
            if not retained_day or (
                not source_payload.get("degraded")
                and source_payload.get("conclusion_valid") is not False
            ):
                break
            before = date.fromisoformat(retained_day) - timedelta(days=1)
    # 摘要强制只用于失败后保留的旧周池；无失败收据时旧版周件沿既有读口。
    if not _ms_retained_source_valid(retained):
        retained.update(
            read_status="INVALID",
            degraded=True,
            execution_blocked=True,
            promotion_eligible=False,
            note="周趋势保留原件身份或摘要不可核验",
        )
        return [], retained
    note = MS_TREND_FAILURE_REASONS[reason] if reason is not None else "周趋势失败收据不可核验"
    retained.update(
        expected_trend_source_date=expected.isoformat(),
        trend_week_status="input_failed",
        note=note,
        read_status="DEGRADED",
        degraded=True,
        execution_blocked=True,
        promotion_eligible=False,
        failure_receipt_error=diagnostic,
        trend_failures=[
            {
                "source_date": expected.isoformat(),
                "sha256": hashlib.sha256(raw).hexdigest() if raw else None,
                "status": "DEGRADED",
                "reason": note,
            },
            *retained.get("trend_failures", []),
        ],
    )
    return [{**row, "admitted": False, "needs_review": True} for row in retained_rows], retained


def _load_weekly_primary(
    cfg: IntelConfig,
    d: date,
    lane: str,
    *,
    include_historical: bool,
    cutoff: datetime | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.lt.pools import lt_pool_file_path
    from my_trader_pkg.intel.mt.pools import mt_pool_file_path
    from my_trader_pkg.intel.pools_ui_members import _load_json_members
    from my_trader_pkg.intel.pools_ui_registry import _load_mt_primary

    def canonical(day: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        if lane == "lt":
            return _load_json_members(lt_pool_file_path(cfg, "primary", day), day)
        return _load_mt_primary(cfg, day)

    rows, meta = canonical(d)
    if meta.get("exists"):
        return rows, meta
    weekly_day = _latest_trading_weekly_upstream_day(d)
    if weekly_day is None:
        return rows, meta
    if weekly_day != d:
        weekly_rows, weekly_meta = canonical(weekly_day)
        if weekly_meta.get("exists"):
            weekly_meta["source_biz_date"] = weekly_day.isoformat()
            return weekly_rows, weekly_meta
    if include_historical:
        path_of = lt_pool_file_path if lane == "lt" else mt_pool_file_path
        historical = historical_pool_path(path_of(cfg, "primary", weekly_day))
        if historical.exists():
            return _load_historical_members(historical, weekly_day, lane, cutoff=cutoff)
    return rows, meta
