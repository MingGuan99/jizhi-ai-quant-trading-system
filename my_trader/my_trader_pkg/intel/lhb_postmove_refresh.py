"""龙虎榜后验盘后刷新。按上榜日保存扫描覆盖，按交易日安排后验确认。"""

from __future__ import annotations

import time
import uuid
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from my_trader_pkg.intel import fetchers_lhb_postmove as fetcher
from my_trader_pkg.intel import raw_archive, source_registry
from my_trader_pkg.market.trading_session import (
    add_trading_days,
    calendar_degraded_for,
    is_trading_day_strict,
    next_trading_day,
    previous_trading_day,
)

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

SOURCE = "lhb_postmove"
_EMPTY_COUNTS = {"fetched": 0, "accepted": 0, "written": 0, "rejected": 0}


def _refresh_after(day: date, as_of: date, *, has_missing: bool) -> date | None:
    """到期和次交易日各取一次；确认后仍有缺值，继续等待晚到数据。"""
    if has_missing:
        return next_trading_day(as_of)
    for window in fetcher.WINDOWS:
        maturity = add_trading_days(day, window)
        if maturity > as_of:
            return maturity
        confirmation = next_trading_day(maturity)
        if confirmation > as_of:
            return confirmation
    return None


def _scan_day(st: IntelStore, cfg: IntelConfig, day: date, as_of: date) -> dict[str, Any]:
    receipt: dict[str, Any] = dict(_EMPTY_COUNTS)
    try:
        rows = source_registry.retry_call(
            source_registry.SOURCES[SOURCE],
            lambda: fetcher.fetch_lhb_postmove(day, day=day, as_of=as_of),
        )
    except fetcher.LhbPostmoveFetcherError as exc:
        return dict(
            receipt,
            status="failed",
            reason=exc.reason,
            note=str(exc),
            silent_empty=exc.reason == fetcher.FAIL_REASON_EMPTY_DAY,
        )
    except Exception as exc:
        return dict(receipt, status="failed", reason="fetch_failed", note=str(exc))
    receipt["fetched"] = len(rows)
    if not rows:
        proof = getattr(rows, "empty_coverage", {}).get(day)
        if not proof:
            return dict(receipt, status="failed", reason="silent_empty", silent_empty=True)
        return dict(receipt, status="empty", empty_proof=proof, next_refresh=None)
    archive = raw_archive.archive_raws_receipt(cfg, SOURCE, day, list(rows))
    if archive.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
        return dict(
            receipt,
            status="failed",
            reason="raw_archive_failed",
            archive=archive,
            rejected=len(rows),
        )
    windows = fetcher.summarize_postmove_rows(rows)
    next_refresh = _refresh_after(day, as_of, has_missing=bool(windows["missing"]))
    return dict(
        receipt,
        status="data",
        windows=windows,
        next_refresh=next_refresh,
        _panel_rows=fetcher.to_panel_rows(rows),
    )


def refresh_lhb_postmove(st: IntelStore, cfg: IntelConfig, today: date) -> dict[str, Any]:
    started = time.perf_counter()
    previous = st.get_watermark(SOURCE)
    examined: dict[str, dict[str, Any]] = {}
    attempted = []
    generations: dict[date, str] = {}
    saved, due, old_rows = st.lhb_postmove_scan_plan(today)
    since = (saved + timedelta(days=1)) if saved else (previous or previous_trading_day(today))
    candidates = (
        due | old_rows | {since + timedelta(days=n) for n in range((today - since).days + 1)}
    )
    # 即使之前已完成，同日重新执行仍能幂等补正已发布的当日面板。
    candidates.add(today)
    for day in sorted(candidates):
        stamp = day.isoformat()
        if calendar_degraded_for(day):
            examined[stamp] = {"status": "failed", "reason": "trading_calendar_unavailable"}
            break
        if not is_trading_day_strict(day):
            examined[stamp] = {"status": "skipped", "reason": "non_trading_day"}
            continue
        if not fetcher.ready_to_collect(day, as_of=today):
            examined[stamp] = {"status": "skipped", "reason": "before_publication"}
            continue
        expected = st.lhb_postmove_scan_generation(day)
        generation = uuid.uuid4().hex
        receipt = _scan_day(st, cfg, day, today)
        status = receipt["status"]
        next_refresh = today if status == "failed" else receipt.pop("next_refresh")
        if status in {"data", "empty"}:
            written, rejected, saved_status = st.write_lhb_postmove_scan(
                receipt.pop("_panel_rows", []),
                day,
                today,
                next_refresh,
                empty=status == "empty",
                expected_generation=expected,
                generation=generation,
            )
            receipt.update(accepted=written, written=written, rejected=rejected)
            if saved_status == "superseded":
                status = "skipped"
                receipt.update(status=status, reason="superseded")
                next_refresh = None
            elif saved_status == "empty_conflicts_with_existing_rows" or rejected:
                status = "failed"
                receipt.update(
                    status=status, reason=saved_status if not rejected else "rows_rejected"
                )
                next_refresh = today
        else:
            if not st.record_lhb_postmove_scan(
                day,
                today,
                status,
                next_refresh,
                expected_generation=expected,
                generation=generation,
            ):
                status = "skipped"
                receipt.update(status=status, reason="superseded")
                next_refresh = None
        if status != "skipped":
            generations[day] = generation
        examined[stamp] = dict(
            receipt, next_refresh=next_refresh.isoformat() if next_refresh else None
        )
        attempted.append(stamp)
    with st._immediate_tx():
        for day, generation in generations.items():
            if st.lhb_postmove_scan_generation(day) != generation:
                examined[day.isoformat()].update(
                    status="skipped", reason="superseded", next_refresh=None
                )
        # 聚合健康度不得用部分本轮成功替代整个来源的持久化覆盖。
        durable_failures = st.lhb_postmove_failed_days(today)
        by_failed_day = {
            stamp: f"{stamp} {row['reason']} {row.get('note', '')}".rstrip()
            for stamp, row in examined.items()
            if row["status"] == "failed"
        }
        for stamp in durable_failures:
            by_failed_day.setdefault(stamp, f"{stamp} unresolved_scan")
        failures = [by_failed_day[stamp] for stamp in sorted(by_failed_day)]
        superseded = any(row.get("reason") == "superseded" for row in examined.values())
        latest_actual = st.lhb_postmove_last_data_day(today)
        current_receipts = [row for row in examined.values() if row["status"] != "skipped"]
        if current_receipts and not failures:
            st.advance_lhb_postmove_watermark(SOURCE, today, commit=False)
        last = st.get_watermark(SOURCE)
        counts = {key: sum(row.get(key, 0) for row in examined.values()) for key in _EMPTY_COUNTS}
        # 混合/全被替代的轮次不是完整健康收据。保留完成方已发布的红/绿。
        # 但持久化失败已可见而其健康收据尚未落盘时，不保留过时的绿。
        publish_health = bool(current_receipts) and not superseded
        if superseded and failures:
            saved_health = next(
                (
                    row
                    for row in st.source_health_for(today)
                    if row["source_id"] == SOURCE and row["run_kind"] == "afterclose"
                ),
                None,
            )
            publish_health = saved_health is None or bool(saved_health["ok"])
        if publish_health:
            st.record_source_health(
                SOURCE,
                "afterclose",
                today,
                not failures,
                latency_ms=int((time.perf_counter() - started) * 1000),
                n_rows=sum(row.get("written", 0) for row in current_receipts),
                watermark=SOURCE,
                note="; ".join(failures),
                silent_empty=any(row.get("silent_empty", False) for row in current_receipts),
                commit=False,
            )
    return {
        **counts,
        "days": examined,
        "scanned_from": attempted[0] if attempted else None,
        "scanned_through": attempted[-1] if attempted else None,
        "last_actual_data_day": latest_actual,
        "watermark_before": previous.isoformat() if previous else None,
        "watermark_after": last.isoformat() if last else None,
    }
