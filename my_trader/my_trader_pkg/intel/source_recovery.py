"""人工单源单日恢复：只补原始文档与同源覆盖水位，不运行股票池批次。"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.source_recovery")


def recovery_preflight(
    cfg: IntelConfig,
    source: str,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float,
    today: date,
) -> tuple[date | None, str]:
    """现有水位的只读预检；不创建库、目录、health、raw 或心跳。"""
    if source == "research":
        return _research_preflight(
            cfg, requested_day, origin=origin, timeout_s=timeout_s, today=today
        )
    if source in {"margin", "margin_detail"}:
        return margin_recovery_preflight(
            cfg, source, requested_day, origin=origin, timeout_s=timeout_s, today=today
        )
    from my_trader_pkg.intel.store import read_only_rows

    if source != "cctv" or not origin.strip() or not 0 < timeout_s <= 120:
        return None, "invalid_maintenance_contract"
    if requested_day > today - timedelta(days=1):
        return None, "future_day:请求日最晚为前一自然日"
    if not cfg.db_path.is_file():
        return None, "watermark_missing"
    try:
        rows = read_only_rows(
            cfg.db_path, "SELECT last_date FROM watermarks WHERE source=?", ("gov_cctv",)
        )
        if not rows:
            return None, "watermark_missing"
        before = date.fromisoformat(rows[0]["last_date"])
    except Exception as exc:
        return None, f"watermark_unavailable:{type(exc).__name__}:{exc}"
    if requested_day > before + timedelta(days=1):
        return before, f"watermark_gap:{before}->{requested_day};next={before + timedelta(days=1)}"
    return before, ""


def recover_source(
    cfg: IntelConfig,
    source: str,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float = 120,
    today: date | None = None,
) -> Any:
    """单源恢复；覆盖未闭合不落文档，不推进水位，已写失败保留真实事实。"""
    if source == "research":
        return _recover_research(
            cfg, requested_day, origin=origin, timeout_s=timeout_s, today=today
        )
    if source in {"margin", "margin_detail"}:
        return _recover_margin_source(
            cfg, source, requested_day, origin=origin, timeout_s=timeout_s, today=today
        )
    from my_trader_pkg.intel import fetchers_gov, raw_archive
    from my_trader_pkg.intel.backfill import _to_rec
    from my_trader_pkg.intel.fetchers_c4 import _fetch_hard_timeout
    from my_trader_pkg.intel.run_batch import BatchResult, _advance_watermark, _record_fetch_health
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, raw_to_document

    wall_day = today if today is not None else business_day()
    stats: dict[str, Any] = {
        "run_kind": "maintenance",
        "source_id": source,
        "requested_day": requested_day.isoformat(),
        "origin": origin,
        "coverage": "NOT_FETCHED",
        "fetched": 0,
        "inserted": 0,
        "duplicates": 0,
        "watermark_advanced": False,
    }
    result = BatchResult("maintenance_cctv", ok=False, degraded=True, stats=stats)
    expected_before, refused = recovery_preflight(
        cfg,
        source,
        requested_day,
        origin=origin,
        timeout_s=timeout_s,
        today=wall_day,
    )
    if refused:
        stats.update(preflight_rejected=True, refusal=refused)
        result.message = f"maintenance 只读预检拒绝：{refused}"
        return result

    t0 = time.perf_counter()
    rows = None
    error = ""
    try:
        # 复用唯一有限等待实现；超时线程为 daemon，由短命 CLI/外部监督器收尾。
        rows = _fetch_hard_timeout(
            lambda: fetchers_gov.fetch_cctv(
                requested_day, requested_day, request_timeout=min(timeout_s, 30)
            ),
            timeout_s,
        )
        stats.update(
            fetched=len(rows),
            covered_days=[d.isoformat() for d in rows.covered_days],
            requested_days=[d.isoformat() for d in rows.requested_days],
            expected_articles=rows.expected_articles,
            errors=rows.errors,
            dependency_version=rows.dependency_version,
            fetcher_code_sha256=rows.fetcher_code_sha256,
        )
        if not rows.complete:
            error = ";".join(rows.errors) or "coverage_unknown"
        elif rows.requested_days != (requested_day,) or rows.covered_days != [requested_day]:
            error = "coverage_request_mismatch"
    except Exception as exc:
        error = f"{type(exc).__name__}:{exc}"
    stats["coverage"] = "INCOMPLETE" if error else "COMPLETE"

    st = IntelStore(cfg.db_path)
    try:
        before = st.get_watermark("gov_cctv")
        if before != expected_before:
            raise RuntimeError("watermark_changed_during_fetch")
        stats["watermark_before"] = before.isoformat() if before else ""
        if not error and rows is not None:
            # 先完整核抓取/日期，再进入既有幂等文档写方；不声明逐行提交可整体回滚。
            stats["raw_archived"] = raw_archive.archive_raws(cfg, source, wall_day, rows)
            if stats["raw_archived"] != len(rows):
                raise RuntimeError("原始归档未完整落盘，拒绝水位推进")
            pit_before = st.pit_rejected_docs
            for raw in rows:
                rec = _to_rec(raw_to_document(SOURCE_NEWS, raw), source)
                rec["extra_json"].update(
                    recovery_run_kind="maintenance",
                    recovery_origin=origin,
                    recovery_requested_day=requested_day.isoformat(),
                )
                if st.insert_document(rec):
                    stats["inserted"] += 1
                else:
                    stats["duplicates"] += 1
            if st.pit_rejected_docs != pit_before:
                raise RuntimeError("文档被原生 PIT 拒收，拒绝水位推进")
            # 先健康记账；任何前置写入失败都不能把失败日标成已恢复。
            _record_fetch_health(
                st,
                source,
                "maintenance",
                wall_day,
                True,
                t0=t0,
                n_rows=len(rows),
                watermark="gov_cctv",
            )
            if before is None or requested_day > before:
                stats["watermark_advanced"] = _advance_watermark(
                    st, "gov_cctv", rows.covered_days[0], ok=rows.complete, n_rows=len(rows)
                )
            result.ok = True
            result.degraded = False
        if error:
            _record_fetch_health(
                st,
                source,
                "maintenance",
                wall_day,
                False,
                t0=t0,
                n_rows=stats["fetched"],
                watermark="gov_cctv",
                note=error,
            )
        after = st.get_watermark("gov_cctv")
        stats["watermark_after"] = after.isoformat() if after else ""
    except Exception as exc:
        result.ok = False
        result.degraded = True
        error = f"{type(exc).__name__}:{exc}"
        stats["coverage"] = "WRITE_FAILED"
        _record_fetch_health(
            st,
            source,
            "maintenance",
            wall_day,
            False,
            t0=t0,
            n_rows=stats["fetched"],
            watermark="gov_cctv",
            note=error,
        )
    finally:
        current_watermark = st.get_watermark("gov_cctv")
        stats["watermark_after"] = current_watermark.isoformat() if current_watermark else ""
        stats["source_health"] = [
            h
            for h in st.source_health_for(wall_day)
            if h["source_id"] == source and h["run_kind"] == "maintenance"
        ]
        st.close()
    result.message = (
        f"maintenance {source}/{requested_day}: "
        f"{'COMPLETE' if result.ok else 'FAILED'}; origin={origin}; "
        f"rows={stats['fetched']} inserted={stats['inserted']} "
        f"watermark_advanced={stats['watermark_advanced']} {error}"
    )
    logger.info("%s", result.message)
    return result


def _research_preflight(
    cfg: IntelConfig, requested_day: date, *, origin: str, timeout_s: float, today: date
) -> tuple[date | None, str]:
    """仅既有研究水位可作窗口原点；预检不改业务数据，复用原生只读查询。"""
    from my_trader_pkg.intel.store import read_only_rows

    if not origin.strip() or not 0 < timeout_s <= 120:
        return None, "invalid_maintenance_contract"
    if requested_day > today - timedelta(days=1):
        return None, "future_day:请求截止日最晚为前一自然日"
    if not cfg.db_path.is_file():
        return None, "watermark_missing"
    try:
        rows = read_only_rows(
            cfg.db_path, "SELECT last_date FROM watermarks WHERE source=?", ("research",)
        )
        if not rows:
            return None, "watermark_missing"
        before = date.fromisoformat(rows[0]["last_date"])
    except Exception as exc:
        return None, f"watermark_unavailable:{type(exc).__name__}:{exc}"
    if requested_day <= before:
        return before, "watermark_already_covered"
    return before, ""


def _recover_research(
    cfg: IntelConfig,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float,
    today: date | None,
) -> Any:
    """连续窗口只写白名单原文档；全覆盖事实不代替实际非空落库条件。"""
    from my_trader_pkg.intel import fetchers_c3, raw_archive
    from my_trader_pkg.intel.backfill import _to_rec
    from my_trader_pkg.intel.fetchers_c4 import _fetch_hard_timeout
    from my_trader_pkg.intel.run_batch import BatchResult, _advance_watermark, _record_fetch_health
    from my_trader_pkg.intel.store import IntelStore

    wall_day = today if today is not None else business_day()
    stats: dict[str, Any] = {
        "run_kind": "maintenance",
        "source_id": "research",
        "requested_day": requested_day.isoformat(),
        "origin": origin,
        "coverage": "NOT_FETCHED",
        "fetched": 0,
        "inserted": 0,
        "duplicates": 0,
        "watermark_advanced": False,
    }
    result = BatchResult("maintenance_research", ok=False, degraded=True, stats=stats)
    before, refusal = _research_preflight(
        cfg,
        requested_day,
        origin=origin,
        timeout_s=timeout_s,
        today=wall_day,
    )
    if refusal or before is None:
        stats.update(preflight_rejected=True, refusal=refusal)
        result.message = f"maintenance 只读预检拒绝：{refusal}"
        return result
    since = before + timedelta(days=1)
    stats["requested_since"] = since.isoformat()
    t0 = time.perf_counter()
    rows = None
    error = ""
    try:
        rows = _fetch_hard_timeout(
            lambda: fetchers_c3.fetch_research(since, day=requested_day),
            timeout_s,
        )
        # 正式结果只有这一个合同；不默取旧 list，也不重造覆盖判据。
        rows.coverage.require_complete(since, requested_day, rows.coverage.converted)
        stats.update(fetched=len(rows.documents), coverage_receipt=rows.coverage.as_receipt())
    except fetchers_c3.ResearchCoverageError as exc:
        if exc.coverage is not None:
            stats["coverage_receipt"] = exc.coverage.as_receipt()
        error = f"{type(exc).__name__}:{exc}"
    except Exception as exc:
        error = f"{type(exc).__name__}:{exc}"
    stats["coverage"] = "INCOMPLETE" if error else "COMPLETE"
    st = IntelStore(cfg.db_path)
    try:
        current_before = st.get_watermark("research")
        stats["watermark_before"] = current_before.isoformat() if current_before else ""
        if current_before != before:
            raise RuntimeError("watermark_changed_during_fetch")
        if not error and rows is not None:
            docs = list(rows.documents)
            stats["raw_archived"] = raw_archive.archive_docs(cfg, "research", wall_day, docs)
            if stats["raw_archived"] != len(docs):
                raise RuntimeError("研报原始归档未完整落盘，拒绝水位推进")
            pit_before = st.pit_rejected_docs
            for doc in docs:
                rec = _to_rec(doc, "research")
                rec["extra_json"].update(
                    recovery_run_kind="maintenance",
                    recovery_origin=origin,
                    recovery_requested_day=requested_day.isoformat(),
                )
                if st.insert_document(rec):
                    stats["inserted"] += 1
                else:
                    stats["duplicates"] += 1
            if st.pit_rejected_docs != pit_before:
                raise RuntimeError("研报文档被原生 PIT 拒收，拒绝水位推进")
            _record_fetch_health(
                st,
                "research",
                "maintenance",
                wall_day,
                True,
                t0=t0,
                n_rows=len(docs),
                watermark="research",
            )
            stats["watermark_advanced"] = _advance_watermark(
                st,
                "research",
                requested_day,
                ok=True,
                n_rows=len(docs),
            )
            if docs:
                result.ok = True
                result.degraded = False
            else:
                stats["refusal"] = "silent_empty"
                error = "silent_empty"
        if error and error != "silent_empty":
            _record_fetch_health(
                st,
                "research",
                "maintenance",
                wall_day,
                False,
                t0=t0,
                n_rows=stats["fetched"],
                watermark="research",
                note=error,
            )
    except Exception as exc:
        result.ok = False
        result.degraded = True
        error = f"{type(exc).__name__}:{exc}"
        stats["coverage"] = "WRITE_FAILED"
        _record_fetch_health(
            st,
            "research",
            "maintenance",
            wall_day,
            False,
            t0=t0,
            n_rows=stats["fetched"],
            watermark="research",
            note=error,
        )
    finally:
        after = st.get_watermark("research")
        stats["watermark_after"] = after.isoformat() if after else ""
        stats["source_health"] = [
            health
            for health in st.source_health_for(wall_day)
            if health["source_id"] == "research" and health["run_kind"] == "maintenance"
        ]
        st.close()
    result.message = (
        f"maintenance research/{since}->{requested_day}: "
        f"{'COMPLETE' if result.ok else 'FAILED'}; origin={origin}; "
        f"rows={stats['fetched']} inserted={stats['inserted']} "
        f"watermark_advanced={stats['watermark_advanced']} {error}"
    )
    logger.info("%s", result.message)
    return result


def margin_recovery_preflight(
    cfg: IntelConfig,
    source: str,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float,
    today: date,
) -> tuple[date | None, str]:
    """两融只读预检：只允许补单日，水位之后不得越过尚未覆盖的交易日。"""
    from my_trader_pkg.intel.store import read_only_rows
    from my_trader_pkg.market.trading_session import (
        calendar_degraded_for,
        is_trading_day,
        is_trading_day_strict,
    )

    if (
        source not in {"margin", "margin_detail"}
        or not isinstance(origin, str)
        or not origin.strip()
        or not isinstance(timeout_s, (int, float))
        or isinstance(timeout_s, bool)
        or not 0 < timeout_s <= 120
        or type(requested_day) is not date
        or type(today) is not date
    ):
        return None, "invalid_maintenance_contract"
    if requested_day >= today:
        return None, "future_day:请求日必须早于今天"
    if not cfg.db_path.is_file():
        return None, "watermark_missing"
    try:
        rows = read_only_rows(
            cfg.db_path, "SELECT last_date FROM watermarks WHERE source=?", (source,)
        )
        if not rows:
            return None, "watermark_missing"
        before = date.fromisoformat(rows[0]["last_date"])
    except Exception as exc:
        return None, f"watermark_unavailable:{type(exc).__name__}:{exc}"
    cursor = requested_day if requested_day <= before else before + timedelta(days=1)
    while cursor <= requested_day:
        try:
            trading = is_trading_day(cursor)
            strict = is_trading_day_strict(cursor)
            if calendar_degraded_for(cursor) or trading != strict:
                return before, f"calendar_unknown:{cursor}"
        except Exception as exc:
            return before, f"calendar_unknown:{cursor}:{type(exc).__name__}"
        if cursor == requested_day and not trading:
            return before, f"non_trading_day:{cursor}"
        if cursor < requested_day and trading:
            return before, f"watermark_gap:{before}->{requested_day};next={cursor}"
        cursor += timedelta(days=1)
    return before, ""


def recover_margin(
    cfg: IntelConfig,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float = 120,
    today: date | None = None,
) -> Any:
    """经唯一维护链补两融市场汇总。"""
    return _recover_margin_source(
        cfg, "margin", requested_day, origin=origin, timeout_s=timeout_s, today=today
    )


def recover_margin_detail(
    cfg: IntelConfig,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float = 120,
    today: date | None = None,
) -> Any:
    """经唯一维护链补两融个股明细。"""
    return _recover_margin_source(
        cfg, "margin_detail", requested_day, origin=origin, timeout_s=timeout_s, today=today
    )


def _recover_margin_source(
    cfg: IntelConfig,
    source: str,
    requested_day: date,
    *,
    origin: str,
    timeout_s: float,
    today: date | None,
) -> Any:
    """复用两融抓取合同与原生写方；逐行提交事实不冒充整批事务。"""
    from my_trader_pkg.intel import fetchers_c4, fetchers_c5, raw_archive
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.intel.run_batch import (
        BatchResult,
        _advance_watermark,
        _insert_market_doc,
        _record_fetch_health,
    )
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    wall_day = today if today is not None else business_day()
    stats: dict[str, Any] = {
        "run_kind": "maintenance",
        "source_id": source,
        "requested_day": requested_day.isoformat()
        if type(requested_day) is date
        else str(requested_day),
        "origin": origin,
        "coverage": "NOT_FETCHED",
        "quality": "NOT_FETCHED",
        "fetched": 0,
        "inserted": 0,
        "duplicates": 0,
        "pit_rejected": 0,
        "watermark_advanced": False,
        "watermark_before": "",
        "watermark_after": "",
    }
    result = BatchResult(f"maintenance_{source}", ok=False, degraded=True, stats=stats)
    before, refusal = margin_recovery_preflight(
        cfg, source, requested_day, origin=origin, timeout_s=timeout_s, today=wall_day
    )
    if refusal:
        stats.update(preflight_rejected=True, refusal=refusal)
        result.message = f"maintenance 只读预检拒绝：{refusal}"
        return result
    stats["watermark_before"] = stats["watermark_after"] = before.isoformat() if before else ""
    t0 = time.perf_counter()
    raws: list[dict[str, Any]] = []
    error = ""
    coverage: dict[str, Any] = {
        "source": source,
        "since": requested_day.isoformat(),
        "day": requested_day.isoformat(),
        "complete": False,
        "days": {
            requested_day.isoformat(): {
                market: {"status": "unknown", "note": "未取得完整单日响应"}
                for market in ("sse", "szse")
            }
        },
    }
    try:
        fetch = fetchers_c4.fetch_margin if source == "margin" else fetchers_c5.fetch_margin_detail
        candidate = fetchers_c4._fetch_hard_timeout(
            lambda: fetch(requested_day, day=requested_day), timeout_s
        )
        if not isinstance(candidate, list):
            raise ValueError("invalid_fetch_result")
        raws = candidate
        stats["fetched"] = len(raws)
        if not raws:
            raise FetchCoverageError(source, raws, coverage)
        # 只核原 fetcher 的请求绑定；明细维持 raw-only，不开启文档或事件写轨。
        from my_trader_pkg.intel.fetchers_c3 import _to_date

        if any(_to_date(raw.get("publish_date")) != requested_day for raw in raws):
            raise ValueError("coverage_request_mismatch")
        docs = [raw_to_document(SOURCE_RESEARCH, raw) for raw in raws] if source == "margin" else []
    except FetchCoverageError as exc:
        raws = exc.partial_rows
        coverage = exc.coverage
        error = str(exc)
    except Exception as exc:
        error = f"{type(exc).__name__}:{exc}"
    stats["fetched"] = len(raws)
    stats["coverage"] = stats["quality"] = "INCOMPLETE" if error else "COMPLETE"
    if error:
        stats["coverage_failure"] = raw_archive.archive_fetch_coverage_failure(
            cfg, source, wall_day, raws, coverage
        )
    st = None
    try:
        st = IntelStore(cfg.db_path)
        if st.get_watermark(source) != before:
            raise RuntimeError("watermark_changed_during_fetch")
        if not error and source == "margin_detail":
            stats["raw_artifact"] = f"raw/{source}/{wall_day:%Y%m%d}.jsonl"
            stats["raw_archived"] = raw_archive.archive_raws(
                cfg, source, wall_day, raws, maintenance_origin=origin
            )
            if stats["raw_archived"] != len(raws):
                raise RuntimeError("原始归档未完整落盘，拒绝水位推进")
        if not error and source == "margin":
            for doc in docs:
                if st.get_watermark(source) != before:
                    raise RuntimeError("watermark_changed_during_write")
                counts: dict[str, Any] = {"docs_new": 0}
                pit_before = st.pit_rejected_docs
                _insert_market_doc(st, cfg, doc, source, requested_day, counts)
                rejected = st.pit_rejected_docs - pit_before
                stats["pit_rejected"] += rejected
                if rejected:
                    raise RuntimeError("文档被原生 PIT 拒收，拒绝水位推进")
                inserted = counts["docs_new"]
                stats["inserted"] += inserted
                stats["duplicates"] += 1 - inserted
        _record_fetch_health(
            st,
            source,
            "maintenance",
            wall_day,
            not error,
            t0=t0,
            n_rows=stats["fetched"],
            watermark=source,
            note=error,
        )
        if not error:
            if st.get_watermark(source) != before:
                raise RuntimeError("watermark_changed_before_advance")
            if before is None or requested_day > before:
                stats["watermark_advanced"] = _advance_watermark(
                    st, source, requested_day, ok=True, n_rows=len(raws)
                )
            result.ok, result.degraded = True, False
    except Exception as exc:
        error = f"{type(exc).__name__}:{exc}"
        stats["coverage"] = stats["quality"] = "WRITE_FAILED"
        if st is not None:
            try:
                _record_fetch_health(
                    st,
                    source,
                    "maintenance",
                    wall_day,
                    False,
                    t0=t0,
                    n_rows=stats["fetched"],
                    watermark=source,
                    note=error,
                )
            except Exception as health_error:
                stats["health_error"] = repr(health_error)
    finally:
        if st is not None:
            try:
                after = st.get_watermark(source)
                stats["watermark_after"] = after.isoformat() if after else ""
                stats["source_health"] = [
                    h
                    for h in st.source_health_for(wall_day)
                    if h["source_id"] == source and h["run_kind"] == "maintenance"
                ]
            finally:
                st.close()
    result.message = (
        f"maintenance {source}/{requested_day}: {'COMPLETE' if result.ok else 'FAILED'}; "
        f"origin={origin}; rows={stats['fetched']} inserted={stats['inserted']} "
        f"watermark_advanced={stats['watermark_advanced']} {error}"
    )
    return result


def maintenance_main(args: argparse.Namespace) -> int:
    """已有 run_batch 的显式提前分支；不加载 dotenv/网络环境或调用整批。"""
    from my_trader_pkg.intel.run_batch import (
        BatchResult,
        _attach_batch_file_log,
        _detach_batch_file_log,
        _write_heartbeat,
    )

    cfg = IntelConfig(data_dir=Path(args.data_dir))
    tag = f"maintenance_{args.maintenance_source}"
    try:
        day = date.fromisoformat(args.maintenance_day)
        if day.isoformat() != args.maintenance_day:
            raise ValueError("请求日须使用带连字符的完整 ISO 日期")
    except ValueError:
        logger.error("maintenance-day 须为 YYYY-MM-DD；只读拒绝")
        return 2
    _, refusal = recovery_preflight(
        cfg,
        args.maintenance_source,
        day,
        origin=args.maintenance_origin,
        timeout_s=args.maintenance_timeout,
        today=business_day(),
    )
    if refusal:
        logger.error("maintenance 只读预检拒绝：%s", refusal)
        return 1
    # 仅已批准单日 apply 写自己的运行证据；拒绝预检不产生任何本地写入。
    log = _attach_batch_file_log(tag, cfg.data_dir / "maintenance_logs")
    try:
        try:
            day = date.fromisoformat(args.maintenance_day)
            if day.isoformat() != args.maintenance_day:
                raise ValueError("请求日须使用带连字符的完整 ISO 日期")
        except ValueError:
            result = BatchResult(
                tag,
                ok=False,
                message="maintenance-day 须为 YYYY-MM-DD",
                stats={
                    "run_kind": "maintenance",
                    "source_id": args.maintenance_source,
                    "requested_day": args.maintenance_day,
                    "origin": args.maintenance_origin,
                    "coverage": "INVALID_ARGUMENT",
                },
            )
            exit_code = 2
        else:
            try:
                result = recover_source(
                    cfg,
                    args.maintenance_source,
                    day,
                    origin=args.maintenance_origin,
                    timeout_s=args.maintenance_timeout,
                )
            except Exception as exc:
                # 连初始化/health 都无法写入时仍由既有心跳记录失败，不报成功。
                logger.exception("人工恢复存储/健康记账失败")
                result = BatchResult(
                    tag,
                    ok=False,
                    degraded=True,
                    message=f"{type(exc).__name__}:{exc}",
                    stats={
                        "run_kind": "maintenance",
                        "source_id": args.maintenance_source,
                        "requested_day": day.isoformat(),
                        "origin": args.maintenance_origin,
                        "coverage": "STORAGE_UNAVAILABLE",
                    },
                )
            exit_code = 0 if result.ok else 1
        _write_heartbeat(cfg, tag, result)
        return exit_code
    finally:
        if log is not None:
            _detach_batch_file_log(log)
