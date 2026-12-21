"""MS 龙虎榜次日盘前补评 (交易日 08:50/09:20) —— 只读旁路收据.

从 `lhb_recheck` 拆出 (单文件 1000 行棘轮): 共享读面/心跳/结果常量仍在
`lhb_recheck`, 本模块只保留次日腿。历史发布件受 pool_contract C1 约束不可改写,
故次日只写 `<artifact>.lhb_recheck.json` 旁路收据, 不做历史批主源升级。
"""

from __future__ import annotations

import datetime as _dt
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn, now_cn
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.ms.lhb_late import lhb_day_collected
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.ms.lhb_recheck import (
    LHB_STATUS_COLLECTED,
    NEXT_DAY_LOOKBACK_TRADING_DAYS,
    NEXT_DAY_MAX_ATTEMPTS,
    NEXT_DAY_WINDOW_END,
    NEXT_DAY_WINDOW_START,
    RESULT_ALREADY_COLLECTED,
    RESULT_ATTEMPT_CAP,
    RESULT_ERROR,
    RESULT_NO_BATCH,
    RESULT_NON_TRADING_DAY,
    RESULT_SIDECAR,
    RESULT_STILL_MISSING,
    RESULT_WINDOW_CLOSED,
    SIDECAR_SUFFIX,
    TASK_NEXT_DAY,
    LhbRecheckError,
    _artifact_path,
    _emit,
    _lhb_evidence,
    _needs_primary_upgrade,
    _read_artifact,
    _read_prior,
    _skip_result,
)

# ---------------------------------------------------------------------------
# 次日重评 (交易日 08:50/09:20, 只读旁路收据)
# ---------------------------------------------------------------------------


def _is_trading_day(day: _dt.date) -> bool:
    from my_trader_pkg.market.trading_session import is_trading_day

    return bool(is_trading_day(_dt.datetime.combine(day, _dt.time(10))))


def _previous_target_day(run_day: _dt.date) -> _dt.date:
    from my_trader_pkg.market.trading_session import previous_trading_day

    target = previous_trading_day(run_day)
    for _ in range(NEXT_DAY_LOOKBACK_TRADING_DAYS - 1):
        target = previous_trading_day(target)
    return target


def _sidecar_path(artifact_path: Path) -> Path:
    return artifact_path.with_name(f"{artifact_path.stem}{SIDECAR_SUFFIX}")


def run_lhb_recheck_nextday(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    now: _dt.datetime | None = None,
    store: Any = None,
) -> dict[str, Any]:
    """交易日 08:50/09:20 对上一交易日 MS 批的只读重评 (旁路收据, 不改历史产物)."""
    current = as_cn(now or now_cn())
    run_day = business_day(today, now=current)
    if current.date() != run_day:
        return _skip_result(
            key=TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=1,
            result=RESULT_WINDOW_CLOSED,
            reason="调用日与目标运行日不一致 (跨日不补)",
        )
    if not _is_trading_day(run_day):
        return _skip_result(
            key=TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=1,
            result=RESULT_NON_TRADING_DAY,
            reason="非交易日不跑次日补评",
        )
    if not (NEXT_DAY_WINDOW_START <= current.time() < NEXT_DAY_WINDOW_END):
        return _skip_result(
            key=TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=1,
            result=RESULT_WINDOW_CLOSED,
            reason="次日补评窗口为交易日 08:50–09:20 (之后不补)",
        )

    target = _previous_target_day(run_day)
    prior = _read_prior(cfg, TASK_NEXT_DAY, mode="next-day", day=target)
    if is_unknown(prior):
        return _emit(
            cfg,
            TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=1,
            attempts_used=0,
            result=RESULT_ERROR,
            rc=1,
            degraded=True,
            message=f"上一轮心跳不可读, 拒绝在未知尝试预算下补评: {prior}",
            target_day=target.isoformat(),
        )
    prior_record = prior if isinstance(prior, dict) else {}
    attempt_n = int(prior_record.get("attempt_n") or 0) + 1
    attempts_used = int(prior_record.get("attempts_used") or 0)

    artifact_path = _artifact_path(cfg, target)
    try:
        artifact, digest = _read_artifact(artifact_path)
    except LhbRecheckError as exc:
        return _emit(
            cfg,
            TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_ERROR,
            rc=1,
            degraded=True,
            message=str(exc),
            target_day=target.isoformat(),
            artifact_path=str(artifact_path),
        )

    base: dict[str, Any] = {
        "target_day": target.isoformat(),
        "artifact_path": str(artifact_path),
        "artifact_sha256": digest,
    }
    if artifact is None:
        return _emit(
            cfg,
            TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_NO_BATCH,
            nextday_recheck="skipped",
            message=f"目标日 {target.isoformat()} 无已发布 MS 批产物",
            **base,
        )

    status = str(artifact.get("lhb_status") or "")
    base["lhb_status"] = status
    if status == LHB_STATUS_COLLECTED:
        # 历史批不升级 (只读边界): 备源标记照实写进心跳/收据, 供人工复核。
        own_store = store is None
        st = store
        if st is None:
            from my_trader_pkg.intel.store import IntelStore

            st = IntelStore(cfg.db_path)
        try:
            evidence = _lhb_evidence(st, target)
            source = str(evidence.get("source_used") or "unknown")
            return _emit(
                cfg,
                TASK_NEXT_DAY,
                mode="next-day",
                day=run_day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ALREADY_COLLECTED,
                nextday_recheck="skipped",
                upgrade_result=(
                    "historical_upgrade_not_supported"
                    if _needs_primary_upgrade(evidence)
                    else "not_needed"
                ),
                source_before=source,
                source_after=source,
                lhb_evidence=evidence,
                message="目标日批已 collected, 幂等跳过 (不写新收据; 历史批不升级)",
                **base,
            )
        finally:
            if own_store:
                close = getattr(st, "close", None)
                if callable(close):
                    close()
    if attempts_used >= NEXT_DAY_MAX_ATTEMPTS:
        return _emit(
            cfg,
            TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_ATTEMPT_CAP,
            nextday_recheck="skipped",
            message=f"目标日补评已达上限 {NEXT_DAY_MAX_ATTEMPTS} 次 (失败即封窗)",
            **base,
        )

    own_store = store is None
    st = store
    if st is None:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
    attempts_used += 1
    try:
        collected = lhb_day_collected(st, target)
        evidence = _lhb_evidence(st, target)
        source_before = str(evidence.get("source_used") or "unknown")
        if collected is not True:
            return _emit(
                cfg,
                TASK_NEXT_DAY,
                mode="next-day",
                day=run_day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_STILL_MISSING,
                nextday_recheck="skipped",
                upgrade_result="still_missing",
                source_before=source_before,
                source_after=source_before,
                message=f"目标日 {target.isoformat()} 龙虎榜仍缺 (不重跑、不记 0)",
                lhb_evidence=evidence,
                **base,
            )
        sidecar = _sidecar_path(artifact_path)
        payload = {
            "schema_version": 1,
            "task": TASK_NEXT_DAY,
            "target_day": target.isoformat(),
            "attempt_ts": current.isoformat(),
            "result": RESULT_SIDECAR,
            "reason": "historical_release_immutable",
            "artifact_path": str(artifact_path),
            "artifact_sha256": digest,
            "artifact_unchanged": True,
            "source_before": source_before,
            "source_after": source_before,
            "upgrade_result": "historical_upgrade_not_supported",
            "lhb_evidence": evidence,
            "note": (
                "历史批发布件不改写 (pool_contract C1): 次日只旁路登记"
                "「榜单已落库、重评可达」证据, 不重发历史代际; 历史批不做主源升级"
            ),
        }
        try:
            atomic_write_json(sidecar, payload)
        except OSError as exc:
            return _emit(
                cfg,
                TASK_NEXT_DAY,
                mode="next-day",
                day=run_day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message=f"旁路收据写入失败: {exc}",
                sidecar_path=str(sidecar),
                **base,
            )
        # 旁路收据不得与历史产物耦合: 写完复核字节/摘要未变。
        try:
            _, digest_after = _read_artifact(artifact_path)
        except LhbRecheckError as exc:
            return _emit(
                cfg,
                TASK_NEXT_DAY,
                mode="next-day",
                day=run_day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message=f"旁路收据写入后复核历史产物失败: {exc}",
                sidecar_path=str(sidecar),
                **base,
            )
        if digest_after != digest:
            return _emit(
                cfg,
                TASK_NEXT_DAY,
                mode="next-day",
                day=run_day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message="旁路收据写入期间历史产物被改写 (拒绝冒充只读补评)",
                sidecar_path=str(sidecar),
                artifact_sha256_after=digest_after,
                **base,
            )
        return _emit(
            cfg,
            TASK_NEXT_DAY,
            mode="next-day",
            day=run_day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_SIDECAR,
            nextday_recheck="sidecar",
            upgrade_result="historical_upgrade_not_supported",
            source_before=source_before,
            source_after=source_before,
            message="目标日榜单已落库; 历史发布件不可改, 已写旁路收据",
            sidecar_path=str(sidecar),
            artifact_sha256_after=digest_after,
            artifact_bytes_unchanged=True,
            lhb_evidence=evidence,
            **base,
        )
    finally:
        if own_store:
            close = getattr(st, "close", None)
            if callable(close):
                close()
