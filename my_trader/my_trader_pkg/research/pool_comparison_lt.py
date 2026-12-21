"""用封存输入调用正式 LT 初筛，生成单臂的日状态和私有序列。"""

from __future__ import annotations

from bisect import bisect_right
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.lt.pools import run_lt_scan
from my_trader_pkg.intel.lt.scoring import PATH_TYPES
from my_trader_pkg.intel.pool_series import TRUE_POOL_SOURCE, PoolSeriesStore
from my_trader_pkg.intel.store import IntelStore
from my_trader_pkg.research import platform_experiment
from my_trader_pkg.research.pool_comparison_inputs import (
    BEIJING,
    VALID_STATES,
    DayState,
    FrozenPoolInput,
    PoolComparisonRequest,
    rule_version,
)

CONSUMED_FIELDS = (
    "decision_inputs.available_at",
    "decision_inputs.candidates.code",
    "decision_inputs.candidates.listed_on",
    "decision_inputs.candidates.delisted_on",
    "decision_inputs.candidates.eligible",
    "decision_inputs.candidates.exclusion_reason",
    "decision_inputs.candidates.available_at",
    "decision_inputs.candidates.adv_20d",
    "decision_inputs.candidates.factors",
    "trade_dates",
    "publication_days",
    "primary_capacity",
)


def _day_input_state(
    request: PoolComparisonRequest,
    inputs: FrozenPoolInput,
    day: date,
) -> tuple[DayState | None, str | None, datetime | None]:
    frozen_day = inputs.decision_inputs.get(day)
    if frozen_day is None or not frozen_day.complete:
        return "missing_input", "missing_complete_candidate_domain", None
    # 上市前、退市后的行只供资格追溯，不交给正式选股算法。
    active = [
        c
        for c in frozen_day.candidates
        if c.listed_on <= day and (c.delisted_on is None or day < c.delisted_on)
    ]
    available = max((frozen_day.available_at, *(c.available_at for c in active)))
    if request.mode == "strict_pit" and available > request.decision_at(day):
        return "late_input", "after_decision_cutoff", available
    if any(c.eligible and c.factors is None for c in active):
        return "missing_input", "missing_candidate_factors", available
    return None, None, available


def input_coverage(request: PoolComparisonRequest, inputs: FrozenPoolInput) -> dict[str, Any]:
    """预估输入覆盖，不预判正式写方或 NT 的执行结果。"""
    scheduled = set(inputs.publication_days)
    trading = [d for d in inputs.trade_dates if request.start_date <= d <= request.end_date]
    predecessor = next(
        (d for d in reversed(inputs.publication_days) if d < request.start_date), None
    )
    available_dates = []
    expected = []
    gaps = {}
    active = predecessor
    for day in trading:
        if day in scheduled:
            active = day
            expected.append(day.isoformat())
        if active is None:
            gaps[day.isoformat()] = "missing_predecessor"
            continue
        status, reason, _ = _day_input_state(request, inputs, active)
        if status is None:
            available_dates.append(day.isoformat())
        else:
            gaps[day.isoformat()] = reason or status
    # 周首与截止后的第一开盘均由同一份日历声明。
    uncovered = []
    if request.start_date < inputs.trade_dates[0]:
        uncovered.append("calendar_starts_after_request")
    if request.end_date > inputs.trade_dates[-1]:
        uncovered.append("calendar_ends_before_request")
    return {
        "trade_dates": [d.isoformat() for d in trading],
        "expected_publication_dates": expected,
        "estimated_common_dates": available_dates,
        "gaps": gaps,
        "calendar_gaps": uncovered,
        "predecessor": predecessor.isoformat() if predecessor else None,
    }


def _evaluate(
    request: PoolComparisonRequest,
    inputs: FrozenPoolInput,
    day: date,
    cfg: IntelConfig,
    store: IntelStore,
) -> dict[str, Any]:
    state, reason, available = _day_input_state(request, inputs, day)
    decision_at = request.decision_at(day)
    result: dict[str, Any] = {
        "state": state,
        "reason": reason,
        "members": [],
        "candidates": {},
        "decision_at": decision_at.isoformat(),
        "available_at": available.astimezone(BEIJING).isoformat() if available else None,
        "computed_at": None,
        "simulated_effective_at": None,
        "used_late_input": available is not None and available > decision_at and state is None,
    }
    if state is not None:
        return result

    frozen_day = inputs.decision_inputs[day]
    candidates: dict[str, dict[str, Any]] = {
        c.code: {
            "name": c.name,
            "reason": c.exclusion(day),
            "rank": None,
            "score": None,
            "available_at": c.available_at.astimezone(BEIJING).isoformat(),
            "origin": c.origin,
        }
        for c in frozen_day.candidates
    }
    eligible = [c for c in frozen_day.candidates if candidates[c.code]["reason"] is None]
    result.update(
        candidates=candidates,
        computed_at=datetime.now(UTC).isoformat(),
        origin=frozen_day.origin,
    )
    if not eligible:
        return {
            **result,
            "state": "valid_empty",
            "reason": "complete_domain_has_no_eligible_candidates",
            "simulated_effective_at": decision_at.isoformat(),
        }

    store.upsert_universe(
        day,
        [
            {
                "code": c.code,
                "name": c.name,
                "venue": c.venue,
                "listing_date": c.listed_on.strftime("%Y%m%d"),
                "adv_20d": c.adv_20d,
                "in_investable": candidates[c.code]["reason"] is None,
                "excluded_reasons": [candidates[c.code]["reason"]]
                if candidates[c.code]["reason"]
                else [],
            }
            for c in frozen_day.candidates
            if c.listed_on <= day
        ],
    )
    packs = {}
    for c in eligible:
        if c.factors is None:
            raise ValueError("合格证券没有封存因子")
        if c.factors.path_type not in PATH_TYPES:
            raise ValueError(f"未登记的 LT 分型: {c.factors.path_type}")
        packs[c.code] = c.factors.for_lt_writer()

    def load(
        _cfg: Any, _store: Any, codes: list[str], _sector: Any, *, as_of: date
    ) -> dict[str, Any]:
        if as_of != day or set(codes) != packs.keys():
            raise ValueError("正式初筛消费的候选域与封存日不符")
        return packs

    scan = run_lt_scan(cfg, today=day, store=store, factor_loader=load, historical_date=day)
    if not scan["ok"]:
        ineligible = "coverage_ratio" in scan["stats"]
        return {
            **result,
            "state": "ineligible" if ineligible else "failed",
            "reason": scan["message"] if ineligible else "production_writer_failed",
        }
    artifact = Path(scan["stats"]["path"])
    saved = platform_experiment.read_json(artifact)
    members = [r["code"] for r in saved["entries"] if r["final"]["admitted"]]
    member_codes = set(members)
    rows = store.lt_scores_rows(day)
    rows.sort(key=lambda row: (-row["total_score"], row["code"]))
    for rank, row in enumerate(rows, start=1):
        candidates[row["code"]].update(
            rank=rank,
            score=row["total_score"],
            reason="admitted" if row["code"] in member_codes else "cap_overflow",
            dims=row["payload"]["dims"],
            path_type=row["path_type"],
        )
    for candidate in candidates.values():
        if candidate["reason"] is None:
            candidate["reason"] = "insufficient_factors"
    return {
        **result,
        "members": members,
        "state": "valid_nonempty" if members else "valid_empty",
        "reason": "production_writer_succeeded",
        "simulated_effective_at": decision_at.isoformat(),
        "artifact": {
            "file": artifact.relative_to(cfg.data_dir.parent).as_posix(),
            "sha256": platform_experiment.digest(artifact.read_bytes()),
        },
    }


def _carried(
    request: PoolComparisonRequest,
    day: date,
    preceding: tuple[date, dict[str, Any]] | None,
) -> dict[str, Any]:
    if preceding is None:
        return {
            "state": "not_due",
            "reason": "missing_predecessor",
            "effective_state": "missing_input",
            "members": [],
            "candidates": {},
            "decision_at": request.decision_at(day).isoformat(),
        }
    published_on, prior = preceding
    return {
        **prior,
        "state": "not_due",
        "reason": "carry_forward" if prior["state"] in VALID_STATES else "predecessor_unavailable",
        "effective_state": prior["state"],
        "published_on": published_on.isoformat(),
        "decision_at": request.decision_at(day).isoformat(),
    }


def materialize(inputs: dict[str, Any], config: dict[str, Any], work: Path) -> dict[str, Any]:
    """实验适配器仅在独占节点目录中写正式算法生成的文件与 SQLite。"""
    if set(config) != {"request", "rule_id"} or set(inputs) != {"frozen"}:
        raise ValueError("LT 实验节点配置有遗漏或多余字段")
    request = PoolComparisonRequest.model_validate(config["request"])
    if config["rule_id"] not in {request.baseline_rule_id, request.variant_rule_id}:
        raise ValueError("臂规则未包含在比较请求中")
    frozen = FrozenPoolInput.model_validate(inputs["frozen"])
    rule = rule_version(config["rule_id"], frozen.primary_capacity)
    cfg = IntelConfig(data_dir=work / "intel", clustering_enabled=False, **rule["parameters"])
    cfg.data_dir.mkdir()
    days: dict[str, Any] = {}
    scheduled = set(frozen.publication_days)
    intel = IntelStore(cfg.db_path)
    try:
        series = PoolSeriesStore(work / "pool-series.sqlite")
        try:
            preceding = None
            predecessor = next(
                (d for d in reversed(frozen.publication_days) if d < request.start_date), None
            )
            if predecessor is not None:
                preceding = predecessor, _evaluate(request, frozen, predecessor, cfg, intel)
            for i, day in enumerate(frozen.trade_dates):
                if not request.start_date <= day <= request.end_date:
                    continue
                if day in scheduled:
                    row = _evaluate(request, frozen, day, cfg, intel)
                    row.update(effective_state=row["state"], published_on=day.isoformat())
                    preceding = day, row
                else:
                    row = _carried(request, day, preceding)
                if row["effective_state"] in VALID_STATES:
                    series.replace_date(
                        [{"code": code, "layer": "lt_primary"} for code in row["members"]],
                        trade_date=day,
                        source=TRUE_POOL_SOURCE,
                        universe_ok=True,
                    )
                row["next_trade_date"] = (
                    frozen.trade_dates[i + 1].isoformat()
                    if i + 1 < len(frozen.trade_dates)
                    else None
                )
                days[day.isoformat()] = row
        finally:
            series.close()
    finally:
        intel.close()
    return {
        "input_manifest_sha256": frozen.sha256,
        "rule": rule,
        "days": days,
        "consumed_fields": CONSUMED_FIELDS,
        "promotable": False,
        "mode": request.mode,
        "series_sha256": platform_experiment.digest((work / "pool-series.sqlite").read_bytes()),
    }
