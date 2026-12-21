"""历史池比较的 HTTP 响应合同；缺席字段通过 exclude_unset 保持原键集。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, JsonValue

from my_trader_pkg.research.pool_comparison_inputs import Arm, DayState, PoolComparisonRequest


class ResponseContract(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class CapabilitiesOut(ResponseContract):
    full_domain: Literal["available", "building"]
    candidate_timestamps: Literal["available", "building"]
    strict_pit: Literal["available", "building"]
    materialized_series: Literal["available", "building"]
    frozen_nt_market: Literal["available", "building"]
    nautilus_backtest: Literal["available", "building"]


class LayerCapabilityOut(CapabilitiesOut):
    lane: str
    layer: str


class OptionsOut(ResponseContract):
    rule_ids: list[str]
    strategy_ids: list[str]
    execution_config_ids: list[str]
    input_ids: list[str]
    capabilities: list[LayerCapabilityOut]


class RuleParametersOut(ResponseContract):
    lt_w_growth: float
    lt_w_quality: float
    lt_w_industry: float
    lt_w_valuation: float
    lt_w_position: float
    lt_path_adj: list[tuple[str, float, float, float, float, float]]
    lt_primary_soft_cap: int
    lt_primary_hard_cap: int


class RuleOut(ResponseContract):
    id: str
    parameters: RuleParametersOut
    sha256: str


class RuleChangeOut(ResponseContract):
    baseline: int | float | list[tuple[str, float, float, float, float, float]]
    variant: int | float | list[tuple[str, float, float, float, float, float]]


class BlockedPreflightOut(ResponseContract):
    request: PoolComparisonRequest
    preflight_id: None
    input_manifest_sha256: None
    capabilities: CapabilitiesOut
    blocker: Literal["adapter_building", "sealed_input_missing", "sealed_input_invalid"]


class ReadyPreflightOut(ResponseContract):
    request: PoolComparisonRequest
    preflight_id: str
    input_manifest_sha256: str
    capabilities: CapabilitiesOut
    trade_dates: list[str]
    expected_publication_dates: list[str]
    estimated_common_dates: list[str]
    gaps: dict[str, str]
    calendar_gaps: list[str]
    predecessor: str | None
    implementation_sha256: str
    rules: list[RuleOut]
    rule_diff: dict[str, RuleChangeOut]
    input_source: str


class AttemptOut(ResponseContract):
    comparison_id: str
    attempt_id: str
    previous_attempt_id: str | None
    ordinal: int
    state: Literal["PENDING", "RUNNING", "DONE", "FAILED", "CANCELLED"]
    result_quality: Literal["blocked", "partial", "complete"]
    cancel_requested: bool
    reason: str | None
    created_at: int
    finished_at: int | None
    strict_comparable: bool


class LinksOut(ResponseContract):
    self: str
    attempt: str
    days: str
    backtests: str


class LinkedAttemptOut(AttemptOut):
    links: LinksOut


class ComparisonOut(LinkedAttemptOut):
    current_attempt_id: str
    owner: str
    request: PoolComparisonRequest
    input_manifest_sha256: str


class ComparisonListOut(ResponseContract):
    limit: int
    offset: int
    items: list[ComparisonOut]


class AttemptsOut(ResponseContract):
    items: list[AttemptOut]


class ProgressOut(ResponseContract):
    requested_days: int
    finished_arms: int
    total_arms: int


class ArmStatusOut(ResponseContract):
    state: Literal["DONE", "FAILED"]
    reason: str | None
    reused_from: str | None


class ComparisonDetailOut(ComparisonOut):
    rules: list[RuleOut]
    progress: ProgressOut
    arms: dict[Arm, ArmStatusOut]


class PoolDayOut(ResponseContract):
    state: DayState
    reason: str | None
    effective_state: DayState
    members: list[str]
    decision_at: str
    available_at: str | None = None
    computed_at: str | None = None
    simulated_effective_at: str | None = None
    used_late_input: bool | None = None
    origin: str | None = None
    published_on: str | None = None
    next_trade_date: str | None = None


class ComparedDayOut(ResponseContract):
    date: str
    baseline: PoolDayOut | None
    variant: PoolDayOut | None


class DaysOut(ResponseContract):
    attempt_id: str
    total: int
    limit: int
    offset: int
    unprocessed: int
    items: list[ComparedDayOut]


class CandidateOut(ResponseContract):
    name: str
    reason: str | None
    rank: int | None
    score: float | None
    available_at: str
    origin: str
    dims: dict[str, JsonValue] | None = None
    path_type: str | None = None


class CandidateDiffOut(ResponseContract):
    code: str
    baseline: CandidateOut | None
    variant: CandidateOut | None
    baseline_member: bool
    variant_member: bool


class DiffOut(ComparedDayOut):
    attempt_id: str
    data_status: Literal["comparable_pool_members", "unavailable"]
    added: list[str]
    removed: list[str]
    kept: list[str]
    items: list[CandidateDiffOut]


class CandleOut(ResponseContract):
    t: int
    o: int | float
    h: int | float
    l: int | float
    c: int | float
    v: int | float


class CandlesOut(ResponseContract):
    mode: Literal["strict_pit"]
    bars: list[CandleOut]
    count: int
    instrument_id: str
    period: Literal["1d"]
    fq: Literal["none"]
    decision_at: str | None
    manifest_sha256: str | None
    missing_reason: str | None


class PerformanceDifferenceOut(ResponseContract):
    net_return: float
    max_drawdown: float
    turnover: float


class NtDayOut(ResponseContract):
    baseline_state: DayState
    variant_state: DayState
    execution_day: str | None
    exclusion_reason: str | None


class NtSegmentOut(ResponseContract):
    decisions: list[str]
    execution_days: list[str]
    # NT 运行回执由 runner 维护；保留各版本的证据键，不另建执行结果权威。
    arms: dict[Arm, dict[str, JsonValue]]
    performance_difference: PerformanceDifferenceOut | None
    reason: str | None = None
    loaded_market: dict[str, JsonValue] | None = None
    valuation_days: list[str] | None = None


class NtExecutionOut(ResponseContract):
    starting_cash: float
    cash_buffer: float
    commission_bps: float
    slippage_bps: float
    trade_size: int
    segment_days: int
    market_version: str
    adjustment: str
    strategy_id: str
    strategy_group: str
    mode: Literal["strict_pit", "retrospective"]
    symbol_cap: int
    fee_basis: str
    input_manifest_sha256: str


class NtWorkerOut(ResponseContract):
    pid: int
    parent_pid: int
    native_parent_pid: int


class BacktestsOut(ResponseContract):
    attempt_id: str
    strict_comparable: bool
    items: list[dict[str, JsonValue]]
    state: Literal["building", "not_run", "PENDING", "RUNNING", "DONE", "FAILED", "CANCELLED"]
    result_quality: Literal["blocked", "partial", "complete"] | None = None
    comparable_dates: list[str] | None = None
    days: dict[str, NtDayOut] | None = None
    segments: list[NtSegmentOut] | None = None
    arm_runs: dict[Arm, dict[str, JsonValue]] | None = None
    overall_metrics: PerformanceDifferenceOut | None = None
    promotion_allowed: bool | None = None
    reason: str | None = None
    detail: str | None = None
    execution: NtExecutionOut | None = None
    nt_worker: NtWorkerOut | None = None
