"""信息采集只读接口的响应合同，与实际投影逐字段对应。"""

from pydantic import BaseModel


class CollectionSection[T](BaseModel):
    state: str
    reason_code: str | None
    evidence_ref: str | None
    data: T


class CollectionObserved(BaseModel):
    requested_date: str
    observed_at: str


class CollectionTaskException(BaseModel):
    task_id: str
    reason_code: str


class CollectionScope(BaseModel):
    registration_id: str | None
    manifest_sha256: str | None
    dispatcher_enabled: bool | None
    edition: str | None
    installed_version: str | None
    task_exceptions: list[CollectionTaskException]


class CollectionCounts(BaseModel):
    due: int | None
    terminal: int | None
    unresolved: int | None
    overdue_artifacts: int | None


class CollectionArtifact(BaseModel):
    artifact_id: str
    task_id: str
    expected_date: str | None
    actual_date: str | None
    generated_at: str | None
    deadline: str | None
    status: str
    evidence_ref: str | None
    evidence_scope: str | None
    producer_run_id: str | None
    row_count: int | None


class CollectionReport(BaseModel):
    report_id: str
    name: str
    business_date: str
    status: str
    summary: str | None


class CollectionOverviewOut(CollectionObserved):
    scope: CollectionSection[CollectionScope]
    counts: CollectionSection[CollectionCounts]
    artifacts: CollectionSection[list[CollectionArtifact]]
    reports: CollectionSection[list[CollectionReport]]


class CollectionDayContext(BaseModel):
    calendar_state: str
    expected_snapshot_date: str | None
    scheduled_at: str | None


class CollectionSlot(BaseModel):
    task_id: str
    slot: str
    registration_id: str | None
    invocation_id: str | None
    run_id: str | None
    registration_state: str
    dispatch_state: str
    run_state: str
    raw_status: str | None
    returncode: int | None
    started_at: str | None
    finished_at: str | None
    deadline: str | None
    start_deadline: str | None
    dependencies: list[str]
    artifact_ids: list[str]
    reason_code: str | None
    evidence_ref: str | None
    heartbeat_evidence: str | None
    planned: bool
    due: bool
    issue: bool
    artifact_checks: list[CollectionArtifact]


class CollectionSlotsOut(CollectionObserved):
    state: str
    reason_code: str | None
    day_context: CollectionDayContext
    rows: list[CollectionSlot]
    next_cursor: str | None


class CollectionSourceAttempt(BaseModel):
    run_kind: str | None
    ok: bool | None
    silent_empty: bool | None
    n_rows: int | None
    latency_ms: int | float | None
    watermark: str | None
    observed_at: str | None
    reason_code: str | None
    production: bool


class CollectionSourceCoverage(BaseModel):
    gap_count: int | None
    observed_at: str | None


class CollectionSourceLag(BaseModel):
    sample_count: int
    invalid_time_count: int
    median_seconds: float | None


class CollectionSourceProduction(BaseModel):
    runs: int | None
    ok_runs: int | None


class CollectionSource(BaseModel):
    source_id: str
    name: str
    category: str
    channels: list[str]
    frequency: str
    backfill: str
    catalog_status: str
    runtime_status: str | None
    runtime_status_scope: str
    expected_today: bool | None
    actual_provider: str | None
    shadow_until: str | None
    primary: str | None
    backup: str | None
    attempts: list[CollectionSourceAttempt]
    coverage: CollectionSourceCoverage | None
    affected_tasks: list[str]
    lag_summary: CollectionSourceLag | None
    production_summary: CollectionSourceProduction | None
    reason_code: str | None


class CollectionSourcesOut(CollectionObserved):
    state: str
    reason_code: str | None
    rows: list[CollectionSource]
    next_cursor: str | None
