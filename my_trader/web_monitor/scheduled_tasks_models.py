"""计划任务页的响应模型；状态与原因码用枚举固定，前端类型由此对齐。"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, StringConstraints

PageState = Literal["normal", "paused", "disabled", "broken", "unknown", "not_applicable"]
ReasonCode = Literal[
    "manifest_unreadable",
    "registration_unreadable",
    "state_unreadable",
    "registration_absent",
    "edition_excluded",
    "policy_excluded",
    "physical_query_failed",
    "platform_unsupported",
    "manifest_disabled",
    "registered_disabled",
    "registration_mismatch",
    "registration_preparing",
    "registration_missing_task",
    "leaf_task_missing",
    "leaf_must_be_disabled",
    "leaf_run_level_not_highest",
    "leaf_triggers_present",
    "leaf_wrapper_mismatch",
    "contract_invalid",
    "leaf_temporarily_disabled_overdue",
    "physically_disabled",
    "operator_hold",
    "dispatcher_operator_pause",
    "dispatcher_paused",
    "dispatcher_stalled",
]
Health = Literal["abnormal", "running", "completed", "idle", "unreadable"]
PhysicalState = Literal["enabled", "disabled", "missing", "unknown"]
DispatcherState = Literal[
    "running",
    "dispatch_abnormal",
    "operator_paused",
    "paused",
    "waiting_registration",
    "waiting_lock",
    "lagging",
    "stalled",
    "unregistered",
    "unknown",
]
SentinelState = Literal["ok", "stalled", "disabled", "missing", "unknown"]
BannerCode = Literal[
    "manifest_unreadable",
    "state_unreadable",
    "registration_unreadable",
    "registration_absent",
    "registration_mismatch",
    "registration_preparing",
    "physical_query_failed",
    "platform_unsupported",
    "operator_hold_unreadable",
    "dispatcher_paused",
    "dispatcher_stalled",
    "sentinel_stalled",
    "ledger_unreadable",
    "verify_not_included",
    "verify_stale",
    "verify_expired",
    "verify_failed",
]
JobName = Literal["verify-registration", "settle-rehearsal"]
JobStatus = Literal["running", "finished", "timed_out", "spawn_failed", "interrupted"]


class ScheduledTaskSlotOut(BaseModel):
    slot: str
    status: str
    claimed_at: str | None = None
    finished_at: str | None = None
    #: 台账原文，含业务路径与错误文本；仅管理员可见。
    detail: str | None = None


class ScheduledTaskManifestSourceOut(BaseModel):
    readable: bool
    enabled: bool | None = None


class ScheduledTaskRegistrationSourceOut(BaseModel):
    readable: bool
    registered: bool | None = None
    disabled: bool | None = None


class ScheduledTaskPhysicalSourceOut(BaseModel):
    readable: bool
    state: PhysicalState
    reason: str | None = None


class ScheduledTaskRuntimeSourceOut(BaseModel):
    readable: bool


class ScheduledTaskSourcesOut(BaseModel):
    manifest: ScheduledTaskManifestSourceOut
    registration: ScheduledTaskRegistrationSourceOut
    physical: ScheduledTaskPhysicalSourceOut
    runtime: ScheduledTaskRuntimeSourceOut


class ScheduledTaskTodayOut(BaseModel):
    readable: bool
    health: Health
    total: int
    counts: dict[str, int]
    slots: list[ScheduledTaskSlotOut]


class ScheduledTaskRowOut(BaseModel):
    task: str
    physical_name: str
    batch: str | None = None
    type: str | None = None
    at: str | None = None
    days: str | None = None
    interval: int | None = None
    edition: str | None = None
    group: str | None = None
    dispatch: bool
    state: PageState
    reasons: list[ReasonCode]
    sources: ScheduledTaskSourcesOut
    disabled_since: str | None = None
    today: ScheduledTaskTodayOut
    last_result: ScheduledTaskSlotOut | None = None
    next_planned: str | None = None
    pending_requests: int | None = None


class ScheduledTaskListOut(BaseModel):
    observed_at: str
    cache_age_s: float
    timezone: Literal["Asia/Shanghai"]
    tasks: list[ScheduledTaskRowOut]


class ScheduledTaskBannerOut(BaseModel):
    code: BannerCode
    severity: Literal["info", "warning", "error"]
    message: str
    command: str | None = None


class ScheduledTaskDispatcherIssuesOut(BaseModel):
    physically_disabled: list[str]
    unresolved_n: int
    windows_requests_n: int
    submitted_stale_n: int


class ScheduledTaskDispatcherOut(BaseModel):
    state: DispatcherState
    task: str
    physical: PhysicalState
    heartbeat_stalled: bool = False
    heartbeat_readable: bool
    heartbeat_age_s: float | None = None
    heartbeat_ts: str | None = None
    pid: int | None = None
    ok: bool | None = None
    dispatch_ok: bool | None = None
    dispatcher_enabled: bool | None = None
    registration_id: str | None = None
    registration_state: str | None = None
    enabled_tasks_n: int | None = None
    disabled_tasks_n: int | None = None
    missed_today_n: int | None = None
    issues: ScheduledTaskDispatcherIssuesOut
    #: 锁与围栏诊断、单拍结论与错误原文；仅管理员可见。
    control: dict[str, Any] | None = None
    outcomes: dict[str, Any] | None = None
    round_error: str | None = None


class ScheduledTaskSelfhealOut(BaseModel):
    readable: bool
    limit: int
    date: str | None = None
    starts: int | None = None
    last_start: str | None = None
    #: 最近一次拉起的来源：``sentinel``（哨兵自愈）或 ``web``（页面拉起）。
    last_source: str | None = None


class ScheduledTaskSentinelOut(BaseModel):
    state: SentinelState
    task: str
    physical: PhysicalState
    last_run: str | None = None
    last_run_age_s: float | None = None
    stall_after_s: float
    selfheal: ScheduledTaskSelfhealOut


class ScheduledTaskCountsOut(BaseModel):
    total: int
    state: dict[PageState, int]
    health: dict[Health, int]


class ScheduledTaskRegistrationWindowOut(BaseModel):
    in_window: bool
    window: str | None = None
    calendar_basis: str | None = None
    next_open_at: str | None = None


class ScheduledTaskVerifyOut(BaseModel):
    """最近一次登记体检结论；``stale`` 表示体检早于当前登记，不参与判定。"""

    finished_at: str | None = None
    exit_code: int | None = None
    ok: bool
    stale: bool
    #: 体检完成已超过 7 天（或完成时刻不可解析）；同样不参与判定。
    expired: bool
    failure_code: str | None = None
    failure_task: str | None = None
    missing: list[str]


class ScheduledTaskOverviewOut(BaseModel):
    observed_at: str
    physical_observed_at: str
    cache_age_s: float
    timezone: Literal["Asia/Shanghai"]
    platform_supported: bool
    banners: list[ScheduledTaskBannerOut]
    dispatcher: ScheduledTaskDispatcherOut
    sentinel: ScheduledTaskSentinelOut
    counts: ScheduledTaskCountsOut
    attention: int
    registration_window: ScheduledTaskRegistrationWindowOut
    verify_included: bool
    verify: ScheduledTaskVerifyOut | None = None


class ScheduledTaskManifestOut(BaseModel):
    entry: str | None = None
    note: str | None = None
    additional_schedules: list[dict[str, Any]]
    catchup: str | None = None
    calendar_policy: str | None = None
    depends_on: list[str]


class ScheduledTaskRegistrationOut(BaseModel):
    registration_id: str | None = None
    registration_state: str | None = None
    manifest_sha256: str | None = None
    installed_manifest_sha256: str | None = None
    temporarily_disabled: bool
    overdue_since: str | None = None


class ScheduledTaskAdviceOut(BaseModel):
    text: str
    command: str


class ScheduledTaskDetailOut(ScheduledTaskRowOut):
    manifest: ScheduledTaskManifestOut
    registration: ScheduledTaskRegistrationOut
    recent_slots: list[ScheduledTaskSlotOut]
    #: 未决请求原文；仅管理员可见。
    requests: list[dict[str, Any]] | None = None
    advice: list[ScheduledTaskAdviceOut]


class ScheduledTaskTimelineSlotOut(ScheduledTaskSlotOut):
    task: str


class ScheduledTaskMinuteBucketOut(BaseModel):
    task: str
    hour: str
    counts: dict[str, int]


class ScheduledTaskIntervalOut(BaseModel):
    start: str
    end: str


class ScheduledTaskTimelineOut(BaseModel):
    day: str
    observed_at: str
    readable: bool
    slots: list[ScheduledTaskTimelineSlotOut]
    minute_buckets: list[ScheduledTaskMinuteBucketOut]
    heartbeat_gaps: list[ScheduledTaskIntervalOut]
    heartbeat_history_available: bool
    zero_dispatch_gaps: list[ScheduledTaskIntervalOut]
    gap_threshold_minutes: int


class ScheduledTaskDriftChangeOut(BaseModel):
    task: str
    change: Literal[
        "added", "removed", "disabled_in_manifest", "enabled_in_manifest", "binding_missing"
    ]


class ScheduledTaskDriftOut(BaseModel):
    observed_at: str
    readable: bool
    reason: ReasonCode | None = None
    in_sync: bool
    manifest_sha256: str | None = None
    receipt_manifest_sha256: str | None = None
    registration_state: str | None = None
    changes: list[ScheduledTaskDriftChangeOut]
    entry_level_diff_available: bool
    registration_window: ScheduledTaskRegistrationWindowOut
    command: str


class ScheduledTaskExplainStepOut(BaseModel):
    key: Literal["registration", "physical", "dispatcher", "slot", "upstream", "requests"]
    title: str
    ok: bool | None = None
    code: str
    source: str
    value: Any = None


class ScheduledTaskExplainOut(BaseModel):
    task: str
    observed_at: str
    first_failed: str | None = None
    steps: list[ScheduledTaskExplainStepOut]


class ScheduledTaskHistoryDayOut(BaseModel):
    day: str
    readable: bool
    health: Health
    counts: dict[str, int]
    slots: list[ScheduledTaskSlotOut]


class ScheduledTaskHistoryOut(BaseModel):
    task: str
    observed_at: str
    days: list[ScheduledTaskHistoryDayOut]


class ScheduledTaskLogTailOut(BaseModel):
    kind: Literal["dispatcher", "runner"]
    readable: bool
    lines: list[str]
    truncated: bool
    size_bytes: int | None = None


class ScheduledTaskDiagnosticsOut(BaseModel):
    """诊断包；仅管理员可取，收据只带登记摘要字段。"""

    observed_at: str
    overview: ScheduledTaskOverviewOut
    tasks: list[ScheduledTaskRowOut]
    heartbeat: dict[str, Any] | None = None
    registration: dict[str, Any]
    control: dict[str, Any]
    drift: ScheduledTaskDriftOut
    logs: dict[str, ScheduledTaskLogTailOut]


class ScheduledTaskJobStartOut(BaseModel):
    job: JobName
    started: bool
    run_id: str


class ScheduledTaskJobResultOut(BaseModel):
    job: JobName
    run_id: str
    status: JobStatus
    registration_id: str | None = None
    argv: list[str]
    started_at: str
    finished_at: str | None = None
    exit_code: int | None = None


class ScheduledTaskJobOutputOut(BaseModel):
    readable: bool
    lines: list[str]
    truncated: bool


class ScheduledTaskJobVerifyOut(BaseModel):
    failure_code: str | None = None
    failure_task: str | None = None
    missing: list[str]


class ScheduledTaskJobOut(BaseModel):
    """后台作业状态；输出含路径与错误原文，端点仅管理员可取。"""

    job: JobName
    running: bool
    result: ScheduledTaskJobResultOut | None = None
    output: ScheduledTaskJobOutputOut
    verify: ScheduledTaskJobVerifyOut | None = None
    #: 演练结清的计划条目（``kind`` 为 ``request`` / ``closure``，其余为 CLI 原样字段）。
    plan: list[dict[str, Any]] | None = None


class ScheduledTaskAuditEntryOut(BaseModel):
    ts: str
    action: str
    success: bool
    args: dict[str, Any]
    error: str | None = None


class ScheduledTaskOperationsOut(BaseModel):
    """本页写操作的审计记录与人工结清留痕，各取最近 50 条（新的在前）；仅管理员。"""

    audit_readable: bool
    audit: list[ScheduledTaskAuditEntryOut]
    settlements_readable: bool
    settlements: list[dict[str, Any]]


class ScheduledTaskReasonIn(BaseModel):
    """L1 起写端点的请求体：只收原因（去首尾空白后 1–200 字），目标与参数一律由服务端决定。"""

    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]


class ScheduledTaskDispatcherStartOut(BaseModel):
    started: bool
    starts: int
    limit: int
    last_start: str | None = None


class ScheduledTaskSentinelRunOut(BaseModel):
    started: bool
    task: str
