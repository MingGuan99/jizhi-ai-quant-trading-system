/**
 * 计划任务页的只读接口封装。
 *
 * 类型与 `web_monitor/scheduled_tasks_models.py` 逐字段对齐；状态与原因码用字面量联合固定。
 * 后端对非管理员直接不返回 `detail`、`control`、`outcomes`、`round_error`、`requests`
 * （置为 null），日志尾与诊断包对非管理员返回 403。
 */
import { apiUrl, authHeaders, fetchWithAuth, handleAuthError } from '@/lib/auth'
import { filenameFromContentDisposition } from '@/lib/export'

export type PageState = 'normal' | 'paused' | 'disabled' | 'broken' | 'unknown' | 'not_applicable'
export type ReasonCode =
  | 'manifest_unreadable'
  | 'registration_unreadable'
  | 'state_unreadable'
  | 'registration_absent'
  | 'edition_excluded'
  | 'policy_excluded'
  | 'physical_query_failed'
  | 'platform_unsupported'
  | 'manifest_disabled'
  | 'registered_disabled'
  | 'registration_mismatch'
  | 'registration_preparing'
  | 'registration_missing_task'
  | 'leaf_task_missing'
  | 'leaf_must_be_disabled'
  | 'leaf_run_level_not_highest'
  | 'leaf_triggers_present'
  | 'leaf_wrapper_mismatch'
  | 'contract_invalid'
  | 'leaf_temporarily_disabled_overdue'
  | 'physically_disabled'
  | 'operator_hold'
  | 'dispatcher_operator_pause'
  | 'dispatcher_paused'
  | 'dispatcher_stalled'
export type Health = 'abnormal' | 'running' | 'completed' | 'idle' | 'unreadable'
export type PhysicalState = 'enabled' | 'disabled' | 'missing' | 'unknown'
export type DispatcherState =
  | 'running'
  | 'dispatch_abnormal'
  | 'operator_paused'
  | 'paused'
  | 'waiting_registration'
  | 'waiting_lock'
  | 'lagging'
  | 'stalled'
  | 'unregistered'
  | 'unknown'
export type SentinelState = 'ok' | 'stalled' | 'disabled' | 'missing' | 'unknown'
export type BannerCode =
  | 'manifest_unreadable'
  | 'state_unreadable'
  | 'registration_unreadable'
  | 'registration_absent'
  | 'registration_mismatch'
  | 'registration_preparing'
  | 'physical_query_failed'
  | 'platform_unsupported'
  | 'operator_hold_unreadable'
  | 'dispatcher_paused'
  | 'dispatcher_stalled'
  | 'sentinel_stalled'
  | 'ledger_unreadable'
  | 'verify_not_included'
  | 'verify_stale'
  | 'verify_expired'
  | 'verify_failed'

export interface Slot {
  slot: string
  /** 台账状态全集，另含后端补出的 `planned`（未到点）与 `no_record`（已到点而台账无行）。 */
  status: string
  claimed_at: string | null
  finished_at: string | null
  /** 台账原文；仅管理员可见，非管理员恒为 null。 */
  detail: string | null
}

export interface TaskSources {
  manifest: { readable: boolean; enabled: boolean | null }
  registration: { readable: boolean; registered: boolean | null; disabled: boolean | null }
  physical: { readable: boolean; state: PhysicalState; reason: string | null }
  runtime: { readable: boolean }
}

export interface TodaySummary {
  readable: boolean
  health: Health
  total: number
  counts: Record<string, number>
  slots: Slot[]
}

export interface TaskRow {
  task: string
  physical_name: string
  batch: string | null
  type: string | null
  at: string | null
  days: string | null
  interval: number | null
  edition: string | null
  group: string | null
  dispatch: boolean
  state: PageState
  reasons: ReasonCode[]
  sources: TaskSources
  disabled_since: string | null
  today: TodaySummary
  last_result: Slot | null
  next_planned: string | null
  pending_requests: number | null
}

export interface TaskList {
  observed_at: string
  cache_age_s: number
  timezone: 'Asia/Shanghai'
  tasks: TaskRow[]
}

export interface Banner {
  code: BannerCode
  severity: 'info' | 'warning' | 'error'
  message: string
  command: string | null
}

export interface DispatcherCardData {
  state: DispatcherState
  task: string
  physical: PhysicalState
  /** 人工暂停期间心跳仍停更：state 保持 operator_paused，停摆事实由此字段给出。 */
  heartbeat_stalled?: boolean
  heartbeat_readable: boolean
  heartbeat_age_s: number | null
  heartbeat_ts: string | null
  pid: number | null
  ok: boolean | null
  dispatch_ok: boolean | null
  dispatcher_enabled: boolean | null
  registration_id: string | null
  registration_state: string | null
  enabled_tasks_n: number | null
  disabled_tasks_n: number | null
  missed_today_n: number | null
  issues: {
    physically_disabled: string[]
    unresolved_n: number
    windows_requests_n: number
    submitted_stale_n: number
  }
  /** 锁与围栏诊断、单拍结论与错误原文；仅管理员可见。 */
  control: Record<string, unknown> | null
  outcomes: Record<string, unknown> | null
  round_error: string | null
}

export interface SentinelCardData {
  state: SentinelState
  task: string
  physical: PhysicalState
  last_run: string | null
  last_run_age_s: number | null
  stall_after_s: number
  selfheal: {
    readable: boolean
    limit: number
    date: string | null
    starts: number | null
    last_start: string | null
    /** 最近一次拉起的来源：`sentinel`（哨兵自愈）或 `web`（页面拉起）。 */
    last_source?: string | null
  }
}

export interface RegistrationWindow {
  in_window: boolean
  window: string | null
  calendar_basis: string | null
  next_open_at: string | null
}

export interface Overview {
  observed_at: string
  physical_observed_at: string
  cache_age_s: number
  timezone: 'Asia/Shanghai'
  platform_supported: boolean
  banners: Banner[]
  dispatcher: DispatcherCardData
  sentinel: SentinelCardData
  counts: { total: number; state: Record<PageState, number>; health: Record<Health, number> }
  attention: number
  registration_window: RegistrationWindow
  verify_included: boolean
  /** 最近一次登记体检结论；从未体检为 null。`stale` 表示体检早于当前登记，不参与判定。 */
  verify: {
    finished_at: string | null
    exit_code: number | null
    ok: boolean
    stale: boolean
    /** 体检完成已超过 7 天（或完成时刻不可解析）：不参与判定，横幅如实标注。 */
    expired: boolean
    failure_code: string | null
    failure_task: string | null
    missing: string[]
  } | null
}

export interface Advice {
  text: string
  command: string
}

export interface TaskDetail extends TaskRow {
  manifest: {
    entry: string | null
    note: string | null
    additional_schedules: Record<string, unknown>[]
    catchup: string | null
    calendar_policy: string | null
    depends_on: string[]
  }
  registration: {
    registration_id: string | null
    registration_state: string | null
    manifest_sha256: string | null
    installed_manifest_sha256: string | null
    temporarily_disabled: boolean
    overdue_since: string | null
  }
  recent_slots: Slot[]
  /** 未决请求原文；仅管理员可见。 */
  requests: Record<string, unknown>[] | null
  advice: Advice[]
}

export interface TimelineSlot extends Slot {
  task: string
}

export interface Interval {
  start: string
  end: string
}

export interface Timeline {
  day: string
  observed_at: string
  readable: boolean
  slots: TimelineSlot[]
  minute_buckets: { task: string; hour: string; counts: Record<string, number> }[]
  heartbeat_gaps: Interval[]
  heartbeat_history_available: boolean
  zero_dispatch_gaps: Interval[]
  gap_threshold_minutes: number
}

export type DriftChangeKind =
  | 'added'
  | 'removed'
  | 'disabled_in_manifest'
  | 'enabled_in_manifest'
  | 'binding_missing'

export interface Drift {
  observed_at: string
  readable: boolean
  reason: ReasonCode | null
  in_sync: boolean
  manifest_sha256: string | null
  receipt_manifest_sha256: string | null
  registration_state: string | null
  changes: { task: string; change: DriftChangeKind }[]
  entry_level_diff_available: boolean
  registration_window: RegistrationWindow
  command: string
}

export type ExplainKey = 'registration' | 'physical' | 'dispatcher' | 'slot' | 'upstream' | 'requests'

export interface ExplainStep {
  key: ExplainKey
  title: string
  /** `null` 表示在等别人，不算本任务的失败。 */
  ok: boolean | null
  code: string
  source: string
  value: unknown
}

export interface Explain {
  task: string
  observed_at: string
  first_failed: string | null
  steps: ExplainStep[]
}

export interface HistoryDay {
  day: string
  readable: boolean
  health: Health
  counts: Record<string, number>
  slots: Slot[]
}

export interface History {
  task: string
  observed_at: string
  days: HistoryDay[]
}

export type LogKind = 'dispatcher' | 'runner'

export interface LogTailData {
  kind: LogKind
  readable: boolean
  lines: string[]
  truncated: boolean
  size_bytes: number | null
}

const BASE = '/api/ops/scheduled-tasks'

function get<T>(path: string, params: Record<string, string | number | undefined> = {}, signal?: AbortSignal) {
  const query = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== '') query.set(key, String(value))
  }
  return fetchWithAuth<T>(`${BASE}${path}${query.size ? `?${query}` : ''}`, { cache: 'no-store', signal })
}

const taskPath = (task: string) => `/${encodeURIComponent(task)}`

/** `fresh` 绕过后端 15 秒物理查询缓存；同一用户 10 秒内只放行一次。 */
export const getOverview = (fresh = false, signal?: AbortSignal) =>
  get<Overview>('/overview', { fresh: fresh ? 1 : undefined }, signal)
export const getTasks = (fresh = false, signal?: AbortSignal) =>
  get<TaskList>('', { fresh: fresh ? 1 : undefined }, signal)
export const getTask = (task: string, signal?: AbortSignal) => get<TaskDetail>(taskPath(task), {}, signal)
export const getTimeline = (day?: string, signal?: AbortSignal) => get<Timeline>('/timeline', { day }, signal)
export const getDrift = (signal?: AbortSignal) => get<Drift>('/drift', {}, signal)
export const getExplain = (task: string, signal?: AbortSignal) =>
  get<Explain>(`${taskPath(task)}/explain`, {}, signal)
export const getHistory = (task: string, days = 7, signal?: AbortSignal) =>
  get<History>(`${taskPath(task)}/history`, { days }, signal)
export const getLogTail = (kind: LogKind, lines = 200, task?: string, signal?: AbortSignal) =>
  get<LogTailData>(`/logs/${kind}`, { lines, task }, signal)

export interface DiagnosticsDownload {
  ok: boolean
  status: number
  blob: Blob | null
  filename: string
}

/** 诊断包（附件）；仅管理员。文件名取服务端 `Content-Disposition`，带观测时刻。 */
export async function downloadDiagnostics(): Promise<DiagnosticsDownload> {
  const fallback = 'scheduled-tasks-diagnostics.json'
  const res = await fetch(apiUrl(`${BASE}/diagnostics`), {
    credentials: 'include',
    cache: 'no-store',
    headers: await authHeaders(),
  })
  if ((await handleAuthError(res)) || !res.ok) {
    return { ok: false, status: res.status, blob: null, filename: fallback }
  }
  return {
    ok: true,
    status: res.status,
    blob: await res.blob(),
    filename: filenameFromContentDisposition(res.headers.get('content-disposition')) ?? fallback,
  }
}

const SENTINEL_ALERT_TAG = '[task-sentinel]'

/** 哨兵最近告警：复用门禁健康页的告警流水尾部，只按哨兵来源过滤，不另读一遍。 */
export async function getSentinelAlerts(signal?: AbortSignal): Promise<{ ok: boolean; lines: string[] }> {
  const { ok, data } = await fetchWithAuth<{ ci_alerts_tail?: unknown }>('/api/gate/summary', {
    cache: 'no-store',
    signal,
  })
  if (!ok || !data || !Array.isArray(data.ci_alerts_tail)) return { ok: false, lines: [] }
  return {
    ok: true,
    lines: data.ci_alerts_tail.filter(
      (line): line is string => typeof line === 'string' && line.includes(SENTINEL_ALERT_TAG),
    ),
  }
}

/** 写端点的统一返回：不透传原始异常，页面只按状态码给固定提示。 */
export interface ActionResult {
  ok: boolean
  status: number
  /** 后端给出的固定错误码（如 `job_running`）；成功时为 null。 */
  code: string | null
  /** 后台作业提交成功时返回的本次运行编号。 */
  runId: string | null
  /** 成功响应的原始数据（如 `{hold}`）；撤销据此绑定到当时那一条登记。 */
  data?: unknown
}

export type JobName = 'verify-registration' | 'settle-rehearsal'
export type JobStatus = 'running' | 'finished' | 'timed_out' | 'spawn_failed' | 'interrupted'

export interface JobResult {
  job: JobName
  run_id: string
  status: JobStatus
  registration_id: string | null
  argv: string[]
  started_at: string
  finished_at: string | null
  exit_code: number | null
}

/** 演练结清的计划条目：`kind` 为 `request` / `closure`，其余字段是 CLI 原样输出。 */
export type SettlePlanEntry = { kind: 'request' | 'closure'; task?: string; slot?: string; decision?: string } & Record<
  string,
  unknown
>

export interface JobState {
  job: JobName
  running: boolean
  result: JobResult | null
  output: { readable: boolean; lines: string[]; truncated: boolean }
  verify: { failure_code: string | null; failure_task: string | null; missing: string[] } | null
  plan: SettlePlanEntry[] | null
}

export interface AuditEntry {
  ts: string
  action: string
  success: boolean
  args: Record<string, unknown>
  error: string | null
}

export interface OperationsData {
  audit_readable: boolean
  audit: AuditEntry[]
  settlements_readable: boolean
  settlements: Record<string, unknown>[]
}

async function post(path: string, body?: Record<string, unknown>): Promise<ActionResult> {
  const { ok, status, data } = await fetchWithAuth<{ detail?: unknown; run_id?: unknown }>(`${BASE}${path}`, {
    method: 'POST',
    cache: 'no-store',
    ...(body ? { body: JSON.stringify(body) } : {}),
  })
  const detail = data?.detail
  return {
    ok,
    status,
    code: ok || typeof detail !== 'string' ? null : detail,
    runId: ok && typeof data?.run_id === 'string' ? data.run_id : null,
  }
}

/** 后台只读作业（体检登记、演练结清）：无需原因；同一作业在跑时返回 409。 */
export const startJob = (job: JobName) => post(`/jobs/${job}`)
export const getJob = (job: JobName, signal?: AbortSignal) => get<JobState>(`/jobs/${job}`, {}, signal)
export const getOperations = (signal?: AbortSignal) => get<OperationsData>('/operations', {}, signal)

/** 拉起派发器（L1，二期后端端点；前端特性开关默认关，开关打开前不会被调用）。 */
export const startDispatcher = (reason: string) => post('/dispatcher/start', { reason })
/** 立即巡检一次（L1，`schtasks /run` 哨兵任务；同上）。 */
export const runSentinel = (reason: string) => post('/sentinel/run', { reason })
