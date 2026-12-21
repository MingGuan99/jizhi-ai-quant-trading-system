/**
 * 计划任务页「人工停用登记」接口封装（W4b）：登记列表与暂停/恢复、禁用/启用、按清单恢复启用。
 *
 * 类型与 `web_monitor/scheduled_tasks_action_models.py` 对齐。写端点全部仅管理员；
 * `fetchWithAuth` 对 403 也带回响应体，「按清单恢复启用」权限不足时的提权命令文本取后端
 * 持锁后重算的 `detail.command`，前端不自行拼接。
 */
import { fetchWithAuth } from '@/lib/auth'

export type PauseRange = 'scheduled_only' | 'all'
export type HoldScope = 'dispatcher' | 'task'

export interface Hold {
  hold_id: string
  scope: HoldScope
  pause_range: PauseRange | null
  task: string | null
  operator: string
  web_user: string | null
  reason: string
  created_at: string
  expires_at: string
  released_at: string | null
  released_by: string | null
}

export interface HistoryEvent extends Partial<Hold> {
  event: 'placed' | 'released' | 'superseded' | 'expired' | string
  at: string
}

export interface HoldsData {
  observed_at: string
  /** 为假时 `dispatcher` 与 `tasks` 为空并不代表没有登记：登记文件读不出，派发器按全范围暂停处理。 */
  readable: boolean
  error: string | null
  unreadable_since: string | null
  dispatcher: Hold | null
  tasks: Hold[]
  history_readable: boolean
  history: HistoryEvent[]
}

export interface ReasonBody {
  reason: string
  /** 带时区；不给则用后端默认值（派发器到当日 24:00，任务到下一交易日 24:00）。 */
  expires_at?: string | null
}

export interface HoldPlaced {
  hold: Hold
  expiry_defaulted: boolean
}

export interface RestoreEnabledResult {
  task: string
  physical_name: string
  before: 'disabled'
  after: 'enabled' | 'disabled' | 'missing' | 'unknown'
}

/** 写端点失败时后端的错误体（FastAPI `detail`）。 */
export interface ActionErrorDetail {
  code: string
  message: string
  reason?: string
  physical_state?: string
  /** elevation_required 时后端给出的提权终端命令。 */
  command?: string
}

const BASE = '/api/ops/scheduled-tasks'

export const getHolds = (signal?: AbortSignal) =>
  fetchWithAuth<HoldsData>(`${BASE}/holds`, { cache: 'no-store', signal })

function post<T>(path: string, body: object) {
  return fetchWithAuth<T>(`${BASE}${path}`, { method: 'POST', body: JSON.stringify(body) })
}

const taskPath = (task: string) => `/${encodeURIComponent(task)}`

export const pauseDispatcher = (body: ReasonBody & { pause_range: PauseRange }) =>
  post<HoldPlaced>('/dispatcher/pause', body)
/** 撤销派发器暂停；带 `holdId` 时只撤销当时那一条登记，登记已变化时后端拒绝。 */
export const resumeDispatcher = (reason: string, holdId?: string) =>
  post<{ hold: Hold }>('/dispatcher/resume', holdId ? { reason, hold_id: holdId } : { reason })
export const disableTask = (task: string, body: ReasonBody) =>
  post<HoldPlaced>(`${taskPath(task)}/disable`, body)
/** 启用任务；带 `holdId` 时只撤销当时那一条登记，登记已变化时后端拒绝。 */
export const enableTask = (task: string, reason: string, holdId?: string) =>
  post<{ hold: Hold }>(`${taskPath(task)}/enable`, holdId ? { reason, hold_id: holdId } : { reason })
export const restoreEnabled = (task: string, reason: string) =>
  post<RestoreEnabledResult>(`${taskPath(task)}/restore-enabled`, { reason })

/** 从失败响应里取出错误体；形状不符时返回 null，调用方给通用提示。 */
export function actionError(data: unknown): ActionErrorDetail | null {
  const detail = (data as { detail?: unknown } | null)?.detail
  if (detail && typeof detail === 'object' && typeof (detail as ActionErrorDetail).code === 'string') {
    return detail as ActionErrorDetail
  }
  return null
}
