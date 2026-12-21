/**
 * xtquant 数据开关 + 自动修复控制面 API 客户端（2026-12-03）。
 *
 * 与后端 ``web_monitor/routers/xtquant_admin.py`` 契约对齐：
 * - 跨进程控制面是**文件**（``<data>/xtquant/control.json`` /
 *   ``<data>/xtquant/selfheal_status.json``），Web 只经 REST 读状态、写请求，
 *   不直连 launcher 进程；
 * - 所有函数返回 ``XtquantResult``（不抛异常）：调用方必须显式渲染失败原因，
 *   不得把「请求失败」当「已生效」（开关/修复的真实生效由 launcher 旋转状态文件）。
 */

import { detailText, fetchWithAuth } from '@/lib/auth'

export type XtquantEngineState = 'started' | 'failed' | 'restarting' | 'unknown'
export type XtquantQuoteState = 'active' | 'stale' | 'none' | 'unknown'

/** 当前 Web 进程生效的 xtquant env 摘要。 */
export interface XtquantEnvSummary {
  data_enabled: boolean
  userdata_dir: string
}

/** 同进程 /api/health 口径的 engine/quote 摘要。 */
export interface XtquantHealthSummary {
  engine_online: boolean
  cmd_state: string
  quote_state: XtquantQuoteState
  quote_source: string | null
  quote_age_sec: number | null
}

/** 控制文件内容（launcher 尚未消费的待生效请求）。 */
export interface XtquantControl {
  schema_version: number
  request_id: string
  data_enabled: boolean | null
  repair: boolean
  requested_at: string
}

/** launcher 已消费的控制请求（applied_at 回执，供面板确认真实落地结果）。 */
export interface XtquantAppliedControl extends XtquantControl {
  applied_at: string
  applied_action: string
}

/** 自愈状态（launcher 每轮原子写；文件缺失时为缺失态）。 */
export interface XtquantStatus {
  schema_version: number
  data_dir: string
  status_file_path: string
  status_file_present: boolean
  status_file_error: string
  checked_at: string
  data_enabled: boolean
  userdata_dir: string
  engine_state: XtquantEngineState
  quote_state: XtquantQuoteState
  quote_source: string
  last_repair_at: string | null
  repair_count: number
  last_error: string
  env: XtquantEnvSummary
  health: XtquantHealthSummary
  pending_control: XtquantControl | null
  /** launcher 最近一次已消费请求；无则 null（旧后端可能缺该键，按 null 处理）。 */
  last_control: XtquantAppliedControl | null
}

/** POST data-switch / repair 的受理回执。 */
export interface XtquantControlAck {
  accepted: true
  request_id: string
  data_enabled: boolean | null
  repair: boolean
  requested_at: string
}

export interface XtquantFailure {
  ok: false
  status: number
  message: string
}

export type XtquantResult<T> = { ok: true; data: T } | XtquantFailure

const AUTH_EXPIRED_MESSAGE = '登录已失效，请重新登录后重试'
const SWITCH_PERMISSION_MESSAGE = '权限不足：切换 xtquant 数据开关需要交易或管理员权限'
/** 修复轮询节奏：任务契约 5s × 12 次（合计 60s）。 */
export const XTQUANT_REPAIR_POLL_INTERVAL_MS = 5000
export const XTQUANT_REPAIR_POLL_ATTEMPTS = 12

function errorDetail(payload: unknown): string {
  if (payload && typeof payload === 'object' && 'detail' in payload) {
    return detailText((payload as { detail?: unknown }).detail, '')
  }
  return ''
}

function failureMessage(status: number, payload: unknown, fallback: string): string {
  if (status === 401) return AUTH_EXPIRED_MESSAGE
  if (status === 403) return errorDetail(payload) || SWITCH_PERMISSION_MESSAGE
  const detail = errorDetail(payload)
  if (detail) return detail
  return status > 0 ? `${fallback}（HTTP ${status}）` : fallback
}

function networkMessage(action: string, error: unknown): string {
  const reason = error instanceof Error && error.message ? `：${error.message}` : ''
  return `${action}失败（网络异常）${reason}`
}

/** 读 launcher 自愈状态 + 同进程健康摘要 + env 摘要。 */
export async function fetchXtquantStatus(): Promise<XtquantResult<XtquantStatus>> {
  try {
    const { data, ok, status } = await fetchWithAuth<XtquantStatus>('/api/xtquant/status', {
      cache: 'no-store',
    })
    if (ok && data) return { ok: true, data }
    return { ok: false, status, message: failureMessage(status, data, '读取 xtquant 状态失败') }
  } catch (error) {
    return { ok: false, status: 0, message: networkMessage('读取 xtquant 状态', error) }
  }
}

async function postControl(url: string, body?: unknown): Promise<XtquantResult<XtquantControlAck>> {
  try {
    const { data, ok, status } = await fetchWithAuth<XtquantControlAck>(url, {
      method: 'POST',
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    })
    if (ok && data?.accepted === true) return { ok: true, data }
    return { ok: false, status, message: failureMessage(status, data, '提交控制请求失败') }
  } catch (error) {
    return { ok: false, status: 0, message: networkMessage('提交控制请求', error) }
  }
}

/** 写数据开关控制请求（launcher 下一轮轮询生效）。 */
export function setXtquantDataEnabled(enabled: boolean): Promise<XtquantResult<XtquantControlAck>> {
  return postControl('/api/xtquant/data-switch', { enabled })
}

/** 写自动修复控制请求（repair=true、data_enabled=null）。 */
export function requestXtquantRepair(): Promise<XtquantResult<XtquantControlAck>> {
  return postControl('/api/xtquant/repair')
}

/**
 * 修复是否已被 launcher 确认完成（旧后端兼容口径）。
 *
 * 只有两个信号：① ``repair_count`` 增加；② ``last_repair_at`` 从 null/旧值变为新值。
 * 该口径只认「重启」，``repair:env_refreshed`` 这类无需重启的成功路径识别不到，
 * 因此新后端应优先用 :func:`matchedAppliedRepair` 按 request_id 确认。
 */
export function hasRepairCompleted(before: XtquantStatus | null, after: XtquantStatus): boolean {
  const hasRepairHistory = after.repair_count > 0 || after.last_repair_at !== null
  if (!hasRepairHistory) return false
  if (before === null) return true
  if (after.repair_count > before.repair_count) return true
  return after.last_repair_at !== null && after.last_repair_at !== before.last_repair_at
}

/**
 * 取与本次修复 request_id 对应的已消费回执。
 *
 * launcher 消费后回写 ``applied_at``/``applied_action``；同一 request_id 即说明
 * 请求已被处理。「已处理」可能是重启、也可能只是重探环境，需再由
 * :func:`repairAckMessage` 区分，不能把「没重启」当成「没执行」。
 */
export function matchedAppliedRepair(
  after: XtquantStatus,
  requestId: string,
): XtquantAppliedControl | null {
  const applied = after.last_control
  if (!applied || !applied.repair) return null
  return applied.request_id === requestId ? applied : null
}

/** 把 launcher 的 ``applied_action`` 翻成面板可读结论。 */
export function repairAckMessage(applied: XtquantAppliedControl): string {
  const action = applied.applied_action
  if (action.startsWith('repair:restart')) return '自动修复已确认：launcher 已触发行情引擎重启'
  if (action === 'repair:env_refreshed') {
    return '自动修复已确认：launcher 已重探 QMT 环境（引擎在线、行情未断流，无需重启）'
  }
  if (action === 'repair:no_env') {
    return '自动修复未执行：launcher 未解析到 xtquant 环境（userdata/数据开关）'
  }
  if (action.startsWith('error:')) return `自动修复执行异常：${action}`
  return `自动修复已确认：launcher 回执 ${action || 'empty'}`
}
