/**
 * 派发行为按钮的纯函数：影响面估算、置灰原因与写端点结果适配。
 *
 * 影响面只统计「今日」仍在等待的槽位（任务表里的今日槽位摘要），明天以后的槽位不在
 * 当前数据里，所以数字是「预计」，确认框里如实标注。
 */
import { instantMs, type TimeValue } from './beijingTime'
import type { ActionResult, TaskRow } from '@/lib/scheduledTasksApi'
import { actionError, type PauseRange } from '@/lib/scheduledTasksHoldsApi'

export const LIVE_MARKER = 'XtquantLive'
const WAITING = new Set(['waiting', 'blocked'])

export interface PauseImpact {
  /** 到期前预计受影响的槽位数（仅今日，估算）。 */
  slots: number
  /** 受影响槽位里属于实盘会话类的任务名。 */
  live: string[]
  /** 看门狗类任务（名称含 watchdog）：受影响的与被保留的分开列。 */
  watchdogsPaused: string[]
  watchdogsKept: string[]
}

const isWatchdog = (task: string) => task.includes('watchdog')

export function pauseImpact(tasks: TaskRow[], range: PauseRange, expiresAt: TimeValue, now: TimeValue): PauseImpact {
  const from = instantMs(now)
  const until = instantMs(expiresAt)
  const impact: PauseImpact = { slots: 0, live: [], watchdogsPaused: [], watchdogsKept: [] }
  for (const row of tasks) {
    if (!row.dispatch || row.state === 'not_applicable' || row.state === 'disabled') continue
    const kept = range === 'scheduled_only' && row.type === 'minute'
    const waiting = row.today.slots.filter((slot) => {
      if (!WAITING.has(slot.status)) return false
      const at = instantMs(slot.slot)
      if (at === null) return false
      return (from === null || at > from) && (until === null || at <= until)
    }).length
    if (isWatchdog(row.task)) (kept ? impact.watchdogsKept : impact.watchdogsPaused).push(row.task)
    if (kept) continue
    impact.slots += waiting
    if (waiting > 0 && row.task.includes(LIVE_MARKER)) impact.live.push(row.task)
  }
  return impact
}

export function pauseImpactText(impact: PauseImpact, range: PauseRange): string {
  const parts = [
    `全部受派发器管理的${range === 'all' ? '任务' : '定时业务批'}停止新提交，期间到点的槽记为 missed（恢复后可经当日补跑重开）。`,
    `到期前预计影响约 ${impact.slots} 个槽位（仅统计今日，以任务表为准）。`,
  ]
  if (impact.live.length > 0) parts.push(`其中实盘会话类任务：${impact.live.join('、')}。`)
  if (impact.watchdogsPaused.length > 0) {
    parts.push(`看门狗将一并暂停：${impact.watchdogsPaused.join('、')}，期间资金链路与进程健康无人盯。`)
  }
  if (impact.watchdogsKept.length > 0) parts.push(`分钟级看门狗保留运行：${impact.watchdogsKept.join('、')}。`)
  return parts.join(' ')
}

export const DISABLE_IMPACT =
  '禁用期间该任务的槽位记为跳过，事后不能补跑；需要补跑请改用暂停派发。到期后自动恢复，从下一个到期槽起重新派发。'

export const RESTORE_IMPACT =
  '清单与登记都要求启用，但物理任务被禁用。将对物理任务执行启用（只启用，不改清单与登记），执行后立即重查物理态。'

export const LIVE_TASK_BLOCKED = '实盘登录、会话类任务不提供单任务写操作（属 L3）'

/** 禁用按钮的置灰原因；不可用时给出说明，而不是隐藏。 */
export function disableBlockedReason(row: TaskRow): string | null {
  if (!row.dispatch) return '该任务不由派发器管理，人工停用对它无效'
  if (row.task.includes(LIVE_MARKER)) return LIVE_TASK_BLOCKED
  if (row.state === 'not_applicable') return '该任务在本机不适用'
  return null
}

/** 「按清单恢复启用」只在清单与登记都要求启用、物理态为禁用时出现；实盘会话类属 L3，不出现。 */
export function restoreAvailable(row: TaskRow): boolean {
  if (row.task.includes(LIVE_MARKER)) return false
  return (
    row.sources.manifest.enabled === true &&
    row.sources.registration.registered === true &&
    row.sources.registration.disabled === false &&
    row.sources.physical.state === 'disabled'
  )
}

/** 写端点响应 → 页面统一的 `ActionResult`；错误体取自 FastAPI `detail` 的固定错误码。 */
export function toActionResult(response: { ok: boolean; status: number; data: unknown }): ActionResult {
  const code = response.ok ? null : (actionError(response.data)?.code ?? null)
  return { ok: response.ok, status: response.status, code, runId: null, data: response.data }
}
