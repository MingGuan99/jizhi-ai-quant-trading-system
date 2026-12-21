/**
 * 计划任务页「修复建议」的分诊（纯函数）。
 *
 * 只消费既有 `overview` 判据，不新增后端状态；顺序按「先恢复登记，再拉起/体检」。
 *
 * 能力边界（计划任务页 SPEC §6）：Web 进程**不自行提权**，注册/恢复事务需要管理员令牌，
 * 因此这两步只给可复制命令与注册窗口提示；可一键执行的只有后端已提供的幂等操作
 * （拉起派发器 / 立即巡检 / 立即体检登记），与「运维操作」区同名按钮等价。
 */
import type { Overview, RegistrationWindow } from '@/lib/scheduledTasksApi'
import {
  dispatcherStartDisabledReason,
  sentinelRunDisabledReason,
  verifyDisabledReason,
} from './opsActions'
import { windowText } from './statusLabels'

/** 与后端 `scheduled_tasks_status.COMMANDS["register"]` 同一命令（本页不执行）。 */
export const REGISTER_COMMAND = 'python scripts\\register_customer_tasks.py'

export type RepairActionKind = 'start-dispatcher' | 'verify-registration' | 'run-sentinel'

export interface RepairActionStep {
  id: string
  kind: 'action'
  action: RepairActionKind
  title: string
  detail: string
  disabledReason: string | null
}

export interface RepairCommandStep {
  id: string
  kind: 'command'
  title: string
  detail: string
  command: string
  note: string
}

export type RepairStep = RepairActionStep | RepairCommandStep

export interface RepairPlan {
  needed: boolean
  severity: 'info' | 'warning' | 'error'
  summary: string
  steps: RepairStep[]
}

function registerNote(window: RegistrationWindow): string {
  if (window.in_window) {
    return `${windowText(window)}：窗口内禁止注册，等窗口结束后在提权终端执行本命令（本页不执行）。`
  }
  return `${windowText(window)}：请以管理员令牌在提权终端执行（本页不执行注册）。`
}

export function buildRepairPlan(overview: Overview, verifyActive: boolean): RepairPlan {
  const { dispatcher, sentinel, banners } = overview
  // 兼容旧快照/测试 mock：概览字段可能缺失，缺失按"无体检结论"处理（与后端 null 同义）。
  const verify = overview.verify ?? null
  const registrationWindow = overview.registration_window ?? {
    in_window: false,
    window: null,
    calendar_basis: null,
    next_open_at: null,
  }
  const codes = new Set(banners.map((banner) => banner.code))
  const steps: RepairStep[] = []
  const absent = codes.has('registration_absent')
  const registrationBroken =
    absent || codes.has('registration_mismatch') || codes.has('registration_preparing') || dispatcher.state === 'waiting_registration'
  const receiptDisabled = dispatcher.dispatcher_enabled === false
  const physicallyDisabled = dispatcher.state === 'paused' && dispatcher.physical === 'disabled'

  if (registrationBroken || receiptDisabled) {
    const titles: string[] = []
    if (absent) titles.push('尚未注册计划任务')
    if (codes.has('registration_mismatch')) titles.push('登记与清单不一致')
    if (codes.has('registration_preparing')) titles.push('注册事务未提交')
    if (dispatcher.state === 'waiting_registration' && titles.length === 0) titles.push('等待重注册')
    if (receiptDisabled && titles.length === 0) titles.push('收据登记为停用（异常）')
    steps.push({
      id: 'register',
      kind: 'command',
      title: absent ? '先注册计划任务' : '须重注册',
      detail: `${titles.join('；')}，派发已整体停止。注册会先尝试恢复上次未终态事务，须在提权终端执行。`,
      command: REGISTER_COMMAND,
      note: registerNote(registrationWindow),
    })
  }

  if ((physicallyDisabled && !receiptDisabled) || dispatcher.state === 'stalled' || dispatcher.heartbeat_stalled === true) {
    const detail = physicallyDisabled
      ? '派发器物理任务被禁用；拉起会同时启用任务并核对心跳（与哨兵共用每日 6 次上限）。'
      : '派发器心跳停更；可达时可直接拉起（与哨兵共用每日 6 次上限）。'
    steps.push({
      id: 'start-dispatcher',
      kind: 'action',
      action: 'start-dispatcher',
      title: '拉起派发器',
      detail,
      disabledReason: dispatcherStartDisabledReason(dispatcher, sentinel, overview.observed_at),
    })
  }

  const verifyProblem = verify === null || verify.stale || verify.expired || verify.ok === false
  if (verifyProblem) {
    const detail =
      verify === null
        ? '还没有登记体检结论，无法判断第 8 行结构类问题；建议补一次只读体检。'
        : verify.stale
          ? '体检结论早于当前登记，已不参与判定；重新体检后页面状态才可信。'
          : verify.expired
            ? '体检结论已超过 7 天，已不参与判定；建议重新体检。'
            : `最近一次体检未通过${verify.failure_code ? `（${verify.failure_code}）` : ''}${
                verify.missing.length > 0 ? `，缺 ${verify.missing.length} 条` : ''
              }。`
    steps.push({
      id: 'verify',
      kind: 'action',
      action: 'verify-registration',
      title: '立即体检登记',
      detail,
      disabledReason: verifyDisabledReason(overview, verifyActive),
    })
  }

  if (sentinel.state === 'stalled') {
    steps.push({
      id: 'sentinel',
      kind: 'action',
      action: 'run-sentinel',
      title: '立即巡检一次',
      detail: '哨兵停摆时无人盯派发器；可先手动巡检一次（副作用与每分钟定时运行相同）。',
      disabledReason: sentinelRunDisabledReason(sentinel),
    })
  }

  if (steps.length === 0) {
    return { needed: false, severity: 'info', summary: '当前没有需要修复的问题。', steps }
  }
  const severity: RepairPlan['severity'] = registrationBroken || verify?.ok === false ? 'error' : 'warning'
  return {
    needed: true,
    severity,
    summary: `共 ${steps.length} 条修复建议：先处理登记/派发器阻塞，再补体检。`,
    steps,
  }
}
