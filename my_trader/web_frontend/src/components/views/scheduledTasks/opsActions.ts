/**
 * 写按钮的开关、置灰原因与操作记录标签（纯函数，便于逐条测试）。
 */
import type { ActionResult, DispatcherCardData, JobName, Overview, SentinelCardData } from '@/lib/scheduledTasksApi'

/**
 * 「拉起派发器」「立即巡检一次」的特性开关。后端端点已随 W3 第二段提供，开关打开；
 * 关闭时两个按钮不渲染，也不会发出任何请求。
 */
export const DISPATCHER_ACTIONS_ENABLED = true

/** 两次拉起的最小间隔（分钟），与后端 `dispatcher_selfheal.COOLDOWN_MIN` 一致。 */
export const SELFHEAL_COOLDOWN_MIN = 10
/** 心跳停摆阈值（秒），与后端 `dispatcher_selfheal.HEARTBEAT_STALE_S` 一致。 */
export const HEARTBEAT_STALE_S = 180

/**
 * L1 拉起端点的 409/502 原因码 → 中文。置灰原因与后端拒绝原因用同一份文字，
 * 页面上看到的置灰提示与点了之后后端给的提示不会说法不一。
 */
export const ACTION_CONFLICT_TEXTS: Record<string, string> = {
  dispatcher_running: '派发器心跳正常，无需拉起',
  dispatcher_unregistered: '派发器尚未注册',
  dispatcher_operator_paused: '派发器处于人工暂停，拉起解决不了问题',
  operator_hold_unreadable: '人工停用登记不可读，先修复登记再拉起',
  dispatcher_fenced: '派发器在等锁或等重注册，拉起解决不了问题',
  selfheal_daily_limit: '今日已拉起 6 次，请查派发器日志',
  selfheal_cooldown: `距上次拉起不足 ${SELFHEAL_COOLDOWN_MIN} 分钟，请稍后再试`,
  dispatcher_start_failed: '派发器拉起失败，请查派发器日志',
  sentinel_run_failed: '哨兵任务拉起失败（schtasks /run 未成功）',
  platform_unsupported: '本机无计划任务环境',
  registration_unreadable: '登记收据不可读',
  OPERATOR_HOLD_CONFLICT: '该对象已有有效的人工停用登记，请先恢复/启用，或等其到期',
  OPERATOR_HOLD_NOT_FOUND: '当前没有这条有效登记（可能已被恢复或已到期）',
  OPERATOR_HOLD_REGISTRY_UNREADABLE: '人工停用登记不可读，已拒绝写入；须人工核对后修复或删除登记文件',
  OPERATOR_HOLD_EXPIRY_TOO_LONG: '到期时刻超过上限（派发器 24 小时，任务 7 天）',
  OPERATOR_HOLD_EXPIRY_INVALID: '到期时刻不合法，须晚于当前时刻',
  live_session_task: '实盘登录、会话类任务不提供单任务写操作（属 L3）',
  not_dispatched: '该任务不由派发器管理，人工停用对它无效',
  hold_changed: '这条登记已被撤销或变更，请刷新后重试',
  registration_busy: '注册或提交事务正在进行，请稍后重试',
  registration_unverified: '登记收据未通过核验，不能改物理任务',
  physical_not_disabled: '物理任务当前不是禁用状态，无需恢复',
  task_not_expected_enabled: '清单与登记没有同时要求启用，不能按清单恢复',
  elevation_required: '启用该物理任务需要管理员权限：提权命令已复制到剪贴板，请在提权终端执行',
  enable_failed: '启用物理任务失败，请在任务计划程序里检查',
  enable_not_effective: '启用后重查物理态仍不是启用',
  sources_unreadable: '清单或登记收据不可读，无法判断期望状态',
}

export const JOB_TITLES: Record<JobName, string> = {
  'verify-registration': '立即体检登记',
  'settle-rehearsal': '演练结清未决请求',
}

/** 审计事件名 → 页面上的动作名；未登记的事件原样显示。 */
export const AUDIT_ACTION_LABELS: Record<string, string> = {
  'scheduled_tasks.job.verify_registration': '立即体检登记',
  'scheduled_tasks.job.settle_rehearsal': '演练结清未决请求',
  'scheduled_tasks.dispatcher.start': '拉起派发器',
  'scheduled_tasks.sentinel.run': '立即巡检一次',
  'scheduled_tasks.dispatcher.pause': '暂停派发',
  'scheduled_tasks.dispatcher.resume': '恢复派发',
  'scheduled_tasks.task.disable': '禁用此任务',
  'scheduled_tasks.task.enable': '启用此任务',
  'scheduled_tasks.restore_enabled': '按清单恢复启用',
}

/** 后端固定错误码 → 中文；其余原样显示，不推断。 */
export const AUDIT_ERROR_LABELS: Record<string, string> = {
  job_running: '同一作业正在运行',
  job_launch_failed: '作业拉起失败',
  state_unavailable: '状态根不可用',
  action_failed: '操作失败',
  ...ACTION_CONFLICT_TEXTS,
}

export function verifyDisabledReason(overview: Overview | null, active: boolean): string | null {
  if (!overview) return '概览尚未加载'
  if (!overview.platform_supported) return '本机无计划任务环境'
  if (active) return '体检进行中'
  return null
}

export function rehearsalDisabledReason(pending: number | null, active: boolean): string | null {
  if (active) return '演练进行中'
  if (!pending) return pending === null ? '未决请求数不可读' : '该任务没有未决请求'
  return null
}

/** 与后端 `start_dispatcher` 同一判序：注册 → 停摆（人工暂停不阻止）→ 围栏 → 次数 → 冷却。 */
export function dispatcherStartDisabledReason(
  dispatcher: DispatcherCardData,
  sentinel: SentinelCardData,
  observedAt?: string,
): string | null {
  const { selfheal } = sentinel
  if (dispatcher.state === 'unregistered') return ACTION_CONFLICT_TEXTS.dispatcher_unregistered!
  if (dispatcher.state === 'waiting_lock' || dispatcher.state === 'waiting_registration') {
    return ACTION_CONFLICT_TEXTS.dispatcher_fenced!
  }
  // 停摆判据与后端一致：心跳缺失或超过 180 秒未更新；人工暂停、登记停用、物理禁用但心跳
  // 停更的派发器同样可拉起（2026-11-28 裁决：暂停只停新提交，与哨兵自愈口径一致）。
  const age = dispatcher.heartbeat_age_s
  if (dispatcher.state === 'unknown') return '派发器状态未知，先查物理任务与心跳'
  if (age !== null && age <= HEARTBEAT_STALE_S) {
    if (dispatcher.state === 'operator_paused') return '派发器正常运行，暂停中无需拉起'
    return age > 15 ? '心跳迟滞（不是停摆），无需拉起' : ACTION_CONFLICT_TEXTS.dispatcher_running!
  }
  if (!selfheal.readable) return '自愈记录不可读，无法判断今日拉起次数'
  if ((selfheal.starts ?? 0) >= selfheal.limit) {
    return `今日已拉起 ${selfheal.limit} 次，请查派发器日志`
  }
  const last = selfheal.last_start ? Date.parse(selfheal.last_start) : Number.NaN
  const now = observedAt ? Date.parse(observedAt) : Number.NaN
  if (Number.isFinite(last) && Number.isFinite(now) && now - last < SELFHEAL_COOLDOWN_MIN * 60_000) {
    return ACTION_CONFLICT_TEXTS.selfheal_cooldown!
  }
  return null
}

export function sentinelRunDisabledReason(sentinel: SentinelCardData): string | null {
  if (sentinel.physical === 'disabled') return '哨兵任务已禁用，按物理名启用后才能巡检'
  if (sentinel.physical === 'missing') return 'Windows 上没有哨兵任务'
  if (sentinel.physical === 'unknown') return '哨兵任务状态未知'
  return null
}

export const REASON_MAX = 200
export const QUICK_REASONS = ['排障', '升级前停机', '上游数据异常', '临时让路'] as const

/** 去首尾空白后 1–200 字才算有效原因；返回规整后的原因，无效返回 null。 */
export function normalizeReason(raw: string): string | null {
  const reason = raw.trim()
  return reason.length >= 1 && reason.length <= REASON_MAX ? reason : null
}

/** 写端点失败时的固定提示；不回显后端原始文本。已登记的原因码优先给出对应中文。 */
export function failureText(result: ActionResult, conflictText?: string): string {
  if (result.code && ACTION_CONFLICT_TEXTS[result.code]) return ACTION_CONFLICT_TEXTS[result.code]!
  switch (result.status) {
    case 409:
      return conflictText ?? '同一操作正在进行，请稍后再试'
    case 403:
      return '需要管理员权限'
    case 401:
      return '登录已失效，请重新登录'
    case 422:
      return '请求参数不合规（原因须为 1–200 字）'
    case 503:
      return '服务暂不可用：状态根不可读'
    default:
      return '操作失败，详情见「操作记录」'
  }
}
