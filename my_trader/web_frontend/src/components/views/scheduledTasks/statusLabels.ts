/**
 * 计划任务页的状态、原因码与槽位状态到中文的映射，全页唯一一份。
 *
 * 约定：查不到的码原样显示，绝不落到「正常」一类的默认文案上。
 */
import type {
  DispatcherState,
  DriftChangeKind,
  Health,
  PageState,
  PhysicalState,
  SentinelState,
} from '@/lib/scheduledTasksApi'
import { fmtBeijing } from './beijingTime'

export type Tone = 'ok' | 'bad' | 'warn' | 'unknown' | 'muted' | 'active'

export interface StatusMeta {
  label: string
  tone: Tone
}

/** 默认排序与计数条的顺序：越严重越靠前。 */
export const STATE_ORDER: PageState[] = ['broken', 'unknown', 'paused', 'normal', 'disabled', 'not_applicable']
export const HEALTH_ORDER: Health[] = ['abnormal', 'running', 'completed', 'idle', 'unreadable']

export const STATE_META: Record<PageState, StatusMeta> = {
  broken: { label: '损坏', tone: 'bad' },
  unknown: { label: '未知', tone: 'unknown' },
  paused: { label: '暂停', tone: 'warn' },
  normal: { label: '正常', tone: 'ok' },
  disabled: { label: '禁用', tone: 'muted' },
  not_applicable: { label: '不适用', tone: 'muted' },
}

export const HEALTH_META: Record<Health, StatusMeta> = {
  abnormal: { label: '异常', tone: 'bad' },
  running: { label: '进行中', tone: 'active' },
  completed: { label: '已完成', tone: 'ok' },
  idle: { label: '无槽/未到点', tone: 'muted' },
  unreadable: { label: '不可读', tone: 'unknown' },
}

const UNKNOWN_META: StatusMeta = { label: '未知', tone: 'unknown' }

/** 后端给出枚举之外的值时按未知呈现，原值附在文案里。 */
function metaOf<K extends string>(table: Record<K, StatusMeta>, key: string): StatusMeta {
  return (table as Record<string, StatusMeta>)[key] ?? { ...UNKNOWN_META, label: `未知（${key}）` }
}

export const stateMeta = (state: string) => metaOf(STATE_META, state)
export const healthMeta = (health: string) => metaOf(HEALTH_META, health)

export const REASON_LABELS: Record<string, string> = {
  manifest_unreadable: '任务清单不可读',
  registration_unreadable: '登记收据不可读或结构无效',
  state_unreadable: '状态根不可读',
  registration_absent: '尚未注册计划任务',
  edition_excluded: '本版本不安装该任务',
  policy_excluded: '策略白名单排除',
  physical_query_failed: '物理查询失败',
  platform_unsupported: '本机无计划任务环境',
  manifest_disabled: '未排程（清单配置为禁用，旧心跳不代表现行状态）',
  registered_disabled: '登记为禁用',
  registration_mismatch: '登记与清单不一致，须重注册',
  registration_preparing: '注册事务尚未提交',
  registration_missing_task: '应启用但收据未登记',
  leaf_task_missing: 'Windows 上缺少该任务',
  leaf_must_be_disabled: '应禁用却处于启用',
  leaf_run_level_not_highest: '任务运行级别不是最高权限',
  leaf_triggers_present: '叶子任务不应带触发器却带了',
  leaf_wrapper_mismatch: '任务动作与登记的包装不一致',
  contract_invalid: '排程合同无效',
  leaf_temporarily_disabled_overdue: '物理禁用已超期，须按物理名启用',
  physically_disabled: '意外禁用（物理禁用）',
  operator_hold: '人工停用',
  dispatcher_operator_pause: '派发器人工暂停',
  dispatcher_paused: '派发器登记为停用',
  dispatcher_stalled: '派发器停摆',
}

export const reasonLabel = (code: string) => REASON_LABELS[code] ?? code

export const SLOT_META: Record<string, StatusMeta> = {
  completed: { label: '完成', tone: 'ok' },
  superseded: { label: '已被取代', tone: 'ok' },
  failed: { label: '失败', tone: 'bad' },
  rejected: { label: '拒绝', tone: 'bad' },
  unknown: { label: '未决', tone: 'unknown' },
  missed: { label: '错过', tone: 'warn' },
  no_record: { label: '到点无记录', tone: 'warn' },
  claimed: { label: '已认领', tone: 'active' },
  submitted: { label: '已提交', tone: 'active' },
  preparing: { label: '准备中', tone: 'active' },
  running: { label: '运行中', tone: 'active' },
  waiting: { label: '等待', tone: 'active' },
  blocked: { label: '等待输入', tone: 'active' },
  skipped: { label: '跳过', tone: 'muted' },
  planned: { label: '未到点', tone: 'muted' },
}

export const slotMeta = (status: string) => metaOf(SLOT_META, status)

/** 同一时刻多个槽合并成一个点时取最严重的一个；数值越小越严重。 */
const SLOT_SEVERITY = [
  'failed', 'rejected', 'unknown', 'missed', 'no_record',
  'running', 'preparing', 'submitted', 'claimed', 'blocked', 'waiting',
  'completed', 'superseded', 'skipped', 'planned',
]
export function slotSeverity(status: string): number {
  const index = SLOT_SEVERITY.indexOf(status)
  // 枚举之外的状态按未决对待，排在已知正常状态之前。
  return index === -1 ? SLOT_SEVERITY.indexOf('unknown') : index
}

export const DISPATCHER_META: Record<DispatcherState, StatusMeta> = {
  running: { label: '运行中', tone: 'ok' },
  dispatch_abnormal: { label: '运行但派发异常', tone: 'bad' },
  operator_paused: { label: '人工暂停', tone: 'warn' },
  paused: { label: '已暂停', tone: 'warn' },
  waiting_registration: { label: '等待登记', tone: 'bad' },
  waiting_lock: { label: '等待锁 / 被围栏', tone: 'warn' },
  lagging: { label: '迟滞', tone: 'warn' },
  stalled: { label: '停摆', tone: 'bad' },
  unregistered: { label: '未注册', tone: 'bad' },
  unknown: { label: '未知', tone: 'unknown' },
}

export const SENTINEL_META: Record<SentinelState, StatusMeta> = {
  ok: { label: '正常', tone: 'ok' },
  stalled: { label: '停摆', tone: 'bad' },
  disabled: { label: '已禁用', tone: 'bad' },
  missing: { label: '缺失', tone: 'bad' },
  unknown: { label: '未知', tone: 'unknown' },
}

export const dispatcherMeta = (state: string) => metaOf(DISPATCHER_META, state)
export const sentinelMeta = (state: string) => metaOf(SENTINEL_META, state)

export const PHYSICAL_LABELS: Record<PhysicalState, string> = {
  enabled: '启用',
  disabled: '禁用',
  missing: '缺失',
  unknown: '未知',
}

export const physicalLabel = (state: string) => (PHYSICAL_LABELS as Record<string, string>)[state] ?? `未知（${state}）`

export const DRIFT_LABELS: Record<DriftChangeKind, string> = {
  added: '清单新增，尚未登记',
  removed: '清单已删除，仍在登记中',
  disabled_in_manifest: '清单改为禁用',
  enabled_in_manifest: '清单改为启用',
  binding_missing: '登记缺少动作或包装参数绑定',
}

/** 「为什么没跑」逐条结论的码；派发器与物理两类由对应状态表拼出。 */
const EXPLAIN_LABELS: Record<string, string> = {
  ok: '通过',
  os_triggered: '不受派发器管理，由 Windows 触发器直接运行',
  ledger_unreadable: '槽位台账不可读',
  no_slot_today: '今日暂无槽位记录',
  no_upstream: '没有门控上游',
  upstream_failed: '门控上游当日失败',
  upstream_pending: '门控上游尚未完成',
  requests_unreadable: '未决请求不可读',
  requests_pending: '存在未消费请求，可能阻塞后续槽位',
}

export function explainLabel(code: string): string {
  if (code in EXPLAIN_LABELS) return EXPLAIN_LABELS[code]!
  if (code in REASON_LABELS) return REASON_LABELS[code]!
  if (code.startsWith('physical_')) return `物理状态：${physicalLabel(code.slice('physical_'.length))}`
  if (code.startsWith('dispatcher_')) return `派发器：${dispatcherMeta(code.slice('dispatcher_'.length)).label}`
  if (code.startsWith('slot_')) return `今日槽位：${slotMeta(code.slice('slot_'.length)).label}`
  return code
}

export const TYPE_LABELS: Record<string, string> = {
  minute: '分钟级',
  daily: '每日',
  weekly: '每周',
  monthly: '每月',
  quarterly: '每季',
  once: '一次性',
}

const TASK_PREFIX = 'mynautilustrader_'

/** 行内副标题用的逻辑名：去掉统一前缀。 */
export function shortTaskName(task: string): string {
  return task.startsWith(TASK_PREFIX) ? task.slice(TASK_PREFIX.length) : task
}

/** 任务的排程摘要，例如「每周 MON,TUE · 17:50」「分钟级 · 每 5 分钟」。 */
export function scheduleLabel(row: { type: string | null; at: string | null; days: string | null; interval: number | null }): string {
  const pieces: string[] = []
  if (row.type) pieces.push(TYPE_LABELS[row.type] ?? row.type)
  if (row.days) pieces.push(row.days)
  if (row.type === 'minute' && row.interval) pieces.push(`每 ${row.interval} 分钟`)
  if (row.at) pieces.push(row.at)
  return pieces.length ? pieces.join(' · ') : '—'
}

/** 展开明细：去掉后端对非管理员置空的字段，不留下「detail: null」之类的空壳。 */
export function compactJson(value: unknown, isAdmin = false): string {
  // 台账原文只给管理员看：后端已对非管理员置空，这里再兜一层，防止原文经别的字段漏出。
  return (
    JSON.stringify(value, (key, item) => (item === null || (!isAdmin && key === 'detail') ? undefined : item), 2) ?? ''
  )
}

const SLOT_TONE_CLASS: Record<Tone, string> = {
  ok: 'bg-emerald-500',
  bad: 'bg-destructive',
  warn: 'bg-amber-500',
  unknown: 'border border-dashed border-foreground/60 bg-muted',
  active: 'bg-primary',
  muted: 'border border-border bg-muted',
}
/** 跳过的槽用斜纹中性色，与未到点的空心块区分。 */
const SKIPPED_CLASS =
  'border border-border bg-[repeating-linear-gradient(135deg,hsl(var(--muted-foreground)/0.55)_0_2px,transparent_2px_5px)]'

export function slotToneClass(status: string): string {
  return status === 'skipped' ? SKIPPED_CLASS : SLOT_TONE_CLASS[slotMeta(status).tone]
}

/** 注册业务窗口的一句话指示；判据来自后端，前端不自行判断窗口。 */
export function windowText(window: { in_window: boolean; window: string | null; next_open_at: string | null }): string {
  if (!window.in_window) return '当前可注册'
  const open = window.next_open_at ? `，${fmtBeijing(window.next_open_at, 'hm')} 后可注册` : ''
  return `注册窗口内${window.window ? `（${window.window}）` : ''}${open}`
}
