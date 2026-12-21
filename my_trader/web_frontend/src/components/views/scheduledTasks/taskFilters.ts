/**
 * 任务表的排序、筛选、分组与本机偏好。纯函数，不依赖 React。
 */
import type { Health, PageState, TaskRow } from '@/lib/scheduledTasksApi'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { HEALTH_ORDER, STATE_ORDER, reasonLabel, shortTaskName } from './statusLabels'

export type GroupMode = 'none' | 'chain' | 'period'

export interface TaskFilter {
  /** 配置状态；null 表示全部。 */
  state: PageState | null
  /** 今日运行；null 表示全部。两组同时选时取交集。 */
  health: Health | null
  query: string
}

export interface ViewPrefs {
  state: PageState | null
  health: Health | null
  group: GroupMode
  timelineOpen: boolean
  autoRefresh: boolean
}

export const DEFAULT_PREFS: ViewPrefs = {
  state: null,
  health: null,
  group: 'none',
  timelineOpen: true,
  autoRefresh: true,
}

export const PREFS_KEY = 'hx-scheduled-tasks-prefs'
const GROUP_MODES: GroupMode[] = ['none', 'chain', 'period']

/** 读本机偏好；缺失、损坏或含未知取值时逐项退回默认值。 */
export function loadPrefs(): ViewPrefs {
  const raw = safeGetLs(PREFS_KEY)
  if (!raw) return { ...DEFAULT_PREFS }
  let saved: Record<string, unknown>
  try {
    const parsed: unknown = JSON.parse(raw)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return { ...DEFAULT_PREFS }
    saved = parsed as Record<string, unknown>
  } catch {
    return { ...DEFAULT_PREFS }
  }
  return {
    state: STATE_ORDER.includes(saved.state as PageState) ? (saved.state as PageState) : null,
    health: HEALTH_ORDER.includes(saved.health as Health) ? (saved.health as Health) : null,
    group: GROUP_MODES.includes(saved.group as GroupMode) ? (saved.group as GroupMode) : 'none',
    timelineOpen: typeof saved.timelineOpen === 'boolean' ? saved.timelineOpen : DEFAULT_PREFS.timelineOpen,
    autoRefresh: typeof saved.autoRefresh === 'boolean' ? saved.autoRefresh : DEFAULT_PREFS.autoRefresh,
  }
}

/** 写本机偏好；写不进去（隐私模式、配额）时静默放弃，仅影响下次打开的默认值。 */
export function savePrefs(prefs: ViewPrefs): boolean {
  return safeSetLs(PREFS_KEY, JSON.stringify(prefs))
}

function stateRank(state: string): number {
  const index = STATE_ORDER.indexOf(state as PageState)
  // 枚举之外的状态排在「未知」的位置，不沉到正常之后。
  return index === -1 ? STATE_ORDER.indexOf('unknown') : index
}

/** 默认排序：损坏 → 未知 → 暂停 → 正常 → 禁用 → 不适用，同类再按今日时刻、任务名。 */
export function sortTasks(rows: readonly TaskRow[]): TaskRow[] {
  return [...rows].sort(
    (a, b) =>
      stateRank(a.state) - stateRank(b.state) ||
      (a.at ?? '').localeCompare(b.at ?? '') ||
      a.task.localeCompare(b.task),
  )
}

function matchesQuery(row: TaskRow, query: string): boolean {
  const needle = query.trim().toLowerCase()
  if (!needle) return true
  const haystack = [
    row.batch ?? '',
    row.task,
    shortTaskName(row.task),
    row.physical_name,
    ...row.reasons,
    ...row.reasons.map(reasonLabel),
  ]
  return haystack.some((text) => text.toLowerCase().includes(needle))
}

/** 两组筛选与搜索同时生效，取交集。 */
export function filterTasks(rows: readonly TaskRow[], filter: TaskFilter): TaskRow[] {
  return rows.filter(
    (row) =>
      (filter.state === null || row.state === filter.state) &&
      (filter.health === null || row.today.health === filter.health) &&
      matchesQuery(row, filter.query),
  )
}

export function countStates(rows: readonly TaskRow[]): Record<PageState, number> {
  const counts = Object.fromEntries(STATE_ORDER.map((state) => [state, 0])) as Record<PageState, number>
  for (const row of rows) if (row.state in counts) counts[row.state] += 1
  return counts
}

export function countHealth(rows: readonly TaskRow[]): Record<Health, number> {
  const counts = Object.fromEntries(HEALTH_ORDER.map((health) => [health, 0])) as Record<Health, number>
  for (const row of rows) if (row.today.health in counts) counts[row.today.health] += 1
  return counts
}

const PERIODS: { label: string; from: string }[] = [
  { label: '盘前', from: '00:00' },
  { label: '盘中', from: '09:30' },
  { label: '盘后', from: '15:00' },
  { label: '夜间', from: '20:00' },
]

/** 按任务的今日时刻归入时段；没有固定时刻的分钟级任务单列。 */
export function periodOf(row: Pick<TaskRow, 'at'>): string {
  if (!row.at) return '全天（无固定时刻）'
  let label = PERIODS[0]!.label
  for (const period of PERIODS) if (row.at >= period.from) label = period.label
  return label
}

export interface TaskGroup {
  key: string
  label: string
  rows: TaskRow[]
  /** 该组里需要先看的任务数：损坏、未知，或今日运行异常。 */
  attention: number
}

const needsAttention = (row: TaskRow) =>
  row.state === 'broken' || row.state === 'unknown' || row.today.health === 'abnormal'

/** 分组保持传入顺序（已排序），组按首次出现的先后排列。 */
export function groupTasks(rows: readonly TaskRow[], mode: GroupMode): TaskGroup[] {
  if (mode === 'none') {
    return [{ key: 'all', label: '', rows: [...rows], attention: rows.filter(needsAttention).length }]
  }
  const groups = new Map<string, TaskGroup>()
  for (const row of rows) {
    const label = mode === 'chain' ? row.group || '未分组' : periodOf(row)
    let group = groups.get(label)
    if (!group) {
      group = { key: label, label, rows: [], attention: 0 }
      groups.set(label, group)
    }
    group.rows.push(row)
    if (needsAttention(row)) group.attention += 1
  }
  return [...groups.values()]
}
