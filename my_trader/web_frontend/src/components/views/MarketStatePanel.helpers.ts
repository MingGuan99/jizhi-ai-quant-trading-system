import { fmtDateTimeCST } from '@/lib/format'

/**
 * MarketStatePanel 的值助手 —— 与组件文件分离以满足 `react-refresh/only-export-components`
 * （组件文件只导出组件；常量与纯函数放这里，测试同源引用）。
 */
export const FACE_LABELS: Record<string, string> = {
  T: '趋势',
  E: '情绪',
  B: '结构',
  F: '资金量能',
  V: '波动',
}

export const FACE_ORDER = ['T', 'E', 'B', 'F', 'V'] as const

export function uStateLabel(u: string | undefined): string {
  if (u === 'chaotic') return '混沌'
  if (u === 'mixed') return '混合'
  if (u === 'clear') return '清晰'
  return u ?? 'n/a'
}

export const SNAPSHOT_LABELS = {
  loading: '正在读取市场快照',
  empty: '暂无市场状态中枢数据',
  missing: '所选日期无快照',
  'invalid-date': '日期无效',
  'invalid-data': '快照格式无效',
  'wrong-date': '快照日期与所查日期不符',
  failed: '市场快照读取失败',
  unauthorized: '会话已失效，请重新登录',
  forbidden: '无权读取市场快照',
  ok: '快照已读取',
} as const

export function snapshotNumber(value: unknown, precision = 3): string {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(precision) : '未提供'
}

export function snapshotText(value: unknown, fallback = '未提供'): string {
  switch (typeof value) {
    case 'string': return value || fallback
    case 'number': return Number.isFinite(value) ? String(value) : fallback
    case 'boolean': return value ? '是' : '否'
    default: return fallback
  }
}

export function snapshotList(value: unknown): string[] | undefined {
  return Array.isArray(value) && value.every(item => typeof item === 'string') ? value : undefined
}
export const LAYER_TABS = {
  board_slices: '分市场',
  industry: '行业',
  concept: '概念',
  stock: '个股',
} as const

export type LayerTab = keyof typeof LAYER_TABS

export function isLayerTab(value: string | null): value is LayerTab {
  return value !== null && Object.hasOwn(LAYER_TABS, value)
}

export function layerStatus(value: unknown): string {
  switch (value) {
    case 'ok': return '已读取'
    case 'stale': return '陈旧'
    case 'missing': return '缺失'
    case 'insufficient': return '资料不足'
    case 'unreadable':
    case 'error': return '不可读'
    case 'unknown': return '待核'
    default: return snapshotText(value, '待核')
  }
}

export type RankColumn = 'heat' | 'limit_up' | 'board' | 'momentum'
export const RANK_COLUMNS: Record<RankColumn, string> = {
  heat: '温度／热度',
  limit_up: '涨停',
  board: '最高板',
  momentum: '动量／净流入',
}
export const DEFAULT_COLUMNS = Object.keys(RANK_COLUMNS) as RankColumn[]

export function snapshotTimestamp(value: unknown): string {
  if (typeof value !== 'string') return '未提供'
  const time = Date.parse(value)
  return Number.isFinite(time) ? fmtDateTimeCST(time) : '未提供'
}
