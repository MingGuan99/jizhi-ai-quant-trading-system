/**
 * /api/dashboard 的 last-known-good 缓存回退（仪表盘与持仓页共用的唯一实现）。
 *
 * 后端在交易执行客户端未接入、live 资金/持仓缺失时回填最近一次缓存并标
 * `stale=true` + `as_of`（epoch 秒）；恢复后 live 数据直接覆盖（stale=false）。
 * `DashboardData` 类型不含这些增量字段，这里局部收窄读取。
 */
import type { DashboardData, PositionData } from '@/types'
import { cstDateKey } from '@/lib/format'

export type DashboardCacheView = {
  stale?: boolean
  as_of?: number
  data_source?: string
  positions?: Array<Record<string, unknown>>
  trader_reason?: string
  bigqmt_source?: string
}

const _cstHourMinuteFmt = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

/** 缓存 as_of（epoch 秒）→ 北京时间「YYYY-MM-DD HH:MM」；缓存可能跨日，必须带日期。 */
export function cacheAsOfLabel(asOf: number | null | undefined): string {
  if (asOf == null || !Number.isFinite(asOf) || asOf <= 0) return ''
  const ms = asOf * 1000
  const parts = _cstHourMinuteFmt.formatToParts(new Date(ms))
  const hh = parts.find((p) => p.type === 'hour')?.value ?? ''
  const mm = parts.find((p) => p.type === 'minute')?.value ?? ''
  return `${cstDateKey(ms)} ${hh}:${mm}`
}

/** 稳定的空数组引用，避免每次渲染都造新数组触发 useMemo 失效。 */
const EMPTY_POSITIONS: PositionData[] = []

export type DashboardCacheFallback = {
  /** 当前展示的是缓存（stale 且未被更新的 live 资金快照覆盖） */
  showStale: boolean
  /** 北京时间「YYYY-MM-DD HH:MM」；无 as_of 时为空串 */
  asOfLabel: string
  /** 实时持仓为空且处于缓存态时的缓存持仓；否则为空数组 */
  cachedPositions: PositionData[]
  traderReason: string
  bigqmtSource: string
}

/**
 * 推导缓存回退视图。WS 推来更晚的资金快照（fund_as_of 晚于缓存 as_of）即视为已恢复。
 * 缓存持仓只在实时持仓为空时兜底，且只供展示 —— 不写回全局持仓仓库。
 */
export function resolveDashboardCache(
  dashboard: DashboardData | null,
  livePositions: readonly PositionData[],
): DashboardCacheFallback {
  const cache = dashboard as unknown as DashboardCacheView | null
  const cachedStale = cache?.stale === true
  const asOf = cache?.as_of
  const recovered = cachedStale && typeof asOf === 'number' && (dashboard?.fund_as_of ?? 0) > asOf
  const showStale = cachedStale && !recovered
  const raw = cache?.positions
  const cachedPositions =
    showStale && livePositions.length === 0 && Array.isArray(raw) && raw.length > 0
      ? (raw as unknown as PositionData[])
      : EMPTY_POSITIONS
  return {
    showStale,
    asOfLabel: showStale ? cacheAsOfLabel(asOf) : '',
    cachedPositions,
    traderReason: cache?.trader_reason ?? '',
    bigqmtSource: cache?.bigqmt_source ?? '',
  }
}
