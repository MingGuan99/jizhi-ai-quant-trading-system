import { fetchWithAuth } from '@/lib/auth'

export const MARKET_STATE_TASK_ID = 'mynautilustrader_intel_market_state'

export type SnapshotFields = Record<string, unknown>

export interface MarketSnapshot extends SnapshotFields {
  date: string
}

export type SnapshotRead =
  | { state: 'ok'; snapshot: MarketSnapshot }
  | { state: 'empty' | 'missing' | 'invalid-date' | 'invalid-data' | 'wrong-date' | 'failed' | 'unauthorized' | 'forbidden' }

export function isMarketDate(value: unknown): value is string {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value) || value.startsWith('0000')) return false
  const parsed = new Date(value)
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value
}

export function fields(value: unknown): SnapshotFields | undefined {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value as SnapshotFields
}

export async function getMarketSnapshot(date: string | null, signal: AbortSignal, asOf: string | null = null): Promise<SnapshotRead> {
  if (date !== null && !isMarketDate(date)) return { state: 'invalid-date' }
  if (asOf !== null && (!date || !/^(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?$/.test(asOf))) return { state: 'invalid-date' }
  const suffix = date ? '?date=' + date.replaceAll('-', '')
    + (asOf ? '&as_of=' + encodeURIComponent(`${date}T${asOf}+08:00`) : '') : ''
  const response = await fetchWithAuth<unknown>('/api/market-state' + suffix, { cache: 'no-store', signal })
  if (response.status === 401) return { state: 'unauthorized' }
  if (response.status === 403) return { state: 'forbidden' }
  if (response.status === 404 && date) return { state: 'missing' }
  if (!response.ok) return { state: 'failed' }
  const data = fields(response.data)
  if (data?.available === false) return { state: date ? 'missing' : 'empty' }
  if (data?.available !== true || !isMarketDate(data.date)) return { state: 'invalid-data' }
  if (date && date !== data.date) return { state: 'wrong-date' }
  return { state: 'ok', snapshot: { ...data, date: data.date } }
}

export function isQualifiedStockCode(value: string): boolean {
  return /^[0-9]{6}\.(SH|SZ)$/.test(value)
}

export async function getStockMomentum(date: string, code: string, signal: AbortSignal, version?: string): Promise<SnapshotFields | undefined> {
  if (!isMarketDate(date) || !isQualifiedStockCode(code)) return undefined
  const search = new URLSearchParams({ date: date.replaceAll('-', ''), kind: 'stock', qualified_id: code })
  if (version) search.set('version', version)
  const response = await fetchWithAuth<unknown>('/api/market-state?' + search, { cache: 'no-store', signal })
  const reading = fields(response.data)
  if (!response.ok || reading?.source_date !== date || reading?.kind !== 'stock' || reading?.qualified_id !== code) return undefined
  if (version && reading.market_state_version !== version) return undefined
  return reading
}
