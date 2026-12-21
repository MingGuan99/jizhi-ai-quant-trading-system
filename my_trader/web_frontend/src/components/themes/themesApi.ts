import { apiUrl } from '@/lib/auth'

export interface ThemeRow {
  theme_id: string
  name: string
  category: string
  tier: string
  status: string
  keywords: string[]
  intensity: number
  intensity_date: string
  version: number
  description?: string
  status_since?: string
  status_reason?: string
  grade?: string
}

const READ_STATES = ['ok', 'empty', 'no_match', 'not_found', 'missing_store', 'unavailable', 'partial', 'unknown'] as const
export type ReadState = typeof READ_STATES[number]
interface ReadStatus {
  read_state: ReadState
  reason_code: string | null
}

export interface ThemesList extends ReadStatus {
  themes: ThemeRow[]
}

export interface StatusCounts extends ReadStatus {
  status_counts: Record<string, number>
  total: number
}

export interface ThemeMemberRow {
  code: string
  name: string
  segment: string
  chain_role: string
  relevance: string
  business_pct: number | null
  weight: number
  elasticity: number | null
  verified: number
  evidence: unknown[]
}

export interface IntensityRow {
  date: string
  composite: number
  heat?: number
  fund_flow?: number
  trend?: number
  purity?: number
  grade?: string
  meta?: Record<string, unknown>
  snapshot_at?: string
  promotion_eligible?: boolean
  lineage_reason?: string
}

export interface ThemeRelation {
  left_theme: string
  right_theme: string
  kind: string
  weight?: number
  note?: string
  neighbor_status?: string | null
}

export interface ThemeAlias {
  alias: string
  source: string
  exact: boolean | number
}

type Block = 'members' | 'intensity_series' | 'relations' | 'aliases'
export interface ThemeDetail extends ReadStatus {
  theme: ThemeRow | null
  members: ThemeMemberRow[]
  intensity_series: IntensityRow[]
  relations: ThemeRelation[]
  aliases: ThemeAlias[]
  unavailable_blocks: Block[]
}

export interface ThemeFilter {
  status?: string
  category?: string
  tier?: string
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

const string = (v: unknown): v is string => typeof v === 'string'
const number = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const optionalText = (v: unknown) => v === undefined || string(v)
const optionalNumber = (v: unknown) => v === undefined || number(v)

export function isoDay(value: string): string | null {
  const normalized = /^\d{8}$/.test(value) ? value.replace(/^(\d{4})(\d{2})(\d{2})$/, '$1-$2-$3') : value
  if (!/^\d{4}-\d{2}-\d{2}$/.test(normalized)) return null
  const timestamp = Date.parse(normalized)
  return Number.isFinite(timestamp) && new Date(timestamp).toISOString().startsWith(normalized)
    ? normalized : null
}

async function fetchThemePayload(path: string, signal?: AbortSignal, query = new URLSearchParams()) {
  query.set('include_read_state', 'true')
  const timeout = AbortSignal.timeout(10_000)
  const res = await fetch(apiUrl(path + '?' + query.toString()), {
    method: 'GET',
    credentials: 'include',
    signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
  })
  if (!res.ok) throw new Error('HTTP ' + res.status)
  const payload: unknown = await res.json()
  if (!record(payload)) throw new Error('题材响应格式无效')
  return payload
}

function statusOf(payload: Record<string, unknown>, hasData: boolean): ReadStatus {
  const state = READ_STATES.find((value) => value === payload.read_state)
  return {
    read_state: state ?? (hasData ? 'ok' : 'unknown'),
    reason_code: string(payload.reason_code) ? payload.reason_code : null,
  }
}

function isThemeRow(v: unknown): v is ThemeRow {
  return record(v) && string(v.theme_id) && string(v.name) && string(v.category)
    && string(v.tier) && string(v.status) && Array.isArray(v.keywords) && v.keywords.every(string)
    && number(v.intensity) && string(v.intensity_date) && number(v.version)
    && optionalText(v.description) && optionalText(v.status_since)
    && optionalText(v.status_reason) && optionalText(v.grade)
}

function isMember(v: unknown): v is ThemeMemberRow {
  return record(v) && string(v.code) && string(v.name) && string(v.segment)
    && string(v.chain_role) && string(v.relevance) && number(v.weight)
    && (v.business_pct === null || number(v.business_pct))
    && (v.elasticity === null || number(v.elasticity))
    && number(v.verified) && Array.isArray(v.evidence)
}

function isIntensity(v: unknown): v is IntensityRow {
  return record(v) && string(v.date) && isoDay(v.date) === v.date && number(v.composite)
    && [v.heat, v.fund_flow, v.trend, v.purity].every(optionalNumber)
    && optionalText(v.grade) && optionalText(v.snapshot_at) && optionalText(v.lineage_reason)
    && (v.meta === undefined || record(v.meta))
    && (v.promotion_eligible === undefined || typeof v.promotion_eligible === 'boolean')
}

function isAlias(v: unknown): v is ThemeAlias {
  return record(v) && string(v.alias) && string(v.source)
    && (typeof v.exact === 'boolean' || v.exact === 0 || v.exact === 1)
}

function isRelation(v: unknown): v is ThemeRelation {
  return record(v) && string(v.left_theme) && string(v.right_theme) && string(v.kind)
    && optionalNumber(v.weight) && optionalText(v.note)
    && (v.neighbor_status === null || optionalText(v.neighbor_status))
}

export async function fetchThemes(filter: ThemeFilter = {}, signal?: AbortSignal): Promise<ThemesList> {
  const query = new URLSearchParams()
  if (filter.status) query.set('status', filter.status)
  if (filter.category) query.set('category', filter.category)
  if (filter.tier) query.set('tier', filter.tier)
  const { themes, ...payload } = await fetchThemePayload('/api/intel/themes', signal, query)
  if (!Array.isArray(themes)) throw new Error('题材清单格式无效')
  const rows = themes.filter(isThemeRow)
  const state = statusOf(payload, rows.length > 0)
  return { themes: rows, ...state, ...(rows.length !== themes.length && { read_state: 'partial', reason_code: 'invalid_rows' }) }
}

export async function fetchStatusCounts(signal?: AbortSignal): Promise<StatusCounts> {
  const payload = await fetchThemePayload('/api/intel/themes/status-counts', signal)
  const { status_counts, total } = payload
  const count = (n: unknown): n is number => number(n) && Number.isSafeInteger(n) && n >= 0
  if (!record(status_counts) || !count(total)) throw new Error('题材计数格式无效')
  const entries = Object.entries(status_counts).filter((pair): pair is [string, number] => count(pair[1]))
  const knownTotal = entries.reduce((sum, [, n]) => sum + n, 0)
  const malformed = entries.length !== Object.keys(status_counts).length || knownTotal !== total
  return {
    status_counts: Object.fromEntries(entries),
    total: knownTotal,
    ...(malformed ? { read_state: 'partial', reason_code: 'invalid_rows' } : statusOf(payload, total > 0)),
  }
}

export async function fetchThemeDetail(themeId: string, signal?: AbortSignal): Promise<ThemeDetail> {
  const payload = await fetchThemePayload('/api/intel/theme/' + encodeURIComponent(themeId), signal)
  const unavailable_blocks: Block[] = []
  let partial = false
  function rows<T>(key: Block, guard: (value: unknown) => value is T): T[] {
    const block = payload[key]
    if (!Array.isArray(block)) {
      unavailable_blocks.push(key)
      partial = true
      return []
    }
    const valid = block.filter(guard)
    if (block.length !== valid.length) partial = true
    return valid
  }
  const theme = isThemeRow(payload.theme) && payload.theme.theme_id === themeId ? payload.theme : null
  const result = {
    theme,
    members: rows('members', isMember),
    intensity_series: rows('intensity_series', isIntensity).sort((a, b) => a.date.localeCompare(b.date)).slice(-30),
    relations: rows('relations', isRelation),
    aliases: rows('aliases', isAlias),
    unavailable_blocks,
  }
  const state = statusOf(payload, theme !== null)
  if (theme === null && (payload.theme !== null || state.read_state === 'ok')) partial = true
  return { ...result, ...(partial ? { read_state: 'partial', reason_code: 'invalid_rows' } : state) }
}
