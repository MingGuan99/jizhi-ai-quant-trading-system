export type SectionStatus =
  | 'available'
  | 'partial'
  | 'missing'
  | 'confirmed_empty'
export interface Linked {
  evidence_ids: string[]
}
export interface Fact {
  fact_id: string
  label: string
  value: number | string | null
  unit: string
  basis: string
}
export interface Evidence {
  evidence_id: string
  source_id: string
  record_id: string
  business_date: string | null
  observed_at: string | null
  available_at: string | null
  url: string | null
  facts: Fact[]
}
export interface Market extends Linked {
  metric_key: string
  fact_refs: string[]
}
export interface BriefEvent extends Linked {
  event_id: string
  title: string
  doc_type: string
  published_at: string
  source_id: string
}
export interface Theme extends Linked {
  theme_id: string
  label: string
  role: string
  rank: number | null
  comparable_days: number
}
export interface Forecast extends Linked {
  forecast_id: string
  target: string
  theme_id: string | null
  from_date: string
  until_date: string
  outcome_key: string
  decision_rule?: string | null
  probability: {
    status: string
    value: number | null
    reason_code: string | null
    sample_days: number
    artifact_version: string | null
  }
  supports: string[]
  counters: string[]
}
export interface Condition {
  metric_key: string
  operator: string
  threshold: number
  unit: string
}
export interface Watch extends Linked {
  watch_id: string
  window: { start: string; end: string }
  metric_key: string
  reference_ids: string[]
  confirm_if: Condition
  falsify_if: Condition
}
export interface Indicator extends Linked {
  reference_id: string
  security_id: string | null
  roles: string[]
  theme_ids: string[]
  selection_reason: string
  watch_ids: string[]
}
export interface Narrative extends Linked {
  kind: string
  text: string
  fact_refs?: string[]
  theme_refs?: string[]
  scenario_refs?: string[]
  watch_refs?: string[]
}
export interface Section<T> {
  status: SectionStatus
  reason_code: string | null
  items: T[]
}
export interface AuctionReview {
  status: 'pending' | 'insufficient_data' | 'ready'
  result: 'continuation' | 'divergence' | 'fading' | null
  trading_date: string
  target_at: string
  evaluated_at: string
  reason_codes: string[]
  metrics: Record<string, number | null>
  tracks: {
    reference_id: string
    security_id: string
    roles: string[]
    theme_ids: string[]
    status: 'pending' | 'available' | 'missing' | 'rejected'
    reason_code: string | null
    source_at: string | null
    captured_at: string | null
    price: number | null
    pre_close: number | null
    change_ratio: number | null
    volume: number | null
    amount: number | null
    imbalance: number | null
  }[]
  rules: {
    result: string
    condition: string
    action: string
    matched: boolean | null
  }[]
  actions: string[]
}
export interface PreopenBrief {
  auction_review?: AuctionReview | null
  schema_version: 1
  status:
    | 'ready'
    | 'facts_only'
    | 'pending'
    | 'unavailable'
    | 'non_trading_day'
    | 'calendar_unknown'
  trading_date: string
  reference_date: string | null
  cutoff_at: string | null
  generated_at: string | null
  report_id: string | null
  model: string | null
  reason_code: string | null
  sections: {
    market: Section<Market>
    events: Section<BriefEvent>
    themes: Section<Theme>
    forecasts: Section<Forecast>
    opening_watch: Section<Watch>
    market_indicators: Section<Indicator>
    narrative: Section<Narrative>
  }
  sources: {
    source_id: string
    label: string
    status: SectionStatus
    business_date: string | null
    coverage_start: string | null
    coverage_end: string | null
    observed_at: string | null
    reason_code: string | null
  }[]
  evidence: Evidence[]
}
export const sectionKeys = [
  'market',
  'events',
  'themes',
  'forecasts',
  'opening_watch',
  'market_indicators',
  'narrative',
] as const
export function validBrief(value: unknown): value is PreopenBrief {
  if (!value || typeof value !== 'object') return false
  const b = value as PreopenBrief
  return (
    b.schema_version === 1 &&
    [
      'ready',
      'facts_only',
      'pending',
      'unavailable',
      'non_trading_day',
      'calendar_unknown',
    ].includes(b.status) &&
    typeof b.trading_date === 'string' &&
    Array.isArray(b.sources) &&
    Array.isArray(b.evidence) &&
    !!b.sections &&
    sectionKeys.every(
      (k) =>
        b.sections[k] &&
        ['available', 'partial', 'missing', 'confirmed_empty'].includes(
          b.sections[k].status,
        ) &&
        Array.isArray(b.sections[k].items),
    )
  )
}
export function briefDay() {
  return new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Shanghai' }).format(
    new Date(),
  )
}
export function briefTime(value: string | null) {
  if (!value) return '未提供'
  const date = new Date(value)
  return Number.isFinite(date.getTime())
    ? new Intl.DateTimeFormat('zh-CN', {
        timeZone: 'Asia/Shanghai',
        dateStyle: 'short',
        timeStyle: 'short',
        hour12: false,
      }).format(date)
    : '时间无效'
}
export function formatFact(f: Pick<Fact, 'value' | 'unit'>) {
  if (f.value === null) return '缺失'
  if (typeof f.value !== 'number') return f.value
  if (['ratio', '%', '比率', '收益率', '占比'].includes(f.unit))
    return new Intl.NumberFormat('zh-CN', {
      style: 'percent',
      maximumFractionDigits: 2,
    }).format(f.value)
  return (
    new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 }).format(
      f.value,
    ) + (f.unit ? ' ' + f.unit : '')
  )
}
export function httpsSource(value: string | null) {
  try {
    const u = new URL(value ?? '')
    return u.protocol === 'https:' && !u.username && !u.password
      ? u.href
      : undefined
  } catch {
    return undefined
  }
}
export function percentageGroup(items: Forecast[]) {
  const values = items.map((x) => x.probability)
  if (
    values.some(
      (p) =>
        p.status !== 'calibrated' ||
        p.value === null ||
        !Number.isFinite(p.value) ||
        p.value < 0 ||
        p.value > 1,
    )
  )
    return null
  const sum = values.reduce((s, p) => s + p.value!, 0)
  if (Math.abs(sum - 1) > 0.000001) return null
  const ints = values.map((p) => Math.floor(p.value! * 100))
  const order = values
    .map((p, i) => ({ i, r: p.value! * 100 - ints[i]! }))
    .sort((a, b) => b.r - a.r || a.i - b.i)
  for (let j = 0; j < 100 - ints.reduce((s, x) => s + x, 0); j++)
    ints[order[j]!.i]!++
  return ints
}
