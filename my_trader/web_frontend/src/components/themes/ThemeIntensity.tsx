import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import type { IntensityRow } from './themesApi'
import { fmtIntensity } from './themeFormat'

const DAY = 86_400_000
const METRICS = [
  ['heat', '热度'], ['fund_flow', '资金'], ['trend', '趋势'], ['purity', '纯度'], ['composite', '综合强度'],
] as const

// 后端血缘原因码 blocked_* 一律是阻断截面；未登记的新 blocked_* 也按阻断显示，
// 不得退化成与合格行同形的“来源未记录”。
const BLOCKED_LABELS: Record<string, string> = {
  blocked_backfill: '补算',
  blocked_rebuild: '重建',
  blocked_manual_no_contract: '人工补跑·契约未验',
  blocked_manual_source: '人工补跑·来源降级',
}

function blockedReason(row: IntensityRow) {
  return row.lineage_reason?.startsWith('blocked_') ? row.lineage_reason : undefined
}

function lineageLabel(row: IntensityRow) {
  const blocked = blockedReason(row)
  if (blocked) return BLOCKED_LABELS[blocked] ?? '阻断'
  if (row.lineage_reason === 'eligible' && row.promotion_eligible === true) return '该截面可用于晋级'
  return '来源未记录'
}

function marked(value: unknown) {
  return value === true || value === 1
}

function metricValue(row: IntensityRow, key: typeof METRICS[number][0]) {
  if (key === 'purity' && marked(row.meta?.purity_pending)) return '待核'
  if ((key === 'fund_flow' || key === 'trend') && marked(row.meta?.ths_unmapped)) return '映射缺失'
  const value = row[key]
  return value === undefined ? '—' : fmtIntensity(value)
}

function IntensityChart({ rows, selected, compare, onDate }: {
  rows: IntensityRow[]
  selected?: string
  compare?: string
  onDate: (date: string) => void
}) {
  const days = rows.map((row) => Date.parse(row.date))
  const first = days[0]!
  const last = days.at(-1)!
  const values = rows.map((row) => row.composite)
  const min = Math.min(0, ...values)
  const max = Math.max(0, ...values)
  const scale = max - min || 1
  const zeroY = 18 + (max / scale) * 104
  const points = rows.map((row, i) => ({
    row,
    day: days[i]!,
    x: rows.length === 1 ? 320 : 60 + ((days[i]! - first) / (last - first || DAY)) * 552,
    y: 18 + ((max - row.composite) / scale) * 104,
  }))
  return <figure className="rounded border bg-muted/20 px-2">
    <svg viewBox="0 0 640 153" role="img" aria-label="综合强度观测折线，精确数值见下表" className="w-full text-primary">
      <line x1="60" y1={zeroY} x2="612" y2={zeroY} className="stroke-border" strokeDasharray="3 3" />
      <text x="50" y={zeroY + 4} textAnchor="end" className="fill-muted-foreground text-xs">0</text>
      {points.map(({ day, row, x, y }, index) => {
        const prior = points[index - 1]
        const isSelected = selected === row.date || compare === row.date
        const fill = isSelected ? 'currentColor' : 'var(--color-background)'
        return <g key={row.date} onClick={() => onDate(row.date)} className="cursor-pointer">
          <title>{row.date + ' · ' + fmtIntensity(row.composite) + ' · ' + lineageLabel(row)}</title>
          {prior && day - prior.day === DAY && <line x1={prior.x} x2={x} y1={prior.y} y2={y} stroke="currentColor" strokeWidth="2" />}
          {row.lineage_reason === 'blocked_rebuild'
            ? <path data-lineage-marker="rebuild" d={'M ' + (x - 6) + ' ' + y + ' l 6 -6 l 6 6 l -6 6 Z'} fill={fill} stroke="currentColor" strokeWidth="2" />
            : blockedReason(row)
              ? <rect data-lineage-marker="blocked" x={x - 4} y={y - 4} width="8" height="8" fill={fill} stroke="currentColor" strokeWidth="2" />
              : <circle data-lineage-marker="normal" cx={x} cy={y} r={isSelected ? 5 : 3.5} fill={fill} stroke="currentColor" strokeWidth="2" />}
        </g>
      })}
      <text x="60" y="143" className="fill-muted-foreground text-xs">{rows[0]?.date}</text>
      {rows.length > 1 && <text x="612" y="143" textAnchor="end" className="fill-muted-foreground text-xs">{rows.at(-1)?.date}</text>}
    </svg>
    <figcaption className="px-2 pb-2 text-xs text-muted-foreground">标准分可为负。日期间无观测则断开。方点为补算、人工补跑等阻断截面，菱形为重建。</figcaption>
  </figure>
}

function IntensityFacts({ rows }: { rows: IntensityRow[] }) {
  return <dl className="grid gap-2 [grid-template-columns:repeat(auto-fit,minmax(13rem,1fr))] text-xs">
    {rows.map((row) => (
      <div key={row.date} className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 rounded border p-3">
        <dt className="col-span-2 font-medium">截面 {row.date}</dt>
        {METRICS.map(([key, label]) => <div key={key} className="contents"><dt>{label}</dt><dd>{metricValue(row, key)}</dd></div>)}
        <dt>行情等级</dt><dd>{row.grade || '—'}</dd>
        <dt>生成时间</dt><dd className="break-all">{row.snapshot_at || '—'}</dd>
        <dt>血缘</dt><dd>{lineageLabel(row)}</dd>
      </div>
    ))}
  </dl>
}

export function ThemeIntensity({ rows, date, comparison, unavailable, onDate, onCompare }: {
  rows: IntensityRow[]
  date: string | null
  comparison: string
  unavailable: boolean
  onDate: (date: string | null) => void
  onCompare: (date: string | null) => void
}) {
  const primary = date ? rows.find((row) => row.date === date) : rows.at(-1)
  const other = rows.find((row) => row.date === comparison && row.date !== primary?.date)
  const compared = primary && other ? [primary, other] : []
  return <div className="space-y-3">
    <div className="flex flex-wrap items-center gap-2">
      <label className="flex items-center gap-1 text-xs">强度日期
        <input type="date" className="h-7 rounded border bg-background px-1" value={date ?? ''}
          onChange={(event) => onDate(event.target.value || null)} />
      </label>
      {date && <Button size="sm" variant="ghost" onClick={() => onDate(null)}>返回最新截面</Button>}
    </div>
    {unavailable && <p role="alert" className="text-xs">强度块不可用。</p>}
    {date && !primary && !unavailable && <p role="status" className="text-xs">{date} 此日不在已载入的强度历史中。</p>}
    {!date && !rows.length && !unavailable && <p className="text-xs">强度未计算或尚无已载入的截面。</p>}
    {rows.length > 0 && <>
      <IntensityChart rows={rows} selected={primary?.date} compare={other?.date} onDate={onDate} />
      <div className="flex flex-wrap items-center gap-2">
        <Select aria-label="比较所选截面" value={other?.date ?? ''} disabled={!primary || rows.length < 2}
          options={[{ value: '', label: '比较所选截面' }, ...rows.filter((row) => row.date !== primary?.date).map((row) => ({ value: row.date, label: row.date }))]}
          onChange={(event) => onCompare(event.target.value || null)} />
        {comparison && !other && <span className="text-xs text-muted-foreground">所选对比日暂无可比较截面。</span>}
      </div>
      {compared.length > 0 && <IntensityFacts rows={compared} />}
      <div className="overflow-x-auto">
        <table className="w-full whitespace-nowrap text-left text-xs">
          <caption className="pb-1 text-left text-muted-foreground">已载入截面（最多 30 条）</caption>
          <thead><tr className="border-b text-muted-foreground">
            {['日期', ...METRICS.map(([, label]) => label), '行情等级', '生成时间', '血缘'].map((label) => <th scope="col" key={label} className="p-1.5 font-normal">{label}</th>)}
          </tr></thead>
          <tbody>{rows.map((row) => (
            <tr key={row.date} className={row.date === primary?.date ? 'border-b bg-muted/50' : 'border-b'}>
              <td className="p-1.5"><button type="button" aria-pressed={row.date === primary?.date} onClick={() => onDate(row.date)}
                className="font-mono text-primary underline decoration-dotted underline-offset-2">{row.date}</button></td>
              {METRICS.map(([key]) => <td key={key} className="p-1.5 font-mono">{metricValue(row, key)}</td>)}
              <td className="p-1.5">{row.grade || '—'}</td>
              <td className="p-1.5">{row.snapshot_at || '—'}</td>
              <td className="p-1.5">{lineageLabel(row)}</td>
            </tr>
          ))}</tbody>
        </table>
      </div>
    </>}
  </div>
}
