import { Fragment, useState } from 'react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import type { ThemeMemberRow } from './themesApi'

const percent = new Intl.NumberFormat('zh-CN', { style: 'percent', maximumFractionDigits: 2 })
const columns = [
  { field: 'code', label: '代码', mono: true },
  { field: 'name', label: '名称' },
  { field: 'chain_role', label: '链条角色' },
  { field: 'relevance', label: '相关性' },
  { field: 'weight', label: '权重', mono: true },
  { field: 'segment', label: '环节', optional: true },
  { field: 'business_pct', label: '主营占比', optional: true },
  { field: 'elasticity', label: '弹性', optional: true },
  { field: 'verified', label: '核实标记', optional: true },
] as const
const optionalColumns = columns.filter((col) => 'optional' in col)
const columnsKey = 'research.themes.memberColumns'

function defaultColumns() {
  const known = optionalColumns.map((col) => col.field)
  const saved = safeGetLs(columnsKey)
  const visible = saved === '' ? [] : saved?.split(',')
  return visible && visible.every((key) => known.some((field) => field === key)) ? visible : known
}

function memberValue(row: ThemeMemberRow, field: typeof columns[number]['field']) {
  if (field === 'business_pct') return row.business_pct === null ? '未提供' : percent.format(row.business_pct)
  if (field === 'verified') return row.verified === 1 ? '已核实' : '未核实'
  if (field === 'elasticity') return row.elasticity ?? '未提供'
  if (field === 'weight') return row.weight
  return row[field] || '—'
}

function evidenceLink(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  try {
    const url = new URL(value)
    if (url.protocol === 'https:' || url.protocol === 'http:') return url.href
  } catch {
    return undefined
  }
  return undefined
}

function EvidenceItem({ value }: { value: unknown }) {
  const row = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
  const text = [row.source ?? row.src, row.date, row.snippet].filter((part): part is string => typeof part === 'string' && Boolean(part.trim()))
  const link = evidenceLink(row.url)
  return <li className="break-words">
    {text.length ? text.join(' · ') : !link && '证据格式未识别'}
    {link && <a className="ml-2 text-primary underline" href={link} target="_blank" rel="noreferrer">来源链接</a>}
  </li>
}

export function ThemeMembers({ members, unavailable }: { members: ThemeMemberRow[]; unavailable: boolean }) {
  const [role, setRole] = useState('')
  const [verified, setVerified] = useState('')
  const [expanded, setExpanded] = useState<string | null>(null)
  const [visible, setVisible] = useState(defaultColumns)
  const visibleColumns = columns.filter((col) => !('optional' in col) || visible.includes(col.field))

  function toggleColumn(field: string, show: boolean) {
    const next = show ? [...visible, field] : visible.filter((name) => name !== field)
    setVisible(next)
    safeSetLs(columnsKey, next.join(','))
  }
  const roles = [...new Set(members.map((row) => row.chain_role).filter(Boolean))].sort()
  const shown = members.filter((row) => (!role || row.chain_role === role) && (!verified || (row.verified === 1) === (verified === 'yes')))
  return <div className="space-y-2 text-xs">
    <p className="text-muted-foreground">当前资料 · 当前名册。受益权重保留原值。</p>
    {unavailable ? <p role="alert">成分块不可用。</p> : members.length === 0 ? <p>该题材暂无成分股。</p> : <>
      <div className="flex flex-wrap gap-2">
        <Select aria-label="链条角色筛选" value={role} onChange={(event) => setRole(event.target.value)}
          options={[{ value: '', label: '所有角色' }, ...roles.map((value) => ({ value, label: value }))]} />
        <Select aria-label="核实状态筛选" value={verified} onChange={(event) => setVerified(event.target.value)}
          options={[{ value: '', label: '所有核实状态' }, { value: 'yes', label: '已核实' }, { value: 'no', label: '未核实' }]} />
      </div>
      <details className="rounded border p-2">
        <summary className="cursor-pointer text-muted-foreground">显示成分列</summary>
        <div className="mt-2 flex flex-wrap gap-3">
          {optionalColumns.map((column) => <label key={column.field} className="flex items-center gap-1">
            <input type="checkbox" checked={visible.includes(column.field)}
              onChange={(event) => toggleColumn(column.field, event.target.checked)} />
            {column.label}
          </label>)}
        </div>
      </details>
      {shown.length === 0 ? <p>没有匹配的成分。</p> : <div className="overflow-x-auto">
        <table className="w-full whitespace-nowrap text-left">
          <thead className="text-muted-foreground"><tr>
            {visibleColumns.map((col) => <th key={col.field} className="p-1.5 font-normal" scope="col">{col.label}</th>)}
            <th className="p-1.5 font-normal" scope="col">证据</th>
          </tr></thead>
          <tbody>{shown.map((row) => (
            <Fragment key={row.code}>
              <tr className="border-t">
                {visibleColumns.map((col) => <td key={col.field} className={'mono' in col ? 'p-1.5 font-mono' : 'p-1.5'}>
                  {memberValue(row, col.field)}
                </td>)}
                <td className="p-1">
                  <Button size="sm" variant="ghost" aria-expanded={expanded === row.code}
                    onClick={() => setExpanded(expanded === row.code ? null : row.code)}>
                    {expanded === row.code ? '收起' : '展开成分证据'}
                  </Button>
                </td>
              </tr>
              {expanded === row.code && <tr className="border-t bg-muted/40"><td colSpan={visibleColumns.length + 1} className="whitespace-normal p-3">
                {row.evidence.length
                  ? <ul className="list-inside list-disc space-y-1">{row.evidence.map((item, index) => <EvidenceItem key={index} value={item} />)}</ul>
                  : <p>无证据记录。</p>}
              </td></tr>}
            </Fragment>
          ))}</tbody>
        </table>
      </div>}
    </>}
  </div>
}
