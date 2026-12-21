import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { useMarketRunEvidence } from '@/hooks/useMarketRunEvidence'
import { useMarketSnapshot } from '@/hooks/useMarketSnapshot'
import { fields, isMarketDate, MARKET_STATE_TASK_ID } from '@/lib/marketStateApi'
import type { MarketSnapshot } from '@/lib/marketStateApi'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { MarketStateLayer } from './MarketStateLayer'
import { MarketStateRunBar } from './MarketStateRunBar'
import { MarketStateSnapshotDetails } from './MarketStateSnapshotDetails'
import {
  DEFAULT_COLUMNS, FACE_LABELS, FACE_ORDER, LAYER_TABS, RANK_COLUMNS, SNAPSHOT_LABELS,
  isLayerTab, snapshotList, snapshotTimestamp,
} from './MarketStatePanel.helpers'
import type { LayerTab, RankColumn } from './MarketStatePanel.helpers'

interface MarketStateViewProps {
  context?: URLSearchParams
  onContextChange?: (updates: Record<string, string | null>, mode?: 'push' | 'replace') => void
  onNavigate?: (view: 'intelCollection' | 'marketState' | 'themes', params?: Record<string, string>) => void
}

interface DisplaySettings {
  tab: LayerTab
  columns: RankColumn[]
  auto: boolean
}

const SETTINGS_KEY = 'market-state-display'
const DEFAULTS: DisplaySettings = { tab: 'board_slices', columns: DEFAULT_COLUMNS, auto: true }

function loadSettings(): DisplaySettings {
  try {
    const saved = fields(JSON.parse(safeGetLs(SETTINGS_KEY) ?? 'null'))
    const columns = snapshotList(saved?.columns)
    return {
      tab: typeof saved?.tab === 'string' && isLayerTab(saved.tab) ? saved.tab : DEFAULTS.tab,
      columns: columns?.every(item => DEFAULT_COLUMNS.includes(item as RankColumn))
        ? DEFAULT_COLUMNS.filter(item => columns.includes(item)) : DEFAULTS.columns,
      auto: typeof saved?.auto === 'boolean' ? saved.auto : DEFAULTS.auto,
    }
  } catch {
    return DEFAULTS
  }
}

function DateField({ label, value, update }: { label: string; value: string | null; update: (value: string | null) => void }) {
  const invalid = value !== null && !isMarketDate(value)
  return <div className="flex flex-wrap items-center gap-2">
    <label className="flex items-center gap-2 text-sm">
      {label}
      <Input type="date" aria-invalid={invalid} className="w-36" value={invalid ? '' : value ?? ''} onChange={event => update(event.target.value || null)} />
    </label>
    {invalid && <span role="alert" className="text-sm text-destructive">日期无效（{value}）</span>}
    {value !== null && <Button variant="ghost" size="sm" onClick={() => update(null)}>清除{label}</Button>}
  </div>
}

function displaySideValues(snapshot?: MarketSnapshot): (string | undefined)[] {
  const budget = fields(snapshot?.R)
  const uncertainty = fields(snapshot?.uncertainty)
  const faces = fields(snapshot?.faces)
  const stageFor = (key: string) => {
    const face = fields(faces?.[key])
    if (typeof face?.stage !== 'string') return undefined
    return [face.stage, face.status].filter(value => typeof value === 'string').join(' · ')
  }
  const tagList = (value: unknown) => {
    const list = snapshotList(value)
    return list ? [...list].sort().join('、') || '无' : undefined
  }
  return [
    typeof budget?.stage === 'string' ? budget.stage : undefined,
    typeof budget?.r_eff === 'number' && Number.isFinite(budget.r_eff) ? String(budget.r_eff) : undefined,
    ...FACE_ORDER.map(stageFor),
    tagList(uncertainty?.chaos_type),
    tagList(fields(snapshot?.data_quality)?.missing_faces),
  ]
}

function Comparison({ left, right, changed }: { left?: MarketSnapshot; right?: MarketSnapshot; changed: boolean }) {
  const a = displaySideValues(left)
  const b = displaySideValues(right)
  const labels = ['档位', '影子风险预算系数', ...FACE_ORDER.map(key => FACE_LABELS[key]), '混沌类型', '缺失面']
  return <Card>
    <CardHeader className="pb-2"><CardTitle className="text-sm">两日对比</CardTitle></CardHeader>
    <CardContent>
      <table className="w-full text-left text-sm [&_td]:border-b [&_td]:p-2 [&_th]:border-b [&_th]:p-2" aria-label="市场快照两日对比">
        <thead><tr><th scope="col">指标</th><th scope="col">{left?.date ?? '主日期无读数'}</th><th scope="col">{right?.date ?? '对照日无读数'}</th><th scope="col">比较结果</th></tr></thead>
        <tbody>{labels.map((label, index) => {
          const known = a[index] !== undefined && b[index] !== undefined
          const equal = known && a[index] === b[index]
          if (changed && equal) return null
          return <tr key={label}>
            <td>{label}</td>
            <td>{a[index] ?? '未提供'}</td>
            <td>{b[index] ?? '未提供'}</td>
            <td>{equal ? '相同' : known ? '有变化' : '无法比较'}</td>
          </tr>
        })}</tbody>
      </table>
    </CardContent>
  </Card>
}

function SnapshotSide({ name, read, tab, columns, onNavigate }: {
  name: string
  read: ReturnType<typeof useMarketSnapshot>
  tab: LayerTab
  columns: RankColumn[]
  onNavigate?: MarketStateViewProps['onNavigate']
}) {
  const snapshot = read.snapshot
  return <section aria-label={name} className="min-w-0 space-y-3">
    <div className="flex flex-wrap items-baseline gap-x-4 gap-y-1">
      <h2 className="font-semibold">{name}</h2>
      <p className="text-sm text-muted-foreground">所查日期 {read.date ?? '最新'} · 实际数据日期 {snapshot?.date ?? '未见'} · 最近成功读取（北京时间） {snapshotTimestamp(read.readAt)}</p>
      {snapshot && typeof snapshot.available_at === 'string' && <p className="text-sm text-muted-foreground">
        版本可得（北京时间） {snapshotTimestamp(snapshot.available_at)}
        {typeof snapshot.first_available_at === 'string' && <> · 首版 {snapshotTimestamp(snapshot.first_available_at)}</>}
      </p>}
    </div>
    {read.state !== 'ok' && <p role="status" className="text-sm">{snapshot ? '更新失败 · ' : ''}{read.asOf && read.state === 'missing' ? '所选时点没有可得快照' : SNAPSHOT_LABELS[read.state]}</p>}
    {snapshot && <>
      <MarketStateSnapshotDetails snapshot={snapshot} />
      <MarketStateLayer
        snapshot={snapshot}
        tab={tab}
        columns={columns}
        side={name}
        onTheme={onNavigate && (id => onNavigate('themes', { ri_theme: id, ri_date: snapshot.date, ri_source: 'marketState' }))}
      />
    </>}
  </section>
}

export function MarketStateView({ context, onContextChange, onNavigate }: MarketStateViewProps) {
  const [localContext, setLocalContext] = useState(() => new URLSearchParams(context))
  const [initialContext, setInitialContext] = useState(context)
  if (context !== initialContext) {
    setInitialContext(context)
    setLocalContext(new URLSearchParams(context))
  }
  const query = context && onContextChange ? context : localContext
  function update(updates: Record<string, string | null>, mode: 'push' | 'replace' = 'push') {
    if (onContextChange) onContextChange(updates, mode)
    else setLocalContext(previous => {
      const next = new URLSearchParams(previous)
      for (const [key, value] of Object.entries(updates)) {
        if (value === null) next.delete(key)
        else next.set(key, value)
      }
      return next
    })
  }
  const [display, setDisplay] = useState(loadSettings)
  const [storageError, setStorageError] = useState(false)
  function save(settings: DisplaySettings) {
    setDisplay(settings)
    setStorageError(!safeSetLs(SETTINGS_KEY, JSON.stringify(settings)))
  }
  const date = query.get('ri_date')
  // as_of 只在日期有效时生效: 深链只带 ri_asof 而无 ri_date 时, 传给读取层会让
  // getMarketSnapshot 直接判 invalid-date 且不发请求; 而截至时刻输入框又只在日期
  // 有效时渲染, 页面没有自愈入口 → 无日期一律按「最新快照」读取。
  const asOf = date && isMarketDate(date) ? query.get('ri_asof') : null
  const compare = query.get('ri_compare')
  const tabParam = query.get('ri_tab')
  const tab = isLayerTab(tabParam) ? tabParam : display.tab
  const [refresh, setRefresh] = useState(0)
  const [paused, setPaused] = useState<boolean | null>(null)
  const auto = paused === null ? display.auto : !paused
  const changed = query.get('ri_changes') === '1'
  const main = useMarketSnapshot(date, auto, refresh, true, asOf)
  const other = useMarketSnapshot(compare, false, refresh, compare !== null)
  const readable = main.state !== 'unauthorized' && main.state !== 'forbidden'
  const evidence = useMarketRunEvidence(date, refresh, date === null && auto, readable)

  return <div data-testid="market-state-view" className="flex h-full min-h-0 flex-col overflow-hidden">
    <header className="shrink-0 space-y-3 border-b bg-background px-4 py-3">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <h1 className="text-lg font-semibold">市场自适应</h1>
        <span className="text-sm text-muted-foreground">影子观测</span>
        <span className="text-sm text-muted-foreground">所查日期 {date ?? evidence?.slots?.requested_date ?? '服务端日期待核'} · 实际数据日期 {main.snapshot?.date ?? '未见'} · 最近成功读取（北京时间） {snapshotTimestamp(main.readAt)}</span>
      </div>
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <DateField label="选择日期" value={date} update={value => update({ ri_date: value, ri_asof: null })} />
        {date && isMarketDate(date) && <label className="flex items-center gap-2 text-sm">
          截至北京时间
          <Input type="time" step="1" className="w-32" value={asOf ?? ''} onChange={event => update({ ri_asof: event.target.value || null })} />
        </label>}
        <DateField label="与另一交易日对比" value={compare} update={value => update({ ri_compare: value })} />
        {compare !== null && <label className="flex items-center gap-2 text-sm"><input type="checkbox" checked={changed} onChange={event => update({ ri_changes: event.target.checked ? '1' : null }, 'replace')} />只看变化</label>}
        <Button size="sm" variant="outline" onClick={() => setRefresh(value => value + 1)}>立即刷新</Button>
        <Button size="sm" variant="outline" disabled={date !== null || main.state === 'unauthorized'} onClick={() => setPaused(auto)}>{auto ? '暂停刷新' : '自动刷新'}</Button>
        <span className="text-xs text-muted-foreground">{date !== null ? '历史日按需读取' : auto ? '自动刷新 · 5 分钟' : '已暂停刷新'}</span>
      </div>
    </header>

    <div data-research-scroll className="min-h-0 flex-1 space-y-3 overflow-y-auto p-4">
      <MarketStateRunBar
        date={date}
        evidence={evidence}
        readable={readable}
        snapshot={main.snapshot}
        onOpenCollection={onNavigate && (day => onNavigate('intelCollection', {
          ri_date: day, ri_task: MARKET_STATE_TASK_ID, ri_scope: 'downstream', ri_source: 'marketState',
        }))}
      />

      <details className="rounded-lg border bg-card p-4 text-sm">
        <summary className="cursor-pointer font-medium">显示设置</summary>
        <div className="mt-3 flex flex-wrap items-center gap-4">
          <label className="flex items-center gap-2">默认标签
            <select className="rounded border bg-background p-1" value={display.tab} onChange={event => {
              if (isLayerTab(event.target.value)) save({ ...display, tab: event.target.value })
            }}>
              {Object.entries(LAYER_TABS).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
            </select>
          </label>
          <label className="flex items-center gap-2"><input type="checkbox" checked={display.auto} onChange={event => save({ ...display, auto: event.target.checked })} />打开时自动刷新</label>
          <fieldset className="flex flex-wrap gap-2">
            <legend>榜单显示列</legend>
            {DEFAULT_COLUMNS.map(column => <label key={column} className="flex items-center gap-1">
              <input type="checkbox" checked={display.columns.includes(column)} onChange={event => save({
                ...display, columns: DEFAULT_COLUMNS.filter(item => item === column ? event.target.checked : display.columns.includes(item)),
              })} />{RANK_COLUMNS[column]}
            </label>)}
          </fieldset>
          <Button size="sm" variant="outline" onClick={() => { setPaused(null); save(DEFAULTS); update({ ri_tab: null }, 'replace') }}>恢复默认</Button>
          {storageError && <p role="status" className="text-destructive">显示设置未能保存</p>}
        </div>
      </details>

      {compare !== null && <Comparison left={main.snapshot} right={other.snapshot} changed={changed} />}
      <Tabs value={tab} onValueChange={value => update({ ri_tab: value }, 'replace')}>
        <TabsList aria-label="分层观察">
          {Object.entries(LAYER_TABS).map(([id, label]) => <TabsTrigger key={id} value={id}>{label}</TabsTrigger>)}
        </TabsList>
        {tabParam !== null && !isLayerTab(tabParam) && <p role="alert" className="text-sm text-destructive">
          分层标签无效（{tabParam}）<Button variant="ghost" size="sm" onClick={() => update({ ri_tab: null }, 'replace')}>清除标签</Button>
        </p>}
        <TabsContent value={tab} className={compare !== null ? 'grid grid-cols-2 gap-3' : undefined}>
          <SnapshotSide name="主日期快照" read={main} tab={tab} columns={display.columns} onNavigate={onNavigate} />
          {compare !== null && <SnapshotSide name="对照日快照" read={other} tab={tab} columns={display.columns} onNavigate={onNavigate} />}
        </TabsContent>
      </Tabs>
    </div>
  </div>
}

export default MarketStateView
