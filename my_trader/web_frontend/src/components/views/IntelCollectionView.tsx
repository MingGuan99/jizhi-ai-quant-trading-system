import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { writeClipboardText } from '@/lib/clipboard'
import { Button } from '@/components/ui/button'
import { getCollectionOverview, getCollectionSlots, getCollectionSources, type CollectionOverview, type CollectionSlots, type CollectionSources, type CollectionSlotParams } from '@/lib/intelCollectionApi'

type Props = { context?: URLSearchParams; onContextChange?: (updates: Record<string, string | null>, mode?: 'push' | 'replace') => void; onNavigate?: (view: 'intelCollection' | 'marketState' | 'themes', params?: Record<string, string>) => void }
const show = (value: unknown) => value === null || value === undefined || value === '' ? '未知' : typeof value === 'object' ? JSON.stringify(value) : String(value)
const statusText = (value: string | null | undefined) => {
  const labels: Record<string, string> = { enabled: '已启用', disabled: '已禁用', excluded: '已排除', missing: '缺失', unknown: '未知', not_due: '未到时', unclaimed: '未认领', claimed: '已认领', submitted: '已提交', preparing: '准备中', running: '运行中', finished: '已结束', missed: '漏跑', blocked: '受阻', not_started: '未开始', succeeded: '成功', degraded: '降级', failed: '失败', skipped: '已跳过', present: '已生成', overdue: '已逾期', not_applicable: '不适用', unscheduled: '未排程' }
  return value ? `${labels[value] ?? '待核'}（${value}）` : '未知'
}
const beijingTime = (value: string | null | undefined) => { if (!value) return '未知'; const parsed = new Date(value); return Number.isNaN(parsed.valueOf()) ? '未知' : `${new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', dateStyle: 'short', timeStyle: 'medium' }).format(parsed)}（北京时间）` }
const dateValid = (value: string) => { if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false; const d = new Date(`${value}T00:00:00Z`); return !Number.isNaN(d.valueOf()) && d.toISOString().slice(0, 10) === value }
const artifactScope = (task: string) => /_(intensity|thermometer|market_state)$/.test(task) ? 'downstream' : 'collection'
const sectionLabel = (state?: string) => ({ ok: '可读', partial: '部分可读', unavailable: '不可用', not_applicable: '不适用', unscheduled: '未排程' }[state ?? ''] ?? '未知')
export function IntelCollectionView({ context, onContextChange }: Props) {
  const query = context?.toString() ?? ''
  const input = new URLSearchParams(query)
  const date = input.get('ri_date') ?? ''
  const scope = input.get('ri_scope') ?? 'collection'
  const task = input.get('ri_task') ?? ''
  const slot = input.get('ri_slot') ?? ''
  const facet = input.get('ri_facet') ?? 'all'
  const invalid = (date && !dateValid(date)) || !['collection', 'downstream'].includes(scope) || !['all', 'due', 'terminal', 'unresolved', 'issues'].includes(facet)
  const [loading, setLoading] = useState(false)
  const [copyFeedback, setCopyFeedback] = useState('')
  const [loadingMore, setLoadingMore] = useState(false)
  const pageRequest = useRef<AbortController | null>(null)
  const requestKey = useRef('')
  const [overview, setOverview] = useState<CollectionOverview | null>(null)
  const [slots, setSlots] = useState<CollectionSlots | null>(null)
  const [sources, setSources] = useState<CollectionSources | null>(null)
  const [slotsDataKey, setSlotsDataKey] = useState('')
  const [sourcesDataKey, setSourcesDataKey] = useState('')
  const [errors, setErrors] = useState<string[]>([])
  const [paused, setPaused] = useState(false)
  const [revision, setRevision] = useState(0)
  const [localFilters, setLocalFilters] = useState(() => new URLSearchParams(query))
  const filters = context && onContextChange ? input : localFilters
  const artifactIssues = filters.get('ri_artifact_facet') === 'overdue'
  const sourceIssues = filters.get('ri_source_facet') === 'issues'
  const category = filters.get('ri_category') ?? ''
  const channel = filters.get('ri_channel') ?? ''
  const periodValue = filters.get('ri_period') ?? 'all'
  const period: NonNullable<CollectionSlotParams['period']> = ['all', 'preopen', 'intraday', 'afterclose'].includes(periodValue) ? periodValue as NonNullable<CollectionSlotParams['period']> : 'all'
  const selectedSlot = filters.get('ri_selected_slot')
  const selectedSource = filters.get('ri_selected_source')
  const [authenticated, setAuthenticated] = useState(true)
  const setFilter = (key: string, value: string | null) => {
    if (context && onContextChange) onContextChange({ [key]: value }, 'replace')
    else setLocalFilters(previous => { const next = new URLSearchParams(previous); if (value === null) next.delete(key); else next.set(key, value); return next })
  }
  const activeKey = JSON.stringify([date, scope, task, slot, facet, period, sourceIssues, category, channel, revision])
  const slotsQueryKey = JSON.stringify([date, scope, task, slot, facet, period])
  const sourcesQueryKey = JSON.stringify([date, sourceIssues, category, channel])
  useLayoutEffect(() => { requestKey.current = activeKey }, [activeKey])
  const update = useCallback((values: Record<string, string | null>) => onContextChange?.(values, 'replace'), [onContextChange])
  useEffect(() => {
    if (invalid) return
    const controller = new AbortController()
    pageRequest.current?.abort()
    const run = async () => {
      await Promise.resolve()
      if (controller.signal.aborted) return
      setLoading(true)
      const settled = await Promise.allSettled([
        getCollectionOverview(date || undefined, controller.signal),
        getCollectionSlots({ date: date || undefined, scope: scope as CollectionSlotParams['scope'], task_id: task || undefined, slot: slot || undefined, facet: facet as CollectionSlotParams['facet'], period }, controller.signal),
        getCollectionSources({ date: date || undefined, category: category || undefined, channel: channel || undefined, facet: sourceIssues ? 'issues' : 'all' }, controller.signal),
      ])
      if (controller.signal.aborted) return
      const nextErrors: string[] = []
      const names = ['概况', '批次时间线', '来源健康']
      if (settled.some(result => result.status === 'fulfilled' && result.value.status === 401)) {
        setOverview(null)
        setSlots(null)
        setSources(null)
        setAuthenticated(false)
        setErrors(['认证失效，请重新登录'])
        setLoading(false)
        return
      }
      settled.forEach((result, index) => {
        if (result.status === 'fulfilled' && result.value.status === 403) {
          if (index === 0) setOverview(null)
          if (index === 1) setSlots(null)
          if (index === 2) setSources(null)
          nextErrors.push(`${names[index]}权限不足`)
          return
        }
        if (result.status === 'rejected' || !result.value.ok || !result.value.data) { nextErrors.push(`${names[index]}读取失败，保留上次数据`); return }
        if (index === 0) setOverview(result.value.data as CollectionOverview)
        if (index === 1) { setSlots(result.value.data as CollectionSlots); setSlotsDataKey(slotsQueryKey) }
        if (index === 2) { setSources(result.value.data as CollectionSources); setSourcesDataKey(sourcesQueryKey) }
      })
      setAuthenticated(true)
      setErrors(nextErrors)
      setLoading(false)
    }
    void run()
    return () => { controller.abort(); pageRequest.current?.abort() }
  }, [date, scope, task, slot, facet, period, sourceIssues, category, channel, revision, invalid, slotsQueryKey, sourcesQueryKey])
  useEffect(() => {
    if (paused || date || invalid || !authenticated) return
    const timer = window.setInterval(() => { if (document.visibilityState === 'visible') setRevision(n => n + 1) }, 60000)
    return () => window.clearInterval(timer)
  }, [paused, date, invalid, authenticated])
  const counts = overview?.counts?.data
  const artifacts = overview?.artifacts?.data ?? []
  const currentSlot = slots?.rows?.find(row => selectedSlot ? `${row.task_id}|${row.slot}` === selectedSlot : Boolean(slot && row.slot === slot))
  const currentSource = sources?.rows?.find(row => row.source_id === selectedSource)
  const more = async (kind: 'slots' | 'sources') => {
    const current = kind === 'slots' ? slots : sources
    const queryMatches = kind === 'slots' ? slotsDataKey === slotsQueryKey : sourcesDataKey === sourcesQueryKey
    if (!current?.next_cursor || !queryMatches || loading || loadingMore) return
    const controller = new AbortController()
    pageRequest.current = controller
    const key = activeKey
    setLoadingMore(true)
    const denied = (status: number) => {
      if (status !== 401 && status !== 403) return false
      if (status === 401) {
        setOverview(null)
        setSlots(null)
        setSources(null)
        setAuthenticated(false)
        setErrors(['认证失效，请重新登录'])
      } else {
        if (kind === 'slots') setSlots(null)
        else setSources(null)
        setErrors(previous => [...previous, kind === 'slots' ? '批次时间线权限不足' : '来源健康权限不足'])
      }
      return true
    }
    try {
      if (kind === 'slots') {
        const result = await getCollectionSlots({ date: current.requested_date, scope: scope as CollectionSlotParams['scope'], task_id: task || undefined, slot: slot || undefined, facet: facet as CollectionSlotParams['facet'], period, cursor: current.next_cursor }, controller.signal)
        if (controller.signal.aborted || requestKey.current !== key) return
        if (denied(result.status)) return
        if (!result.ok || !result.data) throw new Error('读取失败')
        const data = result.data
        setSlots(previous => previous?.next_cursor === current.next_cursor ? { ...data, rows: [...previous.rows, ...data.rows] } : previous)
      } else {
        const result = await getCollectionSources({ date: current.requested_date, category: category || undefined, channel: channel || undefined, facet: sourceIssues ? 'issues' : 'all', cursor: current.next_cursor }, controller.signal)
        if (controller.signal.aborted || requestKey.current !== key) return
        if (denied(result.status)) return
        if (!result.ok || !result.data) throw new Error('读取失败')
        const data = result.data
        setSources(previous => previous?.next_cursor === current.next_cursor ? { ...data, rows: [...previous.rows, ...data.rows] } : previous)
      }
    } catch {
      if (!controller.signal.aborted && requestKey.current === key) setErrors(previous => [...previous, kind === 'slots' ? '更多槽读取失败' : '更多来源读取失败'])
    } finally {
      setLoadingMore(false)
    }
  }
  const copy = async () => {
    const text = [`日期：${show(slots?.requested_date)}`, `任务：${show(currentSlot?.task_id)}`, `状态：${show(currentSlot?.run_state)}`, `原因：${show(currentSlot?.reason_code)}`, `运行 ID：${show(currentSlot?.run_id)}`].join('\n')
    setCopyFeedback(await writeClipboardText(text) ? '诊断摘要已复制' : '复制失败')
  }
  return <div className="flex h-full flex-col overflow-hidden" data-testid="intel-collection-view">
    <header className="flex shrink-0 flex-wrap items-center justify-between gap-3 border-b px-4 py-3">
      <div>
      <h2 className="text-base font-semibold">信息采集</h2>
      <p className="text-xs text-muted-foreground">所查日期：{date || '服务端信息日'} · 实际数据日期：{show(overview?.requested_date)} · 最近成功读取：{beijingTime(overview?.observed_at)}</p>
      </div>
      <div className="flex gap-2">
      <label>日期 <input aria-label="日期" type="date" value={dateValid(date) ? date : ''} onChange={e => update({ ri_date: e.target.value || null })} />
      </label>
      <Button variant="outline" size="sm" onClick={() => setPaused(!paused)}>{paused ? '暂停刷新' : '自动刷新'}</Button>
      <Button variant="outline" size="sm" onClick={() => setRevision(n => n + 1)}>刷新观测</Button>
      </div>
      </header>
    <main className="min-h-0 flex-1 space-y-5 overflow-y-auto p-4" data-research-scroll>
      {invalid ? <div role="alert">日期无效或筛选条件无效。<Button variant="outline" onClick={() => update({ ri_date: null, ri_scope: null, ri_facet: null })}>清除输入错误</Button>
      </div> : <>
        {loading && <p role="status">正在读取；下方保留的内容标注各自数据日期。</p>}
        {errors.map(error => <p role="alert" key={error}>{error}</p>)}
        <section className="rounded-lg border bg-card p-4 text-card-foreground">
      <h3 className="font-semibold">当日概况</h3>
      <p className="text-sm text-muted-foreground">登记：{show(overview?.scope?.data?.registration_id)} · 版本：{show(overview?.scope?.data?.installed_version)} · 排程：{sectionLabel(overview?.counts?.state)}</p>
      <div
        className="mt-2 flex flex-wrap gap-2">{([['应到槽', 'due'], ['已终结', 'terminal'], ['未确认终态', 'unresolved'], ['逾期产物', 'overdue_artifacts']] as const).map(([label, key]) => <Button
        key={key} variant="outline"
        onClick={() => key === 'overdue_artifacts' ? setFilter('ri_artifact_facet', 'overdue') : update({ ri_scope: 'collection', ri_facet: key, ri_task: null, ri_slot: null, ri_period: null, ri_selected_slot: null })}>{label} {show(counts?.[key])}</Button>)}</div>
        {counts?.due === 0 && <p>截至观察时刻无应到槽</p>}
        {counts?.due == null && <p>排程未知</p>}<p
        className="text-xs text-muted-foreground">统计截至观察时间，未知不计为零；应到槽不含下游。</p>
        {overview?.scope?.data?.task_exceptions?.map(x => <p
        key={x.task_id}>{x.task_id}：{x.reason_code}</p>)}</section>
        <section className="rounded-lg border bg-card p-4 text-card-foreground">
      <div className="flex flex-wrap items-center gap-2">
      <h3 className="font-semibold">批次时间线</h3>
      <label>范围 <select value={scope} onChange={e => update({ ri_scope: e.target.value, ri_task: null, ri_slot: null })}><option value="collection">采集</option><option value="downstream">下游</option></select></label>
      <label>任务 <input className="w-56 rounded border bg-background px-1" value={task} onChange={e => update({ ri_task: e.target.value || null, ri_slot: null })} /></label>
      <Button variant="outline" size="sm" onClick={() => update({ ri_facet: facet === 'issues' ? 'all' : 'issues' })}>{facet === 'issues' ? '查看全部' : '需处理'}</Button>
      <label>时段 <select value={period} onChange={e => setFilter('ri_period', e.target.value === 'all' ? null : e.target.value)}>
      <option value="all">全部</option>
      <option value="preopen">盘前</option>
      <option value="intraday">盘中</option>
      <option value="afterclose">盘后</option>
      </select>
      </label>
      </div>
      <p
        className="text-xs text-muted-foreground">{sectionLabel(slots?.state)}{' · '}
        {show(slots?.reason_code)}{' · '}
        数据日期 {show(slots?.requested_date)}</p>
        {(task || slot) && <p>目标任务：{task || '未指定'}{' · '}
        目标槽：{slot || '未指定'}{' · '}
        定位状态：{loading ? '读取中' : !slots || slots.state === 'unavailable' ? '待核' : slots.rows.some(row => (!task || row.task_id === task) && (!slot || row.slot === slot)) ? '已找到' : '未返回，待核'}</p>}
        {slots?.rows?.length === 0 && <p>所选条件没有槽记录；无法据此证明没有运行。</p>}<div
        className="space-y-2">{slots?.rows?.map(row => <button type="button"
        className="block w-full rounded border p-2 text-left"
        key={`${row.task_id}|${row.slot}`}
        data-research-focus={`collection-slot:${row.task_id}|${row.slot}`}
        onClick={() => setFilter('ri_selected_slot', `${row.task_id}|${row.slot}`)}>
      <strong>{row.task_id}</strong>{' · '}
        {show(row.slot)}{' · '}
        登记：{statusText(row.registration_state)}{' · '}
        派发：{statusText(row.dispatch_state)}{' · '}
        运行：{statusText(row.run_state)}</button>)}</div>
        {slot && slots?.rows?.length === 0 && <p>目标槽未返回，保留所选日期与槽待核。</p>}
        {currentSlot && <div
        className="mt-2 rounded border p-3">
      <h4>槽证据</h4>
      <p>登记 {show(currentSlot.registration_id)} · 调用 {show(currentSlot.invocation_id)} · 运行 {show(currentSlot.run_id)}</p>
      <p>原状态 {show(currentSlot.raw_status)} · 退出码 {show(currentSlot.returncode)} · 开始 {show(currentSlot.started_at)} · 结束 {show(currentSlot.finished_at)} · 执行截止 {show(currentSlot.deadline)} · 启动截止 {show(currentSlot.start_deadline)}</p>
      <p>依赖 {currentSlot.dependencies?.join('、') || '未知'} · 产物 {currentSlot.artifact_ids?.join('、') || '未知'} · 原因 {show(currentSlot.reason_code)} · 证据 {show(currentSlot.evidence_ref)} · 心跳 {show(currentSlot.heartbeat_evidence)}</p>
      <Button variant="outline" size="sm" onClick={() => void copy()}>复制诊断摘要</Button>
      <span role="status">{copyFeedback}</span>
      </div>}{slots?.next_cursor && slotsDataKey === slotsQueryKey && <Button variant="outline" size="sm" disabled={loadingMore || loading} onClick={() => void more('slots')}>加载更多槽</Button>}</section>
        <section className="rounded-lg border bg-card p-4 text-card-foreground">
      <div className="flex items-center gap-2">
      <h3 className="font-semibold">来源健康</h3>
      <Button variant="outline" size="sm" onClick={() => setFilter('ri_source_facet', sourceIssues ? null : 'issues')}>{sourceIssues ? '查看全部' : '只看异常'}</Button>
      <label>类别 <input className="w-28 rounded border bg-background px-1" value={category} onChange={e => setFilter('ri_category', e.target.value || null)} />
      </label>
      <label>消费通道 <input className="w-28 rounded border bg-background px-1" value={channel} onChange={e => setFilter('ri_channel', e.target.value || null)} />
      </label>
      </div>
      <p
        className="text-xs text-muted-foreground">{sectionLabel(sources?.state)}{' · '}
        数据日期 {show(sources?.requested_date)}</p>
        {sources?.rows?.map(row => <button type="button"
        className="my-1 block w-full rounded border p-2 text-left"
        key={row.source_id}
        data-research-focus={`collection-source:${row.source_id}`}
        onClick={() => setFilter('ri_selected_source', row.source_id)}>{row.name || row.source_id}{' · '}
        {row.source_id}{' · '}
        类别 {show(row.category)}{' · '}
        应采 {row.expected_today == null ? '未知' : row.expected_today ? '是' : '否'}{' · '}
        状态 {show(row.runtime_status)}</button>)}
        {currentSource && <div
        className="rounded border p-3">
      <h4>{currentSource.name || currentSource.source_id} 证据</h4>
      <p>供给通道 {currentSource.channels?.join('、') || '未知'}{' · '}
        主 {show(currentSource.primary)}{' · '}
        备 {show(currentSource.backup)}{' · '}
        实际 {show(currentSource.actual_provider)}{' · '}
        频率 {show(currentSource.frequency)}{' · '}
        回补 {show(currentSource.backfill)}{' · '}
        目录 {show(currentSource.catalog_status)}{' · '}
        运行状态范围 {show(currentSource.runtime_status_scope)}{' · '}
        观察至 {show(currentSource.shadow_until)}</p>
      <p>生产汇总 {show(currentSource.production_summary)} · 原因 {show(currentSource.reason_code)}</p>
      <p>最后观测 {show(currentSource.attempts?.map(a => a.observed_at).filter(Boolean).sort().at(-1))}{' · '}
        缺口 {show(currentSource.coverage?.gap_count)}{' · '}
        影响任务 {currentSource.affected_tasks?.join('、') || '未知'}{' · '}
        入库延迟中位数 {show(currentSource.lag_summary?.median_seconds)} 秒（样本 {show(currentSource.lag_summary?.sample_count)}，无效时间 {show(currentSource.lag_summary?.invalid_time_count)}）</p>
        {currentSource.attempts?.map((attempt, index) => <p
        key={`${attempt.run_kind}-${index}`}>{show(attempt.run_kind)}{' · '}
        成功 {show(attempt.ok)}{' · '}
        静默空 {show(attempt.silent_empty)}{' · '}
        条数 {show(attempt.n_rows)}{' · '}
        耗时 {show(attempt.latency_ms)} 毫秒{' · '}
        水位 {show(attempt.watermark)}{' · '}
        观察 {show(attempt.observed_at)}{' · '}
        原因 {show(attempt.reason_code)}</p>)}</div>}
        {sources?.next_cursor && sourcesDataKey === sourcesQueryKey && <Button variant="outline" size="sm"
        disabled={loadingMore || loading}
        onClick={() => void more('sources')}>加载更多来源</Button>}</section>
        <section className="rounded-lg border bg-card p-4 text-card-foreground">
      <div className="flex items-center gap-2">
      <h3 className="font-semibold">覆盖与产物</h3>{artifactIssues && <Button variant="outline" size="sm" onClick={() => setFilter('ri_artifact_facet', null)}>显示全部</Button>}</div>
      <p>{sectionLabel(overview?.artifacts?.state)}</p>
        {artifacts.filter(a => !artifactIssues || a.status === 'overdue').map(a => <p
        key={a.artifact_id}>{a.artifact_id}{' · '}
        {statusText(a.status)}{' · '}
        约定 {show(a.expected_date)}{' · '}
        实际 {show(a.actual_date)}{' · '}
        生成 {show(a.generated_at)}{' · '}
        到期 {show(a.deadline)}{' · '}
        证据 {show(a.evidence_ref)} {a.task_id && <Button variant="outline" size="sm"
        onClick={() => update({ ri_scope: artifactScope(a.task_id ?? ''), ri_task: a.task_id ?? null, ri_facet: null, ri_slot: null, ri_period: null, ri_selected_slot: null })}>定位批次</Button>}</p>)}<h4>报表</h4>{overview?.reports?.data?.map((r, i) => <p
        key={`${r.name}-${i}`}>{show(r.name)}{' · '}
        {show(r.business_date)}{' · '}
        {show(r.status)}{' · '}
        {show(r.summary)}</p>)}</section>
      </>}
    </main>
  </div>
}
