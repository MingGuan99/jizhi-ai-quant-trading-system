import { useEffect, useRef, useState } from 'react'
import { Layers, RefreshCw, Tag } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { EmptyState } from '@/components/ui/empty-state'
import { Sheet } from '@/components/ui/sheet'
import { fetchStatusCounts, fetchThemeDetail, fetchThemes, isoDay, type StatusCounts, type ThemeDetail, type ThemeRow, type ThemesList } from '@/components/themes/themesApi'
import { ThemeDetailContent } from '@/components/themes/ThemeDetailContent'
import { fmtIntensity, isDetailTab, savedThemeTab, themeReadTime } from '@/components/themes/themeFormat'

interface Props {
  context?: URLSearchParams
  onContextChange?: (updates: Record<string, string | null>, mode?: 'push' | 'replace') => void
  onNavigate?: (view: 'intelCollection' | 'marketState' | 'themes', params?: Record<string, string>) => void
}

const STATUS_OPTIONS = [
  { value: '', label: '全部状态' },
  { value: 'candidate', label: '候选' },
  { value: 'observed', label: '观察' },
  { value: 'active', label: '活跃' },
  { value: 'dormant', label: '休眠' },
  { value: 'archived', label: '归档' },
]
const TIER_OPTIONS = [{ value: '', label: '全部层级' }, ...['S', 'A', 'B', 'C'].map((value) => ({ value, label: value + ' 级' }))]
const CATEGORY_OPTIONS = [{ value: '', label: '全部类别' }, ...['常驻', '周期', '事件', '复合'].map((value) => ({ value, label: value }))]
const SORT_OPTIONS = [{ value: 'name', label: '按名称排序' }, { value: 'intensity', label: '按日期和强度排序' }]

type ReadResult<T> =
  | { key: string; data: T; readAt: number }
  | { key: string; failed: true }
  | null

function choice(value: string, options: { value: string }[]) {
  return options.some((item) => item.value === value) ? value : options[0]!.value
}

function statusOptionLabel(opt: { value: string; label: string }, counts: StatusCounts | null) {
  if (!counts) return opt.label
  const n = opt.value === '' ? counts.total : counts.status_counts[opt.value]
  return typeof n === 'number' ? opt.label + ' (' + n + ')' : opt.label
}

function orderRows(rows: ThemeRow[], by: string): ThemeRow[] {
  const byName = (a: ThemeRow, b: ThemeRow) => a.name.localeCompare(b.name, 'zh-CN') || a.theme_id.localeCompare(b.theme_id)
  return [...rows].sort((a, b) => {
    if (by !== 'intensity') return byName(a, b)
    const dateA = isoDay(a.intensity_date) ?? ''
    const dateB = isoDay(b.intensity_date) ?? ''
    return dateB.localeCompare(dateA) || (dateA ? b.intensity - a.intensity : 0) || byName(a, b)
  })
}

function groupRows(rows: ThemeRow[], by: string) {
  const groups = new Map<string, ThemeRow[]>()
  for (const row of rows) {
    const group = by === 'intensity' ? (isoDay(row.intensity_date) ?? '强度未计算') : ''
    const existing = groups.get(group)
    if (existing) existing.push(row)
    else groups.set(group, [row])
  }
  return [...groups]
}

export function ThemesView({ context, onContextChange, onNavigate }: Props = {}) {
  const [local, setLocal] = useState(() => new URLSearchParams(context))
  const query = onContextChange && context ? context : local
  const [reload, setReload] = useState(0)
  const [listResult, setListResult] = useState<ReadResult<ThemesList>>(null)
  const [lastList, setLastList] = useState<{ key: string; data: ThemesList; readAt: number } | null>(null)
  const [countResult, setCountResult] = useState<ReadResult<StatusCounts>>(null)
  const [detailResult, setDetailResult] = useState<ReadResult<ThemeDetail>>(null)
  const [lastDetail, setLastDetail] = useState<{ key: string; data: ThemeDetail; readAt: number } | null>(null)
  const rowFocus = useRef<HTMLButtonElement | null>(null)

  const status = choice(query.get('ri_status') ?? '', STATUS_OPTIONS)
  const tier = choice(query.get('ri_tier') ?? '', TIER_OPTIONS)
  const category = choice(query.get('ri_category') ?? '', CATEGORY_OPTIONS)
  const sort = choice(query.get('ri_sort') ?? 'name', SORT_OPTIONS)
  const search = query.get('ri_q') ?? ''
  const selected = query.get('ri_theme') || null
  const requestedDay = query.get('ri_date') ?? ''
  const date = isoDay(requestedDay) === requestedDay ? requestedDay : null
  const comparison = query.get('ri_compare') ?? ''
  const [savedTab, setSavedTab] = useState(savedThemeTab)
  const requestedTab = query.get('ri_tab')
  const tab = isDetailTab(requestedTab) ? requestedTab : savedTab

  const listScope = JSON.stringify([status, tier, category])
  const listKey = JSON.stringify([listScope, reload])
  const current = listResult?.key === listKey ? listResult : null
  const listFailed = current !== null && ('failed' in current || current.data.read_state === 'unavailable')
  const lastForScope = lastList?.key === listScope ? lastList : null
  const listRead = current && 'data' in current && !listFailed ? current : lastForScope
  const list = listRead?.data ?? null
  const counts = countResult?.key === String(reload) && 'data' in countResult ? countResult.data : null
  const countMissing = countResult?.key === String(reload)
    && (!counts || ['missing_store', 'unavailable', 'unknown'].includes(counts.read_state))
  const shownCounts = countMissing ? null : counts
  const detailKey = JSON.stringify([selected, reload])
  const detailRead = detailResult?.key === detailKey ? detailResult : null
  const detailFailed = detailRead && ('failed' in detailRead || detailRead.data.read_state === 'unavailable')
  const latestDetail = detailRead && 'data' in detailRead && !detailFailed ? detailRead
    : lastDetail?.key === selected ? lastDetail : null
  const detail = latestDetail?.data ?? null
  const actualDetailDate = date ?? detail?.intensity_series.at(-1)?.date
  const lastReadAt = Math.max(lastForScope?.readAt ?? 0, detail?.theme || detail?.read_state === 'partial' ? latestDetail?.readAt ?? 0 : 0)
  const rows = list?.themes ?? []
  const term = search.trim().toLocaleLowerCase()
  const matches = orderRows(rows.filter((row) => [row.name, row.theme_id, ...row.keywords]
    .some((part) => part.toLocaleLowerCase().includes(term))), sort)
  const actualDays = [...new Set(rows.map((row) => isoDay(row.intensity_date)).filter(Boolean))].sort()
  const selectedName = detail?.theme?.name ?? rows.find((row) => row.theme_id === selected)?.name
  const invalidParams = {
    ...((query.get('ri_status') ?? '') !== status && { ri_status: null }),
    ...((query.get('ri_tier') ?? '') !== tier && { ri_tier: null }),
    ...((query.get('ri_category') ?? '') !== category && { ri_category: null }),
    ...((query.get('ri_sort') ?? 'name') !== sort && { ri_sort: null }),
    ...(requestedDay && !date && { ri_date: null }),
    ...(comparison && isoDay(comparison) !== comparison && { ri_compare: null }),
    ...(requestedTab && !isDetailTab(requestedTab) && { ri_tab: null }),
  }

  function update(updates: Record<string, string | null>, mode: 'push' | 'replace' = 'replace') {
    if (onContextChange && context) {
      onContextChange(updates, mode)
      return
    }
    setLocal((prev) => {
      const next = new URLSearchParams(prev)
      for (const [key, value] of Object.entries(updates)) {
        if (value === null) next.delete(key)
        else next.set(key, value)
      }
      return next
    })
  }

  function closeDetail() {
    update({ ri_theme: null, ri_tab: null, ri_compare: null })
    setSavedTab(savedThemeTab())
    requestAnimationFrame(() => rowFocus.current?.focus())
  }

  function clearFilters() {
    update({ ri_status: null, ri_tier: null, ri_category: null, ri_q: null })
  }

  useEffect(() => {
    const controller = new AbortController()
    void fetchThemes({ status, tier, category }, controller.signal).then((data) => {
      if (controller.signal.aborted) return
      const readAt = Date.now()
      setListResult({ key: listKey, data, readAt })
      if (['ok', 'empty', 'no_match', 'partial'].includes(data.read_state)) {
        setLastList({ key: listScope, data, readAt })
      }
    }).catch(() => {
      if (!controller.signal.aborted) setListResult({ key: listKey, failed: true })
    })
    return () => controller.abort()
  }, [status, tier, category, listKey, listScope])

  useEffect(() => {
    const controller = new AbortController()
    const key = String(reload)
    void fetchStatusCounts(controller.signal).then((data) => {
      if (!controller.signal.aborted) setCountResult({ key, data, readAt: Date.now() })
    }).catch(() => {
      if (!controller.signal.aborted) setCountResult({ key, failed: true })
    })
    return () => controller.abort()
  }, [reload])

  useEffect(() => {
    if (!selected) return
    const controller = new AbortController()
    void fetchThemeDetail(selected, controller.signal).then((data) => {
      if (controller.signal.aborted) return
      const readAt = Date.now()
      setDetailResult({ key: detailKey, data, readAt })
      if (data.theme || data.read_state === 'partial') setLastDetail({ key: selected, data, readAt })
      else if (data.read_state !== 'unavailable') setLastDetail(null)
    }).catch(() => {
      if (!controller.signal.aborted) setDetailResult({ key: detailKey, failed: true })
    })
    return () => controller.abort()
  }, [selected, detailKey])

  const emptyTitle = listFailed ? null
    : list?.read_state === 'missing_store' ? '题材库文件缺失'
      : list?.read_state === 'empty' ? '题材库尚未初始化'
        : list?.read_state === 'no_match' || (rows.length > 0 && !matches.length) ? '没有匹配的题材'
          : list?.read_state === 'unknown' ? '未返回题材，库状态待核' : null

  return (
    <div className="flex h-full min-h-0 flex-col gap-3 overflow-hidden p-4" data-testid="themes-view">
      <header className="flex shrink-0 flex-wrap items-center gap-x-3 gap-y-2">
        <Layers className="h-4 w-4 text-primary" aria-hidden="true" />
        <h1 className="text-sm font-semibold">题材库</h1>
        <div className="flex flex-wrap gap-x-3 text-xs text-muted-foreground">
          <span>所查日期 {date ?? '最新截面'}</span>
          <span>实际数据日期 {actualDays.length > 1 ? actualDays[0] + ' 至 ' + actualDays.at(-1) : actualDays[0] ?? '—'}</span>
          <span>最近成功读取 {lastReadAt ? themeReadTime(lastReadAt) : '—'}</span>
        </div>
        <Button size="sm" variant="outline" className="ml-auto" onClick={() => setReload((value) => value + 1)}>
          <RefreshCw className="h-3 w-3" aria-hidden="true" />
          刷新
        </Button>
      </header>

      <Card className="flex min-h-0 flex-1 flex-col overflow-hidden">
        <CardHeader className="shrink-0 space-y-2 p-3">
          <div className="flex flex-wrap items-baseline gap-3">
            <CardTitle className="text-sm">题材清单</CardTitle>
            <span className="text-xs text-muted-foreground">
              {list ? '匹配 ' + matches.length + ' 条 · 已载入共 ' + rows.length + ' 条' : '匹配数待核'}
              {' · 全库 ' + (shownCounts ? (shownCounts.read_state === 'partial' ? '已知 ' : '') + shownCounts.total + ' 条' : '待核')}
            </span>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Input type="search" value={search} onChange={(e) => update({ ri_q: e.target.value || null })}
              placeholder="名称、ID 或关键词" aria-label="搜索已载入题材" className="w-52" />
            <Select value={status} onChange={(e) => update({ ri_status: e.target.value || null })}
              options={STATUS_OPTIONS.map((o) => ({ ...o, label: statusOptionLabel(o, shownCounts) }))} aria-label="状态筛选" />
            <Select value={tier} onChange={(e) => update({ ri_tier: e.target.value || null })} options={TIER_OPTIONS} aria-label="层级筛选" />
            <Select value={category} onChange={(e) => update({ ri_category: e.target.value || null })} options={CATEGORY_OPTIONS} aria-label="类别筛选" />
            <Select value={sort} onChange={(e) => update({ ri_sort: e.target.value })} options={SORT_OPTIONS} aria-label="题材排序" />
            <Button size="sm" variant="ghost" onClick={clearFilters} disabled={!status && !tier && !category && !search}>清除筛选</Button>
          </div>
          {Object.keys(invalidParams).length > 0 && (
            <div role="alert" className="text-xs text-muted-foreground">
              链接中的日期或筛选项无效
              <Button size="sm" variant="ghost" onClick={() => update(invalidParams)}>清除无效参数</Button>
            </div>
          )}
        </CardHeader>
        <CardContent className="min-h-0 flex-1 overflow-y-auto p-3 pt-0" data-research-scroll>
          {!current && <p role="status" className="text-xs text-muted-foreground">加载中…</p>}
          {listFailed && <p role="alert" className="py-2 text-xs text-muted-foreground">
            {lastForScope ? '题材库更新失败，保留 ' + themeReadTime(lastForScope.readAt) + ' 读取的清单。' : '题材库数据不可用，请刷新重试。'}
          </p>}
          {list?.read_state === 'partial' && <p role="status" className="py-2 text-xs text-muted-foreground">部分可读，已载入 {rows.length} 条有效题材。</p>}
          {emptyTitle && <EmptyState icon={Layers} title={emptyTitle} description={
            list?.read_state === 'empty' ? '基线种子由盘后批任务写入。若持续为空，请检查计划任务注册（使用指南 §5.2）。' : undefined
          } />}
          {groupRows(matches, sort).map(([group, members]) => (
            <section key={group}>
              {group && <h2 className="border-b bg-muted/40 px-2 py-1 text-xs font-medium">{group}</h2>}
              <ul className="divide-y">
                {members.map((row) => (
                  <li key={row.theme_id}>
                    <button type="button" className="flex w-full flex-wrap items-start gap-2 px-2 py-2 text-left hover:bg-muted/40 focus-visible:outline focus-visible:outline-primary"
                      onClick={(event) => {
                        rowFocus.current = event.currentTarget
                        update({ ri_theme: row.theme_id, ri_compare: null }, 'push')
                      }}
                      data-research-focus={'theme-' + row.theme_id} data-testid={'theme-row-' + row.theme_id}
                    >
                      <span className="min-w-40 flex-1">
                        <span className="block text-sm font-medium">{row.name}</span>
                        <span className="block text-xs text-muted-foreground">{row.category} · {row.status}</span>
                        <span className="mt-1 flex flex-wrap gap-1">
                          {row.keywords.slice(0, 3).map((keyword, index) => <span key={index} className="inline-flex items-center gap-1 rounded bg-muted px-1 text-xs text-muted-foreground">
                            <Tag className="h-2.5 w-2.5" aria-hidden="true" />{keyword}
                          </span>)}
                        </span>
                      </span>
                      <Badge variant="outline" title="库内重要性">{row.tier}</Badge>
                      {row.grade && <Badge variant="secondary">行情等级 {row.grade}</Badge>}
                      <span className="min-w-32 font-mono text-xs text-muted-foreground" title="综合强度为可负的截面标准分">
                        强度 {row.intensity_date ? fmtIntensity(row.intensity) + ' @ ' + row.intensity_date : '未计算'}
                      </span>
                    </button>
                  </li>
                ))}
              </ul>
            </section>
          ))}
        </CardContent>
      </Card>

      <Sheet open={selected !== null} onClose={closeDetail} title={'题材详情' + (selected ? ' · ' + (selectedName ?? selected) : '')}
        className="w-[min(48rem,100vw)] max-w-full max-h-dvh"
        footer={<div className="flex flex-wrap justify-end gap-2">
          <Button size="sm" variant="ghost" onClick={() => setReload((value) => value + 1)}>刷新详情</Button>
          {actualDetailDate && onNavigate && <Button size="sm" variant="outline" data-research-focus="theme-find-collection"
            onClick={() => onNavigate('intelCollection', {
              ri_date: actualDetailDate, ri_scope: 'downstream', ri_task: 'mynautilustrader_intel_intensity', ri_source: 'themes',
            })}>定位采集日期</Button>}
        </div>}>
        {selected && <div data-testid="theme-detail-drawer" className="space-y-3">
          {!detailRead && <p role="status" className="text-xs text-muted-foreground">加载中…</p>}
          {detailFailed && <p role="alert">{detail ? '题材详情更新失败，显示上次读取资料。' : '题材详情不可用，请刷新重试。'}</p>}
          {detail && <ThemeDetailContent key={selected} detail={detail} themeId={selected} tab={tab}
            requestedDate={date} comparison={comparison} readAt={latestDetail?.readAt ?? null}
            onTab={(next) => update({ ri_tab: next })}
            onDate={(next) => update({ ri_date: next }, 'push')}
            onCompare={(next) => update({ ri_compare: next }, 'push')}
            onRelated={(id) => update({ ri_theme: id, ri_compare: null }, 'push')}
            sourceView={query.get('ri_source')}
          />}
        </div>}
      </Sheet>
    </div>
  )
}
