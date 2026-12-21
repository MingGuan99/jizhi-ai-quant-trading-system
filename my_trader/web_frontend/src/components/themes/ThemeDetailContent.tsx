import { useState } from 'react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { safeSetLs } from '@/lib/safeLs'
import { ThemeIntensity } from './ThemeIntensity'
import { ThemeMembers } from './ThemeMembers'
import type { ThemeDetail } from './themesApi'
import { isDetailTab, tabStorageKey, themeReadTime, type DetailTab } from './themeFormat'

function CurrentLinks({ themeId, detail, onRelated }: { themeId: string; detail: ThemeDetail; onRelated: (id: string) => void }) {
  const [query, setQuery] = useState('')
  const term = query.trim().toLocaleLowerCase()
  const relations = detail.relations.filter((row) => [row.left_theme, row.right_theme, row.kind, row.note ?? '']
    .some((value) => value.toLocaleLowerCase().includes(term)))
  return <div className="space-y-3 text-xs">
    <p className="text-muted-foreground">当前资料</p>
    <section className="space-y-2">
      <h3 className="font-medium">别名</h3>
      {detail.unavailable_blocks.includes('aliases') ? <p role="alert">别名块不可用。</p>
        : detail.aliases.length === 0 ? <p>暂无别名。</p>
          : <ul className="divide-y">{detail.aliases.map((alias) => <li key={alias.alias} className="flex flex-wrap gap-2 py-1.5">
            <span>{alias.alias}</span><span className="text-muted-foreground">{alias.source}</span>
            <Badge variant="outline">{alias.exact ? '严格同义' : '部分相关'}</Badge>
          </li>)}</ul>}
    </section>
    <section className="space-y-2">
      <h3 className="font-medium">关联题材</h3>
      {detail.unavailable_blocks.includes('relations') ? <p role="alert">关系块不可用。</p> : detail.relations.length === 0 ? <p>暂无关系。</p> : <>
        <Input type="search" placeholder="题材 ID、类型或说明" aria-label="搜索关系" value={query} onChange={(event) => setQuery(event.target.value)} />
        {relations.length === 0 ? <p>没有匹配的关系。</p> : <ul className="divide-y">{relations.map((row) => {
          const other = row.left_theme === themeId ? row.right_theme : row.left_theme
          return <li key={JSON.stringify([row.left_theme, row.right_theme, row.kind])} className="flex flex-wrap items-center gap-2 py-2">
            <span className="font-mono">{row.left_theme} → {row.right_theme}</span>
            <Badge variant="outline">{row.kind}</Badge>
            {row.weight !== undefined && <span>权重 {row.weight}</span>}
            {row.note && <span>{row.note}</span>}
            {row.neighbor_status === null && <span>关联题材缺失</span>}
            {row.neighbor_status === 'archived' && <span>关联题材已归档</span>}
            <Button size="sm" variant="outline" onClick={() => onRelated(other)}
              data-research-focus={['theme-relation', row.left_theme, row.kind, row.right_theme].join(':')} aria-label={'查看关联题材 ' + other}>查看关联题材</Button>
          </li>
        })}</ul>}
      </>}
    </section>
  </div>
}

export function ThemeDetailContent({
  detail, themeId, tab, requestedDate, comparison, readAt, sourceView, onTab, onDate, onCompare, onRelated,
}: {
  detail: ThemeDetail
  themeId: string
  tab: DetailTab
  requestedDate: string | null
  comparison: string
  readAt: number | null
  sourceView: string | null
  onTab: (tab: DetailTab) => void
  onDate: (date: string | null) => void
  onCompare: (date: string | null) => void
  onRelated: (id: string) => void
}) {
  const { theme, read_state: state } = detail
  const loadedDate = requestedDate
    ? detail.intensity_series.find((row) => row.date === requestedDate)?.date
    : detail.intensity_series.at(-1)?.date
  return <div className="space-y-3">
    <div className="flex flex-wrap gap-x-3 text-xs text-muted-foreground">
      <span className="font-mono">{themeId}</span>
      <span>所查日期 {requestedDate ?? '最新截面'}</span>
      <span>实际数据日期 {loadedDate ?? '—'}</span>
      {readAt && <span>最近读取 {themeReadTime(readAt)}</span>}
      {sourceView === 'marketState' && <span>来自市场自适应</span>}
    </div>
    {state === 'not_found' && <p>题材不存在。当前库中没有此 ID。</p>}
    {state === 'missing_store' && <p>题材库文件缺失。</p>}
    {state === 'unavailable' && <p role="alert">题材详情不可用。</p>}
    {state === 'unknown' && <p>未返回题材，库状态待核。</p>}
    {state === 'partial' && <p role="status" className="text-xs">部分可读。已载入 {detail.members.length} 条成分、{detail.intensity_series.length} 个截面、{detail.relations.length} 条关系、{detail.aliases.length} 个别名。</p>}
    {!theme && state === 'partial' && <p className="text-xs">题材概览不可用。</p>}
    {theme && <section className="space-y-2 rounded border p-3 text-xs">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="text-sm font-medium">{theme.name}</h3>
        <Badge variant="outline">层级 {theme.tier}</Badge>
        <Badge variant="secondary">治理状态 {theme.status}</Badge>
        <span>{theme.category} · 版本 {theme.version}</span>
      </div>
      {theme.description && <p className="whitespace-pre-wrap">{theme.description}</p>}
      {theme.keywords.length > 0 && <p className="text-muted-foreground">关键词 {theme.keywords.join(' · ')}</p>}
      {theme.status_since && <p className="text-muted-foreground">状态自 {theme.status_since}{theme.status_reason && ' · ' + theme.status_reason}</p>}
    </section>}
    {(theme || state === 'partial') && <Tabs value={tab} onValueChange={(next) => { if (isDetailTab(next)) onTab(next) }}>
      <div className="flex flex-wrap justify-between gap-2">
        <TabsList aria-label="题材详情分类">
          <TabsTrigger value="intensity">强度</TabsTrigger>
          <TabsTrigger value="members">成分与证据</TabsTrigger>
          <TabsTrigger value="relations">别名与关联</TabsTrigger>
        </TabsList>
        <Button size="sm" variant="ghost" onClick={() => safeSetLs(tabStorageKey, tab)}>设为默认标签</Button>
      </div>
      <TabsContent value="intensity">
        <ThemeIntensity rows={detail.intensity_series} date={requestedDate} comparison={comparison}
          unavailable={detail.unavailable_blocks.includes('intensity_series')} onDate={onDate} onCompare={onCompare} />
      </TabsContent>
      <TabsContent value="members">
        <ThemeMembers members={detail.members} unavailable={detail.unavailable_blocks.includes('members')} />
      </TabsContent>
      <TabsContent value="relations">
        <CurrentLinks themeId={themeId} detail={detail} onRelated={onRelated} />
      </TabsContent>
    </Tabs>}
  </div>
}
