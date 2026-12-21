import { useEffect, useState, useCallback, useMemo, useRef } from 'react'
import {
  Newspaper, RefreshCw, ExternalLink, Filter, Search, Check, Eye,
  FileText, TrendingUp, Users,
} from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { Badge } from '@/components/ui/badge'
import { Select } from '@/components/ui/select'
import { fetchWithAuth } from '@/lib/auth'
import { normalizeTimestamp } from '@/lib/format'
import { toast } from 'sonner'
import { cn, devNoop, safeHref } from '@/lib/utils'
import { consumeNewsTab, NEWS_TAB_EVENT, type NewsTab } from '@/lib/navIntent'

type NewsCategory = 'news' | 'announcement' | 'calendar' | 'research_report' | 'dragon_tiger' | 'institutional_survey'
type TabValue = NewsTab

interface NewsItem {
  id: string
  title: string
  source: string
  url?: string
  ts: number
  category: NewsCategory
  symbols?: string[]
  importance?: 1 | 2 | 3
  summary?: string
  content?: string
  rating?: string
  stock_name?: string
  stock_code?: string
  org_name?: string
  net_buy?: string | number
  total_buy?: string | number
  total_sell?: string | number
  change_pct?: string | number
  reason?: string
  org_count?: number
}

interface NewsResponse {
  items: NewsItem[]
  source_count?: number
  error?: string
}

const CATEGORY_LABEL: Record<NewsCategory, string> = {
  news: '资讯',
  announcement: '公告',
  calendar: '日历',
  research_report: '研报',
  dragon_tiger: '龙虎榜',
  institutional_survey: '机构调研',
}

function sortByImportanceAndTime(items: NewsItem[]): NewsItem[] {
  return [...items].sort((a, b) => {
    const ia = a.importance ?? 1
    const ib = b.importance ?? 1
    if (ia !== ib) return ib - ia
    return b.ts - a.ts
  })
}

function ImportanceBadge({ level }: { level?: 1 | 2 | 3 }) {
  if (!level) return null
  const cls =
    level === 3 ? 'bg-destructive/15 text-destructive'
    : level === 2 ? 'bg-amber-500/15 text-amber-500'
    : 'bg-muted text-muted-foreground'
  return <span className={`rounded px-1 text-xs ${cls}`}>{level === 3 ? '高' : level === 2 ? '中' : '低'}</span>
}

// 已读状态管理（localStorage 持久化）
function loadReadIds(): Set<string> {
  try {
    const raw = localStorage.getItem('hx-news-read-ids')
    if (raw) {
      const arr = JSON.parse(raw) as string[]
      return new Set(arr.slice(-5000))
    }
  } catch { devNoop('NewsView:loadReadIds') }
  return new Set()
}

function saveReadIds(ids: Set<string>) {
  try {
    const arr = Array.from(ids).slice(-5000)
    localStorage.setItem('hx-news-read-ids', JSON.stringify(arr))
  } catch { devNoop('NewsView:saveReadIds') }
}

export function NewsView() {
  // ── 基础资讯（RSS） ──
  const [newsItems, setNewsItems] = useState<NewsItem[]>([])
  const [newsLoading, setNewsLoading] = useState(true)
  const [newsIssue, setNewsIssue] = useState<string | null>(null)
  // ── 研报 ──
  const [reportItems, setReportItems] = useState<NewsItem[]>([])
  const [reportLoading, setReportLoading] = useState(false)
  // ── 龙虎榜 ──
  const [dtItems, setDtItems] = useState<NewsItem[]>([])
  const [dtLoading, setDtLoading] = useState(false)
  // ── 机构调研 ──
  const [surveyItems, setSurveyItems] = useState<NewsItem[]>([])
  const [surveyLoading, setSurveyLoading] = useState(false)

  const [tab, setTab] = useState<TabValue>(() => consumeNewsTab('all'))
  useEffect(() => {
    const onTab = (e: Event) => {
      const next = (e as CustomEvent<{ tab?: NewsTab }>).detail?.tab
      if (next) {
        setTab(next)
        consumeNewsTab(next)
      }
    }
    window.addEventListener(NEWS_TAB_EVENT, onTab)
    return () => window.removeEventListener(NEWS_TAB_EVENT, onTab)
  }, [])
  const [expandedId, setExpandedId] = useState<string | null>(null)
  const [readIds, setReadIds] = useState<Set<string>>(loadReadIds)
  const [keyword, setKeyword] = useState('')
  const [sourceFilter, setSourceFilter] = useState<string>('all')
  const [showFilters, setShowFilters] = useState(false)

  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  // ── 基础资讯刷新 ──
  const refreshNews = useCallback(async () => {
    setNewsLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<NewsResponse>('/api/news')
      if (!ok || !data) {
        if (mountedRef.current) { setNewsItems([]); setNewsIssue('新闻加载失败，请确认登录和网络连接后重试。') }
        return
      }
      if (mountedRef.current) {
        setNewsItems(data.items || [])
        setNewsIssue(data.error ? '新闻源暂时不可用，当前内容可能为缓存。' : data.source_count === 0 ? '尚未配置财经新闻源，请在资讯服务配置中添加新闻来源。' : null)
      }
    } catch (e) {
      if (mountedRef.current) setNewsIssue('新闻加载失败，请稍后刷新重试。')
      toast.error(`加载资讯失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (mountedRef.current) setNewsLoading(false)
    }
  }, [])

  // ── 研报刷新 ──
  const refreshReports = useCallback(async () => {
    setReportLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<NewsResponse>('/api/deep_research/reports')
      if (!ok || !data) {
        if (mountedRef.current) setReportItems([])
        return
      }
      if (mountedRef.current) setReportItems(data.items || [])
    } catch (e) {
      toast.error(`加载研报失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (mountedRef.current) setReportLoading(false)
    }
  }, [])

  // ── 龙虎榜刷新 ──
  const refreshDragonTiger = useCallback(async () => {
    setDtLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<NewsResponse>('/api/deep_research/dragon_tiger')
      if (!ok || !data) {
        if (mountedRef.current) setDtItems([])
        return
      }
      if (mountedRef.current) setDtItems(data.items || [])
    } catch (e) {
      toast.error(`加载龙虎榜失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (mountedRef.current) setDtLoading(false)
    }
  }, [])

  // ── 机构调研刷新 ──
  const refreshSurvey = useCallback(async () => {
    setSurveyLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<NewsResponse>('/api/deep_research/institutional')
      if (!ok || !data) {
        if (mountedRef.current) setSurveyItems([])
        return
      }
      if (mountedRef.current) setSurveyItems(data.items || [])
    } catch (e) {
      toast.error(`加载机构调研失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (mountedRef.current) setSurveyLoading(false)
    }
  }, [])

  const refreshAll = useCallback(() => {
    void refreshNews()
    void refreshReports()
    void refreshDragonTiger()
    void refreshSurvey()
  }, [refreshNews, refreshReports, refreshDragonTiger, refreshSurvey])

  // ── 初始加载 + 定时刷新 ──
  useEffect(() => {
    // 初始拉取 + 120s 轮询 — 内部 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    refreshAll()
    const t = setInterval(refreshAll, 120_000)
    return () => clearInterval(t)
  }, [refreshAll])

  // ── 全部条目（合并并排序） ──
  const allItems = useMemo(() => {
    const merged = [...newsItems, ...reportItems, ...dtItems, ...surveyItems]
    // 去重（按 id）
    const seen = new Set<string>()
    const deduped: NewsItem[] = []
    for (const it of merged) {
      if (seen.has(it.id)) continue
      seen.add(it.id)
      deduped.push(it)
    }
    return sortByImportanceAndTime(deduped)
  }, [newsItems, reportItems, dtItems, surveyItems])

  // ── 按 tab 获取源数据 ──
  const baseItems = useMemo(() => {
    switch (tab) {
      case 'research_report': return reportItems
      case 'dragon_tiger': return dtItems
      case 'institutional_survey': return surveyItems
      case 'all': return allItems
      // PR-2 D (2026-08): 公告/日历 Tab 此前落入 default 直接展全量资讯 (G 走查发现
      // "未实际过滤"). 改为按 category 字段过滤 /api/news 返回的条目;
      // 后端暂无独立 announcement/calendar 端点, deep_research 三端点
      // (reports/dragon_tiger/institutional) 已各自成 Tab.
      case 'announcement': return newsItems.filter((i) => i.category === 'announcement')
      case 'calendar': return newsItems.filter((i) => i.category === 'calendar')
      // 资讯 Tab 同样需按 category=news 过滤 —— /api/news 返回的条目含公告/日历等
      // 其他 category, 落入 default 直接展全量会让「资讯」tab 与「全部」内容重复。
      case 'news': return newsItems.filter((i) => i.category === 'news')
      default: return newsItems
    }
  }, [tab, allItems, newsItems, reportItems, dtItems, surveyItems])

  // ── 可用来源列表 ──
  const sources = useMemo(() => {
    const set = new Set<string>()
    for (const it of baseItems) {
      if (it.source) set.add(it.source)
    }
    return Array.from(set).sort()
  }, [baseItems])

  // ── 过滤逻辑 ──
  const filtered = useMemo(() => {
    let result = baseItems

    if (sourceFilter !== 'all') {
      result = result.filter((i) => i.source === sourceFilter)
    }

    const q = keyword.trim().toLowerCase()
    if (q) {
      result = result.filter(
        (i) =>
          i.title.toLowerCase().includes(q) ||
          (i.summary && i.summary.toLowerCase().includes(q)) ||
          (i.content && i.content.toLowerCase().includes(q)) ||
          (i.symbols && i.symbols.some((s) => s.toLowerCase().includes(q))),
      )
    }

    return result
  }, [baseItems, sourceFilter, keyword])

  // ── 各 tab 未读数（仅展示该 tab 下数据源的未读数） ──
  const newsUnread = useMemo(() => newsItems.filter((i) => !readIds.has(i.id)).length, [newsItems, readIds])
  const reportUnread = useMemo(() => reportItems.filter((i) => !readIds.has(i.id)).length, [reportItems, readIds])
  const dtUnread = useMemo(() => dtItems.filter((i) => !readIds.has(i.id)).length, [dtItems, readIds])
  const surveyUnread = useMemo(() => surveyItems.filter((i) => !readIds.has(i.id)).length, [surveyItems, readIds])
  const totalUnread = newsUnread + reportUnread + dtUnread + surveyUnread

  // ── 当前 tab 加载态 ──
  const currentLoading = useMemo(() => {
    switch (tab) {
      case 'research_report': return reportLoading
      case 'dragon_tiger': return dtLoading
      case 'institutional_survey': return surveyLoading
      case 'all': return newsLoading && reportLoading && dtLoading && surveyLoading
      default: return newsLoading
    }
  }, [tab, newsLoading, reportLoading, dtLoading, surveyLoading])

  const markAsRead = useCallback((id: string) => {
    setReadIds((prev) => {
      const next = new Set(prev)
      next.add(id)
      saveReadIds(next)
      return next
    })
  }, [])

  const markAllAsRead = useCallback(() => {
    setReadIds((prev) => {
      const next = new Set(prev)
      for (const it of allItems) {
        next.add(it.id)
      }
      saveReadIds(next)
      return next
    })
    toast.success('已全部标为已读')
  }, [allItems])

  const toggleExpand = useCallback(
    (id: string) => {
      if (expandedId === id) {
        setExpandedId(null)
      } else {
        setExpandedId(id)
        markAsRead(id)
      }
    },
    [expandedId, markAsRead],
  )

  // ── 渲染单条 item ──
  function renderItem(it: NewsItem) {
    const isRead = readIds.has(it.id)
    const isExpanded = expandedId === it.id

    return (
      <div
        key={it.id}
        className={cn(
          'px-3 py-2 hover:bg-muted/40 cursor-pointer transition-colors',
          !isRead && 'bg-primary/[0.03]',
          isExpanded && 'bg-muted/30',
        )}
        onClick={() => toggleExpand(it.id)}
        role="button"
        tabIndex={0}
        onKeyDown={(e) => {
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault()
            toggleExpand(it.id)
          }
        }}
      >
        {/* 标题行 */}
        <div className="flex items-center gap-2">
          {!isRead && (
            <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-primary" />
          )}
          <Badge variant="outline" className="text-xs shrink-0">
            {CATEGORY_LABEL[it.category]}
          </Badge>
          {it.rating && (
            <Badge variant="outline" className="text-xs shrink-0 border-amber-500/30 text-amber-500">
              {it.rating}
            </Badge>
          )}
          <ImportanceBadge level={it.importance} />
          <span
            className={cn(
              'text-sm flex-1 min-w-0 truncate',
              isRead ? 'text-muted-foreground' : 'font-semibold',
            )}
          >
            {it.title}
          </span>
          {(() => {
            // R37-01：news URL 来自上游 RSS，可能含 javascript:/data: 等危险 scheme。
            // 在渲染前做 scheme 白名单校验，避免 reflected XSS（即便 backend 已过滤，前端也加一道深度防御）。
            const href = safeHref(it.url)
            if (!href) return null
            return (
              <a
                href={href}
                target="_blank"
                // R28-02：rel 同时声明 noopener+noreferrer，深度防御反向 tabnabbing
                // （现代浏览器对 target=_blank 默认 noopener，但旧版与某些 webview 不一定）
                rel="noopener noreferrer"
                onClick={(e) => e.stopPropagation()}
                className="shrink-0 text-muted-foreground hover:text-foreground"
                aria-label="在新窗口打开外部链接"
              >
                <ExternalLink className="h-3 w-3" />
              </a>
            )
          })()}
        </div>

        {/* 摘要 */}
        {it.summary && !isExpanded && (
          <div className="mt-0.5 line-clamp-2 text-[10px] text-muted-foreground pl-6">
            {it.summary}
          </div>
        )}

        {/* 元信息 */}
        <div className="mt-0.5 flex items-center gap-2 text-[10px] text-muted-foreground pl-6">
          <Eye className="h-2.5 w-2.5" />
          <span>{it.source}</span>
          {it.org_name && <><span>·</span><span>{it.org_name}</span></>}
          <span>·</span>
          <span className="font-mono">
            {new Date(normalizeTimestamp(it.ts)).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}
          </span>
          {it.symbols && it.symbols.length > 0 && (
            <>
              <span>·</span>
              <span className="font-mono">{it.symbols.join(', ')}</span>
            </>
          )}
        </div>

        {/* 展开内容 */}
        {isExpanded && (it.content || it.summary) && (
          <div className="mt-2 rounded border border-border/50 bg-muted/20 p-2 text-sm leading-relaxed">
            {it.content || it.summary}
          </div>
        )}
      </div>
    )
  }

  // ── 空态提示 ──
  let emptyHint = '资讯源由后端 /api/news 提供，可在 web_monitor 配置 RSS / 财经接口'
  if (tab === 'research_report') emptyHint = '研报数据来自东方财富免费公开接口，首次加载可能需要 3-5 秒'
  else if (tab === 'dragon_tiger') emptyHint = '龙虎榜数据来自东方财富免费公开接口，仅交易日 15:00 后有数据'
  else if (tab === 'institutional_survey') emptyHint = '机构调研数据来自东方财富免费公开接口'
  else if (tab === 'announcement') emptyHint = '公告条目由 /api/news 中 category=announcement 的资讯提供'
  else if (tab === 'calendar') emptyHint = '日历条目由 /api/news 中 category=calendar 的资讯提供'

  return (
    <div className="flex h-full flex-col overflow-hidden">
      {/* 顶栏 */}
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Newspaper className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">资讯中心</span>
        <span className="ml-1 font-mono text-[10px] text-muted-foreground">
          {allItems.length} 条
        </span>
        {totalUnread > 0 && (
          <Badge variant="destructive" className="h-4 min-w-[18px] px-1 text-xs">
            {totalUnread}
          </Badge>
        )}
        <div className="ml-auto flex items-center gap-1">
          {totalUnread > 0 && (
            <Button
              variant="ghost"
              size="sm"
              className="h-6 px-2 text-xs"
              onClick={markAllAsRead}
            >
              <Check className="mr-1 h-3 w-3" />
              全部已读
            </Button>
          )}
          <Button
            variant="ghost"
            size="sm"
            className={cn('h-6 px-2 text-xs', showFilters && 'text-primary')}
            onClick={() => setShowFilters(!showFilters)}
          >
            <Filter className="mr-1 h-3 w-3" />
            筛选
          </Button>
          <Button
            variant="outline"
            size="sm"
            className="h-6 px-2 text-xs"
            onClick={refreshAll}
            disabled={currentLoading}
          >
            <RefreshCw className={`mr-1 h-3 w-3 ${currentLoading ? 'animate-spin' : ''}`} />
            刷新
          </Button>
          {/* [Phase 3 PR-G] 嵌入 AskAI — 把资讯/研报/龙虎榜流交给 AI 摘要 / 定位受影响标的 */}
                  </div>
      </div>

      {newsIssue && <p role="status" className="shrink-0 border-b px-6 py-3 text-sm text-amber-500">{newsIssue}</p>}
      {/* 筛选栏 */}
      {showFilters && (
        <div className="flex items-center gap-2 border-b bg-muted/30 px-3 py-1.5">
          <div className="relative flex-1">
            <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              placeholder="搜索标题/摘要/标的..."
              className="h-6 w-full pl-6 text-[10px]"
            />
          </div>
          {sources.length > 0 && (
            <Select
              value={sourceFilter}
              onChange={(e) => setSourceFilter(e.target.value)}
              options={[
                { value: 'all', label: '全部来源' },
                ...sources.map((s) => ({ value: s, label: s })),
              ]}
              className="w-28"
            />
          )}
        </div>
      )}

      {/* 分类标签 */}
      <Tabs value={tab} onValueChange={(v) => setTab(v as TabValue)} className="flex min-h-0 flex-1 flex-col">
        <TabsList className="h-8 justify-start rounded-none bg-muted/30 p-0">
          <TabsTrigger value="all" className="h-8 text-xs">全部</TabsTrigger>
          <TabsTrigger value="news" className="h-8 text-xs">资讯</TabsTrigger>
          <TabsTrigger value="announcement" className="h-8 text-xs">公告</TabsTrigger>
          <TabsTrigger value="calendar" className="h-8 text-xs">日历</TabsTrigger>
          <TabsTrigger value="dragon_tiger" className="h-8 text-xs gap-1">
            <TrendingUp className="h-3 w-3" />
            龙虎榜
            {dtUnread > 0 && (
              <span className="flex h-3.5 min-w-[14px] items-center justify-center rounded-full bg-destructive px-1 text-[8px] text-destructive-foreground">
                {dtUnread}
              </span>
            )}
          </TabsTrigger>
          <TabsTrigger value="research_report" className="h-8 text-xs gap-1">
            <FileText className="h-3 w-3" />
            研报
            {reportUnread > 0 && (
              <span className="flex h-3.5 min-w-[14px] items-center justify-center rounded-full bg-destructive px-1 text-[8px] text-destructive-foreground">
                {reportUnread}
              </span>
            )}
          </TabsTrigger>
          <TabsTrigger value="institutional_survey" className="h-8 text-xs gap-1">
            <Users className="h-3 w-3" />
            机构调研
            {surveyUnread > 0 && (
              <span className="flex h-3.5 min-w-[14px] items-center justify-center rounded-full bg-destructive px-1 text-[8px] text-destructive-foreground">
                {surveyUnread}
              </span>
            )}
          </TabsTrigger>
        </TabsList>

        <TabsContent value={tab} className="m-0 min-h-0 flex-1 overflow-hidden">
          <ScrollArea className="h-full">
            {filtered.length === 0 ? (
              <div className="flex h-32 flex-col items-center justify-center gap-1 text-xs text-muted-foreground">
                <Newspaper className="h-8 w-8 opacity-30" />
                <span>{currentLoading ? '加载中...' : '暂无数据'}</span>
                {!currentLoading && (
                  <span className="text-[10px]">{emptyHint}</span>
                )}
              </div>
            ) : (
              <div className="divide-y">
                {filtered.map((it) => renderItem(it))}
              </div>
            )}
          </ScrollArea>
        </TabsContent>
      </Tabs>
    </div>
  )
}
