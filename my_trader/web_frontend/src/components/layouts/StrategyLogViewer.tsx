import { useEffect, useRef, useState } from 'react'
import { FileText, Search, ArrowDown } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { ScrollArea } from '@/components/ui/scroll-area'
import { cn } from '@/lib/utils'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'

interface LogEntry {
  timestamp: string
  level: string
  strategy_id: string
  message: string
}

interface Props {
  strategyId: string
  strategyName: string
}

const LEVELS = ['ALL', 'ERROR', 'WARNING', 'INFO', 'DEBUG'] as const

export function StrategyLogViewer({ strategyId, strategyName }: Props) {
  const [logs, setLogs] = useState<LogEntry[]>([])
  const [loading, setLoading] = useState(true)
  const [skippedCount, setSkippedCount] = useState(0)
  const [levelFilter, setLevelFilter] = useState<typeof LEVELS[number]>('ALL')
  const [search, setSearch] = useState('')
  const [autoScroll, setAutoScroll] = useState(true)
  const bottomRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    let active = true
    // K2-105: 每轮请求独立 AbortController (下一轮启动前 abort 上一轮) +
    // 序号守卫 (seq): 后发先至时旧响应不覆盖新响应。
    let seq = 0
    let currentController: AbortController | null = null
    async function fetchLogs() {
      const mySeq = ++seq
      if (currentController) currentController.abort()
      const controller = new AbortController()
      currentController = controller
      try {
        const res = await fetch(apiUrl(`/api/strategies/${encodeURIComponent(strategyId)}/logs?limit=200`), { credentials: 'include', headers: await authHeaders(), signal: controller.signal })
        if (!active || mySeq !== seq) { return }
        // R40-02：session 过期需立刻踢登
        if (await handleAuthError(res)) { setLoading(false); return }
        if (!res.ok) {
          setLoading(false)
          if (res.status !== 404) toast.error(`加载策略日志失败 (HTTP ${res.status})`)
          return
        }
        const json = await res.json()
        const logsField = !Array.isArray(json) && json && typeof json === 'object' && 'logs' in json
          ? (json as { logs?: unknown }).logs
          : undefined
        const rawLogs: unknown[] = Array.isArray(json) ? json : Array.isArray(logsField) ? logsField : []
        // K2-104: 字符串解析分支与后端恒空 stub 未对齐 —— 防御: 非字符串 /
        // 结构不完整的行跳过并计数, 不产垃圾行。
        let skipped = 0
        const parsed: LogEntry[] = []
        for (const line of rawLogs) {
          if (typeof line !== 'string') { skipped += 1; continue }
          const parts = line.split(' | ')
          if (parts.length < 3 || !parts[0].trim() || !parts.slice(2).join(' | ').trim()) { skipped += 1; continue }
          parsed.push({
            timestamp: parts[0].trim(),
            level: parts[1].trim() || 'INFO',
            strategy_id: strategyId,
            message: parts.slice(2).join(' | ').trim(),
          })
        }
        if (active && mySeq === seq) { setLogs(parsed); setSkippedCount(skipped) }
      } catch (err) {
        if (err instanceof DOMException && err.name === 'AbortError') return
        if (active && mySeq === seq) toast.error('加载策略日志失败')
      }
      finally { if (active && mySeq === seq) setLoading(false) }
    }
    fetchLogs()
    const id = setInterval(fetchLogs, 5000)
    return () => { active = false; currentController?.abort(); clearInterval(id) }
  }, [strategyId])

  // K2-012: autoScroll 只滚面板自己的内容容器 (viewport.scrollTop),
  // 不用 scrollIntoView —— 后者会滚动所有可滚动祖先, 每 5s 劫持整个工作区。
  useEffect(() => {
    if (!autoScroll) return
    const bottom = bottomRef.current
    if (!bottom) return
    const viewport = bottom.closest<HTMLElement>('[data-radix-scroll-area-viewport]') ?? bottom.parentElement
    if (viewport) viewport.scrollTop = viewport.scrollHeight
  }, [logs, autoScroll])

  const filtered = logs.filter((l) => {
    if (levelFilter !== 'ALL' && l.level !== levelFilter) return false
    if (search) {
      const q = search.toLowerCase()
      return l.message.toLowerCase().includes(q) || l.timestamp.toLowerCase().includes(q)
    }
    return true
  })

  const errorCount = logs.filter((l) => l.level === 'ERROR').length
  const warnCount = logs.filter((l) => l.level === 'WARNING').length

  return (
    <div className="flex flex-col">
      <div className="flex items-center gap-2 border-b bg-muted/50 px-3 py-1">
        <FileText className="h-3.5 w-3.5 text-primary" />
        <span className="text-[11px] font-semibold">{strategyName} 日志</span>
        <span className="text-[10px] text-muted-foreground">({filtered.length}/{logs.length})</span>
        {skippedCount > 0 && (
          <span className="text-[9px] text-amber-500">{skippedCount} 行无法解析</span>
        )}
        {errorCount > 0 && (
          <span className="rounded bg-destructive/10 px-1 py-0.5 text-[9px] font-semibold text-destructive">
            {errorCount} 错误
          </span>
        )}
        {warnCount > 0 && (
          <span className="rounded bg-amber-500/10 px-1 py-0.5 text-[9px] font-semibold text-amber-500">
            {warnCount} 警告
          </span>
        )}
        <div className="ml-auto flex items-center gap-1">
          <div className="flex gap-0.5">
            {LEVELS.map((lv) => (
              <button
                key={lv}
                type="button"
                onClick={() => setLevelFilter(lv)}
                className={cn(
                  'rounded px-1 py-0.5 text-[9px]',
                  levelFilter === lv ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
                )}
              >
                {lv}
              </button>
            ))}
          </div>
          <div className="relative">
            <Search className="absolute left-1.5 top-1/2 h-2.5 w-2.5 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="搜索日志"
              className="h-5 w-28 pl-5 text-[9px]"
              aria-label="搜索策略日志"
            />
          </div>
          <Button
            variant="ghost"
            size="sm"
            className={cn('h-5 w-5 p-0', autoScroll && 'text-primary')}
            onClick={() => setAutoScroll(!autoScroll)}
            title={autoScroll ? '关闭自动滚动' : '开启自动滚动'}
            aria-label={autoScroll ? '关闭日志自动滚动' : '开启日志自动滚动'}
            aria-pressed={autoScroll}
          >
            <ArrowDown className="h-3 w-3" />
          </Button>
        </div>
      </div>
      <ScrollArea className="max-h-56">
        <div>
          {loading ? (
            <div className="p-2 text-[10px] text-muted-foreground">加载日志…</div>
          ) : filtered.length === 0 ? (
            <div className="p-2 text-[10px] text-muted-foreground">
              {logs.length === 0 ? '暂无日志' : '无匹配日志'}
            </div>
          ) : (
            filtered.map((l, i) => (
              <div
                key={`${l.timestamp}-${l.level}-${l.message.slice(0, 20)}-${i}`}
                className={cn(
                  'flex gap-2 border-b border-border/30 px-3 py-0.5 font-mono text-[10px]',
                  l.level === 'ERROR' ? 'bg-destructive/5' : l.level === 'WARNING' ? 'bg-amber-500/5' : '',
                )}
              >
                <span className="shrink-0 text-muted-foreground">{l.timestamp}</span>
                <span className={cn(
                  'w-14 shrink-0 font-semibold',
                  l.level === 'ERROR' ? 'text-destructive' : l.level === 'WARNING' ? 'text-amber-500' : l.level === 'INFO' ? 'text-primary' : 'text-muted-foreground',
                )}>
                  {l.level}
                </span>
                <span className="min-w-0 flex-1 break-all">{l.message}</span>
              </div>
            ))
          )}
          <div ref={bottomRef} />
        </div>
      </ScrollArea>
    </div>
  )
}
