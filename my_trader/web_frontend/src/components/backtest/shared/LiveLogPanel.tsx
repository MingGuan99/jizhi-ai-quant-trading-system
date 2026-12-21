import { useState, useRef, useEffect, useMemo } from 'react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Search, Filter, X } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import { CHART_COLORS } from '@/lib/chart-theme'
import { useBacktestDataStore, selectBacktestLogs } from '@/stores/backtestDataStore'

interface LiveLogPanelProps {
  jobId: string | undefined
}

/** jobId 为空时的稳定空选择器（返回常量空数组，避免 getSnapshot 缓存告警） */
const EMPTY_LOGS: never[] = []
const SELECT_NO_LOGS = (): never[] => EMPTY_LOGS

const LEVEL_COLORS: Record<string, string> = {
  debug: 'bg-muted text-muted-foreground',
  info: 'bg-blue-100 text-blue-700',
  warn: 'bg-amber-100 text-amber-700',
  error: 'bg-destructive/10 text-destructive',
}

function formatTime(timestamp: number): string {
  const date = new Date(timestamp)
  return date.toLocaleTimeString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false })
}

export function LiveLogPanel({ jobId }: LiveLogPanelProps) {
  const logs = useBacktestDataStore(jobId ? selectBacktestLogs(jobId) : SELECT_NO_LOGS)
  const [searchTerm, setSearchTerm] = useState('')
  const [filterLevel, setFilterLevel] = useState<string>('all')
  const scrollRef = useRef<HTMLDivElement>(null)
  const [autoScroll, setAutoScroll] = useState(true)

  useEffect(() => {
    if (autoScroll && scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight
    }
  }, [logs, autoScroll])

  // I1-007 (2026-08-17 盲核): 过滤结果 memoize —— 旧实现每渲染全量重算
  // （日志到达/击键/滚动均触发），5000 行上限下高频日志明显卡顿。
  // 全量 DOM 渲染与 append O(n) 拷贝的虚拟化改造留 backlog（低频通道，收益小）。
  const filteredLogs = useMemo(() => {
    const term = searchTerm.trim().toLowerCase()
    return logs.filter((log) => {
      if (filterLevel !== 'all' && log.level !== filterLevel) return false
      if (term && !log.message.toLowerCase().includes(term)) return false
      return true
    })
  }, [logs, searchTerm, filterLevel])

  return (
    <div className="h-full flex flex-col">
      <div className="flex items-center gap-2 px-3 py-2 border-b">
        <div className="flex-1 relative">
          <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-4 w-4 text-muted-foreground" />
          <Input
            placeholder="搜索日志..."
            value={searchTerm}
            onChange={(e) => setSearchTerm(e.target.value)}
            className="pl-8 text-sm h-8"
          />
        </div>
        <div className="flex items-center gap-1">
          <Filter className="h-4 w-4 text-muted-foreground mr-1" />
          {(['all', 'debug', 'info', 'warn', 'error'] as const).map((level) => (
            <button
              key={level}
              type="button"
              onClick={() => setFilterLevel(level)}
              className={cn(
                'px-2 py-1 text-xs rounded transition-colors',
                filterLevel === level
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-muted text-muted-foreground hover:bg-muted/80',
              )}
            >
              {level === 'all' ? '全部' : level}
            </button>
          ))}
        </div>
        {searchTerm && (
          <button
            type="button"
            onClick={() => setSearchTerm('')}
            className="p-1 hover:bg-muted rounded"
          >
            <X className="h-4 w-4" />
          </button>
        )}
      </div>

      <div className="flex items-center justify-between px-3 py-1 border-b bg-muted/30">
        <span className="text-xs text-muted-foreground">
          {filteredLogs.length} 条日志
          {logs.length !== filteredLogs.length && (
            <span className="ml-2">（共 {logs.length} 条）</span>
          )}
        </span>
        <button
          type="button"
          onClick={() => setAutoScroll(!autoScroll)}
          className={cn(
            'px-2 py-0.5 text-xs rounded transition-colors',
            autoScroll
              ? 'bg-primary text-primary-foreground'
              : 'bg-muted text-muted-foreground',
          )}
        >
          {autoScroll ? '自动滚动' : '手动滚动'}
        </button>
      </div>

      <ScrollArea className="flex-1" ref={scrollRef}>
        <div className="p-2 space-y-1">
          {filteredLogs.length === 0 ? (
            <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
              {logs.length === 0 ? '暂无日志' : '没有匹配的日志'}
            </div>
          ) : (
            filteredLogs.map((log, idx) => (
              <div
                key={idx}
                className="rounded px-2 py-1 text-xs border-l-2 border-l-transparent hover:bg-muted/40"
                style={{ borderLeftColor: log.level === 'error' ? CHART_COLORS.sell : log.level === 'warn' ? CHART_COLORS.accent : 'transparent' }}
              >
                <div className="flex items-start gap-2">
                  <span className="text-muted-foreground shrink-0">{formatTime(log.timestamp)}</span>
                  <Badge variant="outline" className={`${LEVEL_COLORS[log.level]} text-[var(--bt-font-xs)] px-1.5 py-0 shrink-0`}>
                    {log.level}
                  </Badge>
                  <span className="break-all">{log.message}</span>
                </div>
              </div>
            ))
          )}
        </div>
      </ScrollArea>
    </div>
  )
}