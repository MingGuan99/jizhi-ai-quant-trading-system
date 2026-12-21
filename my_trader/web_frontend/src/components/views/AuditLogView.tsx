import { cstDateKey } from '@/lib/format'
import { useEffect, useState, useMemo, useCallback } from 'react'
import { Shield, Download, Search, RefreshCw } from 'lucide-react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { cn } from '@/lib/utils'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { useRetryFetch } from '@/hooks/useRetryFetch'
import { useResizableColumns } from '@/lib/useResizableColumns'
import { ColumnResizer } from '@/lib/resizable-columns'
import { useRowDensity } from '@/contexts/row-density.hooks'

// 时间 / 命令 / 参数 / 结果 / 错误
const AUDIT_COL_WIDTHS_KEY = 'hx-audit-col-widths-v1'
const DEFAULT_AUDIT_COL_WIDTHS: readonly number[] = [160, 160, 240, 60, 240]

interface ParsedLog {
  timestamp: string
  cmd: string
  args: string
  success: boolean
  error: string
  raw: string
}

function parseLogLine(line: string): ParsedLog | null {
  const parts = line.split(' | ')
  if (parts.length < 4) return null
  const timestamp = parts[0]?.trim() || ''
  const cmd = parts[1]?.trim() || ''
  // J-010: args 是后端 json.dumps 产物, 可能含 " | " 子串, 固定取第 3 段会错位;
  // 从第 3 段起累积到首个状态段 (OK/FAIL/TRUE/FALSE) 为止; 尾部仅真实 error 归错误列,
  // trace_id=/sig= 前缀段不算错误。
  const statusIdx = parts.findIndex(
    (p, i) => i >= 2 && ['OK', 'FAIL', 'TRUE', 'FALSE'].includes(p.trim().toUpperCase()),
  )
  const argsEnd = statusIdx >= 2 ? statusIdx : parts.length
  const args = parts.slice(2, argsEnd).join(' | ').trim()
  const status = statusIdx >= 2 ? (parts[statusIdx]?.trim()?.toUpperCase() ?? '') : ''
  const success = status === 'OK' || status === 'TRUE'
  const tail = statusIdx >= 2 ? parts.slice(statusIdx + 1) : []
  const error = tail
    .filter((p) => !p.trim().startsWith('trace_id=') && !p.trim().startsWith('sig='))
    .join(' | ')
    .trim()
  return { timestamp, cmd, args, success, error, raw: line }
}

export function AuditLogView() {
  const [filter, setFilter] = useState<'all' | 'success' | 'failed'>('all')
  const [query, setQuery] = useState('')
  const [cmdFilter, setCmdFilter] = useState<string>('all')

  const { gridTemplate: gridCols, startResize } = useResizableColumns(
    AUDIT_COL_WIDTHS_KEY,
    DEFAULT_AUDIT_COL_WIDTHS,
  )
  const { rowPaddingClass, headerPaddingClass } = useRowDensity()

  const fetchLogs = useCallback(async (signal: AbortSignal) => {
    const res = await fetch(apiUrl('/api/audit/logs?limit=500'), { credentials: 'include', headers: await authHeaders(), signal })
    // R40-02：session 过期需立刻踢登
    if (await handleAuthError(res)) throw new Error('session expired')
    if (!res.ok) throw new Error(`HTTP ${res.status}`)
    const data = await res.json()
    const lines: string[] = Array.isArray(data) ? data : (data?.logs || [])
    return lines.map(parseLogLine).filter((l): l is ParsedLog => l !== null)
  }, [])

  const { data: logs, loading, error: fetchError, retry } = useRetryFetch(fetchLogs)
  const allLogs = useMemo(() => logs ?? [], [logs])

  useEffect(() => {
    const id = setInterval(retry, 30000)
    return () => clearInterval(id)
  }, [retry])

  const cmdTypes = useMemo(() => {
    const cmds = new Set(allLogs.map((l) => l.cmd))
    return Array.from(cmds).sort()
  }, [allLogs])

  const filtered = useMemo(() => {
    let result = allLogs
    if (filter === 'success') result = result.filter((l) => l.success)
    else if (filter === 'failed') result = result.filter((l) => !l.success)
    if (cmdFilter !== 'all') result = result.filter((l) => l.cmd === cmdFilter)
    const q = query.trim().toLowerCase()
    if (q) {
      result = result.filter(
        (l) =>
          l.cmd.toLowerCase().includes(q) ||
          l.args.toLowerCase().includes(q) ||
          l.error.toLowerCase().includes(q) ||
          l.timestamp.toLowerCase().includes(q),
      )
    }
    return result
  }, [allLogs, filter, cmdFilter, query])

  function handleExport() {
    const text = allLogs.map((l) => l.raw).join('\n')
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = `audit-log-${cstDateKey(Date.now())}.log`
    document.body.appendChild(a)
    try { a.click() } finally { document.body.removeChild(a) }
    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Shield className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">审计日志 ({filtered.length})</span>
        <div className="flex gap-1 text-[11px]">
          {(['all', 'success', 'failed'] as const).map((f) => (
            <button
              key={f}
              type="button"
              onClick={() => setFilter(f)}
              aria-pressed={filter === f}
              className={cn(
                'rounded px-2 py-0.5',
                filter === f ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
              )}
            >
              {f === 'all' ? '全部' : f === 'success' ? '成功' : '失败'}
            </button>
          ))}
        </div>
        {cmdTypes.length > 0 && (
          <Select
            value={cmdFilter}
            onChange={(e) => setCmdFilter(e.target.value)}
            options={[
              { value: 'all', label: '全部命令' },
              ...cmdTypes.map((c) => ({ value: c, label: c })),
            ]}
            className="w-32"
          />
        )}
        <div className="relative ml-auto">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="搜索命令/参数"
            className="h-7 w-40 pl-7 text-xs"
          />
        </div>
        <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={retry}>
          <RefreshCw className="mr-1 h-3 w-3" />
          重试
        </Button>
        <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={handleExport}>
          <Download className="mr-1 h-3 w-3" />
          导出
        </Button>
        {/* [Phase 3 PR-F] AskAI — 审计异常检测 / 操作回溯 */}
              </div>
      <div
        className={cn('grid gap-2 border-b bg-muted px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: gridCols }}
      >
        <span className="relative">时间<ColumnResizer onMouseDown={startResize(0)} label="时间" /></span>
        <span className="relative">命令<ColumnResizer onMouseDown={startResize(1)} label="命令" /></span>
        <span className="relative">参数<ColumnResizer onMouseDown={startResize(2)} label="参数" /></span>
        <span className="relative">结果<ColumnResizer onMouseDown={startResize(3)} label="结果" /></span>
        <span>错误</span>
      </div>
      <ScrollArea className="flex-1">
        {fetchError ? (
          <div className="flex h-32 flex-col items-center justify-center gap-2 text-xs text-destructive">
            <span>加载审计日志失败: {fetchError}</span>
            <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={retry}>
              <RefreshCw className="mr-1 h-3 w-3" />
              重试
            </Button>
          </div>
        ) : loading ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            加载审计日志…
          </div>
        ) : filtered.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            暂无审计记录
          </div>
        ) : (
          filtered.map((l, idx) => (
            <div
              // J-023: 同毫秒同命令同成败的记录会撞 key, 前缀行序号保证唯一
              key={`${idx}-${l.timestamp}-${l.cmd}-${l.success}`}
              className={cn(
                'grid gap-2 border-b border-border/50 px-3 font-mono text-[10px] tabular-nums hover:bg-muted/50',
                rowPaddingClass,
                !l.success && 'bg-destructive/5',
              )}
              style={{ gridTemplateColumns: gridCols }}
            >
              <span className="text-muted-foreground">{l.timestamp}</span>
              <span className="font-semibold text-foreground">{l.cmd}</span>
              <span className="truncate text-muted-foreground" title={l.args}>{l.args}</span>
              <span className={cn('font-semibold', l.success ? 'text-up' : 'text-destructive')}>
                {l.success ? '成功' : '失败'}
              </span>
              <span className="truncate text-destructive">{l.error}</span>
            </div>
          ))
        )}
      </ScrollArea>
    </div>
  )
}
