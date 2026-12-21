import { useState, useEffect, useCallback, useMemo } from 'react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { getSystemAuditLogs } from '../shared/backtestApi'
import { toast } from 'sonner'
import { RefreshCw, Clock, User, Activity, AlertTriangle, CheckCircle } from 'lucide-react'

/** G17 (2026-07-21): 回测审计日志面板 — 从 /api/audit/logs 获取审计事件 */
interface AuditLogEntry {
  event: string
  timestamp: string
  operator?: string
  success?: boolean
  details?: Record<string, unknown>
}

/** I1-205 (2026-08-17 二轮盲核): 与后端 write_audit_log 实际写入的 event_type
 * 对齐 —— 旧表是臆想键（BACKTEST_SUBMIT/START/COMPLETE/FAIL 后端从未写过），
 * 后端真实事件（BACKTEST_RUN/GRID_SEARCH_START/WALKFORWARD_START 等）全部
 * 落回英文原文。未登记的全局事件（CMD 系与其它域）仍显示原文码。 */
const EVENT_LABELS: Record<string, string> = {
  BACKTEST_RUN: '提交回测',
  BACKTEST_CANCEL: '取消回测',
  BACKTEST_PAUSE: '暂停回测',
  BACKTEST_RESUME: '恢复回测',
  BACKTEST_TIMEOUT: '回测超时',
  BACKTEST_BATCH_CONTROL: '批量控制',
  BACKTEST_BATCH_DELETE: '批量删除',
  BACKTEST_SCHEDULE_CREATE: '创建定时回测',
  BACKTEST_SCHEDULE_UPDATE: '更新定时回测',
  BACKTEST_SCHEDULE_TRIGGER: '触发定时回测',
  BACKTEST_SCHEDULE_DELETE: '删除定时回测',
  BACKTEST_SHARE: '生成分享链接',
  BACKTEST_SHARE_REVOKE: '撤销分享链接',
  BACKTEST_SHARE_VIEW: '访问分享链接',
  BACKTEST_EXPERIMENT_CREATE: '创建实验组',
  BACKTEST_EXPERIMENT_DELETE: '删除实验组',
  BACKTEST_EXPERIMENT_ADD_JOB: '加入实验组',
  BACKTEST_EXPERIMENT_REMOVE_JOB: '移出实验组',
  BACKTEST_NOTES_UPDATE: '更新备注',
  BACKTEST_EXPLAIN: 'AI 解读',
  GRID_SEARCH_START: '网格搜索',
  GRID_CANCEL: '取消网格搜索',
  WALKFORWARD_START: '滚动优化',
  WALKFORWARD_CANCEL: '取消滚动优化',
}

/**
 * I1-095: 解析审计行 `{ts} | {event_type} | {args_json} | {status} | ...`。
 * args 字段自身是 JSON 对象（可能含 `|` 字符）—— 用「JSON 值扫描」切分：
 * 第 3 段为完整 JSON 对象字面量，从其后再以 ` | ` 分段。解析失败返回 null
 * （单行损坏不拖垮整个面板）。
 */
function parseAuditLine(line: string): AuditLogEntry | null {
  if (typeof line !== 'string' || !line.trim()) return null
  const parts = line.split(' | ')
  if (parts.length < 3) return null
  const ts = parts[0]
  const event = parts[1]
  // 从第 3 段开始找第一个完整的 JSON 对象（args 可能含 ` | `）
  let argsJson: string | null = null
  let statusIdx = -1
  for (let i = 2; i < parts.length; i++) {
    const seg = parts.slice(2, i + 1).join(' | ')
    try {
      const parsed: unknown = JSON.parse(seg)
      if (parsed && typeof parsed === 'object') {
        argsJson = seg
        statusIdx = i + 1
        break
      }
    } catch {
      // 尝试拼接更多段
    }
  }
  if (argsJson === null || statusIdx < 0) return null
  let args: Record<string, unknown> = {}
  try {
    const parsed: unknown = JSON.parse(argsJson)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      args = parsed as Record<string, unknown>
    }
  } catch {
    // args 损坏时保留空对象
  }
  // I1-361 (2026-08-17 盲核): web_monitor 落盘 args 是双层包裹
  // {"cmd": ..., "args": "<内层 JSON 字符串>"} —— operator/job_id 在内层,
  // 外层直取恒 undefined → 操作者永不显示、「仅当前任务」过滤恒空
  let inner: Record<string, unknown> = {}
  if (typeof args.args === 'string') {
    try {
      const parsedInner: unknown = JSON.parse(args.args)
      if (parsedInner && typeof parsedInner === 'object' && !Array.isArray(parsedInner)) {
        inner = parsedInner as Record<string, unknown>
      }
    } catch {
      // 内层损坏时保留空对象
    }
  }
  const display = Object.keys(inner).length > 0 ? inner : args
  const status = parts[statusIdx] ?? ''
  return {
    event,
    timestamp: ts,
    operator: typeof display.operator === 'string' ? display.operator : undefined,
    success: status !== 'FAIL' && status !== 'False',
    details: display,
  }
}

function formatTime(ts: string): string {
  try {
    const d = new Date(ts)
    return d.toLocaleString('zh-CN', {
      timeZone: 'Asia/Shanghai',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    })
  } catch {
    return ts
  }
}

export interface AuditLogPanelProps {
  /** 2026-07-22 P2#5: 当前任务 job_id — 提供时展示「仅当前任务」过滤开关 */
  jobId?: string
}

export function AuditLogPanel({ jobId }: AuditLogPanelProps) {
  const [entries, setEntries] = useState<AuditLogEntry[]>([])
  const [loading, setLoading] = useState(false)
  // 2026-07-22 P2#5: 后端 /api/audit/logs 仅支持 limit (api.py:1094), 无 job 过滤参数;
  // 面板挂任务 overview 下却拉全局日志易误导 → 标题改「全局审计日志」+ 前端按
  // details.job_id 客户端过滤 (日志 tail 仅最近 200 条, 老任务可能过滤为空).
  const [onlyCurrentJob, setOnlyCurrentJob] = useState(false)

  const visibleEntries = useMemo(() => {
    if (!onlyCurrentJob || !jobId) return entries
    return entries.filter((e) =>
      e.details != null && String((e.details as Record<string, unknown>).job_id ?? '') === jobId,
    )
  }, [entries, onlyCurrentJob, jobId])

  const fetchLogs = useCallback(async () => {
    setLoading(true)
    try {
      const res = await getSystemAuditLogs(200)
      if (!res.ok) {
        // I1-369 (2026-08-17 盲核): fetchWithAuth 对 403/500 不抛而返回 data:null
        // —— 旧实现静默显示「暂无审计日志」，权限不足/服务异常被伪装成无数据
        toast.error(
          res.status === 403
            ? '加载审计日志失败：需要管理员权限'
            : `加载审计日志失败 (HTTP ${res.status ?? 'network'})`,
        )
        return
      }
      const data = res.data
      if (Array.isArray(data)) {
        // I1-095: 后端行格式为 `{ts} | {event_type} | {args_json} | {status}[ | error][ | trace_id=][ | sig=]`
        // （python/common/audit.py 原样落盘、_tail 原样返回）。旧实现按 JSON 解析恒
        // 失败 → 面板恒空。此处按管道分隔解析并映射 cmd/args → event/details/operator。
        const parsed = data
          .map((line: string) => parseAuditLine(line))
          .filter((e): e is AuditLogEntry => e !== null)
          .reverse()
        setEntries(parsed)
      }
    } catch (e) {
      console.error('[AuditLogPanel] 获取审计日志失败:', e)
      toast.error('获取审计日志失败')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    fetchLogs()
  }, [fetchLogs])

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2">
          <Activity className="h-4 w-4 text-muted-foreground" />
          {/* 2026-07-22 P2#5: 明确为全局日志, 消除「属于当前任务」的误导 */}
          <span className="text-sm font-medium">全局审计日志</span>
          <Badge variant="secondary" className="text-[var(--bt-font-sm)] px-1.5">
            {visibleEntries.length}
          </Badge>
          {jobId && (
            <Button
              variant={onlyCurrentJob ? 'secondary' : 'ghost'}
              size="sm"
              className="h-6 text-[var(--bt-font-sm)] px-1.5"
              onClick={() => setOnlyCurrentJob((v) => !v)}
              title={`按当前任务 ${jobId.slice(0, 8)}… 过滤`}
            >
              仅当前任务
            </Button>
          )}
        </div>
        <Button
          variant="ghost"
          size="sm"
          className="h-7 text-xs"
          onClick={fetchLogs}
          disabled={loading}
        >
          <RefreshCw className={`h-3 w-3 mr-1 ${loading ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </div>

      <ScrollArea className="h-[300px] rounded-md border">
        {visibleEntries.length === 0 ? (
          <div className="flex items-center justify-center py-16 text-sm text-muted-foreground">
            {loading ? '加载中…' : onlyCurrentJob ? '当前任务暂无审计日志' : '暂无审计日志'}
          </div>
        ) : (
          <div className="divide-y">
            {visibleEntries.map((entry, i) => {
              const label = EVENT_LABELS[entry.event] ?? entry.event
              const isSuccess = entry.success !== false
              // I1-370 (2026-08-17 盲核): 失败图标按 success 口径判定 —— 旧实现看
              // 事件名含 FAIL（BACKTEST_RUN | FAIL 等高频失败事件名不含 FAIL,
              // 渲染成灰色图标无法辨识失败）
              const isError = entry.success === false
              return (
                <div
                  key={i}
                  className="flex items-start gap-2 px-3 py-2 text-xs hover:bg-accent/50 transition-colors"
                >
                  {isError ? (
                    <AlertTriangle className="h-3.5 w-3.5 text-destructive mt-0.5 shrink-0" />
                  ) : isSuccess ? (
                    <CheckCircle className="h-3.5 w-3.5 text-emerald-500 mt-0.5 shrink-0" />
                  ) : (
                    <Activity className="h-3.5 w-3.5 text-muted-foreground mt-0.5 shrink-0" />
                  )}
                  <div className="flex-1 min-w-0 space-y-0.5">
                    <div className="flex items-center gap-1.5 flex-wrap">
                      <span className="font-medium">{label}</span>
                      {entry.details && (entry.details as Record<string, unknown>).job_id != null && (
                        <Badge
                          variant="outline"
                          className="text-[var(--bt-font-sm)] px-1 py-0 font-mono truncate max-w-[120px]"
                        >
                          {String((entry.details as Record<string, unknown>).job_id).slice(0, 8)}
                        </Badge>
                      )}
                    </div>
                    <div className="flex items-center gap-2 text-[var(--bt-font-sm)] text-muted-foreground">
                      {entry.operator && (
                        <span className="flex items-center gap-0.5">
                          <User className="h-2.5 w-2.5" />
                          {entry.operator}
                        </span>
                      )}
                      <span className="flex items-center gap-0.5">
                        <Clock className="h-2.5 w-2.5" />
                        {formatTime(entry.timestamp)}
                      </span>
                    </div>
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </ScrollArea>
    </div>
  )
}