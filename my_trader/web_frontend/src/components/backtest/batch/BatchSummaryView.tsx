import { useState, useEffect, useCallback, useMemo, useRef } from 'react'
import { CheckCircle2, XCircle, Loader2, RefreshCw, TrendingUp, AlertTriangle, BarChart3 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { ScrollArea } from '@/components/ui/scroll-area'
import { cn } from '@/lib/utils'
import { fmtPct } from '@/lib/format'
import { toast } from 'sonner'
import type { BacktestJob, BacktestResult } from '../shared/types'
import { getJobStatusLabel } from '../shared/statusLabels'
import { useBacktestApi } from '../hooks/useBacktestApi'

export interface BatchSummaryViewProps {
  jobIds: string[]
  jobs: BacktestJob[]
  onClose: () => void
  onRefresh?: () => void
}

// BUG-BT-F801 (R8 2026-08-19): 文案收敛到 shared/statusLabels 权威源（八态全集）——
// 旧本文件自带 statusText 只覆盖 5 态，QUEUED/PAUSED/RESUMED 任务显示英文原文。
function statusText(status: string) {
  return getJobStatusLabel(status)
}

export function BatchSummaryView({ jobIds, jobs, onClose, onRefresh }: BatchSummaryViewProps) {
  const [refreshing, setRefreshing] = useState(false)
  const [allResults, setAllResults] = useState<Map<string, BacktestResult>>(new Map())
  const { getResult } = useBacktestApi()

  const batchJobs = useMemo(() => {
    return jobs.filter((j: BacktestJob) => jobIds.includes(j.job_id))
  }, [jobs, jobIds])

  const stats = useMemo(() => {
    const doneCount = batchJobs.filter((j: BacktestJob) => j.status === 'DONE').length
    const failedCount = batchJobs.filter((j: BacktestJob) => j.status === 'FAILED').length
    const runningCount = batchJobs.filter((j: BacktestJob) => j.status === 'RUNNING').length
    const pendingCount = batchJobs.filter((j: BacktestJob) => j.status === 'PENDING').length
    const cancelledCount = batchJobs.filter((j: BacktestJob) => j.status === 'CANCELLED').length

    // I1-096: 权威字段是 result.metrics —— 后端从不写 result.stats，旧实现
    // 过滤后四卡恒 0。改读 metrics 规范键 + isFinite 守卫。
    const doneResults = Array.from(allResults.values())
      .filter((r): r is BacktestResult => r !== undefined && !!r.metrics)

    const avgTotalReturn = doneResults.length > 0
      ? doneResults.reduce((sum, r) => {
          const v = r.metrics?.total_return_pct
          return sum + (typeof v === 'number' && Number.isFinite(v) ? v : 0)
        }, 0) / doneResults.length
      : 0

    const avgSharpe = doneResults.length > 0
      ? doneResults.reduce((sum, r) => {
          const v = r.metrics?.sharpe_ratio
          return sum + (typeof v === 'number' && Number.isFinite(v) ? v : 0)
        }, 0) / doneResults.length
      : 0

    const avgMaxDrawdown = doneResults.length > 0
      ? doneResults.reduce((sum, r) => {
          const v = r.metrics?.max_drawdown_pct
          return sum + (typeof v === 'number' && Number.isFinite(v) ? v : 0)
        }, 0) / doneResults.length
      : 0

    const winRate = doneResults.length > 0
      ? doneResults.reduce((sum, r) => {
          // I1-372 (2026-08-17 盲核): 「胜率」卡旧口径是「正收益任务占比」,
          // 与后端 win_rate_pct（交易胜率）语义完全不同 —— 改取权威键均值
          const v = r.metrics?.win_rate_pct
          return sum + (typeof v === 'number' && Number.isFinite(v) ? v : 0)
        }, 0) / doneResults.length
      : 0

    return {
      total: jobIds.length,
      done: doneCount,
      failed: failedCount,
      running: runningCount,
      pending: pendingCount,
      cancelled: cancelledCount,
      successRate: jobIds.length > 0 ? (doneCount / jobIds.length) * 100 : 0,
      avgTotalReturn,
      avgSharpe,
      avgMaxDrawdown,
      winRate,
    }
  }, [batchJobs, jobIds, allResults])

  const refreshResults = useCallback(async (opts?: { silent?: boolean }) => {
    setRefreshing(true)
    try {
      const newResults = new Map(allResults)
      const pendingIds = jobIds.filter(id => {
        const job = jobs.find(j => j.job_id === id)
        return !newResults.has(id) || job?.status === 'RUNNING' || job?.status === 'PENDING'
      })
      
      // S-P2-1: 经 useBacktestApi，禁止直调 DataService
      const fetchPromises = pendingIds.map(async (id) => {
        const data = await getResult(id)
        if (data) {
          return { id, data }
        }
        return null
      })

      const results = await Promise.all(fetchPromises)
      results.forEach(r => {
        if (r) {
          newResults.set(r.id, r.data)
        }
      })
      setAllResults(newResults)
      onRefresh?.()
      // I1-100: 定时轮询走静默路径 —— 旧实现每 5s 弹一次「结果已刷新」toast
      // 且反复闪 loading；仅手动点击刷新时提示
      if (!opts?.silent) toast.success('结果已刷新')
    } catch (e) {
      toast.error(`刷新失败: ${e}`)
    } finally {
      setRefreshing(false)
    }
  }, [jobIds, jobs, allResults, onRefresh, getResult])

  // N-P3-5: interval 用 ref 稳定，避免 refreshResults 重建导致 5s 定时器反复重置
  const refreshResultsRef = useRef(refreshResults)
  useEffect(() => {
    refreshResultsRef.current = refreshResults
  }, [refreshResults])

  const jobIdsKey = useMemo(() => jobIds.join('|'), [jobIds])
  useEffect(() => {
    // I1-364 (2026-08-17 盲核): 挂载首刷同样静默 —— 旧实现不带 silent,
    // 每次打开汇总页（及 jobIdsKey 变化）都弹一次「结果已刷新」toast
    void refreshResultsRef.current({ silent: true })
    const interval = setInterval(() => {
      // I1-100: 静默定时刷新（无 toast）
      void refreshResultsRef.current({ silent: true })
    }, 5000)
    return () => clearInterval(interval)
  }, [jobIdsKey])

  // E-P1-13: 语义 token，适配暗色终端（禁止浅色硬编码 bg-*-100）
  // BUG-BT-F801: 补 QUEUED/PAUSED/RESUMED 三态（与 statusLabels 八态全集对齐），
  // 缺失时 badge 回退无样式裸 span（cn(undefined)）
  const statusColors: Record<string, string> = {
    DONE: 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300',
    FAILED: 'bg-destructive/15 text-destructive',
    RUNNING: 'bg-primary/15 text-primary',
    PENDING: 'bg-amber-500/15 text-amber-800 dark:text-amber-300',
    QUEUED: 'bg-amber-500/15 text-amber-800 dark:text-amber-300',
    CANCELLED: 'bg-muted text-muted-foreground',
    PAUSED: 'bg-muted text-muted-foreground',
    RESUMED: 'bg-primary/15 text-primary',
  }

  const statusIcons: Record<string, React.ReactNode> = {
    DONE: <CheckCircle2 className="h-3 w-3" />,
    FAILED: <XCircle className="h-3 w-3" />,
    RUNNING: <Loader2 className="h-3 w-3 animate-spin" />,
    PENDING: <Loader2 className="h-3 w-3" />,
    QUEUED: <Loader2 className="h-3 w-3" />,
    CANCELLED: <AlertTriangle className="h-3 w-3" />,
    PAUSED: <AlertTriangle className="h-3 w-3" />,
    RESUMED: <Loader2 className="h-3 w-3 animate-spin" />,
  }

  return (
    <div className="flex h-full flex-col p-4" aria-label="批量回测结果汇总">
      <div className="flex items-center justify-between mb-4">
        <div className="flex items-center gap-2" role="banner">
          <BarChart3 className="h-5 w-5 text-primary" aria-hidden="true" />
          <h2 className="text-lg font-semibold">批量回测结果汇总</h2>
        </div>
        <div className="flex items-center gap-2" role="toolbar" aria-label="操作按钮">
          <Button
            variant="outline"
            size="sm"
            onClick={() => refreshResults()}
            disabled={refreshing}
            aria-label="刷新结果"
          >
            <RefreshCw className={cn('h-3 w-3', refreshing && 'animate-spin')} aria-hidden="true" />
            刷新
          </Button>
          <Button variant="default" size="sm" onClick={onClose} aria-label="关闭汇总视图">
            关闭
          </Button>
        </div>
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-6 gap-3 mb-4" role="status" aria-label="批量回测统计">
        <Card aria-label={`总任务数 ${stats.total}`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">总任务</div>
            <div className="text-xl font-semibold">{stats.total}</div>
          </CardContent>
        </Card>
        <Card aria-label={`已完成 ${stats.done} 个任务`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">完成</div>
            <div className="text-xl font-semibold text-up">{stats.done}</div>
          </CardContent>
        </Card>
        <Card aria-label={`运行中 ${stats.running} 个任务`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">运行中</div>
            <div className="text-xl font-semibold text-primary">{stats.running}</div>
          </CardContent>
        </Card>
        <Card aria-label={`失败 ${stats.failed} 个任务`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">失败</div>
            <div className="text-xl font-semibold text-destructive">{stats.failed}</div>
          </CardContent>
        </Card>
        <Card aria-label={`成功率 ${stats.successRate.toFixed(1)}%`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">成功率</div>
            <div className="text-xl font-semibold">{stats.successRate.toFixed(1)}%</div>
          </CardContent>
        </Card>
        <Card aria-label={`胜率 ${stats.winRate.toFixed(1)}%`}>
          <CardContent className="p-3">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">胜率</div>
            <div className="text-xl font-semibold">{stats.winRate.toFixed(1)}%</div>
          </CardContent>
        </Card>
      </div>

      {stats.done > 0 && (
        <Card className="mb-4">
          <CardHeader className="pb-2">
            <CardTitle className="text-sm">整体指标</CardTitle>
          </CardHeader>
          <CardContent className="grid grid-cols-3 gap-4">
            <div className="flex items-center gap-2">
              <TrendingUp className="h-4 w-4 text-up" />
              <div>
                <div className="text-[var(--bt-font-xs)] text-muted-foreground">平均收益率</div>
                {/* E-P0-1: total_return_pct 已是百分点，禁止再 *100 */}
                <div className="font-semibold" data-testid="batch-avg-return">{fmtPct(stats.avgTotalReturn)}</div>
              </div>
            </div>
            <div className="flex items-center gap-2">
              <BarChart3 className="h-4 w-4 text-primary" />
              <div>
                <div className="text-[var(--bt-font-xs)] text-muted-foreground">平均 Sharpe</div>
                <div className="font-semibold">{stats.avgSharpe.toFixed(2)}</div>
              </div>
            </div>
            <div className="flex items-center gap-2">
              <AlertTriangle className="h-4 w-4 text-destructive" />
              <div>
                <div className="text-[var(--bt-font-xs)] text-muted-foreground">平均最大回撤</div>
                <div className="font-semibold" data-testid="batch-avg-drawdown">{fmtPct(stats.avgMaxDrawdown)}</div>
              </div>
            </div>
          </CardContent>
        </Card>
      )}

      <ScrollArea className="flex-1 rounded-lg border" aria-label="任务列表">
        <div className="p-3 space-y-2" role="list">
          {batchJobs.map((job: BacktestJob) => {
            const result = allResults.get(job.job_id)
            // I1-363 (2026-08-17 盲核): 行级 badge 仍读 result.stats（后端从不写
            // 该键, 恒 undefined → badge 永不渲染）—— 与汇总卡同口径改读 metrics
            const jobStats = result?.metrics
            const statusLabel = statusText(job.status)
            return (
              <div
                key={job.job_id}
                className={cn(
                  'flex items-center gap-3 rounded-lg border p-3 transition-colors',
                  job.status === 'DONE' ? 'border-emerald-500/30 bg-emerald-500/5' : '',
                  job.status === 'FAILED' ? 'border-destructive/30 bg-destructive/5' : '',
                )}
                role="listitem"
                aria-label={`任务 ${job.strategy_id}，状态：${statusLabel}，标的：${job.symbol}`}
              >
                <div className={cn('flex items-center gap-1.5 px-2 py-1 rounded-full text-xs', statusColors[job.status])} role="status">
                  {statusIcons[job.status]}
                  <span>{statusLabel}</span>
                </div>
                <div className="flex-1 min-w-0">
                  <div className="text-sm font-medium truncate">{job.strategy_id}</div>
                  <div className="text-[var(--bt-font-xs)] text-muted-foreground">
                    {job.symbol} | {job.start_date} ~ {job.end_date}
                  </div>
                </div>
                {jobStats && (
                  <div className="flex items-center gap-3 text-xs" aria-label="统计指标">
                    <Badge variant="outline" aria-label={`收益 ${jobStats.total_return_pct?.toFixed(1) ?? '-'}%`}>
                      收益: {typeof jobStats.total_return_pct === 'number' && Number.isFinite(jobStats.total_return_pct) ? `${jobStats.total_return_pct.toFixed(1)}%` : '—'}
                    </Badge>
                    <Badge variant="outline" aria-label={`Sharpe ${jobStats.sharpe_ratio?.toFixed(2) ?? '-'}`}>
                      Sharpe: {typeof jobStats.sharpe_ratio === 'number' && Number.isFinite(jobStats.sharpe_ratio) ? jobStats.sharpe_ratio.toFixed(2) : '—'}
                    </Badge>
                  </div>
                )}
                {job.status === 'RUNNING' && job.progress !== undefined && (
                  <div className="text-xs text-muted-foreground" role="progressbar" aria-valuenow={Math.round(job.progress)} aria-valuemin={0} aria-valuemax={100}>
                    {Math.round(job.progress)}%
                  </div>
                )}
              </div>
            )
          })}
        </div>
      </ScrollArea>
    </div>
  )
}
