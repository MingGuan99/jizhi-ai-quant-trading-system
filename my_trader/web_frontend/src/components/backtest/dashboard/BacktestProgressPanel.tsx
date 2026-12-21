import { fmtDurationMs as fmtDuration } from '@/components/backtest/shared/backtestFormat'
import { useMemo } from 'react'
import { Badge } from '@/components/ui/badge'
import { useBacktestWsStalled } from '@/stores/backtestDataStore'
import { JobFailureCard } from '../shared/JobFailureCard'
import { ProgressBar } from '../shared/ProgressBar'
import type { BacktestJob } from '../shared/types'

interface BacktestProgressPanelProps {
  job: BacktestJob
}

const STATUS_CONFIG: Record<string, { label: string; variant: 'default' | 'success' | 'destructive' | 'outline' | 'secondary' | 'warning' }> = {
  PENDING: { label: '等待中', variant: 'secondary' },
  RUNNING: { label: '运行中', variant: 'default' },
  DONE: { label: '已完成', variant: 'success' },
  FAILED: { label: '失败', variant: 'destructive' },
  CANCELLED: { label: '已取消', variant: 'outline' },
}

export function BacktestProgressPanel({ job }: BacktestProgressPanelProps) {
  const config = STATUS_CONFIG[job.status] ?? STATUS_CONFIG.PENDING
  // R-BT-04 停推守卫：RUNNING 但长时间未收到 backtest_update → 降级提示
  // （仅 UI 提示，不改变任务状态判定，状态以后端为准）
  const wsStalled = useBacktestWsStalled(job.job_id, job.status === 'RUNNING')

  const timeInfo = useMemo(() => {
    // eslint-disable-next-line react-hooks/purity -- 已耗时/ETA 语义要求每次渲染取当前时间；重渲染由 job.progress 流式更新驱动，非不稳定渲染
    const now = Date.now()
    const startedAt = job.started_at ?? job.created_at
    if (!startedAt) return null
    const elapsed = now - startedAt
    if (elapsed <= 0) return null
    if (job.status === 'RUNNING' && job.progress > 0) {
      const eta = elapsed / job.progress - elapsed
      return { elapsed, eta }
    }
    return { elapsed, eta: null }
  }, [job.started_at, job.created_at, job.status, job.progress])

  const pct = Math.max(0, Math.min(100, Math.round((job.progress ?? 0) * 100)))

  return (
    <div className="rounded-lg border bg-card px-3 py-2">
      <div className="flex items-center gap-3">
        <Badge variant={config.variant}>{config.label}</Badge>
        <span className="font-mono text-[var(--bt-font-sm)] text-muted-foreground">{job.job_id.slice(0, 12)}…</span>
        <span className="text-[var(--bt-font-sm)] text-muted-foreground">{job.strategy_id}</span>
        <span className="text-[var(--bt-font-sm)] text-muted-foreground">{job.symbol}</span>
        <div className="ml-auto flex items-center gap-2">
          <span className="font-mono text-[var(--bt-font-sm)] tabular-nums">{pct}%</span>
          {timeInfo && (
            <span className="text-[var(--bt-font-sm)] tabular-nums text-muted-foreground">
              已耗时 {fmtDuration(timeInfo.elapsed)}
              {timeInfo.eta !== null && ` | 预计剩余 ${fmtDuration(timeInfo.eta)}`}
            </span>
          )}
        </div>
      </div>
      {(job.status === 'RUNNING' || job.status === 'PENDING') && (
        <div className="mt-1.5">
          <ProgressBar progress={job.progress} startedAt={job.started_at ?? job.created_at} showEta={false} />
        </div>
      )}
      {/* R-BT-04 停推降级提示：任务可能已失联，提示刷新/取消 */}
      {wsStalled && (
        <div
          data-testid="backtest-stall-warning"
          role="alert"
          className="mt-1.5 rounded border border-destructive/40 bg-destructive/10 px-2 py-1.5 text-[var(--bt-font-sm)] text-destructive"
        >
          进度推送中断，可能任务已失联，可尝试刷新或取消
        </div>
      )}
      {job.status === 'FAILED' && job.error && (
        // A2-2（2026-07-24）：截断 200 字的裸错误改为统一失败卡片（紧凑档），
        // 完整三段式与原始错误见页顶 JobErrorPanel
        <JobFailureCard error={job.error} errorCode={job.error_code} compact className="mt-1.5" />
      )}
    </div>
  )
}
