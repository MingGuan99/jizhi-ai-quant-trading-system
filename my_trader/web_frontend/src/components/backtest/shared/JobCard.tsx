import { manifestLabel } from './backtestManifest'
import type { BacktestEvidence } from '@/types/backtest'
import { cn } from '@/lib/utils'
import { Badge } from '@/components/ui/badge'
import { ProgressBar } from './ProgressBar'

interface JobCardProps {
  job: BacktestEvidence & { job_id: string; status: string; progress: number; symbol?: string; strategy_id?: string; error?: string }
  onClick: () => void
  active?: boolean
}

const STATUS_MAP: Record<string, { variant: 'success' | 'info' | 'warning' | 'destructive' | 'outline'; label: string }> = {
  DONE: { variant: 'success', label: '完成' },
  RUNNING: { variant: 'info', label: '运行中' },
  PENDING: { variant: 'warning', label: '等待' },
  FAILED: { variant: 'destructive', label: '失败' },
  QUEUED: { variant: 'warning', label: '排队中' },
  // LOW-25 修复 (2026-07-16): 补 CANCELLED 状态
  CANCELLED: { variant: 'outline', label: '已取消' },
  // I1-013 (2026-08-17): 补 PAUSED/RESUMED —— 后端 pause/resume 端点会写这两种
  // 状态，缺失时徽章回退英文原文且 variant=secondary，视觉语义弱
  PAUSED: { variant: 'outline', label: '已暂停' },
  RESUMED: { variant: 'info', label: '已恢复' },
}

export function JobCard({ job, onClick, active }: JobCardProps) {
  const status = STATUS_MAP[job.status] ?? { variant: 'secondary' as const, label: job.status }
  const shortId = job.job_id.length > 8 ? `${job.job_id.slice(0, 8)}...` : job.job_id

  return (
    <div
      onClick={onClick}
      role="button"
      tabIndex={0}
      onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onClick() } }}
      // P1-3 美观性修复：增加 padding 与内部间距，缓解密集布局；密度变量在 compact/normal 模式下可能小于 11px，统一用 text-xs
      className={cn(
        'cursor-pointer rounded-md border p-4 transition-colors',
        active
          ? 'border-primary bg-primary/5'
          : 'border-border bg-card hover:bg-accent',
      )}
    >
      <div className="flex items-center justify-between gap-3">
        <span className="text-xs font-mono text-muted-foreground truncate" title={job.job_id}>
          {shortId}
        </span>
        <Badge variant={status.variant}>{status.label}</Badge>
      </div>
      {job.symbol && (
        <p className="mt-1.5 text-xs text-muted-foreground truncate">
          {job.strategy_id ? `${job.strategy_id} · ` : ''}{job.symbol}
        </p>
      )}
      {/* 失败原因展示 (2026-08-08): FAILED 终态广播/REST 均携带 error, 悬停看全文 */}
      {job.status === 'FAILED' && job.error && (
        <p className="mt-1.5 text-xs text-destructive truncate" title={job.error}>
          {job.error}
        </p>
      )}
      <p className="mt-1.5 text-xs text-muted-foreground">{manifestLabel(job)}</p>
      <ProgressBar progress={job.progress} className="mt-3" />
    </div>
  )
}