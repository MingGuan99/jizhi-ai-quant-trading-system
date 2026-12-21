import { useMemo } from 'react'
import { XCircle } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { ScrollArea } from '@/components/ui/scroll-area'
import { JobCard } from '../shared/JobCard'
import { EmptyState } from '../shared/EmptyState'
import { ParamSensitivityHeatmap } from './ParamSensitivityHeatmap'
import { ParamImportancePanel, computeParamImportance, computePartialDependence } from './ParamImportancePanel'
import type { GridJob } from '../shared/types'
import { useConfirm } from '@/hooks/useConfirm'

/** I1-085: 越小越好的目标指标（与 ParamSensitivityHeatmap 同源口径） */
export const LOWER_IS_BETTER_OBJECTIVES = new Set(['max_drawdown', 'max_drawdown_pct', 'annualized_volatility_pct'])

interface GridSearchResultsProps {
  jobs: GridJob[]
  active: string | null
  onActiveChange: (id: string | null) => void
  // F-03 修复 (2026-07-21): RUNNING/PENDING 任务可从 UI 取消 (后端 cancel 端点已存在).
  // 不传则不渲染取消按钮 (向后兼容).
  onCancel?: (jobId: string) => void
}

export function GridSearchResults({ jobs, active, onActiveChange, onCancel }: GridSearchResultsProps) {
  // R-P2-7: 取消确认改用 useConfirm，替代原生 window.confirm
  const { confirm, ConfirmDialog: CancelConfirmDialog } = useConfirm()
  const activeJob = useMemo(
    () => (active ? jobs.find((j) => j.job_id === active) ?? null : null),
    [active, jobs],
  )

  /**
   * L-18 R8 修复 (2026-07-21): 从激活 Grid job 的 results 计算
   * 参数重要性 (ANOVA 方差分解) 与部分依赖图 (PDP) 数据.
   * 仅当 activeJob 为 DONE 且有 results 时计算, 否则传 undefined 让
   * ParamImportancePanel 渲染空状态.
   */
  const importanceData = useMemo(() => {
    if (!activeJob || activeJob.status !== 'DONE' || activeJob.results.length === 0) return undefined
    return computeParamImportance(activeJob.results)
  }, [activeJob])

  const pdpData = useMemo(() => {
    if (!activeJob || activeJob.status !== 'DONE' || activeJob.results.length === 0) return []
    return computePartialDependence(activeJob.results)
  }, [activeJob])

  if (jobs.length === 0) {
    return <EmptyState title="暂无网格搜索任务" description="提交网格搜索后，结果将显示在这里" />
  }

  // I1-085: 越小越好目标（max_drawdown 类）反向取最小 —— 旧实现一律降序取
  // 「最佳」，objective=max_drawdown 时展示的恰是最差回撤。
  // I1-327 (2026-08-17 盲核): 方向判定用 jobs[0] 兜底（activeJob 为 null 时旧实现
  // 恒回落「越大越好」，lower-is-better 目标选错 best）；过滤 NaN/±Inf
  // （!= null 对 NaN 为真，NaN 入 sort 比较器致排序不稳、toFixed 显示 "NaN"）
  const objectiveLowerIsBetter = LOWER_IS_BETTER_OBJECTIVES.has(activeJob?.objective ?? jobs[0]?.objective ?? '')
  const bestJob = jobs
    .filter((j) => j.best?.objective_value != null && Number.isFinite(j.best.objective_value))
    .sort((a, b) => objectiveLowerIsBetter
      ? (a.best!.objective_value ?? 0) - (b.best!.objective_value ?? 0)
      : (b.best!.objective_value ?? 0) - (a.best!.objective_value ?? 0))[0]

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between">
        <h4 className="text-xs font-semibold">网格搜索结果</h4>
        <span className="text-[var(--bt-font-sm)] text-muted-foreground">
          {jobs.length} 个任务
        </span>
      </div>

      {bestJob && (
        <div className="rounded-md border p-2 bg-muted/30">
          <div className="flex items-center gap-2">
            <Badge variant="success">最佳</Badge>
            <span className="text-xs font-mono text-muted-foreground truncate">
              {bestJob.job_id.slice(0, 12)}...
            </span>
            <span className="text-xs font-semibold text-up ml-auto">
              {bestJob.best?.objective_value?.toFixed(4)}
            </span>
          </div>
        </div>
      )}

      <ScrollArea className="h-64">
        <div className="space-y-2 pr-2">
          {jobs.map((job) => (
            <div key={job.job_id} className="flex items-start gap-1">
              <div className="min-w-0 flex-1">
                <JobCard
                  job={{
                    job_manifest: job.job_manifest,
                    research_only: job.research_only,
                    diagnostic_only: job.diagnostic_only,
                    risk_engine_bypass: job.risk_engine_bypass,
                    job_id: job.job_id,
                    status: job.status,
                    progress: (job.total_combos ?? 0) > 0 ? job.completed / (job.total_combos ?? 0) : job.progress,
                    symbol: job.symbol,
                    strategy_id: job.strategy_id,
                    error: job.error,
                  }}
                  active={active === job.job_id}
                  onClick={() => onActiveChange(active === job.job_id ? null : job.job_id)}
                />
              </div>
              {/* F-03 / R-P2-7: RUNNING/PENDING 取消；useConfirm 二次确认 */}
              {onCancel && (job.status === 'RUNNING' || job.status === 'PENDING') && (
                <Button
                  variant="ghost"
                  size="sm"
                  aria-label="取消任务"
                  className="h-6 w-6 shrink-0 p-0 text-muted-foreground hover:text-destructive"
                  onClick={() => {
                    void (async () => {
                      const ok = await confirm({
                        title: '取消网格任务',
                        message: `确认取消任务 ${job.job_id.slice(0, 10)}…？`,
                        confirmLabel: '取消任务',
                        variant: 'destructive',
                      })
                      if (ok) onCancel(job.job_id)
                    })()
                  }}
                >
                  <XCircle className="h-3.5 w-3.5" />
                </Button>
              )}
            </div>
          ))}
        </div>
      </ScrollArea>
      <CancelConfirmDialog />

      {activeJob && activeJob.status === 'DONE' && activeJob.results.length > 0 && (
        <ParamSensitivityHeatmap gridJob={activeJob} />
      )}

      {/* L-18 R8 修复 (2026-07-21): 参数重要性排名 + 部分依赖图 (PDP) */}
      {activeJob && activeJob.status === 'DONE' && activeJob.results.length > 0 && (
        <ParamImportancePanel importanceData={importanceData} pdpData={pdpData} />
      )}
    </div>
  )
}