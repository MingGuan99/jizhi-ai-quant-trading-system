/**
 * A2-3（2026-07-24）：图表空态 → 引导态（方案文档 §四-A2-3）。
 *
 * 原空态只说「数据不足，无法渲染图表」——不给原因与动作。
 * 统一为：结论 + 所需/实际数据量 + 建议动作，文案单一来源。
 */
import { BarChart3 } from 'lucide-react'
import { cn } from '@/lib/utils'

interface ChartEmptyStateProps {
  /** 结论行；缺省与旧空态一致（既有测试断言依赖该文案） */
  title?: string
  /** 渲染所需的最低数据量说明，如 "权益点 ≥ 2" */
  requirement?: string
  /** 当前实际数据量，如 "当前 0 点" */
  actual?: string
  /** 建议动作 */
  hint?: string
  className?: string
}

export function ChartEmptyState({
  title = '数据不足，无法渲染图表',
  requirement,
  actual,
  hint,
  className,
}: ChartEmptyStateProps) {
  return (
    <div
      data-testid="chart-empty-state"
      className={cn('flex h-full flex-col items-center justify-center gap-1 text-center', className)}
    >
      <BarChart3 className="mb-1 h-5 w-5 text-muted-foreground/40" aria-hidden="true" />
      <span className="text-sm text-muted-foreground">{title}</span>
      {(requirement || actual) && (
        <span className="text-[var(--bt-font-xs)] text-muted-foreground/70">
          {requirement}
          {requirement && actual && '，'}
          {actual}
        </span>
      )}
      {hint && (
        <span className="max-w-md text-[var(--bt-font-xs)] text-muted-foreground/70">{hint}</span>
      )}
    </div>
  )
}
