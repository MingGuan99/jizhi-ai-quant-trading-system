import { fmtDurationMs as fmtDuration } from '@/components/backtest/shared/backtestFormat'
import { useMemo } from 'react'
import { cn } from '@/lib/utils'

interface ProgressBarProps {
  progress: number // 0-1
  className?: string
  /** 开始时间戳 (ms)，用于计算已耗时和预计剩余时间 */
  startedAt?: number
  /** 是否显示预计剩余时间，默认 false */
  showEta?: boolean
}

export function ProgressBar({ progress, className, startedAt, showEta }: ProgressBarProps) {
  // FE-18 修复 (2026-07-17 R3): 旧实现 Math.max(0, Math.min(100,
  // Math.round(NaN*100)))=NaN → style width:'NaN%' 无效 CSS, 进度条视觉塌缩.
  // 来源: WS 推送 progress 字段缺失或非数值. Number.isFinite 守卫 NaN/Infinity 归零.
  const safeProgress = Number.isFinite(progress) ? progress : 0
  const pct = Math.max(0, Math.min(100, Math.round(safeProgress * 100)))

  const timeInfo = useMemo(() => {
    if (!startedAt || !showEta || safeProgress <= 0) return null
    // eslint-disable-next-line react-hooks/purity -- ETA 语义要求每次渲染取当前时间；重渲染由 progress 流式更新驱动，非不稳定渲染
    const now = Date.now()
    const elapsed = now - startedAt
    if (elapsed <= 0) return null
    // FE-18: eta = elapsed / progress - elapsed. progress 非有限值时 eta=NaN →
    // fmtDuration(NaN) 返回 "NaNmNaNs" 脏 UI. safeProgress 已守卫为有限值,
    // 此处 eta 不再为 NaN.
    const eta = elapsed / safeProgress - elapsed
    return { elapsed, eta }
  }, [startedAt, showEta, safeProgress])

  return (
    <div className={cn('flex flex-col gap-0.5', className)}>
      <div className="h-2 w-full overflow-hidden rounded-full bg-muted">
        <div
          className="h-full rounded-full bg-primary transition-all duration-300"
          style={{ width: `${pct}%` }}
        />
      </div>
      {timeInfo && (
        <div className="text-[var(--bt-font-sm)] text-muted-foreground tabular-nums">
          已耗时 {fmtDuration(timeInfo.elapsed)} | 预计剩余 {fmtDuration(timeInfo.eta)}
        </div>
      )}
    </div>
  )
}