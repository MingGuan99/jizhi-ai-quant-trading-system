/**
 * ApprovalRatingSlider — Sprint 3-C (2026-05-19).
 *
 * 0-5 星评分组件; ApprovalsView 审批时挂在 approve 按钮旁,
 * 把 rating 灌给 /api/ai/approvals/{id}/approve, 后端写 FeedbackStore.
 *
 * 受控组件
 * - value=null     —— 未打分; 提交时不写 feedback (避免噪音)
 * - value=0        —— 等价于 null (FeedbackStore.add 跳过)
 * - value=1..5     —— 五档
 *
 * 设计语言对齐 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.8.7:
 *  - 蓝色调 = AI 决策相关; 金色 = 用户评分
 */
import { Star, X } from 'lucide-react'
import { cn } from '@/lib/utils'

interface ApprovalRatingSliderProps {
  value: number | null
  onChange: (value: number | null) => void
  disabled?: boolean
  className?: string
}

const STAR_VALUES: number[] = [1, 2, 3, 4, 5]

export function ApprovalRatingSlider({
  value,
  onChange,
  disabled = false,
  className,
}: ApprovalRatingSliderProps) {
  const filled = value ?? 0

  return (
    <div
      className={cn('flex items-center gap-1', className)}
      role="group"
      aria-label="审批评分 (Sprint 3-C RLHF feedback)"
    >
      <span className="text-[10px] text-muted-foreground">评分:</span>
      {STAR_VALUES.map((v) => {
        const active = v <= filled
        return (
          <button
            key={v}
            type="button"
            disabled={disabled}
            aria-label={`${v} 星`}
            aria-pressed={value === v}
            onClick={() => onChange(v)}
            className={cn(
              'rounded p-0.5 transition-colors disabled:opacity-50',
              active
                ? 'text-amber-500 hover:text-amber-600'
                : 'text-muted-foreground/40 hover:text-amber-400',
            )}
          >
            <Star className={cn('h-3 w-3', active ? 'fill-current' : '')} />
          </button>
        )
      })}
      <button
        type="button"
        disabled={disabled || value === null}
        aria-label="清除评分"
        onClick={() => onChange(null)}
        className={cn(
          'ml-0.5 rounded p-0.5 text-muted-foreground transition-colors',
          'hover:text-destructive disabled:opacity-30',
        )}
      >
        <X className="h-3 w-3" />
      </button>
      <span className="ml-1 w-6 text-[10px] tabular-nums text-muted-foreground">
        {value === null ? '—' : `${value}/5`}
      </span>
    </div>
  )
}
