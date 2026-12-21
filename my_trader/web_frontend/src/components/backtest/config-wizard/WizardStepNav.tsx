import { Check } from 'lucide-react'
import { cn } from '@/lib/utils'

/**
 * 2026-08-04（N-P2-1 行数棘轮修复）：从 ConfigWizard.tsx 抽出的左侧步骤导航栏。
 * ConfigWizard 因 #2964 增至 546 行超过 540 上限，按 ComparisonView /
 * ScheduleCreateForm 同模式先例抽为同域子组件（装配根仅保留装配逻辑）。
 *
 * 包含：步骤进度列表（已完成步骤可回跳）+ 实时配置摘要。
 */

export interface WizardStepNavProps {
  steps: ReadonlyArray<{ key: string; label: string }>
  /** 当前步骤索引 */
  step: number
  /** E-P3-2: 已完成步骤可点击回跳；未到达步骤禁用（保持步骤校验语义） */
  onStepSelect: (index: number) => void
  /** 实时配置摘要：第 4 步也能看到第 1 步选了什么，减少来回翻 */
  summaryRows: Array<[string, string]>
}

export function WizardStepNav({ steps, step, onStepSelect, summaryRows }: WizardStepNavProps) {
  return (
    <nav
      data-testid="wizard-step-nav"
      className="hidden w-44 shrink-0 flex-col gap-4 overflow-y-auto border-r p-3 sm:flex"
    >
      <ol className="space-y-1" aria-label="回测配置步骤进度">
        {steps.map((s, i) => (
          <li key={s.key} aria-current={i === step ? 'step' : undefined}>
            <button
              type="button"
              disabled={i >= step}
              onClick={() => { if (i < step) onStepSelect(i) }}
              aria-label={`${s.label}${i < step ? '（已完成，点击返回）' : i === step ? '（当前）' : ''}`}
              className={cn(
                'flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-xs transition-colors',
                i < step
                  ? 'cursor-pointer text-foreground hover:bg-accent'
                  : i === step
                    ? 'bg-primary/10 font-medium text-primary'
                    : 'cursor-default text-muted-foreground',
              )}
            >
              <span
                className={cn(
                  'flex h-6 w-6 shrink-0 items-center justify-center rounded-full text-[var(--bt-font-xs)] font-medium',
                  i < step
                    ? 'bg-primary text-primary-foreground'
                    : i === step
                      ? 'border-2 border-primary text-primary'
                      : 'border-2 border-input',
                )}
              >
                {i < step ? <Check className="h-3.5 w-3.5" /> : i + 1}
              </span>
              {s.label}
            </button>
          </li>
        ))}
      </ol>
      <div
        data-testid="wizard-summary"
        className="space-y-1.5 rounded-md border bg-muted/30 p-2"
      >
        <div className="text-[var(--bt-font-xs)] font-semibold uppercase tracking-wider text-muted-foreground">
          配置摘要
        </div>
        {summaryRows.map(([label, value]) => (
          <div key={label} className="flex items-baseline justify-between gap-2 text-[var(--bt-font-xs)]">
            <span className="shrink-0 text-muted-foreground">{label}</span>
            <span className="truncate text-right" title={value}>{value}</span>
          </div>
        ))}
      </div>
    </nav>
  )
}
