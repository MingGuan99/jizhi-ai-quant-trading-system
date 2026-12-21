import { Button } from '@/components/ui/button'
import { cn } from '@/lib/utils'
import { fmtBeijing, type TimeValue } from './beijingTime'
import { expiryChoices, type ExpiryChoice, type ExpiryChoiceId, type HoldScope } from './holdTime'

/**
 * 到期时刻快捷项：不让人手输时间。所选项的绝对时刻（北京时间）写在按钮下方，
 * 「下一交易日」一项由后端按交易日历取默认值，所以只写说明。
 */
export function ExpiryQuickPicks({
  scope,
  now,
  value,
  onChange,
}: {
  scope: HoldScope
  now: TimeValue
  value: ExpiryChoiceId
  onChange: (choice: ExpiryChoice) => void
}) {
  const choices = expiryChoices(scope, now)
  const selected = choices.find((item) => item.id === value)
  return (
    <div className="space-y-1" data-testid="expiry-picks">
      <div role="group" aria-label="到期时刻" className="flex flex-wrap gap-1.5">
        {choices.map((choice) => (
          <Button
            key={choice.id}
            type="button"
            size="sm"
            variant={choice.id === value ? 'default' : 'outline'}
            aria-pressed={choice.id === value}
            disabled={Boolean(choice.disabledReason)}
            title={choice.disabledReason}
            data-choice={choice.id}
            className={cn('h-7 text-xs')}
            onClick={() => onChange(choice)}
          >
            {choice.label}
          </Button>
        ))}
      </div>
      <p className="text-xs text-muted-foreground" data-testid="expiry-picks-summary">
        {selected === undefined
          ? '未选择到期时刻'
          : selected.expiresAt === null
            ? '到期时刻由后端按交易日历取默认值（下一交易日北京时间 24:00，最长 7 天）'
            : `到期：${fmtBeijing(selected.expiresAt)}（北京时间）`}
      </p>
      {choices.some((item) => item.disabledReason) ? (
        <p className="text-xs text-muted-foreground">灰色项已不可选，悬停可见原因。</p>
      ) : null}
    </div>
  )
}
