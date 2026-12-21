import { forwardRef } from 'react'
import { Search } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import type { Health, PageState } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { HEALTH_META, HEALTH_ORDER, STATE_META, STATE_ORDER, type Tone } from './statusLabels'
import type { GroupMode } from './taskFilters'

interface Props {
  total: number
  stateCounts: Record<PageState, number>
  healthCounts: Record<Health, number>
  state: PageState | null
  health: Health | null
  onState: (state: PageState | null) => void
  onHealth: (health: Health | null) => void
  group: GroupMode
  onGroup: (group: GroupMode) => void
  query: string
  onQuery: (query: string) => void
}

const TONE_ACTIVE: Record<Tone, string> = {
  bad: 'border-destructive bg-destructive/15',
  warn: 'border-amber-500 bg-amber-500/15',
  unknown: 'border-foreground/60 bg-muted',
  ok: 'border-emerald-500 bg-emerald-500/15',
  active: 'border-primary bg-primary/15',
  muted: 'border-foreground/40 bg-muted',
}

function CountButton({ label, count, tone, active, onClick, testId }: { label: string; count: number; tone: Tone; active: boolean; onClick: () => void; testId: string }) {
  return (
    <button
      type="button"
      aria-pressed={active}
      data-testid={testId}
      onClick={onClick}
      className={cn(
        'inline-flex items-center gap-1 rounded-md border px-2 py-1 text-xs transition-colors hover:bg-accent',
        active ? TONE_ACTIVE[tone] : 'border-border',
        !active && count === 0 && 'text-muted-foreground',
      )}
    >
      {label} <span className="tabular-nums font-semibold">{count}</span>
    </button>
  )
}

/** 配置状态与今日运行两组计数：每个计数可点，两组同时选时取交集；再点取消。 */
export const StatusFilterBar = forwardRef<HTMLInputElement, Props>(function StatusFilterBar(
  { total, stateCounts, healthCounts, state, health, onState, onHealth, group, onGroup, query, onQuery },
  searchRef,
) {
  return (
    <section aria-label="筛选" className="space-y-2 rounded-lg border bg-card p-3" data-testid="st-filter-bar">
      <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="配置状态">
        <span className="mr-1 text-xs text-muted-foreground">配置状态</span>
        <CountButton label="全部" count={total} tone="muted" active={state === null} onClick={() => onState(null)} testId="st-filter-state-all" />
        {STATE_ORDER.map((key) => (
          <CountButton
            key={key}
            label={STATE_META[key].label}
            count={stateCounts[key]}
            tone={STATE_META[key].tone}
            active={state === key}
            onClick={() => onState(state === key ? null : key)}
            testId={`st-filter-state-${key}`}
          />
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="今日运行">
        <span className="mr-1 text-xs text-muted-foreground">今日运行</span>
        {HEALTH_ORDER.filter((key) => key !== 'unreadable' || healthCounts[key] > 0 || health === key).map((key) => (
          <CountButton
            key={key}
            label={HEALTH_META[key].label}
            count={healthCounts[key]}
            tone={HEALTH_META[key].tone}
            active={health === key}
            onClick={() => onHealth(health === key ? null : key)}
            testId={`st-filter-health-${key}`}
          />
        ))}
        <span className="ml-auto flex flex-wrap items-center gap-2">
          <label className="flex items-center gap-1 text-xs text-muted-foreground">
            分组
            <Select aria-label="分组" value={group} onChange={(event) => onGroup(event.target.value as GroupMode)}>
              <option value="none">无</option>
              <option value="chain">业务链</option>
              <option value="period">时段</option>
            </Select>
          </label>
          <span className="relative">
            <Search className="pointer-events-none absolute left-2 top-1/2 size-3 -translate-y-1/2 text-muted-foreground" aria-hidden />
            <Input
              ref={searchRef}
              type="search"
              aria-label="搜索任务"
              placeholder="搜索批次、任务名、物理名、原因（/）"
              value={query}
              onChange={(event) => onQuery(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === 'Escape') onQuery('')
              }}
              className="h-7 w-64 pl-7 text-xs"
            />
          </span>
        </span>
      </div>
    </section>
  )
})
