import { cn } from '@/lib/utils'
import { LANE_LABEL, POOL_LANES, type Lane } from './poolTypes'

export function LaneSwitch({ value, onChange }: { value: Lane; onChange: (lane: Lane) => void }) {
  return (
    <div className="inline-flex min-w-max rounded-lg border bg-muted/50 p-1 shadow-sm" role="tablist" aria-label="股票池泳道">
      {POOL_LANES.map((lane) => (
        <button
          key={lane}
          type="button"
          role="tab"
          aria-selected={value === lane}
          className={cn(
            'rounded-md px-3 py-1.5 text-xs transition-colors',
            value === lane ? 'bg-primary/15 font-semibold text-foreground shadow-sm ring-1 ring-primary/20' : 'text-muted-foreground hover:bg-background/80 hover:text-foreground',
          )}
          onClick={() => onChange(lane)}
        >
          {LANE_LABEL[lane]}
        </button>
      ))}
    </div>
  )
}
