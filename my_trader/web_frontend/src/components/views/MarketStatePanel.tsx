import { Gauge } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fields } from '@/lib/marketStateApi'
import { useMarketSnapshot } from '@/hooks/useMarketSnapshot'
import { SNAPSHOT_LABELS, snapshotNumber, snapshotText, uStateLabel } from './MarketStatePanel.helpers'

export function MarketStatePanel({ onOpenMarketState }: { onOpenMarketState?: () => void }) {
  const { snapshot, state } = useMarketSnapshot(null, true)
  const budget = fields(snapshot?.R)
  const uncertainty = fields(snapshot?.uncertainty)?.u_state

  return (
    <Card className="mb-3">
      <CardHeader className="flex-row items-center justify-between gap-2 space-y-0 py-2.5">
        <CardTitle className="flex items-center gap-2 text-sm">
          <Gauge aria-hidden className="h-4 w-4 text-muted-foreground" />
          市场状态中枢
        </CardTitle>
        {onOpenMarketState && <Button size="sm" variant="outline" onClick={onOpenMarketState}>打开市场自适应</Button>}
      </CardHeader>
      <CardContent className="flex flex-wrap gap-x-4 gap-y-1 pb-3 pt-0 text-xs text-muted-foreground" aria-live="polite">
        {snapshot && <>
          <span>{snapshot.date}</span>
          <span>档位 {snapshotText(budget?.stage)}</span>
          <span>影子风险预算系数 {snapshotNumber(budget?.r_eff)}</span>
          <span>{uStateLabel(typeof uncertainty === 'string' ? uncertainty : undefined)}</span>
        </>}
        {state !== 'ok' && <span>{snapshot ? '更新失败 · ' : ''}{SNAPSHOT_LABELS[state]}</span>}
      </CardContent>
    </Card>
  )
}
