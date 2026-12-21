import type { BacktestResult } from '@/types/backtest'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { TradesTable } from '../shared/TradesTable'

interface TradeAnalysisProps {
  trades: Array<Pick<BacktestResult['trades'][number], 'time' | 'symbol' | 'side' | 'price' | 'quantity'>>
}

export function TradeAnalysis({ trades }: TradeAnalysisProps) {
  return (
    <Card>
      <CardHeader className="pb-2">
        {/* P1-3 美观性修复：标题字号提升到 text-sm（14px，≥11px），更易读 */}
        <CardTitle className="text-sm">交易记录 ({trades.length})</CardTitle>
      </CardHeader>
      <CardContent>
        <TradesTable trades={trades} />
      </CardContent>
    </Card>
  )
}
