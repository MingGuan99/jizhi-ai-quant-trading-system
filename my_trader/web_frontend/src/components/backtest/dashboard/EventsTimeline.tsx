import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { ScrollArea } from '@/components/ui/scroll-area'
import { cn } from '@/lib/utils'
import { normalizeTimestamp, getSideLabel } from '@/lib/format'
import { formatBacktestTimestamp as formatTime } from '@/components/backtest/shared/backtestFormat'
import type { BacktestResult } from '../shared/types'

interface EventsTimelineProps {
  result: BacktestResult
}

// MED-13 修复 (2026-07-16): 限制单次渲染的最大事件数, 避免万级成交记录一次性挂载导致 DOM 卡顿.
// 参考 TradeAnalysis.tsx 的 MAX_RENDER_TRADES 折叠模式.
const MAX_RENDER_EVENTS = 200

export function EventsTimeline({ result }: EventsTimelineProps) {
  const trades = result.trades ?? []

  if (trades.length === 0) {
    return (
      <Card>
        <CardHeader className="pb-2">
          <CardTitle className="text-xs">事件时间线</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] items-center justify-center rounded border text-sm text-muted-foreground">
            暂无交易事件
          </div>
        </CardContent>
      </Card>
    )
  }

  // I1-069: 秒/毫秒混源时按原始值排序错乱 —— 统一 normalizeTimestamp 后再排
  const sorted = [...trades].sort((a, b) => normalizeTimestamp(a.time) - normalizeTimestamp(b.time))
  const visible = sorted.slice(0, MAX_RENDER_EVENTS)
  const hidden = sorted.length - visible.length

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">事件时间线 ({sorted.length})</CardTitle>
      </CardHeader>
      <CardContent>
        <ScrollArea className="h-80">
          <div className="space-y-0.5">
            {visible.map((t, i) => (
              <div
                key={i}
                className="flex items-center gap-2 rounded px-2 py-1.5 hover:bg-muted/30"
              >
                <div
                  className={cn(
                    'h-2 w-2 flex-shrink-0 rounded-full',
                    t.side === 'BUY' ? 'bg-up' : 'bg-down',
                  )}
                />
                <span className="font-mono text-[var(--bt-font-sm)] text-muted-foreground w-36 flex-shrink-0">
                  {formatTime(t.time)}
                </span>
                <span
                  className={cn(
                    'text-[var(--bt-font-sm)] font-semibold w-10 flex-shrink-0',
                    t.side === 'BUY' ? 'text-up' : 'text-down',
                  )}
                >
                  {getSideLabel(t.side)}
                </span>
                <span className="font-mono text-[var(--bt-font-sm)] w-16 flex-shrink-0 text-right">
                  {t.price.toFixed(2)}
                </span>
                <span className="font-mono text-[var(--bt-font-sm)] w-14 flex-shrink-0 text-right text-muted-foreground">
                  {t.quantity}
                </span>
                <span className="font-mono text-[var(--bt-font-sm)] text-muted-foreground truncate">
                  {t.symbol}
                </span>
              </div>
            ))}
            {hidden > 0 && (
              <div className="px-2 py-1 text-[var(--bt-font-sm)] text-muted-foreground">
                仅显示前 {MAX_RENDER_EVENTS} 条事件 (共 {sorted.length} 条)
              </div>
            )}
          </div>
        </ScrollArea>
      </CardContent>
    </Card>
  )
}