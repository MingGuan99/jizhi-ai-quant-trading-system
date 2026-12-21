import { cstDateKey } from '@/lib/format'
import { cstDayStartMs } from '@/lib/format'
import { useMemo, useState } from 'react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { Download, Search, Copy } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import { fmt, getInstrumentName, getSideLabel, nsToDate } from '@/lib/format'
import { cn } from '@/lib/utils'
import { exportToCSV } from '@/lib/export'
import { toast } from 'sonner'
import { useResizableColumns } from '@/lib/useResizableColumns'
import { ColumnResizer, ColumnPickerButton } from '@/lib/resizable-columns'
import { useRowDensity } from '@/contexts/row-density.hooks'

// 时间 / 订单号 / 名称 / 方向 / 数量 / 均价 / 手续费 / 滑点 / 策略
const TRADES_COL_WIDTHS_KEY = 'hx-trades-col-widths-v1'
const DEFAULT_TRADES_COL_WIDTHS: readonly number[] = [120, 100, 200, 60, 70, 70, 70, 70, 80]
const TRADES_COL_LABELS: readonly string[] = ['时间', '订单号', '名称', '方向', '数量', '均价', '手续费', '滑点', '策略']

export function TradesView() {
  const orders = useAppStore((s) => s.orders)
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const setSelectedInstrument = useAppStore((s) => s.setSelectedInstrument)
  const activeAccountId = useAppStore((s) => s.activeAccountId)
  const [query, setQuery] = useState('')
  const [sideFilter, setSideFilter] = useState<string>('all')

  const { gridTemplate: gridCols, startResize, hidden, toggleHidden, showAll } = useResizableColumns(
    TRADES_COL_WIDTHS_KEY,
    DEFAULT_TRADES_COL_WIDTHS,
  )
  const { rowPaddingClass, headerPaddingClass } = useRowDensity()

  const filledOrders = useMemo(() => {
    let trades = orders.filter(
      (o) => o.status === 'FILLED' || o.status === 'PARTIALLY_FILLED',
    )
    // P3 修复：多账户时按当前账户过滤，与 PositionsView 的账户过滤对齐
    if (activeAccountId && activeAccountId !== 'default') {
      trades = trades.filter((o) => (o.account_id || 'default') === activeAccountId)
    }
    if (sideFilter !== 'all') {
      trades = trades.filter((o) => o.side === sideFilter)
    }
    const q = query.trim().toLowerCase()
    if (q) {
      return trades.filter(
        (o) =>
          o.order_id.toLowerCase().includes(q) ||
          o.instrument_id.toLowerCase().includes(q) ||
          getInstrumentName(o.instrument_id).toLowerCase().includes(q) ||
          o.strategy_id.toLowerCase().includes(q),
      )
    }
    return trades
  }, [orders, query, sideFilter, activeAccountId])

  // 滑点热力归一化：所有有 slippage 的成交里最大 |slippage|
  // 行级背景色：slippage < 0（有利）红 / slippage > 0（不利）绿（A 股配色）
  // 与 PositionsView / OrdersView 同款 0~22% opacity
  const heatmapMaxSlippage = useMemo(() => {
    let max = 0
    for (const o of filledOrders) {
      if (o.slippage != null && Number.isFinite(o.slippage)) {
        const abs = Math.abs(o.slippage)
        if (abs > max) max = abs
      }
    }
    return max
  }, [filledOrders])

  const stats = useMemo(() => {
    let totalCommission = 0
    let totalVolume = 0
    let totalTurnover = 0
    let buyCount = 0
    let sellCount = 0
    for (const o of filledOrders) {
      const comm = o.commission ?? 0
      const px = o.avg_fill_price ?? 0
      if (Number.isFinite(comm)) totalCommission += comm
      if (Number.isFinite(o.filled_quantity)) totalVolume += o.filled_quantity
      if (Number.isFinite(px) && Number.isFinite(o.filled_quantity)) {
        totalTurnover += px * o.filled_quantity
      }
      if (o.side === 'BUY') buyCount++
      else if (o.side === 'SELL') sellCount++
    }
    const avgPrice = totalVolume > 0 ? totalTurnover / totalVolume : null
    return { totalCommission, totalVolume, totalTurnover, buyCount, sellCount, avgPrice }
  }, [filledOrders])

  const timelineItems = useMemo(() => {
    if (filledOrders.length <= 3) return []
    const firstTs = nsToDate(filledOrders[0]?.timestamp_ns)
    const refDate = firstTs ? new Date(firstTs) : new Date()
    // P3 修复：时间线是「当日成交时间线」——只取最新成交日的成交，
    // 修复前多日混合时旧日期成交被钳到 0%/100% 两端，时间轴语义错误
    const dayKeyOf = (ts: number) =>
      new Date(ts).toLocaleDateString('en-CA', { timeZone: 'Asia/Shanghai' })
    const latestDayKey = dayKeyOf(refDate.getTime())
    const sameDayOrders = filledOrders.filter(
      (o) => o.timestamp_ns && dayKeyOf(nsToDate(o.timestamp_ns)!.getTime()) === latestDayKey,
    )
    const dayStart = cstDayStartMs(refDate.getTime()) + 570 * 60_000
    const morningEnd = cstDayStartMs(refDate.getTime()) + 690 * 60_000
    const afternoonStart = cstDayStartMs(refDate.getTime()) + 780 * 60_000
    const dayEnd = cstDayStartMs(refDate.getTime()) + 900 * 60_000
    // BUG-T1 修复：A股 9:30-11:30 + 13:00-15:00 共 4h，排除 11:30-13:00 午休，
    // 否则下午成交被拉伸、午休段占据时间轴空间
    const morningMs = morningEnd - dayStart
    const afternoonMs = dayEnd - afternoonStart
    const range = (morningMs + afternoonMs) || 1
    const tradingOffset = (t: number) => {
      if (t <= morningEnd) return Math.max(0, t - dayStart)
      if (t < afternoonStart) return morningMs // 午休时段归到上午末
      return morningMs + (t - afternoonStart)
    }
    return sameDayOrders.slice(0, 50).map((o) => {
      const ts = nsToDate(o.timestamp_ns)
      if (!ts) return null
      const t = ts.getTime()
      const left = Math.max(0, Math.min(100, (tradingOffset(t) / range) * 100))
      return { orderId: o.order_id, ts, left, isBuy: o.side === 'BUY', instrumentId: o.instrument_id, filledQuantity: o.filled_quantity, avgFillPrice: o.avg_fill_price }
    }).filter((x): x is NonNullable<typeof x> => x !== null)
  }, [filledOrders])

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <span className="text-xs font-semibold">成交 ({filledOrders.length})</span>
        <Select
          value={sideFilter}
          onChange={(e) => setSideFilter(e.target.value)}
          options={[
            { value: 'all', label: '全部方向' },
            { value: 'BUY', label: '买入' },
            { value: 'SELL', label: '卖出' },
          ]}
          className="w-24"
        />
        <span className="font-mono text-[10px] text-muted-foreground">
          买入 <b className="text-up">{stats.buyCount}</b>
          {' · '}
          卖出 <b className="text-down">{stats.sellCount}</b>
          {' · '}
          总量 <b className="text-foreground">{stats.totalVolume}</b>
          {' · '}
          {/* P3 修复：均价为买卖双向量加权混合值，标「加权均价」避免误读为单边成交均价 */}
          加权均价 <b className="text-foreground">{stats.avgPrice != null ? stats.avgPrice.toFixed(2) : '—'}</b>
          {' · '}
          手续费 <b className="text-foreground">{stats.totalCommission.toFixed(2)}</b>
        </span>
        <div className="relative ml-auto">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="搜索代码"
            className="h-7 w-36 pl-7 text-xs"
          />
        </div>
        <div className="flex items-center gap-1.5">
          {/* [Phase 3 PR-D] AskAI — 成交分析: TCA / 滑点归因 / 异常 */}
                    <Button
            size="sm"
            variant="outline"
            className="h-6 px-2 text-[10px]"
            onClick={() => {
              try {
                const rows = filledOrders.map((o) => ({
                  时间: nsToDate(o.timestamp_ns)?.toISOString() ?? '',
                  代码: o.instrument_id,
                  方向: o.side,
                  数量: o.filled_quantity,
                  均价: o.avg_fill_price,
                  手续费: o.commission,
                  滑点: o.slippage,
                  策略: o.strategy_id,
                }))
                exportToCSV(rows, `trades-${cstDateKey(Date.now())}.csv`)
              } catch {
                // P3 修复：导出失败给出可见提示（与 PositionsView 同口径）
                toast.error('导出失败，请重试')
              }
            }}
          >
            <Download className="mr-1 h-3 w-3" />
            导出
          </Button>
          <ColumnPickerButton
            labels={TRADES_COL_LABELS}
            hidden={hidden}
            onToggle={toggleHidden}
            onShowAll={showAll}
          />
        </div>
      </div>
      {timelineItems.length > 0 && (
        <div className="border-b bg-card px-3 py-2">
          <div className="mb-1 text-[10px] font-semibold text-muted-foreground">成交时间线</div>
          <div className="relative h-6">
            {timelineItems.map((item) => (
              <div
                key={item.orderId}
                className={cn(
                  'absolute top-0 h-6 w-1 rounded-sm',
                  item.isBuy ? 'bg-up/60' : 'bg-down/60',
                )}
                style={{ left: `${item.left}%` }}
                title={`${item.ts.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })} ${item.instrumentId} ${item.isBuy ? '买' : '卖'} ${item.filledQuantity}@${item.avgFillPrice}`}
              />
            ))}
            <div className="absolute bottom-0 left-0 right-0 flex justify-between text-[8px] text-muted-foreground">
              <span>9:30</span>
              <span>11:30</span>
              <span>13:00</span>
              <span>15:00</span>
            </div>
          </div>
        </div>
      )}
      <div
        className={cn('grid gap-2 border-b bg-muted px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: gridCols }}
      >
        <span className="relative">时间<ColumnResizer onMouseDown={startResize(0)} label="时间" /></span>
        <span className="relative">订单号<ColumnResizer onMouseDown={startResize(1)} label="订单号" /></span>
        <span className="relative">名称<ColumnResizer onMouseDown={startResize(2)} label="名称" /></span>
        <span className="relative">方向<ColumnResizer onMouseDown={startResize(3)} label="方向" /></span>
        <span className="relative text-right">数量<ColumnResizer onMouseDown={startResize(4)} label="数量" /></span>
        <span className="relative text-right">均价<ColumnResizer onMouseDown={startResize(5)} label="均价" /></span>
        <span className="relative text-right">手续费<ColumnResizer onMouseDown={startResize(6)} label="手续费" /></span>
        <span className="relative text-right">滑点<ColumnResizer onMouseDown={startResize(7)} label="滑点" /></span>
        <span>策略</span>
      </div>
      <ScrollArea className="flex-1">
        {filledOrders.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            暂无成交记录
          </div>
        ) : (
          filledOrders.slice(0, 500).map((o) => {
            const ts = nsToDate(o.timestamp_ns)
            const isRowSelected = selectedInst === o.instrument_id
            // 滑点热力背景：与 Positions/Orders 一致，slippage<0 红（有利）/ >0 绿（不利）
            let slippageHeatBg: string | undefined
            if (!isRowSelected && heatmapMaxSlippage > 0 && o.slippage != null && Number.isFinite(o.slippage)) {
              const slip = o.slippage
              const intensity = Math.min(Math.abs(slip) / heatmapMaxSlippage, 1)
              if (intensity > 0) {
                slippageHeatBg = slip < 0
                  ? `rgba(226, 76, 75, ${intensity * 0.22})`
                  : `rgba(16, 185, 122, ${intensity * 0.22})`
              }
            }
            return (
              <div
                key={o.order_id}
                tabIndex={0}
                data-selected={isRowSelected}
                onClick={() => setSelectedInstrument(o.instrument_id)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault()
                    setSelectedInstrument(o.instrument_id)
                  }
                }}
                className={cn(
                  'grid cursor-pointer items-center gap-2 border-b border-border/50 px-3 tabular-nums hover:bg-muted/50',
                  rowPaddingClass,
                  isRowSelected && 'bg-primary/10 ring-1 ring-inset ring-primary/40',
                )}
                style={{ gridTemplateColumns: gridCols, backgroundColor: slippageHeatBg }}
              >
                <span className="font-mono text-[10px] text-muted-foreground">
                  {ts ? ts.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : '—'}
                </span>
                <span className="truncate font-mono text-[10px] text-muted-foreground" title={o.order_id}>
                  <button
                    type="button"
                    className="inline-flex items-center gap-0.5 hover:text-foreground"
                    aria-label={`复制订单号 ${o.order_id}`}
                    onClick={(e) => {
                      e.stopPropagation()
                      // 同 OrdersView：clipboard.writeText 是 async，sync try/catch 抓不到拒绝
                      navigator.clipboard.writeText(o.order_id)
                        .then(() => toast.success('已复制订单号'))
                        .catch(() => toast.error('复制失败'))
                    }}
                  >
                    {o.order_id.slice(-8)}
                    <Copy className="h-2.5 w-2.5 opacity-50" />
                  </button>
                </span>
                <span className="truncate text-[11px]">
                  <span className="text-muted-foreground">{o.instrument_id}</span>
                  <span className="ml-1">{getInstrumentName(o.instrument_id)}</span>
                </span>
                <span className={cn('text-[11px]', o.side === 'BUY' ? 'text-up' : 'text-down')}>
                  {getSideLabel(o.side)}
                </span>
                <span className="text-right font-mono text-[11px]">{fmt(o.filled_quantity, 0)}</span>
                <span className="text-right font-mono text-[11px]">{fmt(o.avg_fill_price)}</span>
                <span className="text-right font-mono text-[11px]">{Number.isFinite(o.commission) ? (o.commission as number).toFixed(2) : '--'}</span>
                <span className={cn('text-right font-mono text-[11px]', Number.isFinite(o.slippage) && (o.slippage as number) > 0 ? 'text-down' : Number.isFinite(o.slippage) && (o.slippage as number) < 0 ? 'text-up' : '')}>
                  {Number.isFinite(o.slippage) ? (o.slippage as number).toFixed(4) : '--'}
                </span>
                <span className="truncate font-mono text-[10px] text-muted-foreground">{o.strategy_id}</span>
              </div>
            )
          })
        )}
      </ScrollArea>
    </div>
  )
}
