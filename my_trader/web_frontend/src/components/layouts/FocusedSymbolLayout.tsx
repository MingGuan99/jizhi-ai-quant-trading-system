import { useState, type CSSProperties } from 'react'
import { Check, Settings, Sun, Moon } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import { KLineChart } from './KLineChart'
import { DepthPanel } from './DepthPanel'
import { OrderEntry } from './OrderEntry'
import {
  DropdownMenu, DropdownMenuTrigger, DropdownMenuContent, DropdownMenuItem,
  DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuShortcut,
} from '@/components/ui/dropdown-menu'
import { TooltipProvider } from '@/components/ui/tooltip'
import {
  fmt, fmtChange, fmtPct, fmtVol, fmtAmt, getInstrumentName,
} from '@/lib/format'
import { useClock } from '@/hooks/useClock'
import { useQuoteChange } from '@/hooks/useQuoteChange'
import { cn } from '@/lib/utils'
import { useFontZoomState } from '@/contexts/font-zoom.hooks'
import { useTheme } from '@/hooks/useTheme'
import { Toaster } from '@/components/ui/sonner'
import type { OrderType } from '@/types'

/**
 * 撕出的副窗口布局：聚焦单一标的，去掉 Sidebar / 自选 / 底部 tab。
 * 留：标的信息条 + K 线 + 五档盘口 + 下单面板。
 * 与 ClassicTraderLayout 共享同一套 fontZoom 机制（读 localStorage）。
 */
export function FocusedSymbolLayout() {
  const quotes = useAppStore((s) => s.quotes)
  const positions = useAppStore((s) => s.positions)
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const connected = useAppStore((s) => s.connected)
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const tradeChannelOptions = useAppStore((s) => s.tradeChannelOptions)
  // 顶栏品牌名根据当前激活通道动态显示(华鑫柜台 / 迅投 MiniQMT / 纸交易),
  // 替代之前硬编码的"华鑫"。匹配不上时退到通用名,避免 UI 上写死单一券商。
  const channelLabel =
    tradeChannelOptions.find((c) => c.id === tradeChannel)?.label
    ?? '极速交易终端'
  const { clock } = useClock()

  const [orderSide, setOrderSide] = useState<'BUY' | 'SELL'>('BUY')
  const [orderPrice, setOrderPrice] = useState('')
  const [orderQty, setOrderQty] = useState(100)
  const [orderType, setOrderType] = useState<OrderType>('LIMIT')

  const { fontZoom, setFontZoom } = useFontZoomState()
  const { theme, toggle: toggleTheme } = useTheme()

  const selectedQuote = selectedInst ? quotes.get(selectedInst) : undefined

  const { change, changePct, changeClass } = useQuoteChange(selectedQuote)

  const isStdZoom = Math.abs(fontZoom - 1) < 1e-6
  const innerScaleStyle: CSSProperties = isStdZoom
    ? {}
    : {
        width: `${100 / fontZoom}%`,
        height: `${100 / fontZoom}%`,
        transform: `scale(${fontZoom})`,
        transformOrigin: 'top left',
      }

  return (
    <TooltipProvider delayDuration={150}>
    <div
      className="fixed inset-0 overflow-hidden bg-background text-foreground"
      style={{ fontFamily: 'var(--font-sans)', fontSize: 12 }}
    >
      <div
        className="grid h-full w-full grid-rows-[36px_1fr] overflow-hidden"
        style={innerScaleStyle}
      >
      <header className="flex items-center gap-3 border-b bg-card px-3 text-xs">
        <span className="font-bold text-primary">{channelLabel}</span>
        {selectedQuote ? (
          <div className="flex items-baseline gap-2 font-mono">
            <span className="text-[11px] text-muted-foreground">{selectedInst}</span>
            <span className="font-semibold">{getInstrumentName(selectedInst)}</span>
            <span className={cn('text-base font-bold tabular-nums', changeClass)}>{fmt(selectedQuote.last_price)}</span>
            <span className={cn('text-xs tabular-nums', changeClass)}>{fmtChange(change)}</span>
            <span className={cn('text-xs tabular-nums', changeClass)}>{fmtPct(changePct)}</span>
            <span className="text-[10px] text-muted-foreground">
              量 {fmtVol(selectedQuote.volume)} 额 {fmtAmt(selectedQuote.turnover)}
            </span>
          </div>
        ) : (
          <span className="text-muted-foreground">等待行情…</span>
        )}
        <div className="ml-auto flex items-center gap-2">
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground" aria-label="设置">
                <Settings className="h-3.5 w-3.5" />
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-48">
              <DropdownMenuLabel>视觉风格</DropdownMenuLabel>
              <DropdownMenuItem onSelect={toggleTheme}>
                {theme === 'dark' ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
                {theme === 'dark' ? '切换亮色模式' : '切换暗色模式'}
              </DropdownMenuItem>
              <DropdownMenuSeparator />
              <DropdownMenuLabel>字体大小</DropdownMenuLabel>
              {([
                { label: '紧凑', value: 0.9 },
                { label: '标准', value: 1.0 },
                { label: '大', value: 1.1 },
                { label: '特大', value: 1.25 },
              ] as const).map((s) => (
                <DropdownMenuItem key={s.value} onSelect={() => setFontZoom(s.value)}>
                  <Check className={cn('h-3.5 w-3.5', Math.abs(fontZoom - s.value) < 0.001 ? 'opacity-100' : 'opacity-0')} />
                  {s.label}
                  <DropdownMenuShortcut>{Math.round(s.value * 100)}%</DropdownMenuShortcut>
                </DropdownMenuItem>
              ))}
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={() => setFontZoom(1)}>
                重置为标准
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <span className="font-mono tabular-nums">{clock}</span>
          <span className={cn(
            'rounded-sm border px-1.5 py-0.5 text-[10px]',
            connected ? 'border-down/40 text-down' : 'border-border text-muted-foreground',
          )}>
            {connected ? '● 在线' : '○ 离线'}
          </span>
        </div>
      </header>

      <div className="grid min-h-0 grid-cols-[1fr_280px]">
        <section className="min-h-0 bg-background">
          <KLineChart
            instrumentId={selectedInst}
            quote={selectedQuote}
          />
        </section>
        <aside className="flex min-h-0 flex-col border-l bg-card">
          <div className="border-b">
            <DepthPanel quote={selectedQuote} onPriceClick={(px) => { if (px != null && isFinite(px) && px > 0) setOrderPrice(fmt(px)) }} />
          </div>
          <OrderEntry
            instrumentId={selectedInst}
            quote={selectedQuote}
            positions={positions}
            side={orderSide}
            setSide={setOrderSide}
            price={orderPrice}
            setPrice={setOrderPrice}
            qty={orderQty}
            setQty={setOrderQty}
            orderType={orderType}
            setOrderType={setOrderType}
          />
        </aside>
      </div>
      </div>
    </div>
    <Toaster />
    </TooltipProvider>
  )
}
