import { useEffect, useRef, useState, useMemo } from 'react'
import type { QuoteData, Level2Metrics } from '@/types'
import { useAppStore } from '@/stores/app'
import { fmt, fmtVol } from '@/lib/format'
import { cn } from '@/lib/utils'

interface Props {
  quote: QuoteData | undefined
  onPriceClick?: (price: number) => void
}

export function DepthPanel({ quote, onPriceClick }: Props) {
  const l2Metrics = useAppStore((s) => (quote ? s.l2Metrics.get(quote.instrument_id) : undefined))
  const [bidFlash, setBidFlash] = useState(false)
  const [askFlash, setAskFlash] = useState(false)
  const [priceFlash, setPriceFlash] = useState(false)
  const lastBidRef = useRef<number | null>(null)
  const lastAskRef = useRef<number | null>(null)
  const lastPriceRef = useRef<number | null>(null)
  const lastInstRef = useRef<string | null>(null)
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const mountedRef = useRef(true)

  const bidPrice = quote?.bid_price ?? null
  const bidSize = quote?.bid_size ?? null
  const askPrice = quote?.ask_price ?? null
  const askSize = quote?.ask_size ?? null
  const lastPrice = quote?.last_price ?? null

  useEffect(() => {
    if (!quote) {
      lastInstRef.current = null
      lastBidRef.current = null
      lastAskRef.current = null
      lastPriceRef.current = null
      return
    }
    if (lastInstRef.current !== quote.instrument_id) {
      lastInstRef.current = quote.instrument_id
      lastBidRef.current = bidPrice
      lastAskRef.current = askPrice
      lastPriceRef.current = quote.last_price
      return undefined
    }
    let flashBid = false
    let flashAsk = false
    let flashPrice = false
    if (bidPrice !== lastBidRef.current && lastBidRef.current != null) flashBid = true
    if (askPrice !== lastAskRef.current && lastAskRef.current != null) flashAsk = true
    if (quote.last_price !== lastPriceRef.current && lastPriceRef.current != null) flashPrice = true
    if (flashBid || flashAsk || flashPrice) {
      if (flashBid) setBidFlash(true)
      if (flashAsk) setAskFlash(true)
      if (flashPrice) setPriceFlash(true)
      if (timerRef.current) clearTimeout(timerRef.current)
      timerRef.current = setTimeout(() => {
        timerRef.current = null
        if (mountedRef.current) {
          setBidFlash(false)
          setAskFlash(false)
          setPriceFlash(false)
        }
      }, 420)
    }
    lastBidRef.current = bidPrice
    lastAskRef.current = askPrice
    lastPriceRef.current = quote.last_price
    return undefined
    // K2-098: 比较了 last_price 就必须把它纳入 deps —— 否则同对象原地更新
    // (bid/ask 未变仅 last_price 变) 时 effect 不重跑, 价格闪烁丢失。
  }, [quote, bidPrice, askPrice, lastPrice])

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      if (timerRef.current) {
        clearTimeout(timerRef.current)
        timerRef.current = null
      }
    }
  }, [])

  const spreadInfo = useMemo(() => {
    // K2-097: NaN 守卫 —— NaN<=0 / NaN 比较均为 false, 会穿透原守卫算出 NaN bps
    if (bidPrice == null || askPrice == null) return null
    if (!Number.isFinite(bidPrice) || !Number.isFinite(askPrice)) return null
    if (bidPrice <= 0 || askPrice <= 0 || askPrice <= bidPrice) return null
    const spread = askPrice - bidPrice
    const mid = (askPrice + bidPrice) / 2
    const bps = (spread / mid) * 10000
    const tone = bps < 5 ? 'text-up' : bps > 30 ? 'text-down' : 'text-amber-500'
    return { spread, bps, tone, mid }
  }, [bidPrice, askPrice])

  if (!quote) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        等待行情...
      </div>
    )
  }

  const change = (quote.pre_close != null && quote.last_price != null) ? quote.last_price - quote.pre_close : 0
  const changeClass = change > 0 ? 'text-up' : change < 0 ? 'text-down' : ''

  return (
    <div className="flex h-full flex-col px-2 py-1">
      <div className="mb-1 flex items-center gap-1.5 text-[11px] text-muted-foreground">
        <span>L1 盘口</span>
      </div>

      <div className="flex-1 overflow-y-auto font-mono text-[11px] tabular-nums">
        {/* 卖一 */}
        <button
          type="button"
          onClick={() => askPrice != null && onPriceClick?.(askPrice)}
          aria-label={`卖一 ${fmt(askPrice)} ${fmtVol(askSize)}`}
          className={cn(
            'relative grid w-full grid-cols-[28px_minmax(60px,1fr)_70px] items-center gap-1.5 rounded px-1 py-1.5 text-left transition-colors',
            'hover:bg-muted',
            askFlash && 'bg-down/15',
          )}
        >
          <span className="text-muted-foreground">卖一</span>
          <span className="text-down">{fmt(askPrice)}</span>
          <span className="text-right text-muted-foreground">{fmtVol(askSize)}</span>
        </button>

        {/* 最新价 */}
        <div className="my-1.5 border-y border-border py-1">
          <div className="flex items-center justify-center">
            <span className={cn('text-base font-bold', changeClass, priceFlash && 'bg-primary/10 rounded px-1')}>
              {fmt(quote.last_price)}
            </span>
          </div>
          {spreadInfo && (
            <div className="mt-0.5 flex items-center justify-center gap-1 font-mono text-[9px]">
              <span className="text-muted-foreground">spread</span>
              <span className={cn('font-semibold tabular-nums', spreadInfo.tone)}>
                {spreadInfo.spread.toFixed(3)}
              </span>
              <span className={cn('tabular-nums', spreadInfo.tone)}>
                ({spreadInfo.bps.toFixed(1)}bps)
              </span>
            </div>
          )}
        </div>

        {/* 买一 */}
        <button
          type="button"
          onClick={() => bidPrice != null && onPriceClick?.(bidPrice)}
          aria-label={`买一 ${fmt(bidPrice)} ${fmtVol(bidSize)}`}
          className={cn(
            'relative grid w-full grid-cols-[28px_1fr_70px] items-center gap-1.5 rounded px-1 py-1.5 text-left transition-colors',
            'hover:bg-muted',
            bidFlash && 'bg-up/15',
          )}
        >
          <span className="text-muted-foreground">买一</span>
          <span className="text-up">{fmt(bidPrice)}</span>
          <span className="text-right text-muted-foreground">{fmtVol(bidSize)}</span>
        </button>
      </div>

      {/* L2 Metrics 可选区域 */}
      <L2MetricsBlock l2={l2Metrics} />

      {/* 页脚 */}
      <div className="mt-1 flex justify-between border-t border-dashed border-border pt-1 font-mono text-[10px] text-muted-foreground">
        <span>涨停 <b className="ml-0.5 font-semibold text-up">{fmt(quote.upper_limit)}</b></span>
        <span>跌停 <b className="ml-0.5 font-semibold text-down">{fmt(quote.lower_limit)}</b></span>
        <span>昨收 <b className="ml-0.5 font-semibold">{fmt(quote.pre_close)}</b></span>
      </div>
    </div>
  )
}

function L2MetricsBlock({ l2 }: { l2: Level2Metrics | undefined }) {
  if (!l2) return null

  const obiClass = l2.obi_top5 > 0.5 ? 'text-up' : l2.obi_top5 < -0.5 ? 'text-down' : 'text-muted-foreground'
  const ratioClass = l2.bid_ask_ratio > 1 ? 'text-up' : l2.bid_ask_ratio < 1 ? 'text-down' : 'text-muted-foreground'
  const spreadClass = l2.spread_bps < 5 ? 'text-up' : l2.spread_bps > 30 ? 'text-down' : 'text-amber-500'

  return (
    <div className="mt-1 border-t border-dashed border-border pt-1 font-mono text-[10px] text-muted-foreground">
      <div className="flex justify-between gap-2">
        <span>
          OBI<span className={cn('ml-0.5 font-semibold', obiClass)}>{l2.obi_top5.toFixed(3)}</span>
        </span>
        <span>
          委比<span className={cn('ml-0.5 font-semibold', ratioClass)}>{l2.bid_ask_ratio.toFixed(2)}</span>
        </span>
        <span>
          spread<span className={cn('ml-0.5 font-semibold', spreadClass)}>{l2.spread_bps.toFixed(1)}bps</span>
        </span>
      </div>
      {l2.wall_price_bid != null && l2.wall_size_bid > 0 && (
        <div className="mt-0.5 text-up">
          买墙 L{l2.wall_level_bid}: {fmt(l2.wall_price_bid)} × {fmtVol(l2.wall_size_bid)}
        </div>
      )}
      {l2.wall_price_ask != null && l2.wall_size_ask > 0 && (
        <div className="mt-0.5 text-down">
          卖墙 L{l2.wall_level_ask}: {fmt(l2.wall_price_ask)} × {fmtVol(l2.wall_size_ask)}
        </div>
      )}
    </div>
  )
}
