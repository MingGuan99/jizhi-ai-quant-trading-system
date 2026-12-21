import { memo, useMemo } from 'react'
import { cn } from '@/lib/utils'
import type { QuoteData, AggregatedTier } from '@/types'
import { useAppStore } from '@/stores/app'
import { fmt, fmtVol } from '@/lib/format'

function safeMaxVol(vols: AggregatedTier[]): number {
  if (!vols || vols.length === 0) return 1
  let max = 1
  for (const v of vols) { if (v.agg_vol > max) max = v.agg_vol }
  return max
}

// 判定盘口源:level_range 形如 "1-1","2-2"... 表示 L1 5档直显
// (QMT MiniQMT / 华鑫 L1);形如 "1-2","3-4"... 表示 L2 10→5 聚合(华鑫 L2)。
// 后端 aggregator.py 已经按输入档数自动切换 group_size,本组件只做展示侧识别。
function isL1Passthrough(tiers: AggregatedTier[]): boolean {
  if (!tiers || tiers.length === 0) return false
  const first = tiers[0]?.level_range ?? ''
  // "1-1" / "2-2" / ... 形态:首尾相同
  const parts = first.split('-')
  return parts.length === 2 && parts[0] === parts[1]
}

interface Props {
  quote: QuoteData | undefined
}

export function Level2Panel({ quote }: Props) {
  const l2Agg = useAppStore((s) => (quote ? s.l2Aggregated.get(quote.instrument_id) : undefined))

  const bidMaxVol = useMemo(() => safeMaxVol(l2Agg?.bid_tiers ?? []), [l2Agg?.bid_tiers])
  const askMaxVol = useMemo(() => safeMaxVol(l2Agg?.ask_tiers ?? []), [l2Agg?.ask_tiers])
  const isL1 = useMemo(
    () => isL1Passthrough(l2Agg?.bid_tiers ?? l2Agg?.ask_tiers ?? []),
    [l2Agg?.bid_tiers, l2Agg?.ask_tiers],
  )

  if (!quote) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        选择标的以查看 Level2 聚合盘口
      </div>
    )
  }

  if (!l2Agg || (l2Agg.bid_tiers.length === 0 && l2Agg.ask_tiers.length === 0)) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-1 text-xs text-muted-foreground">
        <span>等待 Level2 数据…</span>
        <span className="text-[10px] opacity-60">5档聚合盘口 (K-匿名性 K≥2)</span>
      </div>
    )
  }

  return (
    <div className="flex h-full flex-col px-1.5 py-1">
      <div className="mb-1 flex items-center gap-1.5 text-[11px] text-muted-foreground">
        <span>{isL1 ? 'L1 盘口' : 'L2 聚合盘口'}</span>
        <span className="rounded-sm border border-amber-500/40 bg-amber-500/20 px-1 py-0.5 text-[9px] font-bold text-amber-400">5档</span>
        {!isL1 && (
          <span className="rounded-sm border border-blue-500/40 bg-blue-500/15 px-1 py-0.5 text-[9px] font-bold text-blue-400">K≥2</span>
        )}
      </div>

      <div className="flex-1 overflow-y-auto font-mono text-[10px] tabular-nums">
        {/* 卖盘聚合档 (倒序：Tier5 → Tier1) */}
        {[...l2Agg.ask_tiers].reverse().map((t, displayIdx) => {
          const origIdx = l2Agg.ask_tiers.length - 1 - displayIdx
          const isWall = (origIdx + 1) === l2Agg.ask_wall_tier
          return (
            <TierRow
              key={`a${t.level_range}`}
              tier={t}
              direction="ask"
              isWall={isWall}
              maxAggVol={askMaxVol}
            />
          )
        })}

        {/* 中间分隔 */}
        <div className="my-1 border-y border-border py-0.5 text-center text-[9px] text-muted-foreground">
          <ObiIndicator obi={l2Agg.obi_fast} />
        </div>

        {/* 买盘聚合档 (Tier1 → Tier5) */}
        {l2Agg.bid_tiers.map((t, idx) => {
          const isWall = (idx + 1) === l2Agg.bid_wall_tier
          return (
            <TierRow
              key={`b${t.level_range}`}
              tier={t}
              direction="bid"
              isWall={isWall}
              maxAggVol={bidMaxVol}
            />
          )
        })}
      </div>

      <div className="mt-1 border-t border-dashed border-border pt-0.5 text-center text-[9px] text-muted-foreground">
        {isL1 ? 'L1 公开 5 档行情 · 实时直显' : '聚合区间 K≥2 · 不可逆降维'}
      </div>
    </div>
  )
}

interface TierRowProps {
  tier: AggregatedTier
  direction: 'bid' | 'ask'
  isWall: boolean
  maxAggVol: number
}

const TierRow = memo(function TierRow({ tier, direction, isWall, maxAggVol }: TierRowProps) {
  const volPct = ((tier.agg_vol || 0) / maxAggVol) * 100
  const colorClass = direction === 'bid' ? 'text-up' : 'text-down'
  const bgClass = direction === 'bid' ? 'bg-up/10' : 'bg-down/10'

  return (
    <div
      className={cn(
        'relative grid w-full grid-cols-[22px_1fr_28px] items-center gap-1 rounded px-1 py-[1px]',
        isWall && 'ring-1 ring-amber-500/30',
      )}
    >
      <span
        className={cn('absolute inset-y-0 right-0', bgClass)}
        style={{ width: `${volPct}%` }}
      />
      <span className="relative text-muted-foreground">T{tier.level_range}</span>
      <span className={cn('relative', colorClass)}>{fmt(tier.mid_price)}</span>
      <span className="relative text-right text-muted-foreground">{fmtVol(tier.agg_vol)}</span>
    </div>
  )
})

const ObiIndicator = memo(function ObiIndicator({ obi }: { obi: number }) {
  if (!Number.isFinite(obi)) {
    obi = 0
  }
  const pct = ((obi + 1) / 2) * 100
  const clamped = Math.max(0, Math.min(100, pct))

  return (
    <div className="flex items-center justify-center gap-1.5">
      <span className="text-up">买</span>
      <div className="flex h-1.5 w-16 overflow-hidden rounded-full">
        <div className="bg-up/70 transition-all duration-300" style={{ width: `${clamped}%` }} />
        <div className="bg-down/70 transition-all duration-300" style={{ width: `${100 - clamped}%` }} />
      </div>
      <span className="text-down">卖</span>
      <span className={cn('text-[9px] font-semibold', obi > 0 ? 'text-up' : obi < 0 ? 'text-down' : '')}>
        {obi.toFixed(3)}
      </span>
    </div>
  )
})
