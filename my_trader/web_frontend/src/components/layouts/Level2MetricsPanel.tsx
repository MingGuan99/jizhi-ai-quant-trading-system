import { type ReactNode } from 'react'
import type { QuoteData } from '@/types'
import { useAppStore } from '@/stores/app'
import { fmt, fmtVol } from '@/lib/format'
import { cn } from '@/lib/utils'

interface Props {
  quote: QuoteData | undefined
}

export function Level2MetricsPanel({ quote }: Props) {
  const m = useAppStore((s) => (quote ? s.l2Metrics.get(quote.instrument_id) : undefined))

  if (!quote) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        选择标的以查看 Level2 衍生指标
      </div>
    )
  }

  if (!m) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        等待 Level2 衍生指标…
      </div>
    )
  }

  // 档数自适应:5 档源(QMT MiniQMT / 华鑫 L1)下 obi_top5 == obi_top10,
  // 没必要展示重复行;深度斜率需要 n>=3 才有效,n<3 时整组隐藏。
  // levels_used 由后端 compute_all_metrics 显式上报实际输入档数。
  const levels = m.levels_used ?? 0
  const showTop10Row = levels > 5
  const showDepthSlope = levels >= 3
  const sourceLabel = levels > 5 ? `${levels}档` : levels > 0 ? `L1 ${levels}档` : ''

  return (
    <div className="flex h-full flex-col gap-2 overflow-y-auto p-3 font-mono text-[11px] tabular-nums">
      {sourceLabel && (
        <div className="-mb-1 flex items-center justify-end gap-1 text-[9px] text-muted-foreground">
          <span className="rounded-sm border border-amber-500/40 bg-amber-500/20 px-1 py-0.5 font-bold text-amber-400">{sourceLabel}</span>
        </div>
      )}

      <Section title="订单簿不平衡度">
        <MetricRow label={showTop10Row ? 'OBI Top5' : 'OBI 5档'} value={m.obi_top5.toFixed(3)} coloring />
        {showTop10Row && (
          <MetricRow label={`OBI Top${levels}`} value={m.obi_top10.toFixed(3)} coloring />
        )}
        <MetricRow label="OBI Weighted" value={m.obi_weighted.toFixed(3)} coloring />
      </Section>

      <Section title="深度统计">
        <MetricRow label="买方总委量" value={fmtVol(m.total_bid_vol)} />
        <MetricRow label="卖方总委量" value={fmtVol(m.total_ask_vol)} />
        <MetricRow label="委比" value={m.bid_ask_ratio.toFixed(2)} classSuffix={m.bid_ask_ratio > 1 ? 'text-up' : m.bid_ask_ratio < 1 ? 'text-down' : ''} />
        <MetricRow label="买方 VWAP" value={fmt(m.cumulative_vwap_bid)} />
        <MetricRow label="卖方 VWAP" value={fmt(m.cumulative_vwap_ask)} />
      </Section>

      <Section title="大单墙">
        <MetricRow label="买墙价" value={fmt(m.wall_price_bid)} classSuffix="text-up" />
        <MetricRow label="买墙量" value={fmtVol(m.wall_size_bid)} classSuffix="text-up" />
        <MetricRow label="买墙档位" value={`L${m.wall_level_bid}`} />
        <MetricRow label="卖墙价" value={fmt(m.wall_price_ask)} classSuffix="text-down" />
        <MetricRow label="卖墙量" value={fmtVol(m.wall_size_ask)} classSuffix="text-down" />
        <MetricRow label="卖墙档位" value={`L${m.wall_level_ask}`} />
      </Section>

      <Section title="集中度">
        <MetricRow label="买方 HHI" value={m.hhi_bid.toFixed(4)} />
        <MetricRow label="卖方 HHI" value={m.hhi_ask.toFixed(4)} />
        {showDepthSlope && (
          <>
            <MetricRow
              label="买方深度斜率"
              value={m.depth_slope_bid.toFixed(4)}
              hint={`R²=${m.depth_r_squared_bid.toFixed(3)}`}
            />
            <MetricRow
              label="卖方深度斜率"
              value={m.depth_slope_ask.toFixed(4)}
              hint={`R²=${m.depth_r_squared_ask.toFixed(3)}`}
            />
          </>
        )}
      </Section>

      <Section title="价差 & 冲击">
        <MetricRow label="绝对价差" value={fmt(m.spread_abs)} />
        <MetricRow
          label="基点价差"
          value={`${m.spread_bps.toFixed(1)} bps`}
          classSuffix={m.spread_bps < 5 ? 'text-up' : m.spread_bps > 30 ? 'text-down' : 'text-amber-500'}
        />
        <MetricRow label="买入 10w 冲击" value={`${m.impact_buy_10w.toFixed(1)} bps`} classSuffix="text-down" />
        <MetricRow label="卖出 10w 冲击" value={`${m.impact_sell_10w.toFixed(1)} bps`} classSuffix="text-up" />
      </Section>

      <div className="mt-auto text-center text-[9px] text-muted-foreground">
        所有指标均为不可逆聚合变换
      </div>
    </div>
  )
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div>
      <div className="mb-0.5 text-[10px] font-semibold text-muted-foreground">{title}</div>
      <div className="flex flex-col gap-0.5">{children}</div>
    </div>
  )
}

function MetricRow({ label, value, hint, classSuffix, coloring }: {
  label: string
  value: string
  hint?: string
  classSuffix?: string
  coloring?: boolean
}) {
  let cls = classSuffix ?? ''
  if (coloring) {
    const raw = value.trim()
    const v = raw === '' ? NaN : parseFloat(raw)
    if (Number.isFinite(v)) cls = v > 0.2 ? 'text-up' : v < -0.2 ? 'text-down' : ''
    else cls = ''
  }

  return (
    <div className="flex items-center justify-between">
      <span className="text-muted-foreground">{label}</span>
      <span className="flex items-center gap-1">
        <span className={cn('font-semibold', cls || 'text-foreground')}>{value}</span>
        {hint && <span className="text-[9px] opacity-50">{hint}</span>}
      </span>
    </div>
  )
}
