import type { PoolNode } from './poolTypes'

function pct(rate: number | null): string {
  if (rate == null) return '—'
  return `${Math.round(rate * 100)}%`
}

export function PoolFunnelBar({
  primary,
  mid,
  high,
  rates,
}: {
  primary?: PoolNode
  mid?: PoolNode
  high?: PoolNode
  rates?: { primary_to_mid: number | null; mid_to_high: number | null }
}) {
  return (
    <div className="border-b px-2 py-1.5 text-[11px] text-muted-foreground">
      初级 {primary?.count ?? 0}
      <span className="mx-1">→</span>
      中级 {mid?.count ?? 0}（{pct(rates?.primary_to_mid ?? null)}）
      <span className="mx-1">→</span>
      高级准入 {high?.admitted_n ?? 0}（{pct(rates?.mid_to_high ?? null)}）
    </div>
  )
}
