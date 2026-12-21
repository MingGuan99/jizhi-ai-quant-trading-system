import { cn } from '@/lib/utils'
import type { Tradability } from './poolTypes'

const TONE: Record<string, string> = {
  ok: 'bg-emerald-600/15 text-emerald-700',
  watch: 'bg-amber-500/15 text-amber-700',
  blocked: 'bg-red-600/15 text-red-700',
  unknown: 'bg-muted text-muted-foreground',
}

export function TradabilityCell({ value }: { value: Tradability | null }) {
  const state = value?.state ?? 'unknown'
  const label = value?.label ?? '未知'
  const reason = (value?.reasons ?? []).join('；')
  // 收盘后按当日最后一帧评估时标注口径，避免把「收盘状态」误读成盘中实时。
  const basis = value?.basis === 'close' ? '收盘口径' : ''
  const title = [reason || label, basis].filter(Boolean).join(' · ')
  return (
    <span
      className={cn('inline-flex rounded px-1.5 py-0.5 text-[11px]', TONE[state] ?? TONE.unknown)}
      title={title}
      data-tradability={state}
    >
      {label}
    </span>
  )
}
