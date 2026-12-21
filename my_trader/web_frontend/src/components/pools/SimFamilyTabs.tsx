import { cn } from '@/lib/utils'
import type { SimAccountRow } from './poolTypes'

export type SimFamily = 'paper' | 'mc' | 'ebb'

const TABS: Array<{ id: SimFamily; label: string; apiFamily: string }> = [
  { id: 'paper', label: 'Paper', apiFamily: 'paper_portfolio' },
  { id: 'mc', label: '动能确认', apiFamily: 'momentum_confirm' },
  { id: 'ebb', label: '退潮', apiFamily: 'ebb' },
]

export function SimFamilyTabs({
  value,
  onChange,
  accounts,
  onViewAccount,
}: {
  value: SimFamily
  onChange: (v: SimFamily) => void
  accounts?: SimAccountRow[]
  onViewAccount?: () => void
}) {
  const family = TABS.find((t) => t.id === value)?.apiFamily
  const rows = (accounts ?? []).filter((a) => a.family === family)
  return (
    <div className="space-y-1 border-b px-2 py-1.5">
      <div className="flex gap-1">
        {TABS.map((t) => (
          <button
            key={t.id}
            type="button"
            className={cn(
              'rounded px-2 py-0.5 text-[11px]',
              value === t.id ? 'bg-primary/10 font-medium' : 'text-muted-foreground',
            )}
            onClick={() => onChange(t.id)}
          >
            {t.label}
          </button>
        ))}
      </div>
      <p className="text-[10px] text-muted-foreground">各户资金独立，合计非组合口径</p>
      {rows.length > 0 ? (
        <ul className="space-y-0.5 text-[10px]">
          {rows.map((a) => (
            <li key={a.id} className="flex justify-between gap-2">
              <span>{a.name}{a.buy_window ? ` · ${a.buy_window}` : ''}</span>
              <span className="tabular-nums text-muted-foreground">{a.positions_n ?? 0} 仓</span>
            </li>
          ))}
        </ul>
      ) : null}
      {value === 'mc' ? (
        <p className="text-[10px] text-muted-foreground">买入窗 09:31–09:35，各系列错开 1 分钟</p>
      ) : null}
      {onViewAccount ? (
        <button type="button" className="rounded border px-1.5 py-0.5 text-[10px]" onClick={onViewAccount}>
          查看仿真账户
        </button>
      ) : null}
    </div>
  )
}
