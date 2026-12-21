import { Plus, Trash2 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { Input } from '@/components/ui/input'
import {
  ACCOUNT_OPTIONS,
  BOOK_OPTIONS,
  CURRENCY_OPTIONS,
  OMS_OPTIONS,
} from '../stepAdvancedOptions'

export type ExtraVenue = {
  name: string
  oms_type: string
  account_type: string
  book_type: string
  currency: string
  commission_rate?: number
  slippage?: number
  stamp_tax?: number
}

interface ExtraVenuesSectionProps {
  extraVenues?: ExtraVenue[]
  onExtraVenuesChange: (venues: ExtraVenue[]) => void
}

/** 多账户（额外 venue）配置.
 *
 * GAP-08：每项 name 映射为 NT BacktestEngine.add_venue 的唯一 Venue 身份。
 */
export function ExtraVenuesSection({
  extraVenues,
  onExtraVenuesChange,
}: ExtraVenuesSectionProps) {
  // A2-1（2026-07-24）：标题改由 StepAdvanced 的 CollapsibleSection 折叠头承担
  return (
    <div className="space-y-3">
      <p className="text-xs text-muted-foreground">额外 venue 仅在提供明确名称后注册到 NT BacktestEngine。</p>
      <div className="flex items-center justify-end">
        <Button
          variant="outline"
          size="sm"
          className="h-6 text-xs px-2"
          onClick={() =>
            onExtraVenuesChange([
              ...(extraVenues ?? []),
              { name: `SIM${(extraVenues?.length ?? 0) + 1}`, oms_type: 'NETTING', account_type: 'CASH', book_type: 'L1_MBP', currency: 'CNY' },
            ])
          }
        >
          <Plus className="h-3 w-3 mr-1" />
          添加账户
        </Button>
      </div>
      {(extraVenues ?? []).map((v, i) => (
        <div key={i} className="rounded-lg border border-input p-3 space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-muted-foreground">账户 {i + 1} · {v.name}</span>
            <Button
              variant="ghost"
              size="icon"
              className="h-6 w-6 text-muted-foreground hover:text-destructive"
              onClick={() => {
                const next = [...(extraVenues ?? [])]
                next.splice(i, 1)
                onExtraVenuesChange(next)
              }}
            >
              <Trash2 className="h-3 w-3" />
            </Button>
          </div>
          <div className="space-y-1">
            <label htmlFor={`ev-${i}-name`} className="text-[var(--bt-font-xs)] text-muted-foreground">Venue 名称</label>
            <Input
              id={`ev-${i}-name`}
              value={v.name}
              maxLength={20}
              onChange={(e) => {
                const next = [...(extraVenues ?? [])]
                next[i] = { ...next[i], name: e.target.value.toUpperCase().replace(/[^A-Z0-9_]/g, '') }
                onExtraVenuesChange(next)
              }}
              placeholder="SIM1"
            />
          </div>
          <div className="grid grid-cols-2 gap-2">
            <div className="space-y-1">
              <label htmlFor={`ev-${i}-oms`} className="text-[var(--bt-font-xs)] text-muted-foreground">OMS</label>
              <Select
                id={`ev-${i}-oms`}
                options={OMS_OPTIONS}
                value={v.oms_type}
                onChange={(e) => {
                  const next = [...(extraVenues ?? [])]
                  next[i] = { ...next[i], oms_type: e.target.value }
                  onExtraVenuesChange(next)
                }}
                className="w-full"
              />
            </div>
            <div className="space-y-1">
              <label htmlFor={`ev-${i}-account`} className="text-[var(--bt-font-xs)] text-muted-foreground">账户</label>
              <Select
                id={`ev-${i}-account`}
                options={ACCOUNT_OPTIONS}
                value={v.account_type}
                onChange={(e) => {
                  const next = [...(extraVenues ?? [])]
                  next[i] = { ...next[i], account_type: e.target.value }
                  onExtraVenuesChange(next)
                }}
                className="w-full"
              />
            </div>
            <div className="space-y-1">
              <label htmlFor={`ev-${i}-book`} className="text-[var(--bt-font-xs)] text-muted-foreground">订单簿</label>
              <Select
                id={`ev-${i}-book`}
                options={BOOK_OPTIONS}
                value={v.book_type}
                onChange={(e) => {
                  const next = [...(extraVenues ?? [])]
                  next[i] = { ...next[i], book_type: e.target.value }
                  onExtraVenuesChange(next)
                }}
                className="w-full"
              />
            </div>
            <div className="space-y-1">
              <label htmlFor={`ev-${i}-currency`} className="text-[var(--bt-font-xs)] text-muted-foreground">币种</label>
              <Select
                id={`ev-${i}-currency`}
                options={CURRENCY_OPTIONS}
                value={v.currency}
                onChange={(e) => {
                  const next = [...(extraVenues ?? [])]
                  next[i] = { ...next[i], currency: e.target.value }
                  onExtraVenuesChange(next)
                }}
                className="w-full"
              />
            </div>
          </div>
        </div>
      ))}
    </div>
  )
}
