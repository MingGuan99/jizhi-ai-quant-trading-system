import { Select } from '@/components/ui/select'
import { ADJUST_MODE_OPTIONS, FILL_PRICE_MODE_OPTIONS } from '../stepAdvancedOptions'

interface FinanceModelSectionProps {
  fillPriceMode: 'close' | 'next_open'
  adjustMode: 'none' | 'front' | 'back'
  onFillPriceModeChange: (v: 'close' | 'next_open') => void
  onAdjustModeChange: (v: 'none' | 'front' | 'back') => void
}

/** 成交价假设与复权模式 */
export function FinanceModelSection({
  fillPriceMode,
  adjustMode,
  onFillPriceModeChange,
  onAdjustModeChange,
}: FinanceModelSectionProps) {
  return (
    <div className="border-t pt-3">
      <div className="mb-2 text-[var(--bt-font-sm)] font-semibold text-muted-foreground uppercase tracking-wider">
        金融模型
      </div>
      <div className="space-y-4">
        <div className="space-y-2">
          <label htmlFor="fm-fill-price-mode" className="text-sm font-medium">成交价假设</label>
          <Select
            id="fm-fill-price-mode"
            options={FILL_PRICE_MODE_OPTIONS}
            value={fillPriceMode}
            onChange={(e) => onFillPriceModeChange(e.target.value as 'close' | 'next_open')}
            className="w-full"
          />
          <p className="text-xs text-muted-foreground">
            close=信号产生当根收盘成交；next_open=次日开盘成交（更符合实盘约束）
          </p>
        </div>
        <div className="space-y-2">
          <label htmlFor="fm-adjust-mode" className="text-sm font-medium">复权模式</label>
          <Select
            id="fm-adjust-mode"
            options={ADJUST_MODE_OPTIONS}
            value={adjustMode}
            onChange={(e) => onAdjustModeChange(e.target.value as 'none' | 'front' | 'back')}
            className="w-full"
          />
          <p className="text-xs text-muted-foreground">
            不复权=使用原始价格；前复权=向前复权；后复权=向后复权
          </p>
        </div>
      </div>
    </div>
  )
}
