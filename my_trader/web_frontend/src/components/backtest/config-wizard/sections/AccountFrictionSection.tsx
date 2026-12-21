import { Select } from '@/components/ui/select'
import { Input } from '@/components/ui/input'
import {
  ACCOUNT_OPTIONS,
  BOOK_OPTIONS,
  CURRENCY_OPTIONS,
  OMS_OPTIONS,
  findOptionDescription,
} from '../stepAdvancedOptions'
import type { useNumberInput } from '../useNumberInput'

type NumberInput = ReturnType<typeof useNumberInput>

interface AccountFrictionSectionProps {
  omsType: string
  accountType: string
  bookType: string
  currency: string
  commissionRateInput: NumberInput
  slippageInput: NumberInput
  stampTaxInput: NumberInput
  onOmsTypeChange: (v: string) => void
  onAccountTypeChange: (v: string) => void
  onBookTypeChange: (v: string) => void
  onCurrencyChange: (v: string) => void
  onCommissionRateChange: (v: number) => void
  onSlippageChange: (v: number) => void
  onStampTaxChange: (v: number) => void
}

/** OMS / 账户 / 订单簿 / 币种 / 佣金·滑点·印花税 */
export function AccountFrictionSection({
  omsType,
  accountType,
  bookType,
  currency,
  commissionRateInput,
  slippageInput,
  stampTaxInput,
  onOmsTypeChange,
  onAccountTypeChange,
  onBookTypeChange,
  onCurrencyChange,
  onCommissionRateChange,
  onSlippageChange,
  onStampTaxChange,
}: AccountFrictionSectionProps) {
  return (
    <>
      <div className="space-y-2">
        <label htmlFor="af-oms-type" className="text-sm font-medium">OMS 类型</label>
        <Select
          id="af-oms-type"
          options={OMS_OPTIONS}
          value={omsType}
          onChange={(e) => onOmsTypeChange(e.target.value)}
          className="w-full"
        />
        {findOptionDescription(OMS_OPTIONS, omsType) && (
          <p className="text-xs text-muted-foreground">{findOptionDescription(OMS_OPTIONS, omsType)}</p>
        )}
      </div>
      <div className="space-y-2">
        <label htmlFor="af-account-type" className="text-sm font-medium">账户类型</label>
        <Select
          id="af-account-type"
          options={ACCOUNT_OPTIONS}
          value={accountType}
          onChange={(e) => onAccountTypeChange(e.target.value)}
          className="w-full"
        />
        {findOptionDescription(ACCOUNT_OPTIONS, accountType) && (
          <p className="text-xs text-muted-foreground">{findOptionDescription(ACCOUNT_OPTIONS, accountType)}</p>
        )}
      </div>
      <div className="space-y-2">
        <label htmlFor="af-book-type" className="text-sm font-medium">订单簿</label>
        <Select
          id="af-book-type"
          options={BOOK_OPTIONS}
          value={bookType}
          onChange={(e) => onBookTypeChange(e.target.value)}
          className="w-full"
        />
      </div>
      <div className="space-y-2">
        <label htmlFor="af-currency" className="text-sm font-medium">币种</label>
        <Select
          id="af-currency"
          options={CURRENCY_OPTIONS}
          value={currency}
          onChange={(e) => onCurrencyChange(e.target.value)}
          className="w-full"
        />
      </div>
      <div className="space-y-2">
        <label htmlFor="af-commission-rate" className="text-sm font-medium">佣金费率</label>
        <Input
          id="af-commission-rate"
          type="text"
          inputMode="decimal"
          value={commissionRateInput.text}
          onChange={(e) => commissionRateInput.sync(e.target.value, onCommissionRateChange)}
          placeholder="0.00025"
        />
      </div>
      <div className="space-y-2">
        <label htmlFor="af-slippage" className="text-sm font-medium">滑点</label>
        <Input
          id="af-slippage"
          type="text"
          inputMode="decimal"
          value={slippageInput.text}
          onChange={(e) => slippageInput.sync(e.target.value, onSlippageChange)}
          placeholder="0.001"
        />
      </div>
      <div className="space-y-2">
        <label htmlFor="af-stamp-tax" className="text-sm font-medium">印花税</label>
        <Input
          id="af-stamp-tax"
          type="text"
          inputMode="decimal"
          value={stampTaxInput.text}
          onChange={(e) => stampTaxInput.sync(e.target.value, onStampTaxChange)}
          placeholder="0.0005"
        />
      </div>
    </>
  )
}
