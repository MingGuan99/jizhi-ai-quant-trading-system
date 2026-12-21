import { Select } from '@/components/ui/select'
import { Input } from '@/components/ui/input'
import type { SizingMethod, SizingParams } from '../../shared/types'
import { SIZING_METHOD_OPTIONS, findOptionDescription } from '../stepAdvancedOptions'
import type { useNumberInput } from '../useNumberInput'

type NumberInput = ReturnType<typeof useNumberInput>

interface SizingSectionProps {
  sizingMethod: SizingMethod
  sizingParams: SizingParams
  kellyFractionInput: NumberInput
  fixedFractionInput: NumberInput
  riskBudgetInput: NumberInput
  targetVolatilityInput: NumberInput
  onSizingMethodChange: (v: SizingMethod) => void
  onSizingParamsChange: (v: SizingParams) => void
}

/** 仓位管理方法与参数.
 *
 * GAP-08：仓位参数由 API 校验后进入 NT StrategyConfig，再由 BacktestEngine 下单。
 */
export function SizingSection({
  sizingMethod,
  sizingParams,
  kellyFractionInput,
  fixedFractionInput,
  riskBudgetInput,
  targetVolatilityInput,
  onSizingMethodChange,
  onSizingParamsChange,
}: SizingSectionProps) {
  return (
    <div className="space-y-4 border-t pt-3">
      <div className="text-xs font-semibold text-muted-foreground uppercase tracking-wider">
        仓位管理
      </div>
      <p className="text-xs text-muted-foreground">仓位计算以 reference_price 为可复现基准，并按 A 股整手取整。</p>
      <div className="space-y-2">
        <label htmlFor="sizing-reference-price" className="text-sm font-medium">
          数量基准价（reference_price）
        </label>
        <Input
          id="sizing-reference-price"
          type="number"
          min="0.0001"
          step="0.0001"
          value={sizingParams.reference_price ?? ''}
          onChange={(e) => {
            const value = Number(e.target.value)
            onSizingParamsChange({
              ...sizingParams,
              ...(Number.isFinite(value) && value > 0 ? { reference_price: value } : {}),
            })
          }}
          placeholder="必填，用于可复现数量"
        />
      </div>
      <div className="space-y-2">
        <label htmlFor="sizing-method" className="text-sm font-medium">
          仓位管理方法
        </label>
        <Select
          id="sizing-method"
          options={SIZING_METHOD_OPTIONS}
          value={sizingMethod}
          onChange={(e) => onSizingMethodChange(e.target.value as SizingMethod)}
          className="w-full"
        />
        {findOptionDescription(SIZING_METHOD_OPTIONS, sizingMethod) && (
          <p className="text-xs text-muted-foreground">
            {findOptionDescription(SIZING_METHOD_OPTIONS, sizingMethod)}
          </p>
        )}
      </div>
      {sizingMethod === 'kelly' && (
        <div className="space-y-2">
          <label htmlFor="kelly-fraction" className="text-sm font-medium">
            Kelly 分数
          </label>
          <Input
            id="kelly-fraction"
            type="text"
            inputMode="decimal"
            value={kellyFractionInput.text}
            onChange={(e) =>
              kellyFractionInput.sync(e.target.value, (n) =>
                onSizingParamsChange({ ...sizingParams, kelly_fraction: n }),
              )
            }
            placeholder="0.5"
          />
        </div>
      )}
      {sizingMethod === 'fixed_fractional' && (
        <div className="space-y-2">
          <label htmlFor="fixed-fraction" className="text-sm font-medium">
            固定比例
          </label>
          <Input
            id="fixed-fraction"
            type="text"
            inputMode="decimal"
            value={fixedFractionInput.text}
            onChange={(e) =>
              fixedFractionInput.sync(e.target.value, (n) =>
                onSizingParamsChange({ ...sizingParams, fixed_fraction: n }),
              )
            }
            placeholder="0.02"
          />
        </div>
      )}
      {sizingMethod === 'risk_parity' && (
        <div className="space-y-2">
          <label htmlFor="risk-budget" className="text-sm font-medium">
            风险预算
          </label>
          <Input
            id="risk-budget"
            type="text"
            inputMode="decimal"
            value={riskBudgetInput.text}
            onChange={(e) =>
              riskBudgetInput.sync(e.target.value, (n) =>
                onSizingParamsChange({ ...sizingParams, risk_budget: n }),
              )
            }
            placeholder="1.0"
          />
        </div>
      )}
      {sizingMethod === 'volatility_target' && (
        <div className="space-y-2">
          <label htmlFor="target-volatility" className="text-sm font-medium">
            目标波动率
          </label>
          <Input
            id="target-volatility"
            type="text"
            inputMode="decimal"
            value={targetVolatilityInput.text}
            onChange={(e) =>
              targetVolatilityInput.sync(e.target.value, (n) =>
                onSizingParamsChange({ ...sizingParams, target_volatility: n }),
              )
            }
            placeholder="0.15"
          />
        </div>
      )}
    </div>
  )
}
