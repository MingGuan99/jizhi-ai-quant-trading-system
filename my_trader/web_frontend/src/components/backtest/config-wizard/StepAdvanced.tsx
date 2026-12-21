import { useEffect, useMemo, useState } from 'react'
import { CollapsibleSection } from '../dashboard/CollapsibleSection'
import { getCatalogDataTypes } from '../shared/backtestApi'
import {
  LS_WIZ_SECTION_CONDITIONAL,
  LS_WIZ_SECTION_DATA_QUALITY,
  LS_WIZ_SECTION_EXEC_ALGOS,
  LS_WIZ_SECTION_EXTRA_VENUES,
} from '../shared/storageKeys'
import type {
  BacktestDataType,
  ConditionalOrderConfig,
  SizingMethod,
  SizingParams,
} from '../shared/types'
import {
  AccountFrictionSection,
  ConditionalOrdersSection,
  DataConfigSection,
  DataQualitySection,
  ExecAlgorithmsSection,
  ExtraVenuesSection,
  FinanceModelSection,
  SizingSection,
} from './sections'
import type { ExtraVenue } from './sections/ExtraVenuesSection'
import { DATA_TYPE_FALLBACK, type DataTypeInfo } from './stepAdvancedOptions'
import { useNumberInput } from './useNumberInput'

interface StepAdvancedProps {
  omsType: string
  accountType: string
  bookType: string
  currency: string
  commissionRate: number
  slippage: number
  stampTax: number
  dataType?: BacktestDataType
  dataSource?: string
  sizingMethod: SizingMethod
  sizingParams: SizingParams
  fillPriceMode: 'close' | 'next_open'
  adjustMode: 'none' | 'front' | 'back'
  /** 2026-08-04 datadir 改造: 数据周期（仅 bar 生效; ''/undefined = 默认） */
  dataPeriod?: string
  onDataPeriodChange?: (v: string) => void
  onOmsTypeChange: (v: string) => void
  onAccountTypeChange: (v: string) => void
  onBookTypeChange: (v: string) => void
  onCurrencyChange: (v: string) => void
  onCommissionRateChange: (v: number) => void
  onSlippageChange: (v: number) => void
  onStampTaxChange: (v: number) => void
  onDataTypeChange: (v: BacktestDataType) => void
  onDataSourceChange: (v: string) => void
  onSizingMethodChange: (v: SizingMethod) => void
  onSizingParamsChange: (v: SizingParams) => void
  onFillPriceModeChange: (v: 'close' | 'next_open') => void
  onAdjustModeChange: (v: 'none' | 'front' | 'back') => void
  /** G10: 多账户配置 */
  extraVenues?: ExtraVenue[]
  onExtraVenuesChange?: (venues: ExtraVenue[]) => void
  /** L-9 R8: 执行算法 */
  execAlgorithms?: string[]
  onExecAlgorithmsChange?: (v: string[]) => void
  /** G11: 条件订单配置 */
  conditionalOrders?: ConditionalOrderConfig[]
  onConditionalOrdersChange?: (orders: ConditionalOrderConfig[]) => void
}

/**
 * 高级配置步骤装配根：子区块见 `sections/`，选项常量见 `stepAdvancedOptions.ts`。
 * N-P2-1 清零：原 ~900 LOC God 组件拆为单一职责子组件。
 */
export function StepAdvanced({
  omsType,
  accountType,
  bookType,
  currency,
  commissionRate,
  slippage,
  stampTax,
  dataType,
  dataSource,
  sizingMethod,
  sizingParams,
  fillPriceMode,
  adjustMode,
  dataPeriod,
  onDataPeriodChange,
  onOmsTypeChange,
  onAccountTypeChange,
  onBookTypeChange,
  onCurrencyChange,
  onCommissionRateChange,
  onSlippageChange,
  onStampTaxChange,
  onDataTypeChange,
  onDataSourceChange,
  onSizingMethodChange,
  onSizingParamsChange,
  onFillPriceModeChange,
  onAdjustModeChange,
  extraVenues,
  onExtraVenuesChange,
  execAlgorithms,
  onExecAlgorithmsChange,
  conditionalOrders,
  onConditionalOrdersChange,
}: StepAdvancedProps) {
  const [dataTypes, setDataTypes] = useState<DataTypeInfo[]>([])

  useEffect(() => {
    // S-P2-1: 经 backtestApi，禁止直调 DataService
    void getCatalogDataTypes()
      .then(({ ok, data }) => setDataTypes(ok && data?.data_types ? data.data_types : DATA_TYPE_FALLBACK))
      .catch(() => setDataTypes(DATA_TYPE_FALLBACK))
  }, [])

  const dataTypeOptions = useMemo(() => {
    const types = dataTypes.length === 0 ? DATA_TYPE_FALLBACK : dataTypes
    return types.map((d) => ({
      value: d.value,
      label: `${d.label} ${d.has_data ? '(有数据)' : '(无数据)'}`,
    }))
  }, [dataTypes])

  const commissionRateInput = useNumberInput(commissionRate)
  const slippageInput = useNumberInput(slippage)
  const stampTaxInput = useNumberInput(stampTax)
  const kellyFractionInput = useNumberInput(sizingParams.kelly_fraction ?? 0.5)
  const fixedFractionInput = useNumberInput(sizingParams.fixed_fraction ?? 0.02)
  const riskBudgetInput = useNumberInput(sizingParams.risk_budget ?? 1.0)
  const targetVolatilityInput = useNumberInput(sizingParams.target_volatility ?? 0.15)

  return (
    <div className="space-y-4">
      <AccountFrictionSection
        omsType={omsType}
        accountType={accountType}
        bookType={bookType}
        currency={currency}
        commissionRateInput={commissionRateInput}
        slippageInput={slippageInput}
        stampTaxInput={stampTaxInput}
        onOmsTypeChange={onOmsTypeChange}
        onAccountTypeChange={onAccountTypeChange}
        onBookTypeChange={onBookTypeChange}
        onCurrencyChange={onCurrencyChange}
        onCommissionRateChange={onCommissionRateChange}
        onSlippageChange={onSlippageChange}
        onStampTaxChange={onStampTaxChange}
      />
      <FinanceModelSection
        fillPriceMode={fillPriceMode}
        adjustMode={adjustMode}
        onFillPriceModeChange={onFillPriceModeChange}
        onAdjustModeChange={onAdjustModeChange}
      />
      <DataConfigSection
        dataType={dataType}
        dataSource={dataSource}
        dataTypeOptions={dataTypeOptions}
        onDataTypeChange={onDataTypeChange}
        onDataSourceChange={onDataSourceChange}
        dataPeriod={dataPeriod}
        onDataPeriodChange={onDataPeriodChange}
      />
      <SizingSection
        sizingMethod={sizingMethod}
        sizingParams={sizingParams}
        kellyFractionInput={kellyFractionInput}
        fixedFractionInput={fixedFractionInput}
        riskBudgetInput={riskBudgetInput}
        targetVolatilityInput={targetVolatilityInput}
        onSizingMethodChange={onSizingMethodChange}
        onSizingParamsChange={onSizingParamsChange}
      />
      {/* A2-1（2026-07-24）：低频区块改手风琴折叠（默认收起，展开状态持久化），
          已配置内容的区块自动展开，避免用户误以为配置丢失 */}
      {onExtraVenuesChange && (
        <div className="border-t pt-3">
          <CollapsibleSection
            title="多账户配置"
            bare
            defaultOpen={(extraVenues?.length ?? 0) > 0}
            storageKey={LS_WIZ_SECTION_EXTRA_VENUES}
          >
            <ExtraVenuesSection
              extraVenues={extraVenues}
              onExtraVenuesChange={onExtraVenuesChange}
            />
          </CollapsibleSection>
        </div>
      )}
      {onExecAlgorithmsChange && (
        <div className="border-t pt-3">
          <CollapsibleSection
            title="执行算法"
            bare
            defaultOpen={(execAlgorithms?.length ?? 0) > 0}
            storageKey={LS_WIZ_SECTION_EXEC_ALGOS}
          >
            <ExecAlgorithmsSection
              execAlgorithms={execAlgorithms}
              onExecAlgorithmsChange={onExecAlgorithmsChange}
            />
          </CollapsibleSection>
        </div>
      )}
      {onConditionalOrdersChange && (
        <div className="border-t pt-3">
          <CollapsibleSection
            title="条件订单"
            bare
            defaultOpen={(conditionalOrders?.length ?? 0) > 0}
            storageKey={LS_WIZ_SECTION_CONDITIONAL}
          >
            <ConditionalOrdersSection
              conditionalOrders={conditionalOrders}
              onConditionalOrdersChange={onConditionalOrdersChange}
            />
          </CollapsibleSection>
        </div>
      )}
      <div className="border-t pt-3">
        <CollapsibleSection
          title="数据质量检查"
          bare
          defaultOpen={false}
          storageKey={LS_WIZ_SECTION_DATA_QUALITY}
        >
          <DataQualitySection />
        </CollapsibleSection>
      </div>
    </div>
  )
}
