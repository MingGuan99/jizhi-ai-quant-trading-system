import type { MarketplaceTemplate } from '../shared/backtestMarketplaceApi'
/**
 * 向导步骤内容区（2026-08-06 自 ConfigWizard.tsx 抽取）。
 *
 * god-component-split-gate 棘轮要求 ConfigWizard.tsx ≤ 540 行；本组件承载
 * step 0-4 的内容渲染与 draft 字段绑定，行为与抽取前逐字一致：
 *  - step 0：策略选择 + 配置模板区（多策略并发分支不变）
 *  - step 1：标的 / 标的池
 *  - step 2：参数（日期 / 资金 / JSON 或动态表单）
 *  - step 3：高级选项（默认值回退语义不变）
 *  - step 4：确认页 + 预检回调
 */
import { toast } from 'sonner'
import { StepStrategy } from './StepStrategy'
import { applyStrategyDataTypeLinkage } from './dataTypeLinkage'
import { StepInstrument } from './StepInstrument'
import { StepParameters } from './StepParameters'
import { StepAdvanced } from './StepAdvanced'
import { StepConfirm } from './StepConfirm'
import { ConfigTemplateManager } from './ConfigTemplateManager'
import type { BacktestDataPeriod, BacktestDraft, BacktestSnapshotFingerprints, StrategyConfigSchema } from '../shared/types'
import type { BacktestStrategyInfo, PrecheckResponse } from '../shared/backtestDataService'
import type { ExtraVenue } from './sections/ExtraVenuesSection'

function update<K extends keyof BacktestDraft>(draft: BacktestDraft, key: K, value: BacktestDraft[K]): BacktestDraft {
  return { ...draft, [key]: value }
}

export interface WizardStepBodyProps {
  step: number
  draft: BacktestDraft
  onDraftChange: (d: BacktestDraft) => void
  strategies: BacktestStrategyInfo[]
  strategiesLoading: boolean
  templates?: MarketplaceTemplate[]
  onApplyTemplate?: (templateId: string) => void
  /** Stage 4 修复 (2026-07-21): 当前选中策略的配置 schema（动态参数表单） */
  strategySchema?: StrategyConfigSchema
  /** I1-041: 各策略自己的 schema（多策略模式按 strategy_id 取用） */
  strategySchemas?: Record<string, StrategyConfigSchema>
  /** L-4 R8 修复 (2026-07-21): 一键重新运行模板 */
  onRerunTemplate?: (draft: BacktestDraft) => Promise<void>
  /** L-4 R8：与模板逐字段 diff 对比 */
  onDiffTemplate: (templateDraft: BacktestDraft) => void
  /** G9 (2026-07-21): 多策略并发状态 */
  multiMode: boolean
  multiSelected: string[]
  onMultiSelectChange: (ids: string[]) => void
  /** I1-035: 进入/退出多选模式的显式回调（旧实现经 onMultiSelectChange([]) 重载退出语义，入口按钮成死按钮） */
  onEnterMultiMode: () => void
  onExitMultiMode: () => void
  /** B2：确认步预检结果回调 */
  onPrecheckChange: (result: PrecheckResponse | null) => void
  /** 当前策略展示名（确认页用） */
  strategyName?: string
  snapshotFingerprints?: BacktestSnapshotFingerprints
}

export function WizardStepBody({
  step,
  draft,
  onDraftChange,
  strategies,
  strategiesLoading,
  templates,
  onApplyTemplate,
  strategySchema,
  strategySchemas,
  onRerunTemplate,
  onDiffTemplate,
  multiMode,
  multiSelected,
  onMultiSelectChange,
  onEnterMultiMode,
  onExitMultiMode,
  onPrecheckChange,
  strategyName,
  snapshotFingerprints,
}: WizardStepBodyProps) {
  return (
    <div className="min-h-[200px]">
      {step === 0 && (
        <div className="space-y-4">
          <StepStrategy
            strategies={strategies}
            selected={draft.strategy_id}
            onChange={(id) => {
              if (multiMode) return
              // PR-4 修复 1 (合并 master): tick 策略 data_type 自动联动 —— 草稿残留 bar 时，
              // recommended_data_type='tick' 的策略若仍以 bar 提交会 0 成交假成功；
              // 切换瞬间按推荐类型联动一次 (用户之后仍可手动改回)。
              const next = update(draft, 'strategy_id', id)
              // 评审补充修复: 重复点击同一策略 (prevIds==nextIds) 时跳过联动，
              // 避免把用户手动改回的 data_type 重新覆盖。
              const linked = draft.strategy_id === id
                ? next
                : applyStrategyDataTypeLinkage(
                    draft.strategy_id ? [draft.strategy_id] : [],
                    [id],
                    strategies,
                    next,
                  )
              onDraftChange(linked)
            }}
            loading={strategiesLoading}
            templates={templates}
            onApplyTemplate={onApplyTemplate}
            multiMode={multiMode}
            multiSelected={multiSelected}
            onEnterMultiMode={onEnterMultiMode}
            onExitMultiMode={onExitMultiMode}
            onMultiSelectChange={(ids) => {
              // I1-035/I1-036: 纯选择更新 —— 进入/退出语义由显式回调承担；
              // 每项携带 symbol（后端 _validate_strategies 要求 instrument_id/symbol 二选一）。
              // I1-243 (2026-08-17 盲核): toggle 只增删条目，保留已存在条目的 parameters
              // （旧实现全部以顶层 draft.parameters 覆盖，step2 每策略编辑被抹掉）
              onMultiSelectChange(ids)
              const prevParams = new Map((draft.strategies ?? []).map((s) => [s.strategy_id, s.parameters]))
              const strategiesArr = ids.map((sid) => ({
                strategy_id: sid,
                symbol: draft.symbol,
                parameters: prevParams.get(sid) ?? draft.parameters ?? '{}',
              }))
              // PR-4 修复 1 (合并 master): 多选 toggle 同样联动 data_type。
              const linked = applyStrategyDataTypeLinkage(
                multiSelected,
                ids,
                strategies,
                { ...draft, strategies: strategiesArr },
              )
              onDraftChange(linked)
            }}
          />
          <div className="border-t pt-3">
            <div className="mb-2 text-[var(--bt-font-sm)] font-semibold text-muted-foreground uppercase tracking-wider">
              配置模板
            </div>
            <ConfigTemplateManager
              draft={draft}
              snapshotFingerprints={snapshotFingerprints}
              onApply={(d) => onDraftChange(d)}
              onSave={(name) => toast.success(`模板「${name}」已保存`)}
              onRerun={onRerunTemplate}
              onDiff={(templateDraft) => onDiffTemplate(templateDraft)}
            />
          </div>
        </div>
      )}
      {step === 1 && (
        <StepInstrument
          mode={draft.instrument_mode ?? 'single'}
          symbol={draft.symbol}
          universe={draft.universe}
          onModeChange={(v) => onDraftChange(update(draft, 'instrument_mode', v))}
          onSymbolChange={(v) => onDraftChange(update(draft, 'symbol', v))}
          onUniverseChange={(v) => onDraftChange(update(draft, 'universe', v))}
        />
      )}
      {step === 2 && (
        <StepParameters
          startDate={draft.start_date}
          endDate={draft.end_date}
          initialCapital={draft.initial_capital}
          parameters={draft.parameters}
          onStartDateChange={(v) => onDraftChange(update(draft, 'start_date', v))}
          onEndDateChange={(v) => onDraftChange(update(draft, 'end_date', v))}
          onInitialCapitalChange={(v) => onDraftChange(update(draft, 'initial_capital', v))}
          onParametersChange={(v) => onDraftChange(update(draft, 'parameters', v))}
          strategyId={draft.strategy_id}
          strategySchema={strategySchema}
          strategySchemas={strategySchemas}
          multiMode={multiMode}
          strategies={draft.strategies}
          onStrategiesChange={(s) => onDraftChange({ ...draft, strategies: s })}
          strategyNames={Object.fromEntries(strategies.map((s) => [s.strategy_id, s.strategy_name]))}
        />
      )}
      {step === 3 && (
        <StepAdvanced
          omsType={draft.oms_type}
          accountType={draft.account_type}
          bookType={draft.book_type}
          currency={draft.currency}
          // C-02 收敛 (2026-08-08): 展示层缺省对齐 configs/commission.py 权威源
          // (DEFAULT_COMMISSION_RATE=0.00025 / DEFAULT_STAMP_TAX_RATE=0.0005);
          // slippage 无权威源, 维持 0.001。
          commissionRate={draft.commission_rate ?? 0.00025}
          slippage={draft.slippage ?? 0.001}
          stampTax={draft.stamp_tax ?? 0.0005}
          dataType={draft.data_type ?? 'bar'}
          sizingMethod={draft.sizing_method ?? 'equal_weight'}
          sizingParams={draft.sizing_params ?? {}}
          fillPriceMode={draft.fill_price_mode ?? 'close'}
          adjustMode={draft.adjust_mode ?? 'none'}
          dataPeriod={draft.data_period ?? ''}
          onOmsTypeChange={(v) => onDraftChange(update(draft, 'oms_type', v))}
          onAccountTypeChange={(v) => onDraftChange(update(draft, 'account_type', v))}
          onBookTypeChange={(v) => onDraftChange(update(draft, 'book_type', v))}
          onCurrencyChange={(v) => onDraftChange(update(draft, 'currency', v))}
          onCommissionRateChange={(v) => onDraftChange(update(draft, 'commission_rate', v))}
          onSlippageChange={(v) => onDraftChange(update(draft, 'slippage', v))}
          onStampTaxChange={(v) => onDraftChange(update(draft, 'stamp_tax', v))}
          dataSource={draft.data_source}
          onDataTypeChange={(v) => onDraftChange(update(draft, 'data_type', v))}
          onDataSourceChange={(v) => onDraftChange(update(draft, 'data_source', v))}
          onSizingMethodChange={(v) => onDraftChange(update(draft, 'sizing_method', v))}
          onSizingParamsChange={(v) => onDraftChange(update(draft, 'sizing_params', v))}
          onFillPriceModeChange={(v) => onDraftChange(update(draft, 'fill_price_mode', v))}
          onAdjustModeChange={(v) => onDraftChange(update(draft, 'adjust_mode', v))}
          onDataPeriodChange={(v) =>
            onDraftChange(
              // 2026-08-04 datadir 改造: '' = 默认（不传 data_period, 后端 legacy 行为）
              update(draft, 'data_period', v ? (v as BacktestDataPeriod) : undefined),
            )
          }
          extraVenues={draft.extra_venues as ExtraVenue[] | undefined}
          onExtraVenuesChange={(v) => onDraftChange(update(draft, 'extra_venues', v))}
          execAlgorithms={draft.exec_algorithms}
          onExecAlgorithmsChange={(v) => onDraftChange(update(draft, 'exec_algorithms', v))}
          conditionalOrders={draft.conditional_orders}
          onConditionalOrdersChange={(v) => onDraftChange(update(draft, 'conditional_orders', v))}
        />
      )}
      {step === 4 && (
        <StepConfirm
          draft={draft}
          strategyName={strategyName ?? draft.strategy_id}
          multiStrategyNames={multiMode ? multiSelected.map((sid) => strategies.find((s) => s.strategy_id === sid)?.strategy_name ?? sid) : undefined}
          onPrecheckChange={onPrecheckChange}
        />
      )}
    </div>
  )
}
