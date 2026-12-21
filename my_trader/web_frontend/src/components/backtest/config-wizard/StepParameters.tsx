import { useState, useMemo } from 'react'
import { Input } from '@/components/ui/input'
import { DynamicParamsForm } from './DynamicParamsForm'
// L-37 (2026-07-21): JSON 模式接入语法高亮 textarea, 替代裸 <textarea>.
import { JsonTextarea } from './JsonTextarea'
import type { StrategyConfigSchema } from '../shared/types'
// I1-043: 日期校验抽为共享权威源（展示 + 导航闸口共用）；I1-050: 数字输入用共享 hook
import { validateWizardDates } from './wizardDateValidation'
import { useNumberInput } from './useNumberInput'

/** I1-057: 多策略数量上限，对齐后端 backtest_common._VALID_STRATEGIES_MAX=16 */
export const MAX_MULTI_STRATEGIES = 16

interface StepParametersProps {
  startDate: string
  endDate: string
  initialCapital: number
  parameters: string
  onStartDateChange: (v: string) => void
  onEndDateChange: (v: string) => void
  onInitialCapitalChange: (v: number) => void
  onParametersChange: (v: string) => void
  strategyId?: string
  /**
   * Stage 4 修复 (2026-07-21): 策略配置 schema.
   * 提供时渲染 DynamicParamsForm 动态表单 + JSON 模式切换;
   * 缺失时回退到纯 JSON textarea.
   */
  strategySchema?: StrategyConfigSchema
  /**
   * I1-041 (2026-08-17): 按策略各自的 schema 渲染动态表单。
   * 键为 strategy_id；缺失的策略回退 JSON textarea（与单策略口径一致）。
   */
  strategySchemas?: Record<string, StrategyConfigSchema>
  /** G9 (2026-07-21): 多策略模式 */
  multiMode?: boolean
  strategies?: Array<{ strategy_id: string; parameters: string }>
  onStrategiesChange?: (strategies: Array<{ strategy_id: string; parameters: string }>) => void
  strategyNames?: Record<string, string>
}

type EditorMode = 'form' | 'json'

/**
 * LOW-08 修复 (2026-07-16) / ISS-004 (2026-07-23) 的实现已抽为共享 hook
 * config-wizard/useNumberInput.ts。I1-050 (2026-08-17): 删除本文件的逐行同构
 * 私有副本，改为引用共享实现，消除「同语义双实现」漂移风险。
 */

export function StepParameters({
  startDate,
  endDate,
  initialCapital,
  parameters,
  onStartDateChange,
  onEndDateChange,
  onInitialCapitalChange,
  onParametersChange,
  strategyId: _strategyId,
  strategySchema,
  strategySchemas,
  multiMode,
  strategies,
  onStrategiesChange,
  strategyNames,
}: StepParametersProps) {
  const initialCapitalInput = useNumberInput(initialCapital)
  const [mode, setMode] = useState<EditorMode>('form')
  const [confirmApplyAll, setConfirmApplyAll] = useState(false)

  const hasSchema = !!strategySchema
  const showDynamicForm = hasSchema && mode === 'form'

  const handleStrategyParamsChange = (strategyId: string, newParams: string) => {
    if (!onStrategiesChange || !strategies) return
    onStrategiesChange(strategies.map((s) => (s.strategy_id === strategyId ? { ...s, parameters: newParams } : s)))
  }

  const applyToAll = (params: string) => {
    if (!onStrategiesChange || !strategies) return
    onStrategiesChange(strategies.map((s) => ({ ...s, parameters: params })))
  }

  // I1-043: 校验逻辑抽至 wizardDateValidation（ConfigWizard 闸口共用同一权威源）
  const dateValidation = useMemo(() => validateWizardDates(startDate, endDate), [startDate, endDate])

  // I1-057: 前端策略数上限提示（后端 _VALID_STRATEGIES_MAX=16 硬闸）
  const multiCountError =
    multiMode && strategies && strategies.length > MAX_MULTI_STRATEGIES
      ? `策略数量超过上限 ${MAX_MULTI_STRATEGIES} 个，请先取消部分选择`
      : null

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-4">
        <div className="space-y-2">
          <label htmlFor="step-start-date" className="text-sm font-medium">开始日期</label>
          <Input
            id="step-start-date"
            type="date"
            value={startDate}
            onChange={(e) => onStartDateChange(e.target.value)}
            className={dateValidation.length > 0 ? 'border-destructive' : ''}
          />
        </div>
        <div className="space-y-2">
          <label htmlFor="step-end-date" className="text-sm font-medium">结束日期</label>
          <Input
            id="step-end-date"
            type="date"
            value={endDate}
            onChange={(e) => onEndDateChange(e.target.value)}
            className={dateValidation.length > 0 ? 'border-destructive' : ''}
          />
        </div>
      </div>
      {dateValidation.length > 0 && (
        <div className="flex items-start gap-1.5 rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive">
          <svg className="mt-0.5 h-3 w-3 flex-shrink-0" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
            <circle cx="12" cy="12" r="10" />
            <line x1="12" y1="8" x2="12" y2="12" />
            <line x1="12" y1="16" x2="12.01" y2="16" />
          </svg>
          <div className="space-y-0.5">
            {dateValidation.map((msg, i) => (
              <p key={i}>{msg}</p>
            ))}
          </div>
        </div>
      )}
      <div className="space-y-2">
        <label htmlFor="step-initial-capital" className="text-sm font-medium">初始资金</label>
        <Input
          id="step-initial-capital"
          type="number"
          value={initialCapitalInput.text}
          onChange={(e) => initialCapitalInput.sync(e.target.value, onInitialCapitalChange)}
          placeholder="1000000"
        />
      </div>
      <div className="space-y-2">
        {multiMode && strategies && strategies.length > 0 ? (
          <>
            <div className="flex items-center justify-between">
              <span className="text-sm font-medium">多策略参数配置（上限 {MAX_MULTI_STRATEGIES} 个）</span>
              {/* I1-053: 应用到全部会覆写每个策略的独立参数，需二次确认。
                  I1-250 (2026-08-17 盲核): 多策略模式下顶层 parameters 无编辑器
                  （渲染被 per-strategy 编辑区替换），旧实现复制的顶层陈旧 JSON
                  用户看不到也改不到 —— 改从首个策略的参数复制 */}
              {confirmApplyAll ? (
                <span className="flex items-center gap-1 text-xs">
                  <span className="text-amber-600">将首个策略的参数覆盖到全部策略？</span>
                  <button
                    type="button"
                    data-testid="apply-all-confirm-yes"
                    className="rounded-md border border-input px-2 py-0.5 text-xs hover:bg-accent"
                    onClick={() => {
                      applyToAll(strategies[0]?.parameters ?? parameters)
                      setConfirmApplyAll(false)
                    }}
                  >
                    覆盖
                  </button>
                  <button
                    type="button"
                    data-testid="apply-all-confirm-no"
                    className="rounded-md border border-input px-2 py-0.5 text-xs text-muted-foreground hover:bg-accent"
                    onClick={() => setConfirmApplyAll(false)}
                  >
                    取消
                  </button>
                </span>
              ) : (
                <button
                  type="button"
                  onClick={() => setConfirmApplyAll(true)}
                  className="rounded-md border border-input px-2 py-0.5 text-xs text-muted-foreground hover:bg-accent"
                >
                  应用到全部
                </button>
              )}
            </div>
            {multiCountError && (
              <div className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive" data-testid="multi-count-error">
                {multiCountError}
              </div>
            )}
            <div className="space-y-3">
              {strategies.map((s) => {
                // I1-041: 每个策略用各自的 schema；无 schema 的策略回退 JSON textarea
                // （与单策略无 schema 口径一致）。旧实现全部套用主策略 schema，
                // 给策略 B 编辑的是策略 A 的字段集，提交后参数错配。
                const ownSchema = strategySchemas?.[s.strategy_id]
                return (
                  <div key={s.strategy_id} className="rounded-md border border-input p-3">
                    <div className="mb-2 text-xs font-medium text-muted-foreground">
                      {strategyNames?.[s.strategy_id] ?? s.strategy_id}
                    </div>
                    {ownSchema ? (
                      <DynamicParamsForm
                        schema={ownSchema}
                        parameters={s.parameters}
                        onChange={(v) => handleStrategyParamsChange(s.strategy_id, v)}
                      />
                    ) : (
                      <textarea
                        value={s.parameters}
                        onChange={(e) => handleStrategyParamsChange(s.strategy_id, e.target.value)}
                        rows={3}
                        placeholder='{"param1": 1, "param2": 2}'
                        className="flex w-full rounded-md border border-input bg-background px-2 py-1 text-xs shadow-sm transition-colors placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
                      />
                    )}
                  </div>
                )
              })}
            </div>
          </>
        ) : (
          <>
            <div className="flex items-center justify-between">
              <span className="text-sm font-medium">参数 (JSON)</span>
              {hasSchema && (
                <div className="flex rounded-md border border-input overflow-hidden">
                  <button
                    type="button"
                    onClick={() => setMode('form')}
                    className={`px-2.5 py-0.5 text-xs transition-colors ${
                      mode === 'form'
                        ? 'bg-primary text-primary-foreground'
                        : 'bg-background text-muted-foreground hover:bg-accent'
                    }`}
                  >
                    表单
                  </button>
                  <button
                    type="button"
                    onClick={() => setMode('json')}
                    className={`px-2.5 py-0.5 text-xs transition-colors ${
                      mode === 'json'
                        ? 'bg-primary text-primary-foreground'
                        : 'bg-background text-muted-foreground hover:bg-accent'
                    }`}
                  >
                    JSON
                  </button>
                </div>
              )}
            </div>
            {showDynamicForm && strategySchema ? (
              <DynamicParamsForm
                schema={strategySchema}
                parameters={parameters}
                onChange={onParametersChange}
              />
            ) : (
              // L-37: 替代裸 <textarea>, 提供键/字符串/数字/布尔差异化语法高亮.
              <JsonTextarea
                value={parameters}
                onChange={onParametersChange}
                rows={6}
                testId="step-parameters-json"
                ariaLabel="回测参数 JSON"
                placeholder='{"key": "value"}'
              />
            )}
          </>
        )}
      </div>
    </div>
  )
}
