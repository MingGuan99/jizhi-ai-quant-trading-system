import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { SymbolInput } from './SymbolInput'
import { UniverseSelector } from './UniverseSelector'
import type { UniverseConfig } from '../shared/types'

interface StepInstrumentProps {
  /** 标的模式：单标的 / Universe 标的池（旧草稿缺省 'single'，由调用方兜底） */
  mode: 'single' | 'universe'
  symbol: string
  universe?: UniverseConfig
  onModeChange: (mode: 'single' | 'universe') => void
  onSymbolChange: (symbol: string) => void
  onUniverseChange: (universe: UniverseConfig) => void
}

/**
 * PR B-2 (2026-07-21): 用 UniverseSelector 替换原内联实现 (197→本文件),
 * 消除与 UniverseSelector 的同语义双实现 (AGENTS.md "权威源唯一"铁律).
 * UniverseSelector 已在 B-1 补齐 custom tab + textarea + shared/universeApi,
 * 功能集 (列表加载/tab/预设/防抖) 比原内联版更丰富.
 *
 * 保留 symbol 输入: 后端契约 POST /api/backtest/run 在 universe 存在时 symbol 仍必填
 * (extras.py 先校验 A 股 symbol 正则, 再处理 universe).
 */
export function StepInstrument({
  mode,
  symbol,
  universe,
  onModeChange,
  onSymbolChange,
  onUniverseChange,
}: StepInstrumentProps) {
  const current: UniverseConfig = universe ?? { type: 'predefined', value: '' }

  return (
    <div data-testid="step-instrument" className="space-y-4">
      <Tabs value={mode} onValueChange={(v) => onModeChange(v as 'single' | 'universe')}>
        <TabsList>
          <TabsTrigger value="single">单标的</TabsTrigger>
          <TabsTrigger value="universe">Universe 标的池</TabsTrigger>
        </TabsList>
      </Tabs>

      {mode === 'single' ? (
        <div className="space-y-2">
          <label htmlFor="step-symbol" className="text-sm font-medium">交易标的</label>
          <SymbolInput
            id="step-symbol"
            value={symbol}
            onChange={onSymbolChange}
            placeholder="标的代码，如 600519.SH"
          />
        </div>
      ) : (
        <div className="space-y-4">
          <div className="space-y-2">
            <label htmlFor="step-symbol-fallback" className="text-sm font-medium">基准/兜底标的（必填）</label>
            <SymbolInput
              id="step-symbol-fallback"
              value={symbol}
              onChange={onSymbolChange}
              placeholder="标的代码，如 600519.SH"
            />
          </div>
          <UniverseSelector
            value={current}
            onChange={(u) => onUniverseChange(u ?? { type: 'predefined', value: '' })}
          />
        </div>
      )}
    </div>
  )
}
