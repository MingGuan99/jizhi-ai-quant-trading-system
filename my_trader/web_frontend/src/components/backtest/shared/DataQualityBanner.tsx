/**
 * PR-4 修复 3 (2026-08-04): 数据质量警示条。
 *
 * 后端契约: result.data_quality = { origin: 'real'|'synthetic'|'file', warnings?: string[] }。
 *  - origin === 'synthetic' → 醒目红色警示条: 合成数据指标仅用于算法正确性验证;
 *  - warnings 非空 → 逐条黄色警示;
 *  - 字段缺失 (旧结果) → 不渲染任何内容 (向后兼容)。
 *
 * F1 (2026-08-05): 合并消费顶层 result.data_warnings (与 data_quality.warnings
 * 并列的后端警示源)，去重后逐条渲染，避免双警示条重复展示。
 */
import type { BacktestResult } from './types'

const DEFAULT_SYNTHETIC_MESSAGE = '该回测使用合成数据，指标仅用于算法正确性验证，不可作为生产评估依据'

interface DataQualityBannerProps {
  /** 只需 data_quality / data_warnings 字段; 传整个 result 亦可 (Pick 结构兼容) */
  result: Pick<BacktestResult, 'data_quality' | 'data_warnings'>
  /** DQ-XTC-053R: 合成警示文案定制 —— 回测场景默认回测语境; KLineChart 实时
   *  主图复用本组件时传实时语境文案, 避免看盘用户被「该回测使用合成数据」误导。 */
  syntheticMessage?: string
}

export function DataQualityBanner({ result, syntheticMessage }: DataQualityBannerProps) {
  const quality = result.data_quality
  const topWarnings = Array.isArray(result.data_warnings) ? result.data_warnings.filter(Boolean) : []
  if (!quality && topWarnings.length === 0) return null

  // F1: 顶层 data_warnings 在前，data_quality.warnings 在后，同文案去重
  const qualityWarnings = quality && Array.isArray(quality.warnings) ? quality.warnings.filter(Boolean) : []
  const warnings: string[] = []
  for (const w of [...topWarnings, ...qualityWarnings]) {
    if (!warnings.includes(w)) warnings.push(w)
  }
  const isSynthetic = quality?.origin === 'synthetic'
  if (!isSynthetic && warnings.length === 0) return null

  return (
    <div className="space-y-2" data-testid="data-quality-banner">
      {isSynthetic && (
        <div
          role="alert"
          className="rounded-lg border-2 border-destructive/60 bg-destructive/10 px-4 py-3 text-sm font-semibold text-destructive"
        >
          ⚠ {syntheticMessage ?? DEFAULT_SYNTHETIC_MESSAGE}
        </div>
      )}
      {warnings.length > 0 && (
        <div
          role="status"
          className="rounded-lg border border-amber-400 bg-amber-50 px-4 py-2.5 dark:bg-amber-950/30"
        >
          <ul className="space-y-1 text-xs text-amber-700 dark:text-amber-300">
            {warnings.map((w, i) => (
              <li key={i} data-testid="data-quality-warning">
                ⚠ {w}
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  )
}
