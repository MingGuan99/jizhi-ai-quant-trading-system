import { useEffect, useState } from 'react'
import { AlertTriangle, CheckCircle2, Loader2, Info } from 'lucide-react'
import { cn } from '@/lib/utils'
import type { BacktestDraft } from '../shared/types'
import type { PrecheckCheck, PrecheckLevel, PrecheckResponse } from '../shared/backtestDataService'
import { useBacktestApi } from '../hooks/useBacktestApi'
import { stripEmptyParamValues } from '../hooks/useBacktestSubmissions'

/**
 * 确认页参数摘要展示口径与提交口径对齐：动态表单会把无默认值的可选字段回填
 * 为空串写入 draft.parameters，提交时经 stripEmptyParamValues 剔除；这里同样
 * 过滤后再展示，避免用户误以为一堆空串字段会提交给后端。解析失败时原样展示。
 */
function formatParamsSummary(parameters: string): string {
  try {
    const parsed: unknown = JSON.parse(parameters || '{}')
    const stripped = stripEmptyParamValues(
      parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : {},
    )
    const keys = Object.keys(stripped)
    if (keys.length === 0) return '默认（无自定义参数）'
    return JSON.stringify(stripped)
  } catch {
    return parameters
  }
}

interface StepConfirmProps {
  draft: BacktestDraft
  strategyName: string
  /** G9 (2026-07-21): 多策略时使用的策略名列表 */
  multiStrategyNames?: string[]
  /** B2：预检结论回调（红态时向导可禁用提交） */
  onPrecheckChange?: (result: PrecheckResponse | null) => void
}

const UNIVERSE_TYPE_LABEL: Record<string, string> = {
  predefined: '预定义指数成分',
  industry: '行业',
  concept: '概念',
  custom: '自定义清单',
}

const LEVEL_STYLES: Record<PrecheckLevel, string> = {
  green: 'border-emerald-500/40 bg-emerald-500/5 text-emerald-700 dark:text-emerald-400',
  yellow: 'border-amber-500/40 bg-amber-500/5 text-amber-800 dark:text-amber-400',
  red: 'border-destructive/40 bg-destructive/5 text-destructive',
}

function LevelIcon({ level }: { level: PrecheckLevel }) {
  if (level === 'green') return <CheckCircle2 className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden="true" />
  if (level === 'yellow') return <Info className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden="true" />
  return <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden="true" />
}

export function StepConfirm({
  draft,
  strategyName,
  multiStrategyNames,
  onPrecheckChange,
}: StepConfirmProps) {
  // 旧草稿兼容：instrument_mode 缺省按 'single'
  const instrumentMode = draft.instrument_mode ?? 'single'
  const universeSummary =
    instrumentMode === 'universe' && draft.universe
      ? `${UNIVERSE_TYPE_LABEL[draft.universe.type] ?? draft.universe.type} / ${draft.universe.value}（最大 ${draft.universe.max_size ?? 100} 只）`
      : null

  const isMulti = draft.strategies && draft.strategies.length > 1

  const rows: Array<{ label: string; value: string }> = [
    ...(isMulti
      ? [{ label: '策略 (多策略并发)', value: (multiStrategyNames ?? draft.strategies!.map((s) => s.strategy_id)).join(', ') }]
      : [{ label: '策略', value: strategyName }]
    ),
    { label: '标的模式', value: instrumentMode === 'universe' ? 'Universe 标的池' : '单标的' },
    ...(universeSummary ? [{ label: '标的池', value: universeSummary }] : []),
    { label: '交易标的', value: draft.symbol },
    { label: '开始日期', value: draft.start_date },
    { label: '结束日期', value: draft.end_date },
    // I1-039: 旧模板/导入 JSON 可缺 initial_capital，裸 toLocaleString 会 TypeError 白屏
    { label: '初始资金', value: (draft.initial_capital ?? 0).toLocaleString('en-US') },
    { label: '参数', value: formatParamsSummary(draft.parameters) },
    { label: 'OMS 类型', value: draft.oms_type },
    { label: '账户类型', value: draft.account_type },
    { label: '订单簿', value: draft.book_type },
    { label: '币种', value: draft.currency },
    // I1-044 (2026-08-17 盲核): 确认页口径与真实提交载荷对齐 —— 提交时经
    // buildVenueConfig 显式打包默认费率、并透传 fill/adjust/data_period，
    // 旧确认页全部不展示，用户无从核对实际生效值
    { label: '佣金率', value: String(draft.commission_rate ?? 0.00025) },
    { label: '滑点', value: String(draft.slippage ?? 0.001) },
    { label: '印花税', value: String(draft.stamp_tax ?? 0.0005) },
    { label: '成交价模式', value: draft.fill_price_mode || 'close（默认）' },
    { label: '复权方式', value: draft.adjust_mode || 'none（默认）' },
    ...(draft.data_period ? [{ label: '数据周期', value: draft.data_period }] : []),
    { label: '数据类型', value: draft.data_type ?? 'bar（默认）' },
    { label: '数据源', value: draft.data_source?.trim() ? draft.data_source : 'catalog 默认（留空）' },
  ]

  // I1-044: 多策略时逐策略展示参数 —— 提交体携带 strategies[].parameters
  // （与顶层 draft.parameters 可完全不同），旧实现只显示顶层单值
  if (isMulti && draft.strategies) {
    draft.strategies.forEach((s) => {
      rows.push({
        label: `「${s.strategy_id}」参数`,
        value: formatParamsSummary(s.parameters),
      })
    })
  }

  // G10 (2026-07-21): 多账户配置
  if (draft.extra_venues && draft.extra_venues.length > 0) {
    draft.extra_venues.forEach((v, i) => {
      rows.push({
        label: `额外账户 ${i + 1}`,
        value: `${v.oms_type}/${v.account_type}/${v.book_type}/${v.currency}`,
      })
    })
  }

  // L-9 R8 修复 (2026-07-21): 执行算法
  if (draft.exec_algorithms && draft.exec_algorithms.length > 0) {
    rows.push({
      label: '执行算法',
      value: draft.exec_algorithms.join(', '),
    })
  }

  const { precheckBacktest } = useBacktestApi()
  const [precheckLoading, setPrecheckLoading] = useState(true)
  const [precheck, setPrecheck] = useState<PrecheckResponse | null>(null)

  // T-P3-4 (2026-07-24): 预检依赖序列化键。draft.universe 是对象，父级若重建
  // draft（或内联 onPrecheckChange），对象身份变化会误触发重复预检；以序列化键
  // 为依赖，仅值变化才重跑。effect 内按同一键反解载荷，保证依赖与请求体一致。
  const universeKey = JSON.stringify(
    instrumentMode === 'universe' ? (draft.universe ?? null) : null,
  )

  useEffect(() => {
    let cancelled = false
    setPrecheckLoading(true)
    const universe = JSON.parse(universeKey) as Record<string, unknown> | null
    // F-P2 / arch: 经 useBacktestApi，禁止组件直连 BacktestDataService
    void precheckBacktest({
      symbol: draft.symbol,
      start_date: draft.start_date,
      end_date: draft.end_date,
      data_type: draft.data_type,
      data_source: draft.data_source?.trim() || undefined,
      universe: universe ?? undefined,
    }).then((res) => {
      if (cancelled) return
      setPrecheck(res)
      onPrecheckChange?.(res)
      setPrecheckLoading(false)
    })
    return () => {
      cancelled = true
    }
  }, [
    draft.symbol,
    draft.start_date,
    draft.end_date,
    draft.data_type,
    draft.data_source,
    universeKey,
    onPrecheckChange,
    precheckBacktest,
  ])

  const checks: PrecheckCheck[] = precheck?.checks ?? []
  const level: PrecheckLevel = precheck?.level ?? 'yellow'

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        请确认以下配置，确认后将提交回测任务。
      </p>

      {/* B2：数据可用性预检 */}
      <div
        data-testid="precheck-panel"
        className={cn(
          'rounded-lg border p-3 text-[var(--bt-font-sm)]',
          precheckLoading ? 'border-border bg-muted/30' : LEVEL_STYLES[level],
        )}
      >
        <div className="mb-1.5 flex items-center gap-2 font-medium">
          {precheckLoading ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
          ) : (
            <LevelIcon level={level} />
          )}
          <span>数据预检{precheckLoading ? '中…' : ` · ${level === 'green' ? '可通过' : level === 'yellow' ? '有警告' : '建议先修复'}`}</span>
        </div>
        {!precheckLoading && checks.length > 0 && (
          <ul className="space-y-1 pl-5">
            {checks.map((c, i) => (
              // T-P3-4: 同 code+message 的检查项会撞 key，加索引后缀保底
              <li key={`${i}-${c.code}-${c.message}`} className="list-disc">
                <span className="font-mono text-[var(--bt-font-xs)] opacity-70">{c.code}</span>
                {' — '}
                {c.message}
              </li>
            ))}
          </ul>
        )}
        {!precheckLoading && !precheck && (
          <p className="text-muted-foreground">预检服务暂不可用，提交后仍以运行期结果为准。</p>
        )}
      </div>

      <div className="rounded-lg border">
        <table className="w-full text-sm">
          <tbody>
            {rows.map((row) => (
              <tr key={row.label} className="border-b last:border-b-0">
                <td className="px-4 py-2.5 text-muted-foreground w-28">
                  {row.label}
                </td>
                <td className="px-4 py-2.5 font-medium break-all">{row.value}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}
