import { useMemo } from 'react'
import { BarChart3, Settings, TrendingUp } from 'lucide-react'
import type { EChartsOption } from 'echarts'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { EmptyState } from '../shared/EmptyState'
import { escapeHtml } from '@/lib/format'

export interface ParamImportanceItem {
  param: string
  importance: number
  effect_size?: number
}

/**
 * L-18 R8 修复 (2026-07-21): 部分依赖图 (PDP) 数据.
 * 对每个参数, 列出其不同取值与对应的平均目标值.
 */
export interface PartialDependenceData {
  param: string
  /** 不同取值 (字符串化便于展示) */
  values: string[]
  /** 每个取值对应的平均 objective_value */
  means: number[]
  /** 每个取值对应的样本数 */
  counts: number[]
}

export interface ParamImportancePanelProps {
  importanceData?: {
    params: ParamImportanceItem[]
    method: string
    total_trials: number
  }
  /**
   * L-18 R8 修复 (2026-07-21): 部分依赖图数据, 可选.
   * 与 importanceData.params 顺序对齐时, 在排名下方渲染 PDP 折线.
   */
  pdpData?: PartialDependenceData[]
}

/**
 * L-18 R8 修复 (2026-07-21): 从 Grid 搜索结果计算参数重要性 (基于 ANOVA 方差分解).
 *
 * 对每个参数 P:
 *   1. 按 P 的不同取值分组所有 trial
 *   2. 计算组间方差 (between-group variance) 占总方差的比例
 *   3. 比例越高 = 参数对 objective 的影响越大
 *
 * 返回按重要性降序排列的列表.
 */
export function computeParamImportance(
  results: Array<{ params?: Record<string, unknown>; objective_value?: number }>,
): NonNullable<ParamImportancePanelProps['importanceData']> {
  const valid = results.filter(
    (r) => r.params && typeof r.objective_value === 'number' && Number.isFinite(r.objective_value),
  )
  if (valid.length < 2) {
    return { params: [], method: 'ANOVA-variance-ratio', total_trials: valid.length }
  }
  // 全局均值
  const allObjectives = valid.map((r) => r.objective_value as number)
  const globalMean = allObjectives.reduce((s, v) => s + v, 0) / allObjectives.length
  // 总平方和
  const totalSS = allObjectives.reduce((s, v) => s + (v - globalMean) ** 2, 0)
  if (totalSS === 0) {
    // 所有 objective 相同, 无法计算重要性
    return { params: [], method: 'ANOVA-variance-ratio', total_trials: valid.length }
  }

  // 收集所有参数名
  const paramNames = new Set<string>()
  for (const r of valid) {
    for (const k of Object.keys(r.params ?? {})) paramNames.add(k)
  }

  const items: ParamImportanceItem[] = []
  for (const p of paramNames) {
    // 按 p 的取值分组
    const groups = new Map<string, number[]>()
    for (const r of valid) {
      const v = r.params?.[p]
      if (v === undefined) continue
      const key = typeof v === 'object' ? JSON.stringify(v) : String(v)
      if (!groups.has(key)) groups.set(key, [])
      groups.get(key)!.push(r.objective_value as number)
    }
    if (groups.size < 2) continue
    // 组间平方和
    let betweenSS = 0
    for (const [, objs] of groups) {
      const groupMean = objs.reduce((s, v) => s + v, 0) / objs.length
      betweenSS += objs.length * (groupMean - globalMean) ** 2
    }
    const importance = betweenSS / totalSS
    // 效应量: 最大组均值 - 最小组均值
    const groupMeans = Array.from(groups.values()).map((g) => g.reduce((s, v) => s + v, 0) / g.length)
    const effectSize = Math.max(...groupMeans) - Math.min(...groupMeans)
    items.push({ param: p, importance, effect_size: effectSize })
  }
  items.sort((a, b) => b.importance - a.importance)
  return { params: items, method: 'ANOVA-variance-ratio', total_trials: valid.length }
}

/**
 * L-18 R8 修复 (2026-07-21): 从 Grid 搜索结果计算部分依赖图 (PDP) 数据.
 *
 * 对每个参数 P:
 *   - 按 P 的取值分组
 *   - 计算每组的平均 objective_value
 *   - 返回排序后的 values/means/counts
 *
 * 数值型取值按数值排序; 字符串型按字典序.
 */
export function computePartialDependence(
  results: Array<{ params?: Record<string, unknown>; objective_value?: number }>,
): PartialDependenceData[] {
  const valid = results.filter(
    (r) => r.params && typeof r.objective_value === 'number' && Number.isFinite(r.objective_value),
  )
  if (valid.length < 2) return []

  const paramNames = new Set<string>()
  for (const r of valid) {
    for (const k of Object.keys(r.params ?? {})) paramNames.add(k)
  }

  const out: PartialDependenceData[] = []
  for (const p of paramNames) {
    const groups = new Map<string, { sum: number; count: number; raw: unknown }>()
    for (const r of valid) {
      const v = r.params?.[p]
      if (v === undefined) continue
      const key = typeof v === 'object' ? JSON.stringify(v) : String(v)
      const cur = groups.get(key) ?? { sum: 0, count: 0, raw: v }
      cur.sum += r.objective_value as number
      cur.count += 1
      groups.set(key, cur)
    }
    if (groups.size < 2) continue
    // 转数组并排序
    const entries = Array.from(groups.entries()).map(([key, g]) => ({
      key,
      raw: g.raw,
      mean: g.sum / g.count,
      count: g.count,
    }))
    // 数值型按数值排序, 否则按字符串
    const allNumeric = entries.every((e) => typeof e.raw === 'number')
    if (allNumeric) {
      entries.sort((a, b) => (a.raw as number) - (b.raw as number))
    } else {
      entries.sort((a, b) => a.key.localeCompare(b.key))
    }
    out.push({
      param: p,
      values: entries.map((e) => e.key),
      means: entries.map((e) => e.mean),
      counts: entries.map((e) => e.count),
    })
  }
  return out
}

export function ParamImportancePanel({ importanceData, pdpData }: ParamImportancePanelProps) {
  const sortedParams = useMemo(() => {
    if (!importanceData?.params) return []
    return [...importanceData.params].sort((a, b) => b.importance - a.importance)
  }, [importanceData])

  /** L-18 R8 修复 (2026-07-21): 取重要性前 3 名的 PDP option. */
  const topPdpOptions = useMemo(() => {
    if (!pdpData || pdpData.length === 0 || sortedParams.length === 0) return []
    const top3Params = sortedParams.slice(0, 3).map((p) => p.param)
    return top3Params
      .map((p) => {
        const pdp = pdpData.find((d) => d.param === p)
        if (!pdp || pdp.values.length < 2) return null
        const option: EChartsOption = {
          title: { text: `PDP: ${p}`, left: 'center', textStyle: { fontSize: 11 } },
          tooltip: {
            trigger: 'axis',
            formatter: (params: unknown) => {
              const arr = params as Array<{ axisValue: string; data: number; dataIndex: number }>
              const idx = arr[0]?.dataIndex ?? 0
              const count = pdp.counts[idx] ?? 0
              // tooltip 经 ECharts innerHTML 渲染: 参数名/取值来自服务端优化结果
              // (策略作者可控), 必须转义防存储型 XSS.
              return `${escapeHtml(p)}=${escapeHtml(String(arr[0]?.axisValue ?? ''))}<br/>均值: ${(arr[0]?.data as number)?.toFixed(4)}<br/>样本: ${count}`
            },
          },
          grid: { left: 40, right: 20, top: 30, bottom: 30 },
          xAxis: {
            type: 'category',
            data: pdp.values,
            axisLabel: { fontSize: 9, rotate: pdp.values.length > 6 ? 30 : 0 },
          },
          yAxis: {
            type: 'value',
            axisLabel: { fontSize: 9 },
            scale: true,
          },
          series: [
            {
              type: 'line',
              data: pdp.means,
              smooth: true,
              lineStyle: { width: 2 },
              symbol: 'circle',
              symbolSize: 6,
            },
          ],
        }
        return { param: p, option }
      })
      .filter((x): x is { param: string; option: EChartsOption } => x !== null)
  }, [pdpData, sortedParams])

  if (!importanceData) {
    return (
      <div className="p-4">
        <EmptyState title="暂无参数重要性数据" />
        <p className="mt-2 text-xs text-muted-foreground">
          参数重要性分析需要先运行 Grid 搜索并选择已完成的任务。
        </p>
      </div>
    )
  }

  if (sortedParams.length === 0) {
    return (
      <div className="p-4">
        <EmptyState title="参数重要性数据不足" />
        <p className="mt-2 text-xs text-muted-foreground">
          所选 Grid 任务的有效 trial 数不足 (需 ≥ 2 个有 objective_value 的 trial), 或所有 trial 的 objective 值相同。
        </p>
      </div>
    )
  }

  return (
    <div className="space-y-4 p-4">
      <div className="grid grid-cols-2 gap-3">
        <div className="rounded border bg-card p-3">
          <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
            <Settings className="h-3 w-3" />
            分析方法
          </div>
          <div className="mt-1 text-sm font-semibold">{importanceData.method}</div>
        </div>
        <div className="rounded border bg-card p-3">
          <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
            <BarChart3 className="h-3 w-3" />
            有效试验数
          </div>
          <div className="mt-1 text-sm font-semibold">{importanceData.total_trials}</div>
        </div>
      </div>

      <div className="rounded border bg-card p-4">
        <h3 className="mb-3 flex items-center gap-2 text-sm font-semibold">
          <BarChart3 className="h-4 w-4" />
          参数重要性排名
        </h3>
        <div className="space-y-3">
          {sortedParams.map((item, idx) => (
            <div key={item.param}>
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2">
                  <span className="inline-flex h-4 w-4 items-center justify-center rounded-full bg-muted text-[var(--bt-font-sm)] font-medium">
                    {idx + 1}
                  </span>
                  <span className="text-sm font-medium">{item.param}</span>
                </div>
                <div className="text-sm font-mono">
                  {(item.importance * 100).toFixed(2)}%
                </div>
              </div>
              <div className="mt-1 h-2 overflow-hidden rounded-full bg-muted">
                <div
                  className="h-full bg-primary transition-all"
                  style={{ width: `${item.importance * 100}%` }}
                />
              </div>
              {item.effect_size !== undefined && (
                <div className="mt-1 text-[var(--bt-font-sm)] text-muted-foreground">
                  效应量 (max-min 组均值): {item.effect_size.toFixed(4)}
                </div>
              )}
            </div>
          ))}
        </div>
      </div>

      {/* L-18 R8 修复 (2026-07-21): 部分依赖图 (PDP) */}
      {topPdpOptions.length > 0 && (
        <div className="rounded border bg-card p-4">
          <h3 className="mb-3 flex items-center gap-2 text-sm font-semibold">
            <TrendingUp className="h-4 w-4" />
            部分依赖图 (Top 3 参数)
          </h3>
          <p className="mb-3 text-xs text-muted-foreground">
            每条折线显示该参数取不同值时所有 trial 的平均 objective_value. 折线起伏越大表示该参数对目标的影响越非线性.
          </p>
          <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
            {topPdpOptions.map(({ param, option }) => (
              <div key={param} className="rounded border" style={{ height: 'var(--bt-chart-h, 300px)' }}>
                <EChartsWrapper option={option} aria-label={`部分依赖图: 参数 ${param} 取值与目标值的关系`} />
              </div>
            ))}
          </div>
        </div>
      )}

      <div className="rounded border bg-card p-4">
        <h3 className="mb-3 text-sm font-semibold">参数重要性说明</h3>
        <ul className="space-y-2 text-xs text-muted-foreground">
          <li className="flex items-start gap-2">
            <span className="mt-0.5 h-1.5 w-1.5 shrink-0 rounded-full bg-primary" />
            重要性百分比 = 组间方差 / 总方差 (ANOVA 方差分解), 越高表示该参数对策略收益的影响越大
          </li>
          <li className="flex items-start gap-2">
            <span className="mt-0.5 h-1.5 w-1.5 shrink-0 rounded-full bg-primary" />
            效应量 = 最大组均值 - 最小组均值, 表示参数变化引起的最大平均收益差异
          </li>
          <li className="flex items-start gap-2">
            <span className="mt-0.5 h-1.5 w-1.5 shrink-0 rounded-full bg-primary" />
            部分依赖图 (PDP) 显示参数取值与平均目标值的关系, 用于识别非线性响应
          </li>
          <li className="flex items-start gap-2">
            <span className="mt-0.5 h-1.5 w-1.5 shrink-0 rounded-full bg-primary" />
            建议优先优化重要性高 + 效应量大的参数
          </li>
        </ul>
      </div>
    </div>
  )
}
