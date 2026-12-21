// F5 修复 (2026-07-18): 本文件含两处连续色带（柱状渐变 colorStops 与 heatmap inRange，
// 均为 劣→中性→优 三档）。三档色带均已 token 化为 CHART_COLORS.down / noChange / up
// (master 并入 noChange token, 完成 F5 中性色 token 化).
import { useEffect, useMemo, useState } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { CHART_COLORS } from '@/lib/chart-theme'
// 安全审计修复 (2026-07-18): param_grid 键名/值是用户可控字符串, tooltip 拼 HTML
// 前必须 escapeHtml, 否则存储型 XSS (ECharts tooltip 以 innerHTML 渲染).
import { escapeHtml } from '@/lib/format'
import type { GridJob, GridComboResult } from '../shared/types'

/** I1-085: 越小越好的目标指标（max_drawdown 类）—— 最优值在低端，
 * 色带/聚合方向需反向，否则「最差回撤」被标为最优 */
const LOWER_IS_BETTER_OBJECTIVES = new Set(['max_drawdown', 'max_drawdown_pct', 'annualized_volatility_pct'])

interface ParamSensitivityHeatmapProps {
  gridJob: GridJob
}

export function ParamSensitivityHeatmap({ gridJob }: ParamSensitivityHeatmapProps) {
  const { results, status, param_grid } = gridJob

  const paramKeys = useMemo(() => {
    if (param_grid) return Object.keys(param_grid)
    // 兜底：从 results 中提取参数名
    const first = results.find((r) => r.params && Object.keys(r.params).length > 0)
    return first ? Object.keys(first.params!) : []
  }, [param_grid, results])

  const dimCount = paramKeys.length

  const [selectedX, setSelectedX] = useState(0)
  const [selectedY, setSelectedY] = useState(Math.min(1, dimCount - 1))

  // I1-082: 切换任务（dimCount 变小）时索引残留越界 —— paramKeys[selectedY]
  // 变 undefined 回退默认键、X/Y 可能相等退化为对角线。dimCount 变化即重置。
  useEffect(() => {
    setSelectedX(0)
    setSelectedY(Math.min(1, dimCount - 1))
  }, [dimCount])

  // 空状态 / 非 DONE 状态
  if (status !== 'DONE' || results.length === 0) {
    return (
      <Card>
        <CardHeader className="pb-2">
          <CardTitle className="text-xs font-semibold">参数敏感性分析</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex flex-col items-center justify-center py-8 text-center">
            <p className="text-xs text-muted-foreground">
              {status !== 'DONE' ? '任务尚未完成，完成后将展示参数敏感性分析' : '暂无结果数据'}
            </p>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (dimCount === 0) {
    return (
      <Card>
        <CardHeader className="pb-2">
          <CardTitle className="text-xs font-semibold">参数敏感性分析</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex flex-col items-center justify-center py-8 text-center">
            <p className="text-xs text-muted-foreground">未检测到参数维度</p>
          </div>
        </CardContent>
      </Card>
    )
  }

  const option = buildChartOption(
    paramKeys,
    dimCount,
    results,
    param_grid,
    dimCount >= 2 ? paramKeys[selectedX] : paramKeys[0],
    dimCount >= 2 ? paramKeys[selectedY] : undefined,
    // I1-085: 越小越好目标反向配色（最差回撤不再显示为「最优」端色）
    LOWER_IS_BETTER_OBJECTIVES.has(gridJob.objective ?? ''),
  )

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs font-semibold">参数敏感性分析</CardTitle>
      </CardHeader>
      <CardContent>
        {dimCount >= 2 && (
          <div className="mb-3 flex items-center gap-3 text-[var(--bt-font-sm)]">
            <span className="text-muted-foreground">X 轴:</span>
            <select
              value={selectedX}
              onChange={(e) => {
                const x = Number(e.target.value)
                setSelectedX(x)
                if (selectedY === x) {
                  setSelectedY((y) => (y < x ? y : y + 1))
                }
              }}
              className="h-6 rounded border bg-background px-2 text-[var(--bt-font-sm)] focus:outline-none focus:ring-1 focus:ring-primary"
            >
              {paramKeys.map((k, i) => (
                <option key={k} value={i} disabled={i === selectedY}>
                  {k}
                </option>
              ))}
            </select>
            <span className="text-muted-foreground">Y 轴:</span>
            <select
              value={selectedY}
              onChange={(e) => {
                const y = Number(e.target.value)
                setSelectedY(y)
                if (selectedX === y) {
                  setSelectedX((x) => (x < y ? x : x + 1))
                }
              }}
              className="h-6 rounded border bg-background px-2 text-[var(--bt-font-sm)] focus:outline-none focus:ring-1 focus:ring-primary"
            >
              {paramKeys.map((k, i) => (
                <option key={k} value={i} disabled={i === selectedX}>
                  {k}
                </option>
              ))}
            </select>
          </div>
        )}
        <div className="h-72">
          <EChartsWrapper
            option={option}
            aria-label="参数敏感度热力图: 横轴为参数取值, 纵轴为目标指标, 颜色代表数值高低"
          />
        </div>
      </CardContent>
    </Card>
  )
}

function buildChartOption(
  paramKeys: string[],
  dimCount: number,
  results: GridComboResult[],
  param_grid?: Record<string, Array<number | string>>,
  xKey?: string,
  yKey?: string,
  lowerIsBetter = false,
): EChartsOption {
  const actualXKey = xKey ?? paramKeys[0]
  const actualYKey = yKey ?? paramKeys[1]
  if (dimCount === 1) {
    return buildBarOption(actualXKey, results, lowerIsBetter)
  }
  return buildHeatmapOption(actualXKey, actualYKey, results, param_grid, lowerIsBetter)
}

function buildBarOption(
  paramKey: string,
  results: GridComboResult[],
  lowerIsBetter = false,
): EChartsOption {
  // 按参数值分组，取平均 objective_value
  const groups = new Map<string, { sum: number; count: number }>()
  for (const r of results) {
    // I1-090: 非有限 objective_value（NaN/±Inf）与 null 同过滤，防 NaN 均值传播
    if (r.params == null || r.objective_value == null || !Number.isFinite(r.objective_value)) continue
    const val = r.params[paramKey]
    if (val == null) continue
    const key = String(val)
    const entry = groups.get(key) ?? { sum: 0, count: 0 }
    entry.sum += r.objective_value
    entry.count += 1
    groups.set(key, entry)
  }

  const entries = Array.from(groups.entries())
    .map(([k, v]) => ({ label: k, value: v.sum / v.count }))
    .sort((a, b) => {
      const na = Number(a.label)
      const nb = Number(b.label)
      if (!isNaN(na) && !isNaN(nb)) return na - nb
      return a.label.localeCompare(b.label)
    })

  return {
    tooltip: {
      trigger: 'axis',
      formatter: (params: unknown) => {
        const p = (params as Array<{ name: string; value: number }>)[0]
        return `${escapeHtml(paramKey)}: ${escapeHtml(p.name)}<br/>目标值: ${p.value.toFixed(4)}`
      },
    },
    grid: { left: 60, right: 20, top: 20, bottom: 40 },
    xAxis: {
      type: 'category',
      data: entries.map((e) => e.label),
      name: paramKey,
      nameLocation: 'center',
      nameGap: 25,
      axisLabel: { fontSize: 10, rotate: entries.length > 8 ? 30 : 0 },
    },
    yAxis: {
      type: 'value',
      name: '目标值',
      axisLabel: { fontSize: 10 },
    },
    series: [
      {
        type: 'bar',
        data: entries.map((e) => e.value),
        itemStyle: {
          color: {
            type: 'linear',
            x: 0, y: 0, x2: 0, y2: 1,
            // F5: 渐变两端 token 化（顶=优→up，底=劣→down）；中性过渡色 token 化为 noChange
            // I1-085: 越小越好目标反向 —— 柱顶=高值端=劣 → down，柱底=低值端=优 → up
            colorStops: lowerIsBetter
              ? [
                  { offset: 0, color: CHART_COLORS.down },
                  { offset: 0.5, color: CHART_COLORS.noChange },
                  { offset: 1, color: CHART_COLORS.up },
                ]
              : [
                  { offset: 0, color: CHART_COLORS.up },
                  { offset: 0.5, color: CHART_COLORS.noChange },
                  { offset: 1, color: CHART_COLORS.down },
                ],
          },
        },
      },
    ],
  }
}

function buildHeatmapOption(
  xKey: string,
  yKey: string,
  results: GridComboResult[],
  param_grid?: Record<string, Array<number | string>>,
  lowerIsBetter = false,
): EChartsOption {
  // 从 param_grid 或 results 中提取有序的唯一值
  const xValues = extractUniqueValues(xKey, results, param_grid)
  const yValues = extractUniqueValues(yKey, results, param_grid)

  const xIndex = new Map(xValues.map((v, i) => [String(v), i]))
  const yIndex = new Map(yValues.map((v, i) => [String(v), i]))

  // 按 (x, y) 聚合并求平均
  const cellMap = new Map<string, { sum: number; count: number }>()
  for (const r of results) {
    // I1-090: 非有限 objective_value 过滤（NaN 累加 → visualMap min/max NaN 失效）
    if (r.params == null || r.objective_value == null || !Number.isFinite(r.objective_value)) continue
    const xv = r.params[xKey]
    const yv = r.params[yKey]
    if (xv == null || yv == null) continue
    // I1-091: JSON 数组键替代 `|||` 拼接 —— 字符串参数值含分隔符时不再撞键/错位拆分
    const key = JSON.stringify([xv, yv])
    const entry = cellMap.get(key) ?? { sum: 0, count: 0 }
    entry.sum += r.objective_value
    entry.count += 1
    cellMap.set(key, entry)
  }

  const data: Array<[number, number, number]> = []
  const values: number[] = []
  for (const [key, entry] of cellMap) {
    const [xs, ys] = JSON.parse(key) as [string, string]
    // JSON.parse 会把数值参数还原为 number，而索引 Map 以 String(v) 建键，必须同侧 String 化
    const xi = xIndex.get(String(xs))
    const yi = yIndex.get(String(ys))
    if (xi == null || yi == null) continue
    const avg = entry.sum / entry.count
    data.push([xi, yi, avg])
    values.push(avg)
  }

  const minVal = values.length > 0 ? Math.min(...values) : 0
  const maxVal = values.length > 0 ? Math.max(...values) : 1

  return {
    tooltip: {
      formatter: (params: unknown) => {
        const p = params as { data: [number, number, number] }
        const xi = p.data[0]
        const yi = p.data[1]
        const val = p.data[2]
        return `${escapeHtml(xKey)}: ${escapeHtml(String(xValues[xi]))}<br/>${escapeHtml(yKey)}: ${escapeHtml(String(yValues[yi]))}<br/>目标值: ${val.toFixed(4)}`
      },
    },
    grid: { left: 70, right: 40, top: 20, bottom: 50 },
    xAxis: {
      type: 'category',
      data: xValues.map(String),
      name: xKey,
      nameLocation: 'center',
      nameGap: 30,
      axisLabel: { fontSize: 10, rotate: xValues.length > 6 ? 30 : 0 },
      splitArea: { show: true },
    },
    yAxis: {
      type: 'category',
      data: yValues.map(String),
      name: yKey,
      nameLocation: 'center',
      nameGap: 50,
      axisLabel: { fontSize: 10 },
      splitArea: { show: true },
    },
    visualMap: {
      min: minVal,
      max: maxVal,
      calculable: true,
      orient: 'horizontal',
      left: 'center',
      bottom: 0,
      inRange: {
        // F5: 色带顺序为 min(劣)→中性→max(优)；中性色 token 化为 noChange
        // I1-085: 越小越好目标反向（低值端=优 → down/up 互换）
        color: lowerIsBetter
          ? [CHART_COLORS.up, CHART_COLORS.noChange, CHART_COLORS.down]
          : [CHART_COLORS.down, CHART_COLORS.noChange, CHART_COLORS.up],
      },
      textStyle: { fontSize: 10 },
    },
    series: [
      {
        type: 'heatmap',
        data,
        label: {
          show: true,
          fontSize: 10,
          formatter: (params: unknown) => {
            const p = params as { data: [number, number, number] }
            return p.data[2].toFixed(3)
          },
        },
        emphasis: {
          // F5: hover 阴影为装饰性黑色半透明，无语义 token 对应，保留原值
          itemStyle: { shadowBlur: 10, shadowColor: 'rgba(0,0,0,0.5)' },
        },
      },
    ],
  }
}

function extractUniqueValues(
  key: string,
  results: GridComboResult[],
  param_grid?: Record<string, Array<number | string>>,
): Array<number | string> {
  // 优先使用 param_grid 中定义的值（保持顺序）
  if (param_grid?.[key] && param_grid[key].length > 0) {
    return param_grid[key]
  }
  // 兜底：从 results 中提取并排序
  const seen = new Set<string>()
  const values: Array<number | string> = []
  for (const r of results) {
    if (r.params == null) continue
    const v = r.params[key]
    if (v == null) continue
    const sv = String(v)
    if (!seen.has(sv)) {
      seen.add(sv)
      values.push(v as number | string)
    }
  }
  // 尝试按数值排序
  const allNumeric = values.every((v) => !isNaN(Number(v)))
  if (allNumeric) {
    values.sort((a, b) => Number(a) - Number(b))
  }
  return values
}