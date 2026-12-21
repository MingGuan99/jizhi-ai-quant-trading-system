import type { ApiResponse } from './types'
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { EChartsOption } from 'echarts'
import {
  TrendingUp,
  BarChart3,
  Grid3x3,
  Loader2,
  RefreshCw,
} from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'

import { Select } from '@/components/ui/select'
import { fetchWithAuth, apiUrl } from '@/lib/auth'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { escapeHtml } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'

interface ICData {
  factor_id: string
  expression: string
  n_samples: number
  mean: number
  std: number
  min: number
  max: number
  positive_ratio: number
  skew: number
  kurtosis: number
  histogram: { bin_centers: number[]; counts: number[] }
}

interface CorrelationCell {
  row: string
  col: string
  value: number
  p_value: number | null
}

interface CorrelationMatrix {
  factors: string[]
  matrix: CorrelationCell[]
}

interface ICAnalysisState {
  rollingWindow: number
  histogramBins: number
  selectedFactorIds: string[]
  chartTab: 'rolling' | 'histogram' | 'correlation'
}

interface RollingICResponse {
  dates: string[]
  series: Record<string, { ic: number[]; rank_ic: number[] }>
  window: number
}


const CHART_THEME = {
  textStyle: { color: '#94a3b8' },
  backgroundColor: 'transparent' as const,
}

const MAX_FACTOR_SELECTION = 10

const ROLLING_WINDOW_OPTIONS = [
  { value: '20', label: '20 日' },
  { value: '60', label: '60 日' },
  { value: '120', label: '120 日' },
]

const HISTOGRAM_BINS_OPTIONS = [
  { value: '20', label: '20 箱' },
  { value: '30', label: '30 箱' },
  { value: '50', label: '50 箱' },
]

const SERIES_COLORS = [
  '#f59e0b',
  '#3b82f6',
  '#10b981',
  '#ef4444',
  '#8b5cf6',
  '#ec4899',
  '#06b6d4',
  '#f97316',
  '#84cc16',
  '#6366f1',
]

function resolveFactorLabel(factor: ICFactorItem): string {
  return factor.display_name || factor.expression.slice(0, 40) || factor.id
}

function buildRollingICOption(
  data: RollingICResponse | null,
  state: ICAnalysisState,
  factors: ICFactorItem[],
): EChartsOption | null {
  if (!data || !data.dates || data.dates.length === 0) return null

  const factorIdToLabel = new Map(factors.map((f) => [f.id, resolveFactorLabel(f)]))

  const icSeries = state.selectedFactorIds
    .filter((id) => data.series[id]?.ic)
    .map((id, idx) => ({
      name: `${factorIdToLabel.get(id) || id} IC`,
      type: 'line' as const,
      data: data.series[id].ic,
      smooth: true,
      itemStyle: { color: SERIES_COLORS[idx % SERIES_COLORS.length] },
      lineStyle: { width: 1.5 },
      showSymbol: false,
    }))

  const rankIcSeries = state.selectedFactorIds
    .filter((id) => data.series[id]?.rank_ic)
    .map((id, idx) => ({
      name: `${factorIdToLabel.get(id) || id} Rank IC`,
      type: 'line' as const,
      data: data.series[id].rank_ic,
      smooth: true,
      itemStyle: { color: SERIES_COLORS[(idx + 3) % SERIES_COLORS.length] },
      lineStyle: { width: 1.5, type: 'dashed' as const },
      showSymbol: false,
    }))

  return {
    ...CHART_THEME,
    tooltip: {
      trigger: 'axis' as const,
      axisPointer: { type: 'cross' as const },
    },
    legend: {
      data: [...icSeries.map((s) => s.name), ...rankIcSeries.map((s) => s.name)],
      textStyle: { color: '#94a3b8', fontSize: 10 },
      type: 'scroll' as const,
      bottom: 0,
    },
    grid: { top: 30, right: 16, bottom: 50, left: 55 },
    xAxis: {
      type: 'category' as const,
      data: data.dates,
      axisLabel: { color: '#94a3b8', fontSize: 10, rotate: 45 },
      axisLine: { lineStyle: { color: '#475569' } },
    },
    yAxis: {
      type: 'value' as const,
      name: 'IC',
      nameTextStyle: { color: '#94a3b8', fontSize: 10 },
      axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v: number) => v.toFixed(3) },
      splitLine: { lineStyle: { color: '#334155' } },
    },
    series: [...icSeries, ...rankIcSeries],
  }
}

function buildHistogramOption(
  data: ICData | null,
  factor: ICFactorItem | null,
): EChartsOption | null {
  if (!data || !data.histogram || data.histogram.bin_centers.length === 0) return null

  const boundaries = data.histogram.bin_centers
  const histCounts = data.histogram.counts

  const barData = histCounts.map((count, i) => ({
    value: count,
    itemStyle: {
      // A 股约定红正绿负，与 index.css --up/--down 方向一致
      color: boundaries[i] >= 0 ? '#ef4444' : '#10b981',
    },
  }))

  const meanVal = data.mean
  // 均值线落点：取距均值最近的 bin center 索引
  let meanIdx = 0
  let minDist = Infinity
  boundaries.forEach((b, i) => {
    const d = Math.abs(b - meanVal)
    if (d < minDist) {
      minDist = d
      meanIdx = i
    }
  })

  return {
    ...CHART_THEME,
    tooltip: {
      trigger: 'axis' as const,
      formatter: (params: unknown) => {
        const p = Array.isArray(params) ? params[0] : params
        if (!p || typeof p !== 'object') return ''
        const dataIndex = (p as { dataIndex?: number }).dataIndex ?? 0
        const center = boundaries[dataIndex]
        const count = (p as { value?: number }).value ?? 0
        return `IC 中值: ${center.toFixed(4)}<br/>频数: ${count}`
      },
    },
    grid: { top: 40, right: 16, bottom: 50, left: 55 },
    xAxis: {
      type: 'category' as const,
      data: boundaries.map((b) => `${b.toFixed(3)}`),
      axisLabel: { color: '#94a3b8', fontSize: 9, rotate: 45 },
      axisLine: { lineStyle: { color: '#475569' } },
      name: 'IC',
      nameTextStyle: { color: '#94a3b8', fontSize: 10 },
    },
    yAxis: {
      type: 'value' as const,
      name: '频数',
      nameTextStyle: { color: '#94a3b8', fontSize: 10 },
      axisLabel: { color: '#94a3b8', fontSize: 10 },
      splitLine: { lineStyle: { color: '#334155' } },
    },
    series: [
      {
        type: 'bar' as const,
        data: barData,
        barWidth: '90%',
        markLine: {
          silent: true,
          symbol: 'none' as const,
          lineStyle: { color: '#f59e0b', width: 2, type: 'dashed' as const },
          data: [
            {
              name: '均值',
              xAxis: meanIdx,
              label: {
                formatter: `均值 ${meanVal.toFixed(4)}`,
                color: '#f59e0b',
                fontSize: 10,
              },
            },
          ],
        },
      },
    ],
    graphic: [
      {
        type: 'text' as const,
        left: 60,
        top: 8,
        style: {
          text: `μ=${meanVal.toFixed(4)}  σ=${data.std.toFixed(4)}  偏度=${data.skew.toFixed(2)}  峰度=${data.kurtosis.toFixed(2)}  正比率=${(data.positive_ratio * 100).toFixed(1)}%  (n=${data.n_samples})`,
          fill: '#94a3b8',
          fontSize: 11,
          fontFamily: 'monospace',
        },
      },
    ],
    title: factor
      ? {
          text: `因子: ${resolveFactorLabel(factor)}`,
          textStyle: { color: '#94a3b8', fontSize: 11 },
          left: 60,
          top: 24,
        }
      : undefined,
  }
}

function buildCorrelationOption(
  matrix: CorrelationMatrix | null,
): EChartsOption | null {
  if (!matrix || matrix.factors.length === 0) return null

  const n = matrix.factors.length
  const data: Array<[number, number, number | string | null]> = []

  for (let r = 0; r < n; r++) {
    for (let c = 0; c < n; c++) {
      const cell = matrix.matrix.find(
        (m) =>
          (m.row === matrix.factors[r] && m.col === matrix.factors[c]) ||
          (m.row === matrix.factors[c] && m.col === matrix.factors[r]),
      )
      const val = cell ? cell.value : r === c ? 1 : 0
      // J-008: 常数 IC 序列 corrcoef 产出 NaN (JSONResponse 转 null), 保留 null 交给渲染层显示 '—'
      data.push([c, r, val != null && Number.isFinite(val) ? Number(val.toFixed(4)) : null])
    }
  }

  const labels = matrix.factors.map((f) => {
    const found = matrix.matrix.find((m) => m.row === f)
    if (found) {
      const label = f.length > 12 ? f.slice(0, 12) + '…' : f
      return label
    }
    return f.length > 12 ? f.slice(0, 12) + '…' : f
  })

  return {
    ...CHART_THEME,
    tooltip: {
      formatter: (params: unknown) => {
        const p = params as { dataIndex?: number; value?: unknown }
        if (!p || typeof p.dataIndex !== 'number') return ''
        const rowIdx = Math.floor(p.dataIndex / n)
        const colIdx = p.dataIndex % n
        const rFactor = matrix.factors[rowIdx]
        const cFactor = matrix.factors[colIdx]
        const val = p.value as [number, number, number | null] | undefined
        const v = val?.[2]
        // tooltip 经 ECharts innerHTML 渲染: 因子名来自服务端因子库 (策略代码可控),
        // 必须转义防存储型 XSS.
        return `<div style="font-size:11px">
          <b>${escapeHtml(rFactor)}</b> × <b>${escapeHtml(cFactor)}</b><br/>
          相关系数: <span style="color:${(v ?? 0) >= 0 ? '#ef4444' : '#10b981'}">${v == null ? '—' : v.toFixed(4)}</span>
        </div>`
      },
    },
    grid: { top: 20, right: 20, bottom: 80, left: 80 },
    xAxis: {
      type: 'category' as const,
      data: labels,
      axisLabel: { color: '#94a3b8', fontSize: 10, rotate: 45 },
      axisLine: { lineStyle: { color: '#475569' } },
      splitArea: { show: true },
    },
    yAxis: {
      type: 'category' as const,
      data: labels,
      axisLabel: { color: '#94a3b8', fontSize: 10 },
      axisLine: { lineStyle: { color: '#475569' } },
      splitArea: { show: true },
      inverse: true,
    },
    visualMap: {
      min: -1,
      max: 1,
      calculable: true,
      orient: 'horizontal' as const,
      left: 'center',
      bottom: 10,
      textStyle: { color: '#94a3b8', fontSize: 10 },
      inRange: {
        // 负相关(绿) → 零(暗色) → 正相关(红)，与 index.css --up/--down 方向一致
        color: ['#10b981', '#334155', '#ef4444'],
      },
    },
    series: [
      {
        name: 'IC 相关系数',
        type: 'heatmap' as const,
        data,
        label: {
          show: n <= 8,
          color: '#fff',
          fontSize: 10,
          formatter: (p: { value?: unknown }) => {
            const v = p.value as [number, number, number | null] | undefined
            return v && v[2] != null ? v[2].toFixed(2) : ''
          },
        },
        emphasis: {
          itemStyle: {
            shadowBlur: 10,
            shadowColor: 'rgba(0, 0, 0, 0.5)',
          },
        },
      },
    ],
  }
}

interface ICFactorItem {
  id: string
  expression: string
  status: string
  ic?: number
  rank_ic?: number
  display_name?: string | null
  category?: string | null
}

interface ICVisualizationPanelProps {
  factors: ICFactorItem[]
}

export function ICVisualizationPanel({ factors }: ICVisualizationPanelProps) {
  const [state, setState] = useState<ICAnalysisState>({
    rollingWindow: 60,
    histogramBins: 30,
    selectedFactorIds: [],
    chartTab: 'rolling',
  })

  const [rollingICData, setRollingICData] = useState<RollingICResponse | null>(null)
  const [rollingICLoading, setRollingICLoading] = useState(false)
  const [rollingICError, setRollingICError] = useState<string | null>(null)

  const [histogramData, setHistogramData] = useState<ICData | null>(null)
  const [histogramLoading, setHistogramLoading] = useState(false)
  const [histogramError, setHistogramError] = useState<string | null>(null)

  const [correlationData, setCorrelationData] = useState<CorrelationMatrix | null>(null)
  const [correlationLoading, setCorrelationLoading] = useState(false)
  const [correlationError, setCorrelationError] = useState<string | null>(null)

  const mountedRef = useRef(true)
  // J-017b: loadHistogram 请求序号 (丢弃过期响应)
  const histogramSeqRef = useRef(0)
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  const selectedFactorObjects = useMemo(
    () => factors.filter((f) => state.selectedFactorIds.includes(f.id)),
    [factors, state.selectedFactorIds],
  )

  const toggleFactor = useCallback(
    (factorId: string) => {
      setState((prev) => {
        const isSelected = prev.selectedFactorIds.includes(factorId)
        if (isSelected) {
          return { ...prev, selectedFactorIds: prev.selectedFactorIds.filter((id) => id !== factorId) }
        }
        if (prev.selectedFactorIds.length >= MAX_FACTOR_SELECTION) {
          toast.error(`最多选择 ${MAX_FACTOR_SELECTION} 个因子`)
          return prev
        }
        return { ...prev, selectedFactorIds: [...prev.selectedFactorIds, factorId] }
      })
    },
    [],
  )

  const selectAllFactors = useCallback(() => {
    if (factors.length === 0) return
    const ids = factors.slice(0, MAX_FACTOR_SELECTION).map((f) => f.id)
    setState((prev) => ({ ...prev, selectedFactorIds: ids }))
  }, [factors])

  const clearFactorSelection = useCallback(() => {
    setState((prev) => ({ ...prev, selectedFactorIds: [] }))
  }, [])

  const loadRollingIC = useCallback(async () => {
    if (state.selectedFactorIds.length === 0) {
      toast.error('请先选择至少一个因子')
      return
    }
    setRollingICLoading(true)
    setRollingICError(null)
    try {
      const params = new URLSearchParams()
      params.set('factor_ids', state.selectedFactorIds.join(','))
      params.set('window', String(state.rollingWindow))
      const r = await fetchWithAuth<ApiResponse<RollingICResponse>>(
        apiUrl(`/api/factors/rolling-ic?${params.toString()}`),
      )
      if (!mountedRef.current) return
      if (r.ok && r.data?.success) {
        setRollingICData(r.data.data)
      } else {
        setRollingICError(r.data?.error ?? '滚动 IC 数据加载失败')
        setRollingICData(null)
      }
    } catch (e) {
      if (mountedRef.current) {
        setRollingICError(String(e))
        setRollingICData(null)
      }
    } finally {
      if (mountedRef.current) setRollingICLoading(false)
    }
  }, [state.selectedFactorIds, state.rollingWindow])

  const loadHistogram = useCallback(async () => {
    if (state.selectedFactorIds.length === 0) {
      toast.error('请先选择一个因子')
      return
    }
    // J-017b: 快速切换选中因子时旧响应可覆盖新因子, 序号守卫丢弃过期响应
    const seq = ++histogramSeqRef.current
    setHistogramLoading(true)
    setHistogramError(null)
    try {
      const factorId = state.selectedFactorIds[0]
      const r = await fetchWithAuth<ApiResponse<ICData>>(
        apiUrl(
          `/api/factors/ic-distribution?factor_id=${encodeURIComponent(factorId)}&bins=${state.histogramBins}`,
        ),
      )
      if (!mountedRef.current || seq !== histogramSeqRef.current) return
      if (r.ok && r.data?.success) {
        setHistogramData(r.data.data)
      } else {
        setHistogramError(r.data?.error ?? 'IC 分布数据加载失败')
        setHistogramData(null)
      }
    } catch (e) {
      if (mountedRef.current && seq === histogramSeqRef.current) {
        setHistogramError(String(e))
        setHistogramData(null)
      }
    } finally {
      if (mountedRef.current && seq === histogramSeqRef.current) setHistogramLoading(false)
    }
  }, [state.selectedFactorIds, state.histogramBins])

  const loadCorrelation = useCallback(async () => {
    if (state.selectedFactorIds.length < 2) {
      toast.error('相关系数矩阵需要至少选择 2 个因子')
      return
    }
    setCorrelationLoading(true)
    setCorrelationError(null)
    try {
      const r = await fetchWithAuth<ApiResponse<CorrelationMatrix>>(
        apiUrl('/api/factors/correlation-matrix'),
        {
          method: 'POST',
          body: JSON.stringify({ factor_ids: state.selectedFactorIds }),
        },
      )
      if (!mountedRef.current) return
      if (r.ok && r.data?.success) {
        setCorrelationData(r.data.data)
      } else {
        setCorrelationError(r.data?.error ?? '相关系数矩阵加载失败')
        setCorrelationData(null)
      }
    } catch (e) {
      if (mountedRef.current) {
        setCorrelationError(String(e))
        setCorrelationData(null)
      }
    } finally {
      if (mountedRef.current) setCorrelationLoading(false)
    }
  }, [state.selectedFactorIds])

  const loadCurrentTab = useCallback(() => {
    switch (state.chartTab) {
      case 'rolling':
        void loadRollingIC()
        break
      case 'histogram':
        void loadHistogram()
        break
      case 'correlation':
        void loadCorrelation()
        break
    }
  }, [state.chartTab, loadRollingIC, loadHistogram, loadCorrelation])

  const handleTabChange = useCallback((tab: string) => {
    setState((prev) => ({ ...prev, chartTab: tab as ICAnalysisState['chartTab'] }))
  }, [])

  useEffect(() => {
    if (state.selectedFactorIds.length > 0) {
      // eslint-disable-next-line react-hooks/set-state-in-effect -- 选中因子/参数变化触发 fetch+setState，由后端响应门控非 cascade，与 ABLiveView 同 pattern
      loadCurrentTab()
    }
  }, [state.selectedFactorIds, state.rollingWindow, state.histogramBins, state.chartTab, loadCurrentTab])

  const rollingICOption = useMemo(
    () => buildRollingICOption(rollingICData, state, factors),
    [rollingICData, state, factors],
  )

  const histogramOption = useMemo(
    () =>
      buildHistogramOption(
        histogramData,
        selectedFactorObjects[0] ?? null,
      ),
    [histogramData, selectedFactorObjects],
  )

  const correlationOption = useMemo(
    () => buildCorrelationOption(correlationData),
    [correlationData],
  )

  const hasSelected = state.selectedFactorIds.length > 0
  const hasEnoughForCorrelation = state.selectedFactorIds.length >= 2

  return (
    <div className="flex h-full flex-col gap-3 p-4">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2">
          <TrendingUp className="h-5 w-5 text-amber-400" />
          <div>
            <h2 className="text-lg font-semibold">IC 可视化分析</h2>
            <p className="text-xs text-muted-foreground">
              因子滚动 IC · IC 分布直方图 · 因子相关性热力图
            </p>
          </div>
        </div>
        <div className="flex items-center gap-2">
          <Button
            variant="outline"
            size="sm"
            onClick={loadCurrentTab}
            disabled={!hasSelected}
          >
            <RefreshCw className={cn('h-4 w-4 mr-1', (rollingICLoading || histogramLoading || correlationLoading) && 'animate-spin')} />
            刷新
          </Button>
        </div>
      </div>

      <div className="grid flex-1 grid-cols-12 gap-3 min-h-0">
        <Card className="col-span-3 flex flex-col min-h-0">
          <CardHeader className="pb-2">
            <CardTitle className="text-sm">因子选择</CardTitle>
          </CardHeader>
          <CardContent className="flex-1 min-h-0 flex flex-col gap-2">
            <div className="flex items-center gap-2">
              <span className="text-xs text-muted-foreground">
                已选 {state.selectedFactorIds.length}/{MAX_FACTOR_SELECTION}
              </span>
              <div className="ml-auto flex gap-1">
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-5 text-[10px] px-1"
                  onClick={selectAllFactors}
                  disabled={factors.length === 0}
                >
                  全选
                </Button>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-5 text-[10px] px-1"
                  onClick={clearFactorSelection}
                  disabled={state.selectedFactorIds.length === 0}
                >
                  清空
                </Button>
              </div>
            </div>

            <div className="flex items-center gap-2">
              <label htmlFor="icv-rolling-window" className="text-[10px] text-muted-foreground whitespace-nowrap">滚动窗口</label>
              <Select
                id="icv-rolling-window"
                value={String(state.rollingWindow)}
                onChange={(e) =>
                  setState((prev) => ({ ...prev, rollingWindow: Number(e.target.value) }))
                }
                options={ROLLING_WINDOW_OPTIONS}
                className="h-6 text-[11px] flex-1"
              />
            </div>

            <div className="flex items-center gap-2">
              <label htmlFor="icv-histogram-bins" className="text-[10px] text-muted-foreground whitespace-nowrap">直方图箱数</label>
              <Select
                id="icv-histogram-bins"
                value={String(state.histogramBins)}
                onChange={(e) =>
                  setState((prev) => ({ ...prev, histogramBins: Number(e.target.value) }))
                }
                options={HISTOGRAM_BINS_OPTIONS}
                className="h-6 text-[11px] flex-1"
              />
            </div>

            <div className="flex-1 min-h-0">
              <ScrollArea className="h-full">
                <div className="space-y-1 pr-1">
                  {factors.length === 0 && (
                    <div className="text-xs text-muted-foreground text-center py-4">
                      暂无因子数据
                    </div>
                  )}
                  {factors.map((factor) => {
                    const isSelected = state.selectedFactorIds.includes(factor.id)
                    return (
                      <label
                        key={factor.id}
                        className={cn(
                          'flex items-start gap-2 rounded border px-2 py-1.5 text-xs cursor-pointer transition-colors',
                          isSelected
                            ? 'border-amber-500/60 bg-amber-500/10'
                            : 'border-transparent hover:border-border hover:bg-accent/30',
                        )}
                      >
                        <input
                          type="checkbox"
                          checked={isSelected}
                          onChange={() => toggleFactor(factor.id)}
                          className="mt-0.5 h-3.5 w-3.5 accent-amber-500"
                        />
                        <div className="min-w-0 flex-1">
                          <div className="font-mono text-[11px] truncate">
                            {factor.display_name || factor.expression.slice(0, 30)}
                          </div>
                          <div className="text-[10px] text-muted-foreground truncate">
                            {factor.expression.slice(0, 45)}
                          </div>
                        </div>
                      </label>
                    )
                  })}
                </div>
              </ScrollArea>
            </div>

            {state.selectedFactorIds.length > 0 && (
              <div className="border-t pt-2">
                <div className="text-[10px] text-muted-foreground mb-1">已选因子</div>
                <div className="flex flex-wrap gap-1">
                  {selectedFactorObjects.map((f) => (
                    <Badge
                      key={f.id}
                      variant="secondary"
                      className="text-[10px] cursor-pointer"
                      onClick={() => toggleFactor(f.id)}
                    >
                      {resolveFactorLabel(f)} ✕
                    </Badge>
                  ))}
                </div>
              </div>
            )}
          </CardContent>
        </Card>

        <Card className="col-span-9 flex flex-col min-h-0">
          <CardHeader className="pb-2">
            <div className="flex items-center justify-between">
              <CardTitle className="text-sm">IC 分析图表</CardTitle>
              {/* J-008: radix Tabs 结构曾拆分为「Tabs(TabsList) 在 CardHeader + TabsContent 在
                  CardContent」两段, TabsContent 不在 Tabs 上下文内必抛错; 改为按钮切换 + 条件渲染 */}
              <div className="flex gap-1">
                <Button
                  variant={state.chartTab === 'rolling' ? 'default' : 'outline'}
                  size="sm"
                  className="text-[11px] h-6"
                  onClick={() => handleTabChange('rolling')}
                >
                  <TrendingUp className="h-3.5 w-3.5 mr-1" />
                  滚动 IC
                </Button>
                <Button
                  variant={state.chartTab === 'histogram' ? 'default' : 'outline'}
                  size="sm"
                  className="text-[11px] h-6"
                  onClick={() => handleTabChange('histogram')}
                >
                  <BarChart3 className="h-3.5 w-3.5 mr-1" />
                  IC 分布
                </Button>
                <Button
                  variant={state.chartTab === 'correlation' ? 'default' : 'outline'}
                  size="sm"
                  className="text-[11px] h-6"
                  onClick={() => handleTabChange('correlation')}
                >
                  <Grid3x3 className="h-3.5 w-3.5 mr-1" />
                  相关热力图
                </Button>
              </div>
            </div>
          </CardHeader>
          <CardContent className="flex-1 min-h-0 p-0">
            {state.chartTab === 'rolling' && (<div className="mt-0 h-full p-3">
              {!hasSelected ? (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  请在左侧选择至少一个因子
                </div>
              ) : rollingICLoading ? (
                <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
                  <Loader2 className="h-4 w-4 animate-spin" />
                  正在加载滚动 IC 数据...
                </div>
              ) : rollingICError ? (
                <div className="flex h-full flex-col items-center justify-center gap-2 text-xs">
                  <div className="text-red-400">{rollingICError}</div>
                  <Button variant="outline" size="sm" onClick={loadRollingIC}>
                    重试
                  </Button>
                </div>
              ) : rollingICOption ? (
                <div className="h-full w-full" role="img" aria-label="滚动 IC 时序图">
                  <EChartsWrapper
                    option={rollingICOption}
                    style={{ height: '100%', minHeight: '300px' }}
                  />
                </div>
              ) : (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  暂无滚动 IC 数据
                </div>
              )}
            </div>)}

            {state.chartTab === 'histogram' && (<div className="mt-0 h-full p-3">
              {!hasSelected ? (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  请在左侧选择一个因子
                </div>
              ) : histogramLoading ? (
                <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
                  <Loader2 className="h-4 w-4 animate-spin" />
                  正在加载 IC 分布数据...
                </div>
              ) : histogramError ? (
                <div className="flex h-full flex-col items-center justify-center gap-2 text-xs">
                  <div className="text-red-400">{histogramError}</div>
                  <Button variant="outline" size="sm" onClick={loadHistogram}>
                    重试
                  </Button>
                </div>
              ) : histogramOption ? (
                <div className="h-full w-full" role="img" aria-label="IC 分布直方图">
                  <EChartsWrapper
                    option={histogramOption}
                    style={{ height: '100%', minHeight: '300px' }}
                  />
                </div>
              ) : (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  暂无 IC 分布数据
                </div>
              )}
            </div>)}

            {state.chartTab === 'correlation' && (<div className="mt-0 h-full p-3">
              {!hasEnoughForCorrelation ? (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  相关系数矩阵需要至少选择 2 个因子
                </div>
              ) : correlationLoading ? (
                <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
                  <Loader2 className="h-4 w-4 animate-spin" />
                  正在计算因子相关系数...
                </div>
              ) : correlationError ? (
                <div className="flex h-full flex-col items-center justify-center gap-2 text-xs">
                  <div className="text-red-400">{correlationError}</div>
                  <Button variant="outline" size="sm" onClick={loadCorrelation}>
                    重试
                  </Button>
                </div>
              ) : correlationOption ? (
                <div className="h-full w-full" role="img" aria-label="因子相关热力图">
                  <EChartsWrapper
                    option={correlationOption}
                    style={{ height: '100%', minHeight: '300px' }}
                  />
                </div>
              ) : (
                <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
                  暂无相关系数数据
                </div>
              )}
            </div>)}
          </CardContent>
        </Card>
      </div>
    </div>
  )
}