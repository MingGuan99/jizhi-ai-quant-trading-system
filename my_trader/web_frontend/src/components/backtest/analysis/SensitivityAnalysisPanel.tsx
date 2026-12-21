import { useState, useMemo, useCallback } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { Loader2, Activity, AlertCircle } from 'lucide-react'
import { runSensitivityAnalysis } from '../shared/backtestApi'
import type { SensitivityAnalysisResponse } from '../shared/backtestApi'
import { toast } from 'sonner'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { asTooltipParams, seriesNumericValue } from '@/lib/echarts-types'
import { CHART_COLORS, withAlpha } from '@/lib/chart-theme'
import { escapeHtml } from '@/lib/format'

interface SensitivityAnalysisPanelProps {
  /** 基准回测 job_id，作为敏感性分析的参数模板 */
  jobId: string | null
}

// I1-405 (2026-08-17 盲核): 选项与后端 sensitivity target_metric 白名单
// (_VALID_DIRECT_METRIC_KEYS) 对齐 —— sortino/calmar 非直接 metrics 键
// （敏感性无派生逻辑，保留则恒空/必 400），已移除
const METRIC_OPTIONS = [
  { value: 'sharpe_ratio', label: 'Sharpe Ratio' },
  { value: 'total_return_pct', label: '累计收益 %' },
  { value: 'annualized_return_pct', label: '年化收益 %' },
  { value: 'max_drawdown_pct', label: '最大回撤 %' },
  { value: 'win_rate_pct', label: '胜率 %' },
  { value: 'profit_factor', label: '盈亏比' },
]

type InputMode = 'manual' | 'range'

export function SensitivityAnalysisPanel({ jobId }: SensitivityAnalysisPanelProps) {
  const [paramName, setParamName] = useState('')
  const [paramValuesRaw, setParamValuesRaw] = useState('')
  const [targetMetric, setTargetMetric] = useState('sharpe_ratio')
  const [loading, setLoading] = useState(false)
  const [result, setResult] = useState<SensitivityAnalysisResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [inputMode, setInputMode] = useState<InputMode>('manual')
  const [rangeStart, setRangeStart] = useState('')
  const [rangeEnd, setRangeEnd] = useState('')
  const [rangeStep, setRangeStep] = useState('1')

  const paramValues = useMemo(() => {
    if (inputMode === 'range') {
      const start = Number(rangeStart)
      const end = Number(rangeEnd)
      const step = Number(rangeStep) || 1
      if (!Number.isFinite(start) || !Number.isFinite(end) || !Number.isFinite(step)) {
        return []
      }
      const values: number[] = []
      const direction = start < end ? 1 : -1
      const absStep = Math.abs(step)
      // I1-105: 浮点累加产生 0.30000000000000004 类噪声参数值 —— 按步长小数位
      // 精度 round，并改用乘法推进（i*step）
      // I1-367 (2026-08-17 盲核): 科学计数法步长（如 1e-7）下 String() 无 '.'、
      // 旧口径 decimals=0 → 全部 round 成整数、50 个重复 0 提交后端。指数记法按
      // 「尾数小数位 - 指数」求精度（1e-7→7、1.5e-3→4），线性记法沿用原口径。
      const stepStr = String(absStep)
      const decimals = stepStr.includes('e') || stepStr.includes('E')
        ? (() => {
            const [mantissa = '1', expStr] = stepStr.split(/[eE]/)
            const mantDecimals = (mantissa.split('.')[1] ?? '').length
            return Math.max(0, Math.min(10, mantDecimals - Number(expStr ?? 0)))
          })()
        : Math.max(0, Math.min(10, (stepStr.split('.')[1] ?? '').length))
      const round = (v: number) => {
        const f = 10 ** decimals
        return Math.round(v * f) / f
      }
      const n = Math.floor((Math.abs(end - start) + 1e-12) / absStep)
      for (let i = 0; i <= n; i++) {
        const v = round(start + i * absStep * direction)
        if (direction > 0 ? v <= end : v >= end) values.push(v)
        if (values.length >= 50) break
      }
      return values
    }
    return paramValuesRaw
      .split(/[,，\s]+/)
      .map((s) => s.trim())
      .filter(Boolean)
      .map((s) => {
        const n = Number(s)
        return Number.isFinite(n) && s !== '' ? n : s
      })
  }, [paramValuesRaw, inputMode, rangeStart, rangeEnd, rangeStep])

  const runAnalysis = useCallback(async () => {
    if (!jobId) {
      toast.error('请先选择一个已完成的回测任务')
      return
    }
    if (!paramName.trim()) {
      toast.error('请输入参数名')
      return
    }
    if (paramValues.length === 0) {
      toast.error('请输入参数值列表')
      return
    }
    if (paramValues.length > 50) {
      toast.error('参数值最多 50 个')
      return
    }

    setLoading(true)
    setError(null)
    setResult(null)
    try {
      const resp = await runSensitivityAnalysis({
        param_name: paramName.trim(),
        param_values: paramValues,
        base_job_id: jobId,
        target_metric: targetMetric,
      })
      const data = resp.data
      if (!data) {
        throw new Error('敏感性分析请求失败')
      }
      setResult(data)
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      setError(msg)
      toast.error(`敏感性分析失败: ${msg}`)
    } finally {
      setLoading(false)
    }
  }, [jobId, paramName, paramValues, targetMetric])

  const chartOption = useMemo<EChartsOption | null>(() => {
    if (!result || result.sensitivity.length === 0) return null
    const points = result.sensitivity.filter((p) => p.value != null && Number.isFinite(p.value as number))
    if (points.length === 0) return null

    const xValues = points.map((p) => p.param_value)
    const numericX = xValues.every((v) => typeof v === 'number')

    return {
      tooltip: {
        trigger: 'axis',
        formatter: (params: unknown) => {
          const p = asTooltipParams(params)[0]
          const x = p?.axisValue ?? (Array.isArray(p?.value) ? p.value[0] : undefined)
          const y = seriesNumericValue(p?.value)
          // tooltip 经 ECharts innerHTML 渲染: param_name/param_value/target_metric 来自
          // 服务端分析结果 (策略参数, 用户可控), 必须转义防存储型 XSS.
          return `<div class="text-xs">${escapeHtml(result.param_name)}=${escapeHtml(String(x ?? ''))}</div><div>${escapeHtml(result.target_metric)}: ${y != null ? y.toFixed(4) : '—'}</div>`
        },
      },
      grid: { left: 50, right: 20, top: 20, bottom: 30 },
      xAxis: {
        type: numericX ? 'value' : 'category',
        name: result.param_name,
        nameLocation: 'center',
        nameGap: 22,
        nameTextStyle: { fontSize: 11 },
        axisLabel: { fontSize: 11 },
        splitLine: { show: false },
        data: numericX ? undefined : xValues,
      },
      yAxis: {
        type: 'value',
        name: result.target_metric,
        nameLocation: 'center',
        nameGap: 35,
        nameTextStyle: { fontSize: 11 },
        axisLabel: { fontSize: 11 },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.border } },
      },
      series: [
        {
          type: 'line',
          data: numericX
            ? points.map((p) => [p.param_value, p.value as number])
            : points.map((p) => p.value as number),
          smooth: true,
          symbol: 'circle',
          symbolSize: 6,
          // M-P2-3: 敏感性曲线用 down（绿）token + withAlpha，禁硬编码西方绿
          lineStyle: { color: CHART_COLORS.down, width: 2 },
          itemStyle: { color: CHART_COLORS.down },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0, y: 0, x2: 0, y2: 1,
              colorStops: [
                { offset: 0, color: withAlpha(CHART_COLORS.down, 0.2) },
                { offset: 1, color: withAlpha(CHART_COLORS.down, 0.02) },
              ],
            },
          },
        },
      ],
    }
  }, [result])

  if (!jobId) {
    return (
      <Card>
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <Activity className="h-3 w-3" />
            参数敏感性分析
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[200px] flex-col items-center justify-center gap-2 rounded border text-sm text-muted-foreground">
            <Activity className="h-6 w-6" />
            <span>选择左侧已完成的任务后，可进行参数敏感性分析</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs flex items-center gap-1.5">
          <Activity className="h-3 w-3" />
          参数敏感性分析
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-3">
        <div className="space-y-3">
          <div className="flex flex-col gap-3 sm:flex-row sm:items-end">
            <div className="flex-1 space-y-1">
              <label htmlFor="sens-param-name" className="text-xs text-muted-foreground">参数名</label>
              <Input
                id="sens-param-name"
                data-testid="sensitivity-param-name"
                placeholder="例如：window"
                value={paramName}
                onChange={(e) => setParamName(e.target.value)}
                className="h-7 text-xs"
              />
            </div>
            <div className="flex-1 space-y-1">
              <label htmlFor="sens-target-metric" className="text-xs text-muted-foreground">目标指标</label>
              <Select
                id="sens-target-metric"
                data-testid="sensitivity-target-metric"
                options={METRIC_OPTIONS}
                value={targetMetric}
                onChange={(e) => setTargetMetric(e.target.value)}
                className="w-full"
              />
            </div>
            <Button
              data-testid="sensitivity-run"
              size="sm"
              className="h-7 text-xs"
              onClick={runAnalysis}
              disabled={loading}
            >
              {loading && <Loader2 className="mr-1 h-3 w-3 animate-spin" />}
              运行分析
            </Button>
          </div>

          <div className="flex rounded-md border border-input overflow-hidden">
            <button
              type="button"
              onClick={() => setInputMode('manual')}
              className={`flex-1 px-3 py-1 text-xs transition-colors ${
                inputMode === 'manual'
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-background text-muted-foreground hover:bg-accent'
              }`}
            >
              手动输入
            </button>
            <button
              type="button"
              onClick={() => setInputMode('range')}
              className={`flex-1 px-3 py-1 text-xs transition-colors ${
                inputMode === 'range'
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-background text-muted-foreground hover:bg-accent'
              }`}
            >
              数值范围
            </button>
          </div>

          {inputMode === 'manual' ? (
            <div className="space-y-1">
              <label htmlFor="sens-param-values" className="text-xs text-muted-foreground">参数值（用逗号或空格分隔）</label>
              <Input
                id="sens-param-values"
                data-testid="sensitivity-param-values"
                placeholder="例如：10, 20, 30, 40, 50"
                value={paramValuesRaw}
                onChange={(e) => setParamValuesRaw(e.target.value)}
                className="h-7 text-xs"
              />
            </div>
          ) : (
            <div className="flex gap-2">
              <div className="flex-1 space-y-1">
                <label htmlFor="sens-range-start" className="text-xs text-muted-foreground">起始值</label>
                <Input
                  id="sens-range-start"
                  type="number"
                  placeholder="10"
                  value={rangeStart}
                  onChange={(e) => setRangeStart(e.target.value)}
                  className="h-7 text-xs"
                />
              </div>
              <div className="flex-1 space-y-1">
                <label htmlFor="sens-range-end" className="text-xs text-muted-foreground">结束值</label>
                <Input
                  id="sens-range-end"
                  type="number"
                  placeholder="50"
                  value={rangeEnd}
                  onChange={(e) => setRangeEnd(e.target.value)}
                  className="h-7 text-xs"
                />
              </div>
              <div className="flex-1 space-y-1">
                <label htmlFor="sens-range-step" className="text-xs text-muted-foreground">步长</label>
                <Input
                  id="sens-range-step"
                  type="number"
                  placeholder="1"
                  value={rangeStep}
                  onChange={(e) => setRangeStep(e.target.value)}
                  className="h-7 text-xs"
                />
              </div>
            </div>
          )}

          {inputMode === 'range' && paramValues.length > 0 && (
            <div className="text-xs text-muted-foreground">
              生成 {paramValues.length} 个值：{paramValues.slice(0, 10).join(', ')}
              {paramValues.length > 10 && '...'}
            </div>
          )}
        </div>

        {error && (
          <div className="flex items-start gap-1.5 rounded border border-destructive/30 bg-destructive/10 p-2 text-xs text-destructive">
            <AlertCircle className="mt-0.5 h-3 w-3 shrink-0" />
            <span>{error}</span>
          </div>
        )}

        {result && (
          <div className="space-y-2">
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>
                参数：<span className="font-medium text-foreground">{result.param_name}</span>
              </span>
              <span>
                基准 job：<span className="font-mono text-foreground">{result.base_job_id.slice(0, 10)}…</span>
              </span>
              <span>
                目标指标：<span className="font-medium text-foreground">{result.target_metric}</span>
              </span>
            </div>

            {chartOption ? (
              <div className="w-full rounded border" style={{ height: 'var(--bt-chart-h, 300px)' }}>
                <EChartsWrapper
                  option={chartOption}
                  style={{ height: 'var(--bt-chart-h, 300px)' }}
                  aria-label="敏感度分析图: 各参数取值对目标指标的影响曲线"
                />
              </div>
            ) : (
              <div className="flex min-h-[200px] flex-col items-center justify-center gap-2 rounded border text-sm text-muted-foreground">
                <AlertCircle className="h-5 w-5" />
                {/* I1-002: 后端响应元素含 job_id/status/base_value（子任务刚提交为
                  PENDING），指标值需按 job_id 轮询聚合 —— 如实告知而非误导成「分析无数据」 */}
                {result.sensitivity.some((p) => p.status === 'PENDING') ? (
                  <span>子任务已提交并排队执行（PENDING）—— 本面板不自动轮询，请稍后重新运行分析以收集各参数取值下的指标。</span>
                ) : (
                  <span>后端返回的指标值为空，暂无可视化数据</span>
                )}
                {result.note && <span className="text-xs">{result.note}</span>}
              </div>
            )}

            {result.note && chartOption && (
              <p className="text-xs text-muted-foreground/60">{result.note}</p>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  )
}
