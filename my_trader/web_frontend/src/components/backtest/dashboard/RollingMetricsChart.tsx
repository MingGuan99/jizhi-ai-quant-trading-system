import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { normalizeTimestamp } from '@/lib/format'
import { formatLocalYearMonth } from '@/components/backtest/shared/backtestFormat'
// M-P2-3: 语义无关色收敛到 token（grid/noChange/accent/info）
import { CHART_COLORS } from '@/lib/chart-theme'
import { asTooltipParams, seriesNumericValue } from '@/lib/echarts-types'
import { ChartEmptyState } from '../shared/ChartEmptyState'

/**
 * G-08 (2026-07-17): 滚动指标图表 —— 60 日滚动 Sharpe + 60 日滚动年化收益率.
 *
 * 数据来自后端 `_backtest_helpers.compute_rolling_sharpe / compute_rolling_return`
 * (metrics 中 rolling_sharpe_60d / rolling_return_60d 键), 与 equity_curve 逐点对齐:
 * 前 window-1 / window 个位置为 null (窗口未满), 渲染为断点.
 */
interface RollingMetricsChartProps {
  /** 60 日滚动 Sharpe 序列 (与 equity_curve 等长, 头部为 null) */
  rollingSharpe?: Array<number | null>
  /** 60 日滚动年化收益率序列 (小数, 与 equity_curve 等长, 头部为 null) */
  rollingReturn?: Array<number | null>
  /** 与序列逐点对齐的时间戳 (ms, 来自 equity_curve[].time); 缺省时退化为序号轴 */
  times?: number[]
}

function hasValidPoint(series?: Array<number | null>): series is Array<number | null> {
  return !!series && series.some((v) => typeof v === 'number' && Number.isFinite(v))
}

export function RollingMetricsChart({ rollingSharpe, rollingReturn, times }: RollingMetricsChartProps) {
  const option = useMemo<EChartsOption | null>(() => {
    const sharpe = hasValidPoint(rollingSharpe) ? rollingSharpe : null
    const ret = hasValidPoint(rollingReturn) ? rollingReturn : null
    if (!sharpe && !ret) return null

    const len = (sharpe ?? ret)?.length ?? 0
    const timeArr = times && times.length === len ? times : null
    const useTimeAxis = !!timeArr
    const xData = useTimeAxis ? undefined : Array.from({ length: len }, (_, i) => i)
    const toPoint = (v: number | null, i: number): [number, number | null] => {
      const x = timeArr ? normalizeTimestamp(timeArr[i]) : i
      return [x, typeof v === 'number' && Number.isFinite(v) ? v : null]
    }

    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'cross' },
        formatter: (params: unknown) => {
          const list = asTooltipParams(params)
          const p0 = list[0]
          let head: string
          if (useTimeAxis) {
            const ts = p0?.axisValue
            head = ts
              ? new Date(ts).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
              : ''
          } else {
            head = `第 ${p0?.axisValue ?? ''} 点`
          }
          let html = `<div class="text-xs">${head}</div>`
          for (const p of list) {
            const v = seriesNumericValue(p.value)
            if (p.seriesName === '滚动Sharpe(60d)') {
              html += `<div>滚动Sharpe(60d)：${v == null ? '-' : v.toFixed(2)}</div>`
            } else if (p.seriesName === '滚动年化收益(60d)') {
              html += `<div>滚动年化收益(60d)：${v == null ? '-' : (v * 100).toFixed(2) + '%'}</div>`
            }
          }
          return html
        },
      },
      legend: {
        data: ['滚动Sharpe(60d)', '滚动年化收益(60d)'],
        textStyle: { fontSize: 11 },
        top: 0,
      },
      grid: { left: 50, right: 56, top: 30, bottom: 30 },
      xAxis: useTimeAxis
        ? {
            type: 'time',
            axisLabel: {
              fontSize: 11,
              formatter: formatLocalYearMonth,
            },
          }
        : { type: 'category', data: xData, axisLabel: { fontSize: 11 } },
      yAxis: [
        {
          type: 'value',
          name: 'Sharpe',
          nameTextStyle: { fontSize: 11 },
          axisLabel: { fontSize: 11, formatter: (value: number) => value.toFixed(1) },
          splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
        },
        {
          type: 'value',
          name: '年化收益',
          nameTextStyle: { fontSize: 11 },
          axisLabel: { fontSize: 11, formatter: (value: number) => (value * 100).toFixed(0) + '%' },
          splitLine: { show: false },
        },
      ],
      dataZoom: [{ type: 'inside', start: 0, end: 100 }],
      series: [
        {
          name: '滚动Sharpe(60d)',
          type: 'line',
          yAxisIndex: 0,
          data: sharpe ? sharpe.map(toPoint) : [],
          smooth: true,
          symbol: 'none',
          connectNulls: false,
          lineStyle: { color: CHART_COLORS.info, width: 1.5 },
          markLine: {
            silent: true,
            symbol: 'none',
            lineStyle: { color: CHART_COLORS.noChange, type: 'dashed', width: 1 },
            label: { show: false },
            data: [{ yAxis: 0 }],
          },
        },
        {
          name: '滚动年化收益(60d)',
          type: 'line',
          yAxisIndex: 1,
          data: ret ? ret.map(toPoint) : [],
          smooth: true,
          symbol: 'none',
          connectNulls: false,
          lineStyle: { color: CHART_COLORS.accent, width: 1.5 },
        },
      ],
    }
  }, [rollingSharpe, rollingReturn, times])

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">滚动指标 (60 日)</CardTitle>
      </CardHeader>
      <CardContent>
        {!option ? (
          <div
            data-testid="rolling-metrics-chart"
            className="flex items-center justify-center rounded border border-dashed"
            style={{ minHeight: 'var(--bt-chart-h, 300px)' }}
          >
            <ChartEmptyState
              title="数据不足（权益点 < 60），无滚动指标"
              requirement="需权益点 ≥ 60（60 日滚动窗口）"
              hint="扩大回测区间（≥ 3 个月日线）后重跑"
            />
          </div>
        ) : (
          <div data-testid="rolling-metrics-chart" style={{ minHeight: 'var(--bt-chart-h, 300px)' }}>
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              allowExport
              exportFileName="rolling-metrics"
              aria-label="滚动指标图: 60 日滚动窗口的 Sharpe / 年化收益"
            />
          </div>
        )}
      </CardContent>
    </Card>
  )
}
