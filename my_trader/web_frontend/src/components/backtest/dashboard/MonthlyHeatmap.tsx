import type { BacktestResult } from '@/types/backtest'
// F5 修复 (2026-07-18): 本文件含 visualMap inRange 连续色带（跌→中性→涨）。
// 色带两端为涨/跌语义单色，已 token 化为 CHART_COLORS.up / CHART_COLORS.down；
// 中间中性色已 token 化为 noChange（master P0-3 统一），见下行内注释。
import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { monthlyReturnMatrix } from '@/lib/analytics'
import { CHART_COLORS } from '@/lib/chart-theme'
import type { EChartsCallbackDataParam, EChartsTooltipParam } from '@/lib/echarts-types'
import { ChartEmptyState } from '../shared/ChartEmptyState'

const MONTH_LABELS = ['1月', '2月', '3月', '4月', '5月', '6月', '7月', '8月', '9月', '10月', '11月', '12月']

interface MonthlyHeatmapProps {
  equityCurve: BacktestResult['equity_curve']
}

export function MonthlyHeatmap({ equityCurve }: MonthlyHeatmapProps) {
  const option = useMemo<EChartsOption | null>(() => {
    if (!equityCurve || equityCurve.length < 2) return null

    const { years, matrix } = monthlyReturnMatrix(equityCurve)
    if (years.length === 0) return null

    // 构建 heatmap 数据: [monthIdx, yearIdx, value]
    const data: Array<[number, number, number]> = []
    const yAxisData = years.map((y) => y.toString())

    for (let yi = 0; yi < years.length; yi++) {
      const year = years[yi]
      const row = matrix[year]
      if (!row) continue
      for (let m = 0; m < 12; m++) {
        const v = row[m]
        if (v !== null && v !== undefined) {
          data.push([m, yi, v])
        }
      }
    }

    if (data.length === 0) return null

    const maxAbs = Math.max(...data.map((d) => Math.abs(d[2])), 0.01)

    return {
      tooltip: {
        formatter: (params: EChartsTooltipParam) => {
          const d = params.data as [number, number, number] | undefined
          if (!d) return ''
          const month = MONTH_LABELS[d[0]]
          const year = years[d[1]]
          const ret = (d[2] * 100).toFixed(2)
          return `${year}年 ${month}<br/>收益率：${ret}%`
        },
      },
      grid: { left: 50, right: 60, top: 10, bottom: 30 },
      xAxis: {
        type: 'category',
        data: MONTH_LABELS,
        splitArea: { show: true },
        axisLabel: { fontSize: 10 },
      },
      yAxis: {
        type: 'category',
        data: yAxisData,
        splitArea: { show: true },
        axisLabel: { fontSize: 10 },
      },
      visualMap: {
        min: -maxAbs,
        max: maxAbs,
        calculable: true,
        orient: 'vertical',
        right: 0,
        top: 'center',
        itemHeight: 120,
        text: ['涨', '跌'],
        textStyle: { fontSize: 10 },
        inRange: {
          // F5: 色带顺序为 min(跌)→中性(noChange)→max(涨)；master P0-3 已统一 noChange token
          color: [CHART_COLORS.down, CHART_COLORS.noChange, CHART_COLORS.up],
        },
        formatter: (value: number) => (Number(value) * 100).toFixed(1) + '%',
      },
      series: [
        {
          type: 'heatmap',
          data,
          label: {
            show: true,
            fontSize: 8,
            formatter: (params: EChartsCallbackDataParam) => {
              const row = params.data as [number, number, number] | undefined
              const v = row?.[2]
              return typeof v === 'number' ? (v * 100).toFixed(1) + '%' : ''
            },
          },
          emphasis: {
            itemStyle: {
              shadowBlur: 10,
              // F5: hover 阴影为装饰性黑色半透明，无语义 token 对应，保留原值
              shadowColor: 'rgba(0,0,0,0.5)',
            },
          },
        },
      ],
    } as EChartsOption
  }, [equityCurve])

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">月度收益热力图</CardTitle>
      </CardHeader>
      <CardContent>
        {!option ? (
          <div className="flex min-h-[200px] items-center justify-center rounded border border-dashed">
            <ChartEmptyState
              requirement="需至少 1 个完整月度的权益数据"
              actual={`当前 ${equityCurve?.length ?? 0} 个权益点`}
              hint="扩大回测区间（跨越至少一个自然月）后重跑"
            />
          </div>
        ) : (
          <div className="min-h-[200px]">
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              allowExport
              exportFileName="monthly-heatmap"
              aria-label="月度收益热力图: 按月份展示收益率, 红色为正收益, 绿色为负收益"
            />
          </div>
        )}
      </CardContent>
    </Card>
  )
}