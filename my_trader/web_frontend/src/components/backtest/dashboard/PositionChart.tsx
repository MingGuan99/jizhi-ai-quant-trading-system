import type { BacktestResult } from '@/types/backtest'
import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { normalizeTimestamp } from '@/lib/format'
import { formatLocalMonthDay } from '@/components/backtest/shared/backtestFormat'
import { CHART_COLORS, withAlpha } from '@/lib/chart-theme'

// F-08: 持仓线为中性强调色，取 ma 调色板（青蓝），禁止裸 hex；渐变经 withAlpha 派生
const POSITION_COLOR = CHART_COLORS.ma[4]

type TradePoint = Pick<BacktestResult['trades'][number], 'time' | 'symbol' | 'side' | 'price' | 'quantity'>

interface PositionChartProps {
  trades: TradePoint[]
}

export function PositionChart({ trades }: PositionChartProps) {
  const option = useMemo<EChartsOption | null>(() => {
    if (!trades || trades.length === 0) return null

    const sorted = [...trades].sort((a, b) => a.time - b.time)
    let position = 0
    const data: Array<[number, number]> = []

    // 初始零仓位（早于第一笔交易）
    data.push([normalizeTimestamp(sorted[0].time), 0])

    for (const t of sorted) {
      const delta = t.side === 'BUY' || t.side === 'LONG' ? t.quantity : -t.quantity
      position += delta
      data.push([normalizeTimestamp(t.time), position])
    }

    if (data.length < 2) return null

    return {
      tooltip: {
        trigger: 'axis',
        formatter: (params: unknown) => {
          const p0 = Array.isArray(params) ? params[0] : params
          const ts = (p0 as { axisValue?: number })?.axisValue
          const dateStr = ts
            ? new Date(ts).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
            : ''
          const value = (p0 as { value?: number[] })?.value?.[1] ?? 0
          return `<div class="text-xs">${dateStr}</div><div>持仓：${value}</div>`
        },
      },
      grid: { left: 56, right: 20, top: 20, bottom: 30 },
      xAxis: {
        type: 'time',
        axisLabel: {
          fontSize: 10,
          formatter: formatLocalMonthDay,
        },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        name: '持仓量',
        nameTextStyle: { fontSize: 10, padding: [0, 0, 0, -40] },
        axisLabel: { fontSize: 10 },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
      },
      dataZoom: [
        {
          type: 'inside',
          xAxisIndex: 0,
          start: 0,
          end: 100,
        },
      ],
      series: [
        {
          name: '持仓',
          type: 'line',
          step: 'end',
          data,
          symbol: 'none',
          lineStyle: { color: POSITION_COLOR, width: 1.5 },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: withAlpha(POSITION_COLOR, 0.2) },
                { offset: 1, color: withAlpha(POSITION_COLOR, 0.02) },
              ],
            },
          },
        },
      ],
    }
  }, [trades])

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">持仓变化</CardTitle>
      </CardHeader>
      <CardContent>
        {!option ? (
          <div
            data-testid="position-chart-empty"
            className="flex min-h-[240px] items-center justify-center rounded border border-dashed"
          >
            <span className="text-sm text-muted-foreground">暂无交易，无法渲染持仓图</span>
          </div>
        ) : (
          <div data-testid="position-chart" className="min-h-[240px]">
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              allowExport
              exportFileName="position-chart"
              aria-label="持仓时序图: 各时点的持仓数量与方向"
            />
          </div>
        )}
      </CardContent>
    </Card>
  )
}
