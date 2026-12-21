import type { BacktestResult } from '@/types/backtest'
import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { normalizeTimestamp } from '@/lib/format'
import { formatLocalYearMonth } from '@/components/backtest/shared/backtestFormat'
import { maxDrawdown } from '@/lib/analytics'
// F5 返工 (2026-07-18): 渐变/强调色全部经 withAlpha / CHART_COLORS 从
// CHART_COLORS token 派生，删除与 up/down 色相冲突的硬编码颜色
// (旧实现绿渐变配红涨线、红 hover 配绿跌柱，违反中式红涨绿跌约定).
import { CHART_COLORS, withAlpha } from '@/lib/chart-theme'
import type { EChartsSeriesList, EChartsCallbackDataParam } from '@/lib/echarts-types'
import { asTooltipParams, seriesNumericValue } from '@/lib/echarts-types'
import { ChartEmptyState } from '../shared/ChartEmptyState'
import { buildTradeMarkers } from './tradeMarkers'

// R2 (2026-07-25 实测): 大数据量降级阈值。
// 实测 5 万点曲线 hover 52.5% 帧超 50ms、滚轮缩放均值 3.9fps；1 万个带逐点回调的
// scatter 标记是主因之一，smooth:true 的全量平滑次之。超阈值后：
//   - line/bar 开 sampling/large、关 smooth 与入场动画；
//   - 交易标记按买卖拆成两个静态样式的 large scatter（放弃逐点回调与单点 tooltip）。
const LARGE_EQUITY_THRESHOLD = 5000
const LARGE_TRADE_THRESHOLD = 2000

interface EquityDrawdownChartProps {
  equityCurve: BacktestResult['equity_curve']
  trades?: BacktestResult['trades']
}

export function EquityDrawdownChart({ equityCurve, trades }: EquityDrawdownChartProps) {
  const option = useMemo<EChartsOption | null>(() => {
    if (!equityCurve || equityCurve.length < 2) return null

    const times = equityCurve.map((p) => normalizeTimestamp(p.time))
    const values = equityCurve.map((p) => p.value)
    const isLargeEquity = times.length > LARGE_EQUITY_THRESHOLD
    const isLargeTrades = (trades?.length ?? 0) > LARGE_TRADE_THRESHOLD

    // 计算回撤序列
    const drawdowns: number[] = []
    let peak = -Infinity
    for (const v of values) {
      if (!Number.isFinite(v)) { drawdowns.push(0); continue }
      if (v > peak) peak = v
      drawdowns.push(peak > 0 ? (v - peak) / peak : 0)
    }

    const { dd: maxDd } = maxDrawdown(equityCurve)

    // 找出实际最大回撤谷底：drawdowns 中最小值（最深回撤）对应的权益点。
    // 旧实现把 markLine 画在 values[0]（初始权益）位置但标"最大回撤"，语义错误。
    let ddMinIdx = 0
    for (let i = 1; i < drawdowns.length; i++) {
      if (drawdowns[i] < drawdowns[ddMinIdx]) ddMinIdx = i
    }
    // I1-074: 全 NaN 权益时 ddBottomValue/maxDd 为 NaN → markLine yAxis=NaN、
    // label「最大回撤 NaN%」。非有限值不挂 markLine。
    const ddBottomValueRaw = values[ddMinIdx] ?? values[0]
    const ddBottomValue = Number.isFinite(ddBottomValueRaw) ? ddBottomValueRaw : null

    const option: EChartsOption = {
      // R2: 大数据量关闭入场动画（首绘即满帧渲染，动画只会拉长冻结感知）
      animation: !isLargeEquity,
      series: [] as EChartsSeriesList,
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'cross' },
        formatter: (params: unknown) => {
          const list = asTooltipParams(params)
          const p0 = list[0]
          const ts = p0?.axisValue
          const dateStr = ts ? new Date(ts).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : ''
          let html = `<div class="text-[var(--bt-font-sm)]">${dateStr}</div>`
          for (const p of list) {
            const num = seriesNumericValue(p.value)
            if (p.seriesName === '权益') {
              html += `<div>权益：${num != null ? num.toFixed(2) : '—'}</div>`
            } else if (p.seriesName === '回撤') {
              html += `<div>回撤：${num != null ? (num * 100).toFixed(2) : '—'}%</div>`
            }
          }
          return html
        },
      },
      axisPointer: { link: [{ xAxisIndex: 'all' }] },
      grid: [
        { left: 60, right: 20, top: 20, height: '60%' },
        { left: 60, right: 20, top: '78%', height: '14%' },
      ],
      xAxis: [
        {
          type: 'time',
          gridIndex: 0,
          axisLabel: { show: false },
          splitLine: { show: false },
        },
        {
          type: 'time',
          gridIndex: 1,
          axisLabel: {
            fontSize: 10,
            formatter: formatLocalYearMonth,
          },
        },
      ],
      yAxis: [
        {
          gridIndex: 0,
          type: 'value',
          axisLabel: {
            fontSize: 10,
            formatter: (value: number) => {
              if (Math.abs(value) >= 1e6) return (value / 1e6).toFixed(1) + 'M'
              if (Math.abs(value) >= 1e4) return (value / 1e4).toFixed(1) + '万'
              return value.toFixed(0)
            },
          },
          splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
        },
        {
          gridIndex: 1,
          type: 'value',
          axisLabel: {
            fontSize: 10,
            formatter: (value: number) => (value * 100).toFixed(0) + '%',
          },
          splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
        },
      ],
      dataZoom: [
        {
          type: 'inside',
          xAxisIndex: [0, 1],
          start: 0,
          end: 100,
        },
      ],
    }

    const series = option.series as EChartsSeriesList
    series.push({
      name: '权益',
      type: 'line',
      xAxisIndex: 0,
      yAxisIndex: 0,
      data: times.map((t, i) => [t, values[i]]),
      // R2: 超阈值开 LTTB 抽样并关平滑（5 万点 smooth 逐帧重算是 hover/缩放卡顿主因）
      ...(isLargeEquity ? { sampling: 'lttb' as const, smooth: false } : { smooth: true }),
      symbol: 'none',
      lineStyle: { color: CHART_COLORS.up, width: 1.5 },
      areaStyle: {
        color: {
          type: 'linear',
          x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [
            { offset: 0, color: withAlpha(CHART_COLORS.up, 0.25) },
            { offset: 1, color: withAlpha(CHART_COLORS.up, 0.02) },
          ],
        },
      },
      markLine: {
        silent: true,
        symbol: 'none',
        lineStyle: { color: CHART_COLORS.down, type: 'dashed', width: 1 },
        label: {
          fontSize: 10,
          formatter: Number.isFinite(maxDd) ? `最大回撤 ${(maxDd * 100).toFixed(2)}%` : '最大回撤 —',
        },
        data: ddBottomValue != null ? [{ yAxis: ddBottomValue, label: { position: 'insideEndTop' } }] : [],
      },
    })
    series.push({
      name: '回撤',
      type: 'bar',
      xAxisIndex: 1,
      yAxisIndex: 1,
      data: times.map((t, i) => [t, drawdowns[i]]),
      // R2: bar 的 large 模式（单一样式，跳过逐点图形构建）
      ...(isLargeEquity ? { large: true } : {}),
      itemStyle: {
        color: CHART_COLORS.down,
      },
      emphasis: {
        itemStyle: { color: CHART_COLORS.down },
      },
    })

    // R1: 双指针/二分匹配替代 O(trades × points) 线性扫描（实测 19.5s 冻结的根因）。
    // normalizeTimestamp 对 trades 同样先归一，保证与 times 同量纲。
    const tradeMarkers = buildTradeMarkers(
      times,
      values,
      trades?.map((t) => ({
        time: normalizeTimestamp(t.time),
        side: t.side,
        price: t.price,
        quantity: t.quantity,
      })),
    )

    if (tradeMarkers.length > 0 && isLargeTrades) {
      // R2: 万级交易标记 —— 按买卖拆成两个静态样式 large scatter。
      // large 模式不支撑逐点样式/symbol 回调与单点 tooltip；万级密度下逐个 hover
      // 本已无信息量，样式静态化换渲染可行（实测 hover 52.5%→目标 <5% 长帧占比）。
      const buyPoints = tradeMarkers.filter((tm) => tm.side === 'BUY').map((tm) => [tm.time, tm.value])
      const sellPoints = tradeMarkers.filter((tm) => tm.side !== 'BUY').map((tm) => [tm.time, tm.value])
      if (buyPoints.length > 0) {
        series.push({
          name: '买入信号',
          type: 'scatter',
          xAxisIndex: 0,
          yAxisIndex: 0,
          data: buyPoints,
          symbol: 'triangle',
          symbolSize: 5,
          large: true,
          itemStyle: { color: CHART_COLORS.up },
          label: { show: false },
        })
      }
      if (sellPoints.length > 0) {
        series.push({
          name: '卖出信号',
          type: 'scatter',
          xAxisIndex: 0,
          yAxisIndex: 0,
          data: sellPoints,
          symbol: 'triangle-down',
          symbolSize: 5,
          large: true,
          itemStyle: { color: CHART_COLORS.down },
          label: { show: false },
        })
      }
    } else if (tradeMarkers.length > 0) {
      // 小数据量保留逐点样式与单点 tooltip（原行为）
      series.push({
        name: '交易信号',
        type: 'scatter',
        xAxisIndex: 0,
        yAxisIndex: 0,
        data: tradeMarkers.map((tm) => [tm.time, tm.value, tm.side]),
        symbolSize: 8,
        itemStyle: {
          color: (params: EChartsCallbackDataParam) => {
            const data = Array.isArray(params.data) ? params.data : null
            const side = data?.[2]
            return side === 'BUY' ? CHART_COLORS.up : CHART_COLORS.down
          },
        },
        // ECharts SymbolCallback 首参多为 data 点数组；兼容 { data } 形参（历史单测）
        symbol: ((valueOrParams: unknown, ..._rest: unknown[]) => {
          void _rest
          const data = Array.isArray(valueOrParams)
            ? valueOrParams
            : (valueOrParams as EChartsCallbackDataParam | null)?.data
          const side = Array.isArray(data) ? data[2] : undefined
          return side === 'BUY' ? 'triangle' : 'triangle-down'
        }) as never,
        label: {
          show: false,
        },
        tooltip: {
          formatter: (params: EChartsCallbackDataParam) => {
            const data = Array.isArray(params.data) ? params.data : null
            const side = data?.[2]
            const value = Array.isArray(params.value) ? params.value : null
            const tm = tradeMarkers.find((m) => m.time === value?.[0])
            if (!tm) return ''
            return `<div>${side === 'BUY' ? '买入' : '卖出'}</div>
                    <div>价格: ${tm.price.toFixed(2)}</div>
                    <div>数量: ${tm.quantity}</div>`
          },
        },
      })
    }

    return option
  }, [equityCurve, trades])

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">权益曲线与回撤</CardTitle>
      </CardHeader>
      <CardContent>
        {!option ? (
          <div
            data-testid="equity-chart"
            className="flex items-center justify-center rounded border border-dashed"
            style={{ minHeight: 'var(--bt-chart-h, 300px)' }}
          >
            <ChartEmptyState
              requirement="需权益点 ≥ 2"
              actual={`当前 ${equityCurve?.length ?? 0} 点`}
              hint="检查回测区间内数据源是否覆盖所选标的（开发环境 --fake-quotes 无历史 K 线）"
            />
          </div>
        ) : (
          <div data-testid="equity-chart" style={{ minHeight: 'var(--bt-chart-h, 300px)' }}>
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              allowExport
              chartId="equity-drawdown"
              exportPriority={100}
              exportFileName="equity-drawdown"
              aria-label="权益曲线与回撤图: 上方为累计权益曲线, 下方为回撤幅度"
            />
          </div>
        )}
      </CardContent>
    </Card>
  )
}