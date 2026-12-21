import { useMemo } from 'react'
import type { EChartsOption } from 'echarts'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { normalizeTimestamp, escapeHtml } from '@/lib/format'
import { CHART_COLORS } from '@/lib/chart-theme'
import type { BacktestResult } from '../shared/types'

// T-P3-3 (2026-07-24): 自 ComparisonView 抽出的权益叠加区——option 构建与渲染
// 逐字迁移, data-testid="comparison-equity-chart" 保留; 主装配根瘦身.

interface EquityOverlayChartProps {
  results: BacktestResult[]
}

export function EquityOverlayChart({ results }: EquityOverlayChartProps) {
  // P1-2: 权益曲线叠加图 option — 多策略净值走势对比, 区间对齐到公共时间范围
  const equityOverlayOption = useMemo((): EChartsOption | null => {
    const validResults = results.filter((r) => r.equity_curve && r.equity_curve.length > 0)
    if (validResults.length < 2) return null

    const allTimes = new Set<number>()
    for (const r of validResults) {
      for (const p of r.equity_curve) {
        allTimes.add(normalizeTimestamp(p.time))
      }
    }
    const sortedTimes = Array.from(allTimes).sort((a, b) => a - b)
    if (sortedTimes.length === 0) return null

    // M-P2-3: 多序列色走 chart-theme，禁止组件内硬编码西方/亮色 hex
    const colors = CHART_COLORS.series

    const series = validResults.map((r, idx) => {
      const curve = r.equity_curve
      const timeMap = new Map<number, number>()
      for (const p of curve) {
        timeMap.set(normalizeTimestamp(p.time), p.value)
      }
      const data = sortedTimes.map((t) => {
        const v = timeMap.get(t)
        return v != null ? [t, v] : null
      }).filter((d): d is [number, number] => d !== null)

      return {
        name: r.job_id.length > 12 ? `${r.job_id.slice(0, 12)}...` : r.job_id,
        type: 'line' as const,
        data,
        smooth: true,
        symbol: 'none' as const,
        lineStyle: {
          width: 2,
          color: colors[idx % colors.length],
        },
        emphasis: {
          focus: 'series' as const,
        },
      }
    })

    const minTime = sortedTimes[0]
    const maxTime = sortedTimes[sortedTimes.length - 1]

    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: {
          type: 'cross',
        },
        formatter: (params: unknown) => {
          const p = params as Array<{ axisValue: string; seriesName: string; value: [number, number]; marker: string }>
          if (!Array.isArray(p) || p.length === 0) return ''
          // I1-102: axisValue 为毫秒数值时间戳 —— 格式化为日期而非显示 13 位整数
          const tsNum = Number(p[0].axisValue)
          const timeLabel = Number.isFinite(tsNum)
            ? new Date(tsNum).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai',  month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' })
            : escapeHtml(p[0].axisValue)
          const lines: string[] = [`<div class="font-medium mb-1">${escapeHtml(timeLabel)}</div>`]
          for (const item of p) {
            if (item.value && item.value[1] != null) {
              lines.push(`${item.marker} ${escapeHtml(item.seriesName)}: ${item.value[1].toFixed(4)}`)
            }
          }
          return lines.join('<br/>')
        },
      },
      legend: {
        data: series.map((s) => s.name),
        bottom: 0,
        textStyle: { fontSize: 11 },
      },
      grid: { left: 40, right: 10, top: 10, bottom: 35 },
      xAxis: {
        type: 'time',
        min: minTime,
        max: maxTime,
        axisLabel: { fontSize: 10, rotate: 30 },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        axisLabel: { fontSize: 10 },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
      },
      series,
    }
  }, [results])

  if (!equityOverlayOption) return null

  // P1-2: 权益曲线叠加图 (多策略净值走势对比, >=2 个有效曲线时渲染)
  // G-10 (2026-07-21): data-testid 用于 ComparisonViewEquityChart 测试定位.
  return (
    <div className="mt-4" data-testid="comparison-equity-chart">
      <div className="mb-1.5 text-[var(--bt-font-sm)] font-semibold text-muted-foreground">权益曲线叠加</div>
      <div style={{ height: 'var(--bt-chart-h, 300px)' }}>
        <EChartsWrapper
          option={equityOverlayOption}
          aria-label="多任务权益叠加图: 同坐标系下对比各任务累计权益"
        />
      </div>
    </div>
  )
}
