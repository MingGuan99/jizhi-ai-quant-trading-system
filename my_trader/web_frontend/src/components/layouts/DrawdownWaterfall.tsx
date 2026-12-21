import type { DashboardData } from '@/types'
import { useMemo } from 'react'
import type { EChartsOption } from 'echarts'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { useAppStore } from '@/stores/app'
import { normalizeTimestamp, cstMonthKey } from '@/lib/format'

/**
 * 回撤瀑布 + 月度收益柱状（同图复用 echarts，通过共享 loader 按需动态加载）
 *
 * 上：回撤曲线（顶峰到当前）填色面积；下：月度收益柱状。
 */
interface Props {
  className?: string
}

const EMPTY_CURVE: Readonly<NonNullable<DashboardData['equity_curve']>> = []

export function DrawdownWaterfall({ className }: Props) {
  const dashboard = useAppStore((s) => s.dashboard)
  // 用稳定空数组兜底,避免 `?? []` 每 render 产新引用让下方 useMemo 失效.
  const curve = dashboard?.equity_curve ?? EMPTY_CURVE

  const option: EChartsOption = useMemo(() => {
    if (curve.length < 2) {
      return { title: { text: '权益序列不足', left: 'center', top: 'middle', textStyle: { color: '#7e8795', fontSize: 11 } } }
    }
    let peak = curve[0].value
    const dd = curve.map((p) => {
      if (p.value > peak) peak = p.value
      const d = peak > 0 ? ((p.value - peak) / peak) * 100 : 0
      return [normalizeTimestamp(p.time), Number(d.toFixed(3))]
    })

    const byMonth = new Map<string, { first: number; last: number }>()
    for (const p of curve) {
      const ts = normalizeTimestamp(p.time)
      const key = cstMonthKey(ts)
      const e = byMonth.get(key)
      if (!e) byMonth.set(key, { first: p.value, last: p.value })
      else e.last = p.value
    }
    const months = [...byMonth.entries()].sort((a, b) => a[0].localeCompare(b[0])).map(([k, v]) => ({
      month: k,
      ret: v.first > 0 ? ((v.last - v.first) / v.first) * 100 : 0,
    }))

    return {
      animation: false,
      grid: [
        { top: 30, left: 60, right: 30, height: '45%' },
        { top: '60%', left: 60, right: 30, height: '30%' },
      ],
      xAxis: [
        { type: 'time', gridIndex: 0, axisLine: { lineStyle: { color: '#232a34' } }, axisLabel: { color: '#7e8795', fontSize: 10 } },
        { type: 'category', gridIndex: 1, data: months.map((m) => m.month), axisLine: { lineStyle: { color: '#232a34' } }, axisLabel: { color: '#7e8795', fontSize: 10, rotate: -45 } },
      ],
      yAxis: [
        { type: 'value', gridIndex: 0, name: '回撤 %', max: 0, axisLine: { lineStyle: { color: '#232a34' } }, axisLabel: { color: '#7e8795', fontSize: 10 }, splitLine: { lineStyle: { color: '#1b2230' } } },
        { type: 'value', gridIndex: 1, name: '月度收益 %', axisLine: { lineStyle: { color: '#232a34' } }, axisLabel: { color: '#7e8795', fontSize: 10 }, splitLine: { lineStyle: { color: '#1b2230' } } },
      ],
      tooltip: { trigger: 'axis' },
      series: [
        {
          type: 'line',
          xAxisIndex: 0,
          yAxisIndex: 0,
          name: '回撤',
          data: dd,
          areaStyle: { color: 'rgba(226, 76, 75, 0.30)' },
          lineStyle: { color: '#e24c4b', width: 1 },
          showSymbol: false,
        },
        {
          type: 'bar',
          xAxisIndex: 1,
          yAxisIndex: 1,
          name: '月度收益',
          data: months.map((m) => ({
            value: Number(m.ret.toFixed(2)),
            itemStyle: { color: m.ret >= 0 ? '#e24c4b' : '#10b97a' },
          })),
        },
      ],
    }
  }, [curve])

  return (
    <div
      className={className}
      style={{ width: '100%', height: '100%' }}
      role="img"
      aria-label="回撤瀑布与月度收益图"
    >
      <EChartsWrapper
        option={option}
        aria-label="回撤瀑布图: 上方为月度回撤分布, 下方为月度收益柱状"
      />
    </div>
  )
}
