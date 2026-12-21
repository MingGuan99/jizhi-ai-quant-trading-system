import { useEffect, useRef, useMemo, useCallback } from 'react'
import { init, dispose, type Chart, type KLineData } from 'klinecharts'
import { DARK_CHART_STYLES } from '@/lib/chart-theme'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import { devNoop } from '@/lib/utils'
import type { EquityPoint } from '@/lib/analytics'

interface Props {
  data: EquityPoint[]
  className?: string
}

export function EquityCurveChart({ data, className }: Props) {
  const hostRef = useRef<HTMLDivElement | null>(null)
  const wrapperRef = useRef<HTMLDivElement | null>(null)
  const chartRef = useRef<Chart | null>(null)
  const chartDataRef = useRef<KLineData[]>([])
  const fontZoom = useFontZoom()

  const chartData = useMemo<KLineData[]>(() => {
    if (!data || data.length === 0) return []
    const sorted = data
      .filter((d) => d.time > 0 && isFinite(d.value))
      .map((d) => {
        // klinecharts 时间戳单位是 ms：ns→/1e6, sec→×1000, ms→原样。
        let tMs: number
        if (d.time > 1e15) tMs = Math.floor(d.time / 1e6)
        else if (d.time > 1e12) tMs = Math.floor(d.time)
        else tMs = Math.floor(d.time * 1000)
        return {
          timestamp: tMs,
          open: d.value,
          high: d.value,
          low: d.value,
          close: d.value,
          volume: 0,
        } as KLineData
      })
      .sort((a, b) => a.timestamp - b.timestamp)
    const deduped: KLineData[] = []
    for (const item of sorted) {
      if (deduped.length === 0 || deduped[deduped.length - 1].timestamp !== item.timestamp) {
        deduped.push(item)
      } else {
        deduped[deduped.length - 1] = item
      }
    }
    return deduped
  }, [data])

  /**
   * 让全部数据点铺满可视区。
   *
   * klinecharts 默认 barSpace≈8px：120 个点位只有约 960px 宽，在首页 1700px+ 的
   * 宽屏里会**右对齐**并让左侧留下近半屏空白（现场截图：曲线只占右半，像被截断）。
   * 这里按容器宽度反推每根柱宽，把整段权益曲线铺满；右侧预留价格轴宽度。
   */
  const fitAllBars = useCallback(() => {
    const chart = chartRef.current
    const el = wrapperRef.current
    if (!chart || !el) return
    const count = chartDataRef.current.length
    if (count < 2) return
    const width = el.clientWidth
    if (width <= 0) return
    const plotWidth = width - 64
    if (plotWidth <= 0) return
    chart.setBarSpace?.(Math.min(24, Math.max(0.4, plotWidth / count)))
  }, [])

  useEffect(() => {
    if (!hostRef.current) return
    const chart = init(hostRef.current, {
      styles: {
        ...DARK_CHART_STYLES,
        candle: {
          ...DARK_CHART_STYLES.candle,
          type: 'area',
          area: {
            lineSize: 2,
            lineColor: '#f5a623',
            value: 'close',
            smooth: false,
            backgroundColor: [
              { offset: 0, color: 'rgba(245, 166, 35, 0.25)' },
              { offset: 1, color: 'rgba(245, 166, 35, 0.02)' },
            ],
            point: {
              show: false,
              color: '#f5a623',
              radius: 0,
              rippleColor: '#f5a623',
              rippleRadius: 0,
              animation: false,
              animationDuration: 0,
            },
          },
          tooltip: {
            ...DARK_CHART_STYLES.candle?.tooltip,
            showRule: 'follow_cross',
          },
        },
      },
      timezone: 'Asia/Shanghai',
    })
    if (!chart) return
    chartRef.current = chart

    const obs = new ResizeObserver(() => {
      chartRef.current?.resize()
      fitAllBars()
    })
    obs.observe(wrapperRef.current ?? hostRef.current)

    return () => {
      obs.disconnect()
      try { dispose(chart) } catch (e) { devNoop('EquityCurveChart:dispose', e) }
      chartRef.current = null
    }
  }, [fitAllBars])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const s = Math.round(10 * fontZoom)
    chart.setStyles({
      xAxis: { tickText: { size: s } },
      yAxis: { tickText: { size: s } },
      candle: { tooltip: { legend: { size: s + 1 } } },
      crosshair: {
        horizontal: { text: { size: s } },
        vertical: { text: { size: s } },
      },
    })
  }, [fontZoom])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    chartDataRef.current = chartData
    chart.setDataLoader({
      getBars: ({ callback }) => { callback(chartData.slice(), false) },
    })
    chart.setSymbol({ ticker: 'EQUITY', pricePrecision: 2, volumePrecision: 0 })
    chart.setPeriod({ type: 'day', span: 1 })
    fitAllBars()
  }, [chartData, fitAllBars])

  const isStdZoom = Math.abs(fontZoom - 1) < 1e-6

  return (
    <div ref={wrapperRef} className={className ?? 'relative h-full w-full overflow-hidden bg-[#0b0f14]'}>
      <div
        ref={hostRef}
        className="h-full w-full"
        role="img"
        aria-label="权益曲线图"
        style={isStdZoom ? undefined : {
          width: `${fontZoom * 100}%`,
          height: `${fontZoom * 100}%`,
          transform: `scale(${1 / fontZoom})`,
          transformOrigin: 'top left',
        }}
      />
      {chartData.length === 0 && (
        <div
          className="pointer-events-none absolute inset-0 flex items-center justify-center text-xs text-muted-foreground"
          role="status"
          aria-live="polite"
        >
          等待权益数据…
        </div>
      )}
    </div>
  )
}
