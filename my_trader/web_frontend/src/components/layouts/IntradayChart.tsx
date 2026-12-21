import { cstDayStartMs } from '@/lib/format'
import { useEffect, useRef, useState } from 'react'
import {
  init,
  dispose,
  registerIndicator,
  type Chart,
  type KLineData,
} from 'klinecharts'
import { DARK_CHART_STYLES } from '@/lib/chart-theme'
import { fetchWithAuth } from '@/lib/auth'
import type { QuoteData } from '@/types'
import { cn, devNoop } from '@/lib/utils'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

/**
 * 分时图：现价 area 走势 + VWAP 均价线 + 成交量柱 + 昨收基线。
 *
 * 主图：candle area 模式（用价格线），叠加自定义 AVG_PX 均价指标。
 * 副图：内置 VOL。
 * Overlay：昨收 priceLine。
 *
 * 均价口径：成交量加权均价 Σ(价×量)/Σ量。**不可**用 ``turnover / volume`` ——
 * quote 的 ``volume`` 单位是手、``turnover`` 是元，直接相除会把均价放大 100 倍
 * （2026-12-09 实证 93.37 → 9337.50，主图 Y 轴被顶到 2000–10000，分时线贴底）。
 * 价×量口径与成交量单位无关，也与后端 ``/api/intraday/bars`` 的分钟 VWAP 一致。
 */

interface Props {
  instrumentId: string
  quote?: QuoteData
  preClose: number
  className?: string
  visible?: boolean
}

const MAX_POINTS = 480

interface PriceBar extends KLineData {
  avgPrice?: number
  /** 后端回填标记: 该 bar 的 volume 来自历史数据, 首次实时 quote 到达时替换而非累加 */
  fromBackend?: boolean
}

interface BarState {
  cumulVol: number
  lastBucket: number
}

function minuteBucketMs(tsMs: number): number {
  return Math.floor(tsMs / 60_000) * 60_000
}

/**
 * 将后端 ``/api/intraday/bars`` 返回的 ``t`` 字段转换为 epoch 毫秒时间戳。
 * ``t`` 为自当日 09:30 CST 起的分钟偏移量（kline_aggregator.py 三条路径一致）。
 * 示例: 09:30 → 0, 11:30 → 120, 13:00 → 210, 15:00 → 330。
 *
 * K2-085: 图表 timezone 固定 Asia/Shanghai, 这里必须用 CST 基准构造
 * （Date.UTC(...,1,30), CST=UTC+8 → 09:30 本地), 不得用本地时区构造
 * ``new Date(y,m,d,9,30)`` —— 本机时区非 CST 时回填时间戳整体偏移。
 */
function offsetToTimestampMs(minuteOffset: number): number {
  const now = new Date()
  const start = new Date(cstDayStartMs(now.getTime()) + 570 * 60_000)
  return start.getTime() + minuteOffset * 60_000
}

// 全局注册自定义均价指标 - klinecharts 内置无 VWAP/AVG。
// 幂等：模块只在浏览器侧加载一次；测试环境 mock 掉。
let avgPxRegistered = false
function ensureAvgPxRegistered() {
  if (avgPxRegistered) return
  avgPxRegistered = true
  registerIndicator<{ avgPrice: number | null }>({
    name: 'AVG_PX',
    shortName: '均价',
    series: 'price',
    calc: (dataList: KLineData[]) =>
      dataList.map((d) => ({
        avgPrice: typeof (d as PriceBar).avgPrice === 'number' ? (d as PriceBar).avgPrice! : null,
      })),
    figures: [
      { key: 'avgPrice', type: 'line', title: '均价: ' },
    ],
    styles: {
      lines: [{ color: '#f59e0b', size: 1 } as never],
    },
  })
}

export function IntradayChart({ instrumentId, quote, preClose, className, visible = true }: Props) {
  const hostRef = useRef<HTMLDivElement | null>(null)
  const chartRef = useRef<Chart | null>(null)
  const subscribeBarCbRef = useRef<((data: KLineData) => void) | null>(null)
  const preCloseOverlayIdRef = useRef<string | null>(null)
  const instrumentIdRef = useRef(instrumentId)
  const prevInstrumentRef = useRef(instrumentId)
  const fontZoom = useFontZoom()
  const [hasData, setHasData] = useState(false)
  // per-instance 数据隔离: 原模块级 Map 被多实例共享, cleanup 删当前 id 会清掉另一实例正在用的数据。
  const dataMapRef = useRef<Map<string, PriceBar[]>>(new Map())
  const barStateMapRef = useRef<Map<string, BarState>>(new Map())

  useEffect(() => { instrumentIdRef.current = instrumentId }, [instrumentId])

  useEffect(() => {
    if (!hostRef.current) return
    ensureAvgPxRegistered()
    const chart = init(hostRef.current, {
      styles: {
        ...DARK_CHART_STYLES,
        candle: {
          ...DARK_CHART_STYLES.candle,
          type: 'area',
          area: {
            lineSize: 2,
            lineColor: '#3b82f6',
            value: 'close',
            smooth: false,
            backgroundColor: [
              { offset: 0, color: 'rgba(59, 130, 246, 0.4)' },
              { offset: 1, color: 'rgba(59, 130, 246, 0.04)' },
            ],
            point: {
              show: true,
              color: '#3b82f6',
              radius: 3,
              rippleColor: 'rgba(59, 130, 246, 0.3)',
              rippleRadius: 8,
              animation: true,
              animationDuration: 1200,
            },
          },
        },
      },
      timezone: 'Asia/Shanghai',
    })
    if (!chart) return
    chartRef.current = chart

    chart.createIndicator('AVG_PX', { isStack: true, pane: { id: 'candle_pane' } })
    chart.createIndicator('VOL', { isStack: false, pane: { id: 'sub_vol', height: 80 } })

    const obs = new ResizeObserver(() => chartRef.current?.resize())
    obs.observe(hostRef.current)

    // copy ref 到局部变量供 cleanup 使用 (避免 react-hooks/exhaustive-deps 警告: ref.current 在 cleanup 时可能已变)
    const dataMap = dataMapRef.current
    const barStateMap = barStateMapRef.current
    return () => {
      obs.disconnect()
      try { dispose(chart) } catch { devNoop('IntradayChart:dispose') }
      chartRef.current = null
      subscribeBarCbRef.current = null
      preCloseOverlayIdRef.current = null
      const idToClean = instrumentIdRef.current
      dataMap.delete(idToClean)
      barStateMap.delete(idToClean)
    }
  }, [])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const s = Math.round(10 * fontZoom)
    chart.setStyles({
      xAxis: { tickText: { size: s } },
      yAxis: { tickText: { size: s } },
      candle: { tooltip: { legend: { size: s + 1 } } },
      indicator: { tooltip: { legend: { size: s } } },
      crosshair: {
        horizontal: { text: { size: s } },
        vertical: { text: { size: s } },
      },
    })
  }, [fontZoom])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart || !visible || !instrumentId) return
    let cancelled = false
    // K2-086: 切标的清掉旧曲线状态 (hasData=false → 重新走"等待行情更新…")。
    // K2-087: 切换即清非活跃 id 的累积数据, 防 dataMap/barStateMap 无界增长。
    if (prevInstrumentRef.current !== instrumentId) {
      prevInstrumentRef.current = instrumentId
      setHasData(false)
      const dataMap = dataMapRef.current
      const barStateMap = barStateMapRef.current
      for (const k of dataMap.keys()) if (k !== instrumentId) dataMap.delete(k)
      for (const k of barStateMap.keys()) if (k !== instrumentId) barStateMap.delete(k)
    }
    chart.setSymbol({ ticker: instrumentId, pricePrecision: 2, volumePrecision: 0 })
    chart.setPeriod({ type: 'minute', span: 1 })

    // 异步回填历史分时 → 灌入 dataMapRef.current. 早期实现只靠 quote WS 实时累积,
    // 非交易时段 / WS 未通 / 首次选中某标的时都会出现"正在等待行情更新…"
    // 的空白态;后端 ``/api/intraday/bars`` 走 ``kline_aggregator`` 本地
    // parquet (IPC 收 quote 后落地) + xtdata fallback, 拉得动就先回填,
    // quote 推流到达后继续 append 新分钟桶. 失败/空 时静默, 不破坏原
    // 实时累积路径.
    const fetchHistorical = async (): Promise<PriceBar[]> => {
      try {
        const { data, ok } = await fetchWithAuth<{
          bars?: { t: number; price: number; avgPrice: number; volume: number; isUp: boolean }[]
        }>(`/api/intraday/bars?instrument_id=${encodeURIComponent(instrumentId)}`)
        if (cancelled || !ok || !Array.isArray(data?.bars)) return []
        // K2-088: 历史回填裁剪到 MAX_POINTS, 防超长数据灌入后首屏被旧桶占满
        return data!.bars!.slice(-MAX_POINTS).map((b) => ({
          timestamp: offsetToTimestampMs(b.t),
          open: b.price,
          high: b.price,
          low: b.price,
          close: b.price,
          volume: b.volume,
          avgPrice: b.avgPrice,
          fromBackend: true,
        }))
      } catch {
        return []
      }
    }

    chart.setDataLoader({
      getBars: ({ callback }) => {
        // 已累积(实时 quote 推过 / 上轮切换时残留)就直接用
        const existing = dataMapRef.current.get(instrumentId) ?? []
        if (existing.length > 0) {
          callback(existing.slice(), false)
          setHasData(true)
          return
        }
        // 否则尝试拉历史回填
        void (async () => {
          const historical = await fetchHistorical()
          if (cancelled) return
          // 拉不到历史 + 也没实时累积 → 空集;hasData 保持 false 走"等待"提示
          if (historical.length === 0) {
            dataMapRef.current.set(instrumentId, [])
            callback([], false)
            return
          }
          dataMapRef.current.set(instrumentId, historical)
          setHasData(true)
          callback(historical.slice(), false)
        })()
      },
      subscribeBar: ({ callback }) => { subscribeBarCbRef.current = callback },
      unsubscribeBar: () => { subscribeBarCbRef.current = null },
    })

    if (preCloseOverlayIdRef.current) {
      chart.removeOverlay({ id: preCloseOverlayIdRef.current })
      preCloseOverlayIdRef.current = null
    }
    if (preClose > 0) {
      const created = chart.createOverlay({
        name: 'priceLine',
        points: [{ value: preClose }],
        extendData: '昨收',
        styles: {
          line: { color: '#7e8795', style: 'dashed', size: 1, dashedValue: [3, 3] },
        },
      })
      if (typeof created === 'string') preCloseOverlayIdRef.current = created
    }
    return () => { cancelled = true }
  }, [instrumentId, preClose, visible])

  useEffect(() => {
    if (!visible || !instrumentId || !quote) return
    const px = quote.last_price
    if (px == null || !Number.isFinite(px) || px <= 0) return
    const rawNs = quote.timestamp_ns
    const exTs = rawNs && Number.isSafeInteger(rawNs) && rawNs > 0
      ? Math.round(rawNs / 1_000_000)
      : Date.now()
    const t = minuteBucketMs(exTs)

    const prevBar = barStateMapRef.current.get(instrumentId)
    const curCumulVol = (quote.volume != null && Number.isFinite(quote.volume)) ? quote.volume : 0

    if (!prevBar) {
      barStateMapRef.current.set(instrumentId, { cumulVol: curCumulVol, lastBucket: t })
      return
    }

    const volDelta = Math.max(0, curCumulVol - prevBar.cumulVol)

    let arr = dataMapRef.current.get(instrumentId)
    if (!arr) { arr = []; dataMapRef.current.set(instrumentId, arr) }
    const lastBar = arr[arr.length - 1]
    let bar: PriceBar
    if (lastBar && lastBar.timestamp === t) {
      lastBar.open = lastBar.open ?? px
      lastBar.high = Math.max(lastBar.high, px)
      lastBar.low = Math.min(lastBar.low, px)
      lastBar.close = px
      // K2-007: 后端回填含"桶起点→快照时刻"的成交量, 与实时 volDelta 无重叠;
      // 叠加而非覆盖。桶已结束的 bar (timestamp ≠ t) 走下方 push 分支, 原值不受影响。
      const baseVol = lastBar.volume ?? 0
      const baseAvg = lastBar.avgPrice
      lastBar.volume = baseVol + volDelta
      // K2-008: volDelta=0 保留既有 (含后端回填) VWAP, 不被 last_price 覆盖;
      // volDelta>0 按价×量加权（与后端分钟 VWAP 同口径，且不受 手/股 单位影响）。
      lastBar.avgPrice = volDelta > 0
        ? ((baseAvg ?? px) * baseVol + px * volDelta) / (baseVol + volDelta)
        : (baseAvg ?? px)
      lastBar.fromBackend = false
      bar = lastBar
    } else {
      // 新分钟桶：均价从当前价起步，后续 tick 按量加权。
      bar = { timestamp: t, open: px, high: px, low: px, close: px, volume: volDelta, avgPrice: px }
      arr.push(bar)
      if (arr.length > MAX_POINTS) arr.shift()
    }

    barStateMapRef.current.set(instrumentId, { cumulVol: curCumulVol, lastBucket: t })
    subscribeBarCbRef.current?.(bar)
    // quote 推流积累成 bar 后翻 hasData 隐藏 loading — 流式累加非派生
    setHasData(true)
  }, [quote, instrumentId, visible])

  return (
    <div className={cn('relative h-full w-full overflow-hidden bg-depth-bg', className)}>
      <div
        ref={hostRef}
        className="h-full w-full"
        role="img"
        aria-label={`分时图: ${instrumentId || '—'}`}
      />
      {!hasData && (
        <div
          className="pointer-events-none absolute inset-0 flex items-center justify-center text-xs text-muted-foreground"
          role="status"
          aria-live="polite"
        >
          正在等待行情更新…
        </div>
      )}
    </div>
  )
}

// 测试桩：data/barState Map 已迁移到组件内 useRef (per-instance 隔离), 无模块级单例可清。
// 保留导出以兼容 IntradayChart.test.tsx 的导入与调用 (no-op, 不抛错)。业务路径不应调用。
// 下划线前缀 + eslint-disable 保留 fast-refresh 友好性。
// eslint-disable-next-line react-refresh/only-export-components
export function _resetIntradayMaps(): void {
  // no-op: 每个组件实例持有独立 useRef Map, 测试 render 新实例时 ref 自然为空, 无需清空。
}
