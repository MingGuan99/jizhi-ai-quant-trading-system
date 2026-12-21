import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { LineChart as LineChartIcon, X, Plus } from 'lucide-react'
import {
  init,
  dispose,
  registerIndicator,
  type Chart,
  type KLineData,
} from 'klinecharts'
import { DARK_CHART_STYLES } from '@/lib/chart-theme'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { useAppStore } from '@/stores/app'
import { getInstrumentName } from '@/lib/format'
import { devNoop } from '@/lib/utils'

const PALETTE = ['#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#06b6d4', '#ec4899', '#84cc16']
const MAX_POINTS = 720

interface SymEntry {
  id: string
  base: number
  // ts(ms) → 原始价格
  points: Map<number, number>
  indicatorId: string | null
  color: string
}

// 模块级：indicatorId → (ts→displayValue) 渲染数据。CMP_SLOT.calc 通过 indicator.id 取这张表。
// 用 displayValue（已应用 normalize 变换）而非原始价格，避免在 calc 里依赖组件级 state。
const cmpRenderData = new Map<string, Map<number, number>>()

let cmpRegistered = false
function ensureCmpIndicator() {
  if (cmpRegistered) return
  cmpRegistered = true
  registerIndicator<{ value: number | null }>({
    name: 'CMP_SLOT',
    shortName: '',
    series: 'price',
    shouldOhlc: false,
    figures: [{ key: 'value', type: 'line' }],
    calc: (dataList, indicator) => {
      const points = cmpRenderData.get(indicator.id)
      if (!points) return dataList.map(() => ({ value: null }))
      return dataList.map((d) => ({ value: points.get(d.timestamp) ?? null }))
    },
  })
}

export function CompareView() {
  // 此处只关心 last_price 数值, 但 store 的 QuoteData 已严格定义, 直接走 useAppStore 类型推断。
  const quotes = useAppStore((s) => s.quotes)
  const [symbols, setSymbols] = useState<string[]>([])
  const [draft, setDraft] = useState('')
  const [normalize, setNormalize] = useState(true)

  const chartRef = useRef<Chart | null>(null)
  const hostRef = useRef<HTMLDivElement | null>(null)
  const entriesRef = useRef<Map<string, SymEntry>>(new Map())

  useEffect(() => {
    if (!hostRef.current) return
    ensureCmpIndicator()
    const chart = init(hostRef.current, {
      styles: {
        ...DARK_CHART_STYLES,
        candle: {
          ...DARK_CHART_STYLES.candle,
          bar: {
            upColor: 'transparent', downColor: 'transparent', noChangeColor: 'transparent',
            upBorderColor: 'transparent', downBorderColor: 'transparent', noChangeBorderColor: 'transparent',
            upWickColor: 'transparent', downWickColor: 'transparent', noChangeWickColor: 'transparent',
          },
          priceMark: {
            last: { show: false },
            high: { show: false },
            low: { show: false },
          },
        },
      },
      timezone: 'Asia/Shanghai',
    })
    if (!chart) return
    chartRef.current = chart
    chart.setSymbol({ ticker: 'COMPARE', pricePrecision: 2, volumePrecision: 0 })
    chart.setPeriod({ type: 'second', span: 1 })

    const obs = new ResizeObserver(() => chartRef.current?.resize())
    obs.observe(hostRef.current)

    // setup 阶段快照 entries — cleanup 时直接对快照清理,避免 `entriesRef.current` 在 effect 生命周期内被切换
    const entries = entriesRef.current

    return () => {
      obs.disconnect()
      try { dispose(chart) } catch (e) { devNoop('CompareView:dispose', e) }
      chartRef.current = null
      for (const e of entries.values()) {
        if (e.indicatorId) cmpRenderData.delete(e.indicatorId)
      }
      entries.clear()
    }
  }, [])

  // symbol 列表变化时增删 indicator slot
  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const entries = entriesRef.current
    for (const id of Array.from(entries.keys())) {
      if (!symbols.includes(id)) {
        const e = entries.get(id)!
        if (e.indicatorId) {
          chart.removeIndicator({ id: e.indicatorId })
          cmpRenderData.delete(e.indicatorId)
        }
        entries.delete(id)
      }
    }
    symbols.forEach((id, i) => {
      if (entries.has(id)) return
      const color = PALETTE[i % PALETTE.length]
      const indicatorId = chart.createIndicator({
        name: 'CMP_SLOT',
        styles: { lines: [{ color, size: 1 } as never] },
      }, { isStack: true, pane: { id: 'candle_pane' } })
      entries.set(id, {
        id,
        base: 0,
        points: new Map(),
        indicatorId: typeof indicatorId === 'string' ? indicatorId : null,
        color,
      })
    })
  }, [symbols])

  const refreshRenderData = useCallback(() => {
    for (const entry of entriesRef.current.values()) {
      if (!entry.indicatorId) continue
      const out = new Map<number, number>()
      const base = entry.base
      for (const [ts, px] of entry.points) {
        const v = normalize && base > 0 ? (px / base) * 100 : px
        out.set(ts, v)
      }
      cmpRenderData.set(entry.indicatorId, out)
    }
  }, [normalize])

  // dataList 是所有 symbol 时间戳并集（dummy candle, all 1，hidden by transparent bar）。
  // klinecharts 的 indicator calc 必须依赖 dataList 才能跑。
  const reloadDataList = useCallback(() => {
    const chart = chartRef.current
    if (!chart) return
    const allTs = new Set<number>()
    for (const e of entriesRef.current.values()) {
      for (const ts of e.points.keys()) allTs.add(ts)
    }
    const dataList: KLineData[] = Array.from(allTs).sort((a, b) => a - b).map((ts) => ({
      timestamp: ts, open: 1, high: 1, low: 1, close: 1,
    }))
    chart.setDataLoader({ getBars: ({ callback }) => callback(dataList, false) })
    chart.setSymbol({ ticker: 'COMPARE', pricePrecision: 2, volumePrecision: 0 })
  }, [])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const ts = Math.floor(Date.now() / 1000) * 1000
    let needsDataRefresh = false
    let needsRenderRefresh = false
    for (const id of symbols) {
      const q = quotes.get(id)
      if (!q || q.last_price == null || !Number.isFinite(q.last_price) || q.last_price <= 0) continue
      const entry = entriesRef.current.get(id)
      if (!entry) continue
      if (entry.base === 0) {
        entry.base = q.last_price
        needsRenderRefresh = true
      }
      // J-030 脏检查: 同秒桶内末值+ts 无变化则跳过该 entry, 避免每个 quote tick
      // 全量重建 720 点渲染数据并重载 chart (normalize 切换由下方独立 effect 处理)
      let lastTs: number | null = null
      for (const k of entry.points.keys()) {
        if (lastTs == null || k > lastTs) lastTs = k
      }
      const lastVal = lastTs != null ? entry.points.get(lastTs) : null
      if (lastTs === ts && lastVal === q.last_price) continue
      const before = entry.points.size
      entry.points.set(ts, q.last_price)
      if (entry.points.size > before) needsDataRefresh = true
      if (entry.points.size > MAX_POINTS) {
        const oldest = entry.points.keys().next().value as number
        entry.points.delete(oldest)
      }
      needsRenderRefresh = true
    }
    if (!needsRenderRefresh) return
    refreshRenderData()
    if (needsDataRefresh) reloadDataList()
    for (const entry of entriesRef.current.values()) {
      if (entry.indicatorId) chart.overrideIndicator({ id: entry.indicatorId, name: 'CMP_SLOT' })
    }
  }, [quotes, symbols, normalize, refreshRenderData, reloadDataList])

  useEffect(() => {
    refreshRenderData()
    const chart = chartRef.current
    if (!chart) return
    for (const entry of entriesRef.current.values()) {
      if (entry.indicatorId) chart.overrideIndicator({ id: entry.indicatorId, name: 'CMP_SLOT' })
    }
  }, [normalize, refreshRenderData])

  const legend = useMemo(() => symbols.map((id, i) => ({
    id,
    name: getInstrumentName(id),
    color: PALETTE[i % PALETTE.length],
    last: quotes.get(id)?.last_price ?? null,
  })), [symbols, quotes])

  function addSymbol() {
    const v = draft.trim().toUpperCase()
    if (!v) return
    if (symbols.includes(v)) return
    if (symbols.length >= 8) return
    setSymbols([...symbols, v])
    setDraft('')
  }

  function removeSymbol(id: string) {
    setSymbols(symbols.filter((s) => s !== id))
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-2 border-b bg-card px-3 py-1.5">
        <LineChartIcon className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">多标的对比</span>
        <Input
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && addSymbol()}
          placeholder="加入标的（如 600519.SH）"
          className="ml-2 h-7 w-48 text-xs"
        />
        <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={addSymbol}>
          <Plus className="mr-1 h-3 w-3" />添加
        </Button>
        <span className="ml-2 text-[10px] text-muted-foreground">{symbols.length}/8</span>
        <label className="ml-auto flex items-center gap-1 text-[10px]">
          <input type="checkbox" checked={normalize} onChange={(e) => setNormalize(e.target.checked)} />
          归一化（基准=100）
        </label>
      </div>

      {symbols.length > 0 && (
        <div className="flex flex-wrap gap-1 border-b bg-muted/20 px-3 py-1">
          {legend.map((l) => (
            <Badge key={l.id} variant="outline" className="gap-1 px-2 text-[10px]">
              <span className="h-2 w-2 rounded-full" style={{ background: l.color }} />
              <span className="font-mono">{l.id}</span>
              <span className="text-muted-foreground">{l.name}</span>
              {l.last != null && <span className="font-mono">{l.last.toFixed(2)}</span>}
              <button
                onClick={() => removeSymbol(l.id)}
                className="ml-1 text-muted-foreground hover:text-destructive"
                aria-label={`移除对比标的 ${l.id}`}
              >
                <X className="h-3 w-3" />
              </button>
            </Badge>
          ))}
        </div>
      )}

      <div className="relative flex-1 min-h-0">
        <div
          ref={hostRef}
          className="h-full w-full bg-[#0b0f14]"
          role="img"
          aria-label={`标的对比图: ${symbols.length > 0 ? symbols.join(', ') : '尚未添加标的'}`}
        />
        {symbols.length === 0 && (
          <div
            className="pointer-events-none absolute inset-0 flex items-center justify-center text-xs text-muted-foreground"
            role="status"
          >
            添加标的后开始对比 — 实时累积，刷新页面后清空
          </div>
        )}
      </div>
    </div>
  )
}
