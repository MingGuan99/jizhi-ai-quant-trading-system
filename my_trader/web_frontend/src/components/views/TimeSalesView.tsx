import { useEffect, useMemo, useRef, useState } from 'react'
import { Receipt, Pause, Play, Trash2 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { useAppStore } from '@/stores/app'
import { fmt, fmtVol, getInstrumentName, nsToDate } from '@/lib/format'
import { cn } from '@/lib/utils'

type TradeSide = 'B' | 'S' | '--'

interface Tick {
  id: string
  instrumentId: string
  name: string
  price: number
  diff: number
  size: number
  side: TradeSide
  ts: number
}

const MAX_TICKS = 500

function inferSide(price: number, prevPrice: number): TradeSide {
  if (price > prevPrice) return 'B'
  if (price < prevPrice) return 'S'
  return '--'
}

export function TimeSalesView() {
  const quotes = useAppStore((s) => s.quotes)
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const setSelectedInst = useAppStore((s) => s.setSelectedInstrument)
  const [filter, setFilter] = useState('')
  const [paused, setPaused] = useState(false)
  const [ticks, setTicks] = useState<Tick[]>([])
  const lastSeenRef = useRef<Map<string, { price: number; volume: number; turnover: number }>>(new Map())
  // J-012: 暂停期间 lastSeenRef 冻结; 恢复首帧只重置基线不产 tick,
  // 避免把暂停窗口的累计成交量一次性记为单笔 sizeDelta 放大
  const wasPausedRef = useRef(false)
  // J-029: 逐笔 id 以 `${id}-${timestamp_ns}` 组合无唯一性保证 (上游保留交易所 ts_event,
  // 同 ns 多笔时 key 冲突); 追加自增序号兜底保证 React key 唯一
  const tickSeqRef = useRef(0)

  useEffect(() => {
    if (paused) {
      wasPausedRef.current = true
      return
    }
    const resuming = wasPausedRef.current
    wasPausedRef.current = false
    const next: Tick[] = []
    for (const [id, q] of quotes) {
      const lastPrice = q.last_price
      const vol = q.volume ?? 0
      const turn = q.turnover ?? 0
      if (typeof lastPrice !== 'number' || !Number.isFinite(lastPrice) || lastPrice <= 0) continue
      const prev = lastSeenRef.current.get(id)
      if (!prev) {
        lastSeenRef.current.set(id, { price: lastPrice, volume: vol, turnover: turn })
        continue
      }
      if (resuming) {
        // 恢复首帧: 仅重置基线, 不产 tick
        lastSeenRef.current.set(id, { price: lastPrice, volume: vol, turnover: turn })
        continue
      }
      if (Math.abs(lastPrice - prev.price) < 1e-9 && vol === prev.volume) continue
      const sizeDelta = Math.max(0, vol - prev.volume)
      next.push({
        id: `${id}-${q.timestamp_ns}-${tickSeqRef.current++}`,
        instrumentId: id,
        name: getInstrumentName(id),
        price: lastPrice,
        diff: lastPrice - prev.price,
        side: inferSide(lastPrice, prev.price),
        size: sizeDelta || 100,
        ts: q.timestamp_ns,
      })
      lastSeenRef.current.set(id, { price: lastPrice, volume: vol, turnover: turn })
    }
    if (next.length === 0) return
    // quotes 流式增量 → ticks 累加缓冲, 非纯派生 (取决于上一次累加结果), 必须在 effect 里 setState
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setTicks((prev) => {
      const merged = [...next.reverse(), ...prev]
      return merged.length > MAX_TICKS ? merged.slice(0, MAX_TICKS) : merged
    })
  }, [quotes, paused])

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase()
    let res = ticks
    if (selectedInst) res = res.filter((t) => t.instrumentId === selectedInst)
    if (q) res = res.filter((t) => t.instrumentId.toLowerCase().includes(q) || t.name.toLowerCase().includes(q))
    return res
  }, [ticks, filter, selectedInst])

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-2 border-b bg-card px-3 py-1.5">
        <Receipt className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">逐笔成交流</span>
        <span className="ml-1 font-mono text-[10px] text-muted-foreground">
          {selectedInst ? `${selectedInst} · ${getInstrumentName(selectedInst)}` : '全部标的'}
        </span>
        <Input
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          placeholder="代码 / 名称"
          className="ml-3 h-7 w-40 text-xs"
        />
        {selectedInst && (
          <Button variant="ghost" size="sm" className="h-7 px-2 text-[10px]" onClick={() => setSelectedInst('')}>
            清除筛选
          </Button>
        )}
        <div className="ml-auto flex items-center gap-1">
          <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={() => setPaused((v) => !v)}>
            {paused ? <Play className="mr-1 h-3 w-3" /> : <Pause className="mr-1 h-3 w-3" />}
            {paused ? '继续' : '暂停'}
          </Button>
          <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={() => setTicks([])}>
            <Trash2 className="mr-1 h-3 w-3" />清空
          </Button>
          <span className="font-mono text-[10px] text-muted-foreground">{filtered.length}/{ticks.length}</span>
          {/* [Phase 3 PR-G] 嵌入 AskAI — 逐笔成交流上下文推到 Copilot 抽屉 */}
                  </div>
      </div>

      <ScrollArea className="flex-1">
        <table className="w-full text-[11px] tabular-nums">
          <thead className="sticky top-0 z-10 bg-card text-muted-foreground">
            <tr className="border-b">
              <th className="px-2 py-1 text-left font-medium">时间</th>
              <th className="px-2 py-1 text-center font-medium">方向</th>
              <th className="px-2 py-1 text-left font-medium">代码</th>
              <th className="px-2 py-1 text-right font-medium">成交价</th>
              <th className="px-2 py-1 text-right font-medium">变动</th>
              <th className="px-2 py-1 text-right font-medium">数量</th>
            </tr>
          </thead>
          <tbody>
            {filtered.length === 0 ? (
              <tr>
                <td colSpan={6} className="py-12 text-center text-muted-foreground">
                  {paused ? '已暂停 — 点击继续接收' : '正在等待行情更新…'}
                </td>
              </tr>
            ) : (
              filtered.map((t) => {
                const cls = t.diff > 0 ? 'text-up' : t.diff < 0 ? 'text-down' : ''
                const sideLabel = t.side === 'B' ? '买' : t.side === 'S' ? '卖' : '—'
                const sideCls = t.side === 'B' ? 'text-up' : t.side === 'S' ? 'text-down' : ''
                return (
                  <tr
                    key={t.id}
                    className="cursor-pointer border-b border-border/20 hover:bg-muted/40"
                    onClick={() => setSelectedInst(t.instrumentId)}
                  >
                    <td className="px-2 py-0.5 font-mono text-muted-foreground">
                      {nsToDate(t.ts)?.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) ?? ''}
                    </td>
                    <td className={cn('px-2 py-0.5 text-center font-bold text-[10px]', sideCls)}>
                      {sideLabel}
                    </td>
                    <td className="px-2 py-0.5">
                      <span className="font-mono">{t.instrumentId}</span>
                      <span className="ml-1 text-muted-foreground">{t.name}</span>
                    </td>
                    <td className={cn('px-2 py-0.5 text-right font-mono', cls)}>{fmt(t.price)}</td>
                    <td className={cn('px-2 py-0.5 text-right font-mono', cls)}>
                      {t.diff > 0 ? '+' : ''}{t.diff.toFixed(3)}
                    </td>
                    <td className="px-2 py-0.5 text-right font-mono">{fmtVol(t.size)}</td>
                  </tr>
                )
              })
            )}
          </tbody>
        </table>
      </ScrollArea>
    </div>
  )
}
