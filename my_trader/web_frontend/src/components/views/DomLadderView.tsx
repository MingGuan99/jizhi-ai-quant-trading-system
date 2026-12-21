import { useEffect, useMemo, useRef, useState } from 'react'
import { Layers } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { Button } from '@/components/ui/button'
import { useAppStore } from '@/stores/app'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { fmt, fmtVol, getInstrumentName, buyQuantityError, getLotSize } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'

/**
 * DOM Ladder（价格阶梯）
 *
 * 中间一列价格，左侧买量，右侧卖量；点击买/卖列对应价位即下单。
 * 价格步长根据涨跌停区间自适应（默认 0.01）。
 */
export function DomLadderView() {
  const quotes = useAppStore((s) => s.quotes)
  const selected = useAppStore((s) => s.selectedInstrument)
  const setSelected = useAppStore((s) => s.setSelectedInstrument)
  // F12 修复 (2026-08-07)：订阅 WS 连接态，断连时点击价位下单直接拦截提示
  const connected = useAppStore((s) => s.connected)
  const [tickStr, setTickStr] = useState('0.01')
  const [qty, setQty] = useState(100)
  const [centerPrice, setCenterPrice] = useState<number | null>(null)
  const [pinned, setPinned] = useState(true)
  const [submitting, setSubmitting] = useState(false)
  const containerRef = useRef<HTMLDivElement | null>(null)
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: DomLadderConfirmDialog } = useConfirm()

  const q = selected ? quotes.get(selected) : undefined
  const tick = Math.max(0.001, Number.isFinite(+tickStr) ? +tickStr : 0.01)
  // F13 修复 (2026-08-07)：由 tick 推导定点小数位，阶梯价位统一 toFixed 规整。
  // 旧实现 Math.round(p/tick)*tick 在二进制浮点下产出 10.500000000000002 这类值，
  // 既可能让 React key 抖动，也让 fmt 之外的直接比较/查表失配。
  // tick=0.01→2 位；tick=0.05→2 位；tick=0.001→3 位；tick=1→0 位。
  // 由 tick 的十进制字面值数小数位：log10 推导对非 10 幂 tick（如 0.25→应 2 位）
  // 会少算，把 10.25 错误规整成 10.3。
  const tickDecimals = (() => {
    const s = String(tick)
    const e = s.indexOf('e-')
    if (e !== -1) return parseInt(s.slice(e + 2), 10) // 极小 tick 的指数表示（如 1e-7）
    const dot = s.indexOf('.')
    return dot === -1 ? 0 : s.length - dot - 1
  })()

  useEffect(() => {
    if (!q) return
    if (pinned || centerPrice == null) {
      // pinned 模式跟随最新价 — 用户解 pin 后可手动滚动改 centerPrice, 故非纯派生
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setCenterPrice(q.last_price)
    }
  }, [q, pinned, centerPrice])

  const rows = useMemo(() => {
    if (!q || centerPrice == null) return []
    const rowsCount = 41
    const half = Math.floor(rowsCount / 2)
    // F13：grid 上所有价位（中心价 / 买卖档位键 / 行价）统一按 tickDecimals 定点规整
    const center = Number((Math.round(centerPrice / tick) * tick).toFixed(tickDecimals))
    const out: Array<{ price: number; bidSize: number; askSize: number; isLast: boolean; isUpper: boolean; isLower: boolean }> = []
    const bidPriceSizes = new Map<number, number>()
    const askPriceSizes = new Map<number, number>()
    if (q.bid_price != null && q.bid_price > 0 && tick > 0) {
      const p = Number((Math.round(q.bid_price / tick) * tick).toFixed(tickDecimals))
      bidPriceSizes.set(p, (bidPriceSizes.get(p) ?? 0) + (q.bid_size ?? 0))
    }
    if (q.ask_price != null && q.ask_price > 0 && tick > 0) {
      const p = Number((Math.round(q.ask_price / tick) * tick).toFixed(tickDecimals))
      askPriceSizes.set(p, (askPriceSizes.get(p) ?? 0) + (q.ask_size ?? 0))
    }
    for (let i = -half; i <= half; i++) {
      // center 已对齐 grid，center + i*tick 理论上在格点上，toFixed 仅消除浮点尾差
      const pk = Number((center + i * tick).toFixed(tickDecimals))
      const lp = q.last_price ?? 0
      const upper = q.upper_limit ?? 0
      const lower = q.lower_limit ?? 0
      out.push({
        price: pk,
        bidSize: bidPriceSizes.get(pk) ?? 0,
        askSize: askPriceSizes.get(pk) ?? 0,
        isLast: Math.abs(pk - lp) < tick / 2,
        isUpper: upper > 0 && Math.abs(pk - upper) < tick / 2,
        isLower: lower > 0 && Math.abs(pk - lower) < tick / 2,
      })
    }
    return out.reverse()
  }, [q, centerPrice, tick, tickDecimals])

  const maxBid = Math.max(1, ...rows.map((r) => r.bidSize))
  const maxAsk = Math.max(1, ...rows.map((r) => r.askSize))

  async function placeOrder(side: 'BUY' | 'SELL', price: number) {
    if (!selected) return
    if (submitting) return
    // F12：断连门控在确认弹窗之前 —— 不让用户确认完才发现发不出去
    if (!connected) {
      toast.error('连接已断开，无法下单')
      return
    }
    // P2+D1/D7（2026-09-28）：qty 正整数；BUY 走 buyQuantityError 单源
    // （科创 ≥200 可 1 股递增）；SELL 零股合法不卡整手。
    const ls = getLotSize(selected, q)
    if (!Number.isInteger(qty) || qty <= 0) {
      toast.error('数量需为正整数'); return
    }
    if (side === 'BUY') {
      const qtyErr = buyQuantityError(qty, ls)
      if (qtyErr) { toast.error(qtyErr); return }
    }
    // R58:P0 资金路径(价位快速下单)统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认价位快速下单',
      message: `确认在 ${fmt(price)} 价位${side === 'BUY' ? '买入' : '卖出'} ${selected} ${qty} 股?此操作将立即下单,不可撤销。`,
      confirmLabel: '确认下单',
      variant: 'destructive',
    })
    if (!ok) return
    setSubmitting(true)
    try {
      const res = await fetch(apiUrl('/api/commands/submit_order'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify({ symbol: selected, side, order_type: 'LIMIT', quantity: qty, price }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const j = await res.json().catch(() => ({}))
        toast.error(`下单失败: ${j.detail || res.status}`)
        return
      }
      toast.success(`${side === 'BUY' ? '买入' : '卖出'} ${selected} ${qty} @ ${fmt(price)}`)
    } catch (e) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <Layers className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">DOM 价格阶梯</span>
        <Select
          value={selected}
          onChange={(e) => setSelected(e.target.value)}
          options={[{ value: '', label: '选择标的' }, ...Array.from(quotes.keys()).sort().map((id) => ({ value: id, label: `${id} ${getInstrumentName(id)}` }))]}
          className="h-7 w-56 text-xs"
        />
        <label className="flex items-center gap-1 text-[10px]">
          <span className="text-muted-foreground">步长</span>
          <Input value={tickStr} onChange={(e) => setTickStr(e.target.value)} className="h-7 w-20 font-mono text-xs" />
        </label>
        <label className="flex items-center gap-1 text-[10px]">
          <span className="text-muted-foreground">数量</span>
          {/* R4-FRONT-1（第四批独立审计 2026-09-29，P1）：旧写法
              `setQty(Number(e.target.value) || 100)` 把「清空输入框」回填成 100 ——
              用户退格清空后再键入 300，受控值渲染为 "100"，实际得到 "100300"
              （前端零提示、主板 100300 前后端全放行）。现与 OrderEntry/算法单
              同口径：空值落 0、空值渲染空串，并把 DOM 约束补成板块整手。 */}
          <Input
            type="number"
            value={qty === 0 ? '' : qty}
            onChange={(e) => setQty(Number(e.target.value) || 0)}
            min={getLotSize(selected, q)}
            step={getLotSize(selected, q)}
            className="h-7 w-24 font-mono text-xs"
          />
        </label>
        <label className="flex items-center gap-1 text-[10px]">
          <input type="checkbox" checked={pinned} onChange={(e) => setPinned(e.target.checked)} />
          锁定居中
        </label>
        <Button size="sm" variant="outline" className="h-7 px-2 text-[10px]" onClick={() => q && setCenterPrice(q.last_price)}>
          回到现价
        </Button>
        {/* [Phase 3 PR-G] 嵌入 AskAI — 盘口/Level2 上下文推到 Copilot 抽屉 */}
              </div>

      <div ref={containerRef} className="flex-1 overflow-auto">
        {!q ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            选择标的以显示价格阶梯
          </div>
        ) : (
          <table className="w-full text-[11px] tabular-nums">
            <thead className="sticky top-0 bg-card text-muted-foreground">
              <tr className="border-b">
                <th className="w-1/3 px-2 py-1 text-right font-medium">买量</th>
                <th className="w-1/3 px-2 py-1 text-center font-medium">价格</th>
                <th className="w-1/3 px-2 py-1 text-left font-medium">卖量</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => {
                const bidPct = (r.bidSize / maxBid) * 100
                const askPct = (r.askSize / maxAsk) * 100
                return (
                  <tr key={r.price} className={cn('border-b border-border/20', r.isLast && 'bg-amber-500/15')}>
                    <td
                      role="button"
                      tabIndex={0}
                      className={cn('cursor-pointer px-2 py-0.5 text-right font-mono hover:bg-up/15', r.bidSize > 0 && 'font-semibold')}
                      onClick={() => placeOrder('BUY', r.price)}
                      onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); placeOrder('BUY', r.price) } }}
                      aria-label={`买入 @ ${fmt(r.price)}`}
                    >
                      <div className="relative">
                        {r.bidSize > 0 && <div className="absolute inset-0 -z-10 bg-up/15" style={{ width: `${bidPct}%`, marginLeft: 'auto' }} />}
                        <span className="text-up">{r.bidSize > 0 ? fmtVol(r.bidSize) : ''}</span>
                      </div>
                    </td>
                    <td
                      className={cn(
                        'px-2 py-0.5 text-center font-mono',
                        r.isUpper && 'text-up font-bold',
                        r.isLower && 'text-down font-bold',
                        r.isLast && 'text-amber-500',
                      )}
                    >
                      {fmt(r.price)}
                    </td>
                    <td
                      role="button"
                      tabIndex={0}
                      className={cn('cursor-pointer px-2 py-0.5 text-left font-mono hover:bg-down/15', r.askSize > 0 && 'font-semibold')}
                      onClick={() => placeOrder('SELL', r.price)}
                      onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); placeOrder('SELL', r.price) } }}
                      aria-label={`卖出 @ ${fmt(r.price)}`}
                    >
                      <div className="relative">
                        {r.askSize > 0 && <div className="absolute inset-0 -z-10 bg-down/15" style={{ width: `${askPct}%` }} />}
                        <span className="text-down">{r.askSize > 0 ? fmtVol(r.askSize) : ''}</span>
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        )}
      </div>
      <DomLadderConfirmDialog />
    </div>
  )
}
