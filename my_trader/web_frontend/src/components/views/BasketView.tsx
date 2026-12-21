import { useEffect, useMemo, useRef, useState } from 'react'
import { ShoppingBasket, Plus, Trash2, Upload, Play, Save, FolderOpen } from 'lucide-react'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { Badge } from '@/components/ui/badge'
import { useAppStore } from '@/stores/app'
import { fmt, fmtAmt, getInstrumentName, getLotSize, parseNumberInput } from '@/lib/format'
import { authHeaders, apiUrl, handleAuthError, detailText } from '@/lib/auth'
import { toast } from 'sonner'
import { cn, devNoop } from '@/lib/utils'
import { drainBasketBuffer } from '@/lib/basket'
import { useConfirm } from '@/hooks/useConfirm'

/**
 * 篮子下单：批量提交多标的订单
 *
 * 模式：
 * - 等额：按相同金额买入每只
 * - 等权：按相同权重 % 分配
 * - 自定义：手动指定每行的金额或股数
 *
 * 提交流程：逐个调 /api/commands/submit_order，结果即时显示。
 */

type AllocMode = 'equal_amount' | 'equal_weight' | 'custom'

interface Leg {
  symbol: string
  side: 'BUY' | 'SELL'
  weight: number   // 0~1
  amount: number   // 元
  qty: number      // 股
  priceLimit: number | null
  /** F-044 (2026-08-16)：限价输入原始文本（保留 "38." 等中间态，避免受控重渲染吃小数点） */
  priceLimitRaw?: string
  status: 'pending' | 'sending' | 'sent' | 'failed'
  errorMsg?: string
}

const LS_BASKETS = 'hx-baskets-v1'

interface SavedBasket { name: string; legs: Pick<Leg, 'symbol' | 'side' | 'weight'>[] }

function loadBaskets(): SavedBasket[] {
  try { const raw = localStorage.getItem(LS_BASKETS); if (raw) return JSON.parse(raw) } catch (e) { devNoop('BasketView:loadBaskets', e) }
  return []
}

function saveBaskets(b: SavedBasket[]) { try { localStorage.setItem(LS_BASKETS, JSON.stringify(b)) } catch (e) { devNoop('BasketView:saveBaskets', e) } }

export function BasketView() {
  const quotes = useAppStore((s) => s.quotes)
  // AU-006 (2026-08-16 审计)：断连推送必须即时反映到提交按钮禁用态 ——
  // 旧实现 render 内 getState().connected 非响应式, 断连后 UI 态滞后到下次无关重渲染。
  const connected = useAppStore((s) => s.connected)
  // [二级入口合并] OrderEntry "加入篮子" 把单笔 push 到 hx-basket-buffer-v1;
  // BasketView 首次 mount 时 drain buffer 一次性 init legs+mode+count.
  // StrictMode 下第二次调 init 时 buffer 已空, 不会重复合并.
  const [initialBufferState] = useState(() => {
    const buffered = drainBasketBuffer()
    return {
      legs: buffered.map<Leg>((b) => ({
        symbol: b.symbol,
        side: b.side,
        weight: 0,
        amount: 0,
        qty: b.qty,
        priceLimit: b.priceLimit,
        status: 'pending' as const,
      })),
      mode: (buffered.length > 0 ? 'custom' : 'equal_amount') as AllocMode,
      count: buffered.length,
    }
  })
  const [legs, setLegs] = useState<Leg[]>(initialBufferState.legs)
  const [mode, setMode] = useState<AllocMode>(initialBufferState.mode)
  const [totalAmount, setTotalAmount] = useState(100000)
  const [csvText, setCsvText] = useState('')
  const [showImport, setShowImport] = useState(false)
  const [baskets, setBaskets] = useState<SavedBasket[]>(loadBaskets)
  const [basketName, setBasketName] = useState('')
  const [submitting, setSubmitting] = useState(false)
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: BasketConfirmDialog } = useConfirm()
  // R40-02：mount/unmount 守卫 — submitAll 循环 await 在卸载后 resolve 不再调 setLegs/setSubmitting
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  // legs / mode 已经在 useState lazy init 里完成 buffer 合并; 这里只负责一次性 toast.
  // StrictMode 下 effect 会跑两次, 用 ref guard 保证只 toast 一次.
  const bufferToastedRef = useRef(false)
  useEffect(() => {
    if (bufferToastedRef.current) return
    bufferToastedRef.current = true
    if (initialBufferState.count > 0) {
      toast.success(`已从 OrderEntry 合并 ${initialBufferState.count} 项到篮子`)
    }
  }, [initialBufferState.count])

  function addLeg() {
    setLegs((p) => [...p, { symbol: '', side: 'BUY', weight: 0, amount: 0, qty: 0, priceLimit: null, status: 'pending' }])
  }

  function importCSV() {
    const lines = csvText.split('\n').map((l) => l.trim()).filter(Boolean)
    const out: Leg[] = []
    const errs: string[] = []
    // R54-01：严格 parseNumberInput 拒绝 CSV 行内 "100,50" / "100abc" 等"半数字"
    // 注：parts 已被 split(',') 切过，但用户仍可能粘入 "1.000,50"（误用千位分隔）或 "100abc" 等
    const parseFinite = (raw: string | undefined, fallback: number): number => {
      if (raw == null || raw === '') return fallback
      const v = parseNumberInput(raw)
      return Number.isFinite(v) ? v : NaN
    }
    for (let lineIdx = 0; lineIdx < lines.length; lineIdx++) {
      const line = lines[lineIdx]
      const parts = line.split(',').map((s) => s.trim())
      if (parts.length === 0 || !parts[0]) continue
      const weight = parseFinite(parts[2], 0)
      const amount = parseFinite(parts[3], 0)
      const qty = parseFinite(parts[4], 0)
      // priceLimit：空串视为市价（null）；非空但非有限数字 → 报错拒收，避免静默降级
      let priceLimit: number | null = null
      if (parts[5] != null && parts[5] !== '') {
        const v = parseNumberInput(parts[5])
        if (!Number.isFinite(v) || v <= 0) {
          errs.push(`第 ${lineIdx + 1} 行：价格 "${parts[5]}" 不是有效正数`)
          continue
        }
        priceLimit = v
      }
      if (Number.isNaN(weight) || Number.isNaN(amount) || Number.isNaN(qty)) {
        errs.push(`第 ${lineIdx + 1} 行：权重/金额/数量包含非数字`)
        continue
      }
      out.push({
        symbol: parts[0],
        side: (parts[1] || 'BUY').toUpperCase() as 'BUY' | 'SELL',
        weight,
        amount,
        qty,
        priceLimit,
        status: 'pending',
      })
    }
    if (errs.length > 0) {
      toast.error(`CSV 导入失败：\n${errs.slice(0, 3).join('\n')}${errs.length > 3 ? `\n…(共 ${errs.length} 条)` : ''}`)
      return
    }
    if (out.length === 0) { toast.error('未识别到任何标的'); return }
    // F-047 (2026-08-16)：金额/股数列在自定义模式会被按权重重算覆盖 —— 导入时明示
    if (out.some((l) => l.amount > 0 || l.qty > 0)) {
      toast.info('提示：CSV 中金额/股数列仅作参考，实际按所选模式（权重×总金额）计算')
    }
    setLegs(out)
    setShowImport(false)
    setCsvText('')
    toast.success(`已导入 ${out.length} 个标的`)
  }

  // recompute amount/qty based on mode
  const computed = useMemo(() => {
    if (legs.length === 0) return legs
    return legs.map((l, _i, arr) => {
      const q = quotes.get(l.symbol)
      const px = l.priceLimit ?? q?.last_price ?? 0
      // F-008 (2026-08-16)：复用 getLotSize 权威源（科创板 200 股/手、可转债 10 张/手），
      // 不再硬编码 100 —— 旧实现科创板篮子腿会算出非 200 倍数数量被整腿拒收。
      const lot = getLotSize(l.symbol, q)
      let amount: number
      let weight = l.weight
      if (mode === 'equal_amount' && arr.length > 0) {
        amount = totalAmount / arr.length
        weight = 1 / arr.length
      } else if (mode === 'equal_weight' && arr.length > 0) {
        weight = 1 / arr.length
        amount = totalAmount * weight
      } else {
        amount = totalAmount * (weight || 0)
      }
      const qty = px > 0 ? Math.floor(amount / px / lot) * lot : 0
      return { ...l, amount, qty, weight }
    })
  }, [legs, mode, totalAmount, quotes])

  async function submitAll() {
    if (computed.length === 0) { toast.error('篮子为空'); return }
    // F-048 (2026-08-16)：断连门控与 OrderEntry F12 对齐 —— 逐腿 503 全失败刷屏无意义
    if (!useAppStore.getState().connected) { toast.error('连接已断开，无法下单'); return }
    const invalid = computed.find((l) => !l.symbol || l.qty <= 0)
    if (invalid) { toast.error(`无效行：${invalid.symbol || '空标的'}`); return }
    // R58:P0 批量资金操作,统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认整篮提交',
      message: `确认整篮提交?共 ${computed.length} 只股票,合计金额约 ¥${totalAmount.toFixed(2)}。提交后立即逐只执行,不可撤销。`,
      confirmLabel: '确认整篮提交',
      variant: 'destructive',
    })
    if (!ok) return
    if (!mountedRef.current) return
    setSubmitting(true)
    try {
      let okCount = 0
      let failCount = 0
      for (let i = 0; i < computed.length; i++) {
        if (!mountedRef.current) return
        const leg = computed[i]
        setLegs((prev) => prev.map((l, j) => j === i ? { ...l, status: 'sending' } : l))
        const res = await submitOne(leg)
        if (res.auth) {
          // F-045 (2026-08-16)：会话过期后逐腿重试只会继续拿 401 —— 立即中止剩余腿
          toast.error('会话已过期，请重新登录后重试')
          return
        }
        if (!mountedRef.current) return
        if (res.ok) okCount++
        else failCount++
        setLegs((prev) => prev.map((l, j) => j === i ? { ...l, status: res.ok ? 'sent' : 'failed', errorMsg: res.err } : l))
        await new Promise((r) => setTimeout(r, 80))
      }
      // F-046 (2026-08-16)：失败 >0 时不得无差别 toast「整篮提交完成」
      if (mountedRef.current) {
        if (failCount > 0) {
          toast.warning(`整篮提交结束：${okCount} 成功，${failCount} 失败，请逐行核对`)
        } else {
          toast.success(`整篮提交完成：${okCount} 笔已提交`)
        }
      }
    } finally {
      if (mountedRef.current) setSubmitting(false)
    }
  }

  async function submitOne(leg: Leg): Promise<{ ok: boolean; err?: string; auth?: boolean }> {
    try {
      const body: Record<string, unknown> = {
        symbol: leg.symbol, side: leg.side,
        order_type: leg.priceLimit ? 'LIMIT' : 'MARKET',
        quantity: leg.qty,
      }
      if (leg.priceLimit) body.price = leg.priceLimit
      const res = await fetch(apiUrl('/api/commands/submit_order'), {
        credentials: 'include',
        method: 'POST', headers: await authHeaders(true), body: JSON.stringify(body),
      })
      // R40-01：session 过期 → handleAuthError 触发 logout；调用方收到 auth=true 停止循环
      if (await handleAuthError(res)) return { ok: false, err: '会话已过期，请重新登录', auth: true }
      if (!res.ok) {
        const j = await res.json().catch(() => ({}))
        // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
        return { ok: false, err: detailText(j.detail, `HTTP ${res.status}`) }
      }
      return { ok: true }
    } catch (e) {
      return { ok: false, err: e instanceof Error ? e.message : String(e) }
    }
  }

  function saveAs() {
    const n = basketName.trim()
    if (!n) { toast.error('请输入篮子名'); return }
    const next = [...baskets.filter((b) => b.name !== n), { name: n, legs: legs.map((l) => ({ symbol: l.symbol, side: l.side, weight: l.weight })) }]
    setBaskets(next); saveBaskets(next); setBasketName(''); toast.success(`已保存：${n}`)
  }

  function loadBasket(b: SavedBasket) {
    setLegs(b.legs.map((l) => ({ ...l, amount: 0, qty: 0, priceLimit: null, status: 'pending' })))
    toast.success(`已载入：${b.name}`)
  }

  function removeBasket(name: string) {
    const n = baskets.filter((b) => b.name !== name); setBaskets(n); saveBaskets(n)
  }

  const summary = useMemo(() => {
    const total = computed.reduce((s, l) => s + l.amount, 0)
    const buy = computed.filter((l) => l.side === 'BUY').reduce((s, l) => s + l.amount, 0)
    const sell = computed.filter((l) => l.side === 'SELL').reduce((s, l) => s + l.amount, 0)
    const sent = computed.filter((l) => l.status === 'sent').length
    const failed = computed.filter((l) => l.status === 'failed').length
    return { total, buy, sell, sent, failed }
  }, [computed])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <ShoppingBasket className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">篮子下单</span>
        <span className="font-mono text-[10px] text-muted-foreground">{computed.length} 行 · 总金额 {fmtAmt(summary.total)}</span>
        <Select
          value={mode}
          onChange={(e) => setMode(e.target.value as AllocMode)}
          options={[
            { value: 'equal_amount', label: '等额' },
            { value: 'equal_weight', label: '等权' },
            { value: 'custom', label: '自定义' },
          ]}
          className="h-7 w-24 text-[11px]"
        />
        <Input
          type="number"
          value={totalAmount}
          onChange={(e) => {
            // R54-01：严格 parseNumberInput，避免 "1,000,000" / "100abc" 等粘贴静默截断为错误总额
            const v = parseNumberInput(e.target.value)
            setTotalAmount(Number.isFinite(v) ? v : 0)
          }}
          placeholder="总金额"
          className="h-7 w-32 font-mono text-[11px]"
        />
        <Button size="sm" variant="outline" className="h-7 px-2 text-[10px]" onClick={addLeg}>
          <Plus className="mr-1 h-3 w-3" />添加行
        </Button>
        <Button size="sm" variant="outline" className="h-7 px-2 text-[10px]" onClick={() => setShowImport((v) => !v)}>
          <Upload className="mr-1 h-3 w-3" />CSV 导入
        </Button>
        {/* [Phase 3 PR-F] AskAI — 篮子下单前合理性检查 */}
                <Button
          size="sm" variant="default"
          className="h-7 px-3 text-[11px]"
          disabled={submitting || computed.length === 0 || !connected}
          title={!connected ? '连接断开，无法下单' : undefined}
          onClick={submitAll}
        >
          <Play className="mr-1 h-3 w-3" />{submitting ? '提交中...' : '整篮提交'}
        </Button>
      </div>

      {showImport && (
        <div className="border-b bg-muted/20 p-3 space-y-2">
          <div className="text-[10px] text-muted-foreground">
            CSV 格式（每行一只）：<span className="font-mono">代码,方向,权重,金额,股数,限价</span>。例如：<span className="font-mono">600519.SH,BUY,0.2</span>
          </div>
          <textarea
            value={csvText}
            onChange={(e) => setCsvText(e.target.value)}
            placeholder="600519.SH,BUY,0.3&#10;000858.SZ,BUY,0.2"
            rows={5}
            className="w-full rounded border bg-background px-2 py-1.5 font-mono text-[11px]"
          />
          <div className="flex gap-2">
            <Button size="sm" variant="default" className="h-7 px-2 text-[10px]" onClick={importCSV}>导入</Button>
            <Button size="sm" variant="ghost" className="h-7 px-2 text-[10px]" onClick={() => setShowImport(false)}>取消</Button>
          </div>
        </div>
      )}

      <div className="flex flex-1 overflow-hidden">
        <Card className="m-2 w-56 shrink-0">
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-[11px]">已保存篮子</CardTitle>
            <div className="flex gap-1">
              <Input
                value={basketName} onChange={(e) => setBasketName(e.target.value)}
                placeholder="名称" className="h-7 text-[11px]"
              />
              <Button
                size="sm"
                variant="outline"
                className="h-7 px-2 text-[10px]"
                onClick={saveAs}
                aria-label="保存当前篮子"
                title="保存"
              >
                <Save className="h-3 w-3" aria-hidden="true" />
              </Button>
            </div>
            {baskets.length === 0 ? (
              <div className="text-[10px] text-muted-foreground">尚无保存的篮子</div>
            ) : baskets.map((b) => (
              <div key={b.name} className="flex items-center gap-1">
                <Button size="sm" variant="outline" className="h-6 flex-1 justify-start px-2 text-[10px]" onClick={() => loadBasket(b)}>
                  <FolderOpen className="mr-1 h-3 w-3" />{b.name}
                  <span className="ml-auto text-muted-foreground">{b.legs.length}</span>
                </Button>
                <Button size="sm" variant="ghost" className="h-6 w-6 p-0" onClick={() => removeBasket(b.name)} aria-label={`删除篮子 ${b.name}`}>
                  <Trash2 className="h-3 w-3 text-destructive" />
                </Button>
              </div>
            ))}
          </CardHeader>
        </Card>

        <div className="flex-1 overflow-auto p-2">
          <table className="w-full text-[10px] tabular-nums">
            <thead className="sticky top-0 bg-card text-muted-foreground">
              <tr className="border-b">
                <th className="px-2 py-1.5 text-left font-medium">标的</th>
                <th className="px-2 py-1.5 text-left font-medium">方向</th>
                <th className="px-2 py-1.5 text-right font-medium">权重</th>
                <th className="px-2 py-1.5 text-right font-medium">金额</th>
                <th className="px-2 py-1.5 text-right font-medium">现价</th>
                <th className="px-2 py-1.5 text-right font-medium">股数</th>
                <th className="px-2 py-1.5 text-right font-medium">限价</th>
                <th className="px-2 py-1.5 text-center font-medium">状态</th>
                <th className="px-2 py-1.5 text-center font-medium">操作</th>
              </tr>
            </thead>
            <tbody>
              {computed.length === 0 ? (
                <tr><td colSpan={9} className="py-8 text-center text-muted-foreground">点击上方「添加行」或「CSV 导入」开始构建篮子</td></tr>
              ) : computed.map((l, i) => {
                const q = quotes.get(l.symbol)
                return (
                  <tr key={i} className="border-b border-border/30 hover:bg-muted/30">
                    <td className="px-2 py-1">
                      <Input
                        value={l.symbol}
                        onChange={(e) => setLegs((prev) => prev.map((x, j) => j === i ? { ...x, symbol: e.target.value } : x))}
                        placeholder="代码"
                        className="h-7 w-32 font-mono text-[10px]"
                      />
                      {l.symbol && <span className="ml-1 text-[9px] text-muted-foreground">{getInstrumentName(l.symbol)}</span>}
                    </td>
                    <td className="px-2 py-1">
                      <Select
                        value={l.side}
                        onChange={(e) => setLegs((prev) => prev.map((x, j) => j === i ? { ...x, side: e.target.value as 'BUY' | 'SELL' } : x))}
                        options={[{ value: 'BUY', label: '买' }, { value: 'SELL', label: '卖' }]}
                        className="h-7 w-14 text-[10px]"
                      />
                    </td>
                    <td className="px-2 py-1">
                      <Input
                        type="number" step={0.01}
                        disabled={mode !== 'custom'}
                        value={(l.weight * 100).toFixed(2)}
                        onChange={(e) => {
                          // R54-01：严格 parseNumberInput
                          const raw = parseNumberInput(e.target.value)
                          const v = Number.isFinite(raw) ? raw / 100 : 0
                          setLegs((prev) => prev.map((x, j) => j === i ? { ...x, weight: v } : x))
                        }}
                        className="h-7 w-16 text-right font-mono text-[10px]"
                      />
                    </td>
                    <td className="px-2 py-1 text-right font-mono">{fmtAmt(l.amount)}</td>
                    <td className="px-2 py-1 text-right font-mono">{q ? fmt(q.last_price) : '—'}</td>
                    <td className="px-2 py-1 text-right font-mono">{l.qty}</td>
                    <td className="px-2 py-1">
                      <Input
                        type="text"
                        inputMode="decimal"
                        min={0}
                        step={0.01}
                        value={l.priceLimitRaw ?? (l.priceLimit ?? '')}
                        onChange={(e) => {
                          // F-044 (2026-08-16)：保留原始输入文本（priceLimitRaw）供展示，
                          // 避免受控重渲染把 "38." 改写为 "38" 吃掉小数点；解析结果单独存 priceLimit。
                          const raw = e.target.value
                          let next: number | null = null
                          if (raw !== '') {
                            // R54-01：严格 parseNumberInput，避免 "100,50" 静默截断后下错限价
                            const v = parseNumberInput(raw)
                            next = Number.isFinite(v) && v > 0 ? v : null
                            // F-044：无效限价不再静默按市价 —— 明确提示用户
                            if (next === null) toast.warning('限价输入无效，已按市价处理')
                          }
                          setLegs((prev) => prev.map((x, j) => j === i ? { ...x, priceLimit: next, priceLimitRaw: raw } : x))
                        }}
                        placeholder="市价"
                        className="h-7 w-20 text-right font-mono text-[10px]"
                      />
                    </td>
                    <td className="px-2 py-1 text-center">
                      <Badge variant={
                        l.status === 'sent' ? 'success' :
                        l.status === 'failed' ? 'destructive' :
                        l.status === 'sending' ? 'warning' : 'secondary'
                      }>
                        {l.status === 'pending' ? '待提交' : l.status === 'sending' ? '提交中' : l.status === 'sent' ? '已提交' : '失败'}
                      </Badge>
                      {l.errorMsg && <div className="text-[9px] text-destructive">{l.errorMsg}</div>}
                    </td>
                    <td className="px-2 py-1 text-center">
                      <Button
                        size="sm" variant="ghost" className="h-6 w-6 p-0"
                        disabled={submitting}
                        onClick={() => setLegs((p) => p.filter((_, j) => j !== i))}
                        aria-label={`删除腿 ${l.symbol}`}
                      >
                        <Trash2 className="h-3 w-3 text-destructive" />
                      </Button>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </div>

      <div className="border-t bg-card px-3 py-1.5 text-[10px] text-muted-foreground">
        <span className={cn(summary.total > 0 ? '' : 'opacity-60')}>
          买入 <b className="font-mono text-up">{fmtAmt(summary.buy)}</b> · 卖出 <b className="font-mono text-down">{fmtAmt(summary.sell)}</b>
          {summary.sent > 0 && <span className="ml-2">已提交 <b className="text-up">{summary.sent}</b></span>}
          {summary.failed > 0 && <span className="ml-2">失败 <b className="text-down">{summary.failed}</b></span>}
        </span>
      </div>
      <BasketConfirmDialog />
    </div>
  )
}
