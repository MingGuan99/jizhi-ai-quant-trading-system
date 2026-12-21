import { useEffect, useMemo, useState } from 'react'
import { Bot, Play, Pause, Square, Plus, RefreshCw, Loader2 } from 'lucide-react'
import { Card, CardHeader } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { Badge } from '@/components/ui/badge'
import { StatusBadge } from '@/components/common/StatusBadge'
import { useAppStore } from '@/stores/app'
import { fmt, fmtAmt, getInstrumentName, buyQuantityError, getLotSize, parseNumberInput } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'
import { authHeaders, apiUrl, fetchWithAuth, handleAuthError, detailText } from '@/lib/auth'
import { useConfirm } from '@/hooks/useConfirm'
import type { AlgoOrderData } from '@/types'

/**
 * 算法订单视图（后端化）
 *
 * 后端约定（NautilusTrader algo actor）：
 *   POST /api/algo/orders        body: { type, symbol, side, total_qty, slices, duration_sec, display_qty, price_limit, notes }
 *                                -> { id }
 *   GET  /api/algo/orders        -> { orders: AlgoOrder[] }
 *   POST /api/algo/orders/{id}/{action}   action ∈ pause | resume | stop
 *
 * 状态、子单进度、剩余量等都由后端维护，前端只展示。
 *
 * C2 修复 (2026-08-07)：此前 2s 盲轮询 /api/algo/orders。现改为订阅 WS 'algo'
 * 频道的 algo_update 增量推送（→ store.algoOrders），mount / WS 重连时用 REST
 * 全量快照校正（清掉推送间隙里过期/删除的条目）；手动「刷新」与每次操作
 * （启动/暂停/恢复/停止）后仍补一次 REST 拉取。
 */
type AlgoType = AlgoOrderData['type']
type AlgorithmCapability = {
  status: 'available' | 'unavailable' | 'unknown'
  reason: string
}

export function AlgoOrdersView() {
  const quotes = useAppStore((s) => s.quotes)
  const algoOrders = useAppStore((s) => s.algoOrders)
  const connected = useAppStore((s) => s.connected)
  // 最新推送到最前；WS Map 无序，按 started_at 倒序稳定排列
  const orders = useMemo(
    () => Array.from(algoOrders.values()).sort((a, b) => (b.started_at || 0) - (a.started_at || 0)),
    [algoOrders],
  )
  const [loading, setLoading] = useState(false)
  const [open, setOpen] = useState(false)
  const [creating, setCreating] = useState(false)
  const [actionLoading, setActionLoading] = useState<Set<string>>(new Set())
  const [algorithmCapability, setAlgorithmCapability] = useState<AlgorithmCapability>({
    status: 'unknown',
    reason: 'engine_capability_not_loaded',
  })
  const [draft, setDraft] = useState<{
    type: AlgoType; side: 'BUY' | 'SELL'; symbol: string; total_qty: number; slices: number;
    duration_min: number; display_qty: number; price_limit: string; notes: string;
  }>({
    type: 'TWAP', side: 'BUY', symbol: '', total_qty: 1000, slices: 10,
    duration_min: 30, display_qty: 100, price_limit: '', notes: '',
  })

  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: AlgoOrdersConfirmDialog } = useConfirm()

  // D10（2026-09-28）：render 层 lot 口径（输入 step 与 createAlgo 校验同源）。
  const lotSize = draft.symbol ? getLotSize(draft.symbol.trim().toUpperCase()) : 100

  async function refresh() {
    setLoading(true)
    try {
      const { data } = await fetchWithAuth<{ orders: AlgoOrderData[] }>('/api/algo/orders')
      if (data?.orders) useAppStore.getState().setAlgoOrders(data.orders)
    } finally {
      setLoading(false)
    }
  }

  async function refreshAlgorithmCapability() {
    try {
      const { data } = await fetchWithAuth<{
        capabilities?: { capabilities?: Array<Record<string, unknown>> }
      }>('/api/commands/engine_status')
      const item = data?.capabilities?.capabilities?.find(
        (candidate) => candidate.name === 'algorithm_execution',
      )
      if (!item) {
        setAlgorithmCapability({ status: 'unknown', reason: 'engine_capability_missing' })
        return
      }
      const status = item.status === 'available' || item.enabled === true ? 'available' : 'unavailable'
      setAlgorithmCapability({
        status,
        reason: typeof item.reason === 'string' ? item.reason : 'engine_reported_state',
      })
    } catch {
      setAlgorithmCapability({ status: 'unknown', reason: 'engine_capability_unreachable' })
    }
  }

  useEffect(() => {
    // C2 修复：mount + WS 每次重连时用 REST 全量快照校正 store（algo_update 是
    // 增量推送，断线期间的变化靠这次对齐）；实时更新走 WS 'algo' 频道，不再轮询。
    let active = true
    async function safeRefresh() {
      try {
        const { data } = await fetchWithAuth<{ orders: AlgoOrderData[] }>('/api/algo/orders')
        if (active && data?.orders) useAppStore.getState().setAlgoOrders(data.orders)
        await refreshAlgorithmCapability()
      } finally {
        if (active) setLoading(false)
      }
    }
    void safeRefresh()
    return () => { active = false }
  }, [connected])

  async function createAlgo() {
    // 能力未确认时也必须 fail-closed，禁止在 Engine 状态未知时发起真实算法单。
    if (algorithmCapability.status !== 'available') {
      toast.error(`算法执行能力${algorithmCapability.status === 'unknown' ? '未确认' : '不可用'}：${algorithmCapability.reason}`)
      return
    }
    const sym = draft.symbol.trim().toUpperCase()
    if (!sym) { toast.error('请填写标的'); return }
    // F-041 (2026-08-16)+D10（2026-09-28）：母单 BUY 校验走 buyQuantityError 单源
    // （科创 688/689 母单 ≥200 可 1 股递增 —— 旧 %lot 错拒 287 等合法母单）；
    // SELL 母单零股合法不卡整手。display 是 ICEBERG/POV 的真实子单量，须过
    // 同一口径；TWAP/VWAP 不消费 display 不校验（后端桥同口径）。
    if (!Number.isFinite(draft.total_qty) || !Number.isInteger(draft.total_qty) || draft.total_qty <= 0) {
      toast.error('总数量需为正整数'); return
    }
    if (draft.side === 'BUY') {
      const totalErr = buyQuantityError(draft.total_qty, lotSize)
      if (totalErr) { toast.error(totalErr); return }
    }
    // R4-FRONT-1 补（第四批盲审 P3）：display 是 ICEBERG/POV 的真实子单量，只有
    // 消费它的算法才校验（与后端桥 D2 同口径）；修前无条件 `<=0` 拦，配合
    // 「清空 → 0」会让不消费该字段的 TWAP/VWAP 被「显露量需为正整数」误拦。
    const consumesDisplay = draft.type === 'ICEBERG' || draft.type === 'POV'
    if (consumesDisplay) {
      if (!Number.isFinite(draft.display_qty) || !Number.isInteger(draft.display_qty) || draft.display_qty <= 0) {
        toast.error('显露量需为正整数'); return
      }
      if (draft.side === 'BUY') {
        const dispErr = buyQuantityError(draft.display_qty, lotSize)
        if (dispErr) { toast.error(`显露量：${dispErr}`); return }
      }
    }
    if (!Number.isInteger(draft.slices) || draft.slices < 2) {
      toast.error('切片数需为 ≥2 的整数'); return
    }
    if (!Number.isInteger(draft.duration_min) || draft.duration_min < 1) {
      toast.error('总时长需为 ≥1 的整数（分钟）'); return
    }
    // F-007 (2026-08-16)：价格上限无效时拒绝启动 —— 旧实现静默降级为市价（无界），
    // 用户以为设了限价实际发了无界市价算法单。
    const priceLimitRaw = draft.price_limit.trim()
    let priceLimit: number | null = null
    if (priceLimitRaw !== '') {
      const v = parseNumberInput(priceLimitRaw)
      if (!Number.isFinite(v) || v <= 0) {
        toast.error('价格上限无效，请填写正数或留空（留空 = 市价兜底）')
        return
      }
      priceLimit = v
    }
    // R58:统一用项目标准 useConfirm 替代 window.confirm
    const ok = await confirmDialog({
      title: '确认启动算法单',
      // F-043 (2026-08-16)：确认文案必须明示价格模式 —— 市价兜底是"无上限"语义
      message: `确认启动 ${draft.type} 算法单?${draft.side === 'BUY' ? '买入' : '卖出'} ${sym} 共 ${draft.total_qty} 股,将在 ${draft.duration_min} 分钟内分 ${draft.slices} 批完成,启动后立即开始首单。${priceLimit != null ? `价格上限 ${priceLimit}。` : '无价格上限（市价兜底）。'}`,
      confirmLabel: '确认启动',
      variant: 'destructive',
    })
    if (!ok) return
    setCreating(true)
    try {
      const body: Record<string, unknown> = {
        type: draft.type,
        symbol: sym,
        side: draft.side,
        total_qty: draft.total_qty,
        slices: Math.max(2, draft.slices),
        duration_sec: Math.max(60, draft.duration_min * 60),
        // display_qty 只对 ICEBERG/POV 有意义：消费方用用户值（已校验 ≥lot）；
        // 非消费方（TWAP/VWAP）传整手缺省值 —— 用户清空该无关字段（0）不得
        // 变成一次「显露量为 0」的建单请求（后端 bridge 对显式 0 会 fail-closed）。
        display_qty: consumesDisplay ? draft.display_qty : Math.max(100, lotSize),
        price_limit: priceLimit,
        notes: draft.notes,
      }
      // F-042 (2026-08-16)：与其他资金路径对齐, 显式携带 account_id 精确路由
      const activeAccountId = useAppStore.getState().activeAccountId
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      const res = await fetch(apiUrl('/api/algo/orders'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const j = await res.json().catch(() => ({}))
        // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
        toast.error(`创建失败: ${detailText(j.detail, String(res.status))}`)
        return
      }
      const j = await res.json()
      toast.success(`已启动 ${draft.type} 算法单：${j.id}`)
      setOpen(false)
      void refresh()
    } catch (e) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setCreating(false)
    }
  }

  async function action(id: string, a: 'pause' | 'resume' | 'stop') {
    // R58:stop 会中断在途分批算法单,与 createAlgo 的 confirm 对称;pause/resume 可逆不加
    if (a === 'stop') {
      const ok = await confirmDialog({
        title: '确认停止算法单',
        message: `确认停止算法单 ${id}?在途分批单将被中断,此操作不可撤销。`,
        confirmLabel: '确认停止',
        variant: 'destructive',
      })
      if (!ok) return
    }
    setActionLoading((prev) => new Set(prev).add(id))
    try {
      const res = await fetch(apiUrl(`/api/algo/orders/${encodeURIComponent(id)}/${a}`), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) { toast.error(`${a} 失败: ${res.status}`); return }
      void refresh()
    } catch (e) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setActionLoading((prev) => {
        const next = new Set(prev)
        next.delete(id)
        return next
      })
    }
  }

  const summary = useMemo(() => ({
    running: orders.filter((o) => o.status === 'RUNNING').length,
    paused: orders.filter((o) => o.status === 'PAUSED').length,
    done: orders.filter((o) => o.status === 'DONE').length,
  }), [orders])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-3 border-b bg-card px-3 py-1.5">
        <Bot className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">算法订单</span>
        <span className="font-mono text-[10px] text-muted-foreground">运行 {summary.running} · 暂停 {summary.paused} · 完成 {summary.done}</span>
        <span
          className={cn(
            'rounded px-1.5 py-0.5 text-[10px]',
            algorithmCapability.status === 'available'
              ? 'bg-emerald-500/15 text-emerald-700'
              : algorithmCapability.status === 'unavailable'
                ? 'bg-destructive/15 text-destructive'
                : 'bg-muted text-muted-foreground',
          )}
          title={algorithmCapability.reason}
        >
          算法能力：{algorithmCapability.status === 'available' ? '可用' : algorithmCapability.status === 'unavailable' ? '不可用' : '未确认'}
        </span>
        <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={() => void refresh()} disabled={loading}>
          <RefreshCw className={`mr-1 h-3 w-3 ${loading ? 'animate-spin' : ''}`} />刷新
        </Button>
        {/* [Phase 3 PR-D] AskAI — 算法单优化: 参与率 / 完成度 / 异常 */}
        <Button
          size="sm"
          variant="default"
          className="ml-auto h-7 px-2 text-[11px]"
          disabled={algorithmCapability.status === 'unavailable'}
          title={algorithmCapability.status === 'unavailable' ? algorithmCapability.reason : undefined}
          onClick={() => setOpen((v) => !v)}
        >
          <Plus className="mr-1 h-3 w-3" />{open ? '收起' : '新建算法单'}
        </Button>
      </div>

      {open && (
        <div className="border-b bg-muted/30 p-3">
          <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">类型</span>
              <Select
                value={draft.type}
                onChange={(e) => setDraft((d) => ({ ...d, type: e.target.value as AlgoType }))}
                options={[
                  { value: 'TWAP', label: 'TWAP（时间均匀）' },
                  { value: 'VWAP', label: 'VWAP（U 形分布）' },
                  { value: 'ICEBERG', label: '冰山（仅显露小量）' },
                  { value: 'POV', label: 'POV（按量追单）' },
                ]}
                className="h-8"
              />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">方向</span>
              <Select
                value={draft.side}
                onChange={(e) => setDraft((d) => ({ ...d, side: e.target.value as 'BUY' | 'SELL' }))}
                options={[{ value: 'BUY', label: '买入' }, { value: 'SELL', label: '卖出' }]}
                className="h-8"
              />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">标的</span>
              <Input value={draft.symbol} onChange={(e) => setDraft((d) => ({ ...d, symbol: e.target.value }))} placeholder="如 600519.SH" className="h-8" />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">价格上限（空 = 市价兜底）</span>
              <Input type="text" inputMode="decimal" value={draft.price_limit} onChange={(e) => setDraft((d) => ({ ...d, price_limit: e.target.value }))} placeholder="限价" className="h-8 font-mono" />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">总数量（股）</span>
              <Input type="number" step={lotSize} value={draft.total_qty} onChange={(e) => { const v = parseNumberInput(e.target.value); setDraft((d) => ({ ...d, total_qty: Number.isFinite(v) && Number.isInteger(v) && v > 0 ? v : 0 })) }} className="h-8 font-mono" />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">切片数 (TWAP/VWAP)</span>
              <Input type="number" min={2} value={draft.slices} onChange={(e) => { const v = parseNumberInput(e.target.value); setDraft((d) => ({ ...d, slices: Number.isFinite(v) && Number.isInteger(v) && v >= 2 ? v : 2 })) }} className="h-8 font-mono" />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">总时长（分钟）</span>
              <Input type="number" min={1} value={draft.duration_min} onChange={(e) => { const v = parseNumberInput(e.target.value); setDraft((d) => ({ ...d, duration_min: Number.isFinite(v) && Number.isInteger(v) && v >= 1 ? v : 1 })) }} className="h-8 font-mono" />
            </label>
            <label className="space-y-1">
              <span className="text-[10px] text-muted-foreground">显露量 (冰山/POV)</span>
              <Input type="number" step={lotSize} value={draft.display_qty === 0 ? '' : draft.display_qty} onChange={(e) => { const v = parseNumberInput(e.target.value); setDraft((d) => ({ ...d, display_qty: Number.isFinite(v) && Number.isInteger(v) && v > 0 ? v : 0 })) }} className="h-8 font-mono" />
            </label>
          </div>
          <div className="mt-3 flex items-center gap-2">
            <Input value={draft.notes} onChange={(e) => setDraft((d) => ({ ...d, notes: e.target.value }))} placeholder="备注（可选）" className="h-8 flex-1" />
            <Button size="sm" variant="default" className="h-8 px-3 text-[11px]" onClick={createAlgo} disabled={creating}>
              {creating ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Play className="mr-1 h-3 w-3" />}
              {creating ? '启动中…' : '启动算法单'}
            </Button>
          </div>
        </div>
      )}

      <div className="flex-1 overflow-auto p-3">
        {orders.length === 0 ? (
          <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
            暂无算法订单。点击右上角「新建算法单」创建。
          </div>
        ) : (
          <div className="space-y-2">
            {orders.map((o) => {
              const progress = o.total_qty > 0 ? (o.filled_qty / o.total_qty) * 100 : 0
              const q = quotes.get(o.symbol)
              return (
                <Card key={o.id}>
                  <CardHeader className="space-y-2 p-3">
                    <div className="flex items-center gap-2">
                      <StatusBadge status={o.status} label={o.status} />
                      <span className="text-[11px] font-semibold">{o.type}</span>
                      <span className="font-mono text-[11px]">{o.symbol}</span>
                      <span className="text-[10px] text-muted-foreground">{getInstrumentName(o.symbol)}</span>
                      <Badge variant={o.side === 'BUY' ? 'success' : 'destructive'}>{o.side}</Badge>
                      <span className="ml-auto font-mono text-[10px] text-muted-foreground">{o.id}</span>
                    </div>
                    <div className="space-y-1">
                      <div className="flex justify-between text-[10px]">
                        <span className="text-muted-foreground">
                          进度 {o.child_count}/{o.slices}（{o.filled_qty.toLocaleString('zh-CN')}/{o.total_qty.toLocaleString('zh-CN')} 股）
                          {typeof o.submitted_qty === 'number' && o.submitted_qty > o.filled_qty && (
                            <span className="ml-1 text-blue-500" title="已提交柜台未成交的数量（在途）">· 在途 {o.submitted_qty.toLocaleString('zh-CN')}</span>
                          )}
                        </span>
                        <span className="font-mono">{progress.toFixed(1)}%</span>
                      </div>
                      <div className="h-2 overflow-hidden rounded-full bg-muted">
                        <div className={cn('h-full', o.side === 'BUY' ? 'bg-up' : 'bg-down')} style={{ width: `${Math.min(100, progress)}%` }} />
                      </div>
                    </div>
                    <div className="grid grid-cols-2 gap-x-3 gap-y-1 text-[10px] md:grid-cols-4">
                      <div><span className="text-muted-foreground">现价</span> <span className="font-mono">{q ? fmt(q.last_price) : '—'}</span></div>
                      <div><span className="text-muted-foreground">价格上限</span> <span className="font-mono">{o.price_limit ?? '市价'}</span></div>
                      <div><span className="text-muted-foreground">间隔</span> <span className="font-mono">{(o.duration_sec / Math.max(1, o.slices)).toFixed(0)}s</span></div>
                      <div><span className="text-muted-foreground">预计金额</span> <span className="font-mono">{q?.last_price != null ? fmtAmt(q.last_price * o.total_qty) : '—'}</span></div>
                    </div>
                    {o.notes && <div className="text-[10px] text-muted-foreground">备注：{o.notes}</div>}
                    {/* XFU-124: 异常停止原因显式呈现（此前只能翻后端日志） */}
                    {o.error && (
                      <div className="text-[10px] text-destructive" title={o.error}>
                        异常：{o.error.length > 80 ? `${o.error.slice(0, 80)}…` : o.error}
                      </div>
                    )}
                    <div className="flex gap-1">
                      {o.status === 'RUNNING' && (
                        <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={() => action(o.id, 'pause')} disabled={actionLoading.has(o.id)}>
                          {actionLoading.has(o.id) ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Pause className="mr-1 h-3 w-3" />}暂停
                        </Button>
                      )}
                      {o.status === 'PAUSED' && (
                        <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={() => action(o.id, 'resume')} disabled={actionLoading.has(o.id)}>
                          {actionLoading.has(o.id) ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Play className="mr-1 h-3 w-3" />}恢复
                        </Button>
                      )}
                      {(o.status === 'RUNNING' || o.status === 'PAUSED') && (
                        <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={() => action(o.id, 'stop')} disabled={actionLoading.has(o.id)}>
                          {actionLoading.has(o.id) ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Square className="mr-1 h-3 w-3" />}停止
                        </Button>
                      )}
                    </div>
                  </CardHeader>
                </Card>
              )
            })}
          </div>
        )}
      </div>
      <AlgoOrdersConfirmDialog />
    </div>
  )
}
