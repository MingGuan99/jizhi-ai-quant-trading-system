import { cstDateKey } from '@/lib/format'
import { useEffect, useMemo, useState } from 'react'
import { BookOpen, Plus, Trash2, Search, Tag as TagIcon, Save, Smile, Frown, Meh, RefreshCw, Database, Sparkles } from 'lucide-react'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { Badge } from '@/components/ui/badge'
import { StatusBadge } from '@/components/common/StatusBadge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { useAppStore } from '@/stores/app'
import { fmtPnl, fmtAmt, getInstrumentName, normalizeTimestamp, parseNumberInput } from '@/lib/format'
import { fetchWithAuth } from '@/lib/auth'
// R11 ⚖B-7：AI 复盘走既有 DSH 研究控制台通道（不新写 AI 对话入口）
import { ensureDshRunning, openDshConsole } from '@/lib/dshConsole'
import { cn, devNoop } from '@/lib/utils'
import { toast } from 'sonner'

/**
 * 交易日志 / 复盘
 *
 * 双层设计：
 * - 自动复盘（auto）：从后端 /journal/trades + /journal/orders 拉取，展示当日真实成交流水
 * - 手记（manual）：localStorage 私人复盘记录（情绪标签/为什么进出/质量评分）
 */

type Mood = 'calm' | 'greed' | 'fear' | 'fomo' | 'patient' | 'frustrated'

interface JournalEntry {
  id: string
  createdAt: number
  date: string  // YYYY-MM-DD
  symbol: string
  side: 'BUY' | 'SELL' | 'OBS'
  reason: string
  outcome: string
  mood: Mood
  tags: string[]
  pnl: number | null
  rating: 1 | 2 | 3 | 4 | 5
  orderRef: string  // optional order_id
}

interface ServerTrade {
  trade_id: string
  instrument_id: string
  side: string
  price: number
  quantity: number
  amount: number
  commission: number
  order_id: string
  ts_event: number  // 纳秒
  recorded_at: number  // 秒
}

interface ServerOrder {
  order_id: string
  status: string
  instrument_id: string
  side: string
  order_qty: number
  updated_at: number
}

interface ServerSummary {
  trade_count: number
  instrument_count: number
  total_buy_qty: number
  total_sell_qty: number
  total_buy_amount: number
  total_sell_amount: number
  total_commission: number
  net_trade_amount: number
  started_at_iso: string
}

const MOOD_LABELS: Record<Mood, { zh: string; icon: React.ComponentType<{ className?: string }>; cls: string }> = {
  calm: { zh: '平静', icon: Meh, cls: 'text-muted-foreground' },
  greed: { zh: '贪婪', icon: Smile, cls: 'text-amber-500' },
  fear: { zh: '恐惧', icon: Frown, cls: 'text-down' },
  fomo: { zh: 'FOMO', icon: Smile, cls: 'text-amber-500' },
  patient: { zh: '耐心', icon: Smile, cls: 'text-up' },
  frustrated: { zh: '懊恼', icon: Frown, cls: 'text-destructive' },
}

const LS_KEY = 'hx-trade-journal-v1'

function loadEntries(): JournalEntry[] {
  try {
    const raw = localStorage.getItem(LS_KEY)
    if (raw) {
      const arr = JSON.parse(raw)
      // J-020：合法 JSON 非数组（脏数据）静默丢弃，避免渲染期 entries.filter 抛 TypeError
      if (Array.isArray(arr)) return arr
      devNoop('JournalView:loadEntries:non-array')
    }
  } catch { devNoop('JournalView:loadEntries') }
  return []
}

function saveEntries(e: JournalEntry[]) {
  try { localStorage.setItem(LS_KEY, JSON.stringify(e)) } catch { devNoop('JournalView:saveEntries') }
}

function todayStr() {
  const d = new Date()
  return cstDateKey(d.getTime())
}

function fmtTradeTime(ts_event: number): string {
  // ts_event 是纳秒
  if (!ts_event) return '—'
  const ms = normalizeTimestamp(ts_event)
  if (ms <= 0) return '—'
  const d = new Date(ms)
  return d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

function AutoRecapTab() {
  const [trades, setTrades] = useState<ServerTrade[]>([])
  const [orders, setOrders] = useState<ServerOrder[]>([])
  const [summary, setSummary] = useState<ServerSummary | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [filterInst, setFilterInst] = useState('')
  const [filterSide, setFilterSide] = useState<'ALL' | 'BUY' | 'SELL'>('ALL')
  const [filterStatus, setFilterStatus] = useState<'ALL' | 'FILLED' | 'CANCELED' | 'PENDING' | 'REJECTED'>('ALL')

  async function refresh() {
    setLoading(true)
    setError(null)
    try {
      const tradesQuery = new URLSearchParams()
      if (filterInst.trim()) tradesQuery.set('instrument_id', filterInst.trim())
      if (filterSide !== 'ALL') tradesQuery.set('side', filterSide)
      tradesQuery.set('limit', '500')
      const ordersQuery = new URLSearchParams()
      if (filterInst.trim()) ordersQuery.set('instrument_id', filterInst.trim())
      if (filterStatus !== 'ALL') ordersQuery.set('status', filterStatus)
      ordersQuery.set('limit', '500')

      const [tradesRes, ordersRes] = await Promise.all([
        fetchWithAuth<{ trades: ServerTrade[]; summary: ServerSummary; count: number }>(`/journal/trades?${tradesQuery}`),
        fetchWithAuth<{ orders: ServerOrder[]; count: number }>(`/journal/orders?${ordersQuery}`),
      ])
      if (tradesRes.ok && tradesRes.data) {
        setTrades(tradesRes.data.trades || [])
        setSummary(tradesRes.data.summary || null)
      } else if (tradesRes.status >= 500) {
        setError('后端 /journal/trades 不可达（Engine 未连接？）')
      }
      if (ordersRes.ok && ordersRes.data) {
        setOrders(ordersRes.data.orders || [])
      }
    } catch {
      setError('网络错误')
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    // 挂载即拉取一次; refresh 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const tradeStats = useMemo(() => {
    const insts = new Set(trades.map((t) => t.instrument_id))
    const buys = trades.filter((t) => t.side === 'BUY')
    const sells = trades.filter((t) => t.side === 'SELL')
    return {
      total: trades.length,
      instCount: insts.size,
      buyAmt: buys.reduce((s, t) => s + (t.amount || 0), 0),
      sellAmt: sells.reduce((s, t) => s + (t.amount || 0), 0),
      commission: trades.reduce((s, t) => s + (t.commission || 0), 0),
    }
  }, [trades])

  const orderStats = useMemo(() => {
    const filled = orders.filter((o) => o.status === 'FILLED').length
    const canceled = orders.filter(
      // CANCELED_PARTIAL 为 xtquant 部成部撤终态（journal 接线 R2F-402）
      (o) => o.status === 'CANCELED' || o.status === 'CANCELLED' || o.status === 'CANCELED_PARTIAL',
    ).length
    const rejected = orders.filter((o) => o.status === 'REJECTED').length
    const fillRate = orders.length > 0 ? (filled / orders.length) * 100 : 0
    return { total: orders.length, filled, canceled, rejected, fillRate }
  }, [orders])

  return (
    <div className="space-y-3 p-3">
      <div className="flex flex-wrap items-center gap-2">
        <Input
          value={filterInst}
          onChange={(e) => setFilterInst(e.target.value)}
          placeholder="标的代码（可空）"
          className="h-7 w-40 text-[11px]"
        />
        <Select
          value={filterSide}
          onChange={(e) => setFilterSide(e.target.value as 'ALL' | 'BUY' | 'SELL')}
          options={[
            { value: 'ALL', label: '全部方向' },
            { value: 'BUY', label: '买入' },
            { value: 'SELL', label: '卖出' },
          ]}
          className="h-7 w-24 text-[11px]"
        />
        <Select
          value={filterStatus}
          onChange={(e) => setFilterStatus(e.target.value as 'ALL' | 'FILLED' | 'CANCELED' | 'PENDING' | 'REJECTED')}
          options={[
            { value: 'ALL', label: '全部状态' },
            { value: 'FILLED', label: '已成交' },
            { value: 'CANCELED', label: '已撤销' },
            { value: 'PENDING', label: '挂单中' },
            { value: 'REJECTED', label: '被拒绝' },
          ]}
          className="h-7 w-24 text-[11px]"
        />
        <Button size="sm" variant="default" className="h-7 px-2 text-[11px]" onClick={refresh} disabled={loading}>
          <RefreshCw className={cn('mr-1 h-3 w-3', loading && 'animate-spin')} />
          刷新
        </Button>
        {error && <span className="text-[10px] text-amber-500">{error}</span>}
      </div>

      <div className="grid grid-cols-2 gap-2 md:grid-cols-4 lg:grid-cols-6">
        {([
          ['成交笔数', String(tradeStats.total), ''],
          ['标的数', String(tradeStats.instCount), ''],
          ['买入金额', fmtAmt(tradeStats.buyAmt), 'text-up'],
          ['卖出金额', fmtAmt(tradeStats.sellAmt), 'text-down'],
          ['手续费', fmtAmt(tradeStats.commission), 'text-muted-foreground'],
          ['净额', fmtPnl(summary?.net_trade_amount ?? (tradeStats.sellAmt - tradeStats.buyAmt - tradeStats.commission)), ''],
        ] as const).map(([label, value, cls]) => (
          <Card key={label}>
            <CardHeader className="space-y-0.5 p-2">
              <span className="text-[9px] text-muted-foreground">{label}</span>
              <CardTitle className={cn('font-mono text-sm tabular-nums', cls)}>{value}</CardTitle>
            </CardHeader>
          </Card>
        ))}
      </div>

      <Card>
        <CardHeader className="space-y-2 p-3">
          <div className="flex items-center justify-between">
            <CardTitle className="text-[11px]">订单状态摘要</CardTitle>
            <span className="text-[10px] text-muted-foreground">
              成交率 {orderStats.fillRate.toFixed(1)}%
            </span>
          </div>
          <div className="grid grid-cols-4 gap-2 text-[10px]">
            <div className="flex justify-between"><span className="text-muted-foreground">合计</span><span className="font-mono">{orderStats.total}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">已成交</span><span className="font-mono text-up">{orderStats.filled}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">已撤销</span><span className="font-mono">{orderStats.canceled}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">被拒绝</span><span className="font-mono text-destructive">{orderStats.rejected}</span></div>
          </div>
        </CardHeader>
      </Card>

      <Card>
        <CardHeader className="space-y-2 p-3">
          <CardTitle className="text-[11px]">成交流水（{trades.length}）</CardTitle>
          {trades.length === 0 ? (
            <div className="py-6 text-center text-[11px] text-muted-foreground">
              {loading ? '加载中…' : '今日尚无成交记录'}
            </div>
          ) : (
            <ScrollArea className="max-h-96">
              <table className="w-full text-[10px] tabular-nums">
                <thead className="sticky top-0 bg-card">
                  <tr className="text-muted-foreground">
                    <th className="py-1 text-left font-medium">时间</th>
                    <th className="py-1 text-left font-medium">标的</th>
                    <th className="py-1 text-left font-medium">方向</th>
                    <th className="py-1 text-right font-medium">价格</th>
                    <th className="py-1 text-right font-medium">数量</th>
                    <th className="py-1 text-right font-medium">金额</th>
                    <th className="py-1 text-right font-medium">手续费</th>
                    <th className="py-1 text-left font-medium">订单号</th>
                  </tr>
                </thead>
                <tbody>
                  {trades.map((t) => (
                    <tr key={t.trade_id} className="border-t border-border/30">
                      <td className="py-1 font-mono">{fmtTradeTime(t.ts_event)}</td>
                      <td className="py-1 font-mono">
                        <span>{t.instrument_id}</span>
                        <span className="ml-1 text-muted-foreground">{getInstrumentName(t.instrument_id)}</span>
                      </td>
                      <td className={cn('py-1 font-mono', t.side === 'BUY' ? 'text-up' : 'text-down')}>{t.side === 'BUY' ? '买入' : '卖出'}</td>
                      <td className="py-1 text-right font-mono">{(t.price ?? 0).toFixed(2)}</td>
                      <td className="py-1 text-right font-mono">{t.quantity}</td>
                      <td className="py-1 text-right font-mono">{fmtAmt(t.amount)}</td>
                      <td className="py-1 text-right font-mono text-muted-foreground">{fmtAmt(t.commission)}</td>
                      <td className="py-1 font-mono text-[9px] text-muted-foreground">{t.order_id || '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </ScrollArea>
          )}
        </CardHeader>
      </Card>

      <Card>
        <CardHeader className="space-y-2 p-3">
          <CardTitle className="text-[11px]">订单状态明细（{orders.length}）</CardTitle>
          {orders.length === 0 ? (
            <div className="py-6 text-center text-[11px] text-muted-foreground">
              {loading ? '加载中…' : '今日尚无订单记录'}
            </div>
          ) : (
            <ScrollArea className="max-h-72">
              <table className="w-full text-[10px] tabular-nums">
                <thead className="sticky top-0 bg-card">
                  <tr className="text-muted-foreground">
                    <th className="py-1 text-left font-medium">订单号</th>
                    <th className="py-1 text-left font-medium">标的</th>
                    <th className="py-1 text-left font-medium">方向</th>
                    <th className="py-1 text-right font-medium">数量</th>
                    <th className="py-1 text-left font-medium">状态</th>
                    <th className="py-1 text-left font-medium">更新时间</th>
                  </tr>
                </thead>
                <tbody>
                  {orders.map((o) => {
                    const updated = new Date(normalizeTimestamp(o.updated_at))
                    return (
                      <tr key={o.order_id} className="border-t border-border/30">
                        <td className="py-1 font-mono">{o.order_id}</td>
                        <td className="py-1 font-mono">{o.instrument_id}</td>
                        <td className={cn('py-1 font-mono', o.side === 'BUY' ? 'text-up' : 'text-down')}>{o.side === 'BUY' ? '买入' : '卖出'}</td>
                        <td className="py-1 text-right font-mono">{o.order_qty}</td>
                        <td className="py-1">
                          {/* FU-2R（2026-08-17）：不再传 label={o.status} 原始码覆盖
                              ——否则 StatusBadge 内部中文映射（CANCELED_PARTIAL →
                              部成撤）失效，variant 变色但文字仍英文原文。 */}
                          <StatusBadge status={o.status} className="text-[9px] h-3.5" />
                        </td>
                        <td className="py-1 font-mono text-[9px] text-muted-foreground">
                          {Number.isFinite(updated.getTime()) ? updated.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : '—'}
                        </td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </ScrollArea>
          )}
        </CardHeader>
      </Card>

      <p className="text-[10px] text-muted-foreground">
        数据源：Engine 内 eod_reconciliation.DailyTradeJournal（SQLite 持久化，跨 Web 重启）。
      </p>
    </div>
  )
}

export function JournalView() {
  const orders = useAppStore((s) => s.orders)
  const [entries, setEntries] = useState<JournalEntry[]>(loadEntries)
  const [search, setSearch] = useState('')
  const [filterMood, setFilterMood] = useState<Mood | 'all'>('all')
  const [filterTag, setFilterTag] = useState('')
  const [showNew, setShowNew] = useState(false)
  const [draft, setDraft] = useState<Partial<JournalEntry>>({
    date: todayStr(), side: 'OBS', mood: 'calm', rating: 3, tags: [],
  })
  const [tagDraft, setTagDraft] = useState('')
  // R11 ⚖B-7：AI 复盘（打开既有 DSH 研究控制台）进行中态
  const [askAiLoading, setAskAiLoading] = useState(false)

  useEffect(() => { saveEntries(entries) }, [entries])

  const filtered = useMemo(() => {
    let res = entries
    if (filterMood !== 'all') res = res.filter((e) => e.mood === filterMood)
    if (filterTag.trim()) res = res.filter((e) => e.tags.some((t) => t.toLowerCase().includes(filterTag.trim().toLowerCase())))
    if (search.trim()) {
      const q = search.trim().toLowerCase()
      res = res.filter((e) =>
        e.symbol.toLowerCase().includes(q) ||
        e.reason.toLowerCase().includes(q) ||
        e.outcome.toLowerCase().includes(q) ||
        e.tags.some((t) => t.toLowerCase().includes(q))
      )
    }
    return [...res].sort((a, b) => b.createdAt - a.createdAt)
  }, [entries, filterMood, filterTag, search])

  function addEntry() {
    const sym = (draft.symbol || '').trim()
    if (!sym) { toast.error('请填写标的'); return }
    if (!(draft.reason || '').trim()) { toast.error('请填写理由'); return }
    const e: JournalEntry = {
      id: `j-${Date.now().toString(36)}`,
      createdAt: Date.now(),
      date: draft.date || todayStr(),
      symbol: sym.toUpperCase(),
      side: (draft.side as 'BUY' | 'SELL' | 'OBS') || 'OBS',
      reason: (draft.reason || '').trim(),
      outcome: (draft.outcome || '').trim(),
      mood: (draft.mood as Mood) || 'calm',
      tags: draft.tags || [],
      pnl: typeof draft.pnl === 'number' ? draft.pnl : null,
      rating: (draft.rating as 1 | 2 | 3 | 4 | 5) || 3,
      orderRef: (draft.orderRef || '').trim(),
    }
    setEntries((p) => [e, ...p])
    setDraft({ date: todayStr(), side: 'OBS', mood: 'calm', rating: 3, tags: [] })
    setShowNew(false)
    toast.success('已新增日志')
  }

  function deleteEntry(id: string) {
    setEntries((p) => p.filter((e) => e.id !== id))
  }

  function addTag() {
    const t = tagDraft.trim()
    if (!t) return
    setDraft((d) => ({ ...d, tags: [...(d.tags || []), t] }))
    setTagDraft('')
  }

  function removeTag(t: string) {
    setDraft((d) => ({ ...d, tags: (d.tags || []).filter((x) => x !== t) }))
  }

  // R11 ⚖B-7：AI 复盘按钮 —— 按既有实现挂回，走 DSH 研究控制台通道
  // （与 Sidebar「AI 研究控制台」同一条 ensureDshRunning → openDshConsole 路径；
  //  不新写 AI 对话入口）。降级语义：DSH 未安装 / 无 Node / 启动超时一律 toast。
  async function handleAskAiReview() {
    setAskAiLoading(true)
    try {
      const url = await ensureDshRunning()
      openDshConsole(url)
    } catch (err) {
      toast.error(err instanceof Error ? err.message : 'AI 研究控制台启动失败')
    } finally {
      setAskAiLoading(false)
    }
  }

  const stats = useMemo(() => {
    const total = entries.length
    const wins = entries.filter((e) => e.pnl != null && e.pnl > 0).length
    const losses = entries.filter((e) => e.pnl != null && e.pnl < 0).length
    const totalPnl = entries.reduce((s, e) => s + (e.pnl ?? 0), 0)
    const allTags = [...new Set(entries.flatMap((e) => e.tags))].slice(0, 12)
    return { total, wins, losses, totalPnl, allTags }
  }, [entries])

  const recentFilledOrders = useMemo(() => {
    return orders.filter((o) => o.status === 'FILLED').slice(0, 20)
  }, [orders])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <BookOpen className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">交易日志</span>
        <span className="font-mono text-[10px] text-muted-foreground">{filtered.length}/{stats.total} 条 · 累计 {fmtPnl(stats.totalPnl)} · 胜 {stats.wins}/负 {stats.losses}</span>
        <div className="relative ml-auto">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input value={search} onChange={(e) => setSearch(e.target.value)} placeholder="搜索内容/标的/标签" className="h-7 w-48 pl-7 text-xs" />
        </div>
        <Select
          value={filterMood}
          onChange={(e) => setFilterMood(e.target.value as Mood | 'all')}
          options={[{ value: 'all', label: '全部情绪' }, ...Object.entries(MOOD_LABELS).map(([k, v]) => ({ value: k, label: v.zh }))]}
          className="h-7 w-24 text-[11px]"
        />
        <Input value={filterTag} onChange={(e) => setFilterTag(e.target.value)} placeholder="标签筛选" className="h-7 w-24 text-xs" />
        {/* R11 ⚖B-7（2026-09-24 裁决）：恢复「AI 复盘」按钮 —— 日志情绪汇总 / 复盘建议
            走既有 DSH 研究控制台通道（Sidebar 同款 ensureDshRunning → openDshConsole） */}
        <Button
          size="sm"
          variant="outline"
          className="h-7 px-2 text-[11px]"
          onClick={() => { void handleAskAiReview() }}
          disabled={askAiLoading}
          data-testid="journal-askai-button"
        >
          <Sparkles className="mr-1 h-3 w-3" />
          {askAiLoading ? '启动中…' : 'AI 复盘'}
        </Button>
        <Button size="sm" variant="default" className="h-7 px-2 text-[11px]" onClick={() => setShowNew((v) => !v)}>
          <Plus className="mr-1 h-3 w-3" />{showNew ? '收起' : '新建日志'}
        </Button>
      </div>

      <Tabs defaultValue="manual" className="flex flex-1 flex-col overflow-hidden">
        <TabsList className="mx-3 mt-2 w-auto justify-start">
          <TabsTrigger value="manual" className="text-[11px] gap-1">
            <BookOpen className="h-3 w-3" />手记
          </TabsTrigger>
          <TabsTrigger value="auto" className="text-[11px] gap-1">
            <Database className="h-3 w-3" />自动复盘
          </TabsTrigger>
        </TabsList>

        <TabsContent value="manual" className="flex-1 overflow-hidden mt-0 data-[state=active]:flex data-[state=active]:flex-col">
          {showNew && (
            <div className="border-b bg-muted/30 p-3 space-y-2">
              <div className="grid grid-cols-2 gap-2 lg:grid-cols-6">
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">日期</span>
                  <Input type="date" value={draft.date || todayStr()} onChange={(e) => setDraft((d) => ({ ...d, date: e.target.value }))} className="h-8 text-[11px]" />
                </label>
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">标的</span>
                  <Input value={draft.symbol || ''} onChange={(e) => setDraft((d) => ({ ...d, symbol: e.target.value }))} placeholder="如 600519.SH" className="h-8 text-[11px]" />
                </label>
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">类型</span>
                  <Select
                    value={draft.side || 'OBS'}
                    onChange={(e) => setDraft((d) => ({ ...d, side: e.target.value as 'BUY' | 'SELL' | 'OBS' }))}
                    options={[{ value: 'BUY', label: '买入' }, { value: 'SELL', label: '卖出' }, { value: 'OBS', label: '观察' }]}
                    className="h-8"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">情绪</span>
                  <Select
                    value={draft.mood || 'calm'}
                    onChange={(e) => setDraft((d) => ({ ...d, mood: e.target.value as Mood }))}
                    options={Object.entries(MOOD_LABELS).map(([k, v]) => ({ value: k, label: v.zh }))}
                    className="h-8"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">盈亏（可空）</span>
                  <Input type="number" value={draft.pnl ?? ''} onChange={(e) => { const v = e.target.value ? parseNumberInput(e.target.value) : null; setDraft((d) => ({ ...d, pnl: v != null && Number.isFinite(v) ? v : null })) }} className="h-8 font-mono text-[11px]" />
                </label>
                <label className="space-y-1">
                  <span className="text-[10px] text-muted-foreground">质量评分（1-5）</span>
                  <Select
                    value={String(draft.rating || 3)}
                    onChange={(e) => setDraft((d) => ({ ...d, rating: parseInt(e.target.value) as 1 | 2 | 3 | 4 | 5 }))}
                    options={[1, 2, 3, 4, 5].map((n) => ({ value: String(n), label: '★'.repeat(n) }))}
                    className="h-8"
                  />
                </label>
              </div>
              <label className="space-y-1 block">
                <span className="text-[10px] text-muted-foreground">入场/观察理由</span>
                <textarea
                  value={draft.reason || ''}
                  onChange={(e) => setDraft((d) => ({ ...d, reason: e.target.value }))}
                  rows={2}
                  className="w-full rounded border bg-background px-2 py-1.5 text-[11px]"
                  placeholder="如：MA5 上穿 MA20，RSI 超卖反弹，止损 4.95"
                />
              </label>
              <label className="space-y-1 block">
                <span className="text-[10px] text-muted-foreground">事后回看 / 复盘心得</span>
                <textarea
                  value={draft.outcome || ''}
                  onChange={(e) => setDraft((d) => ({ ...d, outcome: e.target.value }))}
                  rows={2}
                  className="w-full rounded border bg-background px-2 py-1.5 text-[11px]"
                  placeholder="如：止损执行到位，但应在突破后加仓而非全仓首入"
                />
              </label>
              <div className="flex items-center gap-2">
                <span className="text-[10px] text-muted-foreground">标签</span>
                <Input
                  value={tagDraft} onChange={(e) => setTagDraft(e.target.value)}
                  onKeyDown={(e) => { if (e.key === 'Enter') { e.preventDefault(); addTag() } }}
                  placeholder="回车添加" className="h-7 w-32 text-[11px]"
                />
                <Button size="sm" variant="ghost" className="h-7 px-2 text-[10px]" onClick={addTag}>
                  <TagIcon className="mr-1 h-3 w-3" />添加
                </Button>
                <div className="flex flex-wrap gap-1">
                  {(draft.tags || []).map((t) => (
                    <Badge key={t} variant="secondary" className="cursor-pointer" role="button" tabIndex={0} aria-label={`移除标签 ${t}`} onClick={() => removeTag(t)} onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); removeTag(t) } }}>
                      {t} ×
                    </Badge>
                  ))}
                </div>
              </div>
              {recentFilledOrders.length > 0 && (
                <div>
                  <span className="text-[10px] text-muted-foreground">关联最近成交订单（点击套用）</span>
                  <div className="mt-1 flex flex-wrap gap-1">
                    {recentFilledOrders.slice(0, 10).map((o) => (
                      <Button
                        key={o.order_id} size="sm" variant="outline" className="h-6 px-2 text-[10px]"
                        onClick={() => setDraft((d) => ({
                          ...d,
                          symbol: o.instrument_id,
                          side: o.side,
                          orderRef: o.order_id,
                        }))}
                      >
                        {o.side} {o.instrument_id} {o.filled_quantity}
                      </Button>
                    ))}
                  </div>
                </div>
              )}
              <div className="flex gap-2 pt-1">
                <Button size="sm" variant="default" className="h-8 px-3 text-[11px]" onClick={addEntry}>
                  <Save className="mr-1 h-3 w-3" />保存
                </Button>
                <Button size="sm" variant="ghost" className="h-8 px-3 text-[11px]" onClick={() => setShowNew(false)}>
                  取消
                </Button>
              </div>
            </div>
          )}

          <div className="flex flex-1 overflow-hidden">
            <Card className="m-2 w-56 shrink-0">
              <CardHeader className="space-y-2 p-3">
                <CardTitle className="text-[11px]">高频标签</CardTitle>
                {stats.allTags.length === 0 ? (
                  <div className="text-[10px] text-muted-foreground">暂无标签</div>
                ) : (
                  <div className="flex flex-wrap gap-1">
                    {stats.allTags.map((t) => (
                      <Badge key={t} variant="secondary" className="cursor-pointer text-[10px]" role="button" tabIndex={0} aria-label={`筛选标签 ${t}`} onClick={() => setFilterTag(t)} onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setFilterTag(t) } }}>
                        {t}
                      </Badge>
                    ))}
                  </div>
                )}
                <div className="border-t pt-2 text-[10px] space-y-1">
                  <div className="flex justify-between"><span className="text-muted-foreground">日志总数</span><span className="font-mono">{stats.total}</span></div>
                  <div className="flex justify-between"><span className="text-muted-foreground">盈利记录</span><span className="font-mono text-up">{stats.wins}</span></div>
                  <div className="flex justify-between"><span className="text-muted-foreground">亏损记录</span><span className="font-mono text-down">{stats.losses}</span></div>
                  <div className="flex justify-between">
                    <span className="text-muted-foreground">累计盈亏</span>
                    <span className={cn('font-mono', stats.totalPnl > 0 ? 'text-up' : stats.totalPnl < 0 ? 'text-down' : '')}>{fmtPnl(stats.totalPnl)}</span>
                  </div>
                </div>
              </CardHeader>
            </Card>

            <ScrollArea className="flex-1">
              <div className="space-y-2 p-2">
                {filtered.length === 0 ? (
                  <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
                    {entries.length === 0 ? '尚无日志，点击上方「新建日志」开始记录' : '无匹配结果'}
                  </div>
                ) : filtered.map((e) => {
                  const Mood = MOOD_LABELS[e.mood]
                  const Icon = Mood.icon
                  return (
                    <Card key={e.id}>
                      <CardHeader className="space-y-1.5 p-3">
                        <div className="flex items-center gap-2 text-[11px]">
                          <span className="font-mono text-muted-foreground">{e.date}</span>
                          <span className="font-mono font-semibold">{e.symbol}</span>
                          <span className="text-[10px] text-muted-foreground">{getInstrumentName(e.symbol)}</span>
                          <Badge variant={e.side === 'BUY' ? 'success' : e.side === 'SELL' ? 'destructive' : 'secondary'}>
                            {e.side === 'OBS' ? '观察' : e.side === 'BUY' ? '买入' : '卖出'}
                          </Badge>
                          <span className={cn('inline-flex items-center gap-1 text-[10px]', Mood.cls)}>
                            <Icon className="h-3 w-3" />
                            {Mood.zh}
                          </span>
                          <span className="text-[10px] text-amber-500">{'★'.repeat(e.rating)}{'☆'.repeat(5 - e.rating)}</span>
                          {e.pnl != null && (
                            <span className={cn('ml-auto font-mono text-[11px]', e.pnl > 0 ? 'text-up' : e.pnl < 0 ? 'text-down' : '')}>
                              {fmtPnl(e.pnl)}
                            </span>
                          )}
                          <Button size="sm" variant="ghost" className="h-6 w-6 p-0" onClick={() => deleteEntry(e.id)} aria-label="删除日志条目">
                            <Trash2 className="h-3 w-3 text-destructive" />
                          </Button>
                        </div>
                        {e.reason && (
                          <div className="rounded border-l-2 border-primary/40 bg-muted/30 px-2 py-1.5 text-[11px]">
                            <span className="text-[9px] uppercase tracking-wider text-muted-foreground">理由 </span>
                            {e.reason}
                          </div>
                        )}
                        {e.outcome && (
                          <div className="rounded border-l-2 border-amber-500/40 bg-muted/30 px-2 py-1.5 text-[11px]">
                            <span className="text-[9px] uppercase tracking-wider text-muted-foreground">复盘 </span>
                            {e.outcome}
                          </div>
                        )}
                        {(e.tags.length > 0 || e.orderRef) && (
                          <div className="flex flex-wrap items-center gap-1 text-[10px]">
                            {e.tags.map((t) => (
                              <Badge key={t} variant="secondary" className="text-[10px]">{t}</Badge>
                            ))}
                            {e.orderRef && <span className="font-mono text-muted-foreground">订单 {e.orderRef}</span>}
                          </div>
                        )}
                      </CardHeader>
                    </Card>
                  )
                })}
              </div>
            </ScrollArea>
          </div>
        </TabsContent>

        <TabsContent value="auto" className="flex-1 overflow-auto mt-0">
          <AutoRecapTab />
        </TabsContent>
      </Tabs>
    </div>
  )
}
