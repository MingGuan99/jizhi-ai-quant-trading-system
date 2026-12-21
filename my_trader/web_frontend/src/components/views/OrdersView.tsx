import { cstDateKey } from '@/lib/format'
import { useMemo, useState, useEffect, useRef } from 'react'
import { X, Search, Download, ChevronDown, ChevronRight, Copy, Pencil, ArrowUp, ArrowDown, Loader2 } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { useAppStore } from '@/stores/app'
import { fmt, getInstrumentName, getSideLabel, nsToDate, statusLabel } from '@/lib/format'
import { authHeaders, apiUrl, handleAuthError, detailText } from '@/lib/auth'
import { cn, devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { exportToCSV } from '@/lib/export'
import { ACTIVE_ORDER_STATUSES, FILLED_ORDER_STATUSES, REJECTED_ORDER_STATUSES, type OrderEventData } from '@/types'
import { StatusBadge } from '@/components/common/StatusBadge'
import { ModifyOrderDialog } from '@/components/layouts/ModifyOrderDialog'
import { useVirtualizer } from '@tanstack/react-virtual'
import { useResizableColumns } from '@/lib/useResizableColumns'
import { ColumnResizer, ColumnPickerButton } from '@/lib/resizable-columns'
import { useRowDensity } from '@/contexts/row-density.hooks'
import { RowFlash } from '@/lib/RowFlash'
import { useConfirm } from '@/hooks/useConfirm'
import { useDebounce } from '@/hooks/useDebounce'

// 列定义（与 DEFAULT_ORDER_COL_WIDTHS 顺序对齐），用于列可见性 picker 显示
// 展开/复选/时间/订单号/名称/方向/数量/已成/均价/状态/策略/操作
const ORDER_COL_LABELS: readonly string[] = [
  '', '', '时间', '订单号', '名称', '方向', '数量', '已成', '均价', '状态', '策略', '操作',
]
const ORDER_COL_LOCKED = new Set<number>([0, 1, 11]) // 展开/复选/操作 不可隐藏

// 相对时间："5s 前" / "3min 前" / "2h 前" / "1d 前"；绝对时间在 hover tooltip
function fmtRelativeTime(ts: Date | null, nowMs: number): string {
  if (!ts) return ''
  const diffSec = Math.max(0, Math.floor((nowMs - ts.getTime()) / 1000))
  if (diffSec < 60) return `${diffSec}s 前`
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}min 前`
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h 前`
  return `${Math.floor(diffSec / 86400)}d 前`
}

const FILTERS: { id: 'all' | 'active' | 'filled' | 'rejected'; label: string }[] = [
  { id: 'all', label: '全部' },
  { id: 'active', label: '未成交' },
  { id: 'filled', label: '已成交' },
  { id: 'rejected', label: '废单/撤单' },
]

const ACTIVE_STATUSES = ACTIVE_ORDER_STATUSES
const FILLED_STATUSES = FILLED_ORDER_STATUSES
const REJECTED_STATUSES = REJECTED_ORDER_STATUSES

// 列宽持久化（按表格视觉顺序）：展开 / 选择 / 时间 / 订单号 / 名称 / 方向 / 数量 / 已成 / 均价 / 状态 / 策略 / 操作
const ORDER_COL_WIDTHS_KEY = 'hx-orders-col-widths-v1'
const DEFAULT_ORDER_COL_WIDTHS: readonly number[] = [20, 20, 120, 140, 240, 60, 70, 70, 70, 70, 80, 60]

export function OrdersView() {
  const orders = useAppStore((s) => s.orders)
  const quotes = useAppStore((s) => s.quotes)
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const setSelectedInstrument = useAppStore((s) => s.setSelectedInstrument)
  const activeAccountId = useAppStore((s) => s.activeAccountId)
  const [filter, setFilter] = useState<typeof FILTERS[number]['id']>('all')
  const [orderTypeFilter, setOrderTypeFilter] = useState<string>('all')
  const [query, setQuery] = useState('')
  const debouncedQuery = useDebounce(query, 300)
  const [cancelLoading, setCancelLoading] = useState<Set<string>>(new Set())
  const [expandedOrders, setExpandedOrders] = useState<Set<string>>(new Set())
  const [selectedOrders, setSelectedOrders] = useState<Set<string>>(new Set())
  const [batchCancelling, setBatchCancelling] = useState(false)
  const [modifyTarget, setModifyTarget] = useState<OrderEventData | null>(null)
  const [nowMs, setNowMs] = useState(() => Date.now())
  const [timeRange, setTimeRange] = useState<string>('all')
  const [sideFilter, setSideFilter] = useState<string>('all')
  const [exporting, setExporting] = useState(false)
  // 导出按钮「导出中…」复位定时器 —— 卸载时必须 clearTimeout, 否则 300ms 后回调
  // 会在已卸载组件上 setExporting（vitest 拆掉 jsdom 环境后表现为未捕获
  // `window is not defined` 并把整批 vitest 拖成 rc=1）。
  const exportResetTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  const { gridTemplate: gridCols, startResize, hidden, toggleHidden, showAll } = useResizableColumns(ORDER_COL_WIDTHS_KEY, DEFAULT_ORDER_COL_WIDTHS)
  const { rowPaddingClass, headerPaddingClass } = useRowDensity()
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: OrdersConfirmDialog } = useConfirm()

  // F-036 (2026-08-16)：头部计数与行区过滤同口径 —— 旧实现头部用全量 orders.length、
  // 行区按 activeAccountId 过滤, 多账户下计数与所见不一致
  const accountFilteredOrders = useMemo(() => {
    if (!activeAccountId || activeAccountId === 'default') return orders
    return orders.filter((o) => (o.account_id || 'default') === activeAccountId)
  }, [orders, activeAccountId])

  const filtered = useMemo(() => {
    let result = accountFilteredOrders
    switch (filter) {
      case 'active':
        result = result.filter((o) => ACTIVE_STATUSES.has(o.status))
        break
      case 'filled':
        result = result.filter((o) => FILLED_STATUSES.has(o.status))
        break
      case 'rejected':
        result = result.filter((o) => REJECTED_STATUSES.has(o.status))
        break
    }
    if (orderTypeFilter !== 'all') {
      result = result.filter((o) => o.order_type === orderTypeFilter)
    }
    if (sideFilter !== 'all') {
      result = result.filter((o) => o.side === sideFilter)
    }
    if (timeRange !== 'all') {
      const now = nowMs
      const cutoff = timeRange === '1h' ? now - 3600000 : timeRange === '4h' ? now - 14400000 : now - 86400000
      result = result.filter((o) => {
        const d = nsToDate(o.timestamp_ns)
        return d != null && d.getTime() > cutoff
      })
    }
    const q = debouncedQuery.trim().toLowerCase()
    if (q) {
      result = result.filter(
        (o) =>
          o.order_id.toLowerCase().includes(q) ||
          o.instrument_id.toLowerCase().includes(q) ||
          getInstrumentName(o.instrument_id).toLowerCase().includes(q) ||
          o.strategy_id.toLowerCase().includes(q),
      )
    }
    return result
  }, [accountFilteredOrders, filter, orderTypeFilter, sideFilter, timeRange, nowMs, debouncedQuery])

  const parentRef = useRef<HTMLDivElement>(null)

  // @tanstack/react-virtual 的 useVirtualizer 返回不可 memoize 的 helper, React Compiler 无法稳定记忆化 — 库限制, 只能跳过
  // eslint-disable-next-line react-hooks/incompatible-library
  const virtualizer = useVirtualizer({
    count: filtered.length,
    getScrollElement: () => parentRef.current,
    estimateSize: (index) => expandedOrders.has(filtered[index].order_id) ? 80 : 40,
    overscan: 10,
  })

  useEffect(() => {
    // XFU-133 (M-7): 60s 刷新下「Xs 前」相对时间最长滞后 60s, 观感失真;
    // 15s 平衡刷新成本与显示粒度（虚拟列表重组件, 不宜更密）
    const id = setInterval(() => setNowMs(Date.now()), 15000)
    return () => clearInterval(id)
  }, [])

  // 导出复位定时器的卸载清理（守卫在途任务, 防环境拆除后回调）。
  useEffect(
    () => () => {
      if (exportResetTimerRef.current !== null) {
        clearTimeout(exportResetTimerRef.current)
        exportResetTimerRef.current = null
      }
    },
    [],
  )

  const activeCount = useMemo(
    () => accountFilteredOrders.filter((o) => ACTIVE_STATUSES.has(o.status)).length,
    [accountFilteredOrders],
  )

  // 行级"潜在 PnL"热力归一化基线：所有有成交的订单的最大 |潜在 PnL|
  // 潜在 PnL = (last_price - avg_fill_price) × filled_quantity × side_sign
  // 用同一组色卡（红涨绿跌）让订单页与持仓页视觉一致
  const heatmapMaxOrderPnl = useMemo(() => {
    let max = 0
    const filtered = accountFilteredOrders
    for (const o of filtered) {
      if (!o.filled_quantity || o.filled_quantity <= 0) continue
      if (o.avg_fill_price == null || !Number.isFinite(o.avg_fill_price)) continue
      const q = quotes.get(o.instrument_id)
      if (!q || q.last_price == null || !Number.isFinite(q.last_price)) continue
      const sign = o.side === 'BUY' ? 1 : -1
      const pnl = (q.last_price - o.avg_fill_price) * o.filled_quantity * sign
      const abs = Math.abs(pnl)
      if (abs > max) max = abs
    }
    return max
  }, [accountFilteredOrders, quotes])

  async function handleCancelOrder(orderId: string) {
    // R58:统一用项目标准 useConfirm 替代 window.confirm
    const ok = await confirmDialog({
      title: '确认撤单',
      message: `确认撤单 ${orderId.slice(-8)}？此操作不可撤销。`,
      confirmLabel: '确认撤单',
      variant: 'destructive',
    })
    if (!ok) return
    setCancelLoading((prev) => new Set(prev).add(orderId))
    try {
      // S-007-followup-fix(2026-05-24 max-recall P0):多账户场景下显式带
      // activeAccountId,让 dispatcher 按账户精确路由 _account_execs;
      // 空 / "default" 仍不发,后端走全局兜底(单账户兼容).
      const body: Record<string, unknown> = { order_id: orderId }
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      const res = await fetch(apiUrl('/api/commands/cancel_order'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      if (res.status === 503) {
        toast.error('Engine 暂不可用，无法撤单')
        return
      }
      if (!res.ok) {
        let detail = '撤单失败'
        // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
        try { const j = await res.json(); detail = detailText(j?.detail, detail) } catch { devNoop('OrdersView:jsonParse') }
        toast.error(detail)
        return
      }
      toast.success(`已发送撤单命令: ${orderId.slice(-8)}`)
    } catch {
      toast.error('网络错误，无法撤单')
    } finally {
      setCancelLoading((prev) => { const next = new Set(prev); next.delete(orderId); return next })
    }
  }

  async function handleBatchCancel() {
    // F-038 (2026-08-16)：提交前重滤 ACTIVE —— 选中后已成交/已撤的订单不再发撤单请求。
    // 用 getState() 读最新 orders（WS 推送可能在选中后更新状态, 组件闭包值已过期）。
    const activeIds = new Set(
      useAppStore.getState().orders
        .filter((o: OrderEventData) => ACTIVE_STATUSES.has(o.status))
        .map((o: OrderEventData) => o.order_id),
    )
    const orderIds = Array.from(selectedOrders).filter(
      (id): id is string => !!id && id.trim().length > 0 && activeIds.has(id),
    )
    const skipped = selectedOrders.size - orderIds.length
    if (skipped > 0) toast.info(`已跳过 ${skipped} 笔非活跃委托`)
    if (orderIds.length === 0) return
    // R58:P0 批量资金操作,统一走 useConfirm destructive,与 BasketView 批量路径对齐
    const ok = await confirmDialog({
      title: '确认批量撤单',
      message: `确认批量撤单 ${orderIds.length} 笔？此操作不可撤销。`,
      confirmLabel: '确认批量撤单',
      variant: 'destructive',
    })
    if (!ok) return
    setBatchCancelling(true)
    let allSucceeded = true
    let totalCancelled = 0
    let totalFailed = 0
    try {
      // F-031 (2026-08-16)：后端单次上限 100 笔（api.py order_ids > 100 → 400）—— 分片顺序提交
      const BATCH_MAX = 100
      for (let i = 0; i < orderIds.length; i += BATCH_MAX) {
        const chunk = orderIds.slice(i, i + BATCH_MAX)
        // S-007-followup-fix:同 handleCancelOrder,顶层 account_id 透传给每笔.
        const body: Record<string, unknown> = { order_ids: chunk }
        if (activeAccountId && activeAccountId !== 'default') {
          body.account_id = activeAccountId
        }
        const res = await fetch(apiUrl('/api/commands/batch_cancel'), {
          credentials: 'include',
          method: 'POST',
          headers: await authHeaders(true),
          body: JSON.stringify(body),
        })
        if (await handleAuthError(res)) { allSucceeded = false; return }
        if (res.status === 503) {
          // XFU-116 (2026-08-19): 分片提交中途 503 —— 前序 chunk 已实际撤销，
          // 文案不得声称「未执行」，须如实报告已完成片数
          toast.error(`Engine 暂不可用：前 ${Math.floor(i / BATCH_MAX)} 批（${totalCancelled} 笔）已撤，剩余未执行`)
          allSucceeded = false
          return
        }
        if (!res.ok) {
          toast.error(`批量撤单失败: ${res.status}`)
          allSucceeded = false
          return
        }
        const data = await res.json()
        totalCancelled += data.cancelled ?? 0
        totalFailed += data.failed ?? 0
      }
    } catch (e) {
      toast.error(`批量撤单异常: ${e instanceof Error ? e.message : String(e)}`)
      allSucceeded = false
    } finally {
      // F-040 (2026-08-16)：失败时保留选中集供重试, 仅完全成功才清空
      if (allSucceeded && totalFailed === 0) {
        setSelectedOrders(new Set())
      }
      setBatchCancelling(false)
    }
    if (allSucceeded) {
      if (totalFailed > 0) {
        toast.warning(`批量撤单完成: ${totalCancelled} 成功, ${totalFailed} 失败`)
      } else {
        toast.success(`批量撤单完成: ${totalCancelled} 成功`)
      }
    }
  }

  return (
    <div className="flex h-full flex-col bg-background" data-testid="orders-view">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <span className="text-xs font-semibold">委托 ({accountFilteredOrders.length})</span>
        <span className="font-mono text-[10px] text-muted-foreground">
          活跃 {activeCount}
        </span>
        {selectedOrders.size > 0 && (
          <span className="font-mono text-[10px] text-primary">
            已选 {selectedOrders.size}
          </span>
        )}
        {selectedOrders.size > 0 && (
          <Button
            size="sm"
            variant="destructive"
            className="h-5 px-2 text-[9px]"
            disabled={batchCancelling}
            onClick={handleBatchCancel}
          >
            {batchCancelling ? '撤单中…' : `批量撤单 (${selectedOrders.size})`}
          </Button>
        )}
        {selectedOrders.size > 0 && (
          <Button
            size="sm"
            variant="ghost"
            className="h-5 px-2 text-[9px]"
            onClick={() => setSelectedOrders(new Set())}
          >
            取消选择
          </Button>
        )}
        <div className="flex gap-1 text-[11px]">
          {FILTERS.map((f) => (
            <button
              key={f.id}
              type="button"
              onClick={() => setFilter(f.id)}
              aria-pressed={filter === f.id}
              disabled={batchCancelling}
              className={cn(
                'rounded px-2 py-0.5',
                filter === f.id ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
                batchCancelling && 'cursor-not-allowed opacity-50',
              )}
            >
              {f.label}
            </button>
          ))}
        </div>
        <div className="flex gap-0.5 text-[10px]">
          {(['all', 'BUY', 'SELL'] as const).map((s) => (
            <button
              key={s}
              type="button"
              onClick={() => setSideFilter(s)}
              aria-pressed={sideFilter === s}
              disabled={batchCancelling}
              className={cn(
                'rounded px-1.5 py-0.5',
                sideFilter === s ? 'bg-muted text-foreground' : 'text-muted-foreground hover:bg-muted',
                batchCancelling && 'cursor-not-allowed opacity-50',
              )}
            >
              {s === 'all' ? '全部方向' : s === 'BUY' ? '买入' : '卖出'}
            </button>
          ))}
        </div>
        <div className="flex gap-0.5 text-[10px]">
          {['all', 'LIMIT', 'MARKET', 'STOP_LOSS', 'STOP_PROFIT'].map((t) => (
            <button
              key={t}
              type="button"
              onClick={() => setOrderTypeFilter(t)}
              aria-pressed={orderTypeFilter === t}
              disabled={batchCancelling}
              className={cn(
                'rounded px-1.5 py-0.5',
                orderTypeFilter === t ? 'bg-muted text-foreground' : 'text-muted-foreground hover:bg-muted',
                batchCancelling && 'cursor-not-allowed opacity-50',
              )}
            >
              {t === 'all' ? '全部类型' : t === 'LIMIT' ? '限价' : t === 'MARKET' ? '市价' : t === 'STOP_LOSS' ? '止损' : '止盈'}
            </button>
          ))}
        </div>
        <div className="flex gap-0.5 text-[10px]">
          {(['all', '1h', '4h', '1d'] as const).map((t) => (
            <button
              key={t}
              type="button"
              onClick={() => setTimeRange(t)}
              aria-pressed={timeRange === t}
              disabled={batchCancelling}
              className={cn(
                'rounded px-1.5 py-0.5',
                timeRange === t ? 'bg-muted text-foreground' : 'text-muted-foreground hover:bg-muted',
              )}
            >
              {t === 'all' ? '全部时间' : t === '1h' ? '1小时' : t === '4h' ? '4小时' : '今日'}
            </button>
          ))}
        </div>
        <div className="relative ml-auto">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="搜索订单号/代码/策略"
            className="h-7 w-48 pl-7 text-xs"
          />
        </div>
        {/* [Phase 3 PR-D] 嵌入 AskAI — 自动把选中订单/筛选条件推到 Copilot 上下文 */}
                <Button
          size="sm"
          variant="outline"
          className="h-6 px-2 text-[10px]"
          disabled={exporting}
          onClick={() => {
            setExporting(true)
            try {
              // F-039 (2026-08-16)：导出所见 —— 与行区 filtered 同口径（含账户/筛选），
              // 旧实现导出全量 orders 与屏幕所见不一致
              const rows = filtered.map((o) => ({
                时间: nsToDate(o.timestamp_ns)?.toISOString() ?? '',
                订单号: o.order_id,
                代码: o.instrument_id,
                方向: o.side,
                数量: o.quantity,
                已成: o.filled_quantity,
                均价: o.avg_fill_price,
                状态: o.status,
                策略: o.strategy_id,
              }))
              exportToCSV(rows, `orders-${cstDateKey(Date.now())}.csv`)
            } finally {
              // 300ms 仍只为让「导出中…」可见; 句柄入 ref, 卸载由上面的 cleanup 清掉。
              if (exportResetTimerRef.current !== null) clearTimeout(exportResetTimerRef.current)
              exportResetTimerRef.current = setTimeout(() => {
                exportResetTimerRef.current = null
                setExporting(false)
              }, 300)
            }
          }}
        >
          {exporting ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Download className="mr-1 h-3 w-3" />}
          {exporting ? '导出中…' : '导出'}
        </Button>
        <ColumnPickerButton
          labels={ORDER_COL_LABELS}
          hidden={hidden}
          onToggle={toggleHidden}
          onShowAll={showAll}
          lockedIndices={ORDER_COL_LOCKED}
        />
      </div>
      <div
        className={cn('grid gap-2 border-b bg-muted px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: gridCols }}
      >
        <span />
        <span />
        <span className="relative">时间<ColumnResizer onMouseDown={startResize(2)} label="时间" /></span>
        <span className="relative">订单号<ColumnResizer onMouseDown={startResize(3)} label="订单号" /></span>
        <span className="relative">名称<ColumnResizer onMouseDown={startResize(4)} label="名称" /></span>
        <span className="relative">方向<ColumnResizer onMouseDown={startResize(5)} label="方向" /></span>
        <span className="relative text-right">数量<ColumnResizer onMouseDown={startResize(6)} label="数量" /></span>
        <span className="relative text-right">已成<ColumnResizer onMouseDown={startResize(7)} label="已成" /></span>
        <span className="relative text-right">均价<ColumnResizer onMouseDown={startResize(8)} label="均价" /></span>
        <span className="relative">状态<ColumnResizer onMouseDown={startResize(9)} label="状态" /></span>
        <span className="relative truncate">策略<ColumnResizer onMouseDown={startResize(10)} label="策略" /></span>
        <span className="text-right">操作</span>
      </div>
      <div ref={parentRef} className="relative flex-1 overflow-auto">
        {filtered.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            {orders.length === 0 ? '暂无委托' : '此筛选下无记录'}
          </div>
        ) : (
          <div
            style={{
              height: `${virtualizer.getTotalSize()}px`,
              width: '100%',
              position: 'relative',
            }}
          >
            {virtualizer.getVirtualItems().map((virtualRow) => {
              const o = filtered[virtualRow.index]
              const ts = nsToDate(o.timestamp_ns)
              const isActive = ACTIVE_STATUSES.has(o.status)
              const fillPct = o.quantity > 0 ? Math.min((o.filled_quantity / o.quantity) * 100, 100) : 0
              const isExpanded = expandedOrders.has(o.order_id)
              const isRowSelected = selectedInst === o.instrument_id
              // 与 PositionsView 一致的红涨绿跌热力：仅对有成交且当前有 quote 的订单染色
              // 顺便算出潜在 PnL 数字 + 百分比，下方 cell 直接显示
              let orderHeatBg: string | undefined
              let potentialPnl: number | null = null
              let potentialPnlPct: number | null = null
              if (
                heatmapMaxOrderPnl > 0 &&
                o.filled_quantity > 0 &&
                o.avg_fill_price != null &&
                Number.isFinite(o.avg_fill_price) &&
                o.avg_fill_price > 0
              ) {
                const q = quotes.get(o.instrument_id)
                if (q?.last_price != null && Number.isFinite(q.last_price)) {
                  const sign = o.side === 'BUY' ? 1 : -1
                  potentialPnl = (q.last_price - o.avg_fill_price) * o.filled_quantity * sign
                  potentialPnlPct = ((q.last_price - o.avg_fill_price) / o.avg_fill_price) * 100 * sign
                  if (!isRowSelected) {
                    const intensity = Math.min(Math.abs(potentialPnl) / heatmapMaxOrderPnl, 1)
                    if (intensity > 0) {
                      orderHeatBg = potentialPnl > 0
                        ? `rgba(226, 76, 75, ${intensity * 0.22})`
                        : `rgba(16, 185, 122, ${intensity * 0.22})`
                    }
                  }
                }
              }
              return (
                <RowFlash
                  key={o.order_id}
                  changeKey={o.filled_quantity}
                  side={o.side === 'BUY' ? 'up' : 'down'}
                >{(flashCls) => (
                <div
                  data-index={virtualRow.index}
                  ref={virtualizer.measureElement}
                  style={{
                    position: 'absolute',
                    top: 0,
                    left: 0,
                    width: '100%',
                    transform: `translateY(${virtualRow.start}px)`,
                  }}
                >
                  <div
                    tabIndex={0}
                    data-selected={isRowSelected}
                    onClick={() => setSelectedInstrument(o.instrument_id)}
                    onKeyDown={(e) => {
                      // F-037 (2026-08-16)：Space 仅当焦点在行本身时选中标的 —— 复选框聚焦时
                      // 按 Space 应正常勾选（批量撤单键盘可达性），不得被行级选中行为吞掉
                      if (e.target !== e.currentTarget) return
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault()
                        setSelectedInstrument(o.instrument_id)
                      }
                    }}
                    className={cn(
                      'grid cursor-pointer items-center gap-2 border-b border-border/50 px-3 tabular-nums hover:bg-muted/50',
                      rowPaddingClass,
                      isRowSelected && 'bg-primary/10 ring-1 ring-inset ring-primary/40',
                      flashCls,
                    )}
                    style={{ gridTemplateColumns: gridCols, backgroundColor: orderHeatBg }}
                  >
                    <button
                      onClick={(e) => {
                        e.stopPropagation()
                        setExpandedOrders((prev) => {
                          const next = new Set(prev)
                          if (next.has(o.order_id)) next.delete(o.order_id)
                          else next.add(o.order_id)
                          return next
                        })
                      }}
                      aria-expanded={isExpanded}
                      aria-label={isExpanded ? '折叠订单详情' : '展开订单详情'}
                      className="flex h-5 w-5 items-center justify-center text-muted-foreground hover:text-foreground"
                    >
                      {isExpanded ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />}
                    </button>
                    {isActive ? (
                      <input
                        type="checkbox"
                        checked={selectedOrders.has(o.order_id)}
                        aria-label={`选择订单 ${o.order_id}`}
                        onClick={(e) => e.stopPropagation()}
                        onChange={(e) => {
                          setSelectedOrders((prev) => {
                            const next = new Set(prev)
                            if (e.target.checked) next.add(o.order_id)
                            else next.delete(o.order_id)
                            return next
                          })
                        }}
                        className="h-3 w-3 cursor-pointer accent-primary"
                      />
                    ) : (
                      <span />
                    )}
                    <span
                      className="font-mono text-[10px] text-muted-foreground"
                      title={ts ? ts.toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : ''}
                    >
                      {ts ? ts.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : '—'}
                      {ts && (
                        <span className="ml-1 text-[9px] opacity-60">{fmtRelativeTime(ts, nowMs)}</span>
                      )}
                    </span>
                    <span className="truncate font-mono text-[10px] text-muted-foreground group" title={o.order_id}>
                      <button
                        type="button"
                        className="inline-flex items-center gap-0.5 hover:text-foreground"
                        aria-label={`复制订单号 ${o.order_id}`}
                        onClick={(e) => {
                          e.stopPropagation()
                          navigator.clipboard.writeText(o.order_id)
                            .then(() => toast.success('已复制订单号'))
                            .catch(() => toast.error('复制失败'))
                        }}
                      >
                        {o.order_id.slice(-8)}
                        <Copy className="h-2.5 w-2.5 opacity-0 group-hover:opacity-100" />
                      </button>
                    </span>
                    <span className="truncate text-[11px]">
                      <span className="text-muted-foreground">{o.instrument_id}</span>
                      <span className="ml-1">{getInstrumentName(o.instrument_id)}</span>
                    </span>
                    <span className={cn('inline-flex items-center gap-0.5 text-[11px]', o.side === 'BUY' ? 'text-up' : 'text-down')}>
                      {o.side === 'BUY'
                        ? <ArrowUp className="h-3 w-3 shrink-0" aria-hidden="true" />
                        : <ArrowDown className="h-3 w-3 shrink-0" aria-hidden="true" />}
                      {getSideLabel(o.side)}
                    </span>
                    <span className="text-right font-mono text-[11px]">{fmt(o.quantity, 0)}</span>
                    {/* R40-02：原结构 <span><div>...</div></span> 是非法 HTML（block 元素不能嵌入 inline phrasing 容器），
                        React 在 hydration 期发出警告，且浏览器自动闭合 <span> 会破坏 grid cell 对齐。
                        改用 <div> 作为外层 grid cell，内部 inline-flex 维持原视觉布局。 */}
                    <div className="flex items-center justify-end gap-1 text-right font-mono text-[11px]">
                      {fmt(o.filled_quantity, 0)}
                      {/* fillPct mini bar：所有有数量的订单都显示，0% 是灰色空条，100% 是满格绿 */}
                      {o.quantity > 0 && (
                        <div className="h-1.5 w-8 overflow-hidden rounded-full bg-muted" title={`已成交 ${fillPct.toFixed(1)}%`}>
                          <div
                            className={cn('h-full rounded-full', fillPct >= 100 ? 'bg-up' : fillPct >= 50 ? 'bg-amber-500' : fillPct > 0 ? 'bg-primary/50' : '')}
                            style={{ width: `${fillPct}%` }}
                          />
                        </div>
                      )}
                      {isActive && o.quantity > 0 && (
                        <span className="text-[9px] text-muted-foreground">({fillPct.toFixed(0)}%)</span>
                      )}
                    </div>
                    <span
                      className="text-right font-mono text-[11px]"
                      title={
                        potentialPnl != null
                          ? `潜在浮盈 ${potentialPnl >= 0 ? '+' : ''}${potentialPnl.toFixed(2)}（成交均价 vs 当前价×已成数量×方向）`
                          : undefined
                      }
                    >
                      {fmt(o.avg_fill_price)}
                      {potentialPnlPct != null && (
                        <span className={cn(
                          'ml-1 text-[9px] tabular-nums',
                          potentialPnlPct > 0 ? 'text-up' : potentialPnlPct < 0 ? 'text-down' : 'text-muted-foreground',
                        )}>
                          {potentialPnlPct >= 0 ? '+' : ''}{potentialPnlPct.toFixed(2)}%
                        </span>
                      )}
                    </span>
                    {/* XFU-113 (2026-08-19): CANCELED 但有成交 = 部成撤细分（variant/label
                        与 StatusBadge.helpers 的 CANCELED_PARTIAL 对齐，JournalView 同款） */}
                    <StatusBadge
                      status={o.status === 'CANCELED' && o.filled_quantity > 0 ? 'CANCELED_PARTIAL' : o.status}
                      label={
                        o.status === 'CANCELED' && o.filled_quantity > 0
                          ? '部成撤'
                          : statusLabel(o.status)
                      }
                    />
                    <span className="truncate font-mono text-[10px] text-muted-foreground">{o.strategy_id}</span>
                    <span className="flex justify-end gap-0.5">
                      {isActive ? (
                        <>
                          <Button
                            size="sm"
                            variant="ghost"
                            className="h-5 w-5 p-0 text-primary hover:bg-primary/10"
                            onClick={(e) => { e.stopPropagation(); setModifyTarget(o) }}
                            title="改单"
                            aria-label={`改单 ${o.order_id}`}
                          >
                            <Pencil className="h-3 w-3" />
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            className="h-5 w-5 p-0 text-destructive hover:bg-destructive/10 hover:text-destructive"
                            disabled={cancelLoading.has(o.order_id)}
                            onClick={(e) => { e.stopPropagation(); handleCancelOrder(o.order_id) }}
                            title="撤单"
                            aria-label={`撤单 ${o.order_id}`}
                          >
                            <X className="h-3 w-3" />
                          </Button>
                        </>
                      ) : (
                        <span
                          className="truncate text-[9px] text-muted-foreground"
                          title={o.rejection_reason || undefined}
                        >
                          {o.rejection_reason ? `${o.rejection_reason.slice(0, 6)}…` : ''}
                        </span>
                      )}
                    </span>
                  </div>
                  {isExpanded && (
                    <div className="grid grid-cols-2 gap-x-6 gap-y-1 border-b border-border/50 bg-muted/30 px-8 py-2 text-[11px]">
                      <div>
                        <span className="text-muted-foreground">订单类型：</span>
                        <span className="font-mono">{o.order_type}</span>
                      </div>
                      <div>
                        <span className="text-muted-foreground">成交进度：</span>
                        <span className="font-mono">{o.filled_quantity}/{o.quantity} ({fillPct.toFixed(0)}%)</span>
                        <div className="mt-0.5 h-1 overflow-hidden rounded-full bg-muted">
                          <div
                            className={cn('h-full rounded-full', fillPct >= 100 ? 'bg-up' : 'bg-amber-500')}
                            style={{ width: `${Math.min(fillPct, 100)}%` }}
                          />
                        </div>
                      </div>
                      {o.commission != null && Number.isFinite(o.commission) && o.commission > 0 && (
                        <div>
                          <span className="text-muted-foreground">手续费：</span>
                          <span className="font-mono">{o.commission.toFixed(2)}</span>
                        </div>
                      )}
                      {o.slippage != null && Number.isFinite(o.slippage) && o.slippage !== 0 && (
                        <div>
                          <span className="text-muted-foreground">滑点：</span>
                          <span className={cn('font-mono', o.slippage > 0 ? 'text-down' : 'text-up')}>{o.slippage.toFixed(4)}</span>
                        </div>
                      )}
                      {o.rejection_reason && (
                        <div className="col-span-2">
                          <span className="text-muted-foreground">拒单原因：</span>
                          <span className="font-mono text-destructive">{o.rejection_reason}</span>
                        </div>
                      )}
                    </div>
                  )}
                </div>
                )}</RowFlash>
              )
            })}
          </div>
        )}
      </div>
      <ModifyOrderDialog open={!!modifyTarget} order={modifyTarget} onClose={() => setModifyTarget(null)} />
      <OrdersConfirmDialog />
    </div>
  )
}
