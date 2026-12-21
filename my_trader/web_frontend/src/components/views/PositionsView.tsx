import { cstDateKey } from '@/lib/format'
import { useMemo, useState, useRef, useCallback, useEffect } from 'react'
import { X, RefreshCw, Download, Wallet, Search, Loader2, TriangleAlert } from 'lucide-react'
import { useVirtualizer } from '@tanstack/react-virtual'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { Dialog, DialogFooter } from '@/components/ui/dialog'
import { useAppStore } from '@/stores/app'
import { resolveDashboardCache } from '@/lib/dashboardCache'
import { fmt,fmtAmt, fmtPnl, getInstrumentName, getSideLabel, decimalsFromTickSize } from '@/lib/format'
import { authHeaders, apiUrl, handleAuthError, detailText } from '@/lib/auth'
import { cn, devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { exportToCSV } from '@/lib/export'
import { EmptyState } from '@/components/ui/empty-state'
import { useResizableColumns } from '@/lib/useResizableColumns'
import { ColumnResizer, ColumnPickerButton } from '@/lib/resizable-columns'
import { useFlashOnChange } from '@/lib/use-flash-on-change'
import { useRowFlash } from '@/lib/use-row-flash'
import { useRowDensity } from '@/contexts/row-density.hooks'
import { Sparkline } from '@/components/common/Sparkline'
import type { PositionData } from '@/types'
import { useDebounce } from '@/hooks/useDebounce'
import { EbbComparePanel } from '@/components/views/EbbComparePanel'
import { ThermoIntraPanel } from '@/components/views/ThermoIntraPanel'
import { EbbMinuteLoopPanel } from '@/components/views/EbbMinuteLoopPanel'
import { MarketStatePanel } from '@/components/views/MarketStatePanel'
import { NtSimAccountsPanel } from '@/components/views/NtSimAccountsPanel'

// 代码 / 名称 / 方向 / 数量 / 成本价 / 现价 / 浮动盈亏 / 已实现 / 保证金 / 占组合 / 当日 / 今仓 / 昨仓 / 操作
// v3：v2 → v3 升级版本号让旧 12 列宽度配置失效，强制用新 14 列默认值（加今仓/昨仓）
const POSITIONS_COL_WIDTHS_KEY = 'hx-positions-col-widths-v3'
const DEFAULT_POSITIONS_COL_WIDTHS: readonly number[] = [100, 200, 60, 90, 90, 100, 120, 100, 90, 100, 80, 70, 70, 100]

// R11-B-9 补充裁决（2026-09-24）：全平二次确认的**输入确认词**。
// 与入口文案「全平」一致（裁决原文 §七；用户可另行改判）。
export const CLOSE_ALL_CONFIRM_WORD = '全平'
const POSITIONS_COL_LABELS: readonly string[] = [
  '代码', '名称', '方向', '数量', '成本价', '现价', '浮动盈亏', '已实现', '保证金', '占组合', '当日', '今仓', '昨仓', '操作',
]
const POSITIONS_COL_LOCKED = new Set<number>([0, 13])
// 持仓集中度警示：前 10 持仓占组合 >= 此阈值时显示 banner
const CONCENTRATION_WARNING_PCT = 60
// 平仓数量快捷比例（%）：点击直接回填，100% = 当前持仓全量。
// 2026-12-09 现场：行内「平仓」此前固定全量，无法部分止盈/减仓 —— 补自由输入 + 比例直选。
const CLOSE_QTY_PRESETS: readonly number[] = [25, 50, 75, 100]

// ── R11-B-4（2026-09-23）公司行为可见化 ────────────────────────────────
// 引擎侧的对账链（`DailyTradeJournal.record_corporate_action`）一直在记事件，但
// web/前端零消费 —— 除权当日持仓数量突变、成本价被改写，客户在持仓页看不到任何
// 解释。此处按标的挂事件角标 + 明细抽屉。
/** 公司行为事件（字段与 `my_trader_pkg/reconciliation/eod_reconciliation.py` 落库 payload 同形）。 */
export interface CorporateActionEvent {
  event_id: string
  account_id?: string
  instrument_id: string
  action_type: string
  event_date: string
  quantity_before?: number
  quantity_after?: number
  quantity_delta?: number
  cash_impact?: number
  /** 是否已施加到本地账本；`false` = 「已记录未应用」（账务缺口，需人工核对补账） */
  applied?: boolean
  recorded_at?: number
}

/** action_type → 客户可读名（与引擎侧 `_CORPORATE_ACTION_LABELS` 同口径）。 */
const CORPORATE_ACTION_LABELS: Record<string, string> = {
  split: '送转/拆股',
  dividend: '现金分红',
  rights: '配股',
  convert: '转股',
}

/** 公司行为角标文案：单事件显示类型，多事件显示「N 项」。 */
// eslint-disable-next-line react-refresh/only-export-components -- 测试需要复用纯格式化函数。
export function corporateActionBadgeLabel(events: readonly CorporateActionEvent[]): string {
  if (events.length === 0) return ''
  if (events.length === 1) {
    const a = events[0]!.action_type
    return CORPORATE_ACTION_LABELS[a] ?? a
  }
  return `${events.length} 项公司行为`
}

// 行数据装配（纯函数，供过滤后表格行与账户/方向口径合计行共用）
function buildRows(
  list: PositionData[],
  quotes: ReadonlyMap<string, { last_price: number | null }>,
) {
  return list
    .map((p) => {
      const q = quotes.get(p.instrument_id)
      const hasLastPrice = q?.last_price != null && Number.isFinite(q.last_price) && q.last_price > 0
      const hasAvgPrice = p.avg_entry_price != null && Number.isFinite(p.avg_entry_price) && p.avg_entry_price > 0
      const last = hasLastPrice ? q!.last_price : hasAvgPrice ? p.avg_entry_price : null
      const cost = (p.quantity || 0) * (p.avg_entry_price || 0)
      const market = last != null ? (p.quantity || 0) * last : 0
      const upnl = p.unrealized_pnl ?? 0
      const pnlPct = cost > 0 && Number.isFinite(cost) && Number.isFinite(upnl) ? (upnl / cost) * 100 : 0
      return { p, last, cost, market, pnlPct }
    })
    .sort((a, b) => (b.p.unrealized_pnl ?? 0) - (a.p.unrealized_pnl ?? 0))
}

export function PositionsView({ onOpenMarketState }: { onOpenMarketState?: () => void } = {}) {
  const livePositions = useAppStore((s) => s.positions)
  const dashboard = useAppStore((s) => s.dashboard)
  // 2026-12-04：交易执行客户端未接入时实时持仓恒空，持仓页长期空白。仪表盘已带着
  // 后端 last-known-good 缓存持仓（stale=true + as_of），这里按只读「最近一次已知持仓」
  // 展示：不写回全局持仓仓库（下单面板等不会误用旧持仓），行级平仓/反手与全平禁用。
  const { asOfLabel: cacheAsOfLabel, cachedPositions } = useMemo(
    () => resolveDashboardCache(dashboard, livePositions),
    [dashboard, livePositions],
  )
  const showingCache = cachedPositions.length > 0
  const positions = showingCache ? cachedPositions : livePositions
  const traderDetached = dashboard?.trader_attached === false
  const quotes = useAppStore((s) => s.quotes)
  const quoteHistory = useAppStore((s) => s.quoteHistory)
  const activeAccountId = useAppStore((s) => s.activeAccountId)
  // XFU-128: 拉取失败标志 —— 空态区分加载失败与真空仓
  const positionsLoadFailed = useAppStore((s) => s.positionsLoadFailed)
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const showPaperSimPanels = tradeChannel === 'paper'
  const [actionLoading, setActionLoading] = useState<Set<string>>(new Set())

  const [confirmClose, setConfirmClose] = useState<PositionData | null>(null)
  // 平仓数量（受控字符串，允许输入中间态）；打开弹窗时默认回填当前持仓全量。
  const [closeQtyText, setCloseQtyText] = useState('')
  const [confirmReverse, setConfirmReverse] = useState<PositionData | null>(null)
  // ── R11-B-9（2026-09-23）持仓页「全平」入口 ──────────────────────────────
  // 缺口：急停 / 全平原只在侧边栏 + 对话框，而**最需要它的持仓页**没有直达入口
  // （行情崩跌时多点两步延误处置）。本卡的工程侧在持仓页头部加「全平」，复用既有
  // 通道 POST /api/commands/emergency_close_all（**不自造下单路径**），并做二次确认
  // 与失败可见反馈。行级「平仓」（close_position → 对手价平该标的）已存在于本文件
  // —— 两者语义区分：行级 = 一个标的；本按钮 = 当前账户全部持仓。
  //
  // R11-B-9 补充裁决（2026-09-24）：二次确认**升级为输入确认词**（确认词 = 「全平」）。
  // 未输入或输错 ⇒ 确认按钮**保持禁用**且**不得**发起任何请求；取消路径与「失败就地
  // 可见、不静默关窗」不变。裁决原文见 `.trae/rules/r11_gap_rulings.md` §七。
  const [confirmCloseAll, setConfirmCloseAll] = useState(false)
  // 输入确认词（受控）。**规范化**：去首尾空白 —— 用户误带空格不应被判错，
  // 但也不放宽到「包含即可」，避免把危险动作的确认门槛做虚。
  const [closeAllConfirmText, setCloseAllConfirmText] = useState('')
  const [closeAllLoading, setCloseAllLoading] = useState(false)
  const [closeAllError, setCloseAllError] = useState<string | null>(null)
  const [sideFilter, setSideFilter] = useState<string>('all')
  const [query, setQuery] = useState('')
  const debouncedQuery = useDebounce(query, 300)
  const [exporting, setExporting] = useState(false)
  // R11-B-4：标的 → 公司行为事件（近 30 日）。查询不可用时保持空表，
  // 由 `corporateActionsError` 承载降级原因（不把「查不到」伪装成「没事件」）。
  const [corporateActions, setCorporateActions] = useState<ReadonlyMap<string, CorporateActionEvent[]>>(
    () => new Map(),
  )
  const [corporateActionsError, setCorporateActionsError] = useState<string | null>(null)
  const [eventDrawerInstrument, setEventDrawerInstrument] = useState<string | null>(null)

  // R11-B-4：挂载时拉一次公司行为事件。低频数据（除权除息按日发生），无需跟随
  // 行情节奏轮询；用户重开视图即刷新。
  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const res = await fetch(apiUrl('/api/corporate-actions?days=30'), {
          credentials: 'include',
          headers: await authHeaders(false),
        })
        if (await handleAuthError(res)) return
        const body = await res.json().catch(() => null)
        if (cancelled || !body) return
        if (body.success === false) {
          setCorporateActions(new Map())
          setCorporateActionsError(String(body.error || '公司行为查询失败'))
          return
        }
        const next = new Map<string, CorporateActionEvent[]>()
        for (const ev of (body.events ?? []) as CorporateActionEvent[]) {
          const key = String(ev.instrument_id || '')
          if (!key) continue
          const list = next.get(key)
          if (list) list.push(ev)
          else next.set(key, [ev])
        }
        setCorporateActions(next)
        setCorporateActionsError(null)
      } catch {
        if (!cancelled) {
          setCorporateActions(new Map())
          setCorporateActionsError('网络错误，公司行为事件不可用')
        }
      }
    })()
    return () => {
      cancelled = true
    }
  }, [])

  const { gridTemplate: gridCols, startResize, hidden, toggleHidden, showAll } = useResizableColumns(
    POSITIONS_COL_WIDTHS_KEY,
    DEFAULT_POSITIONS_COL_WIDTHS,
  )
  const { headerPaddingClass } = useRowDensity()

  // 账户/方向过滤（不含搜索词）—— 头部合计（总市值/总盈亏/保证金/敞口/集中度）的口径基准，
  // 与表格行（含搜索词过滤）分离：搜索时头部数字不再随关键词缩水。
  const scopePositions = useMemo(() => {
    let result = positions
    if (activeAccountId && activeAccountId !== 'default') {
      result = result.filter((p) => (p.account_id || 'default') === activeAccountId)
    }
    if (sideFilter !== 'all') {
      if (sideFilter === 'LONG') result = result.filter((p) => p.side === 'LONG' || p.side === 'BUY_LONG')
      else result = result.filter((p) => p.side === 'SHORT' || p.side === 'SELL_SHORT')
    }
    return result
  }, [positions, sideFilter, activeAccountId])

  const filteredPositions = useMemo(() => {
    const q = debouncedQuery.trim().toLowerCase()
    if (!q) return scopePositions
    // P3 修复：搜索同时匹配代码与名称（修复前只匹配 instrument_id）
    return scopePositions.filter(
      (p) =>
        p.instrument_id.toLowerCase().includes(q) ||
        getInstrumentName(p.instrument_id).toLowerCase().includes(q),
    )
  }, [scopePositions, debouncedQuery])

  const rows = useMemo(() => buildRows(filteredPositions, quotes), [filteredPositions, quotes])
  // P3 修复：头部合计与敞口/集中度统一用 scopeRows（账户+方向过滤，不含搜索词）。
  // 修复前总盈亏/保证金按未过滤 positions、总市值按搜索过滤 rows —— 过滤/搜索时
  // 同一行信息自相矛盾（如切换账户后总盈亏仍含全部账户）。
  const scopeRows = useMemo(() => buildRows(scopePositions, quotes), [scopePositions, quotes])

  const totalPnl = useMemo(() => scopePositions.reduce((s, p) => s + (p.unrealized_pnl || 0) + (p.realized_pnl || 0), 0), [scopePositions])
  const totalMarket = useMemo(() => scopeRows.reduce((s, r) => s + r.market, 0), [scopeRows])
  const totalMargin = useMemo(() => scopePositions.reduce((s, p) => s + (p.margin_used || 0), 0), [scopePositions])
  const totalCost = useMemo(() => scopeRows.reduce((s, r) => s + r.cost, 0), [scopeRows])
  const longExposure = useMemo(
    () => scopeRows.filter((r) => r.p.side === 'LONG' || r.p.side === 'BUY_LONG').reduce((s, r) => s + r.market, 0),
    [scopeRows],
  )
  const shortExposure = useMemo(
    () => scopeRows.filter((r) => r.p.side === 'SHORT' || r.p.side === 'SELL_SHORT').reduce((s, r) => s + r.market, 0),
    [scopeRows],
  )
  // BUG-P1 修复：杠杆场景下 longExposure 可能 > totalMarket，原公式把多头 cap 到 100% 导致空头宽度塌缩为 0。
  // 按 (long+short) 占比等比缩放，保证多头/空头都可见；真实杠杆率通过下方文字标签传达。
  const exposureScale = useMemo(() => {
    const grossPct = totalMarket > 0 ? ((longExposure + shortExposure) / totalMarket) * 100 : 0
    return grossPct > 100 ? 100 / grossPct : 1
  }, [longExposure, shortExposure, totalMarket])
  // 缩放后的进度条占比（longPctScaled + shortPctScaled <= 100，空头在多头右侧并排显示）
  const longPctScaled = totalMarket > 0 ? Math.min((longExposure / totalMarket) * 100 * exposureScale, 100) : 0
  const shortPctScaled = totalMarket > 0 ? Math.min((shortExposure / totalMarket) * 100 * exposureScale, 100 - longPctScaled) : 0
  const concentrationData = useMemo(() => {
    if (totalMarket <= 0) return []
    return scopeRows
      .map((r) => ({ name: r.p.instrument_id, side: r.p.side, market: r.market, pct: (r.market / totalMarket) * 100 }))
      .sort((a, b) => b.pct - a.pct)
      .slice(0, 10)
  }, [scopeRows, totalMarket])

  // 前 10 持仓集中度合计：> CONCENTRATION_WARNING_PCT 时触发顶部警示 banner
  const top10ConcentrationPct = useMemo(
    () => concentrationData.reduce((s, c) => s + c.pct, 0),
    [concentrationData],
  )

  const heatmapMaxPnl = useMemo(
    () => scopePositions.reduce((m, x) => Math.max(m, Math.abs(x.unrealized_pnl || 0)), 1),
    [scopePositions],
  )

  /** 打开行内平仓确认：数量默认当前持仓全量，用户可改或点 25/50/75/100%。 */
  function openCloseDialog(p: PositionData) {
    setConfirmClose(p)
    setCloseQtyText(String(Math.max(0, Math.trunc(p.quantity))))
  }

  /** 比例直选：按当前持仓折算并夹取到 [1, 持仓]；100% 恒为全量。 */
  function applyClosePct(pct: number) {
    const maxQty = Math.max(0, Math.trunc(confirmClose?.quantity ?? 0))
    if (maxQty <= 0) return
    const raw = Math.floor((maxQty * pct) / 100)
    const qty = pct >= 100 ? maxQty : Math.min(maxQty, Math.max(1, raw))
    setCloseQtyText(String(qty))
  }

  async function handleClosePosition(p: PositionData, quantity: number) {
    // 双保险：UI 禁用之外再挡一次非法数量，防 DOM 被绕过。
    if (!Number.isInteger(quantity) || quantity <= 0 || quantity > Math.trunc(p.quantity)) return
    setConfirmClose(null)
    const key = `${p.instrument_id}_${p.side}`
    setActionLoading((prev) => new Set(prev).add(key))
    try {
      // S-007-followup-fix(2026-05-24 max-recall P0):多账户场景下显式带
      // activeAccountId 让 dispatcher 按账户精确路由,避免静默落到第一账户.
      // XFU-112 (2026-08-19): 显式携带 quantity —— xtquant 通道 close_position
      // 要求显式数量(None 不做全量兜底),不带则每次必 400 "要求显式 quantity"。
      // 2026-12-09：quantity 改为用户在弹窗内选择的数量（默认全量）。
      const body: Record<string, unknown> = { symbol: p.instrument_id, side: p.side, quantity }
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      const res = await fetch(apiUrl('/api/commands/close_position'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        if (res.status === 503) { toast.error('Engine 暂不可用，请稍后重试'); return }
        let detail = '平仓失败'
        try { const j = await res.json(); detail = detailText(j?.detail, detail) } catch { devNoop('PositionsView:closeJson') }
        toast.error(detail)
        return
      }
      toast.success(`已发送平仓命令: ${p.instrument_id} ${getSideLabel(p.side)} ${quantity} 股`)
    } catch {
      toast.error('网络错误，无法执行平仓')
    } finally {
      setActionLoading((prev) => { const next = new Set(prev); next.delete(key); return next })
    }
  }

  /**
   * R11-B-9 补充裁决（2026-09-24）：输入确认词是否精确匹配（去首尾空白后）。
   * 未匹配 ⇒ 确认按钮禁用，且 `handleCloseAllPositions` 直接短路（双保险：
   * UI 禁用是「不给人点」，短路是「点了也不发请求」，防 DOM 被绕过）。
   */
  const closeAllConfirmed = closeAllConfirmText.trim() === '全平'

  /** R11-B-9：全平当前账户全部持仓（复用既有通道；失败就地可见，不静默关窗）。 */
  async function handleCloseAllPositions() {
    // 输入确认词不匹配 ⇒ 不发任何请求（裁决硬约束）。
    if (!closeAllConfirmed) return
    setCloseAllError(null)
    setCloseAllLoading(true)
    try {
      const res = await fetch(apiUrl('/api/commands/emergency_close_all'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        let detail = '全平失败'
        try {
          const j = await res.json()
          detail = detailText(j?.detail, detail)
        } catch {
          devNoop('PositionsView:closeAllJson')
        }
        // 与既有紧急入口同口径的友好化（403 需要管理员 / 503 引擎未起）
        if (res.status === 403) detail = '权限不足：全平需要管理员角色'
        else if (res.status === 503) detail = 'Engine 暂不可用，请稍后重试'
        setCloseAllError(detail)
        toast.error(detail)
        return
      }
      toast.success(`已发送全平命令：全部持仓（${positions.length} 笔）`)
      setConfirmCloseAll(false)
    } catch {
      const detail = '网络错误，无法执行全平'
      setCloseAllError(detail)
      toast.error(detail)
    } finally {
      setCloseAllLoading(false)
    }
  }

  async function handleReversePosition(p: PositionData) {    setConfirmReverse(null)
    const key = `reverse_${p.instrument_id}_${p.side}`
    setActionLoading((prev) => new Set(prev).add(key))
    try {
      // S-007-followup-fix:同 handleClosePosition.
      const body: Record<string, unknown> = {
        symbol: p.instrument_id,
        current_side: p.side,
      }
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      const res = await fetch(apiUrl('/api/commands/reverse_position'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        if (res.status === 503) { toast.error('Engine 暂不可用，请稍后重试'); return }
        let detail = '反手失败'
        try { const j = await res.json(); detail = detailText(j?.detail, detail) } catch { devNoop('PositionsView:reverseJson') }
        toast.error(detail)
        return
      }
      toast.success(`已发送反手命令: ${p.instrument_id}`)
    } catch {
      toast.error('网络错误，无法执行反手')
    } finally {
      setActionLoading((prev) => { const next = new Set(prev); next.delete(key); return next })
    }
  }

  // 平仓弹窗派生状态：可平上限 / 解析值 / 合法性（决定确认按钮可用性）。
  const closeMaxQty = confirmClose ? Math.max(0, Math.trunc(confirmClose.quantity)) : 0
  const closeQtyValue = closeQtyText.trim() === '' ? Number.NaN : Number(closeQtyText)
  const closeQtyValid =
    Number.isInteger(closeQtyValue) && closeQtyValue > 0 && closeQtyValue <= closeMaxQty

  return (
    <div className="flex h-full flex-col bg-background" data-testid="positions-view">
      {showPaperSimPanels ? (
        <div className="px-3 pt-3">
          <NtSimAccountsPanel />
          <ThermoIntraPanel />
          <MarketStatePanel onOpenMarketState={onOpenMarketState} />
          <EbbComparePanel />
          <EbbMinuteLoopPanel />
        </div>
      ) : null}
      <div className="flex items-baseline gap-4 border-b bg-card px-3 py-1.5">
        <span className="text-xs font-semibold">持仓 ({rows.length}/{positions.length})</span>
        <Select
          value={sideFilter}
          onChange={(e) => setSideFilter(e.target.value)}
          options={[
            { value: 'all', label: '全部方向' },
            { value: 'LONG', label: '多头' },
            { value: 'SHORT', label: '空头' },
          ]}
          className="w-20"
        />
        <div className="relative">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="搜索合约"
            className="h-7 w-32 pl-7 text-xs"
          />
        </div>
        <span className="font-mono text-[11px] text-muted-foreground">
          总市值 <b className="text-foreground">{fmtAmt(totalMarket)}</b>
        </span>
        <span className="font-mono text-[11px] text-muted-foreground">
          总盈亏 <b className={totalPnl >= 0 ? 'text-up' : 'text-down'}>{fmtPnl(totalPnl)}</b>
        </span>
        {totalMargin > 0 && (
          <span className="font-mono text-[11px] text-muted-foreground">
            保证金 <b className="text-foreground">{fmtAmt(totalMargin)}</b>
          </span>
        )}
        <div className="ml-auto flex items-center gap-1.5">
          {/* R11-B-9：持仓页头部「全平」—— 崩跌时最需要的一键处置，直达既有
              `/api/commands/emergency_close_all`（二次确认 + 失败可见）。 */}
          <Button
            size="sm"
            variant="destructive"
            className="h-6 px-2 text-[10px]"
            data-testid="positions-close-all"
            disabled={positions.length === 0 || showingCache || closeAllLoading}
            onClick={() => {
              setCloseAllError(null)
              // 每次打开都从空开始：不让上次残留的确认词直接放行下一次危险动作。
              setCloseAllConfirmText('')
              setConfirmCloseAll(true)
            }}
          >
            <TriangleAlert className="mr-1 h-3 w-3" />
            全平
          </Button>
          {/* [Phase 3 PR-D] AskAI — 持仓视图: 风险解读 / 异常持仓 / 建议清仓 */}
                    <Button
            size="sm"
            variant="outline"
            className="h-6 px-2 text-[10px]"
            disabled={exporting}
            onClick={async () => {
              setExporting(true)
              try {
                // XFU-115 (2026-08-19): 导出所见 —— 含账户/方向过滤；
                // T3 审计 (2026-09-15): 行区实际渲染 filteredPositions（含搜索词），
                // 导出与其同口径（与 OrdersView 一致），否则搜索激活时导出混入
                // 屏幕上未显示的持仓；
                // 方向导出与 UI 一致的中文 label（F-039 同族）
                const rows = filteredPositions.map((p) => ({
                  代码: p.instrument_id,
                  方向: getSideLabel(p.side),
                  数量: p.quantity,
                  成本价: p.avg_entry_price,
                  浮动盈亏: p.unrealized_pnl,
                  已实现盈亏: p.realized_pnl,
                }))
                exportToCSV(rows, `positions-${cstDateKey(Date.now())}.csv`)
              } catch {
                // P3 修复：导出失败（下载被拦/权限）给出可见提示，修复前异常直接吞进 unhandled rejection
                toast.error('导出失败，请重试')
              } finally {
                await new Promise((r) => setTimeout(r, 300))
                setExporting(false)
              }
            }}
          >
            {exporting ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <Download className="mr-1 h-3 w-3" />}
            {exporting ? '导出中…' : '导出'}
          </Button>
          <ColumnPickerButton
            labels={POSITIONS_COL_LABELS}
            hidden={hidden}
            onToggle={toggleHidden}
            onShowAll={showAll}
            lockedIndices={POSITIONS_COL_LOCKED}
          />
        </div>
      </div>
      {showingCache && (
        <div
          role="status"
          aria-label="持仓为最近一次缓存"
          data-testid="positions-cache-banner"
          className="flex items-start gap-2 border-b border-amber-500/40 bg-amber-500/5 px-3 py-1.5 text-[11px]"
        >
          <TriangleAlert className="mt-0.5 h-3.5 w-3.5 shrink-0 text-amber-500" aria-hidden="true" />
          <span className="text-amber-600 dark:text-amber-400">
            实盘交易账户未接入（未挂上交易执行客户端）：以下为
            {cacheAsOfLabel ? `截至 ${cacheAsOfLabel}（北京时间）` : ''}
            的最近一次已知持仓，只读，不能平仓 / 反手 / 全平。交易客户端恢复接入后自动切回实时持仓；接入原因见仪表盘。
          </span>
        </div>
      )}
      {positions.length > 0 && (
        <div className="border-b bg-card px-3 py-2">
          <div className="mb-1.5 flex items-center gap-3 text-[10px]">
            <span className="font-semibold">风险敞口</span>
            <span className="text-muted-foreground">
              多头 <b className="text-up">{fmtAmt(longExposure)}</b>
            </span>
            <span className="text-muted-foreground">
              空头 <b className="text-down">{fmtAmt(shortExposure)}</b>
            </span>
            <span className="text-muted-foreground">
              净敞口 <b className={longExposure - shortExposure >= 0 ? 'text-up' : 'text-down'}>{fmtAmt(longExposure - shortExposure)}</b>
            </span>
            {totalCost > 0 && (
              <span className="text-muted-foreground">
                保证金率 <b className={totalMargin / totalCost > 0.8 ? 'text-amber-500' : 'text-foreground'}>
                  {((totalMargin / totalCost) * 100).toFixed(1)}%
                </b>
              </span>
            )}
          </div>
          <div className="flex h-4 overflow-hidden rounded-full bg-muted" role="progressbar" aria-valuenow={Math.round(longPctScaled)} aria-valuemin={0} aria-valuemax={100} aria-label="多头敞口占比">
            {totalMarket > 0 && longExposure > 0 && (
              <div
                className="flex items-center justify-center bg-up/50 text-[8px] font-bold text-white"
                style={{ width: `${longPctScaled}%` }}
              >
                {longExposure / totalMarket > 0.15 ? `${((longExposure / totalMarket) * 100).toFixed(0)}%` : ''}
              </div>
            )}
            {totalMarket > 0 && shortExposure > 0 && (
              <div
                className="flex items-center justify-center bg-down/50 text-[8px] font-bold text-white"
                style={{ width: `${shortPctScaled}%` }}
              >
                {shortExposure / totalMarket > 0.15 ? `${((shortExposure / totalMarket) * 100).toFixed(0)}%` : ''}
              </div>
            )}
          </div>
          {concentrationData.length > 1 && (
            <div className="mt-1.5 space-y-0.5">
              <span className="text-[9px] text-muted-foreground">持仓集中度</span>
              {concentrationData.map((c) => (
                <div key={c.name} className="flex items-center gap-1.5 text-[9px]">
                  <span className="w-16 truncate font-mono text-muted-foreground">{c.name}</span>
                  <div className="flex-1">
                    <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                      <div
                        className={cn('h-full rounded-full', c.side === 'LONG' || c.side === 'BUY_LONG' ? 'bg-up/60' : 'bg-down/60')}
                        style={{ width: `${Math.min(c.pct, 100)}%` }}
                      />
                    </div>
                  </div>
                  <span className="w-10 text-right font-mono">{c.pct.toFixed(1)}%</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}
      {scopePositions.length > 2 && (
        <div className="border-b bg-card px-3 py-2">
          <div className="mb-1 text-[10px] font-semibold text-muted-foreground">持仓热力图</div>
          <div className="flex flex-wrap gap-1">
            {scopePositions.map((p) => {
              const pnl = p.unrealized_pnl || 0
              const intensity = Math.min(Math.abs(pnl) / heatmapMaxPnl, 1)
              const isUp = pnl >= 0
              return (
                <div
                  key={`${p.instrument_id}_${p.side}`}
                  className={cn(
                    'flex flex-col items-center rounded px-2 py-1',
                    isUp ? 'bg-up/10' : 'bg-down/10',
                  )}
                  style={{
                    backgroundColor: isUp
                      ? `rgba(16,185,122,${0.1 + intensity * 0.4})`
                      : `rgba(226,76,75,${0.1 + intensity * 0.4})`,
                  }}
                  title={`${p.instrument_id} ${getSideLabel(p.side)} ${p.quantity}股 浮动${fmtPnl(pnl)}`}
                >
                  <span className="text-[9px] font-mono font-semibold">{p.instrument_id}</span>
                  <span className={cn('text-[8px] font-mono', isUp ? 'text-up' : 'text-down')}>
                    {fmtPnl(pnl)}
                  </span>
                </div>
              )
            })}
          </div>
        </div>
      )}
      {top10ConcentrationPct >= CONCENTRATION_WARNING_PCT && (
        <div
          role="alert"
          className="flex items-center gap-2 border-b border-amber-500/30 bg-amber-500/5 px-3 py-1.5 text-[11px]"
        >
          <TriangleAlert className="h-3.5 w-3.5 shrink-0 text-amber-500" />
          <span className="text-amber-600 dark:text-amber-400">
            持仓集中度警示：前 {concentrationData.length} 只持仓占组合
            <b className="mx-1 font-mono tabular-nums">{top10ConcentrationPct.toFixed(1)}%</b>
            （建议 &lt; {CONCENTRATION_WARNING_PCT}%；过度集中放大单标的尾部风险）
          </span>
        </div>
      )}
      {corporateActionsError && (
        <div className="flex items-center gap-2 border-b border-border/60 bg-muted/40 px-3 py-1 text-[10px] text-muted-foreground">
          <TriangleAlert className="h-3 w-3 shrink-0 text-amber-500" aria-hidden="true" />
          <span>公司行为事件不可用：{corporateActionsError}（角标已隐藏，不代表无公司行为）</span>
        </div>
      )}
      <div
        className={cn('grid gap-2 border-b bg-muted px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: gridCols }}
      >
        <span className="relative">代码<ColumnResizer onMouseDown={startResize(0)} label="代码" /></span>
        <span className="relative">名称<ColumnResizer onMouseDown={startResize(1)} label="名称" /></span>
        <span className="relative">方向<ColumnResizer onMouseDown={startResize(2)} label="方向" /></span>
        <span className="relative text-right">数量<ColumnResizer onMouseDown={startResize(3)} label="数量" /></span>
        <span className="relative text-right">成本价<ColumnResizer onMouseDown={startResize(4)} label="成本价" /></span>
        <span className="relative text-right">现价<ColumnResizer onMouseDown={startResize(5)} label="现价" /></span>
        <span className="relative text-right">浮动盈亏<ColumnResizer onMouseDown={startResize(6)} label="浮动盈亏" /></span>
        <span className="relative text-right">已实现<ColumnResizer onMouseDown={startResize(7)} label="已实现" /></span>
        <span className="relative text-right">保证金<ColumnResizer onMouseDown={startResize(8)} label="保证金" /></span>
        <span className="relative">占组合<ColumnResizer onMouseDown={startResize(9)} label="占组合" /></span>
        <span className="relative text-right">当日<ColumnResizer onMouseDown={startResize(10)} label="当日" /></span>
        <span className="relative text-right">今仓<ColumnResizer onMouseDown={startResize(11)} label="今仓" /></span>
        <span className="relative text-right">昨仓<ColumnResizer onMouseDown={startResize(12)} label="昨仓" /></span>
        <span className="text-right">操作</span>
      </div>
      <PositionsVirtualList
        rows={rows}
        quotes={quotes}
        quoteHistory={quoteHistory}
        totalMarket={totalMarket}
        heatmapMaxPnl={heatmapMaxPnl}
        gridCols={gridCols}
        actionLoading={actionLoading}
        readOnly={showingCache}
        onClose={openCloseDialog}
        onReverse={setConfirmReverse}
        corporateActions={corporateActions}
        onShowEvents={setEventDrawerInstrument}
        emptyState={
          <EmptyState
            icon={Wallet}
            title={positions.length === 0 && traderDetached ? '持仓不可用' : '暂无持仓'}
            description={
              positions.length === 0
                ? positionsLoadFailed
                  ? "持仓数据加载失败（与空仓区分）—— 正在自动重试，请检查后端连接。"
                  : traderDetached
                    ? "实盘交易账户未接入（未挂上交易执行客户端），持仓没有数据源，也没有可用的历史缓存 —— 这不代表空仓。接入原因见仪表盘；交易客户端接入后自动显示实时持仓。"
                    : "当前没有任何持仓记录。启动策略后，成交的订单会自动产生持仓。"
                : "无匹配结果"
            }
          />
        }
      />
      <Dialog
        open={eventDrawerInstrument !== null}
        onClose={() => setEventDrawerInstrument(null)}
        title={`公司行为明细（近 30 日）${eventDrawerInstrument ? ` · ${eventDrawerInstrument}` : ''}`}
      >
        {eventDrawerInstrument && (
          <div className="space-y-2" data-testid="corporate-action-detail">
            {(corporateActions.get(eventDrawerInstrument) ?? []).map((ev) => (
              <div key={ev.event_id} className="rounded border border-border/60 px-2 py-1.5 text-[10px]">
                <div className="flex items-center gap-2">
                  <span className="font-semibold">
                    {CORPORATE_ACTION_LABELS[ev.action_type] ?? ev.action_type}
                  </span>
                  <span className="font-mono text-muted-foreground">{ev.event_date}</span>
                  <span
                    className={cn(
                      'rounded px-1 py-0.5 text-[9px] font-semibold',
                      ev.applied
                        ? 'bg-emerald-500/15 text-emerald-600 dark:text-emerald-400'
                        : 'bg-amber-500/15 text-amber-600 dark:text-amber-400',
                    )}
                  >
                    {ev.applied ? '已施加' : '已记录未应用'}
                  </span>
                </div>
                <div className="mt-0.5 font-mono text-muted-foreground">
                  {/* 分红类事件没有数量字段 —— 只在真有数量时渲染该段，避免
                      「数量 undefined → undefined」漏到客户界面 */}
                  {typeof ev.quantity_after === 'number' && (
                    <span>
                      数量 {ev.quantity_before ?? '—'} → {ev.quantity_after}
                      {typeof ev.quantity_delta === 'number'
                        ? `（${ev.quantity_delta >= 0 ? '+' : ''}${ev.quantity_delta} 股）`
                        : ''}
                    </span>
                  )}
                  {typeof ev.cash_impact === 'number' && (
                    <span>
                      {typeof ev.quantity_after === 'number' ? ' · ' : ''}
                      现金影响 {fmtPnl(ev.cash_impact)}
                    </span>
                  )}
                </div>
                <div className="font-mono text-[9px] text-muted-foreground/70 break-all">
                  {ev.event_id}
                </div>
              </div>
            ))}
            {!eventDrawerInstrument && <p className="text-[10px] text-muted-foreground">无事件</p>}
          </div>
        )}
      </Dialog>
      <Dialog
        open={confirmCloseAll}
        onClose={() => {
          setConfirmCloseAll(false)
          setCloseAllError(null)
          setCloseAllConfirmText('')
        }}
        title="确认全平"
      >
        <div className="space-y-2" data-testid="positions-close-all-confirm">
          <p className="text-xs text-muted-foreground">
            将按对手价平掉当前账户的{' '}
            <span className="font-mono font-bold text-foreground">{positions.length}</span> 笔持仓
            {totalMarket > 0 && (
              <>
                （合计市值 <span className="font-mono font-bold text-foreground">{fmtAmt(totalMarket)}</span>）
              </>
            )}
            。
          </p>
          <p className="text-[10px] text-muted-foreground">
            与行内「平仓」的区别：行内只平该标的，本按钮平掉全部持仓。与侧边栏「紧急停止」的区别：
            本按钮<strong>只平仓</strong>，不撤销未决委托、不停止策略。
          </p>
          {/* R11-B-9 补充裁决：输入确认词（确认词 = 「全平」），不匹配则按钮禁用。 */}
          <label className="block text-[10px] text-muted-foreground" htmlFor="positions-close-all-confirm-input">
            请输入 <span className="font-mono font-bold text-foreground">{CLOSE_ALL_CONFIRM_WORD}</span> 以确认：
          </label>
          <Input
            id="positions-close-all-confirm-input"
            data-testid="positions-close-all-confirm-input"
            value={closeAllConfirmText}
            onChange={(e) => setCloseAllConfirmText(e.target.value)}
            placeholder={CLOSE_ALL_CONFIRM_WORD}
            autoComplete="off"
            className="h-7 text-xs"
          />
          {closeAllError && (
            <p className="text-xs text-destructive" data-testid="positions-close-all-error">
              {closeAllError}
            </p>
          )}
        </div>
        <DialogFooter>
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              setConfirmCloseAll(false)
              setCloseAllError(null)
              setCloseAllConfirmText('')
            }}
          >
            取消
          </Button>
          <Button
            size="sm"
            variant="destructive"
            data-testid="positions-close-all-confirm-button"
            disabled={closeAllLoading || !closeAllConfirmed}
            onClick={handleCloseAllPositions}
          >
            {closeAllLoading ? '执行中…' : '确认全平'}
          </Button>
        </DialogFooter>
      </Dialog>
      <Dialog
        open={confirmClose !== null}
        onClose={() => setConfirmClose(null)}
        title="确认平仓"
      >
        {confirmClose && (
          <>
            <p className="text-xs text-muted-foreground">
              确定要平仓{' '}
              <span className="font-mono font-bold">{confirmClose.instrument_id}</span>{' '}
              <span className={confirmClose.side === 'LONG' || confirmClose.side === 'BUY_LONG' ? 'text-up' : 'text-down'}>
                {getSideLabel(confirmClose.side)}
              </span>{' '}
              <span className="font-mono font-bold text-foreground">
                {closeQtyValid ? closeQtyValue : '—'}
              </span>{' '}
              股？（当前持仓 <span className="font-mono">{closeMaxQty}</span> 股）
            </p>
            <div className="mt-3 space-y-1.5" data-testid="positions-close-qty-panel">
              <label
                htmlFor="positions-close-qty-input"
                className="block text-[10px] text-muted-foreground"
              >
                平仓数量（股）—— 可自由输入，或点比例直选
              </label>
              <div className="flex items-center gap-2">
                <Input
                  id="positions-close-qty-input"
                  data-testid="positions-close-qty-input"
                  value={closeQtyText}
                  onChange={(e) => setCloseQtyText(e.target.value)}
                  inputMode="numeric"
                  autoComplete="off"
                  className="h-7 flex-1 font-mono text-xs"
                />
                <span className="shrink-0 text-[10px] text-muted-foreground">
                  可平 <span className="font-mono">{closeMaxQty}</span> 股
                </span>
              </div>
              <div className="grid grid-cols-4 gap-1">
                {CLOSE_QTY_PRESETS.map((pct) => (
                  <Button
                    key={pct}
                    type="button"
                    size="sm"
                    variant="outline"
                    className="h-7 px-1 text-[11px]"
                    data-testid={`positions-close-pct-${pct}`}
                    onClick={() => applyClosePct(pct)}
                  >
                    {pct}%
                  </Button>
                ))}
              </div>
              {closeQtyText.trim() === '' ? (
                <p className="text-[10px] text-muted-foreground">
                  不修改则默认全量平仓。
                </p>
              ) : !closeQtyValid ? (
                <p className="text-[11px] text-destructive" data-testid="positions-close-qty-error">
                  请输入 1–{closeMaxQty} 的整数股数
                </p>
              ) : closeQtyValue < closeMaxQty ? (
                <p className="text-[10px] text-muted-foreground">
                  部分平仓：剩余 <span className="font-mono">{closeMaxQty - closeQtyValue}</span> 股。
                </p>
              ) : null}
            </div>
            {(confirmClose.unrealized_pnl || 0) !== 0 && (
              <p className={cn('mt-2 text-xs font-mono', (confirmClose.unrealized_pnl || 0) >= 0 ? 'text-up' : 'text-down')}>
                浮动盈亏: {fmtPnl(confirmClose.unrealized_pnl || 0)}
              </p>
            )}
          </>
        )}
        <DialogFooter>
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              setConfirmClose(null)
              setCloseQtyText('')
            }}
          >
            取消
          </Button>
          <Button
            size="sm"
            variant="destructive"
            data-testid="positions-close-confirm-button"
            disabled={!closeQtyValid}
            onClick={() => confirmClose && closeQtyValid && handleClosePosition(confirmClose, closeQtyValue)}
          >
            确认平仓
          </Button>
        </DialogFooter>
      </Dialog>
      <Dialog
        open={confirmReverse !== null}
        onClose={() => setConfirmReverse(null)}
        title="确认反手"
      >
        {confirmReverse && (
          <>
            <p className="text-xs text-muted-foreground">
              确定要反手{' '}
              <span className="font-mono font-bold">{confirmReverse.instrument_id}</span>{' '}
              <span className={confirmReverse.side === 'LONG' || confirmReverse.side === 'BUY_LONG' ? 'text-up' : 'text-down'}>
                {getSideLabel(confirmReverse.side)}
              </span>{' '}
              {confirmReverse.quantity} 股？
            </p>
            <p className="mt-2 text-[10px] text-amber-500">
              反手操作将先平掉当前持仓，再以相同数量开反向仓位。
            </p>
          </>
        )}
        <DialogFooter>
          <Button size="sm" variant="outline" onClick={() => setConfirmReverse(null)}>
            取消
          </Button>
          <Button size="sm" variant="destructive" onClick={() => confirmReverse && handleReversePosition(confirmReverse)}>
            确认反手
          </Button>
        </DialogFooter>
      </Dialog>
    </div>
  )
}

// 虚拟滚动容器：接入 @tanstack/react-virtual，只在可视区渲染 PositionRow
// 每行同时集成数据新鲜度指示器（现价停滞 > STALE_SEC 时灰色覆盖 + tooltip）
function PositionsVirtualList({
  rows,
  quotes,
  quoteHistory,
  totalMarket,
  heatmapMaxPnl,
  gridCols,
  actionLoading,
  readOnly,
  onClose,
  onReverse,
  corporateActions,
  onShowEvents,
  emptyState,
}: {
  rows: ReadonlyArray<{ p: PositionData; last: number | null; cost: number; market: number; pnlPct: number }>
  quotes: ReadonlyMap<string, { last_price: number | null; timestamp_ns: number; tick_size?: number | null }>
  quoteHistory: ReadonlyMap<string, number[]>
  totalMarket: number
  heatmapMaxPnl: number
  gridCols: string
  actionLoading: Set<string>
  /** 缓存持仓只读：不渲染行级平仓 / 反手 */
  readOnly: boolean
  onClose: (p: PositionData) => void
  onReverse: (p: PositionData) => void
  corporateActions: ReadonlyMap<string, CorporateActionEvent[]>
  onShowEvents: (instrumentId: string) => void
  emptyState: React.ReactNode
}) {
  const containerRef = useRef<HTMLDivElement>(null)
  const rowCount = rows.length
  // @tanstack/react-virtual 的 useVirtualizer 返回不可 memoize 的 helper, React Compiler 无法稳定记忆化 — 库限制, 只能跳过
  // eslint-disable-next-line react-hooks/incompatible-library
  const virtualizer = useVirtualizer({
    count: rowCount,
    getScrollElement: useCallback(() => containerRef.current!, []),
    estimateSize: useCallback(() => 36, []),
    overscan: 10,
    getItemKey: useCallback(
      (index: number) => `${rows[index]!.p.instrument_id}_${rows[index]!.p.side}`,
      [rows],
    ),
  })

  if (rowCount === 0) return <div className="flex-1">{emptyState}</div>

  return (
    <div ref={containerRef} className="flex-1 overflow-auto">
      <div style={{ height: virtualizer.getTotalSize(), position: 'relative' }}>
        {virtualizer.getVirtualItems().map((vItem) => {
          const { p, last, pnlPct, market } = rows[vItem.index]!
          const q = quotes.get(p.instrument_id)
          return (
            <div
              key={vItem.key}
              data-index={vItem.index}
              ref={virtualizer.measureElement}
              style={{ position: 'absolute', top: 0, left: 0, width: '100%', transform: `translateY(${vItem.start}px)` }}
            >
              <PositionRow
                p={p}
                last={last}
                pnlPct={pnlPct}
                market={market}
                totalMarket={totalMarket}
                heatmapMaxPnl={heatmapMaxPnl}
                priceHistory={quoteHistory.get(p.instrument_id)}
                gridCols={gridCols}
                actionLoading={actionLoading}
                readOnly={readOnly}
                onClose={onClose}
                onReverse={onReverse}
                quoteTimestampNs={q?.timestamp_ns ?? null}
                tickSize={q?.tick_size ?? null}
                corporateActionEvents={corporateActions.get(p.instrument_id)}
                onShowEvents={onShowEvents}
              />
            </div>
          )
        })}
      </div>
    </div>
  )
}

// 抽成独立组件以便每行调用 useFlashOnChange 让"现价 / 浮盈"在数值变化时闪一下
function PositionRow({
  p,
  last,
  pnlPct,
  market,
  totalMarket,
  heatmapMaxPnl,
  priceHistory,
  gridCols,
  actionLoading,
  readOnly,
  onClose,
  onReverse,
  quoteTimestampNs,
  tickSize,
  corporateActionEvents,
  onShowEvents,
}: {
  p: PositionData
  last: number | null
  pnlPct: number
  market: number
  totalMarket: number
  heatmapMaxPnl: number
  priceHistory: number[] | undefined
  gridCols: string
  actionLoading: Set<string>
  readOnly: boolean
  onClose: (p: PositionData) => void
  onReverse: (p: PositionData) => void
  quoteTimestampNs?: number | null
  tickSize?: number | null
  /** R11-B-4：近 30 日该标的的公司行为事件（无则 undefined → 不渲染角标） */
  corporateActionEvents?: readonly CorporateActionEvent[]
  onShowEvents?: (instrumentId: string) => void
}) {
  const upnl = p.unrealized_pnl || 0
  const cls = upnl > 0 ? 'text-up' : upnl < 0 ? 'text-down' : ''
  const closeKey = `${p.instrument_id}_${p.side}`
  const reverseKey = `reverse_${p.instrument_id}_${p.side}`
  const lastFlash = useFlashOnChange(last)
  const pnlFlash = useFlashOnChange(p.unrealized_pnl ?? null)
  const isLong = p.side === 'LONG' || p.side === 'BUY_LONG'
  // XFU-114 (2026-08-19): xtquant 通道 reverse_position 恒显式拒绝（XT-08：
  // A 股现金账户不执行任何一腿）—— 隐藏恒失败按钮，防用户点完确认才拿报错
  const reverseSupported = useAppStore((s) => s.tradeChannel) !== 'xtquant_miniqmt'
  // 整行 flash：仓量变化（成交导致）时按方向闪一下，长仓变多 → 红（A 股买入色）
  const rowFlash = useRowFlash(p.quantity, isLong ? 'up' : 'down')
  const { rowPaddingClass } = useRowDensity()
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const setSelectedInstrument = useAppStore((s) => s.setSelectedInstrument)
  const isSelected = selectedInst === p.instrument_id

  // 整行 PnL 热力图：浮盈越接近"当前组合最极端"，背景色越深（红涨/绿跌 A 股配色）。
  // 选中态优先（紫框 ring 不与热力混叠），未选中时叠加 0~22% opacity 的红或绿。
  // 仅在浮盈非零且当前组合最大 |PnL| 大于 0 时启用，避免空仓全屏染色。
  const heatIntensity =
    heatmapMaxPnl > 0 && upnl !== 0
      ? Math.min(Math.abs(upnl) / heatmapMaxPnl, 1)
      : 0
  const heatBg =
    isSelected || heatIntensity === 0
      ? undefined
      : upnl > 0
        ? `rgba(226, 76, 75, ${heatIntensity * 0.22})` // up=红，A 股配色
        : `rgba(16, 185, 122, ${heatIntensity * 0.22})` // down=绿
  return (
    <div
      tabIndex={0}
      data-selected={isSelected}
      onClick={() => setSelectedInstrument(p.instrument_id)}
      onKeyDown={(e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault()
          setSelectedInstrument(p.instrument_id)
        }
      }}
      className={cn(
        'grid cursor-pointer items-center gap-2 border-b border-border/50 px-3 tabular-nums hover:bg-muted/50',
        rowPaddingClass,
        isSelected && 'bg-primary/10 ring-1 ring-inset ring-primary/40',
        rowFlash,
      )}
      style={{ gridTemplateColumns: gridCols, backgroundColor: heatBg }}
    >
      <span className="font-mono text-[11px] text-muted-foreground">{p.instrument_id}</span>
      <span className="flex min-w-0 items-center gap-1">
        <span className="truncate text-[11px]">{getInstrumentName(p.instrument_id)}</span>
        {/* R11-B-4：公司行为角标 —— 未施加（applied=false）事件用警示色，提示「账已记、
            账未改」需人工核对补账（否则只是普通信息色）。 */}
        {(corporateActionEvents?.length ?? 0) > 0 && (
          <button
            type="button"
            data-testid="corporate-action-badge"
            className={cn(
              'shrink-0 rounded px-1 py-0.5 text-[9px] font-semibold',
              corporateActionEvents!.some((e) => !e.applied)
                ? 'bg-amber-500/15 text-amber-600 dark:text-amber-400'
                : 'bg-violet-500/15 text-violet-600 dark:text-violet-400',
            )}
            title={`近 30 日公司行为：${corporateActionEvents!
              .map(
                (e) =>
                  `${e.event_date} ${CORPORATE_ACTION_LABELS[e.action_type] ?? e.action_type}` +
                  `${e.applied ? '' : '（未施加）'}`,
              )
              .join('；')}`}
            aria-label={`查看 ${p.instrument_id} 公司行为明细`}
            onClick={(e) => {
              // 行本身有「点击选中标的」的 onClick —— 角标只开抽屉，不抢占选中语义
              e.stopPropagation()
              onShowEvents?.(p.instrument_id)
            }}
          >
            {corporateActionBadgeLabel(corporateActionEvents!)}
          </button>
        )}
      </span>
      <span className={cn('text-[11px]', isLong ? 'text-up' : 'text-down')}>
        {getSideLabel(p.side)}
      </span>
      <span className="text-right font-mono text-[11px]">{fmt(p.quantity, 0)}</span>
      {/* XFU-129 (P-cand-10): 成本价精度随 tickSize（与现价列同口径）—— 股票不再
          显示 10.500 三位小数, 转债 0.001 精度不丢 */}
      <span className="text-right font-mono text-[11px]">{fmt(p.avg_entry_price, tickSize != null ? decimalsFromTickSize(tickSize) : 3)}</span>
      <span className={cn('text-right font-mono text-[11px]', lastFlash)}>
        <PositionPrice
          last={last}
          quoteTimestampNs={quoteTimestampNs}
          tickSize={tickSize}
        />
      </span>
      <span className={cn('text-right font-mono text-[11px]', cls, pnlFlash)}>
        {fmtPnl(p.unrealized_pnl || 0)}
        <span className="ml-1 text-[10px] opacity-70">({pnlPct.toFixed(2)}%)</span>
      </span>
      <span className="text-right font-mono text-[11px]">{fmtPnl(p.realized_pnl || 0)}</span>
      <span className="text-right font-mono text-[11px]">{fmtAmt(p.margin_used || 0)}</span>
      {/* 占组合：独立列，60px 横条（满列宽 80px）+ 数字标签 */}
      <span className="flex items-center gap-1.5 text-[10px]">
        {totalMarket > 0 ? (
          <>
            <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-muted">
              <div
                className={cn('h-full rounded-full', isLong ? 'bg-up/60' : 'bg-down/60')}
                style={{ width: `${Math.min((market / totalMarket) * 100, 100)}%` }}
              />
            </div>
            <span className="w-9 text-right font-mono tabular-nums text-muted-foreground">
              {((market / totalMarket) * 100).toFixed(1)}%
            </span>
          </>
        ) : (
          <span className="text-muted-foreground">—</span>
        )}
      </span>
      {/* 当日：60 点 last_price ring buffer 的 sparkline，按起末判断红/绿 */}
      <span className="flex items-center justify-end">
        {priceHistory && priceHistory.length >= 2 ? (
          <Sparkline
            data={priceHistory}
            width={88}
            height={20}
            tone="auto"
            baseline={priceHistory[0]}
            area
          />
        ) : (
          <span className="text-[10px] text-muted-foreground">—</span>
        )}
      </span>
      {/* 今仓 / 昨仓：CTP 期货今昨拆分；A 股（today_qty 缺省）显示 — */}
      <span className="text-right font-mono text-[11px]">
        {p.today_qty != null ? fmt(p.today_qty, 0) : '—'}
      </span>
      <span className="text-right font-mono text-[11px]">
        {p.yesterday_qty != null ? fmt(p.yesterday_qty, 0) : '—'}
      </span>
      <span className="flex items-center justify-end gap-1">
        {readOnly ? (
          <span className="text-[9px] text-muted-foreground" title="缓存持仓只读：交易客户端未接入">
            缓存只读
          </span>
        ) : (
        <>
        <Button
          size="sm"
          variant="outline"
          className="h-5 px-1.5 text-[9px]"
          disabled={actionLoading.has(closeKey)}
          onClick={(e) => { e.stopPropagation(); onClose(p) }}
        >
          {actionLoading.has(closeKey) ? <Loader2 className="mr-0.5 h-2.5 w-2.5 animate-spin" /> : <X className="mr-0.5 h-2.5 w-2.5" />}
          平仓
        </Button>
        {reverseSupported && (
          <Button
            size="sm"
            variant="outline"
            className="h-5 px-1.5 text-[9px]"
            disabled={actionLoading.has(reverseKey)}
            onClick={(e) => { e.stopPropagation(); onReverse(p) }}
          >
            {actionLoading.has(reverseKey) ? <Loader2 className="mr-0.5 h-2.5 w-2.5 animate-spin" /> : <RefreshCw className="mr-0.5 h-2.5 w-2.5" />}
            反手
          </Button>
        )}
        </>
        )}
      </span>
    </div>
  )
}

const STALE_PRICE_MS = 5_000
const DEAD_PRICE_MS = 30_000

function PositionPrice({ last, quoteTimestampNs, tickSize }: { last: number | null; quoteTimestampNs?: number | null; tickSize?: number | null }) {
  const [now, setNow] = useState(() => Date.now())

  useEffect(() => {
    if (quoteTimestampNs == null) return
    const tickId: ReturnType<typeof setInterval> = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(tickId)
  }, [quoteTimestampNs])

  if (last == null) return <span>—</span>

  const stalenessMs = quoteTimestampNs != null ? now - quoteTimestampNs / 1e6 : 0
  const isStale = stalenessMs > STALE_PRICE_MS
  const isDead = stalenessMs > DEAD_PRICE_MS
  const decimals = tickSize != null ? decimalsFromTickSize(tickSize) : 3

  return (
    <span
      className={cn(isStale && !isDead && 'opacity-60', isDead && 'opacity-30')}
      title={
        isDead
          ? `数据已停滞 ${Math.round(stalenessMs / 1000)}s，请检查行情`
          : isStale
            ? `数据延迟 ${Math.round(stalenessMs / 1000)}s`
            : undefined
      }
    >
      {fmt(last, decimals)}
    </span>
  )
}
