import { isWirePosition, isWireRecord, isWireRiskSummary } from '@/lib/wirePayload'
import type { TradeChannelOption } from '@/types/tradeChannel'
import { create, type StoreApi, type UseBoundStore } from 'zustand'
import { produce } from 'immer'
import { apiUrl } from '@/lib/auth'
import { resolveTradeChannelId, withoutFrozenTradeChannels } from '@/lib/tradeChannel'
import { emitSessionEvent } from '@/lib/sessionBus'
import type {
  AlgoOrderData,
  ConnectionErrorDetail,
  DashboardData,
  EngineDashboardMetrics,
  InstrumentBasic,
  Level2AggregatedDepth,
  Level2Metrics,
  OrderEventData,
  PositionData,
  QuoteData,
  RiskSummaryData,
  StrategyStatusData,
  SystemMetrics,
} from '@/types'

/* ─── quotes 微任务批处理：同事件循环内多笔行情只做一次 Map 浅拷贝 ─── */
let _pendingQuotes = new Map<string, QuoteData>()
let _batchScheduled = false
let _flushSet: ((updater: (state: AppState) => Partial<AppState>) => void) | null = null

/* ─── L2 指标批处理：高频 L2 消息（每秒可达数十条）合并为单次 setState ─── */
let _pendingL2Metrics = new Map<string, Level2Metrics>()
let _pendingL2Aggregated = new Map<string, Level2AggregatedDepth>()
let _batchL2Scheduled = false

function _flushL2() {
  const pendingMetrics = _pendingL2Metrics
  const pendingAggregated = _pendingL2Aggregated
  _pendingL2Metrics = new Map()
  _pendingL2Aggregated = new Map()
  _batchL2Scheduled = false
  if (!_flushSet || (pendingMetrics.size === 0 && pendingAggregated.size === 0)) return
  _flushSet((state) => {
    const nextState = produce(state, (draft) => {
      for (const [id, m] of pendingMetrics) {
        draft.l2Metrics.set(id, m)
      }
      for (const [id, d] of pendingAggregated) {
        draft.l2Aggregated.set(id, d)
      }
    })
    return {
      l2Metrics: nextState.l2Metrics,
      l2Aggregated: nextState.l2Aggregated,
      lastDataUpdate: Date.now(),
    }
  })
}

const MAX_QUOTE_HISTORY = 300

function _evictQuoteHistory(draft: { quoteHistory: Map<string, number[]>; positions: PositionData[]; selectedInstrument: string; quotes: Map<string, QuoteData> }) {
  if (draft.quoteHistory.size <= MAX_QUOTE_HISTORY) return
  const keepSet = new Set<string>()
  for (const p of draft.positions) {
    keepSet.add(p.instrument_id)
  }
  if (draft.selectedInstrument) {
    keepSet.add(draft.selectedInstrument)
  }
  const toRemove: string[] = []
  for (const id of draft.quoteHistory.keys()) {
    if (keepSet.has(id)) continue
    toRemove.push(id)
  }
  const removeCount = draft.quoteHistory.size - MAX_QUOTE_HISTORY
  for (let i = 0; i < Math.min(removeCount, toRemove.length); i++) {
    draft.quoteHistory.delete(toRemove[i]!)
  }
}

function _flushQuotes() {
  const pending = _pendingQuotes
  _pendingQuotes = new Map()
  _batchScheduled = false
  if (!_flushSet || pending.size === 0) return
  _flushSet((state) => {
    let hasChanges = false
    const nextState = produce(state, (draft) => {
      for (const [id, q] of pending) {
        const existing = draft.quotes.get(id)
        if (existing) {
          const merged = {
            ...existing,
            ...Object.fromEntries(Object.entries(q).filter(([, v]) => v !== null && v !== undefined)),
          }
          let changed = false
          const m = merged as Record<string, unknown>
          const e = existing as unknown as Record<string, unknown>
          for (const key of Object.keys(merged)) {
            if (m[key] !== e[key]) { changed = true; break }
          }
          if (!changed) continue
          hasChanges = true
          draft.quotes.set(id, merged as QuoteData)
          const newPrice = (merged as QuoteData).last_price
          const prevPrice = (existing as QuoteData).last_price
          if (newPrice != null && Number.isFinite(newPrice) && newPrice !== prevPrice) {
            const buf = draft.quoteHistory.get(id) ?? []
            const appended = buf.length >= 60 ? buf.slice(1) : buf.slice()
            appended.push(newPrice)
            draft.quoteHistory.set(id, appended)
          }
        } else {
          hasChanges = true
          draft.quotes.set(id, q)
          if (q.last_price != null && Number.isFinite(q.last_price)) {
            draft.quoteHistory.set(id, [q.last_price])
          }
        }
      }
      _evictQuoteHistory(draft)
    })
    if (!hasChanges) return {}
    return {
      quotes: nextState.quotes,
      quoteHistory: nextState.quoteHistory,
      lastDataUpdate: Date.now(),
    }
  })
}

/**
 * 应用全局状态
 *
 * 设计要点：
 *  - quotes 用 Map（数千标的下 O(1) lookup，避免数组 indexOf）
 *  - 订单/持仓/策略 等用数组：UI 几乎只关心头部 N 条 + 整体长度，数组就够
 *  - 修改入口集中：只在 WS 管理器里 set，UI 一律只读
 *  - quotes Map 的更新通过"替换 Map 引用"触发 React 重渲染（Zustand 浅比较）
 */
export interface AppState {
  // 行情
  quotes: Map<string, QuoteData>
  /** 每个标的最近 60 个 last_price 的 ring buffer，仅在 last_price 变化时追加。
   *  给 PositionsView 的当日 sparkline cell 用。
   *  超过 MAX_QUOTE_HISTORY(300) 标的时淘汰非持仓/非选中标的，防止长期运行内存膨胀。 */
  quoteHistory: Map<string, number[]>
  /** Level2 衍生指标（按标的），Layer 2 */
  l2Metrics: Map<string, Level2Metrics>
  /** Level2 聚合降维（按标的），Layer 3 — 5 档不可逆聚合 */
  l2Aggregated: Map<string, Level2AggregatedDepth>
  // 交易
  positions: PositionData[]
  orders: OrderEventData[]
  strategies: StrategyStatusData[]
  // 监控
  dashboard: DashboardData | null
  systemMetrics: SystemMetrics | null
  /** C3 (2026-08-07): WS 'risk' 频道推送的实时风险摘要（与 /api/risk/summary 同源），
   *  RiskView 订阅替代 5s 轮询；Engine 离线无 dashboard tick 时为 null（视图降级本地估算）。 */
  riskSummary: RiskSummaryData | null
  riskSummaryUpdatedAt: number
  /** XFU-128 (P-cand-8): REST /api/positions 拉取失败标志 —— 空态区分「真空仓」与「加载失败」 */
  positionsLoadFailed: boolean
  /** C2 (2026-08-07): WS 'algo' 频道推送的算法订单（按 id），AlgoOrdersView 订阅
   *  替代 2s 轮询；mount/重连时 REST 全量 setAlgoOrders 校正。 */
  algoOrders: Map<string, AlgoOrderData>
  /** Sparkline ring buffers — KPI 卡片/看盘面板共享的当日历史曲线。
   *  每次 setDashboard / setSystemMetrics 时追加一点，保留最近 ~60 点（约 1min @ 1Hz）。
   *  注：``equity_curve`` 来自后端 dashboard payload，已经是数组，不在此处累积。 */
  cashHistory: number[]
  cpuHistory: number[]
  memHistory: number[]
  latencyHistory: number[]
  // 连接
  connected: boolean
  connectionError: ConnectionErrorDetail | null
  // 选中标的（经典布局共享）
  selectedInstrument: string
  // 多账户
  accounts: Array<{ id: string; name: string; connected?: boolean }>
  activeAccountId: string
  // 交易通道（默认 xtquant_miniqmt：交易走大QMT、行情走 MiniQMT，level1 全推）
  tradeChannel: string
  tradeChannelOptions: TradeChannelOption[]
  level1WholeSubscribed: boolean
  tradeChannelAvailable: boolean
  tradeChannelUnavailableReason: string
  // X-006 (2026-08-16): 服务端背压暂停信号(WS type=backpressure)落 store,
  // ConnectionBanner 据此展示「行情数据降级中」提示。
  backpressurePaused: boolean
  backpressureQueueFill: number | null
  // 认证
  authenticated: boolean
  userRole: string
  username: string
  /**
   * 后端鉴权是否启用（来自 GET /api/auth/config）。
   * null = 尚未探测完成；true = 需要登录；false = 免认证（跳过 LoginPage）。
   */
  authRequired: boolean | null
  // [Phase 4 §5.8.4] alert.category：'approval' 为 AI 待办审批专项类型，
  // 触发紫色强提醒 + 可选桌面通知；'system'(默认 / 兼容) / 'ai' / 'risk' 用于
  // 未来扩展。actionView 是点击通知后导航的 AppView 名，由 Sidebar 把 onSelect
  // 透传给 NotificationCenter 完成路由。
  alerts: Array<{
    level: string
    title: string
    message: string
    timestamp: number
    category?: 'system' | 'approval' | 'ai' | 'risk'
    actionView?: string
    id?: string
  }>
  lastDataUpdate: number
  // 色盲友好模式
  colorblindMode: boolean

  // 全市场股票列表（同花顺式行情页面）
  instruments: Map<string, InstrumentBasic>
  instrumentsLoaded: boolean
  instrumentsSource: string  // "xtdata" | "fallback" | "minimal"

  // 写入入口（仅 WS 管理器调用）
  upsertQuote: (q: QuoteData) => void
  upsertL2Metrics: (m: Level2Metrics) => void
  upsertL2Aggregated: (d: Level2AggregatedDepth) => void
  upsertPosition: (p: PositionData) => void
  prependOrder: (o: OrderEventData) => void
  upsertStrategy: (s: StrategyStatusData) => void
  setStrategies: (list: StrategyStatusData[], complete?: boolean) => void
  setDashboard: (d: DashboardData | null) => void
  setSystemMetrics: (m: SystemMetrics | null) => void
  setRiskSummary: (r: RiskSummaryData | null) => void
  upsertAlgoOrder: (o: AlgoOrderData) => void
  setAlgoOrders: (list: AlgoOrderData[]) => void
  setConnected: (v: boolean) => void
  setConnectionError: (e: ConnectionErrorDetail | null) => void
  setSelectedInstrument: (id: string) => void
  setAccounts: (list: Array<AppState['accounts'][number]>) => void
  setActiveAccount: (id: string) => void
  setTradeChannel: (channel: string) => void
  setTradeChannelOptions: (options: TradeChannelOption[]) => void
  setLevel1WholeSubscribed: (v: boolean) => void
  setTradeChannelAvailability: (available: boolean, reason: string) => void
  setBackpressure: (paused: boolean, queueFill: number | null) => void
  setAuth: (authenticated: boolean, role: string, username: string) => void
  /** 标记后端鉴权探测结果（null 表示仍在探测） */
  setAuthRequired: (required: boolean | null) => void
  /**
   * 进入免认证模式：写入 WS 所需的 localStorage 影子会话，跳过 LoginPage，
   * 并触发 WS 重连（模块加载时因无影子而跳过的 connect）。
   */
  enterAuthDisabledMode: () => void
  logout: () => void
  pushAlert: (alert: AppState['alerts'][number]) => void
  clearAlerts: () => void
  // 色盲模式切换
  toggleColorblindMode: () => void
  // 批量替换（初始化时使用）
  replacePositions: (list: PositionData[]) => void
  setPositionsLoadFailed: (failed: boolean) => void
  replaceOrders: (list: OrderEventData[], complete?: boolean) => void
  replaceQuotes: (list: QuoteData[]) => void
  /** F-012 (2026-08-16): REST 快照合并语义 —— 保留已累积 quoteHistory，仅播种无历史标的。 */
  mergeQuotes: (list: QuoteData[]) => void
  // 全市场股票列表（容忍旧缓存格式：board/industry/share/is_st 缺失时填默认值）
  setInstruments: (
    instruments: Array<Pick<InstrumentBasic, 'id' | 'name' | 'market'> & Partial<InstrumentBasic>>,
    source: string,
  ) => void
  /** 按 id 合并补 instrument 的 total_share/float_share/name/industry 等字段;
   *  ``/api/instruments/enrich`` 拿到详情后调用, 不替换整个 Map. */
  patchInstruments: (
    updates: Array<Partial<InstrumentBasic> & { id: string }>,
  ) => void
}

const MAX_ORDERS = 2000
const MAX_ALERTS = 200
const SPARKLINE_BUFFER = 60  // ~60s 历史，sparkline 画 60 点已足够稠密

function pushRing(buf: number[], v: number | null | undefined): number[] {
  if (v == null || !Number.isFinite(v)) return buf
  const next = buf.length >= SPARKLINE_BUFFER ? buf.slice(1) : buf.slice()
  next.push(v)
  return next
}

function _warnAccountIdPersistFailure() {
  import('sonner').then(({ toast }) => {
    toast.warning('账户 ID 无法持久化（隐私模式或存储已满），刷新后将丢失账户上下文')
  }).catch(() => { /* noop */ })
}

// ACC-01 (24h 审计): 自动切换必须显式提示 —— 账户接口降级/部分返回时
// 静默落到另一账户是 fail-open 方向, 用户必须感知 (与持久化失败提示同款模式)。
function _warnAccountAutoSwitched(prevId: string | null, nextId: string) {
  import('sonner').then(({ toast }) => {
    toast.warning(`账户已自动切换: ${prevId || '(无)'} → ${nextId}（账户列表刷新后原账户不可用）`)
  }).catch(() => { /* noop */ })
}

import { clearAuthStorage } from '@/lib/jwt'
import { safeGetLs, safeSetLs, safeRemoveLs } from '@/lib/safeLs'

function readInitialAuth(): { authenticated: boolean; role: string; username: string } {
  try {
    if (typeof localStorage === 'undefined') return { authenticated: false, role: '', username: '' }
    const role = safeGetLs('hx_role') || ''
    const username = safeGetLs('hx_username') || ''
    // M15 修复：旧字段 hx_expires_in 存的是 TTL 长度（如 3600 秒），不会随时间过期；
    // 导致 HttpOnly cookie hx_token 实际过期后 localStorage 仍判定已登录，刷新页面
    // 跳过 LoginPage，主界面 useEffect 批量打 API 全部 401。新字段 hx_expires_at 是
    // 绝对过期 ms 时间戳，与 cookie 的 max_age 同步；过期后立即清掉 → 回 LoginPage。
    const expiresAtRaw = safeGetLs('hx_expires_at')
    const expiresAt = expiresAtRaw ? parseInt(expiresAtRaw, 10) : 0
    if (!username || !role) {
      clearAuthStorage()
      return { authenticated: false, role: '', username: '' }
    }
    if (!Number.isFinite(expiresAt) || expiresAt <= 0 || expiresAt <= Date.now()) {
      // 没有 hx_expires_at（旧版本残留或首次登录前）或已过期都视为未认证
      clearAuthStorage()
      return { authenticated: false, role: '', username: '' }
    }
    return { authenticated: true, role, username }
  } catch {
    return { authenticated: false, role: '', username: '' }
  }
}

const initialAuth = readInitialAuth()

function isValidPosition(p: PositionData): boolean {
  const q = Number(p.quantity)
  return p.quantity != null && q !== 0 && Number.isFinite(q)
}

/**
 * XFU-102 (2026-08-19) 快照 vs 在途增量 LWW 合并 —— replacePositions 与
 * setDashboard 共用。同键（标的+方向+账户）保留 timestamp_ns 较新者；快照未含
 * 的既有条目仅当其 ts 超过完整快照水位线时保留；同键含零量信号均独立比较时间。
 * 含坏行的快照只应用有效更新及零量信号，不凭缺席删除。
 * 空快照的清空语义由调用方处理。
 */
function mergePositionsSnapshot(current: PositionData[], list: unknown[]): PositionData[] {
  const accepted = list.filter((p): p is PositionData => isWirePosition(p) && typeof p.quantity === 'number')
  if (accepted.length === 0) return current
  // 坏行使快照失去完整性：好行仍更新，但缺席不能再证明其它持仓已清仓。
  const complete = accepted.length === list.length
  const keyOf = (p: PositionData) => `${p.instrument_id}|${p.side}|${p.account_id || 'default'}`
  const snapshotByKey = new Map<string, PositionData>()
  const byKey = new Map<string, PositionData>()
  let snapshotMaxTs = 0
  for (const p of accepted) {
    const ts = p.timestamp_ns ?? 0
    if (ts > snapshotMaxTs) snapshotMaxTs = ts
    const key = keyOf(p)
    const previous = snapshotByKey.get(key)
    if (!previous || ts >= (previous.timestamp_ns ?? 0)) snapshotByKey.set(key, p)
  }
  for (const p of snapshotByKey.values()) {
    if (isValidPosition(p)) byKey.set(keyOf(p), p)
  }
  for (const p of current) {
    const k = keyOf(p)
    const snapshot = snapshotByKey.get(k)
    const ts = p.timestamp_ns ?? 0
    if (snapshot) {
      // 包括零量信号：同键只比较自己的时间，不能借其它键更大时间戳清仓。
      if (ts > (snapshot.timestamp_ns ?? 0)) byKey.set(k, p)
    } else if (ts > snapshotMaxTs || !complete) {
      byKey.set(k, p)
    }
  }
  return Array.from(byKey.values())
}

export const useAppStore: UseBoundStore<StoreApi<AppState>> = create<AppState>()((set, get) => {
  // audit v11 P1: 每次 store 创建时重置 _flushSet, 防止 Vite HMR 后指向旧 store
  _flushSet = set as (updater: (state: AppState) => Partial<AppState>) => void
  return {
  quotes: new Map(),
  quoteHistory: new Map(),
  l2Metrics: new Map(),
  l2Aggregated: new Map(),
  positions: [],
  orders: [],
  strategies: [],
  dashboard: null,
  systemMetrics: null,
  riskSummary: null,
  riskSummaryUpdatedAt: 0,
  positionsLoadFailed: false,
  algoOrders: new Map(),
  cashHistory: [],
  cpuHistory: [],
  memHistory: [],
  latencyHistory: [],
  connected: false,
  connectionError: null,
  selectedInstrument: '',
  accounts: [],
  activeAccountId: (safeGetLs('hx_account') || ''),
  tradeChannel: (() => {
    const saved = safeGetLs('hx_trade_channel') || 'xtquant_miniqmt'
    // 发行终端首屏不得把旧 localStorage 的华鑫柜台当「当前链接」
    return saved === 'huaxin' ? 'xtquant_miniqmt' : saved
  })(),
  tradeChannelOptions: [
    { id: 'xtquant_miniqmt', label: '迅投 MiniQMT', description: '交易：大QMT；行情：MiniQMT（xtquant 双域，level1 全推）', requires_windows: true, is_default: true },
    { id: 'paper', label: '纸交易', description: '本地撮合，不发真实订单' },
  ],
  level1WholeSubscribed: false,
  tradeChannelAvailable: true,
  tradeChannelUnavailableReason: '',
  backpressurePaused: false,
  backpressureQueueFill: null,
  authenticated: initialAuth.authenticated,
  userRole: initialAuth.role,
  username: initialAuth.username,
  authRequired: null,
  alerts: [],
  lastDataUpdate: 0,
  colorblindMode: (() => {
    try { return safeGetLs('hx-colorblind') === 'true' } catch { return false }
  })(),
  instruments: new Map(),
  instrumentsLoaded: false,
  instrumentsSource: '',

  upsertQuote: (q) => {
    _pendingQuotes.set(q.instrument_id, q)
    if (!_batchScheduled) {
      _batchScheduled = true
      queueMicrotask(_flushQuotes)
    }
  },

  upsertL2Metrics: (m) => {
    _pendingL2Metrics.set(m.instrument_id, m)
    if (!_batchL2Scheduled) {
      _batchL2Scheduled = true
      queueMicrotask(_flushL2)
    }
  },

  upsertL2Aggregated: (d) => {
    _pendingL2Aggregated.set(d.instrument_id, d)
    if (!_batchL2Scheduled) {
      _batchL2Scheduled = true
      queueMicrotask(_flushL2)
    }
  },

  upsertPosition: (p) =>
    set((state) => {
      const idx = state.positions.findIndex(
        (x) =>
          x.instrument_id === p.instrument_id &&
          x.side === p.side &&
          (x.account_id || 'default') === (p.account_id || 'default'),
      )
      const qty = Number(p.quantity)
      if (qty === 0 || p.quantity == null || Number.isNaN(qty)) {
        if (idx >= 0) {
          const next = [...state.positions]
          next.splice(idx, 1)
          return { positions: next, lastDataUpdate: Date.now() }
        }
        return {}
      }
      const next = [...state.positions]
      if (idx >= 0) {
        next[idx] = { ...next[idx], ...p, quantity: qty }
      } else {
        next.push({ ...p, quantity: qty })
      }
      return { positions: next, lastDataUpdate: Date.now() }
    }),

  prependOrder: (o) =>
    set((state) => {
      const STATUS_RANK: Record<string, number> = {
        SUBMITTED: 0, ACCEPTED: 1, PARTIALLY_FILLED: 2,
        FILLED: 3, CANCELED: 4, REJECTED: 5, EXPIRED: 6,
      }
      const idx = state.orders.findIndex((x) => x.order_id === o.order_id)
      if (idx >= 0) {
        const existing = state.orders[idx]
        const existingRank = STATUS_RANK[existing.status] ?? -1
        const newRank = STATUS_RANK[o.status] ?? -1
        if (newRank < existingRank) {
          // audit v11 P1: 记录订单状态退化, 便于排查 WS 消息乱序问题
          console.warn(
            `[order_degradation] 订单 ${o.order_id} 状态退化: ${existing.status}(${existingRank}) → ${o.status}(${newRank}), 已丢弃`
          )
          return {}
        }
        const next = [...state.orders]
        next.splice(idx, 1)
        next.unshift(o)
        return { orders: next, lastDataUpdate: Date.now() }
      }
      const next = [o, ...state.orders]
      if (next.length > MAX_ORDERS) next.length = MAX_ORDERS
      return { orders: next, lastDataUpdate: Date.now() }
    }),

  upsertStrategy: (s) =>
    set((state) => {
      const idx = state.strategies.findIndex((x) => x.strategy_id === s.strategy_id)
      const next = [...state.strategies]
      if (idx >= 0) {
        next[idx] = { ...next[idx], ...s }
      } else {
        next.push(s)
      }
      return { strategies: next, lastDataUpdate: Date.now() }
    }),

  setStrategies: (list, complete = true) =>
    set((state) => {
      if (complete) return { strategies: list, lastDataUpdate: Date.now() }
      // 仅部分合法快照：好行可更新，坏行造成的缺席不能证明策略已移除。
      const byId = new Map(state.strategies.map((s) => [s.strategy_id, s]))
      for (const s of list) byId.set(s.strategy_id, { ...byId.get(s.strategy_id), ...s })
      return { strategies: Array.from(byId.values()), lastDataUpdate: Date.now() }
    }),
  setDashboard: (d) =>
    set((state) => {
      // R3-5 修复 (2026-06-23): WS 'dashboard' topic 推送原始 Engine metrics
      // (字段名 total_quotes / connected / active_strategies / cash / total_equity 等),
      // REST /api/dashboard 返回 get_dashboard_summary (字段名 quote_count /
      // position_count / pending_orders / total_pnl / order_buffer_size 等).
      // 旧实现直接替换 → WS 数据覆盖 REST 格式化数据 → position_count 变 undefined,
      // pending_orders / total_pnl 丢失 → 首页显示 'undefined' / '—'.
      // 改为 merge: WS 只更新 Engine 提供的字段, REST 字段保留不丢.
      const existing = state.dashboard
      if (!d) {
        return { dashboard: null, cashHistory: pushRing(state.cashHistory, null) }
      }
      if (!isWireRecord(d)) return {}
      // 如果 incoming 没有 engine 特有字段 (total_quotes), 视为 REST 完整数据, 直接替换.
      if (!('total_quotes' in d)) {
        return { dashboard: d as DashboardData, cashHistory: pushRing(state.cashHistory, (d as DashboardData)?.cash ?? null) }
      }
      // WS engine metrics: merge into existing dashboard.
      // `d` 经 `'total_quotes' in d` 收窄后,TS 仅推断出含 total_quotes 的交集类型,
      // 读取 balance / connected / trader_attached / strategies / positions 等
      // Engine 直销扩展字段会 TS2339;显式视作 EngineDashboardMetrics 后逐字段守卫读取。
      const eng = d as EngineDashboardMetrics
      const next: Record<string, unknown> = existing ? { ...existing } : ({} as Record<string, unknown>)
      if (typeof eng.total_quotes === 'number') next.quote_count = eng.total_quotes
      if (typeof eng.active_strategies === 'number') next.active_strategies = eng.active_strategies
      if (typeof eng.cash === 'number' && isFinite(eng.cash)) next.cash = eng.cash
      // BUG-XTA-107: available_cash = 真可用（不含挂单冻结）；cash 含冻结
      if (typeof eng.available_cash === 'number' && isFinite(eng.available_cash)) next.available_cash = eng.available_cash
      // DQ-XTA-8: 资金新鲜度时间戳（陈旧标注数据源）
      if (typeof eng.fund_as_of === 'number' && isFinite(eng.fund_as_of)) next.fund_as_of = eng.fund_as_of
      if (typeof eng.total_equity === 'number' && isFinite(eng.total_equity)) next.total_equity = eng.total_equity
      if (typeof eng.balance === 'number' && isFinite(eng.balance)) next.balance = eng.balance
      // R3-5 (2026-06-23): position_count 从 Engine 直销持仓快照推送到 WS,
      // 覆盖 REST 旧值 (REST 从 DataStore._positions 读, 依赖 NT PositionEvent).
      if (typeof eng.position_count === 'number' && eng.position_count >= 0) next.position_count = eng.position_count
      if (eng.quote_channel && typeof eng.quote_channel === 'object') next.quote_channel = eng.quote_channel
      if (typeof eng.connected === 'boolean') next.connected = eng.connected
      if (typeof eng.trader_attached === 'boolean') next.trader_attached = eng.trader_attached
      // R3-5 (2026-06-23): unrealized_pnl 从 Engine 直销持仓快照直推.
      if (typeof eng.unrealized_pnl === 'number' && isFinite(eng.unrealized_pnl)) next.unrealized_pnl = eng.unrealized_pnl
      // strategy 统计 (总注册数)
      if (typeof eng.strategies === 'number' && next.active_strategies == null) {
        next.active_strategies = eng.strategies
      }
      // R3-5 (2026-06-23): positions 数组从 Engine 直销持仓快照直推,
      // 同时更新 positions store (替换 NT PositionEvent 依赖).
      const result: Record<string, unknown> = {
        dashboard: next as unknown as DashboardData,
        cashHistory: pushRing(state.cashHistory, typeof eng.cash === 'number' && isFinite(eng.cash) ? eng.cash : null),
      }
      if (Array.isArray(eng.positions)) {
        // T3 审计 (2026-09-15): 旧实现整表替换 + WS 批处理跨类型派发, 较旧
        // dashboard 快照可回退同批/更早已应用的 position_update 增量 (F4 平仓取
        // 陈旧数量) —— 换 XFU-102 同款 LWW 合并; 引擎空快照 = 显式清空 (F-004 同语义)。
        // 原始空数组才表示清空；非空坏行的完整性由公共合并入口判断。
        if (eng.positions.length === 0) {
          result.positions = state.positions.length === 0 ? state.positions : []
        } else {
          result.positions = mergePositionsSnapshot(state.positions, eng.positions)
        }
      }
      return result
    }),
  setSystemMetrics: (m) =>
    set((state) => ({
      systemMetrics: m,
      cpuHistory: pushRing(state.cpuHistory, m?.cpu_percent ?? null),
      memHistory: pushRing(state.memHistory, m?.memory_rss_mb ?? null),
      latencyHistory: pushRing(
        state.latencyHistory,
        m?.latency_p99_ns != null ? m.latency_p99_ns / 1000 : null,  // 存 μs 单位
      ),
    })),
  setRiskSummary: (r) => {
    if (r !== null && !isWireRiskSummary(r)) return
    set({ riskSummary: r, riskSummaryUpdatedAt: r ? Date.now() : 0, lastDataUpdate: Date.now() })
  },
  upsertAlgoOrder: (o) =>
    set((state) => {
      const next = new Map(state.algoOrders)
      next.set(o.id, o)
      return { algoOrders: next, lastDataUpdate: Date.now() }
    }),
  // REST 全量快照校正：mount / WS 重连后调用，清掉 WS 推送期间已删除/过期的条目
  setAlgoOrders: (list) =>
    set({ algoOrders: new Map(list.map((o) => [o.id, o])), lastDataUpdate: Date.now() }),
  setConnected: (v) => set({ connected: v }),
  setConnectionError: (e) => set({ connectionError: e }),
  setSelectedInstrument: (id) => set({ selectedInstrument: id }),
  setAccounts: (list) => set((state) => {
    const next: Partial<AppState> = { accounts: list }
    // F-019 (2026-08-16): 旧实现仅在 activeAccountId 为空时选第一个 —— 账户列表替换后
    // activeAccountId 可能悬空指向已移除账户，后续 API 带失效 X-Account-Id 全部 403/空数据。
    if (!state.activeAccountId && list.length > 0) {
      next.activeAccountId = list[0].id
      // R34-01：safeSetLs 返回 false（privacy mode / quota）→ authHeaders 后续读不到 hx_account
      // → 所有 API 请求缺 X-Account-Id → 后端按"未指定账户"处理（数据为空或 403）。
      // 必须显式 toast.warning 让用户感知，否则会沉默地破坏整个交易流程。
      if (!safeSetLs('hx_account', list[0].id)) {
        _warnAccountIdPersistFailure()
      }
    } else if (list.length > 0 && !list.some((a) => a.id === state.activeAccountId)) {
      // ACC-01 (24h 审计): 自动切换必须显式提示, 防下单/资金操作无感知落到另一账户。
      _warnAccountAutoSwitched(state.activeAccountId, list[0].id)
      next.activeAccountId = list[0].id
      if (!safeSetLs('hx_account', list[0].id)) {
        _warnAccountIdPersistFailure()
      }
    } else if (list.length === 0) {
      next.activeAccountId = ''
      // XTFE-015 (2026-08-17): 账户列表为空时本地 hx_account 仍残留悬空 id, authHeaders
      // 继续携带 X-Account-Id, 后端按不存在账户处理 (数据为空或 403) — 同步清除
      safeRemoveLs('hx_account')
    }
    return next
  }),
  setActiveAccount: (id) => {
    // R34-01：见 setAccounts 注释 — hx_account 落盘失败会让 authHeaders 缺 X-Account-Id，
    // 沉默破坏后续所有 API 请求；必须显式提示用户。
    if (!safeSetLs('hx_account', id)) {
      _warnAccountIdPersistFailure()
    }
    set({ activeAccountId: id })
    // 后端账户切换由调用方组件负责(AccountSwitcher 调
    // fetchWithAuth('/api/accounts/switch'),已含 401 踢登)。此处只更新本地状态。
    // kimi-k2.7 审计 #1:原先这里又打 POST /api/accounts/{id}/activate,但后端只注册了
    // /api/accounts/switch(无 /activate)→ 每次切换都多发一个必然 404 的请求并弹误导用户
    // 的「账户切换请求返回 404」warning(真实切换其实已由组件的 /switch 完成)。删除该冗余。
  },
  setTradeChannel: (channel) => {
    const next = resolveTradeChannelId(channel)
    safeSetLs('hx_trade_channel', next)
    set({ tradeChannel: next })
  },
  setTradeChannelOptions: (options) =>
    set({ tradeChannelOptions: withoutFrozenTradeChannels(options) }),
  setLevel1WholeSubscribed: (v) => set({ level1WholeSubscribed: v }),
  setTradeChannelAvailability: (available, reason) => set({ tradeChannelAvailable: available, tradeChannelUnavailableReason: reason }),
  setBackpressure: (paused, queueFill) => set({ backpressurePaused: paused, backpressureQueueFill: queueFill }),
  setAuth: (authenticated, role, username) => set({ authenticated, userRole: role, username }),
  setAuthRequired: (required) => set({ authRequired: required }),
  enterAuthDisabledMode: () => {
    // 影子会话：供 WS 的 hx_username 检查与刷新后 readInitialAuth 快速通过；
    // 标记 hx_auth_mode=disabled，后端重新开启鉴权时探测逻辑会清掉，避免误跳过登录。
    safeSetLs('hx_auth_mode', 'disabled')
    // 与后端 unauthenticated_session_user 对齐：开发期关鉴权 = 登录后 admin 同权
    safeSetLs('hx_role', 'admin')
    safeSetLs('hx_username', 'anonymous')
    safeSetLs('hx_expires_at', String(Date.now() + 365 * 24 * 3600 * 1000))
    set({
      authenticated: true,
      userRole: 'admin',
      username: 'anonymous',
      authRequired: false,
    })
    // O-1 消解：不再动态 import websocket，发事件由 sessionWiring 调 forceReconnect
    emitSessionEvent('auth-disabled')
  },
  logout: () => {
    const wasAuthDisabled = get().authRequired === false
    // M13：先调后端 ``/api/auth/logout`` 让 HttpOnly cookie 被 ``Set-Cookie: hx_token=;``
    // 显式清除并把 jti 加入吊销列表；网络失败也不阻断本地登出（cookie 会自然过期）。
    // D-010: 失败重试一次——断网/进程被杀时后端收不到 logout，jti 不吊销、
    // HttpOnly cookie 残留至 TTL。保留 fire-and-forget 语义，仅加一次延迟重试。
    const requestLogout = (attempt: number) => {
      const retryOnce = () => {
        if (attempt < 1) setTimeout(() => requestLogout(attempt + 1), 1000)
      }
      fetch(apiUrl('/api/auth/logout'), { method: 'POST', credentials: 'include' })
        .then((res) => {
          // AD-010 (PR3425 审计尾巴): fetch 对 HTTP 5xx 是 resolve——后端存活但 logout
          // 处理 500(如吊销存储瞬时故障)时 jti 不吊销, 与断网同后果, 同样重试一次。
          if (!res.ok) retryOnce()
        })
        .catch(retryOnce)
    }
    requestLogout(0)
    clearAuthStorage()
    safeRemoveLs('hx_session_start')
    safeRemoveLs('hx-last-activity')
    // O-1 消解：WS 关停 + 连接 toast 去重 flag 重置统一走事件，
    // 由 sessionWiring 绑定，app 不再反向 import websocket/useConnectionToast
    emitSessionEvent('logout')
    // P1-5 (2026-07-23): 登出清空回测 store, 防止账号切换后结果/进度/日志残留
    import('./backtestDataStore').then(({ useBacktestDataStore }) => {
      useBacktestDataStore.getState().reset()
    }).catch(() => { /* noop */ })
    // P1-1 二期: 同步清空 UI 会话态 (选中任务/向导/确认框等)
    import('./backtestUiStore').then(({ useBacktestUiStore }) => {
      useBacktestUiStore.getState().reset()
    }).catch(() => { /* noop */ })
    // 免认证模式下「登出」不应落到 LoginPage（后端根本不要求登录）——清完状态后立刻重回匿名会话
    if (wasAuthDisabled) {
      set({
        positions: [],
        orders: [],
        strategies: [],
        dashboard: null,
        systemMetrics: null,
        cashHistory: [],
        cpuHistory: [],
        memHistory: [],
        latencyHistory: [],
        connected: false,
        connectionError: null,
        quotes: new Map(),
        quoteHistory: new Map(),
        l2Metrics: new Map(),
        l2Aggregated: new Map(),
        // XTFE-013/014 (2026-08-17): 算法单/风控摘要/全推订阅态同属会话态, 登出漏清
        // 会残留上一账号数据 (与 P1-5 清空回测 store 同族); level1 订阅态重连后重建
        algoOrders: new Map(),
        riskSummary: null,
        riskSummaryUpdatedAt: 0,
        positionsLoadFailed: false,
        // XFU-130 (P-cand-14): 登出清活跃账户 id（配合 jwt.clearAuthStorage 清 hx_account）
        activeAccountId: '',
        level1WholeSubscribed: false,
        alerts: [],
      })
      get().enterAuthDisabledMode()
      return
    }
    set({
      authenticated: false,
      userRole: '',
      username: '',
      authRequired: true,
      positions: [],
      orders: [],
      strategies: [],
      dashboard: null,
      systemMetrics: null,
      cashHistory: [],
      cpuHistory: [],
      memHistory: [],
      latencyHistory: [],
      connected: false,
      connectionError: null,
      quotes: new Map(),
      quoteHistory: new Map(),
      l2Metrics: new Map(),
      l2Aggregated: new Map(),
      // XTFE-013/014: 算法单/风控摘要/全推订阅态同属会话态, 登出漏清会残留上一账号数据
      algoOrders: new Map(),
      riskSummary: null,
      riskSummaryUpdatedAt: 0,
      positionsLoadFailed: false,
      activeAccountId: '',
      level1WholeSubscribed: false,
      alerts: [],
    })
  },
  pushAlert: (alert) =>
    set((state) => {
      // 5s 内同 level+title+message 视为重复；若新告警有 id，则 id 也参与匹配（带 id 表示明确同源）
      const filtered = state.alerts.filter((a) => {
        const sameContent =
          a.level === alert.level &&
          a.title === alert.title &&
          a.message === alert.message &&
          Math.abs(a.timestamp - alert.timestamp) <= 5000
        if (!sameContent) return true
        if (alert.id && a.id && alert.id !== a.id) return true
        return false
      })
      const next = [alert, ...filtered]
      if (next.length > MAX_ALERTS) next.length = MAX_ALERTS
      return { alerts: next }
    }),
  clearAlerts: () => set({ alerts: [] }),
  toggleColorblindMode: () =>
    set((state) => {
      const next = !state.colorblindMode
      safeSetLs('hx-colorblind', String(next))
      return { colorblindMode: next }
    }),

  replacePositions: (list) =>
    set((state) => {
      // XFU-102 (2026-08-19, 复审返工): 快照与在途 WS 增量按 timestamp_ns 合并 ——
      // fetchInitialData 的 Promise.allSettled 窗口（最慢请求可达秒级）内先到的
      // position_update 增量若被 t_req 快照整表覆盖，数量回退。合并体抽
      // mergePositionsSnapshot (T3 2026-09-15, 与 setDashboard 共用单一实现)。
      // 空快照 = 显式清空信号（F-004 BC follower 清空广播 / 引擎重启 clear_all）
      // —— 无条件清空不走合并（否则清空变 no-op → 幽灵滞留, 复审问题 2）。
      if (list.length === 0) {
        if (state.positions.length === 0) return {}
        return { positions: [], lastDataUpdate: Date.now() }
      }
      const positions = mergePositionsSnapshot(state.positions, list)
      if (positions === state.positions) return state
      return { positions, lastDataUpdate: Date.now() }
    }),
  setPositionsLoadFailed: (failed) => set({ positionsLoadFailed: failed }),
  replaceOrders: (list, complete = true) =>
    set((state) => {
      // XFU-102 (2026-08-19, 复审返工): 同 replacePositions —— 整表覆盖会丢
      // [t_req, t_resp] 窗口内的 order_event 增量（撤单被回退成挂单=僵尸委托、
      // 新单直接消失）。REST /api/orders 每事件一行 newest-first, 同 id 多行须
      // 取 timestamp_ns 最新（后写无比较会保留最旧事件行, 复审问题 1）;
      // 空快照 = 显式清空信号不走合并（F-004）。
      if (list.length === 0) {
        if (state.orders.length === 0) return {}
        return { orders: [], lastDataUpdate: Date.now() }
      }
      const byId = new Map<string, OrderEventData>()
      let snapshotMaxTs = 0
      for (const o of list) {
        if (!o?.order_id) continue
        const ts = o.timestamp_ns ?? 0
        if (ts > snapshotMaxTs) snapshotMaxTs = ts
        const prev = byId.get(o.order_id)
        if (!prev || ts > (prev.timestamp_ns ?? 0)) byId.set(o.order_id, o)
      }
      const freshLocals: OrderEventData[] = []
      for (const o of state.orders) {
        if (!o?.order_id) continue
        const prev = byId.get(o.order_id)
        if (prev) {
          if ((o.timestamp_ns ?? 0) > (prev.timestamp_ns ?? 0)) byId.set(o.order_id, o)
        } else if ((o.timestamp_ns ?? 0) > snapshotMaxTs || !complete) {
          // 广播过滤坏行后仅能交付有效更新，不能以其余键缺席回收旧订单。
          freshLocals.push(o)
        }
      }
      // 部分快照溢出时优先交付有效输入，不能被缺席旧项挤出容量。
      const merged = !complete && freshLocals.length + byId.size > MAX_ORDERS
        ? [...Array.from(byId.values()), ...freshLocals]
        : [...freshLocals, ...Array.from(byId.values())]
      if (merged.length > MAX_ORDERS) merged.length = MAX_ORDERS
      return { orders: merged, lastDataUpdate: Date.now() }
    }),
  replaceQuotes: (list) =>
    set(() => {
      const next = new Map<string, QuoteData>()
      const nextHist = new Map<string, number[]>()
      for (const q of list) {
        next.set(q.instrument_id, q)
        if (q.last_price != null && Number.isFinite(q.last_price)) {
          nextHist.set(q.instrument_id, [q.last_price])
        }
      }
      return { quotes: next, quoteHistory: nextHist, lastDataUpdate: Date.now() }
    }),

  mergeQuotes: (list) =>
    set((state) => {
      const nextQuotes = new Map(state.quotes)
      const nextHist = new Map(state.quoteHistory)
      for (const q of list) {
        if (!q?.instrument_id) continue
        const existing = nextQuotes.get(q.instrument_id)
        nextQuotes.set(
          q.instrument_id,
          existing
            ? {
                ...existing,
                ...Object.fromEntries(Object.entries(q).filter(([, v]) => v !== null && v !== undefined)),
              }
            : q,
        )
        if (!nextHist.has(q.instrument_id) && q.last_price != null && Number.isFinite(q.last_price)) {
          nextHist.set(q.instrument_id, [q.last_price])
        }
      }
      return { quotes: nextQuotes, quoteHistory: nextHist, lastDataUpdate: Date.now() }
    }),

  setInstruments: (instruments, source) =>
    set(() => {
      const map = new Map<string, InstrumentBasic>()
      // 兼容旧响应（Service Worker 可能缓存 v1 三字段格式）：board/industry/share 给默认值。
      for (const raw of instruments) {
        const inst: InstrumentBasic = {
          id: raw.id,
          name: raw.name,
          market: raw.market,
          board: raw.board ?? 'MAIN',
          industry: raw.industry ?? '',
          total_share: raw.total_share ?? 0,
          float_share: raw.float_share ?? 0,
          is_st: raw.is_st ?? false,
        }
        map.set(inst.id, inst)
      }
      return {
        instruments: map,
        instrumentsLoaded: true,
        instrumentsSource: source,
        lastDataUpdate: Date.now(),
      }
    }),

  patchInstruments: (updates) =>
    set((state) => {
      if (!updates || updates.length === 0) return {}
      const next = new Map(state.instruments)
      let touched = 0
      for (const u of updates) {
        const prev = next.get(u.id)
        if (!prev) continue
        const merged: InstrumentBasic = {
          ...prev,
          // 名字仅在新值非空时覆盖, 防止 xtdata detail 返回 "" 把已有名字洗掉
          name: u.name && u.name.trim() ? u.name : prev.name,
          industry: u.industry ?? prev.industry,
          total_share: u.total_share != null && u.total_share > 0 ? u.total_share : prev.total_share,
          float_share: u.float_share != null && u.float_share > 0 ? u.float_share : prev.float_share,
          board: u.board ?? prev.board,
          is_st: u.is_st ?? prev.is_st,
        }
        next.set(u.id, merged)
        touched += 1
      }
      if (touched === 0) return {}
      return { instruments: next, lastDataUpdate: Date.now() }
    }),
  }
})
