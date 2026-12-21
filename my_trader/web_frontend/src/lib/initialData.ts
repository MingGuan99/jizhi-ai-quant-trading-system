import { useAppStore } from '@/stores/app'
import { authHeaders, apiUrl } from '@/lib/auth'
import { emitSessionEvent } from '@/lib/sessionBus'
import { DEFAULT_WATCHLIST, loadWatchlistInstruments } from '@/lib/watchlist'
import { registerInstrumentNames } from '@/lib/format'
import type { QuoteData, PositionData, OrderEventData, StrategyStatusData, DashboardData, SystemMetrics, InstrumentBasic } from '@/types'

const REQUIRED_QUOTE_PRICE_FIELDS = [
  'bid_price', 'ask_price', 'last_price', 'open', 'high', 'low',
  'pre_close', 'upper_limit', 'lower_limit',
] as const
const REQUIRED_QUOTE_ARRAY_FIELDS = ['bid_prices', 'ask_prices', 'bid_sizes', 'ask_sizes'] as const

function isFiniteNumber(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value)
}

function isNullableFiniteNumber(value: unknown): value is number | null {
  return value === null || isFiniteNumber(value)
}

/**
 * REST-005：/api/quotes 的 map 键和记录身份必须一致，且前端真实消费者依赖的
 * 字段必须保持后端 wire 类型。非法记录被隔离，不得污染行情 store。
 */
export function decodeQuoteMap(payload: unknown): QuoteData[] {
  if (payload === null || typeof payload !== 'object' || Array.isArray(payload)) return []
  const quotes: QuoteData[] = []
  for (const [key, raw] of Object.entries(payload)) {
    if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) continue
    const quote = raw as Record<string, unknown>
    if (quote.instrument_id !== key || typeof quote.instrument_id !== 'string' || quote.instrument_id.length === 0) continue
    // Nautilus QuoteTick 只携带 InstrumentId 时，wire 合同允许 exchange 为空；
    // 真实消费者会按标的后缀推断交易所，不能在首屏静默丢弃该行情。
    if (typeof quote.exchange !== 'string') continue
    if (!isFiniteNumber(quote.volume) || !Number.isInteger(quote.timestamp_ns)) continue
    if (!REQUIRED_QUOTE_PRICE_FIELDS.every((field) => isNullableFiniteNumber(quote[field]))) continue
    if (!REQUIRED_QUOTE_ARRAY_FIELDS.every((field) => {
      const value = quote[field]
      return Array.isArray(value) && value.every(isFiniteNumber)
    })) continue
    if (quote.num_trades !== undefined && (!isFiniteNumber(quote.num_trades) || !Number.isInteger(quote.num_trades))) continue
    if (quote.lot_size !== undefined && quote.lot_size !== null && (!isFiniteNumber(quote.lot_size) || !Number.isInteger(quote.lot_size))) continue
    if (quote.name !== undefined && quote.name !== null && typeof quote.name !== 'string') continue
    if (quote.tick_size !== undefined && quote.tick_size !== null && !isFiniteNumber(quote.tick_size)) continue
    quotes.push(quote as unknown as QuoteData)
  }
  return quotes
}

async function fetchJSON<T>(url: string, signal?: AbortSignal): Promise<T | null> {
  try {
    const res = await fetch(apiUrl(url), { headers: await authHeaders(), credentials: 'include', signal })
    // 与 lib/auth.ts 一致：401 交给 sessionWiring 判定（续期竞态 / 复核当前凭证后才登出），
    // 不在此直接登出。403 = 权限不够（viewer 拿 admin 数据），个别端点失败不该把整个会话踢掉。
    if (res.status === 401) {
      emitSessionEvent('unauthorized')
      return null
    }
    if (res.status === 403) {
      if (import.meta.env.DEV) console.warn(`[fetchJSON] ${url} forbidden (403)`)
      return null
    }
    if (!res.ok) {
      if (import.meta.env.DEV) console.warn(`[fetchJSON] ${url} returned ${res.status}`)
      throw new Error(`HTTP ${res.status}`)
    }
    return (await res.json()) as T
  } catch (err) {
    // PR-1 G6：AbortError 必须抛出（计入 anyFailed → 触发重试），
    // 否则被 abort 的批量请求会静默吞成 fulfilled(null) 且永不重试。
    if (err instanceof Error && err.name === 'AbortError') {
      throw err
    }
    if (err instanceof TypeError || (err instanceof Error && err.message.startsWith('HTTP '))) {
      throw err
    }
    return null
  }
}

let _fetchInProgress = false
let _fetchRetryCount = 0
const MAX_FETCH_RETRIES = 5
let _activeController: AbortController | null = null
/** F-011 (2026-08-16): 互斥期间的调用不丢弃 —— 标记待补拉，锁释放后自动再拉一轮。 */
let _fetchPending = false

export function resetFetchRetryCount(): void {
  _fetchRetryCount = 0
}

type SubscriptionOptions = { signal?: AbortSignal }

export async function subscribeInstruments(instruments: string[], options?: SubscriptionOptions): Promise<boolean> {
  if (instruments.length === 0) return true
  try {
    const res = await fetch(apiUrl('/api/quotes/subscribe'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      body: JSON.stringify({ instruments }),
      ...(options?.signal ? { signal: options.signal } : {}),
    })
    // 与上方 fetchJSON 一致：401 交给 sessionWiring 判定，不直接登出。
    // 自选股订阅每 120s 一轮，与 20 分钟静默续期同相位：续期撤销旧 jti 的同一刻
    // 带旧凭证的订阅必 401，旧实现在此直接 logout，绕过续期竞态判定与会话复核，
    // 是「每 20 分钟被踢回登录页」的确定性触发点（2026-11-24）。
    // 403（权限不够）只让本请求失败，不踢整个会话。
    if (res.status === 401) {
      emitSessionEvent('unauthorized')
      return false
    }
    return res.ok
  } catch {
    return false
  }
}

export async function unsubscribeInstruments(instruments: string[], options?: SubscriptionOptions): Promise<boolean> {
  if (instruments.length === 0) return true
  try {
    const res = await fetch(apiUrl('/api/quotes/unsubscribe'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      body: JSON.stringify({ instruments }),
      ...(options?.signal ? { signal: options.signal } : {}),
    })
    if (res.status === 401) {
      emitSessionEvent('unauthorized')
      return false
    }
    return res.ok
  } catch {
    return false
  }
}

/** 取消正在进行的初始数据 fetch（供 useEffect cleanup 调用） */
export function abortFetch(): void {
  if (_activeController) {
    _activeController.abort()
    _activeController = null
  }
}

/** 把 Watchlist + 持仓标的喂进 Engine watch-list, 让 _on_quote 不再被早期过滤
 *  丢弃, quote_channel.emit_count 立刻 > 0 → 前端 ConnectionBanner 的
 *  "Engine 未推送行情" 立即消失。失败静默, 不阻断登录后初始化流程。
 *  最多 100 只 (后端 _MAX_SUBSCRIBE_BATCH); 优先 Watchlist, 不够再补 DEFAULT. */
async function _ensureInitialSubscription(positions: PositionData[]): Promise<void> {
  const ids = new Set<string>()
  for (const inst of loadWatchlistInstruments()) ids.add(inst)
  for (const p of positions) {
    if (p?.instrument_id) ids.add(p.instrument_id)
  }
  if (ids.size === 0) {
    for (const inst of DEFAULT_WATCHLIST) ids.add(inst)
  }
  const instruments = Array.from(ids).slice(0, 100)
  if (instruments.length === 0) return
  const ok = await subscribeInstruments(instruments)
  if (!ok && import.meta.env.DEV) console.warn('[initialData] subscribe failed')
}

export async function fetchInitialData(): Promise<void> {
  if (_fetchInProgress) {
    // F-011: 旧实现静默 return —— 重连场景 ws-authenticated 与 ws-snapshot-loaded 双触发时，
    // 第二轮的快照校正被互斥锁吞掉且永不补拉。改为标记 pending，锁释放后补拉。
    _fetchPending = true
    return
  }
  _fetchInProgress = true
  try {
    const store = useAppStore.getState()
    if (!store.authenticated) return

  const controller = new AbortController()
  _activeController = controller

  const results = await Promise.allSettled([
    fetchJSON<Record<string, QuoteData>>('/api/quotes', controller.signal),
    fetchJSON<PositionData[]>('/api/positions', controller.signal),
    fetchJSON<OrderEventData[]>('/api/orders?limit=500', controller.signal),
    fetchJSON<StrategyStatusData[]>('/api/strategies', controller.signal),
    fetchJSON<DashboardData>('/api/dashboard', controller.signal),
    fetchJSON<SystemMetrics>('/api/system/metrics', controller.signal),
    fetchJSON<{ accounts: Array<{ id: string; name: string }> }>('/api/accounts', controller.signal),
    fetchJSON<{ instruments: InstrumentBasic[]; total: number; source: string }>('/api/instruments/list', controller.signal),
  ])

  if (!useAppStore.getState().authenticated) {
    controller.abort()
    return
  }

  const [quotesResult, positionsResult, ordersResult, strategiesResult, dashboardResult, metricsResult, accountsResult] = results

  if (quotesResult.status === 'fulfilled' && quotesResult.value) {
    useAppStore.getState().mergeQuotes(decodeQuoteMap(quotesResult.value))
  }

  let _positionsForSubscribe: PositionData[] = []
  if (positionsResult.status === 'fulfilled' && positionsResult.value != null) {
    const positions = Array.isArray(positionsResult.value) ? positionsResult.value.filter((p) => p?.instrument_id) : []
    useAppStore.getState().replacePositions(positions)
    useAppStore.getState().setPositionsLoadFailed(false)
    _positionsForSubscribe = positions
  } else {
    // XFU-128 (P-cand-8): 拉取失败与真空仓区分 —— 旧实现失败时保持 [] 且空态
    // 文案「没有任何持仓记录」把加载失败表述成事实空仓（危险方向误导）
    useAppStore.getState().setPositionsLoadFailed(true)
  }

  if (ordersResult.status === 'fulfilled' && ordersResult.value != null) {
    const orders = Array.isArray(ordersResult.value) ? ordersResult.value.filter((o) => o?.order_id) : []
    useAppStore.getState().replaceOrders(orders)
  }

  if (strategiesResult.status === 'fulfilled' && strategiesResult.value != null) {
    const strategies = Array.isArray(strategiesResult.value) ? strategiesResult.value.filter((s) => s?.strategy_id) : []
    useAppStore.getState().setStrategies(strategies)
  }

  if (dashboardResult.status === 'fulfilled' && dashboardResult.value) {
    useAppStore.getState().setDashboard(dashboardResult.value)
  }

  if (metricsResult.status === 'fulfilled' && metricsResult.value) {
    useAppStore.getState().setSystemMetrics(metricsResult.value)
  }

  if (accountsResult.status === 'fulfilled' && accountsResult.value?.accounts) {
    useAppStore.getState().setAccounts(accountsResult.value.accounts)
  }

  const instrumentsResult = results[7]
  if (instrumentsResult.status === 'fulfilled' && instrumentsResult.value?.instruments) {
    // V10 (2026-08-07): console 输出补 DEV 保护, 生产构建不再泄露内部加载细节
    if (import.meta.env.DEV) console.log(`[initialData] ✅ 加载 ${instrumentsResult.value.instruments.length} 只股票 (source: ${instrumentsResult.value.source})`) // xt-pattern: XP-012
    useAppStore.getState().setInstruments(instrumentsResult.value.instruments, instrumentsResult.value.source)
    // 全站名称显示（getInstrumentName）与名称表同源：整表加载成功即重建登记；加载失败保留上一份。
    registerInstrumentNames(instrumentsResult.value.instruments, { replace: true })
  } else {
    const err = instrumentsResult.status === 'rejected' ? String(instrumentsResult.reason) : '空数据'
    if (import.meta.env.DEV) console.warn(`[initialData] ⚠️ 全市场股票列表加载失败: ${err}`)
    useAppStore.getState().setInstruments([], 'error')
  }
  const anyFailed = results.some(r => r.status === 'rejected')
  if (anyFailed && useAppStore.getState().authenticated && _fetchRetryCount < MAX_FETCH_RETRIES) {
    _fetchRetryCount++
    setTimeout(() => fetchInitialData(), 5000)
  }
  if (!anyFailed) {
    _fetchRetryCount = 0
  }
  // 主动把 Watchlist + 持仓喂进 Engine watch-list, 否则 NautilusBridgeActor._on_quote
  // 会因 watch-list 为空把所有 quote 早期丢弃, 前端 ConnectionBanner 一直显示
  // "Engine 未推送行情". 失败静默, 不影响登录后初始化。
  await _ensureInitialSubscription(_positionsForSubscribe)
  } finally {
    _fetchInProgress = false
    _activeController = null
    // F-011: 锁释放后补拉被互斥吞掉的校正请求（如重连场景的 snapshot 校正）
    if (_fetchPending) {
      _fetchPending = false
      if (useAppStore.getState().authenticated) {
        void fetchInitialData()
      }
    }
  }
}
