import type {
  AlgoOrderData,
  ConnectionErrorCode,
  DashboardData,
  Level2AggregatedDepth,
  Level2Metrics,
  OrderEventData,
  PositionData,
  QuoteData,
  RiskSummaryData,
  StrategyStatusData,
  SystemMetrics,
} from '@/types'
import type { WfSegment, GridComboResult, BacktestJob } from '@/types/backtest'
import type { TradeChannelSnapshot } from '@/types/tradeChannel'
import { useAppStore } from './app'
import { pendingSessionRefresh, inSessionRotationGrace } from '@/lib/sessionRefreshFlight'
import { verifyCurrentSession } from '@/lib/sessionVerify'
import { captureMessage } from '@/lib/sentry'
import { getIsTauri } from '@/lib/tauri'
import { emitSessionEvent } from '@/lib/sessionBus'
import { safeRemoveLs } from '@/lib/safeLs'
// F7 修复 (2026-08-07)：kline_bar_bus 是零依赖叶子模块，静态 import 即可。
// 旧实现每条 kline_update 都 dynamic import(...).then(...)，1Hz×N 标的下
// 微任务空转，且 bar 派发被推迟一个 microtask（同 tick 内图表可能少刷一帧）。
import { emitKlineBar } from '@/lib/kline-bar-bus'
// K2-016：录制接线。lib/replay 为零依赖叶子模块（仅 idb），静态 import 无循环依赖；
// 热路径仅一次布尔判断，非录制状态下开销为 O(1)。
import { isRecording, recordFrame } from '@/lib/replay'
import { resolveTradeChannelId, withoutFrozenTradeChannels } from '@/lib/tradeChannel'
import { isConsumableWsPayload, isWireOrder, isWirePosition, isWireQuote, isWireRecord, isWireStrategy } from '@/lib/wirePayload'
import { WS_MESSAGE_TYPES } from '@/types/wire-generated'

function _devWarn(msg: string, ...rest: unknown[]): void {
  if (import.meta.env.DEV) console.warn(msg, ...rest)
}
function _devError(msg: string, ...rest: unknown[]): void {
  if (import.meta.env.DEV) console.error(msg, ...rest)
}

const _unknownTypeReported = new Set<string>()
let _unknownTypeLastReport = 0
const _unknownEnvelopeReported = new Set<string>()
let _unknownEnvelopeLastReport = 0

// ── 消息批处理常量 ────────────────────────────────────────────────────────────
const BATCH_FLUSH_THRESHOLD = 100

/**
 * WebSocket 单例管理器（页面级生命周期）
 *
 * 设计要点：
 *  - 模块层单例：第一次 import 即创建；页面 beforeunload 时统一销毁
 *  - **不绑定到 React 组件生命周期**：避免 StrictMode/HMR 双 mount 把刚开的 socket 关掉
 *  - 旧 socket 的 onopen/onclose 仅在仍是 `this.ws` 时生效，杜绝 race
 *  - quotes/orders/positions/strategies/dashboard 五条事件流 → Zustand store
 *  - **消息批处理**：高频行情推送使用 16ms 窗口合并，减少 React 重渲染次数
 *
 *  - **多窗口单例（leader / follower）**：用 Web Locks API 在所有 Tauri 子窗口间
 *    选一个 leader，只有 leader 跑真实 WS；follower 通过 BroadcastChannel 收事件、
 *    不占用服务器连接。leader 关闭后 lock 释放，下一个等待者自动晋升 → n 屏只
 *    占 1 条 WS 连接（顶级桌面标配）。
 *    BroadcastChannel 频道名 ``BC_NAME``。Web Locks 不可用则全部退化为各自 WS。
 */

const HEARTBEAT_INTERVAL = 30_000
const HEARTBEAT_TIMEOUT = 10_000
const INITIAL_DELAY = 3_000
const MAX_DELAY = 60_000
// M-25: 最大重连次数，超过后停止自动重连
const MAX_RECONNECT_ATTEMPTS = 50

// Leader 选举心跳：Leader 每 1s 广播，Follower 3s 无心跳则触发重新选举。
// F-007 (2026-08-16): 超时从 3s 放宽到 90s —— 浏览器对后台标签页 setInterval 节流
// 到约 1 次/分钟，3s 阈值会让「leader 切到后台」被所有 follower 误判为失联，
// 触发 BC 重建风暴。真实 leader 崩溃靠 Web Locks 自动释放由排队窗口秒级晋升，
// 心跳超时仅是 locks 异常时的兜底，90s 足够且不再误伤后台节流。
const LEADER_HEARTBEAT_INTERVAL = 1_000
const LEADER_HEARTBEAT_TIMEOUT = 90_000

const LOCK_NAME = 'hx-ws-leader'
const BC_NAME = 'hx-ws'

/**
 * F7 修复 (2026-08-07)：follower 收到 leader 快照时合并 quotes，而非 replaceQuotes 全量替换。
 * 旧路径 replaceQuotes 会把每个标的的 quoteHistory 重置成 [last_price] 单点 ——
 * follower 窗口每次同步快照都洗掉已累积的当日 sparkline 历史。
 * 这里仅在标的尚无历史时播种首点，已有历史保留不动（后续 quote 事件照常追加）。
 */
function mergeQuotesSnapshot(snapshot: QuoteData[]): void {
  const store = useAppStore.getState()
  const newQuotes = new Map(store.quotes)
  const newHistory = new Map(store.quoteHistory)
  for (const q of snapshot) {
    if (!q?.instrument_id) continue
    newQuotes.set(q.instrument_id, q)
    if (!newHistory.has(q.instrument_id) && q.last_price != null && Number.isFinite(q.last_price)) {
      newHistory.set(q.instrument_id, [q.last_price])
    }
  }
  // 同步刷新数据新鲜度戳，否则 follower 合并快照后新鲜度指示仍显陈旧
  useAppStore.setState({ quotes: newQuotes, quoteHistory: newHistory, lastDataUpdate: Date.now() })
}

interface BCEvent { kind: 'event'; data: string }
interface BCState { kind: 'state'; connected: boolean; error: ReturnType<typeof useAppStore.getState>['connectionError'] }
interface BCSend { kind: 'send'; payload: Record<string, unknown> }
interface BCSnapshotRequest { kind: 'snapshot_request' }
interface BCSnapshot { kind: 'snapshot'; quotes: [string, QuoteData][]; positions: PositionData[]; orders: OrderEventData[]; strategies: StrategyStatusData[] }
interface BCLeaderHeartbeat { kind: 'leader_heartbeat'; timestamp: number }
interface BCForceReconnect { kind: 'force_reconnect' }
/** F-003: leader 被 4001 踢出时广播的强制登出信号（follower 执行等价清理） */
interface BCAuthKick { kind: 'auth_kick' }
type BCMessage = BCEvent | BCState | BCSend | BCSnapshotRequest | BCSnapshot | BCLeaderHeartbeat | BCForceReconnect | BCAuthKick

export type { TradeChannelSnapshot } from '@/types/tradeChannel'

type WsMessage =
  | { type: 'quote'; data: QuoteData }
  | { type: 'kline_update'; data: { instrument_id: string; period: string; t: number; o: number; h: number; l: number; c: number; v: number; timestamp_ns?: number } }
  | { type: 'l2_metrics'; data: Level2Metrics }
  | { type: 'l2_aggregated'; data: Level2AggregatedDepth }
  | { type: 'order_event'; data: OrderEventData }
  | { type: 'position_update'; data: PositionData }
  | { type: 'strategy_update'; data: StrategyStatusData }
  // X-007 (2026-08-16): strategy_snapshot 后端零发射(策略快照走逐条 strategy_update
  // 或 REST), 从 WS 消息类型白名单与前端 union 移除.
  | { type: 'dashboard'; data: DashboardData }
  | { type: 'snapshot_loaded'; data: { strategies: number; positions: number; orders: number } }
  | { type: 'metrics'; data: SystemMetrics }
  | { type: 'alert'; data: { level: string; title: string; message: string; timestamp: number } }
  | { type: 'pong' }
  | { type: 'subscribed'; topics?: string[] }
  | { type: 'unsubscribed'; topics?: string[] }
  | { type: 'auth_success' }
  | { type: 'auth_failed'; reason: string }
  | { type: 'error'; message: string }
  | { type: 'account_status'; data: { account_id: string; available_cash: number; total_position_value: number; daily_pnl: number; pending_order_count: number; is_connected: boolean } }
  // BLK-03 修复 (2026-07-16): backtest 实时进度 WS 消息（后端 ipc_bridge 推送）
  | { type: 'backtest_update'; data: { job_id?: string; status?: string; progress?: number; started_at?: number; [k: string]: unknown } }
  // X-008 (2026-08-16): backtest_log 后端零发射(web_monitor+python/ipc 全量 grep 无
  // 发射点), 死处理器已移除; 回测日志走 REST/backtest_update.
  | { type: 'walkforward_progress'; data: { job_id?: string; segment?: unknown; status?: string; progress?: number; error?: string; [k: string]: unknown } }
  | { type: 'grid_progress'; data: { job_id?: string; completed?: number; total?: number; progress?: number; latest?: unknown; error?: string; [k: string]: unknown } }
  // C2/C3 (2026-08-07): 算法订单进度 + 实时风险摘要推送（替代 AlgoOrdersView/RiskView 轮询）
  | { type: 'algo_update'; data: AlgoOrderData }
  | { type: 'risk_summary'; data: RiskSummaryData }
  // X-006 (2026-08-16): 服务端背压暂停信号(ws_manager 暂停态首次生效发一次)
  | { type: 'backpressure'; data: { queue_fill: number; consumer_rate_bps: number; paused: boolean } }
  // X-001 (2026-08-16): 交易通道切换广播(topic system.status), data 与
  // GET /api/trade-channel 响应同构, 供多窗口同步通道状态
  | { type: 'trade_channel_changed'; data: TradeChannelSnapshot }

class WebSocketManager {
  private ws: WebSocket | null = null
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null
  private heartbeatTimeout: ReturnType<typeof setTimeout> | null = null
  private reconnectAttempts = 0
  private isConnecting = false
  private intentionalClose = false
  private pendingQueue: Array<Record<string, unknown>> = []
  private subscribed = false
  private lastPingTime = 0
  private _latencyMs = 0
  private _latencyHistory: number[] = []
  private _msgCount = 0
  private _msgWindowCounts: { ts: number; n: number }[] = []
  private static MSG_WINDOW_SEC = 10
  /** M-26 (2026-06-10): WS 单条消息最大字符数（UTF-16 code unit 数），超限直接丢弃。
   *  说明: JS string.length 返回 UTF-16 code unit 数, 非 UTF-8 字节数.
   *  纯 ASCII 文本: 1 code unit ≈ 1 byte → 1MB UTF-8.
   *  CJK/中文密集: 1 code unit = 2-3 bytes → 实际可达 2-3MB UTF-8.
   *  防护目标是"避免 JSON.parse 阻塞主线程", 故按 code unit 数限制即可.
   *  F-019 (2026-08-16): 阈值从 5M 收紧到 1M —— 5M 级 JSON.parse 本身就要
   *  数十至数百 ms 主线程时间，防护意图已失效；正常行情帧远小于 1M。 */
  private static MAX_MSG_CHARS = 1 * 1024 * 1024

  // ── 消息批处理 ──────────────────────────────────────────────────────────────
  private _pendingBatch: WsMessage[] = []
  private _batchFramePending = false

  // 多窗口 leader / follower
  private _isLeader = false
  private _leaderRequested = false
  private _releaseLeaderLock: (() => void) | null = null
  private _bc: BroadcastChannel | null = null

  // Leader 选举心跳
  private _leaderHeartbeat: ReturnType<typeof setInterval> | null = null
  private _lastLeaderHeartbeat = 0
  private _heartbeatCheckInterval: ReturnType<typeof setInterval> | null = null

  // 自选股订阅 120s 定时刷新 (后端 TTL 600s)
  private _watchlistRefreshTimer: ReturnType<typeof setInterval> | null = null
  private _visibilityHandler: (() => void) | null = null

  // snapshot_loaded 后延迟拉取初始数据的定时器（shutdown 时需清理）
  private _snapshotLoadTimer: ReturnType<typeof setTimeout> | null = null

  /** 当前是否为 WS leader（拥有真实连接）。follower 模式下为 false。 */
  get isLeader(): boolean { return this._isLeader }

  get latencyMs(): number { return this._latencyMs }
  get latencyP99(): number {
    if (this._latencyHistory.length < 10) return this._latencyMs
    const sorted = [...this._latencyHistory].sort((a, b) => a - b)
    const idx = Math.min(Math.ceil(sorted.length * 0.99), sorted.length - 1)
    return sorted[idx] ?? 0
  }
  get msgPerSec(): number {
    const now = Date.now()
    const cutoff = now - WebSocketManager.MSG_WINDOW_SEC * 1000
    this._msgWindowCounts = this._msgWindowCounts.filter((e) => e.ts >= cutoff)
    const total = this._msgWindowCounts.reduce((s, e) => s + e.n, 0)
    const span = this._msgWindowCounts.length > 1
      ? (now - this._msgWindowCounts[0].ts) / 1000
      : WebSocketManager.MSG_WINDOW_SEC
    return span > 0 ? total / span : 0
  }

  constructor() {
    if (typeof window !== 'undefined') {
      window.addEventListener('beforeunload', () => this.shutdown())
      this._setupBroadcastChannel()
    }
  }

  private _setupBroadcastChannel(): void {
    if (typeof BroadcastChannel === 'undefined') return
    try {
      this._bc = new BroadcastChannel(BC_NAME)
      this._bc.onmessage = (ev: MessageEvent<BCMessage>) => this._onBroadcast(ev.data)
    } catch {
      this._bc = null
    }
  }

  /**
   * 广播一条消息。仅 leader 调（follower 不会调）。
   * BroadcastChannel.postMessage 是同步的，本进程不会回到自己的 onmessage。
   */
  private _broadcast(msg: BCMessage): void {
    if (!this._bc) return
    try { this._bc.postMessage(msg) } catch { /* channel closed */ }
  }

  /** Follower 收到 leader 广播时的处理。 */
  private _onBroadcast(msg: BCMessage): void {
    if (!isWireRecord(msg)) return
    if (this._isLeader) {
      if (msg.kind === 'send') {
        this._sendDirect(msg.payload)
      } else if (msg.kind === 'snapshot_request') {
        this._broadcastSnapshot()
      } else if (msg.kind === 'force_reconnect') {
        // follower 转发来的重连请求，由 leader 统一执行重连
        this.forceReconnect()
      }
      return
    }
    // follower
    if (msg.kind === 'event') {
      // F-006: BC 帧 shape 校验 —— 同源污染窗口不得经 BC 注入任意数据（与 useMultiWindow 的
      // INSTRUMENT_ID_RE 同源防护对齐）。event 必须是字符串且不超过 WS 侧的大小上限。
      if (typeof msg.data !== 'string' || msg.data.length > WebSocketManager.MAX_MSG_CHARS) return
      this._processIncoming(msg.data)
    } else if (msg.kind === 'state') {
      // F-006: connected 必须为布尔，畸形帧忽略
      if (typeof msg.connected !== 'boolean') return
      const store = useAppStore.getState()
      store.setConnected(msg.connected)
      // F7 修复 (2026-08-07)：旧实现仅在 msg.error 非空时 setConnectionError ——
      // leader 重连成功广播 error:null 后，follower 仍滞留旧的断连错误横幅。
      store.setConnectionError(msg.error ?? null)
    } else if (msg.kind === 'leader_heartbeat') {
      // Follower 收到 Leader 心跳，更新时间戳
      this._lastLeaderHeartbeat = msg.timestamp
    } else if (msg.kind === 'auth_kick') {
      // F-003 (2026-08-16): leader 被 4001 踢出时广播强制登出。旧实现只清 leader 自己，
      // follower 窗口滞留已失效会话的主界面资金/持仓数据直到刷新。这里执行等价清理。
      import('@/lib/jwt').then(({ clearAuthStorage }) => {
        clearAuthStorage()
        useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false })
      }).catch(() => {
        useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false })
      })
    } else if (msg.kind === 'snapshot') {
      const store = useAppStore.getState()
      if (Array.isArray(msg.quotes)) {
        // 坏容器或坏元组不阻断后续集合；逐项保留有效行情与已有历史。
        const quotes = msg.quotes.filter((entry) => Array.isArray(entry)
          && entry.length === 2 && typeof entry[0] === 'string'
          && isWireQuote(entry[1])
          && entry[0] === entry[1].instrument_id).map(([, value]) => value)
        if (quotes.length > 0) mergeQuotesSnapshot(quotes)
      }
      // F-004 (2026-08-16): 旧实现仅在数组非空时应用快照 —— leader 清空（全部持仓平掉/
      // 订单撤销/策略清空）后 follower 永远收不到「清空」信号，滞留幽灵数据。
      // 现在：空数组 = 显式清空信号，无条件应用。
      // F-006: 非空数组逐元素 shape 校验，全畸形的帧视为损坏帧忽略（不清空不注入）。
      if (Array.isArray(msg.positions)) {
        if (msg.positions.length === 0) {
          store.replacePositions([])
        } else {
          // XFU-127：完整合法快照仍按水位线回收缺席持仓。
          // 保留原始列表交共同入口判断完整性，不能把过滤后的部分好行当作整表。
          store.replacePositions(msg.positions)
        }
      }
      if (Array.isArray(msg.orders)) {
        if (msg.orders.length === 0) {
          store.replaceOrders([])
        } else {
          const valid = msg.orders.filter((o) => isWireOrder(o))
          if (valid.length > 0) {
            if (valid.length === msg.orders.length) store.replaceOrders(valid)
            else store.replaceOrders(valid, false)
          }
        }
      }
      if (Array.isArray(msg.strategies)) {
        if (msg.strategies.length === 0) {
          store.setStrategies([])
        } else {
          const valid = msg.strategies.filter((s) => isWireStrategy(s))
          if (valid.length > 0) {
            if (valid.length === msg.strategies.length) store.setStrategies(valid)
            else store.setStrategies(valid, false)
          }
        }
      }
    }
  }

  /** Leader 广播当前 store 快照给所有 follower。 */
  private _broadcastSnapshot(): void {
    if (!this._isLeader || !this._bc) return
    const store = useAppStore.getState()
    const snapshot: BCSnapshot = {
      kind: 'snapshot',
      quotes: Array.from(store.quotes.entries()),
      positions: store.positions,
      orders: store.orders,
      strategies: store.strategies,
    }
    try { this._bc.postMessage(snapshot) } catch { /* channel closed */ }
  }

  /** F-002 (2026-08-16): 公开广播入口 —— sessionWiring 在 leader 拉完全量 REST
   *  数据后调用，follower 靠它补全数据（follower 已不再自行拉 REST）。 */
  broadcastSnapshot(): void {
    this._broadcastSnapshot()
  }

  /** 连接（幂等）。在 connected 或 connecting 状态下直接 noop。
   *
   *  多窗口模式下：第一次 connect() 会异步请求 leader lock；获得 lock 即升级为
   *  leader 跑真实 WS；否则保持 follower 模式（仅订阅 BroadcastChannel）。
   */
  connect(): void {
    // 启动 leader 选举（仅一次；后续 connect 调用走 _connectAsLeader）
    if (!this._leaderRequested) {
      this._leaderRequested = true
      this._requestLeadership()
      return
    }
    if (!this._isLeader) return  // follower 不拨 WS
    this._connectAsLeader()
  }

  private _requestLeadership(): void {
    const locks = (typeof navigator !== 'undefined' ? (navigator as Navigator & { locks?: LockManager }).locks : undefined)
    if (!locks) {
      // 不支持 Web Locks（极旧浏览器）→ 退化：每窗口自己跑 WS（旧行为）
      this._isLeader = true
      this._connectAsLeader()
      return
    }
    // 阻塞式排队：拿到锁即 leader；leader 退出后 follower 自动接班
    locks.request(LOCK_NAME, { mode: 'exclusive' }, async () => {
      this._isLeader = true
      // 升级为 leader：必须停掉 follower 心跳检测，否则该窗口收不到自己的 BC 广播，
      // 3s 后会误判 leader 失联触发 _triggerReElection（导致 BC 反复重建 + 多窗口断流）。
      this._stopHeartbeatCheck()
      this._startLeaderHeartbeat()
      this._connectAsLeader()
      // 持锁直到 shutdown 解除
      await new Promise<void>((resolve) => { this._releaseLeaderLock = resolve })
    }).catch(() => {
      // 异常（如 controller aborted）→ 重新排队
      this._leaderRequested = false
    })
    // Follower: 请求 leader 发送快照 & 启动心跳检测
    // 注意：locks.request 回调是异步的，此刻 _isLeader 必为 false；以 leader 回调里
    // 的 _stopHeartbeatCheck 为终态守卫——如果本窗口最终拿到锁，会立刻停掉该检测。
    if (!this._isLeader && this._bc) {
      try { this._bc.postMessage({ kind: 'snapshot_request' }) } catch (e) { _devWarn('WS:snapshot_request', e) }
      this._startHeartbeatCheck()
    }
  }

  /** 真正的 WS 连接逻辑（仅 leader 走）。 */
  private _connectAsLeader(): void {
    if (this.ws) {
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) return
      this.ws = null
    }
    if (this.isConnecting) return

    // M13：JWT 走 HttpOnly cookie，JS 读不到 token；同源 WebSocket 握手时浏览器
    // 会自动附带 cookie。这里只用 localStorage 的 ``hx_username`` 作"已登录"
    // 影子信号——cookie 是否真的有效、是否过期，仍由后端在握手时验证。
    let hasLoginShadow = false
    try { hasLoginShadow = !!localStorage.getItem('hx_username') } catch { /* privacy mode */ }
    if (!hasLoginShadow) {
      useAppStore.getState().setConnectionError({ code: 'auth', reason: '未认证', hint: '请先登录', timestamp: Date.now() })
      return
    }

    const url = this.wsUrl()
    if (typeof window !== 'undefined' && window.location.protocol === 'https:' && !url.startsWith('wss:')) {
      this.setError('network', '安全策略：HTTPS 页面必须使用 WSS 连接', '请配置 VITE_WS_URL 为 wss:// 地址')
      return
    }

    this.intentionalClose = false
    this.isConnecting = true
    this.subscribed = false

    let socket: WebSocket
    try {
      socket = new WebSocket(url)
    } catch (e) {
      this.isConnecting = false
      this.setError('network', '浏览器无法创建 WebSocket', String(e))
      return
    }
    this.ws = socket

    // 用闭包捕获本次 socket：旧 socket 的 callbacks 后到时不会污染新 socket
    socket.onopen = () => {
      if (this.ws !== socket) return
      this.isConnecting = false
      this.reconnectAttempts = 0
      // P0-04 (2026-06-10): Tauri 桌面端 cookie 跨站被拒，
      // 改为连接建立后首条消息发送 auth action（不再经 URL query）。
      if (getIsTauri()) {
        try {
          const authToken = localStorage.getItem('hx_token')
          if (authToken) {
            socket.send(JSON.stringify({ action: 'auth', token: authToken }))
          }
        } catch { /* privacy mode */ }
      }
      this.startHeartbeat()
    }

    socket.onmessage = (e) => {
      if (this.ws !== socket) return
      const data = typeof e.data === 'string' ? e.data : String(e.data)
      // 先广播给所有 follower 窗口（消息原文，避免双解析）
      this._broadcast({ kind: 'event', data })
      this._processIncoming(data)
    }

    socket.onerror = () => {
      if (this.ws !== socket) return
      // 仅记录；onclose 紧随其后会触发重连
      this.isConnecting = false
    }

    socket.onclose = async (event) => {
      if (event.code === 4001 && pendingSessionRefresh) {
        // 续期成功会用新凭证重连。其间旧连接先收到撤销通知，等轮换结束再核连接身份。
        await pendingSessionRefresh
      }
      if (this.ws !== socket) return  // 旧 socket 的迟到回调忽略
      this.ws = null
      this.isConnecting = false
      this.stopHeartbeat()
      this._stopWatchlistRefresh()
      useAppStore.getState().setConnected(false)
      this._broadcast({ kind: 'state', connected: false, error: useAppStore.getState().connectionError })

      if (this.intentionalClose) {
        this.intentionalClose = false
        return
      }
      if (event.code === 4001) {
        // 轮换刚成功：服务端因旧 jti 撤销关闭旧连接属预期，用新凭证重连，不登出。
        if (useAppStore.getState().authenticated && inSessionRotationGrace()) {
          this.scheduleReconnect()
          return
        }
        // 窗口外的 4001 也可能是旧凭证建链的连接被撤销（服务端排队 / 其他窗口轮换）：
        // 用当前凭证复核，服务端仍接受则重连，只有当前凭证确已失效才登出。
        if (useAppStore.getState().authenticated) {
          const verdict = await verifyCurrentSession()
          if (verdict !== 'invalid') {
            // 复核期间可能已被 forceReconnect 建了新连接，此时不再排重连。
            if (!this.ws) this.scheduleReconnect()
            return
          }
        }
        // M14 修复 (2026-05-14): WS 4001 认证失败时强制踢回登录页。
        // 旧实现仅 setError 但不清 auth 状态 — localStorage 里可能还残留
        // 上次登录的 hx_role/hx_username/hx_expires_at 影子，导致前端以为
        // 已认证（跳过 LoginPage），但真正的 HttpOnly cookie 已过期/缺失。
        // Tauri 桌面端尤其容易触发此 bug（共享 localhost:1420 localStorage）。
        // M15 (2026-05-15) 进一步让 readInitialAuth 校验绝对过期戳，刷新页面
        // 时不再进入主界面打 REST 才被 4001 兜底。
        // F-003 (2026-08-16): 同时广播 auth_kick，让 follower 窗口执行等价清理，
        // 不再滞留失效会话的主界面数据。
        this.setError('auth', '认证失败 (4001)', 'Token 失效或缺失，请重新登录。')
        // F-003 (B 组 #3421): 广播 auth_kick 让 follower 窗口执行等价清理。
        // D-004: 本窗口与 logout() 对称清理——先广播(下面 emit logout 会触发
        // sessionWiring→shutdown 关闭 BC, 之后广播就发不出去了), 再清会话
        // 计时键并发 logout 事件, 避免 leader lock/BC 悬挂。
        this._broadcast({ kind: 'auth_kick' })
        safeRemoveLs('hx_session_start')
        safeRemoveLs('hx-last-activity')
        emitSessionEvent('logout')
        import('@/lib/jwt').then(({ clearAuthStorage }) => {
          clearAuthStorage()
          useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false, connectionError: useAppStore.getState().connectionError })
        }).catch(() => {
          useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false })
        })
        return
      }
      if (event.code === 4003) {
        this.setError('auth', '认证异常 (4003)', '连接被服务器关闭，请重新登录。')
        // D-004: 与 4001 同款对称清理（会话计时键 + logout 事件 → 释放 lock/BC）。
        safeRemoveLs('hx_session_start')
        safeRemoveLs('hx-last-activity')
        emitSessionEvent('logout')
        import('@/lib/jwt').then(({ clearAuthStorage }) => {
          clearAuthStorage()
          useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false, connectionError: useAppStore.getState().connectionError })
        }).catch(() => {
          useAppStore.setState({ authenticated: false, userRole: '', username: '', connected: false })
        })
        return
      }
      if (event.code === 4008) {
        this.setError('server', '消息速率超限 (4008)', '发送消息过快，请稍后重试。')
        // F7 修复 (2026-08-07)：旧实现只 Math.max(...,3) 不自增 —— 计数器永久停在 3，
        // 反复 4008 会无限重连且永不触及 MAX_RECONNECT_ATTEMPTS 兜底。
        // 先自增计入总重连预算，再保持原有"至少按第 3 次退避"的延迟语义。
        this.reconnectAttempts += 1
        this.reconnectAttempts = Math.max(this.reconnectAttempts, 3)
        this.scheduleReconnect()
        return
      }
      // 兜底分支:把具体 close code 写进 connectionError, 让断线提示（toast / 底栏重连）
      // 不再退化成 fallback "无法连接到行情服务器"——直接显示 (1006/1008/1011 …)
      // 加 reason, 不开 devtools 就能一眼定位后端为何关闭。
      const closeCode = event.code || 1006
      const closeReason = (event.reason || '').trim()
      this.setError(
        'network',
        `连接已断开 (${closeCode})`,
        closeReason || '后端主动关闭或网络断开 — 详见 devtools Network → WS Frames',
      )
      this.reconnectAttempts++
      this.scheduleReconnect()
    }
  }

  // ── 消息批处理 ──────────────────────────────────────────────────────────────
  /**
   * 将消息加入批处理队列。批量消息使用 RAF 调度刷新。
   */
  private _enqueueMessage(msg: WsMessage): void {
    this._pendingBatch.push(msg)

    // 超过阈值立即刷新
    if (this._pendingBatch.length >= BATCH_FLUSH_THRESHOLD) {
      this._flushBatch()
      return
    }

    // 避免重复调度
    if (this._batchFramePending) return

    this._batchFramePending = true
    // F-007 (2026-08-16): 后台标签页 requestAnimationFrame 停摆，批消息会无限积压
    // 到回前台。hidden 时改用 setTimeout 兜底（节流到 1/min 也可接受，保证有界）。
    if (typeof document !== 'undefined' && document.hidden) {
      setTimeout(() => {
        this._batchFramePending = false
        this._flushBatch()
      }, 100)
      return
    }
    requestAnimationFrame(() => {
      this._batchFramePending = false
      this._flushBatch()
    })
  }

  /** 批量处理队列中的消息，减少 React 重渲染次数 */
  private _flushBatch(): void {
    if (this._pendingBatch.length === 0) return

    const batch = this._pendingBatch
    this._pendingBatch = []

    // 快照与增量共享状态，必须保持接收顺序；按类型重排会让空快照擦除后续增量。
    for (const msg of batch) {
      if (msg?.type) this.handle(msg)
    }
  }

  /** 解析 + 节流计数 + 派发到 store。leader 的 onmessage / follower 的 BC 都调这条。 */
  private _processIncoming(rawData: string): void {
    this._msgCount++
    // M-26 (2026-06-10): WS 消息大小预检, 超大 JSON 直接丢弃避免阻塞主线程.
    if (rawData.length > WebSocketManager.MAX_MSG_CHARS) {
      _devError(
        `[WS] message too large (${rawData.length} chars > ${WebSocketManager.MAX_MSG_CHARS} max), discarding`
      )
      return
    }
    const nowMs = Date.now()
    const cutoff = nowMs - WebSocketManager.MSG_WINDOW_SEC * 1000
    if (this._msgWindowCounts.length > 0 && this._msgWindowCounts[0].ts < cutoff) {
      this._msgWindowCounts = this._msgWindowCounts.filter((e) => e.ts >= cutoff)
    }
    const lastBucket = this._msgWindowCounts[this._msgWindowCounts.length - 1]
    if (lastBucket && nowMs - lastBucket.ts < 1000) {
      lastBucket.n++
    } else {
      this._msgWindowCounts.push({ ts: nowMs, n: 1 })
    }
    let msg: WsMessage
    try {
      const parsed = JSON.parse(rawData)
      if (!parsed || typeof parsed.type !== 'string') {
        _devWarn('[WS] received message without type field, ignoring')
        // F-025 (2026-08-16): 无 type 帧此前生产环境静默丢弃，观测不到后端/中间件
        // 异常。与未知类型共用 60s 节流上报 Sentry。
        const now = Date.now()
        if (now - _unknownTypeLastReport > 60_000) {
          _unknownTypeLastReport = now
          try { captureMessage('[WS] message without type field', 'warning') } catch { /* sentry not init */ }
        }
        return
      }
      // 未知消息类型不得绕过 data 校验直接进入 default 分支；控制帧
      // auth_failed 是旧协议仍需防御处理的例外（服务端现行白名单已移除）。
      if (!(WS_MESSAGE_TYPES as readonly string[]).includes(parsed.type) && parsed.type !== 'auth_failed') {
        const now = Date.now()
        if (!_unknownEnvelopeReported.has(parsed.type) || now - _unknownEnvelopeLastReport > 60_000) {
          _unknownEnvelopeReported.add(parsed.type)
          _unknownEnvelopeLastReport = now
          try { captureMessage(`[WS] unknown message type: ${parsed.type}`, 'warning') } catch { /* sentry not init */ }
          if (_unknownEnvelopeReported.size > 200) _unknownEnvelopeReported.clear()
        }
        return
      }
      // 信封只证明 type，数据消息还须拒绝错误容器；字段级语义由真实消费者判定。
      if ('data' in parsed && parsed.data != null && !isConsumableWsPayload(parsed.type, parsed.data)) return
      msg = parsed as WsMessage
    } catch (err) {
      const preview = rawData.slice(0, 100)
      _devError(`[WS] parse error: ${err}\nData preview: ${preview}`)
      return
    }

    // 认证/心跳类消息立即处理，不进批处理队列
    const t = (msg as { type?: string }).type
    // K2-016：录制接线——ReplayBar 的「开始录制」依赖 recordFrame 写 IndexedDB，
    // 此前 recordFrame 全仓零调用方 → 录制恒 0 帧、回放按钮永久 disabled。
    // 仅 leader 的真实 WS 帧录入（follower 经 BroadcastChannel 复用 _processIncoming，重复录入会双份）。
    if (this._isLeader && isRecording()) {
      // t 必为 string（无 type 帧已在解析段提前 return）
      void recordFrame(t as string, (msg as { data?: unknown }).data ?? msg)
    }
    const immediateTypes = ['pong', 'auth_success', 'auth_failed', 'subscribed', 'unsubscribed']
    if (immediateTypes.includes(t ?? '')) {
      this.handle(msg)
      return
    }

    // 高频数据加入批处理队列。
    // F-017 (2026-08-16): dashboard 加入批队列 —— 旧实现 dashboard 走立即路径，而
    // position_update/quote 走 RAF 批路径，同 tick 到达时 dashboard 的持仓快照先应用、
    // 批内的旧增量后应用，旧数据覆盖新快照。统一进批后按到达序应用。
    const highFrequencyTypes = ['quote', 'l2_metrics', 'l2_aggregated', 'position_update', 'strategy_update', 'dashboard']
    if (highFrequencyTypes.includes(t ?? '')) {
      this._enqueueMessage(msg)
    } else {
      // 低频消息（alert, metrics等）立即处理
      this.handle(msg)
    }
  }

  /** 主动关闭，不触发自动重连。仅用于页面卸载或 HMR dispose */
  shutdown(): void {
    this.intentionalClose = true
    this.isConnecting = false
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
    this.stopHeartbeat()
    this._stopLeaderHeartbeat()
    this._stopHeartbeatCheck()
    this._stopWatchlistRefresh()
    if (this._snapshotLoadTimer) {
      clearTimeout(this._snapshotLoadTimer)
      this._snapshotLoadTimer = null
    }
    this._flushBatch()  // 关闭前刷新剩余消息
    this._pendingBatch = []
    this.pendingQueue.length = 0
    if (this.ws) {
      try { this.ws.close() } catch { _devWarn('WS:close') }
      this.ws = null
    }
    this._latencyMs = 0
    this._latencyHistory = []
    this._msgCount = 0
    this._msgWindowCounts = []
    useAppStore.getState().setConnected(false)
    // 释放 leader lock，让其他窗口接班
    if (this._releaseLeaderLock) {
      try { this._releaseLeaderLock() } catch { _devWarn('WS:releaseLeader') }
      this._releaseLeaderLock = null
    }
    this._isLeader = false
    // F-001 修复 (2026-08-16): shutdown 必须重置选举标记，否则后续 connect() 走
    // `if (!this._isLeader) return` 短路、forceReconnect 走 follower 分支（BC 已关）
    // —— manager 永久失能。重置后 connect()/forceReconnect 可重新排队拿锁。
    // （D 组 #3425 D-003 同款结论, 两轮独立审计收敛）
    this._leaderRequested = false
    if (this._bc) {
      try { this._bc.close() } catch { _devWarn('WS:bcClose') }
      this._bc = null
    }
  }

  /** 用户从 UI 触发立即重连（"重试"按钮）。follower 直接转给 leader。 */
  forceReconnect(): void {
    if (!this._isLeader) {
      // D-003: shutdown 后 _bc 已被关闭——重建 BC 并重新排队拿锁，
      // 否则登出后 SPA 内重新登录时静默 return、WS 永久断流。
      if (!this._bc) {
        this._leaderRequested = false
        this._setupBroadcastChannel()
        this.connect()
        return
      }
      // Follower 不自行建 WS：若 Web Locks 已被其他窗口持有，直接 _connectAsLeader()
      // 会建立第二条真实 WS。改为通过 BroadcastChannel 把重连请求转发给 leader，
      // 由 leader 统一执行重连并广播新状态。
      // （旧 M19 Tauri 启动期锁回调未就绪时的 fast-path 由此移除：该路径在多窗口场景
      // 下会建第二条 WS，违背 leader/follower 单连接设计；未取得锁的窗口应等锁回调
      // 调用 _connectAsLeader，而非在 forceReconnect 里抢跑。）
      if (this._bc) {
        try {
          this._bc.postMessage({ kind: 'force_reconnect' } satisfies BCForceReconnect)
        } catch (e) {
          _devError('[WS] follower BC forceReconnect failed', e)
        }
        return
      }
    }
    this._flushBatch()  // 重连前刷新剩余消息
    this.reconnectAttempts = 0
    useAppStore.getState().setConnectionError(null)
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
    this.pendingQueue.length = 0
    this.stopHeartbeat()
    if (this.ws) {
      this.intentionalClose = true
      try { this.ws.close() } catch { _devWarn('WS:intentional_close') }
      this.ws = null
    }
    this.isConnecting = false
    this.intentionalClose = false
    this._connectAsLeader()
  }

  send(payload: Record<string, unknown>): boolean {
    // Follower：把命令通过 BroadcastChannel 转给 leader
    if (!this._isLeader) {
      if (this._bc) {
        try {
          this._bc.postMessage({ kind: 'send', payload } satisfies BCSend)
          return true
        } catch (e) {
          _devError('[WS] follower BC send failed', e)
          return false
        }
      }
      return false
    }
    return this._sendDirect(payload)
  }

  /** Leader 直接走 WS 的发送（也处理本地 pendingQueue）。 */
  private _sendDirect(payload: Record<string, unknown>): boolean {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      try {
        this.ws.send(JSON.stringify(payload))
        return true
      } catch (e) {
        _devError('[WS] send error', e)
        return false
      }
    }
    const action = payload.action as string | undefined
    if (action && action !== 'ping' && action !== 'subscribe' && action !== 'auth') {
      this.pendingQueue.push(payload)
      if (this.pendingQueue.length > 100) {
        const dropped = this.pendingQueue.shift() as Record<string, unknown>
        _devWarn('[WS] pending queue overflow, dropped:', dropped.action)
        useAppStore.getState().pushAlert({
          level: 'warning',
          title: '命令队列溢出',
          message: `命令 "${dropped.action ?? 'unknown'}" 已被丢弃，请重试`,
          timestamp: Date.now(),
        })
      }
    }
    return false
  }

  private sendSubscribe() {
    if (this.subscribed) return
    const sent = this.send({
        action: 'subscribe',
        topics: ['quotes', 'orders', 'positions', 'strategies', 'dashboard', 'system.metrics', 'system.status', 'l2_metrics', 'l2_aggregated', 'accounts', 'kline', 'backtest.progress', 'backtest.grid', 'backtest.walkforward', 'algo', 'risk'],
      })
    if (sent) this.subscribed = true
  }

  private flushPendingQueue() {
    // 关键：不能再调用 this.send() —— send() 在 WS 未开时会自动把消息推回 pendingQueue，
    // 而本函数失败时又 unshift 一份回去，结果同一条消息在队列里出现两次，下次 flush
    // 时被发两遍（或被错误地双倍 retry-counter）。这里直接 peek + 写 socket，不走
    // send()，避免双进队。
    while (this.pendingQueue.length > 0) {
      const msg = this.pendingQueue[0] as Record<string, unknown> & { _retryCount?: number }
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
        // WS 又断了；保留消息在队列里等下次 reconnect→auth_success 重新 flush。
        break
      }
      try {
        // F-008 修复 (2026-08-16): _retryCount 是前端内部重试计数，直接序列化会把该字段
        // 泄漏到 WS 协议 —— 后端 strict schema 会拒带未知字段的命令，重试命令必败。
        const clean = { ...msg }
        delete clean._retryCount
        this.ws.send(JSON.stringify(clean))
        this.pendingQueue.shift()  // 成功才弹出
      } catch (e) {
        const retryCount = (msg._retryCount || 0) + 1
        if (retryCount > 3) {
          _devWarn('[WS] dropping message after 3 failed sends:', msg.action, e)
          this.pendingQueue.shift()
          continue
        }
        msg._retryCount = retryCount
        _devWarn(`[WS] flush send error (retry ${retryCount}/3):`, e)
        break
      }
    }
  }

  private wsUrl(): string {
    const env = import.meta.env as Record<string, string | undefined>
    // 浏览器模式：始终走 location.host（Vite dev proxy / 同源 nginx），与 lib/auth.ts
    // 的 API_BASE 对齐。读 VITE_WS_URL 会绕过 proxy 直连后端 host，页面源 (localhost:1420)
    // 与 WS 目标 (127.0.0.1:8765) 跨 site，浏览器把 SameSite=Strict 的 hx_token cookie
    // 拦下，握手时后端拿不到 token → close(4001) → 前端 4001 分支清 auth 闪回登录页。
    // .env.development 里设 VITE_WS_URL 是为了 Tauri 绕开 Vite v6 ws proxy 在 Windows
    // 上的偶发握手丢失 bug，浏览器版不应跟着踩跨域坑。
    if (!getIsTauri()) {
      return `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/ws`
    }
    const explicit = env.VITE_WS_URL
    const base = explicit ? `${explicit.replace(/\/$/, '')}/ws` : 'ws://127.0.0.1:8765/ws'
    // P0-04 (2026-06-10): token 不再通过 URL query 传递（会暴露在 DevTools/代理日志）。
    // Tauri 桌面端 cookie 跨站被拒，改为连接建立后首条消息发送 auth action，
    // 后端 app.py:376 已支持 cookie / query / 首条 auth 消息三路兜底。
    return base
  }

  private setError(
    code: ConnectionErrorCode,
    reason: string,
    hint: string,
  ) {
    const err = { code, reason, hint, timestamp: Date.now() }
    useAppStore.getState().setConnectionError(err)
    this._broadcast({ kind: 'state', connected: false, error: err })
  }

  private scheduleReconnect() {
    if (this.reconnectTimer) return
    // M-25: 超过最大重连次数时停止自动重连
    if (this.reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) {
      _devWarn('[WS] 已达最大重连次数 %d，停止重连。请手动刷新页面。', MAX_RECONNECT_ATTEMPTS)
      this.setError('network', '重连次数已达上限', '请手动刷新页面以恢复连接。')
      return
    }
    const delay = this._backoffDelayMs()
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      this.connect()
    }, delay)
  }

  /** 指数退避 INITIAL_DELAY → MAX_DELAY（F-022: 与 reconnectBackoffSec 单一权威源）。 */
  private _backoffDelayMs(): number {
    return Math.min(
      INITIAL_DELAY * Math.pow(1.5, Math.max(0, this.reconnectAttempts - 1)),
      MAX_DELAY,
    )
  }

  /** F-022 (2026-08-16): 下一次自动重连的退避秒数 —— 供 UI 倒计时对齐真实调度
   *  （useConnectionRetry 旧实现自算 2^n 与真实 3s×1.5^n 脱节）。达上限返回 null。 */
  get reconnectBackoffSec(): number | null {
    if (this.reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) return null
    return Math.round(this._backoffDelayMs() / 1000)
  }

  private startHeartbeat() {
    this.stopHeartbeat()
    this.heartbeatTimer = setInterval(() => {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
        this.stopHeartbeat()
        return
      }
      this.lastPingTime = Date.now()
      this.send({ action: 'ping' })
      if (this.heartbeatTimeout) clearTimeout(this.heartbeatTimeout)
      this.heartbeatTimeout = setTimeout(() => {
        if (this.ws && this.ws.readyState === WebSocket.OPEN) {
          try { this.ws.close() } catch { _devWarn('WS:heartbeat_timeout') }
        }
      }, HEARTBEAT_TIMEOUT)
    }, HEARTBEAT_INTERVAL)
  }

  private stopHeartbeat() {
    if (this.heartbeatTimer) { clearInterval(this.heartbeatTimer); this.heartbeatTimer = null }
    if (this.heartbeatTimeout) { clearTimeout(this.heartbeatTimeout); this.heartbeatTimeout = null }
  }

  // ── Leader 选举心跳 ──────────────────────────────────────────────────────

  /** Leader 每 LEADER_HEARTBEAT_INTERVAL 广播一次心跳，让 Follower 知道自己还活着 */
  private _startLeaderHeartbeat(): void {
    this._stopLeaderHeartbeat()
    this._leaderHeartbeat = setInterval(() => {
      this._broadcast({ kind: 'leader_heartbeat', timestamp: Date.now() })
    }, LEADER_HEARTBEAT_INTERVAL)
  }

  private _stopLeaderHeartbeat(): void {
    if (this._leaderHeartbeat) { clearInterval(this._leaderHeartbeat); this._leaderHeartbeat = null }
  }

  /** Follower 定期检查 Leader 心跳；超时则触发重新选举 */
  private _startHeartbeatCheck(): void {
    this._stopHeartbeatCheck()
    this._lastLeaderHeartbeat = Date.now()
    this._heartbeatCheckInterval = setInterval(() => {
      // F-007 (2026-08-16): 本窗口不可见时跳过检查 —— 后台标签页自己的 timer 被节流，
      // 检查不准且无意义（用户看不到），避免误判触发 BC 重建。
      if (typeof document !== 'undefined' && document.hidden) return
      const elapsed = Date.now() - this._lastLeaderHeartbeat
      if (elapsed > LEADER_HEARTBEAT_TIMEOUT) {
        _devWarn(`[WS] Leader 心跳超时 (${elapsed}ms)，触发重新选举`)
        this._stopHeartbeatCheck()
        this._triggerReElection()
      }
    }, LEADER_HEARTBEAT_INTERVAL)
  }

  private _stopHeartbeatCheck(): void {
    if (this._heartbeatCheckInterval) { clearInterval(this._heartbeatCheckInterval); this._heartbeatCheckInterval = null }
  }

  private _startWatchlistRefresh(): void {
    this._stopWatchlistRefresh()
    // O-1 消解：订阅自选股的动作绑定在 sessionWiring（initialData 侧），
    // websocket 不再反向 import initialData/watchlist，只发刷新事件
    const doRefresh = () => emitSessionEvent('watchlist-refresh')
    const handleVisibility = () => {
      if (document.hidden) {
        // 隐藏时只停止定时器，不移除监听器——保持监听以便后续切回可见时重启
        if (this._watchlistRefreshTimer) {
          clearInterval(this._watchlistRefreshTimer)
          this._watchlistRefreshTimer = null
        }
      } else {
        doRefresh()
        this._watchlistRefreshTimer = setInterval(doRefresh, 120_000)
      }
    }
    // 无论当前是否隐藏，都必须注册监听器——否则后台打开后永远无法响应可见性变化
    this._visibilityHandler = handleVisibility
    document.addEventListener('visibilitychange', handleVisibility)
    // 仅可见时启动周期刷新
    if (!document.hidden) {
      this._watchlistRefreshTimer = setInterval(doRefresh, 120_000)
    }
  }

  private _stopWatchlistRefresh(): void {
    if (this._watchlistRefreshTimer) { clearInterval(this._watchlistRefreshTimer); this._watchlistRefreshTimer = null }
    if (this._visibilityHandler) {
      document.removeEventListener('visibilitychange', this._visibilityHandler)
      this._visibilityHandler = null
    }
  }

  /** Follower 检测到 Leader 失联后，重置选举状态以重新参与竞争 */
  private _triggerReElection(): void {
    // 重置选举标记，让下次 connect() 重新排队请求锁
    this._leaderRequested = false
    // 如果当前有 BC 连接，先关闭再重建（清理旧状态）
    if (this._bc) {
      try { this._bc.close() } catch { _devWarn('WS:rebuild_bc_close') }
    }
    this._setupBroadcastChannel()
    // 重新发起选举
    this.connect()
  }

  private handle(msg: WsMessage) {
    const alwaysProcess = msg.type === 'auth_success' || msg.type === 'auth_failed' || msg.type === 'pong'
    if (!alwaysProcess) {
      const store = useAppStore.getState()
      if (!store.authenticated) return
    }
    const store = useAppStore.getState()
    switch (msg.type) {
      case 'quote':
        if (isWireQuote(msg.data)) store.upsertQuote(msg.data)
        break
      case 'kline_update': {
        // 后端 ``KlineBarAggregator`` 1Hz / instrument 推 1m bar. 直接走
        // klineBarBus 给 KLineChart 用, 不进 store —— 避免每条 bar 触发
        // React 全局 re-render (单标的 1Hz × N instrument 累加).
        const d = msg.data as { instrument_id?: string; t?: number; o?: number; h?: number; l?: number; c?: number; v?: number; period?: string; timestamp_ns?: number } | undefined
        if (d?.instrument_id && typeof d.t === 'number'
          && typeof d.o === 'number' && typeof d.h === 'number'
          && typeof d.l === 'number' && typeof d.c === 'number'
          // F-025 (2026-08-16): 逻辑非法值守卫 —— h<l、负成交量、非法 period 的坏帧
          // 直接丢弃，防注入图表层（period 限字母数字 1..8，覆盖 1m/5m/1h/1d 等）。
          && d.h >= d.l
          && (d.v == null || (typeof d.v === 'number' && d.v >= 0))
          && (d.period === undefined || (typeof d.period === 'string' && /^[A-Za-z0-9]{1,8}$/.test(d.period)))) {
          // F7 修复 (2026-08-07)：静态 import 同步派发（见文件顶部注释）
          emitKlineBar({
            instrument_id: d.instrument_id,
            period: d.period || '1m',
            t: d.t,
            o: d.o,
            h: d.h,
            l: d.l,
            c: d.c,
            v: d.v ?? 0,
            timestamp_ns: d.timestamp_ns,
          })
        }
        break
      }
      case 'l2_metrics':
        if (msg.data?.instrument_id) store.upsertL2Metrics(msg.data)
        break
      case 'l2_aggregated':
        if (msg.data?.instrument_id) store.upsertL2Aggregated(msg.data)
        break
      case 'order_event':
        if (isWireOrder(msg.data)) store.prependOrder(msg.data)
        break
      case 'position_update':
        if (isWirePosition(msg.data)) store.upsertPosition(msg.data)
        break
      case 'strategy_update':
        if (isWireStrategy(msg.data)) store.upsertStrategy(msg.data)
        break
      case 'dashboard':
        if (msg.data) store.setDashboard(msg.data)
        break
      case 'snapshot_loaded':
        // 用 ref 持有定时器，shutdown 时可清理；多次 snapshot_loaded 重排前先清旧定时器。
        // O-1 消解：500ms 合并去抖仍在本地完成，拉数动作由 sessionWiring 响应事件
        if (this._snapshotLoadTimer) clearTimeout(this._snapshotLoadTimer)
        this._snapshotLoadTimer = setTimeout(() => {
          this._snapshotLoadTimer = null
          emitSessionEvent('ws-snapshot-loaded')
        }, 500)
        break
      case 'metrics':
        if (msg.data) store.setSystemMetrics(msg.data)
        break
      case 'alert':
        if (msg.data) store.pushAlert(msg.data)
        break
      case 'account_status': {
        const data = (msg as { type: 'account_status'; data: { account_id: string; is_connected: boolean; available_cash: number; daily_pnl: number } }).data
        if (data?.account_id) {
          const current = useAppStore.getState()
          const accounts = current.accounts.map((a) =>
            a.id === data.account_id
              ? { ...a, connected: data.is_connected }
              : a,
          )
          store.setAccounts(accounts)
        }
        break
      }
      // X-001 (2026-08-16): 交易通道切换广播 → app store, 其它窗口实时同步
      case 'trade_channel_changed': {
        const d = (msg as { type: 'trade_channel_changed'; data: TradeChannelSnapshot }).data
        if (d && typeof d.active_channel === 'string' && d.active_channel) {
          const app = useAppStore.getState()
          if (Array.isArray(d.available_channels) && d.available_channels.length > 0) {
            const visible = withoutFrozenTradeChannels(d.available_channels)
            if (visible.length > 0) {
              app.setTradeChannelOptions(visible)
            }
          }
          app.setTradeChannel(resolveTradeChannelId(d.active_channel))
          app.setLevel1WholeSubscribed(!!d.level1_whole_subscribed)
          app.setTradeChannelAvailability(d.active_is_available !== false, d.active_unavailable_reason || '')
        }
        break
      }
      // X-006 (2026-08-16): 背压暂停信号 → app store, ConnectionBanner 展示降级提示
      case 'backpressure': {
        const d = (msg as { type: 'backpressure'; data: Extract<WsMessage, { type: 'backpressure' }>['data'] }).data
        if (d && typeof d.paused === 'boolean') {
          useAppStore.getState().setBackpressure(d.paused, typeof d.queue_fill === 'number' ? d.queue_fill : null)
        }
        break
      }
      case 'pong':
        if (this.heartbeatTimeout) {
          clearTimeout(this.heartbeatTimeout)
          this.heartbeatTimeout = null
        }
        if (this.lastPingTime > 0) {
          this._latencyMs = Date.now() - this.lastPingTime
          this._latencyHistory.push(this._latencyMs)
          if (this._latencyHistory.length > 100) this._latencyHistory.shift()
          this.lastPingTime = 0
        }
        break
      case 'subscribed':
      case 'unsubscribed':
        break
      case 'auth_success': {
        if (!this._isLeader) {
          // F-002 修复 (2026-08-16): follower 收到 leader 广播的 auth_success 原文时，
          // 旧实现完整执行 leader 专属动作 —— 每个窗口都拉 8 端点全量 REST、启动 120s
          // watchlist 刷新、经 BC 向 leader 重复订阅，n 屏 REST/订阅请求放大 N 倍。
          // follower 只请求一次快照补数据；REST 校正由 leader 完成并广播（见
          // sessionWiring 的 initial-data-loaded 接线）。
          this._broadcast({ kind: 'snapshot_request' })
          return
        }
        const snap = useAppStore.getState()
        snap.setConnected(true)
        snap.setConnectionError(null)
        this._startWatchlistRefresh()
        // 首次连接 + 重连都加载全量数据（含全市场股票列表）
        // O-1 消解：拉数动作（含 initialData 内部互斥锁/重试）由 sessionWiring 响应事件
        emitSessionEvent('ws-authenticated')
        // 广播给 follower 窗口；它们的 store 会同步更新
        this._broadcast({ kind: 'state', connected: true, error: null })
        this.sendSubscribe()
        this.flushPendingQueue()
        break
      }
      case 'auth_failed':
        // X-007 (2026-08-16): 后端当前不发射 auth_failed(认证失败走 close(4001),
        // 见 app.py WS 端点), 已从 WS_MESSAGE_TYPES 白名单移除; 此处保留防御性
        // 处理 —— 若协议回归重新出现该帧, 前端仍能强制登出而非静默丢弃。
        _devWarn('[WS] auth_failed:', (msg as { type: 'auth_failed'; reason: string }).reason)
        useAppStore.getState().setConnectionError({
          code: 'auth',
          reason: '认证失败',
          hint: (msg as { type: 'auth_failed'; reason: string }).reason || 'Token 失效或缺失，请重新登录。',
          timestamp: Date.now(),
        })
        this.intentionalClose = true
        if (this.ws && this.ws.readyState === WebSocket.OPEN) {
          try { this.ws.close(4001, 'auth_failed') } catch { _devWarn('WS:auth_failed') }
        }
        // audit 修复 (2026-06-18): auth_failed 是服务端明确判定认证失败，必须强制登出。
        // intentionalClose=true 会让 onclose 提前 return、跳过 4001 分支的 clearAuthStorage +
        // authenticated=false，重新引入 M14 修复前的"残留影子认证态"bug（前端仍以为已登录、
        // 跳过 LoginPage）。故在此直接执行与 4001 分支等价的清理。
        // AD-007 (PR3425 审计尾巴): D-004 给 4001/4003 加的计时键清理 + logout 事件
        // （释放 leader lock/BC）在此同步——保持「与 4001 分支等价清理」不变量完整。
        safeRemoveLs('hx_session_start')
        safeRemoveLs('hx-last-activity')
        emitSessionEvent('logout')
        import('@/lib/jwt').then(({ clearAuthStorage }) => {
          clearAuthStorage()
          useAppStore.setState({ authenticated: false, userRole: '', username: '' })
        }).catch(() => {
          useAppStore.setState({ authenticated: false, userRole: '', username: '' })
        })
        break
      case 'error':
        _devWarn('[WS] server error:', (msg as { type: 'error'; message: string }).message)
        break
      // C2 (2026-08-07): 算法订单增量推送 → app store（AlgoOrdersView 订阅）
      case 'algo_update':
        if (msg.data?.id) store.upsertAlgoOrder(msg.data)
        break
      // C3 (2026-08-07): 风险摘要随 dashboard tick 1Hz 推送；compute 失败时后端不下发
      // （ipc_bridge 跳过 error payload），这里只接完整摘要。
      case 'risk_summary':
        if (msg.data && msg.data.positions && msg.data.account) store.setRiskSummary(msg.data)
        break
      // BLK-03 修复 (2026-07-16): backtest 实时进度 WS dispatch 到 backtestDataStore（单源）.
      // 此前 store 的 updateWfJob/updateGridJob 设计了完整 patch 语义但零业务调用方,
      // 后端推送的消息全部落入 default 分支被丢弃并上报 Sentry warning。
      case 'backtest_update': {
        const d = (msg as {
          type: 'backtest_update'
          data: {
            job_id?: string
            status?: string
            progress?: number
            started_at?: number
            equity_curve_snapshot?: Array<{ time: number; value: number }>
          }
        }).data
        if (d?.job_id) {
          import('@/stores/backtestDataStore').then(({ useBacktestDataStore }) => {
            const store = useBacktestDataStore.getState()
            const prevStatus = store.singleJobs[d.job_id!]?.status
            store.updateSingleJob(d.job_id!, {
              status: d.status,
              progress: d.progress,
              started_at: d.started_at,
              equity_curve_snapshot: d.equity_curve_snapshot,
            })
            // P1-1 (2026-07-23): 同步 patch 任务列表元数据, 启用此前零调用的 updateJobFromWs,
            // 避免 Sidebar 列表 status/progress 依赖下一轮 REST 轮询才刷新.
            if (
              d.status !== undefined
              || d.progress !== undefined
              || (d as { error?: string }).error !== undefined
              || (d as { stage?: string }).stage !== undefined
            ) {
              const patch: Partial<BacktestJob> = {}
              if (d.status !== undefined) patch.status = d.status as BacktestJob['status']
              if (d.progress !== undefined) patch.progress = d.progress
              if (d.started_at !== undefined) patch.started_at = d.started_at
              const err = (d as { error?: string }).error
              const errCode = (d as { error_code?: string }).error_code
              const errHint = (d as { error_hint?: string }).error_hint
              const stage = (d as { stage?: string }).stage
              const stageMsg = (d as { stage_message?: string }).stage_message
              if (err !== undefined) patch.error = err
              if (errCode !== undefined) patch.error_code = errCode
              if (errHint !== undefined) patch.error_hint = errHint
              if (stage !== undefined) patch.stage = stage
              if (stageMsg !== undefined) patch.stage_message = stageMsg
              store.updateJobFromWs(d.job_id!, patch)
            }
            // P1-3 (2026-07-23): 终态首次到达时发 OS 通知 (浏览器/桌面双降级)
            if (
              (d.status === 'DONE' || d.status === 'FAILED')
              && prevStatus !== d.status
            ) {
              const shortId = d.job_id!.slice(0, 8)
              const title = d.status === 'DONE' ? '回测完成' : '回测失败'
              const body = d.status === 'DONE'
                ? `任务 ${shortId}… 已完成`
                : `任务 ${shortId}… 失败`
              import('@/lib/notify').then(({ notify }) => {
                void notify({
                  title,
                  body,
                  level: d.status === 'DONE' ? 'success' : 'error',
                })
              }).catch(() => { /* notify 不可用非致命 */ })
            }
          }).catch(() => { /* lazy import failure non-fatal */ })
        }
        break
      }
      // X-008 (2026-08-16): backtest_log 后端零发射点, 死处理器已移除;
      // 若未来后端重新引入该类型, 未知类型会落 default 分支节流上报, 不静默丢失观测面。
      case 'walkforward_progress': {
        const d = (msg as { type: 'walkforward_progress'; data: { job_id?: string; segment?: WfSegment; status?: string; progress?: number; error?: string } }).data
        if (d?.job_id) {
          import('@/stores/backtestDataStore').then(({ useBacktestDataStore }) => {
            const store = useBacktestDataStore.getState()
            const prevStatus = store.wfJobs.get(d.job_id!)?.status
            store.updateWfJob(d.job_id!, {
              segment: d.segment,
              status: d.status,
              progress: d.progress,
              // 失败原因透传 (2026-08-08): FAILED 终态广播携带 error;
              // 仅在非空字符串时入 patch, 防进度消息把已有 error 清成 undefined
              ...(d.error ? { error: d.error } : {}),
            })
            // R-P2-4: WF 终态 OS 通知（与单 job backtest_update 对称）
            if (
              (d.status === 'DONE' || d.status === 'FAILED')
              && prevStatus !== d.status
            ) {
              const shortId = d.job_id!.slice(0, 8)
              const title = d.status === 'DONE' ? 'Walk-Forward 完成' : 'Walk-Forward 失败'
              const body = d.status === 'DONE'
                ? `任务 ${shortId}… 已完成`
                : `任务 ${shortId}… 失败${d.error ? `：${d.error.slice(0, 120)}` : ''}`
              import('@/lib/notify').then(({ notify }) => {
                void notify({
                  title,
                  body,
                  level: d.status === 'DONE' ? 'success' : 'error',
                })
              }).catch(() => { /* notify 不可用非致命 */ })
            }
          }).catch(() => { /* lazy import failure non-fatal */ })
        }
        break
      }
      case 'grid_progress': {
        const d = (msg as { type: 'grid_progress'; data: { job_id?: string; completed?: number; total?: number; progress?: number; latest?: GridComboResult; status?: string; error?: string } }).data
        if (d?.job_id) {
          import('@/stores/backtestDataStore').then(({ useBacktestDataStore }) => {
            const store = useBacktestDataStore.getState()
            const prevStatus = store.gridJobs.get(d.job_id!)?.status
            store.updateGridJob(d.job_id!, {
              completed: d.completed,
              total: d.total,
              progress: d.progress,
              latest: d.latest,
              status: d.status,
              // 失败原因透传 (2026-08-08): 同 walkforward_progress 契约
              ...(d.error ? { error: d.error } : {}),
            })
            // R-P2-4: Grid 终态 OS 通知
            if (
              (d.status === 'DONE' || d.status === 'FAILED')
              && prevStatus !== d.status
            ) {
              const shortId = d.job_id!.slice(0, 8)
              const title = d.status === 'DONE' ? '网格寻优完成' : '网格寻优失败'
              const body = d.status === 'DONE'
                ? `任务 ${shortId}… 已完成`
                : `任务 ${shortId}… 失败${d.error ? `：${d.error.slice(0, 120)}` : ''}`
              import('@/lib/notify').then(({ notify }) => {
                void notify({
                  title,
                  body,
                  level: d.status === 'DONE' ? 'success' : 'error',
                })
              }).catch(() => { /* notify 不可用非致命 */ })
            }
          }).catch(() => { /* lazy import failure non-fatal */ })
        }
        break
      }
      default: {
        const t = (msg as { type?: string }).type
        if (t) {
          _devWarn('[WS] unknown message type:', t)
          const now = Date.now()
          if (!_unknownTypeReported.has(t) || now - _unknownTypeLastReport > 60_000) {
            _unknownTypeReported.add(t)
            _unknownTypeLastReport = now
            try { captureMessage(`[WS] unknown type: ${t}`, 'warning') } catch { /* sentry not init */ }
            // F-025 (2026-08-16): 上报集合有界 —— 持续涌入新未知类型时（后端 bug /
            // 中间件注入）Set 无界增长，超限清空允许旧类型重新上报。
            if (_unknownTypeReported.size > 200) _unknownTypeReported.clear()
          }
        }
      }
    }
  }
}

// 模块层单例：所有 React 组件共享。生命周期 = 页面生命周期。
export const wsManager = new WebSocketManager()

// K2-020 补强 (2026-08-16, 独立审计)：公开分享页 (?share=TOKEN, 免登录) 不需要
// 行情/交易 WS。仅移除 App.tsx 的副作用 import 不够 —— Sidebar/CommandPalette/
// BottomStatusBar 等仍静态 import 本模块，分享页经这些边照样 evaluate 到这里，
// 必须在本模块源头拦截，否则分享页仍会发起连接/leader 选举。
// 主应用路径保持「模块加载即连接」（首屏出 UI 时 WS 已经在路上）的既有行为。
function _isSharePage(): boolean {
  try {
    return new URLSearchParams(window.location.search).has('share')
  } catch {
    return false
  }
}

// 立刻发起连接（不等任何组件 mount） —— 这样首屏出 UI 时 WS 已经在路上
if (!_isSharePage()) wsManager.connect()

// dev：暴露安全诊断接口到 window（仅开发模式，生产构建由 dead-code elimination 移除）
// 仅暴露只读属性，禁止暴露 forceReconnect / shutdown / connect 等破坏性方法
// R35-01：定义前检查存在性，避免 vitest "freshManager" 再次 import 时
//        `configurable: false` 触发 TypeError: Cannot redefine property: __ws。
//        生产模式由 DCE 整段消除，因此 `configurable: true` 不影响发布的不可变性。
if (import.meta.env.DEV && import.meta.env.MODE !== 'production' && typeof window !== 'undefined') {
  const safeApi = {
    get latencyMs() { return wsManager.latencyMs },
    get latencyP99() { return wsManager.latencyP99 },
    get msgPerSec() { return wsManager.msgPerSec },
    get isLeader() { return wsManager.isLeader },
  }
  if (!Object.getOwnPropertyDescriptor(window, '__ws')) {
    Object.defineProperty(window, '__ws', {
      value: safeApi,
      writable: false,
      configurable: true,
    })
  }
}

// HMR：保存源码时让单例销毁、新模块重新自起
if (import.meta.hot) {
  import.meta.hot.dispose(() => {
    try { wsManager.shutdown() } catch { _devWarn('WS:hot_dispose') }
  })
}
