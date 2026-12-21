/**
 * 与后端 wire schema 对齐 —— **不要**私自重命名字段。
 *
 * 真源（添加/修改字段时必须同步）：
 *   1) python/ipc/wire_schema.py             — 字段名常量集合
 *   2) web_monitor/schemas.py                — Python dataclass + to_dict
 *   3) web_monitor/ipc_bridge.py             — _ingest_*（如适用）
 *   4) 本文件（TS interface）+ wire-generated.ts（自动生成的常量集合）
 *
 * 自检：tests/test_wire_schema.py 同时验证后端三处 + 本文件四个 wire interface
 *      （QuoteData / PositionData / OrderEventData / StrategyStatusData）和
 *      OrderStatus 联合字面量与 wire_schema.py 对齐。漂移即测试失败 → CI 拦截。
 *
 * L-32 修复 (2026-07-21): 策略状态联合 StrategyStatusValue 之前为手写 4 值
 *      ('RUNNING' | 'STOPPED' | 'PAUSED' | 'ERROR'), 与 wire_schema.py 的
 *      STRATEGY_STATUS_VALUES (11 值) 漂移 — 后端发 'FAULTED' / 'DEGRADED' /
 *      'STARTING' / 'STOPPING' / 'RESUMING' / 'READY' / 'DISPOSED' / 'UNKNOWN'
 *      时前端类型守卫 fall through 到默认分支, 状态徽章错配. 现以生成端为权威,
 *      保留 'ERROR' 作为前端历史别名 (语义等价于 'FAULTED', 由 StrategiesView
 *      过滤器消费), 后续可全量迁移到 canonical 拼写后移除.
 */

// 从 wire-generated.ts 引入权威常量 (L-32 修复)
import {
  STRATEGY_STATUS_VALUES,
  type STRATEGY_STATUS_VALUESType,
} from './wire-generated'

export type PositionSide = 'LONG' | 'SHORT' | 'BUY_LONG' | 'SELL_SHORT'
export type OrderSide = 'BUY' | 'SELL'
export type OrderType = 'LIMIT' | 'MARKET' | 'STOP_LOSS' | 'STOP_PROFIT'
// 与后端 OrderEventType (web_monitor/schemas.py) 严格对齐
export type OrderStatus =
  | 'SUBMITTED'
  | 'ACCEPTED'
  | 'PARTIALLY_FILLED'
  | 'FILLED'
  | 'CANCELED'
  | 'REJECTED'
  | 'EXPIRED'
/**
 * L-32 修复 (2026-07-21): 以 wire_schema.STRATEGY_STATUS_VALUES 为权威源
 * (11 个 canonical 状态), 保留前端历史别名 'ERROR' (语义等价 'FAULTED').
 *
 * 消费方规范:
 *   - 比较 status 时优先用 canonical ('FAULTED' 而非 'ERROR')
 *   - 新代码不要再用 'ERROR' 字面量
 *   - 后续清理: 把 StrategiesView 过滤器的 'ERROR' 选项改为 'FAULTED' 后,
 *     可移除这里的 | 'ERROR' 兼容尾巴
 */
export type StrategyStatusValue = STRATEGY_STATUS_VALUESType | 'ERROR'

/**
 * 把历史别名归一化到 canonical 状态 (L-32 修复).
 *
 * 当前映射: 'ERROR' → 'FAULTED' (策略出错/引擎故障).
 *
 * 用法:
 *   const canonical = normalizeStrategyStatus(rawStatus)
 *   if (canonical === 'FAULTED') { ... }
 */
export function normalizeStrategyStatus(s: StrategyStatusValue): STRATEGY_STATUS_VALUESType {
  if (s === 'ERROR') return 'FAULTED'
  return s as STRATEGY_STATUS_VALUESType
}

// 重新导出常量数组, 方便消费方做 `STRATEGY_STATUS_VALUES.includes(s)` 等校验
export { STRATEGY_STATUS_VALUES }

export const ACTIVE_ORDER_STATUSES = new Set<OrderStatus>(['SUBMITTED', 'ACCEPTED', 'PARTIALLY_FILLED'])
export const FILLED_ORDER_STATUSES = new Set<OrderStatus>(['FILLED'])
export const REJECTED_ORDER_STATUSES = new Set<OrderStatus>(['REJECTED', 'CANCELED', 'EXPIRED'])

/**
 * R2-5.5：所有"数据型 wire schema"统一支持可选的 `__demo` 内部标记。
 * 仅 demo.ts 在写入时打开；下游图表/列表组件可据此渲染水印或前缀标记，
 * 防止把 demo 数据误读为真实行情/真实订单。
 *
 * 仅前端内部约定——后端 ipc_bridge._ingest_* 永远不会写这个字段。
 */
export interface DemoTaggable {
  __demo?: boolean
}

/**
 * 全市场股票静态信息（启动时一次性拉取，TTL 24h）。
 * 与后端 /api/instruments/list 返回单条结构对齐。
 */
/**
 * 板块层级，与后端 `_infer_board` 四档口径一致（ADR-20260823-infer-board 方案 B）。
 * 不含 'ST'：ST 是名称属性（`is_st` 正交表达），后端自 BUG-E2-411（2026-08-17）
 * 起 board 永不返回 'ST'。
 */
export type InstrumentBoard = 'MAIN' | 'STAR' | 'CHINEXT' | 'BJ'

export interface InstrumentBasic {
  id: string
  name: string
  market: string       // SH | SZ | BJ
  board: InstrumentBoard
  industry: string     // 申万一级；后端拿不到时为空串
  total_share: number  // 总股本（股）
  float_share: number  // 流通股本（股）
  is_st: boolean
}

export interface QuoteData extends DemoTaggable {
  instrument_id: string
  exchange: string
  bid_price: number | null
  ask_price: number | null
  bid_size: number | null
  ask_size: number | null
  last_price: number | null
  volume: number | null
  turnover: number | null
  open: number | null
  high: number | null
  low: number | null
  pre_close: number | null
  upper_limit: number | null
  lower_limit: number | null
  num_trades: number | null
  timestamp_ns: number
  /** 整手大小（来自后端），如主板 100、科创板 200、债券 10；缺失时前端按代码前缀推断 */
  lot_size?: number | null
  /** 标的中文名称（由后端填充），缺失时退到 getInstrumentName 本地映射 */
  name?: string | null
  /** 最小价格变动单位（tick size），如主板 0.01、债券 0.001。
   *  前端用来自动推导价格格式化精度；缺失时 fmt() 回退到默认 3 位小数。 */
  tick_size?: number | null
  // ── Deprecated (2026-05): Level2 十档原始数据 ──
  // 已从 WebSocket 合规出口移除，仅 IPC 内部传输；前端请用 l2_metrics / l2_aggregated
  /** @deprecated Level2 十档买价数组，合规过滤后不再下发 */
  bid_prices?: number[] | null
  /** @deprecated Level2 十档买量数组 */
  bid_sizes?: number[] | null
  /** @deprecated Level2 十档卖价数组 */
  ask_prices?: number[] | null
  /** @deprecated Level2 十档卖量数组 */
  ask_sizes?: number[] | null
}

export interface PositionData extends DemoTaggable {
  instrument_id: string
  side: PositionSide
  quantity: number
  avg_entry_price: number | null
  unrealized_pnl: number | null
  realized_pnl: number | null
  margin_used: number | null
  // CTP 期货今/昨仓拆分；A 股 / 其它 venue 缺省(undefined）→ 显示 —。
  // 须与 POSITION_WIRE_FIELDS 一致（scripts/check_wire_schema.py 双向校验）。
  today_qty?: number | null
  yesterday_qty?: number | null
  timestamp_ns: number
  account_id?: string  // 多账户聚合：缺省 "default"
}

export interface OrderEventData extends DemoTaggable {
  order_id: string
  instrument_id: string
  side: OrderSide
  order_type: OrderType
  quantity: number
  price?: number | null  // limit 单的挂单价；wire 字段
  filled_quantity: number
  avg_fill_price: number | null
  status: OrderStatus
  strategy_id: string
  timestamp_ns: number
  rejection_reason: string
  commission: number | null
  slippage: number | null
  decision_price?: number | null
  arrival_price?: number | null
  account_id?: string  // 多账户聚合：缺省 "default"
}

export interface StrategyStatusData extends DemoTaggable {
  strategy_id: string
  strategy_name: string
  status: StrategyStatusValue
  parameters: Record<string, unknown> | null
  position_count: number
  order_count: number
  total_pnl: number | null
  win_rate: number | null
  sharpe_ratio: number | null
  max_drawdown: number | null
  trades_today: number | null
  last_update_ns: number | null
}

/**
 * R2-5.3 行情通道健康指标（由 Engine EventBridge.get_quote_metrics 周期推送）。
 *
 * - state="active"：last_emit_age_sec ≤ 5s，行情活跃
 * - state="stale" ：超过 5s 未收到任何 quote（断流，Engine 在线但行情链路异常）
 * - state="none"  ：Engine 从未推过 quote（demo / sim 模式 / 行情未接通）
 *
 * 来自 /api/health 与 EVT_DASHBOARD_METRICS 中的 quote_channel 子字段。
 */
export interface QuoteChannelHealth {
  state: 'active' | 'stale' | 'none'
  last_emit_age_sec: number | null
  active_instruments: number
  emit_count: number
  drop_count: number
  source: 'huaxin' | 'sim' | null
}

export interface DashboardData {
  quote_count: number
  position_count: number
  pending_orders: number
  active_strategies: number
  total_pnl: number
  order_buffer_size: number
  cpu_percent?: number
  memory_percent?: number
  memory_rss_mb?: number
  latency_p99_ns?: number
  throughput_per_sec?: number
  equity_curve?: Array<{ time: number; value: number; pnl: number }>
  total_equity?: number
  cash?: number
  available_cash?: number
  fund_as_of?: number
  // REST /api/dashboard 的 engine metrics 白名单透传键（get_dashboard_summary）：
  // equity 在有 total_equity 时由后端兜底补齐；balance 仅引擎推送时存在。
  equity?: number
  balance?: number
  // 注意：REST 基础响应与 metrics 白名单均不含此键——数据源只有 WS
  // 'dashboard' topic 的 EngineDashboardMetrics merge（见 stores/app.ts setDashboard）。
  unrealized_pnl?: number
  orders_today?: number
  quote_channel?: QuoteChannelHealth | null
  // 实盘执行客户端是否已挂上（WS Engine metrics 透出）。false = 交易通道未连接，
  // 仪表盘据此显式提示「实盘交易账户未接入」而不是只显示 '—'。
  trader_attached?: boolean
}

/**
 * R3-5：WS 'dashboard' topic 推送的「原始 Engine metrics 快照」。
 *
 * 与 REST `/api/dashboard`(get_dashboard_summary)字段名不同 —— 详见
 * stores/app.ts `setDashboard` 注释。判别字段是 `total_quotes`(REST 没有)。
 * 字段大多与 {@link DashboardData} 重叠(cash / total_equity / position_count …),
 * 但也有 DashboardData 没有的 Engine 直销扩展字段
 * (balance / connected / trader_attached / strategies / positions)。
 * 全部 optional:Engine 按可用性选择性推送,前端逐字段做 typeof 守卫后再合并。
 */
export interface EngineDashboardMetrics {
  total_quotes?: number
  active_strategies?: number
  strategies?: number
  cash?: number
  available_cash?: number
  fund_as_of?: number
  total_equity?: number
  balance?: number
  position_count?: number
  unrealized_pnl?: number
  quote_channel?: QuoteChannelHealth | null
  connected?: boolean
  trader_attached?: boolean
  positions?: Array<Record<string, unknown>>
}

/**
 * REST /api/system/metrics 响应。后端在 metrics collector 未初始化时可合法
 * 返回 `{}`（routers/api.py `_metrics_collector is None` 分支），故所有字段
 * optional——消费方须逐字段守卫（DiagnosticsView 的轮询路径自带
 * `timestamp: Date.now()` 兜底即此形态的先例）。
 */
export interface SystemMetrics {
  timestamp?: number
  cpu_percent?: number | null
  cpu_cores?: number | null
  memory_rss_mb?: number | null
  memory_vms_mb?: number | null
  memory_percent?: number | null
  load_1m?: number | null
  load_5m?: number | null
  load_15m?: number | null
  open_files?: number | null
  threads?: number | null
  latency_p99_ns?: number | null
  throughput_per_sec?: number | null
  uptime_seconds?: number | null
}

/**
 * 算法订单（C2 修复 2026-08-07：WS 'algo' 频道 algo_update 推送 + REST /api/algo/orders 同构）。
 * 状态、子单进度、剩余量都由后端维护，前端只展示。
 */
export interface AlgoOrderData {
  id: string
  type: 'TWAP' | 'VWAP' | 'ICEBERG' | 'POV'
  symbol: string
  side: 'BUY' | 'SELL'
  total_qty: number
  filled_qty: number
  // XFU-124 (2026-08-19, R-cand-1/2): 后端 algo_executor.to_dict 下发 17 字段,
  // error/submitted_qty 此前在前端类型与 UI 双缺失 —— 异常停止无原因可查、
  // 长时无成交时"已提交在途"与"执行器卡死"不可区分
  /** 已提交到柜台的子单量合计（区分在途未成交 vs 卡死） */
  submitted_qty?: number
  child_count: number
  slices: number
  duration_sec: number
  display_qty: number
  price_limit: number | null
  status: 'RUNNING' | 'PAUSED' | 'STOPPED' | 'DONE'
  started_at: number
  ends_at: number
  notes: string
  /** 执行器异常原因（切片失败追加 slice#N_failed；crash 时为异常串） */
  error?: string | null
}

/**
 * 实时风险摘要（C3 修复 2026-08-07：WS 'risk' 频道 risk_summary 推送，
 * 与 REST /api/risk/summary 同一权威实现 web_monitor/risk_summary.py）。
 */
export interface RiskSummaryData {
  positions: {
    count: number
    total_market_value: number
    total_pnl: number
    total_unrealized_pnl: number
    total_realized_pnl: number
    total_margin: number
    long_exposure: number
    short_exposure: number
    net_exposure: number
    gross_exposure: number
    net_exposure_pct: number
    margin_ratio_pct: number
    breakdown: Array<{
      instrument_id: string
      side: string
      quantity: number
      market_value: number
      unrealized_pnl: number
      realized_pnl: number
      margin_used: number
    }>
  }
  account: {
    equity: number
    balance: number
    daily_loss: number
    max_daily_loss: number | null
  }
  strategies: {
    count: number
    active: number
    total_pnl: number
  }
  circuit_breakers?: Record<string, unknown>
  active_alerts?: unknown[]
}

export type ConnectionErrorCode =
  | 'network'
  | 'auth'
  | 'server'
  | 'timeout'
  | 'unknown'

export interface ConnectionErrorDetail {
  code: ConnectionErrorCode
  reason: string
  hint: string
  timestamp: number
}

// ═══════════════════════════════════════════════════════════════
// Level2 合规展示类型（Layer 2–4）
// ═══════════════════════════════════════════════════════════════

export interface Level2Metrics {
  instrument_id: string
  ts_event: number
  obi_top5: number
  obi_top10: number
  obi_weighted: number
  total_bid_vol: number
  total_ask_vol: number
  bid_ask_ratio: number
  cumulative_vwap_bid: number
  cumulative_vwap_ask: number
  wall_price_bid: number | null
  wall_size_bid: number
  wall_level_bid: number
  wall_price_ask: number | null
  wall_size_ask: number
  wall_level_ask: number
  hhi_bid: number
  hhi_ask: number
  depth_slope_bid: number
  depth_slope_ask: number
  depth_r_squared_bid: number
  depth_r_squared_ask: number
  spread_abs: number
  spread_bps: number
  impact_buy_10w: number
  impact_sell_10w: number
  impact_buy_size: number
  levels_used: number
  timestamp_ns: number
}

export interface AggregatedTier {
  mid_price: number
  agg_vol: number
  price_span: number
  level_range: string
}

export interface Level2AggregatedDepth {
  instrument_id: string
  bid_tiers: AggregatedTier[]
  ask_tiers: AggregatedTier[]
  obi_fast: number
  bid_wall_tier: number
  ask_wall_tier: number
  ts_event: number
  timestamp_ns: number
}
