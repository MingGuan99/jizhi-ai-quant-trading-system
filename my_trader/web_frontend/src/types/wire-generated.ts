/* eslint-disable */
/**
 * 自动生成 —— 不要手动编辑！
 *
 * 由 scripts/gen_ts_types.py 从 my_trader_pkg/ipc/wire_schema.py 生成。
 * 字段集合（frozenset）/ 订单状态值 / WS 消息类型 / topic 白名单等
 * 都是 wire 协议的硬约束；前端代码请从此文件 import 这些常量，避免与
 * 后端漂移。
 *
 * 重新生成：``python scripts/gen_ts_types.py``
 * CI 校验  ：``python scripts/gen_ts_types.py --check``（无输出 = 一致）
 */

/** QuoteSnapshot 字段集合（与 web_monitor/schemas.py 对齐） */
export const QUOTE_WIRE_FIELDS = [
  'ask_price',
  'ask_prices',
  'ask_size',
  'ask_sizes',
  'bid_price',
  'bid_prices',
  'bid_size',
  'bid_sizes',
  'exchange',
  'high',
  'instrument_id',
  'last_price',
  'lot_size',
  'low',
  'lower_limit',
  'name',
  'num_trades',
  'open',
  'pre_close',
  'tick_size',
  'timestamp_ns',
  'turnover',
  'upper_limit',
  'volume',
] as const
export type QUOTE_WIRE_FIELDSType = (typeof QUOTE_WIRE_FIELDS)[number]

/** PositionSnapshot 字段集合 */
export const POSITION_WIRE_FIELDS = [
  'account_id',
  'avg_entry_price',
  'instrument_id',
  'margin_used',
  'quantity',
  'realized_pnl',
  'side',
  'timestamp_ns',
  'today_qty',
  'unrealized_pnl',
  'yesterday_qty',
] as const
export type POSITION_WIRE_FIELDSType = (typeof POSITION_WIRE_FIELDS)[number]

/** OrderEventRecord 字段集合 */
export const ORDER_WIRE_FIELDS = [
  'account_id',
  'arrival_price',
  'avg_fill_price',
  'commission',
  'decision_price',
  'filled_quantity',
  'instrument_id',
  'order_id',
  'order_type',
  'price',
  'quantity',
  'rejection_reason',
  'side',
  'slippage',
  'status',
  'strategy_id',
  'timestamp_ns',
] as const
export type ORDER_WIRE_FIELDSType = (typeof ORDER_WIRE_FIELDS)[number]

/** StrategyStatus 字段集合 */
export const STRATEGY_WIRE_FIELDS = [
  'last_update_ns',
  'max_drawdown',
  'order_count',
  'parameters',
  'position_count',
  'sharpe_ratio',
  'status',
  'strategy_id',
  'strategy_name',
  'total_pnl',
  'trades_today',
  'win_rate',
] as const
export type STRATEGY_WIRE_FIELDSType = (typeof STRATEGY_WIRE_FIELDS)[number]

/** 订单状态权威拼写集合（CANCELED 单 L） */
export const ORDER_STATUS_VALUES = [
  'ACCEPTED',
  'CANCELED',
  'EXPIRED',
  'FILLED',
  'PARTIALLY_FILLED',
  'REJECTED',
  'SUBMITTED',
] as const
export type ORDER_STATUS_VALUESType = (typeof ORDER_STATUS_VALUES)[number]

/** 订单状态历史别名 → 权威拼写映射（前端兼容旧推送） */
export const ORDER_STATUS_ALIASES: Record<string, string> = {
  'CANCELLED': 'CANCELED',
  'NEW': 'SUBMITTED',
} as const

/** 策略生命周期状态权威拼写集合 (L-32 修复 2026-07-21: 替代 index.ts 手写 StrategyStatusValue 的 4 值缩水版, 覆盖 wire_schema.py 全部 11 个状态) */
export const STRATEGY_STATUS_VALUES = [
  'DEGRADED',
  'DISPOSED',
  'FAULTED',
  'PAUSED',
  'READY',
  'RESUMING',
  'RUNNING',
  'STARTING',
  'STOPPED',
  'STOPPING',
  'UNKNOWN',
] as const
export type STRATEGY_STATUS_VALUESType = (typeof STRATEGY_STATUS_VALUES)[number]

/** WebSocket envelope.type 白名单 */
export const WS_MESSAGE_TYPES = [
  'account_status',
  'alert',
  'algo_update',
  'attribution_update',
  'auth_success',
  'backpressure',
  'backtest_update',
  'dashboard',
  'error',
  'grid_progress',
  'kline_update',
  'l2_aggregated',
  'l2_metrics',
  'metrics',
  'nav_update',
  'order_event',
  'pong',
  'position_update',
  'quote',
  'risk_summary',
  'snapshot_loaded',
  'strategy_update',
  'subscribed',
  'tca_update',
  'trade_channel_changed',
  'unsubscribed',
  'walkforward_progress',
] as const
export type WS_MESSAGE_TYPESType = (typeof WS_MESSAGE_TYPES)[number]

/** WebSocket 可订阅 topic 白名单 */
export const WS_TOPICS = [
  'accounts',
  'algo',
  'attribution',
  'backtest.grid',
  'backtest.progress',
  'backtest.walkforward',
  'dashboard',
  'kline',
  'l2_aggregated',
  'l2_metrics',
  'nav',
  'orders',
  'positions',
  'quotes',
  'risk',
  'strategies',
  'system.metrics',
  'system.status',
  'tca',
] as const
export type WS_TOPICSType = (typeof WS_TOPICS)[number]
