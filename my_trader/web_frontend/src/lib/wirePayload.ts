import type { OrderEventData, PositionData, QuoteData, StrategyStatusData } from '@/types'
import { WS_MESSAGE_TYPES } from '@/types/wire-generated'

/** 消息消费边界的基础形状；不要求增量帧带齐所有可选字段。 */
export function isWireRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/** 身份必须是非空字符串；已出现的数字字段须有限，nullable 字段允许 null。 */
export function hasWireFields(
  value: unknown,
  identity: string,
  numeric: readonly string[] = [],
  nullableNumeric: readonly string[] = [],
  strings: readonly string[] = [],
  nullableStrings: readonly string[] = [],
): value is Record<string, unknown> {
  if (!isWireRecord(value) || typeof value[identity] !== 'string' || value[identity].length === 0) return false
  const validNumber = (key: string, nullable: boolean) => {
    const field = value[key]
    return field === undefined || (nullable && field === null)
      || (typeof field === 'number' && Number.isFinite(field))
  }
  return numeric.every((key) => validNumber(key, false))
    && nullableNumeric.every((key) => validNumber(key, true))
    && optionalFields(value, strings, (field) => typeof field === 'string')
    && optionalFields(value, nullableStrings, (field) => field === null || typeof field === 'string')
}

/** 各入口共享同一核心字段判定，广播快照不得绕开消息入口校验。 */
export function isWireQuote(value: unknown): value is QuoteData {
  return hasWireFields(value, 'instrument_id', ['timestamp_ns'], ['last_price', 'bid_price', 'ask_price',
    'bid_size', 'ask_size', 'volume', 'turnover', 'open', 'high', 'low', 'pre_close', 'upper_limit',
    'lower_limit', 'num_trades', 'lot_size', 'tick_size'], ['exchange'], ['name'])
    && optionalFields(value as Record<string, unknown>, ['bid_prices', 'ask_prices', 'bid_sizes', 'ask_sizes'],
      (field) => field === null || (Array.isArray(field) && field.every(finite)))
}
export function isWirePosition(value: unknown): value is PositionData {
  return hasWireFields(value, 'instrument_id', ['quantity', 'timestamp_ns'], ['avg_entry_price',
    'unrealized_pnl', 'realized_pnl', 'margin_used', 'today_qty', 'yesterday_qty'], ['side', 'account_id'])
}
export function isWireOrder(value: unknown): value is OrderEventData {
  return hasWireFields(value, 'order_id', ['quantity', 'filled_quantity', 'timestamp_ns'], ['price',
    'avg_fill_price', 'commission', 'slippage', 'decision_price', 'arrival_price'],
  ['instrument_id', 'side', 'order_type', 'status', 'strategy_id', 'rejection_reason', 'account_id'])
}
export function isWireStrategy(value: unknown): value is StrategyStatusData {
  return hasWireFields(value, 'strategy_id', ['position_count', 'order_count'], ['total_pnl',
    'win_rate', 'sharpe_ratio', 'max_drawdown', 'trades_today', 'last_update_ns'], ['strategy_name', 'status'])
    && optionalFields(value as Record<string, unknown>, ['parameters'], (field) => field === null || isWireRecord(field))
}

function optionalFields(value: Record<string, unknown>, fields: readonly string[], valid: (field: unknown) => boolean): boolean {
  return fields.every((key) => value[key] === undefined || valid(value[key]))
}
const finite = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value)
function numericRecord(value: unknown, fields: readonly string[], nullable: readonly string[] = []): value is Record<string, unknown> {
  return isWireRecord(value) && fields.every((key) => finite(value[key]))
    && nullable.every((key) => value[key] === null || finite(value[key]))
}
function curve(value: unknown): boolean {
  return Array.isArray(value) && value.every((point) => numericRecord(point, ['time', 'value']))
}

/** 风险摘要是完整聚合快照：坏明细整帧拒收，避免过滤后明细与总额失去一致性。 */
export function isWireRiskSummary(value: unknown): boolean {
  if (!isWireRecord(value) || !isWireRecord(value.positions) || !isWireRecord(value.account)) return false
  const positions = value.positions
  return numericRecord(positions, ['count', 'total_market_value', 'total_pnl', 'total_unrealized_pnl',
    'total_realized_pnl', 'total_margin', 'long_exposure', 'short_exposure', 'net_exposure',
    'gross_exposure', 'net_exposure_pct', 'margin_ratio_pct'])
    && numericRecord(value.account, ['equity', 'balance', 'daily_loss'], ['max_daily_loss'])
    && numericRecord(value.strategies, ['count', 'active', 'total_pnl'])
    && Array.isArray(positions.breakdown)
    && positions.breakdown.every((item) => hasWireFields(item, 'instrument_id', [], [], ['side'])
      && typeof item.side === 'string'
      && numericRecord(item, ['quantity', 'market_value', 'unrealized_pnl', 'realized_pnl', 'margin_used']))
}

/** metrics 是开放生产结果：只锁定已声明数字指标与滚动列，保留合法递归元数据。
 * collect_results 另含费用/权益诊断对象；hyperopt 还附质量状态、来源、条件单及场所列表。
 * 对所有 value 套 number 会把合法 grid/WF 完整帧丢掉。
 */
function backtestMetrics(value: unknown): boolean {
  if (value === null) return true
  if (!isWireRecord(value)) return false
  const numbers = ['total_return_pct', 'annualized_return_pct', 'max_drawdown_pct', 'sharpe_ratio',
    'sortino_ratio', 'calmar_ratio', 'total_trades', 'win_rate_pct', 'profit_factor', 'avg_trade_pnl',
    'avg_win_pnl', 'avg_loss_pnl', 'max_consecutive_wins', 'max_consecutive_losses', 'profit_factor_pct',
    'recovery_factor', 'profit_to_max_drawdown', 'skewness', 'kurtosis', 'volatility_pct',
    'downside_deviation', 'upside_deviation', 'omega_ratio', 'info_ratio', 'treynor_ratio', 'alpha_pct',
    'beta', 'var_95', 'cvar_95', 'max_drawdown', 'annualized_return', 'win_rate']
  return optionalFields(value, numbers, (field) => field === null || finite(field))
    && optionalFields(value, ['rolling_sharpe_60d', 'rolling_return_60d'], (field) => field === null
      || (Array.isArray(field) && field.every((item) => item === null || finite(item))))
}

/** 增量任务载荷保留缺省/null 段语义，已出现的集合及元素必须可供结果组件消费。 */
function backtestPatch(type: string, value: unknown): boolean {
  if (!hasWireFields(value, 'job_id', ['progress', 'started_at', 'completed', 'total'], [],
    ['status', 'stage', 'stage_message', 'error_code', 'error_hint'], ['error'])) return false
  if (!optionalFields(value, ['equity_curve_snapshot'], curve)) return false
  if (type === 'walkforward_progress' && value.segment != null) {
    const segment = value.segment
    if (!isWireRecord(segment)
      || !optionalFields(segment, ['segment_id', 'is_score', 'segment', 'is_days', 'oos_days'], finite)
      || !optionalFields(segment, ['is_value'], (field) => field === null || finite(field))
      || !optionalFields(segment, ['error', 'is_start', 'is_end', 'oos_start', 'oos_end'], (field) => typeof field === 'string')
      || !optionalFields(segment, ['best_params', 'params'], (field) => field === null || isWireRecord(field))
      || !optionalFields(segment, ['oos_metrics'], backtestMetrics)
      || !optionalFields(segment, ['equity_curve_is', 'equity_curve_oos'], (field) => field === null || curve(field))) return false
  }
  if (type === 'grid_progress' && value.latest != null) {
    const latest = value.latest
    if (!isWireRecord(latest)
      || !optionalFields(latest, ['combo_id'], (field) => typeof field === 'string' || finite(field))
      || !optionalFields(latest, ['objective_value'], (field) => field === null || finite(field))
      || !optionalFields(latest, ['status', 'error'], (field) => typeof field === 'string')
      || !optionalFields(latest, ['params'], isWireRecord)
      || !optionalFields(latest, ['metrics'], backtestMetrics)) return false
  }
  return true
}

/** 实际订阅消息的结构边界；业务枚举和值域仍由所属领域裁决。 */
export function isConsumableWsPayload(type: string, value: unknown): boolean {
  // 所有可达消息必须先命中协议真源白名单。未知 type 即使带有看似合法的
  // data 也不得进入 Manager 的 default 分支，避免后端扩展/拼写错误被静默吞掉。
  // auth_failed 是旧服务端在 close(4001) 前可能发送的防御性控制帧，虽已从
  // 当前 wire schema 退役，前端仍保留显式处理，因此单独允许其通过。
  if (!(WS_MESSAGE_TYPES as readonly string[]).includes(type) && type !== 'auth_failed') return false
  if (!isWireRecord(value)) return false
  switch (type) {
    case 'quote': return isWireQuote(value)
    case 'order_event': return isWireOrder(value)
    case 'position_update': return isWirePosition(value)
    case 'strategy_update': return isWireStrategy(value)
    case 'risk_summary': return isWireRiskSummary(value)
    case 'snapshot_loaded':
      return optionalFields(value, ['strategies', 'positions', 'orders'], finite)
        && optionalFields(value, ['engine_online'], (field) => typeof field === 'boolean')
    case 'dashboard':
      return optionalFields(value, ['quote_count', 'total_quotes', 'position_count', 'pending_orders', 'active_strategies',
        'total_pnl', 'order_buffer_size', 'cash', 'equity', 'balance', 'total_equity', 'available_cash',
        'fund_as_of', 'unrealized_pnl', 'orders_today'], (field) => field === null || finite(field))
        // Dashboard 的 positions 是可选快照；容器错型必须整帧拒绝，成员错型
        // 则交由 mergePositionsSnapshot 逐项隔离，以保留同帧其它有效持仓。
        && optionalFields(value, ['positions'], (field) => Array.isArray(field))
    case 'l2_metrics':
      return hasWireFields(value, 'instrument_id', ['ts_event', 'timestamp_ns', 'total_bid_vol', 'total_ask_vol',
        'cumulative_vwap_bid', 'cumulative_vwap_ask', 'wall_size_bid', 'wall_level_bid', 'wall_size_ask',
        'wall_level_ask', 'spread_abs', 'impact_buy_size', 'levels_used'], ['wall_price_bid', 'wall_price_ask'])
        && numericRecord(value, ['obi_top5', 'obi_top10', 'obi_weighted',
        'bid_ask_ratio', 'spread_bps', 'hhi_bid', 'hhi_ask', 'depth_slope_bid', 'depth_slope_ask',
        'depth_r_squared_bid', 'depth_r_squared_ask', 'impact_buy_10w', 'impact_sell_10w'])
    case 'l2_aggregated':
      return hasWireFields(value, 'instrument_id', ['obi_fast', 'bid_wall_tier', 'ask_wall_tier', 'ts_event', 'timestamp_ns'])
        && ['bid_tiers', 'ask_tiers'].every((key) => Array.isArray(value[key])
          && value[key].every((tier) => numericRecord(tier, ['mid_price', 'agg_vol', 'price_span'])
            && typeof tier.level_range === 'string'))
    case 'account_status':
      return hasWireFields(value, 'account_id', ['available_cash', 'total_position_value', 'daily_pnl', 'pending_order_count'])
        && typeof value.is_connected === 'boolean'
    case 'metrics':
      return optionalFields(value, ['timestamp'], finite)
        && optionalFields(value, ['cpu_percent', 'cpu_cores', 'memory_rss_mb', 'memory_vms_mb', 'memory_percent',
          'load_1m', 'load_5m', 'load_15m', 'open_files', 'threads', 'latency_p99_ns', 'throughput_per_sec', 'uptime_seconds'],
        (field) => field === null || finite(field))
    case 'alert':
      return typeof value.title === 'string' && typeof value.level === 'string' && typeof value.message === 'string'
        && optionalFields(value, ['timestamp'], finite)
    case 'algo_update':
      return hasWireFields(value, 'id', ['total_qty', 'filled_qty', 'submitted_qty', 'child_count', 'slices', 'duration_sec',
        'display_qty', 'started_at', 'ends_at'], ['price_limit'], ['type', 'symbol', 'side', 'status', 'notes'], ['error'])
    case 'trade_channel_changed':
      return hasWireFields(value, 'active_channel', [], [], ['active_unavailable_reason', 'engine_active_channel'])
        && optionalFields(value, ['active_is_available', 'level1_whole_subscribed', 'channel_diverged'], (field) => typeof field === 'boolean')
        && optionalFields(value, ['available_channels'], (channels) => Array.isArray(channels)
          && channels.every((channel) => hasWireFields(channel, 'id', [], [], ['label', 'description', 'unavailable_reason'])
            && optionalFields(channel, ['requires_windows', 'is_default', 'is_available'], (field) => typeof field === 'boolean')))
        && optionalFields(value, ['warnings'], (warnings) => Array.isArray(warnings) && warnings.every((field) => typeof field === 'string'))
    case 'kline_update':
      return hasWireFields(value, 'instrument_id', ['t', 'o', 'h', 'l', 'c', 'timestamp_ns'], ['v'], ['period'])
    case 'backpressure':
      return typeof value.paused === 'boolean' && optionalFields(value, ['queue_fill', 'consumer_rate_bps'], (field) => field === null || finite(field))
    case 'backtest_update': case 'walkforward_progress': case 'grid_progress': return backtestPatch(type, value)
    default: return true
  }
}
