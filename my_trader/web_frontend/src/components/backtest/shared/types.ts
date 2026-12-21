/** E-P2-1/2: store 核心类型上移至 @/types/backtest，此处 re-export 保持 UI 导入兼容 */
export type {
  BacktestJob,
  BacktestMetrics,
  BacktestResult,
  BacktestStats,
  UnifiedBacktestMetrics,
  BacktestExperiment,
  WfSegment,
  WfJob,
  GridComboResult,
  GridResult,
  GridJob,
  DataQualityInfo,
  BacktestSnapshotFingerprints,
} from '@/types/backtest'

/** E-P2-7: 定时任务类型权威源为 backtestApi，避免双份 interface */
export type { ScheduledBacktest } from './backtestApi'

/** Universe 标的池配置（对齐后端 POST /api/backtest/run 的 universe 字段） */
export interface UniverseConfig {
  /** 标的池类型：预定义指数成分 / 行业 / 概念 / 自定义清单 */
  type: 'predefined' | 'industry' | 'concept' | 'custom'
  /** 类型对应值（如指数代码、行业名、逗号分隔标的清单） */
  value: string
  /** 标的池最大数量（后端上限 500） */
  max_size?: number
}

/** @deprecated 使用 UniverseConfig（同义别名，向后兼容旧引用） */
export type BacktestUniverse = UniverseConfig

/**
 * Stage 4 修复 (2026-07-21): 策略配置 schema，用于 StepParameters 动态表单渲染.
 * 字段对齐后端 StrategyConfigSchema（int/float/decimal/enum/bool/string）.
 */
export interface StrategyConfigField {
  name: string
  type: 'int' | 'float' | 'decimal' | 'enum' | 'bool' | 'string'
  default: number | string | boolean
  min?: number
  max?: number
  step?: number
  options?: string[]
  optional?: boolean
}

export interface StrategyConfigSchema {
  fields: StrategyConfigField[]
}

/** 回测数据类型（对齐后端 BacktestConfig.data_type / _VALID_DATA_TYPE） */
export type BacktestDataType = 'bar' | 'tick' | 'orderbook_deltas'

/**
 * 仓位管理（position sizing）方法.
 * equal_weight 为默认兜底（submitBacktest 在 draft 缺省时也按 equal_weight 提交）.
 *
 * GAP-08（2026-09-20）：由请求校验、job wire 和 NT StrategyConfig 共同消费。
 */
export type SizingMethod =
  | 'equal_weight'
  | 'kelly'
  | 'fixed_fractional'
  | 'risk_parity'
  | 'volatility_target'

/** G-13 P2 修复: 各 sizing 方法的参数（按 method 取对应字段，缺省时前端展示默认值）. */
export interface SizingParams {
  kelly_fraction?: number
  fixed_fraction?: number
  risk_budget?: number
  target_volatility?: number
  reference_price?: number
  target_quantity?: number
  lot_size?: number
}

/** 2026-08-04 datadir 改造: 回测数据周期（与后端 _XT_PERIODS_WIRE 白名单对齐）.
 * undefined = 默认（日线 BarType 1-MINUTE legacy 行为） */
export type BacktestDataPeriod = '1m' | '5m' | '15m' | '30m' | '60m' | '1d' | '1w' | '1M'

export interface BacktestDraft {
  strategy_id: string
  symbol: string
  start_date: string
  end_date: string
  initial_capital: number
  parameters: string
  oms_type: string
  account_type: string
  book_type: string
  currency: string
  commission_rate?: number
  slippage?: number
  stamp_tax?: number
  /** 标的模式：单标的 / Universe 标的池（缺省 single，兼容旧草稿） */
  instrument_mode?: 'single' | 'universe'
  /** Universe 标的池配置（instrument_mode==='universe' 时生效） */
  universe?: UniverseConfig
  /** 数据类型（缺省 'bar'，由后端兜底）；兼容 G-15 的 'bar'|'tick' 子集 */
  data_type?: BacktestDataType
  /** 数据源：空= catalog 默认；CSV/Parquet 路径（replay:// 已随 HXMR 链退役，输入显式报错） */
  data_source?: string
  /** 仓位管理方法；在 NT StrategyConfig 构造前解析 */
  sizing_method?: SizingMethod
  /** 仓位管理参数；按 method 校验后送入 NT Engine */
  sizing_params?: SizingParams
  /** B2 (2026-07-21): 成交价假设 — close(当根收盘, 默认) / next_open(次日开盘) */
  fill_price_mode?: 'close' | 'next_open'
  /** B3 (2026-07-21): 复权模式 — none(不复权, 默认) / front(前复权) / back(后复权) */
  adjust_mode?: 'none' | 'front' | 'back'
  /** 2026-08-04 datadir 改造: 数据周期（仅 bar 类型生效）— BarType 与 QMT 取数周期对齐;
   * 缺省不传维持后端 legacy 行为 */
  data_period?: BacktestDataPeriod
  /** G9 (2026-07-21): 多策略并发回测 — 策略列表，每个策略有独立参数.
   * I1-036 (2026-08-17): symbol 必填透传 —— 后端 _validate_strategies 要求每项带
   * instrument_id 或 symbol（二选一），缺失必 400。 */
  strategies?: Array<{ strategy_id: string; symbol?: string; parameters: string }>
  /** G10 (2026-07-21): 多账户配置 — 额外 venue 配置列表.
   * GAP-08：每项必须显式提供 name；服务端注册为 NT BacktestEngine venue。 */
  extra_venues?: Array<{
    name: string
    instrument_ids?: string[]
    oms_type: string
    account_type: string
    book_type: string
    currency: string
    commission_rate?: number
    slippage?: number
    stamp_tax?: number
  }>
  /** L-9 R8 修复 (2026-07-21): 执行算法 — TWAP/VWAP/POV/ICEBERG, 留空=不使用 */
  exec_algorithms?: string[]
  /** G11 (2026-07-21): 条件订单配置 — 止损、止盈、追踪止损订单 */
  conditional_orders?: ConditionalOrderConfig[]
}

export interface ConditionalOrderConfig {
  id: string
  type: 'stop_loss' | 'take_profit' | 'trailing_stop'
  side?: 'buy' | 'sell'
  trigger_price?: number
  trigger_percentage?: number
  order_price?: number
  order_percentage?: number
  trail_amount?: number
  trail_percentage?: number
  quantity?: number
  quantity_percentage?: number
  active_on_open?: boolean
}

export interface WfDraft {
  total_days: number
  n_segments: number
  is_oos_ratio: number
  n_trials_per_segment: number
  objective: string
  sampler: string
  /** BUG-BT-F702 (R8 2026-08-19): WF 端点唯一消费的数据源键（CSV/Parquet 路径，≤500 字符）。
   * 旧 data_type 键后端 /api/backtest/walkforward 不消费（接收即弃）——已移除；
   * 留空不传 → 后端 load_data(allow_synthetic=True) 走合成数据。 */
  data_source?: string
  /** 成交模型 JSON 文本（可选，留空=不传；合法键 prob_fill_on_limit/prob_slippage ∈ [0,1]、random_seed int，见 extras.py _validate_fill_model） */
  fill_model?: string
  /** 延迟模型 JSON 文本（可选，留空=不传；合法键 base/insert/update/cancel_latency_ms（数值 ms）或 *_latency_nanos（int ns），见 extras.py _validate_latency_model） */
  latency_model?: string
  /** GAP-2 (2026-07-23): 执行超时上限（秒，可选）∈ [300, 86400]，留空=后端默认 1800 */
  timeout_sec?: number
}

export interface GridDraft {
  param_grid: Record<string, number[]>
  objective: string
  sampler: string
  /** 数据类型（可选，留空=后端默认 bar；合法值 bar/tick/orderbook_deltas，见 extras.py _VALID_DATA_TYPE） */
  data_type?: string
  /** 成交模型 JSON 文本（可选，留空=不传；合法键 prob_fill_on_limit/prob_slippage ∈ [0,1]、random_seed int，见 extras.py _validate_fill_model） */
  fill_model?: string
  /** 延迟模型 JSON 文本（可选，留空=不传；合法键 base/insert/update/cancel_latency_ms（数值 ms）或 *_latency_nanos（int ns），见 extras.py _validate_latency_model） */
  latency_model?: string
  /** GAP-2 (2026-07-23): 执行超时上限（秒，可选）∈ [300, 86400]，留空=后端默认 1800 */
  timeout_sec?: number
  /** GAP-2 (2026-07-23): 组合级并发数（可选）∈ [1, 16]，留空=全局默认 4 */
  concurrency?: number
}
