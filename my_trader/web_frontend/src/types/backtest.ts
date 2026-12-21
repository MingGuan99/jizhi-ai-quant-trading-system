/** P0-04 (2026-11-03): 'qlib' 仅作存量历史 job 行的读取兼容保留
 * （research_worker 泳道已退役，UI 不再产出新 qlib 任务） */
export type BacktestEngine = 'nt' | 'qlib' | 'ideal' | 'unknown'
export interface BacktestJobManifest {
  schema_version: 1
  run_id: string
  engine: BacktestEngine
  semantic_mode: 'execution_fidelity' | 'signal_research' | 'nt_research_diagnostic' | 'idealized_diagnostic' | null
  strategy_id: string
  evidence_status: 'pending' | 'verified' | 'unverified' | 'blocked'
  pit_status: 'verified' | 'unknown' | 'invalid'
  usage: 'snapshot_research' | 'historical_pit'
  as_of: string | null
  available_at: string | null
  input_manifest_ref: Record<string, unknown> | null
  effective_config_ref: string | Record<string, unknown> | null
  result_schema_version: 1
  provenance: Record<string, unknown> | null
  fallback_policy: 'fail_closed' | 'explicit_opt_in'
  research_input?: unknown
  research_effective_config?: Record<string, unknown> | null
  parent_run_id?: string | null
}

/** 回测链路公开的三类快照指纹；旧 data_snapshot_hash 不属于新类型。 */
export interface BacktestSnapshotFingerprints {
  query_snapshot_hash?: string
  content_snapshot_hash?: string
  manifest_hash?: string
}
/** 风险事实只消费原顶层字段。 */
export interface BacktestEvidence {
  job_manifest?: BacktestJobManifest | null
  engine_kind?: string
  valuation_kind?: string
  nt_engine_run?: boolean
  risk_engine_bypass?: boolean
  research_only?: boolean
  diagnostic_only?: boolean
  tradable_nav_available?: boolean
  promotion_allowed?: boolean
  promotion_requires?: unknown
}

/**
 * E-P2-1/2 (2026-07-23): 回测核心数据类型 — store / websocket 权威源。
 * UI 层 shared/types.ts re-export 本模块，避免 store 反向依赖 components。
 */

export interface BacktestJob extends BacktestEvidence, BacktestSnapshotFingerprints {
  job_id: string
  strategy_id: string
  symbol: string
  start_date: string
  end_date: string
  initial_capital: number
  // MED-07 修复 (2026-07-16): 新增 CANCELLED 第 5 态, 区分用户主动取消与回测真实失败.
  // FE-01 修复 (2026-07-21): 新增 RESUMED 第 6 态, 对齐后端 /api/backtest/resume/{job_id}
  // I1-027 (2026-08-17): 新增 QUEUED —— 后端 _JOB_ACTIVE_STATUSES 含 Engine 排队态
  // (backtest_common.py:117)，前端联合缺失会把它误当未知终态（不可取消/断连不轮询）。
  status: 'PENDING' | 'QUEUED' | 'RUNNING' | 'PAUSED' | 'DONE' | 'FAILED' | 'CANCELLED' | 'RESUMED'
  progress: number
  created_at: number
  /** 开始时间戳 (ms)，用于 ETA 计算 */
  started_at?: number
  error?: string
  /** B1：结构化错误码（DATA_NOT_FOUND / ENGINE_CRASH …） */
  error_code?: string
  /** B1：用户可读建议（与 error 并存，向后兼容） */
  error_hint?: string
  /** B4：运行阶段 loading_data / warmup / running / aggregating */
  stage?: string
  stage_message?: string
  parameters?: Record<string, unknown>
  /** HIGH-08: 标记 job 数据来源 'nt' | 'qlib'（'qlib' 仅存量历史行只读） */
  engine?: BacktestEngine
  strategy_commit_sha?: string
  venue_config?: Record<string, unknown>
  /** Q-P2-1: 与后端调度/执行契约对齐的可选高级字段 */
  fill_model?: Record<string, unknown>
  latency_model?: Record<string, unknown>
  data_type?: string
  data_source?: string
  universe?: Record<string, unknown>
  strategies?: Array<Record<string, unknown>>
  tags?: string[]
  /** I1-021 (2026-08-17): 后端 job dict 实际持久化的高级字段（backtest_jobs.py
   * 组装处逐键写入），此前类型缺失导致 rerunBacktest 取不到、重跑静默回落默认值。 */
  fill_price_mode?: string
  adjust_mode?: string
  data_period?: string
  exec_algorithms?: string[]
  per_venue_configs?: Record<string, Record<string, unknown>>
  /** GAP-08：定时/批量回测的 NT 高级装配字段。 */
  conditional_orders?: Array<Record<string, unknown>>
  sizing_method?: string
  sizing_params?: Record<string, unknown>
  extra_venues?: Array<Record<string, unknown>>
}

export interface BacktestMetrics {
  total_return_pct: number
  annualized_return_pct: number
  max_drawdown_pct: number
  sharpe_ratio: number
  sortino_ratio: number
  calmar_ratio: number
  total_trades: number
  win_rate_pct: number
  profit_factor: number
  rolling_sharpe_60d?: Array<number | null>
  rolling_return_60d?: Array<number | null>
  avg_trade_pnl?: number
  avg_win_pnl?: number
  avg_loss_pnl?: number
  max_consecutive_wins?: number
  max_consecutive_losses?: number
  profit_factor_pct?: number
  recovery_factor?: number
  profit_to_max_drawdown?: number
  skewness?: number
  kurtosis?: number
  volatility_pct?: number
  downside_deviation?: number
  upside_deviation?: number
  omega_ratio?: number
  info_ratio?: number
  treynor_ratio?: number
  alpha_pct?: number
  beta?: number
  var_95?: number
  cvar_95?: number
  max_drawdown?: number
  annualized_return?: number
  win_rate?: number
  // collect_results/hyperopt 合法附带来源、质量状态、费用诊断及递归扩展元数据。
  // 已声明指标仍保留具体类型；扩展键由消费方做类型收窄。
  [key: string]: unknown
}

export interface BacktestResult extends BacktestEvidence, BacktestSnapshotFingerprints {
  engine?: BacktestEngine
  job_id: string
  symbol: string
  equity_curve: Array<{ time: number; value: number; pnl: number }>
  trades: Array<{ time: number; symbol: string; side: string; price: number; quantity: number; pnl?: number; fee?: number; fee_basis?: "estimated"; nt_commission?: number | null; nt_commission_currency?: string | null }>
  metrics?: BacktestMetrics
  stats?: BacktestStats
  notes?: string
  /**
   * PR-4 修复 3 (2026-08-04): 后端数据质量契约字段 —— 数据来源 (real 真实 /
   * synthetic 合成 / file 文件) 与告警列表。旧结果无此字段, 消费方须容忍缺失。
   */
  data_quality?: DataQualityInfo
  /** 实际使用的数据周期 (1m/5m/.../1M); 无周期概念 (tick/缺省 legacy) 为 null */
  data_period?: string | null
  /**
   * F1 (2026-08-05): 后端顶层数据警示列表（与 data_quality.warnings 并列，
   * 覆盖数据源/周期层面的告警）。旧结果无此字段，消费方须容忍缺失。
   */
  data_warnings?: string[]
  /**
   * F7 (2026-08-05): 后端终态结果因过大被精简下发时为 true，
   * 前端需提示用户完整数据见结果文件/导出。
   */
  result_truncated?: boolean
  by_instrument?: Record<string, {
    pnl?: number
    trades?: number
    win_rate?: number
    buys?: number
    sells?: number
    /** 按成交行估算的总费用，含最低佣金；不等于 NT 实扣佣金。 */
    fees?: number
  }>
  attribution?: {
    factors: Array<{ factor: string; exposure: number; contribution: number; p_value?: number }>
    total_return: number
    alpha: number
    r_squared: number
  }
}

/** PR-4 修复 3: 回测数据质量信息 (后端契约, 旧结果可能缺失) */
export interface DataQualityInfo {
  origin: 'real' | 'synthetic' | 'file'
  warnings?: string[]
}

/** 统一指标类型：BacktestStats 已收敛为 BacktestMetrics 的类型别名 */
export type BacktestStats = BacktestMetrics

export type UnifiedBacktestMetrics = BacktestMetrics

export interface BacktestExperiment {
  id: string
  name: string
  job_ids: string[]
  created_at: number
  updated_at: number
}

/** WalkForward 段。字段 optional + 索引签名兜底 WS 增量推送 */
export interface WfSegment {
  segment_id?: number
  is_score?: number
  segment?: number
  is_days?: number
  oos_days?: number
  best_params?: Record<string, unknown> | null
  is_value?: number | null
  oos_metrics?: Partial<BacktestMetrics> | null
  error?: string
  params?: Record<string, unknown>
  equity_curve_is?: Array<{ time: number; value: number }> | null
  equity_curve_oos?: Array<{ time: number; value: number }> | null
  is_start?: string
  is_end?: string
  oos_start?: string
  oos_end?: string
  [k: string]: unknown
}

export interface WfJob extends BacktestEvidence {
  job_id: string
  status: 'PENDING' | 'RUNNING' | 'DONE' | 'FAILED' | 'CANCELLED'
  progress: number
  segments: WfSegment[]
  started_at: number
  updated_at: number
  strategy_id?: string
  symbol?: string
  total_days?: number
  n_segments?: number
  is_oos_ratio?: number
  n_trials_per_segment?: number
  objective?: string
  result?: { oos_mean_value: number; oos_std_value: number; segments: WfSegment[] } | null
  error?: string
  engine?: BacktestEngine
  [k: string]: unknown
}

export interface GridComboResult {
  combo_id?: number | string
  params?: Record<string, unknown>
  metrics?: Partial<BacktestMetrics> | null
  objective_value?: number
  status?: string
  error?: string
  [k: string]: unknown
}

/** @deprecated 使用 GridComboResult */
export type GridResult = GridComboResult

export interface GridJob extends BacktestEvidence {
  job_id: string
  status: 'PENDING' | 'RUNNING' | 'DONE' | 'FAILED' | 'CANCELLED'
  progress: number
  completed: number
  total: number
  results: GridComboResult[]
  started_at: number
  updated_at: number
  strategy_id?: string
  symbol?: string
  start_date?: string
  end_date?: string
  param_grid?: Record<string, Array<number | string>>
  objective?: string
  total_combos?: number
  best?: { params: Record<string, unknown>; metrics: Record<string, number>; objective_value: number } | null
  created_at?: number
  error?: string
  engine?: BacktestEngine
  [k: string]: unknown
}
