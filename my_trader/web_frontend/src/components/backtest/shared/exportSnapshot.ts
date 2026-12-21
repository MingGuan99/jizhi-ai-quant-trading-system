import type { BacktestJob, BacktestResult } from './types'
import { exportExecutionEvidence } from './backtestManifest'

/**
 * F7 修复 (2026-07-18): 回测导出配置快照（复现性）.
 *
 * 评估发现导出产物不含策略/参数/费用等配置，用户拿到导出文件无法复现回测。
 * 该快照随 JSON/XLSX 导出附带。
 *
 * 覆盖范围：快照字段取自 BacktestJob wire（GET /api/backtest/jobs 实际返回），
 * 包括 strategy/symbol/区间/资金/参数/venue_config/data_type/data_source/universe/strategies。
 * BUG-BT-F302（回测全链路 Round1 / R6，2026-08-19）：补齐 I1-021 已证后端 job dict
 * 持久化的高级字段 fill_price_mode / adjust_mode / data_period / exec_algorithms /
 * per_venue_configs —— 旧快照（v2）丢失这些键，next_open 成交假设、前复权、
 * 非 legacy 周期任务的导出文件按快照复现会静默回落默认口径。版本升至 3。
 */
export interface BacktestConfigSnapshot {
  execution_evidence: ReturnType<typeof exportExecutionEvidence>
  job_id: string
  strategy_id: string | null
  symbol: string
  start_date: string | null
  end_date: string | null
  initial_capital: number | null
  parameters: Record<string, unknown> | null
  engine: string
  venue_config: Record<string, unknown> | null
  data_type: string | null
  data_source: string | null
  universe: Record<string, unknown> | null
  strategies: Array<Record<string, unknown>> | null
  /** BUG-BT-F302: 成交价假设 close / next_open（I1-021 后端持久化字段） */
  fill_price_mode: string | null
  /** BUG-BT-F302: 复权模式 none / front / back */
  adjust_mode: string | null
  /** BUG-BT-F302: 数据周期（1m/5m/.../1M；legacy 缺省 null） */
  data_period: string | null
  /** BUG-BT-F302: 执行算法（TWAP/VWAP 等；未配置 null） */
  exec_algorithms: string[] | null
  /** BUG-BT-F302: 多账户 per-venue 配置 */
  per_venue_configs: Record<string, Record<string, unknown>> | null
  exported_at: string
  snapshot_version: 3
}

/**
 * 由 job 元数据 + 结果构造配置快照。
 * job 可能缺失（结果还在但列表未加载），此时仅 result 可得字段兜底，其余置 null。
 */
export function buildConfigSnapshot(
  job: BacktestJob | undefined,
  result: BacktestResult,
  exportedAt: Date = new Date(),
): BacktestConfigSnapshot {
  return {
    execution_evidence: exportExecutionEvidence(result),
    job_id: result.job_id,
    strategy_id: job?.strategy_id ?? null,
    symbol: job?.symbol ?? result.symbol,
    start_date: job?.start_date ?? null,
    end_date: job?.end_date ?? null,
    initial_capital: job?.initial_capital ?? null,
    parameters: job?.parameters ?? null,
    engine: result.job_manifest?.engine ?? 'unknown',
    venue_config: job?.venue_config ?? null,
    data_type: job?.data_type ?? null,
    data_source: job?.data_source ?? null,
    universe: job?.universe ?? null,
    strategies: job?.strategies ?? null,
    fill_price_mode: job?.fill_price_mode ?? null,
    adjust_mode: job?.adjust_mode ?? null,
    data_period: job?.data_period ?? null,
    exec_algorithms: job?.exec_algorithms ?? null,
    per_venue_configs: job?.per_venue_configs ?? null,
    exported_at: exportedAt.toISOString(),
    snapshot_version: 3,
  }
}
