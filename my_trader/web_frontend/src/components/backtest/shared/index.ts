/**
 * backtest/shared barrel（S-P2-5）
 *
 * 分区约定（勿再混装扩张语义）:
 *  1) UI 叶子组件
 *  2) 计算 / 导出快照工具
 *  3) 持久化 / storageKeys
 *  4) 分析·报表·分享 API（backtestApi；核心 jobs CRUD 走 DataService + useBacktestApi）
 *  5) 共享类型
 */

// ─── 1) UI ───────────────────────────────────────────────────────────────────
export { ProgressBar } from './ProgressBar'
export { JobCard } from './JobCard'
export { EmptyState } from './EmptyState'
export { ErrorBoundary } from './ErrorBoundary'
export { TradesTable } from './TradesTable'
export type { TradesTableProps } from './TradesTable'
export { JobErrorPanel } from './JobErrorPanel'

// ─── 2) 工具 ─────────────────────────────────────────────────────────────────
export { computeStats } from './computeStats'
export { buildConfigSnapshot } from './exportSnapshot'
export type { BacktestConfigSnapshot } from './exportSnapshot'

// ─── 3) 持久化 ───────────────────────────────────────────────────────────────
export { safeParse, safeWrite } from './storage'
export {
  LS_BACKTEST_DRAFT,
  LS_WF_DRAFT,
  LS_GRID_DRAFT,
  LS_TEMPLATES,
  LS_JOB_TAGS,
  LS_NOTES_PREFIX,
  LS_DASH_SECTION_CORE_CHARTS,
  LS_DASH_SECTION_TRADE_ANALYSIS,
  LS_DASH_SECTION_ANALYSIS,
  LS_DASH_SECTION_BASELINE_DEPLOY,
} from './storageKeys'

// ─── 4) API（分析 / 报表 / 分享 / 调度 等）───────────────────────────────────
export {
  getBaselineTrend,
  getBaselineCompare,
  postCorrelationMatrix,
  postStatisticalSignificance,
  runSensitivityAnalysis,
  runMonteCarlo,
  getSchedules,
  getSchedule,
  createSchedule,
  setScheduleEnabled,
  deleteSchedule,
  triggerSchedule,
  getMarketplaceTemplates,
  getSymbolOptions,
  deployToLive,
  getLiveDeployStatus,
  getSystemAuditLogs,
  compareBacktests,
  runOverfittingAnalysis,
  runStatisticalTests,
  runSurvivorshipCheck,
  getBenchmark,
  getResultNotes,
  saveResultNotes,
  getReport,
  shareResult,
  listShares,
  revokeShare,
  getShareAccessLog,
  getCatalogStats,
  getCatalogDataTypes,
  listBacktestJobs,
} from './backtestApi'

// ─── 5) 类型 ─────────────────────────────────────────────────────────────────
export type { GridDraft, WfDraft, BacktestJob, BacktestExperiment, BacktestDraft } from './types'
