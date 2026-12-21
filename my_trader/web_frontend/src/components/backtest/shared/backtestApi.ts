import { fetchWithAuth, apiUrl, authHeaders } from '@/lib/auth'
import { emitSessionEvent } from '@/lib/sessionBus'
import { requireManifestResponse } from './backtestManifest'
import type { ApiResult, SnapshotFingerprints } from './backtestFingerprints'

export type { ApiResult, SnapshotFingerprints } from './backtestFingerprints'

/**
 * 回测分析 / 报表 / 定时任务 API 函数族（端点单点收敛，R2-P1-03）。
 *
 * 职责边界:
 * - 本模块: 分析(过拟合/统计检验/幸存者偏差/敏感性/蒙特卡洛)、基准(趋势/对比/benchmark)、
 *   AI 解读、结果备注、报告/分享、系统审计日志、相关性/显著性/对比、定时任务、部署实盘、
 *   数据质量检查、标的候选。
 * - backtestDataService.ts: 页面核心数据 (jobs/result/wf/grid/experiments/batch/submit/catalog/pause/resume)。
 * - universeApi.ts: 标的池预览与列表。
 *
 * 约定: 除列表型便捷函数外，所有函数原样返回 fetchWithAuth 的 { data, ok, status }，
 * HTTP 状态语义（403/404/500）由调用方处理；网络层异常由调用方 try/catch。
 *
 * N-P2-2 (2026-07-23): 已删除死导出 fetchWfJobs/fetchGridJobs —— 列表权威走
 * BacktestDataService.getWfJobs / getGridJobs（经 useBacktestApi）。
 */

// ─── 定时任务（schedule）─────────────────────────────────────────────────────

/** 后端真实契约（web_monitor/routers/backtest_schedule.py） */
export interface ScheduledBacktest {
  schedule_id: string
  name: string
  cron_expression: string
  backtest_config: Record<string, unknown>
  created_at: string
  created_by: string
  enabled: boolean
  last_run_at: string | null
  last_run_status: string | null
  last_run_job_id: string | null
  last_error: string | null
  next_run_at: string | null
  run_count: number
}

/** 后端 GET /api/backtest/schedule 返回裸数组 list[dict]；兼容旧的 {schedules: [...]} 包裹格式 */
export type ScheduleListResponse = ScheduledBacktest[] | { schedules: ScheduledBacktest[] }

export interface CreateScheduleBody {
  name: string
  cron_expression: string
  backtest_config: Record<string, unknown>
}

export async function getSchedules(): Promise<ScheduledBacktest[]> {
  const { data, ok } = await fetchWithAuth<ScheduleListResponse>('/api/backtest/schedule')
  // I1-014: 非 2xx 抛出而非静默空列表 —— viewer/后端异常时面板显示错误
  // 而不是「无定时任务」误导（与 previewUniverse 抛错口径一致）
  if (!ok) throw new Error('加载定时任务列表失败')
  return Array.isArray(data) ? data : (data?.schedules ?? [])
}

/** E-P3-8: 按 ID 拉取单条定时任务 */
export async function getSchedule(scheduleId: string): Promise<ScheduledBacktest | null> {
  const { data, ok } = await fetchWithAuth<ScheduledBacktest>(`/api/backtest/schedule/${scheduleId}`)
  return ok && data ? data : null
}

export function createSchedule(body: CreateScheduleBody): Promise<ApiResult<unknown>> {
  return fetchWithAuth('/api/backtest/schedule', {
    method: 'POST',
    body: JSON.stringify(body),
  })
}

/** 后端仅注册 PUT /api/backtest/schedule/{id}；body 必须且只能含 enabled */
export function setScheduleEnabled(scheduleId: string, enabled: boolean): Promise<ApiResult<unknown>> {
  return fetchWithAuth(`/api/backtest/schedule/${scheduleId}`, {
    method: 'PUT',
    body: JSON.stringify({ enabled }),
  })
}

export function deleteSchedule(scheduleId: string): Promise<ApiResult<unknown>> {
  return fetchWithAuth(`/api/backtest/schedule/${scheduleId}`, { method: 'DELETE' })
}

export function triggerSchedule(scheduleId: string): Promise<ApiResult<unknown>> {
  return fetchWithAuth(`/api/backtest/schedule/${scheduleId}/trigger`, { method: 'POST' })
}

// ─── 分析：过拟合检测 ────────────────────────────────────────────────────────

export interface PboResult {
  is_sharpe?: number
  oos_sharpe?: number
  pbo_flag?: number
  overfitting_warning?: boolean
  error?: string
  /** I1-101: 后端标注的 PBO 实现口径（simplified_single_split = 简化单切，仅参考） */
  pbo_method?: string
}

export interface OverfittingScores {
  // I1-107 (2026-08-17): scipy 缺失时后端返回 {"error": "scipy not available"}，
  // 旧 number 声明下 < 0.5 比较恒 false → 解读恒落「风险中等」
  deflated_sharpe_ratio?: number | { error: string }
  probabilistic_sharpe_ratio?: number | { error: string }
  sharpe_ratio?: number
  skewness?: number
  excess_kurtosis?: number
  pbo?: PboResult
  error?: string
}

export interface OverfittingResponse {
  job_id: string
  overfitting: OverfittingScores
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export function runOverfittingAnalysis(jobId: string, signal?: AbortSignal): Promise<ApiResult<OverfittingResponse>> {
  return fetchWithAuth<OverfittingResponse>(
    `/api/backtest/overfitting/${encodeURIComponent(jobId)}`,
    { method: 'POST', signal },
  )
}

// ─── 分析：统计检验 ──────────────────────────────────────────────────────────

export interface TTestResult {
  t_statistic: number
  p_value: number
  mean_pnl: number
  std_pnl: number
  n_trades: number
  significant_at_5pct: boolean
  error?: string
}

export interface SharpeBootstrapResult {
  ci_95_lower: number
  ci_95_upper: number
  mean_sharpe: number
  n_bootstrap: number
  n_daily_returns: number
  error?: string
}

export interface StatisticalTestsData {
  t_test: TTestResult | { error: string }
  sharpe_bootstrap: SharpeBootstrapResult | { error: string }
}

export interface StatisticalTestsResponse {
  job_id: string
  statistical_tests: StatisticalTestsData
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export function runStatisticalTests(jobId: string, signal?: AbortSignal): Promise<ApiResult<StatisticalTestsResponse>> {
  return fetchWithAuth<StatisticalTestsResponse>(
    `/api/backtest/statistical_tests/${encodeURIComponent(jobId)}`,
    { method: 'POST', signal },
  )
}

// ─── 分析：幸存者偏差检查 ────────────────────────────────────────────────────

export interface SurvivorshipResult {
  symbol: string
  start_date: string
  end_date: string
  status: 'ok' | 'warning' | 'error' | 'not_applicable'
  reason?: string
  warnings?: string[]
  survivorship_bias_risk?: boolean
  ipo_date?: string
  delist_date?: string | null
}

export interface SurvivorshipResponse {
  job_id: string
  survivorship: SurvivorshipResult
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export function runSurvivorshipCheck(jobId: string, signal?: AbortSignal): Promise<ApiResult<SurvivorshipResponse>> {
  return fetchWithAuth<SurvivorshipResponse>(
    `/api/backtest/survivorship/${encodeURIComponent(jobId)}`,
    { method: 'POST', signal },
  )
}

// ─── 分析：敏感性分析 ────────────────────────────────────────────────────────

export interface SensitivityPoint {
  param_value: number | string
  target_metric: string
  /** I1-002 (2026-08-17): 后端 sensitivity 元素实为 {param_value, target_metric,
   * job_id, status, base_value} —— 指标值不在响应中，需按 job_id 轮询任务结果
   * 聚合；旧类型声明的 value/percent_change_from_base 后端从未返回 */
  job_id: string
  status: string
  base_value: number | null
  value?: number | null
  percent_change_from_base?: number | null
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export interface SensitivityAnalysisRequest {
  param_name: string
  param_values: Array<number | string>
  base_job_id: string
  target_metric: string
}

export interface SensitivityAnalysisResponse {
  param_name: string
  base_job_id: string
  target_metric: string
  sensitivity: SensitivityPoint[]
  note?: string
  snapshot_fingerprints?: Record<string, SnapshotFingerprints>
}

export function runSensitivityAnalysis(body: SensitivityAnalysisRequest): Promise<ApiResult<SensitivityAnalysisResponse>> {
  return fetchWithAuth<SensitivityAnalysisResponse>('/api/backtest/sensitivity', {
    method: 'POST',
    body: JSON.stringify(body),
  })
}

// ─── 分析：蒙特卡洛模拟 ──────────────────────────────────────────────────────

export interface MonteCarloDistribution {
  initial_value: number
  percentiles: Record<string, number>
  mean_terminal: number
  std_terminal: number
  prob_profit: number
  prob_loss: number
  n_sims: number
  n_days: number
}

export interface MonteCarloResponse {
  job_id: string
  monte_carlo: {
    terminal_value_distribution?: MonteCarloDistribution
    error?: string
  }
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export function runMonteCarlo(jobId: string, nSims: number, signal?: AbortSignal): Promise<ApiResult<MonteCarloResponse>> {
  return fetchWithAuth<MonteCarloResponse>(
    `/api/backtest/monte_carlo/${encodeURIComponent(jobId)}`,
    {
      method: 'POST',
      body: JSON.stringify({ n_sims: nSims }),
      signal,
    },
  )
}

// ─── 基准：趋势 / 对比 / benchmark 行情 ──────────────────────────────────────

export interface BaselineTrendPoint {
  job_id: string
  created_at: string
  sharpe_ratio: number | null
  total_return_pct: number | null
  max_drawdown_pct: number | null
  win_rate_pct: number | null
  profit_factor: number | null
  degraded: boolean
  overall_grade: string
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

export interface BaselineTrendResponse {
  strategy_id: string
  symbol: string
  points: BaselineTrendPoint[]
}

export function getBaselineTrend(strategyId: string, symbol: string): Promise<ApiResult<BaselineTrendResponse>> {
  return fetchWithAuth<BaselineTrendResponse>(
    `/api/backtest/baseline/trend/${strategyId}?symbol=${encodeURIComponent(symbol)}`,
  )
}

export interface BaselineMetricComparison {
  metric: string
  label: string
  value: number
  grade: string
  baseline?: number
  delta_pct?: number
  degraded?: boolean
}

export interface BaselineCompareResponse {
  strategy_id: string
  overall_grade: string
  degraded: boolean
  baseline_available: boolean
  comparisons: BaselineMetricComparison[]
  job_id: string
  baseline_job_id: string | null
  has_baseline: boolean
  snapshot_fingerprints?: Record<string, SnapshotFingerprints>
}

export async function getBaselineCompare(jobId: string, signal?: AbortSignal): Promise<ApiResult<BaselineCompareResponse>> {
  const result = await fetchWithAuth<BaselineCompareResponse>(
    `/api/backtest/baseline/compare/${encodeURIComponent(jobId)}`,
    { signal },
  )
  requireManifestResponse(result.status, result.data)
  return result
}

export interface BenchmarkDataPoint {
  time: number
  value: number
}

export interface BenchmarkApiResponse {
  symbol: string
  available: boolean
  equity_curve?: BenchmarkDataPoint[]
  annual_return_pct?: number
  /** 数据自述来源：'reference' = admin 播种的**近似参考值**（非真实指数行情）。 */
  source?: string
  /** available=false 时的如实原因（如「基准数据未配置」）。 */
  reason?: string
}

export function getBenchmark(symbol: string): Promise<ApiResult<BenchmarkApiResponse>> {
  return fetchWithAuth<BenchmarkApiResponse>(
    `/api/backtest/benchmark/${encodeURIComponent(symbol)}`,
  )
}

// ─── AI 解读 / 结果备注 ──────────────────────────────────────────────────────

export interface ResultNotesResponse {
  notes?: string
}

export function getResultNotes(jobId: string): Promise<ApiResult<ResultNotesResponse>> {
  return fetchWithAuth<ResultNotesResponse>(
    `/api/backtest/result/${encodeURIComponent(jobId)}/notes`,
  )
}

export function saveResultNotes(jobId: string, notes: string): Promise<ApiResult<ResultNotesResponse>> {
  return fetchWithAuth<ResultNotesResponse>(
    `/api/backtest/result/${encodeURIComponent(jobId)}/notes`,
    {
      method: 'PUT',
      body: JSON.stringify({ notes }),
    },
  )
}

// ─── 报告 / 分享 / 系统审计日志 ──────────────────────────────────────────────

export interface BacktestReportResponse {
  job_id: string
  report: unknown
}

export function getReport(jobId: string): Promise<ApiResult<BacktestReportResponse>> {
  return fetchWithAuth<BacktestReportResponse>(
    `/api/backtest/report/${encodeURIComponent(jobId)}`,
  )
}

/**
 * 后端 POST /api/backtest/share/{job_id} 接受可选 JSON body
 * { expires_in_hours: 1..720 (缺省 24), password: 4..64 (可选) },
 * 响应 { token, url, expires_in_hours, password_protected }.
 */
export interface ShareResultResponse {
  token: string
  url: string
  expires_in_hours: number
  password_protected: boolean
}

export function shareResult(
  jobId: string,
  opts?: { expires_in_hours?: number; password?: string },
): Promise<ApiResult<ShareResultResponse>> {
  const init: RequestInit = { method: 'POST' }
  if (opts && (opts.expires_in_hours != null || opts.password)) {
    init.body = JSON.stringify(opts)
  }
  return fetchWithAuth<ShareResultResponse>(
    `/api/backtest/share/${encodeURIComponent(jobId)}`,
    init,
  )
}

/** P2-5: 单条分享摘要（不含密码哈希） */
export interface ShareListItem {
  token: string
  job_id: string
  created_at: number
  ttl_sec: number
  expires_at: number
  password_protected: boolean
  operator?: string | null
  access_count: number
}

export interface ShareAccessLogEntry {
  ts: number
  ok: boolean
  detail: string
  ip?: string
}

/** P2-5: 列出某 job 的有效分享 */
export function listShares(jobId: string): Promise<ApiResult<{ job_id: string; shares: ShareListItem[] }>> {
  return fetchWithAuth<{ job_id: string; shares: ShareListItem[] }>(
    `/api/backtest/shares?job_id=${encodeURIComponent(jobId)}`,
  )
}

/** P2-5: 撤销分享 token */
export function revokeShare(token: string): Promise<ApiResult<{ revoked: boolean; token: string; job_id: string }>> {
  return fetchWithAuth<NonNullable<Awaited<ReturnType<typeof revokeShare>>['data']>>(
    `/api/backtest/share/${encodeURIComponent(token)}`,
    { method: 'DELETE' },
  )
}

/** P2-5: 查看分享访问日志 */
export function getShareAccessLog(
  token: string,
): Promise<ApiResult<{ token: string; job_id: string; access_log: ShareAccessLogEntry[]; access_count: number }>> {
  return fetchWithAuth<NonNullable<Awaited<ReturnType<typeof getShareAccessLog>>['data']>>(
    `/api/backtest/share/${encodeURIComponent(token)}/access-log`,
  )
}

/**
 * P2-5 (2026-07-23): 服务端二进制导出（pdf/zip/parquet 等）。
 * 走 apiUrl + authHeaders，避免组件内联 `/api/backtest/export/...`。
 */
export async function downloadExportBlob(
  jobId: string,
  format: string,
): Promise<{ blob: Blob } | { error: string; status: number }> {
  const exportUrl = apiUrl(`/api/backtest/export/${encodeURIComponent(jobId)}/${format}`)
  const response = await fetch(exportUrl, {
    credentials: 'include',
    headers: await authHeaders(),
  })
  if (!response.ok) {
    // I1-010: 401 触发会话失效语义（与 fetchWithAuth 口径一致，旧实现静默失败无登出引导）
    if (response.status === 401) {
      emitSessionEvent('unauthorized')
    }
    if (format === 'parquet' && response.status === 503) {
      return { error: '服务端缺少 parquet 依赖 (pandas/pyarrow)', status: 503 }
    }
    // I1-010: 解析 FastAPI detail 供用户自助纠错（旧实现一律「导出失败 (N)」）
    let detail = ''
    try {
      const body = (await response.json()) as { detail?: unknown }
      if (typeof body?.detail === 'string') detail = body.detail
    } catch {
      // 非 JSON 错误体保持通用文案
    }
    return { error: detail || `${format.toUpperCase()} 导出失败 (${response.status})`, status: response.status }
  }
  return { blob: await response.blob() }
}

/**
 * P2-5 (2026-07-23): 公开分享页拉取（无 JWT）。
 * 原生 fetch 相对路径；密码走 X-Share-Password 头（避免进 URL/Referer/日志）。
 */
export async function fetchSharedBacktest(
  token: string,
  password?: string,
): Promise<Response> {
  const headers: Record<string, string> = {}
  if (password) {
    headers['X-Share-Password'] = password
  }
  return fetch(`/api/backtest/shared/${encodeURIComponent(token)}`, { headers })
}

/** 系统级审计日志（/api/audit/logs，每行一条 JSON 字符串） */
export function getSystemAuditLogs(limit = 200): Promise<ApiResult<string[]>> {
  return fetchWithAuth<string[]>(`/api/audit/logs?limit=${limit}`)
}

// ─── 相关性 / 显著性 / 对比摘要 ──────────────────────────────────────────────

export interface CorrelationResponse {
  detail?: { code?: string; comparison_differences?: Record<string, unknown> }
  statistical_comparison_allowed?: boolean
  comparison_differences?: Record<string, unknown>
  correlation_matrix: Record<string, Record<string, number>>
  job_ids?: string[]
  method?: string
  snapshot_fingerprints?: Record<string, SnapshotFingerprints>
}

export function postCorrelationMatrix(jobIds: string[], method: string): Promise<ApiResult<CorrelationResponse>> {
  return fetchWithAuth<CorrelationResponse>('/api/backtest/correlation', {
    method: 'POST',
    body: JSON.stringify({ job_ids: jobIds, method }),
  })
}

export interface SignificanceMatrixEntry {
  t_statistic: number
  p_value: number
  significant: number
  mean_diff: number
}

export interface SignificanceResponse {
  detail?: { code?: string; comparison_differences?: Record<string, unknown> }
  comparison_differences?: Record<string, unknown>
  statistical_comparison_allowed?: boolean
  significance_matrix: Record<string, Record<string, SignificanceMatrixEntry>>
  job_ids?: string[]
  snapshot_fingerprints?: Record<string, SnapshotFingerprints>
}

export function postStatisticalSignificance(jobIds: string[]): Promise<ApiResult<SignificanceResponse>> {
  return fetchWithAuth<SignificanceResponse>('/api/backtest/statistical_significance', {
    method: 'POST',
    body: JSON.stringify({ job_ids: jobIds }),
  })
}

export interface CompareSummaryEntry {
  job_id: string
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
  summary: {
    symbol: string
    trades: number
    /** N-P3-2: 服务端扩展字段（可选，兼容旧响应） */
    strategy_id?: string
    status?: string
    total_return_pct?: number | null
    max_drawdown_pct?: number | null
    sharpe_ratio?: number | null
    win_rate?: number | null
  }
}

export interface CompareBacktestsResponse {
  comparison_differences?: Record<string, unknown>
  statistical_comparison_allowed?: boolean
  comparisons: CompareSummaryEntry[]
  snapshot_fingerprints?: Record<string, SnapshotFingerprints>
}

export function compareBacktests(jobIds: string[]): Promise<ApiResult<CompareBacktestsResponse>> {
  return fetchWithAuth<CompareBacktestsResponse>('/api/backtest/compare', {
    method: 'POST',
    body: JSON.stringify({ job_ids: jobIds }),
  })
}

// ─── 部署实盘 ────────────────────────────────────────────────────────────────

// I1-060: 部署域传输层已拆至 backtestDeployApi.ts（行数棘轮），re-export 保兼容
export * from './backtestDeployApi'

// ─── 数据质量 / 标的候选 ─────────────────────────────────────────────────────

/**
 * 2026-07-23 修复 (评估报告 #3): 原 getDataQualityCheck 指向后端不存在的
 * `/api/backtest/quality-check` (web_monitor 全库 grep 无匹配), 为永不可达死代码.
 * 改接真实存在的 `GET /api/backtest/catalog/stats` (backtest_universes.py:171).
 * 响应字段对齐后端 catalog_stats() 返回: 全局 Parquet catalog 统计.
 */
export interface CatalogStatsResponse {
  root: string
  n_instruments: number
  n_files: number
  total_bytes: number
  by_data_type: Record<string, number>
  instruments: unknown[]
  error?: string
}

export function getCatalogStats(): Promise<ApiResult<CatalogStatsResponse>> {
  return fetchWithAuth<CatalogStatsResponse>('/api/backtest/catalog/stats')
}

/** S-P2-1: catalog/data-types 经 API 层暴露，供 StepAdvanced 等组件使用（禁直调 DataService） */
export interface CatalogDataTypeInfo {
  value: string
  label: string
  has_data?: boolean
}

export interface CatalogDataTypesResponse {
  data_types: CatalogDataTypeInfo[]
}

export function getCatalogDataTypes(): Promise<ApiResult<CatalogDataTypesResponse>> {
  return fetchWithAuth<CatalogDataTypesResponse>('/api/backtest/catalog/data-types')
}

/** S-P2-1: jobs 列表便捷读取（非 hook 场景，如 CorrelationMatrixPanel） */
export function listBacktestJobs(): Promise<ApiResult<{ jobs: import('./types').BacktestJob[] }>> {
  return fetchWithAuth<{ jobs: import('./types').BacktestJob[] }>('/api/backtest/jobs')
}

export interface SymbolOptionsResponse {
  symbols: string[]
}

export function getSymbolOptions(): Promise<ApiResult<SymbolOptionsResponse>> {
  return fetchWithAuth<SymbolOptionsResponse>('/api/historical/symbols')
}

// ─── 模板市场（既有活调用: useBacktestDrafts）────────────────────────────────
// I1-022R (2026-08-17 二轮盲核): 传输层拆至 backtestMarketplaceApi.ts（行数棘轮），
// re-export 保兼容。
export * from './backtestMarketplaceApi'
