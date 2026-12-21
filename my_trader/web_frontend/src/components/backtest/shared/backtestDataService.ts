import { BacktestManifestReadError, requireManifestResponse } from './backtestManifest'
import type { BatchControlResult } from './batchJobControl'
/**
 * 回测核心数据 API（任务/实验 CRUD、提交、暂停恢复、catalog）。
 *
 * P2-1 分层约定（与 backtestApi.ts / universeApi.ts 并列，禁止再拆第三传输层）:
 * - 本模块: jobs/result/wf/grid/experiments/batch/submit/catalog/pause/resume
 * - backtestApi.ts: 分析/报表/分享/定时/部署/相关性等
 * - universeApi.ts: 标的池预览与列表
 * 新端点必须落入上述其一；组件/hooks 禁止直连 fetchWithAuth（见 arch-convergence-gate）。
 */
import { fetchWithAuth } from '@/lib/auth'
import type {
  BacktestJob,
  BacktestResult,
  BacktestExperiment,
  WfJob,
  GridJob,
  StrategyConfigSchema,
} from './types'

/** I1-005: 批量删除结果明细（后端 {deleted, failed} 契约） */
export interface BatchDeleteResult {
  ok: boolean
  deleted: number
  failed: Array<{ job_id: string; error?: string }>
}

/** I1-203: 批量提交单任务配置 —— 基础字段必填，高级字段与后端
 * /api/backtest/batch 消费口径一致（可选，存在才透传）。 */
export interface BatchSubmitConfig {
  strategy_id: string
  symbol: string
  start_date: string
  end_date: string
  initial_capital: number
  parameters: Record<string, unknown>
  venue_config?: Record<string, unknown>
  fill_model?: Record<string, unknown>
  latency_model?: Record<string, unknown>
  data_type?: string
  data_period?: string
}

export interface CatalogBrowseResponse {
  files?: unknown[]
  symbols?: string[]
}

export interface SubmitResponse {
  job_id: string
}

export interface ApiResponse<T> {
  data: T | null
  status: number
  ok: boolean
}

export interface GridSubmitResponse {
  job_id: string
  total_combos: number
}

/** B3 / F-P2-2：策略清单元数据；schema 有则驱动动态参数表单 */
export interface BacktestStrategyInfo {
  strategy_id: string
  strategy_name: string
  category?: string
  description?: string
  has_schema?: boolean
  recommended_data_type?: string
  /** 后端序列化的 StrategyConfigSchema；缺省时参数步回退 JSON */
  schema?: StrategyConfigSchema
}

export interface StrategiesResponse {
  strategies: BacktestStrategyInfo[]
}

export type PrecheckLevel = 'green' | 'yellow' | 'red'

export interface PrecheckCheck {
  level: PrecheckLevel
  code: string
  message: string
}

export interface PrecheckResponse {
  ok: boolean
  level: PrecheckLevel
  checks: PrecheckCheck[]
  symbols: Array<{
    symbol: string
    resolved_symbol?: string
    available_dates?: number
    dates_in_range?: number
    first_date?: string | null
    last_date?: string | null
    coverage_ratio?: number
    expected_trading_days?: number
  }>
  data_type?: string
  data_source?: string | null
}

export interface JobsResponse {
  jobs: BacktestJob[]
}

export interface WfJobsResponse {
  jobs: WfJob[]
}

export interface GridJobsResponse {
  jobs: GridJob[]
}

export interface ExperimentsResponse {
  experiments: BacktestExperiment[]
}

/**
 * 任务 9：移出实验组端点 DELETE /api/backtest/experiments/{exp_id}/jobs/{job_id}
 * 的 200 响应形状 —— 更新后的实验对象包裹在 experiment 字段。
 */
export interface RemoveJobFromExperimentResponse {
  experiment: BacktestExperiment
}

export class BacktestDataService {
  static async browseCatalog(symbol: string): Promise<CatalogBrowseResponse | null> {
    try {
      const res = await fetchWithAuth<CatalogBrowseResponse>(`/api/backtest/catalog/browse?symbol=${encodeURIComponent(symbol)}`)
      return res.ok ? res.data : null
    } catch {
      return null
    }
  }

  static async submitBacktest(body: Record<string, unknown>): Promise<ApiResponse<SubmitResponse>> {
    // 不 catch — 网络错误由调用方 (useBacktestSubmissions) 的 outer catch 处理,
    // 显示 "网络错误: ..." 而非笼统的 "提交失败" (S-02 契约).
    const res = await fetchWithAuth<SubmitResponse>('/api/backtest/run', {
      method: 'POST',
      body: JSON.stringify(body),
    })
    return { data: res.ok ? res.data : null, status: res.status, ok: res.ok }
  }

  /**
   * S-02 修复 (2026-07-22): 返回完整 ApiResult (含 status code), 供 hook 做状态码分流.
   * 架构收敛: 所有 /api/backtest/run 调用集中在 API 层, hook 不直接调 fetchWithAuth.
   * 不吞网络错误 — 让调用方 catch 处理 "网络错误" 提示.
   */
  static async submitBacktestRaw(body: Record<string, unknown>): Promise<{ data: SubmitResponse | null; ok: boolean; status: number }> {
    const res = await fetchWithAuth<SubmitResponse>('/api/backtest/run', {
      method: 'POST',
      body: JSON.stringify(body),
    })
    return { data: res.data, ok: res.ok, status: res.status }
  }

  // AUD-05 修复 (2026-07-22): 与 submitBacktestRaw 同一 S-02 契约 — 不吞网络错误,
  // throw 由调用方 (useBacktestSubmissions) catch 给出 "网络错误: <msg>",
  // 避免网络故障退化为笼统的 "Walk-forward 提交失败" (HTTP !ok 仍走 status 返回).
  static async submitWalkforward(body: Record<string, unknown>): Promise<ApiResponse<SubmitResponse>> {
    const res = await fetchWithAuth<SubmitResponse>('/api/backtest/walkforward', {
      method: 'POST',
      body: JSON.stringify(body),
    })
    return { data: res.ok ? res.data : null, status: res.status, ok: res.ok }
  }

  // AUD-05: 同 submitWalkforward — 不吞网络错误, 由 hook catch 分流提示.
  static async submitGrid(body: Record<string, unknown>): Promise<ApiResponse<GridSubmitResponse>> {
    const res = await fetchWithAuth<GridSubmitResponse>('/api/backtest/grid', {
      method: 'POST',
      body: JSON.stringify(body),
    })
    return { data: res.ok ? res.data : null, status: res.status, ok: res.ok }
  }

  static async getJobs(): Promise<BacktestJob[] | null> {
    try {
      const res = await fetchWithAuth<JobsResponse>('/api/backtest/jobs')
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data?.jobs ?? [] : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async getResult(jobId: string): Promise<BacktestResult | null> {
    try {
      const res = await fetchWithAuth<BacktestResult>(`/api/backtest/result/${encodeURIComponent(jobId)}`)
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async cancelJob(jobId: string): Promise<{ ok: boolean; status: number }> {
    // I1-020: 返回状态码 —— 批量降级路径失败原因（403/409）可展示
    try {
      const res = await fetchWithAuth(`/api/backtest/cancel/${encodeURIComponent(jobId)}`, { method: 'POST' })
      return { ok: res.ok, status: res.status }
    } catch {
      return { ok: false, status: 0 }
    }
  }

  static async getWfJobs(query?: string): Promise<WfJob[] | null> {
    try {
      const qs = query ?? ''
      const res = await fetchWithAuth<WfJobsResponse>(`/api/backtest/walkforward${qs}`)
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data?.jobs ?? [] : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async cancelWfJob(jobId: string): Promise<boolean> {
    try {
      const res = await fetchWithAuth(`/api/backtest/walkforward/${encodeURIComponent(jobId)}/cancel`, { method: 'POST' })
      return res.ok
    } catch {
      return false
    }
  }

  static async getGridJobs(): Promise<GridJob[] | null> {
    try {
      const res = await fetchWithAuth<GridJobsResponse>('/api/backtest/grid')
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data?.jobs ?? [] : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async cancelGridJob(jobId: string): Promise<boolean> {
    try {
      const res = await fetchWithAuth(`/api/backtest/grid/${encodeURIComponent(jobId)}/cancel`, { method: 'POST' })
      return res.ok
    } catch {
      return false
    }
  }

  // P1-2 补全 (2026-07-22): WF/Grid 单任务详情端点下沉, 消除 BacktestPage 内联端点
  // (arch-convergence-gate: 内联端点禁令, 反引号模板字面量同样属违规盲区)
  static async getWfJobDetail(jobId: string): Promise<WfJob | null> {
    try {
      const res = await fetchWithAuth<WfJob>(`/api/backtest/walkforward/${encodeURIComponent(jobId)}`)
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async getGridJobDetail(jobId: string): Promise<GridJob | null> {
    try {
      const res = await fetchWithAuth<GridJob>(`/api/backtest/grid/${encodeURIComponent(jobId)}`)
      requireManifestResponse(res.status, res.data)
      return res.ok ? res.data : null
    } catch (error) {
      if (error instanceof BacktestManifestReadError) throw error
      return null
    }
  }

  static async getExperiments(): Promise<BacktestExperiment[] | null> {
    try {
      const res = await fetchWithAuth<ExperimentsResponse>('/api/backtest/experiments')
      return res.ok ? res.data?.experiments ?? [] : null
    } catch {
      return null
    }
  }

  static async createExperiment(name: string): Promise<boolean> {
    try {
      const res = await fetchWithAuth('/api/backtest/experiments', {
        method: 'POST',
        body: JSON.stringify({ name }),
      })
      return res.ok
    } catch {
      return false
    }
  }

  static async deleteExperiment(id: string): Promise<boolean> {
    try {
      const res = await fetchWithAuth(`/api/backtest/experiments/${encodeURIComponent(id)}`, { method: 'DELETE' })
      return res.ok
    } catch {
      return false
    }
  }

  static async addJobToExperiment(jobId: string, expId: string): Promise<{ ok: boolean; status?: number }> {
    try {
      const res = await fetchWithAuth(`/api/backtest/experiments/${encodeURIComponent(expId)}/jobs`, {
        method: 'POST',
        body: JSON.stringify({ job_id: jobId }),
      })
      return { ok: res.ok, status: res.status }
    } catch {
      return { ok: false }
    }
  }

  /**
   * 任务 9 (2026-08-06): 把任务移出实验组 —
   * DELETE /api/backtest/experiments/{exp_id}/jobs/{job_id}。
   *
   * 与 addJobToExperiment 同一错误透传契约：HTTP 非 2xx 不吞状态码
   * （404 实验不存在 / 409 任务不在组内或重复移出 / 403 viewer 无权限），
   * 网络错误返回 { ok: false } 由调用方兜底「网络错误」提示。
   * 200 时解析后端返回的更新后实验对象（experiment 字段）供调用方刷新。
   */
  static async removeJobFromExperiment(
    experimentId: string,
    jobId: string,
  ): Promise<{ ok: boolean; status?: number; experiment?: BacktestExperiment | null }> {
    try {
      const res = await fetchWithAuth<RemoveJobFromExperimentResponse>(
        `/api/backtest/experiments/${encodeURIComponent(experimentId)}/jobs/${encodeURIComponent(jobId)}`,
        { method: 'DELETE' },
      )
      return {
        ok: res.ok,
        status: res.status,
        experiment: res.ok ? res.data?.experiment ?? null : null,
      }
    } catch {
      return { ok: false }
    }
  }

  // S-P2-4: 已删除「实验 jobs 列表」死方法 —— 后端 POST .../experiments/{id}/jobs
  // 语义是「向实验添加任务」而非列表；前端无调用方，保留会误导后续接入。

  static async setBaseline(jobId: string, strategyId: string): Promise<boolean> {
    try {
      const res = await fetchWithAuth('/api/backtest/baseline/set', {
        method: 'POST',
        body: JSON.stringify({ strategy_id: strategyId, job_id: jobId }),
      })
      return res.ok
    } catch {
      return false
    }
  }

  static async getStrategies(): Promise<BacktestStrategyInfo[] | null> {
    try {
      const res = await fetchWithAuth<StrategiesResponse>('/api/backtest/strategies')
      return res.ok ? res.data?.strategies ?? [] : null
    } catch {
      return null
    }
  }

  /** B2：提交前数据可用性预检 */
  static async precheckBacktest(body: {
    symbol: string
    start_date: string
    end_date: string
    data_type?: string
    data_source?: string
    universe?: Record<string, unknown> | null
  }): Promise<PrecheckResponse | null> {
    try {
      const res = await fetchWithAuth<PrecheckResponse>('/api/backtest/precheck', {
        method: 'POST',
        body: JSON.stringify(body),
      })
      return res.ok ? res.data : null
    } catch {
      return null
    }
  }

  // N1: 已删除 catalog data-types 死方法 —— 与 backtestApi.getCatalogDataTypes 同端点；
  // StepAdvanced 等组件统一经 backtestApi（见 arch-convergence-gate）。

  /** 批量删除结果 — 对齐后端 POST /api/backtest/batch_delete（E-P1-7：原名 batchCancel 易与取消混淆） */
  static async batchDelete(jobIds: string[]): Promise<BatchDeleteResult> {
    try {
      const res = await fetchWithAuth<{ deleted?: string[] | number; failed?: Array<{ job_id: string; error?: string }> }>(
        '/api/backtest/batch_delete',
        {
          method: 'POST',
          body: JSON.stringify({ job_ids: jobIds }),
        },
      )
      if (!res.ok) return { ok: false, deleted: 0, failed: [] }
      // I1-005: 透传后端 {deleted, failed} 明细 —— 运行中任务被拒删时旧实现
      // 按选择数报「全量成功」。I1-201: 后端 deleted 是 job_id 数组而非数字，
      // 数组按 length 解析，其余形状按数字/回退选择数。
      const rawDeleted = res.data?.deleted
      const deleted = Array.isArray(rawDeleted)
        ? rawDeleted.length
        : typeof rawDeleted === 'number'
          ? rawDeleted
          : jobIds.length
      return {
        ok: true,
        deleted,
        failed: res.data?.failed ?? [],
      }
    } catch {
      return { ok: false, deleted: 0, failed: [] }
    }
  }

  /** P3-1: 批量 cancel — POST /api/backtest/batch_control（P0-04: pause/resume 已退役） */
  static async batchControl(
    action: 'cancel',
    jobIds: string[],
  ): Promise<{
    ok: boolean
    data?: Pick<BatchControlResult, 'action' | 'ok' | 'failed'>
  }> {
    try {
      const res = await fetchWithAuth<Pick<BatchControlResult, 'action' | 'ok' | 'failed'>>('/api/backtest/batch_control', {
        method: 'POST',
        body: JSON.stringify({ action, job_ids: jobIds }),
      })
      return { ok: res.ok, data: res.data ?? undefined }
    } catch {
      return { ok: false }
    }
  }

  static async batchGetResults(jobIds: string[]): Promise<(BacktestResult | null)[]> {
    // I1-015: 限并发（单结果可达 10MB，全并发拉取内存尖峰；与 batchJobControl
    // 的 CONCURRENCY=4 口径一致）
    const out: (BacktestResult | null)[] = new Array(jobIds.length)
    let cursor = 0
    const workers = Array.from({ length: Math.min(4, jobIds.length) }, async () => {
      for (;;) {
        const i = cursor++
        if (i >= jobIds.length) return
        try {
          out[i] = await this.getResult(jobIds[i])
        } catch (error) {
          if (!(error instanceof BacktestManifestReadError)) throw error
          out[i] = null
        }
      }
    })
    await Promise.all(workers)
    return out
  }

  /**
   * 批量提交 — 对齐后端 POST /api/backtest/batch → `{ job_ids: string[] }`
   * E-P0-2: 必须返回新建任务 ID，供汇总面板盯梢（禁止回传旧选中 ID）。
   * I1-203 (2026-08-17 二轮盲核): 后端批量端点消费的高级字段与 /run 同口径
   * （venue_config/fill_model/latency_model/data_type/data_period，见
   * backtest_schedule.py），类型补齐 —— 旧声明丢弃这些键，tick/复权/成交模型
   * 任务批量重跑静默回落默认配置。
   */
  static async batchSubmit(configs: BatchSubmitConfig[]): Promise<string[] | null> {
    try {
      const res = await fetchWithAuth<{ job_ids?: string[] }>('/api/backtest/batch', {
        method: 'POST',
        body: JSON.stringify({ configs }),
      })
      if (!res.ok) return null
      const ids = res.data?.job_ids
      return Array.isArray(ids) ? ids.filter((id): id is string => typeof id === 'string' && id.length > 0) : []
    } catch {
      return null
    }
  }

  // P1-2 修复 (2026-07-22): 管理员操作下沉到 API 层, 消除 BacktestPage 内联端点
  // (arch-convergence-gate: /api/backtest/ 字面量仅允许出现在 API 层文件).
  static async warmupUniverses(): Promise<ApiResponse<{
    warmed_up?: boolean
    disabled?: boolean
    not_connected?: boolean
    cached?: boolean
    error?: string
    reason?: string
  }>> {
    try {
      const res = await fetchWithAuth<{
        warmed_up?: boolean
        disabled?: boolean
        cached?: boolean
        error?: string
        reason?: string
      }>('/api/backtest/universes/warmup', { method: 'POST' })
      return { data: res.ok ? res.data : null, status: res.status, ok: res.ok }
    } catch {
      return { data: null, status: 0, ok: false }
    }
  }

  static async seedBenchmark(): Promise<ApiResponse<{
    seeded?: Array<{ symbol: string; annual_return_pct: number }>
    count?: number
    /** R11-A-2: 后端如实标注「近似参考值（公开统计口径），非真实指数行情」。 */
    note?: string
  }>> {
    try {
      const res = await fetchWithAuth<NonNullable<Awaited<ReturnType<typeof BacktestDataService.seedBenchmark>>['data']>>('/api/backtest/benchmark/seed', { method: 'POST' })
      return { data: res.ok ? res.data : null, status: res.status, ok: res.ok }
    } catch {
      return { data: null, status: 0, ok: false }
    }
  }
}