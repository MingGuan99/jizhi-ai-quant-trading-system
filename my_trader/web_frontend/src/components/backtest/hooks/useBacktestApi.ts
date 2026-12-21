import { useCallback } from 'react'
import {
  BacktestDataService,
  type BacktestStrategyInfo,
  type ApiResponse,
} from '../shared/backtestDataService'
import type { BacktestJob, BacktestResult, BacktestExperiment, WfJob, GridJob } from '../shared/types'

export interface SubmitApiResponse {
  data: { job_id: string } | null
  status: number
  ok: boolean
}

export interface GridSubmitApiResponse {
  data: { job_id: string; total_combos: number } | null
  status: number
  ok: boolean
}

/** 与 BacktestDataService.warmupUniverses / seedBenchmark 对齐的响应形 */
export type AdminApiResponse<T> = ApiResponse<T>

export interface UseBacktestApiReturn {
  getJobs: () => Promise<BacktestJob[] | null>
  getResult: (jobId: string) => Promise<BacktestResult | null>
  submitBacktest: (body: Record<string, unknown>) => Promise<SubmitApiResponse>
  submitWalkforward: (body: Record<string, unknown>) => Promise<SubmitApiResponse>
  submitGrid: (body: Record<string, unknown>) => Promise<GridSubmitApiResponse>
  cancelJob: (jobId: string) => Promise<{ ok: boolean; status: number }>
  getWfJobs: (query?: string) => Promise<WfJob[] | null>
  getWfJobDetail: (jobId: string) => Promise<WfJob | null>
  cancelWfJob: (jobId: string) => Promise<boolean>
  getGridJobs: () => Promise<GridJob[] | null>
  getGridJobDetail: (jobId: string) => Promise<GridJob | null>
  cancelGridJob: (jobId: string) => Promise<boolean>
  getExperiments: () => Promise<BacktestExperiment[] | null>
  createExperiment: (name: string) => Promise<boolean>
  deleteExperiment: (id: string) => Promise<boolean>
  addJobToExperiment: (jobId: string, expId: string) => Promise<{ ok: boolean; status?: number }>
  setBaseline: (jobId: string, strategyId: string) => Promise<boolean>
  getStrategies: () => Promise<BacktestStrategyInfo[] | null>
  batchDelete: (jobIds: string[]) => Promise<import('../shared/backtestDataService').BatchDeleteResult>
  batchGetResults: (jobIds: string[]) => Promise<(BacktestResult | null)[]>
  batchSubmit: (configs: Array<{
    strategy_id: string
    symbol: string
    start_date: string
    end_date: string
    initial_capital: number
    parameters: Record<string, unknown>
  }>) => Promise<string[] | null>
  browseCatalog: (symbol: string) => Promise<{ files?: unknown[]; symbols?: string[] } | null>
  warmupUniverses: typeof BacktestDataService.warmupUniverses
  seedBenchmark: typeof BacktestDataService.seedBenchmark
  precheckBacktest: typeof BacktestDataService.precheckBacktest
}

/**
 * 统一的回测 API hook，封装所有回测相关的 API 调用。
 * N-P3-1: 删除冗余透传包装，直调 BacktestDataService。
 * 副作用（toast/setState）由调用方自行用 useMounted / 取消令牌守护。
 */
export const useBacktestApi = (): UseBacktestApiReturn => {
  const getJobs = useCallback(async () => BacktestDataService.getJobs(), [])
  const getResult = useCallback(async (jobId: string) => BacktestDataService.getResult(jobId), [])

  const submitBacktest = useCallback(async (body: Record<string, unknown>) => {
    // S-02 契约: 走 submitBacktestRaw (不吞网络错误), 让调用方 catch 处理 "网络错误" 提示.
    return BacktestDataService.submitBacktestRaw(body)
  }, [])

  const submitWalkforward = useCallback(
    async (body: Record<string, unknown>) => BacktestDataService.submitWalkforward(body),
    [],
  )
  const submitGrid = useCallback(
    async (body: Record<string, unknown>) => BacktestDataService.submitGrid(body),
    [],
  )
  const cancelJob = useCallback(async (jobId: string) => BacktestDataService.cancelJob(jobId), [])
  const getWfJobs = useCallback(async (query?: string) => BacktestDataService.getWfJobs(query), [])
  const getWfJobDetail = useCallback(
    async (jobId: string) => BacktestDataService.getWfJobDetail(jobId),
    [],
  )
  const cancelWfJob = useCallback(async (jobId: string) => BacktestDataService.cancelWfJob(jobId), [])
  const getGridJobs = useCallback(async () => BacktestDataService.getGridJobs(), [])
  const getGridJobDetail = useCallback(
    async (jobId: string) => BacktestDataService.getGridJobDetail(jobId),
    [],
  )
  const cancelGridJob = useCallback(
    async (jobId: string) => BacktestDataService.cancelGridJob(jobId),
    [],
  )
  const getExperiments = useCallback(async () => BacktestDataService.getExperiments(), [])
  const createExperiment = useCallback(
    async (name: string) => BacktestDataService.createExperiment(name),
    [],
  )
  const deleteExperiment = useCallback(
    async (id: string) => BacktestDataService.deleteExperiment(id),
    [],
  )
  const addJobToExperiment = useCallback(
    async (jobId: string, expId: string) => BacktestDataService.addJobToExperiment(jobId, expId),
    [],
  )
  const setBaseline = useCallback(
    async (jobId: string, strategyId: string) => BacktestDataService.setBaseline(jobId, strategyId),
    [],
  )
  const getStrategies = useCallback(async () => BacktestDataService.getStrategies(), [])
  const batchDelete = useCallback(
    async (jobIds: string[]) => BacktestDataService.batchDelete(jobIds),
    [],
  )
  const batchGetResults = useCallback(
    async (jobIds: string[]) => BacktestDataService.batchGetResults(jobIds),
    [],
  )
  const batchSubmit = useCallback(
    async (configs: Parameters<UseBacktestApiReturn['batchSubmit']>[0]) => BacktestDataService.batchSubmit(configs),
    [],
  )
  const browseCatalog = useCallback(
    async (symbol: string) => BacktestDataService.browseCatalog(symbol),
    [],
  )
  const warmupUniverses = useCallback(async () => BacktestDataService.warmupUniverses(), [])
  const seedBenchmark = useCallback(async () => BacktestDataService.seedBenchmark(), [])
  const precheckBacktest = useCallback(
    async (body: Parameters<typeof BacktestDataService.precheckBacktest>[0]) => BacktestDataService.precheckBacktest(body),
    [],
  )

  return {
    getJobs,
    getResult,
    submitBacktest,
    submitWalkforward,
    submitGrid,
    cancelJob,
    getWfJobs,
    getWfJobDetail,
    cancelWfJob,
    getGridJobs,
    getGridJobDetail,
    cancelGridJob,
    getExperiments,
    createExperiment,
    deleteExperiment,
    addJobToExperiment,
    setBaseline,
    getStrategies,
    batchDelete,
    batchGetResults,
    batchSubmit,
    browseCatalog,
    warmupUniverses,
    seedBenchmark,
    precheckBacktest,
  }
}
