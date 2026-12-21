/**
 * N-P2-1 / N-P2-3: 自 BacktestPage 抽出的 jobs / WF / Grid / experiments 加载、
 * 取消、详情刷新与寻优轮询。列表 API 一律经 useBacktestApi。
 */
import { useCallback, useEffect, useMemo, useRef } from 'react'
import { toast } from 'sonner'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import { useAppStore } from '@/stores/app'
import { BacktestManifestReadError } from '../shared/backtestManifest'
import { useBacktestApi } from './useBacktestApi'
import type { WfJob, GridJob } from '../shared/types'

/** 单次回测终态集合（对齐 BacktestJob.status：DONE/FAILED/CANCELLED） */
const TERMINAL_JOB_STATUSES: ReadonlySet<string> = new Set(['DONE', 'FAILED', 'CANCELLED'])

/** F3 (2026-08-05): 存在非终态单次回测 job 时的兜底对账轮询间隔（低频 10s） */
export const SINGLE_JOB_POLL_INTERVAL_MS = 10_000

export interface UseBacktestJobListsOptions {
  wfEngineFilter: 'all' | 'nt' | 'unknown'
  /** 是否存在 RUNNING/PENDING 的 WF/Grid，由调用方从 store 派生传入 */
  hasActiveWfOrGrid: boolean
}

export interface UseBacktestJobListsReturn {
  loadJobs: () => Promise<void>
  loadWfJobs: () => Promise<void>
  loadGridJobs: () => Promise<void>
  loadExperiments: () => Promise<void>
  refresh: () => void
  confirmCancelBacktest: () => Promise<void>
  handleCancelGrid: (jobId: string) => Promise<void>
  handleCancelWf: (jobId: string) => Promise<void>
  refreshWfJobDetail: (jobId: string) => Promise<void>
  refreshGridJobDetail: (jobId: string) => Promise<void>
  handleWfActiveChange: (id: string | null) => void
  handleGridActiveChange: (id: string | null) => void
  createExperiment: ReturnType<typeof useBacktestApi>['createExperiment']
  deleteExperiment: ReturnType<typeof useBacktestApi>['deleteExperiment']
  addJobToExperiment: ReturnType<typeof useBacktestApi>['addJobToExperiment']
  batchDelete: ReturnType<typeof useBacktestApi>['batchDelete']
}

export function useBacktestJobLists({
  wfEngineFilter,
  hasActiveWfOrGrid,
}: UseBacktestJobListsOptions): UseBacktestJobListsReturn {
  const {
    getJobs,
    getWfJobs,
    getGridJobs,
    getExperiments,
    getWfJobDetail,
    getGridJobDetail,
    cancelJob,
    cancelWfJob,
    cancelGridJob,
    createExperiment,
    deleteExperiment,
    addJobToExperiment,
    batchDelete,
  } = useBacktestApi()

  const setJobError = useBacktestUiStore((s) => s.setJobError)
  const setWfActive = useBacktestUiStore((s) => s.setWfActive)
  const setGridActive = useBacktestUiStore((s) => s.setGridActive)
  const pendingCancelJobId = useBacktestUiStore((s) => s.pendingCancelJobId)
  const setCancelConfirmOpen = useBacktestUiStore((s) => s.setCancelConfirmOpen)
  const setPendingCancelJobId = useBacktestUiStore((s) => s.setPendingCancelJobId)

  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  const loadJobs = useCallback(async () => {
    // fetchStartedAt：REST 快照内容以此时刻为旧；请求飞行中到达的 WS 增量由 store LWW 保留
    const fetchStartedAt = Date.now()
    try {
      const jobsData = await getJobs()
      // S-P2-6: DataService 失败返回 null（不抛），须与空数组 [] 可辨
      if (jobsData === null) {
        if (mountedRef.current) toast.error('加载回测任务失败')
        return
      }
      if (mountedRef.current) {
        useBacktestDataStore.getState().setJobs(jobsData, fetchStartedAt)
        const failedJob = jobsData.find((j) => j.status === 'FAILED' && j.error)
        if (failedJob) {
          setJobError((prev) => {
            if (prev && prev.jobId === failedJob.job_id) return prev
            return {
              jobId: failedJob.job_id,
              error: failedJob.error || '未知错误',
              errorCode: failedJob.error_code,
              expanded: false,
            }
          })
        }
      }
    } catch (e) {
      console.error('[useBacktestJobLists] loadJobs 失败:', e)
      toast.error(`加载回测任务失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [getJobs, setJobError])

  const loadWfJobs = useCallback(async () => {
    const fetchStartedAt = Date.now()
    try {
      const qs = wfEngineFilter === 'all' ? '' : `?engine=${wfEngineFilter}`
      const wfJobsData = await getWfJobs(qs)
      if (wfJobsData === null) {
        if (mountedRef.current) toast.error('加载 Walk-Forward 任务失败')
        return
      }
      if (mountedRef.current) {
        const store = useBacktestDataStore.getState()
        // 列表摘要不覆盖已合并的 segments 明细
        const jobs = wfJobsData.map((j: WfJob) => {
          const prev = store.wfJobs.get(j.job_id)
          return prev?.segments?.length && !j.segments?.length
            ? { ...j, segments: prev.segments }
            : j
        })
        store.setWfJobs(jobs, fetchStartedAt)
      }
    } catch (e) {
      console.warn('[useBacktestJobLists] loadWfJobs 失败:', e)
      toast.error(`加载 Walk-Forward 任务失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [getWfJobs, wfEngineFilter])

  const loadGridJobs = useCallback(async () => {
    const fetchStartedAt = Date.now()
    try {
      const gridJobsData = await getGridJobs()
      if (gridJobsData === null) {
        if (mountedRef.current) toast.error('加载网格寻优任务失败')
        return
      }
      if (mountedRef.current) {
        const store = useBacktestDataStore.getState()
        const jobs = gridJobsData.map((j: GridJob) => {
          const prev = store.gridJobs.get(j.job_id)
          return prev?.results?.length && !j.results?.length
            ? { ...j, results: prev.results }
            : j
        })
        store.setGridJobs(jobs, fetchStartedAt)
      }
    } catch (e) {
      console.warn('[useBacktestJobLists] loadGridJobs 失败:', e)
      toast.error(`加载网格寻优任务失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [getGridJobs])

  const loadExperiments = useCallback(async () => {
    try {
      const exps = await getExperiments()
      if (exps === null) {
        if (mountedRef.current) toast.error('加载实验列表失败')
        return
      }
      if (mountedRef.current) useBacktestDataStore.getState().setExperiments(exps)
    } catch (e) {
      console.warn('[useBacktestJobLists] loadExperiments 失败:', e)
      toast.error(`加载实验列表失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [getExperiments])

  const refresh = useCallback(() => {
    void loadJobs()
    void loadWfJobs()
    void loadGridJobs()
    void loadExperiments()
  }, [loadJobs, loadWfJobs, loadGridJobs, loadExperiments])

  const confirmCancelBacktest = useCallback(async () => {
    if (!pendingCancelJobId) return
    try {
      const ok = await cancelJob(pendingCancelJobId)
      if (ok) toast.success(`已取消任务 ${pendingCancelJobId.slice(0, 10)}…`)
      else toast.error('取消失败')
      void loadJobs()
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
    setCancelConfirmOpen(false)
    setPendingCancelJobId(null)
  }, [pendingCancelJobId, cancelJob, loadJobs, setCancelConfirmOpen, setPendingCancelJobId])

  const handleCancelGrid = useCallback(async (jobId: string) => {
    try {
      const ok = await cancelGridJob(jobId)
      if (ok) {
        toast.success(`已取消任务 ${jobId.slice(0, 10)}…`)
        void loadGridJobs()
      } else {
        toast.error('取消失败')
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [cancelGridJob, loadGridJobs])

  const handleCancelWf = useCallback(async (jobId: string) => {
    try {
      const ok = await cancelWfJob(jobId)
      if (ok) {
        toast.success(`已取消任务 ${jobId.slice(0, 10)}…`)
        void loadWfJobs()
      } else {
        toast.error('取消失败')
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [cancelWfJob, loadWfJobs])

  const refreshWfJobDetail = useCallback(async (jobId: string) => {
    try {
      // fetchStartedAt：详情响应生成于请求发出前；飞行中到达的 WS 增量由 store LWW 保留
      const fetchStartedAt = Date.now()
      const data = await getWfJobDetail(jobId)
      if (data && mountedRef.current) {
        const store = useBacktestDataStore.getState()
        const merged = new Map(store.wfJobs)
        merged.set(data.job_id, data)
        store.setWfJobs(Array.from(merged.values()), fetchStartedAt)
      }
    } catch (error) {
      if (error instanceof BacktestManifestReadError && mountedRef.current) toast.error(error.message)
    }
  }, [getWfJobDetail])

  const refreshGridJobDetail = useCallback(async (jobId: string) => {
    try {
      // fetchStartedAt：详情响应生成于请求发出前；飞行中到达的 WS 增量由 store LWW 保留
      const fetchStartedAt = Date.now()
      const data = await getGridJobDetail(jobId)
      if (data && mountedRef.current) {
        const store = useBacktestDataStore.getState()
        const merged = new Map(store.gridJobs)
        merged.set(data.job_id, data)
        store.setGridJobs(Array.from(merged.values()), fetchStartedAt)
      }
    } catch (error) {
      if (error instanceof BacktestManifestReadError && mountedRef.current) toast.error(error.message)
    }
  }, [getGridJobDetail])

  const handleWfActiveChange = useCallback((id: string | null) => {
    setWfActive(id)
    if (id) void refreshWfJobDetail(id)
  }, [refreshWfJobDetail, setWfActive])

  const handleGridActiveChange = useCallback((id: string | null) => {
    setGridActive(id)
    if (id) void refreshGridJobDetail(id)
  }, [refreshGridJobDetail, setGridActive])

  // 有活跃寻优任务时 3s 轮询；页面隐藏时跳过
  useEffect(() => {
    if (!hasActiveWfOrGrid) return
    const id = setInterval(() => {
      if (typeof document !== 'undefined' && document.visibilityState !== 'visible') return
      void loadWfJobs()
      void loadGridJobs()
    }, 3000)
    return () => clearInterval(id)
  }, [hasActiveWfOrGrid, loadWfJobs, loadGridJobs])

  // PR-4 修复 4 (2026-08-04): WS 断连降级轮询。普通回测进度正常依赖 WS
  // backtest.progress 推送; WS 断连期间若存在 RUNNING/PENDING 任务,
  // 把 REST 轮询间隔压到 5s (否则最长 ~30s 感知不到状态), 恢复连接后自动回原节奏。
  const wsConnected = useAppStore((s) => s.connected)
  const jobsMap = useBacktestDataStore((s) => s.jobs)
  const hasActiveSingleJobs = useMemo(
    // I1-027: 补 QUEUED —— 仅 QUEUED 排队中的任务在 WS 断连时也应有 5s 降级轮询
    () =>
      Array.from(jobsMap.values()).some(
        (j) => j.status === 'RUNNING' || j.status === 'PENDING' || j.status === 'QUEUED',
      ),
    [jobsMap],
  )
  useEffect(() => {
    if (!hasActiveSingleJobs || wsConnected) return
    const id = setInterval(() => {
      if (typeof document !== 'undefined' && document.visibilityState !== 'visible') return
      void loadJobs()
    }, 5000)
    return () => clearInterval(id)
  }, [hasActiveSingleJobs, wsConnected, loadJobs])

  // F3 (2026-08-05): WS 连接态下的非终态兜底对账轮询。
  // PR-4 的 5s 轮询仅在 WS 断连时生效，无法覆盖「WS 显示连接但丢事件」
  // 场景（job 永久卡 RUNNING）。此处仿照 wf/grid 的 interval 实现：
  // 存在非终态（非 DONE/FAILED/CANCELLED）单次回测 job 且 WS 连接时，
  // 低频 10s loadJobs() 对账；全部终态后 interval 自动清除。
  // 实现幂等：WS 正常时轮询仅 setJobs 全量覆盖（同值），无副作用；
  // 与 PR-4 断连 5s 轮询互斥（wsConnected 守卫），不会双 interval 叠加。
  const hasNonTerminalJobs = useMemo(
    () => Array.from(jobsMap.values()).some((j) => !TERMINAL_JOB_STATUSES.has(j.status)),
    [jobsMap],
  )
  useEffect(() => {
    if (!hasNonTerminalJobs || !wsConnected) return
    const id = setInterval(() => {
      if (typeof document !== 'undefined' && document.visibilityState !== 'visible') return
      void loadJobs()
    }, SINGLE_JOB_POLL_INTERVAL_MS)
    return () => clearInterval(id)
  }, [hasNonTerminalJobs, wsConnected, loadJobs])

  return {
    loadJobs,
    loadWfJobs,
    loadGridJobs,
    loadExperiments,
    refresh,
    confirmCancelBacktest,
    handleCancelGrid,
    handleCancelWf,
    refreshWfJobDetail,
    refreshGridJobDetail,
    handleWfActiveChange,
    handleGridActiveChange,
    createExperiment,
    deleteExperiment,
    addJobToExperiment,
    batchDelete,
  }
}
