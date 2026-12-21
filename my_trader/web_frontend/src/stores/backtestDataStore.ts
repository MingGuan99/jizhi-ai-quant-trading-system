import { useEffect, useRef, useState } from 'react'
import { create, type StoreApi, type UseBoundStore } from 'zustand'
import type {
  BacktestJob,
  BacktestExperiment,
  BacktestResult,
  WfJob,
  GridJob,
} from '@/types/backtest'
import type { SingleJobProgress, EquityPoint, BacktestLogEntry, WfJobPatch, GridJobPatch } from './backtestJobProgress.types'

export type { BacktestJob, BacktestExperiment, BacktestResult, WfJob, GridJob }

/** C5: 单个运行中任务的权益快照保留上限（超出丢弃最旧点，防长会话无界增长） */
export const MAX_EQUITY_SNAPSHOT_POINTS = 50_000

/**
 * F2 修复 (2026-08-07)：Grid 寻优单任务结果数组上限（超出丢弃最旧条）。
 * 旧实现无界累加，大网格（数千组合）× 长会话下 results 无限膨胀且每次 set 全量复制。
 */
export const MAX_GRID_RESULTS = 10_000

/**
 * F2 修复 (2026-08-07)：单任务日志行数上限（超出丢弃最旧行）。
 * 旧实现 appendBacktestLog 无界 concat，高频日志任务长会话下内存只增不减。
 */
export const MAX_LOG_LINES = 5_000

/**
 * BUG-BT-F301（回测全链路 Round1 / R6 · BT-FE-3，2026-08-19）：WS 终帧后旧帧回跳守卫。
 *
 * backtest_update / walkforward_progress / grid_progress 的到达顺序不保证与后端
 * 状态机迁移顺序一致（取消竞速、重连重放、多会话转发）。旧实现
 * updateJobFromWs / updateSingleJob 用 spread 无条件覆盖 status —— job 已达终态
 * 后到达的滞留 RUNNING 进度帧会把状态回跳成 RUNNING，直到下一轮 REST 轮询自愈。
 * 守卫规则：
 *  1. 未知状态字符串（后端新增未同步，如 CANCELED_PARTIAL 类）不落 store；
 *  2. 已处终态（DONE/FAILED/CANCELLED）时，非终态 status 帧不回跳（终态→终态
 *     仍允许覆盖）；其余字段（progress/error/stage 等）照常合并。
 */
const JOB_STATUS_WHITELIST: readonly string[] = [
  'PENDING', 'QUEUED', 'RUNNING', 'PAUSED', 'DONE', 'FAILED', 'CANCELLED', 'RESUMED',
]
const TERMINAL_JOB_STATUSES: readonly string[] = ['DONE', 'FAILED', 'CANCELLED']

/** 终态守卫后的 status：无效或会回跳终态时返回 undefined（调用方丢弃该字段） */
function guardWsStatus(
  incoming: string | undefined,
  existingStatus: string | undefined,
): string | undefined {
  if (incoming === undefined) return undefined
  if (!JOB_STATUS_WHITELIST.includes(incoming)) return undefined
  if (
    existingStatus !== undefined
    && TERMINAL_JOB_STATUSES.includes(existingStatus)
    && !TERMINAL_JOB_STATUSES.includes(incoming)
  ) {
    return undefined
  }
  return incoming
}

/**
 * R-BT-04 守卫：RUNNING 任务超过该时长（ms）未收到 backtest_update 即判定
 * 「进度推送中断」。可配置常量，仅驱动 UI 降级提示，不改变任务状态判定
 * （状态一律以后端为准）。
 */
export const BACKTEST_WS_STALL_MS = 60_000

/**
 * LWW 合并 (2026-08-08)：REST 全量快照的内容生成于 fetchStartedAt 之前；若某条
 * 记录在请求发出后又收到 WS 增量（wsJobPatchAt > fetchStartedAt），快照对该记录
 * 是旧数据 —— 保留本地版本避免状态回跳（下轮 REST 拉取自愈）。
 * 快照中缺失但本地有新鲜 WS 时戳的记录同样保留：WS 增量证明其在快照生成后仍存在
 * （多为「快照生成后新提交」），直接丢弃会让新任务从列表消失一轮轮询周期。
 */
function lwwMerge<T extends { job_id: string }>(
  snapshot: T[],
  local: Map<string, T>,
  wsJobPatchAt: Record<string, number>,
  fetchStartedAt: number | undefined,
): Map<string, T> {
  const next = new Map(snapshot.map((j) => [j.job_id, j]))
  if (fetchStartedAt === undefined) return next
  for (const [jobId, patchedAt] of Object.entries(wsJobPatchAt)) {
    if (patchedAt > fetchStartedAt) {
      const localEntry = local.get(jobId)
      if (localEntry) next.set(jobId, localEntry)
    }
  }
  return next
}

export interface BacktestDataState {
  jobs: Map<string, BacktestJob>
  experiments: Map<string, BacktestExperiment>
  results: Map<string, BacktestResult>
  wfJobs: Map<string, WfJob>
  gridJobs: Map<string, GridJob>
  singleJobs: Record<string, SingleJobProgress>
  equitySnapshots: Record<string, EquityPoint[]>
  logs: Record<string, BacktestLogEntry[]>
  /** R-BT-04 守卫：每个 job 最近一次 backtest_update 到达时刻（Date.now() ms） */
  wsLastUpdateAt: Record<string, number>
  /** LWW 时戳：jobs/wfJobs/gridJobs 每条记录最近一次 WS 增量到达时刻（Date.now() ms），
   *  供 REST 全量重同步做 last-write-wins；与 wsLastUpdateAt（单 job 心跳契约）分离 */
  wsJobPatchAt: Record<string, number>

  setJobs: (jobs: BacktestJob[], fetchStartedAt?: number) => void
  setExperiments: (experiments: BacktestExperiment[]) => void
  setResult: (jobId: string, result: BacktestResult) => void
  removeResult: (jobId: string) => void
  setWfJobs: (jobs: WfJob[], fetchStartedAt?: number) => void
  setGridJobs: (jobs: GridJob[], fetchStartedAt?: number) => void

  updateJobFromWs: (jobId: string, patch: Partial<BacktestJob>) => void
  updateWfJob: (jobId: string, patch: WfJobPatch) => void
  updateGridJob: (jobId: string, patch: GridJobPatch) => void
  updateSingleJob: (jobId: string, patch: SingleJobProgress) => void

  appendBacktestLog: (jobId: string, entry: Omit<BacktestLogEntry, 'timestamp'> & { timestamp?: number }) => void

  removeJob: (jobId: string) => void
  removeWfJob: (jobId: string) => void
  removeGridJob: (jobId: string) => void

  reset: () => void
}

export const useBacktestDataStore: UseBoundStore<StoreApi<BacktestDataState>> =
  create<BacktestDataState>()((set) => ({
    jobs: new Map(),
    experiments: new Map(),
    results: new Map(),
    wfJobs: new Map(),
    gridJobs: new Map(),
    singleJobs: {},
    equitySnapshots: {},
    logs: {},
    wsLastUpdateAt: {},
    wsJobPatchAt: {},

    setJobs: (jobs, fetchStartedAt) =>
      set((s) => ({
        jobs: lwwMerge(jobs, s.jobs, s.wsJobPatchAt, fetchStartedAt),
      })),

    setExperiments: (experiments) =>
      set(() => ({
        experiments: new Map(experiments.map((e) => [e.id, e])),
      })),

    setResult: (jobId, result) =>
      set((s) => {
        const newResults = new Map(s.results)
        newResults.set(jobId, result)
        return { results: newResults }
      }),

    removeResult: (jobId) =>
      set((s) => {
        if (!s.results.has(jobId)) return {}
        const newResults = new Map(s.results)
        newResults.delete(jobId)
        return { results: newResults }
      }),

    setWfJobs: (jobs, fetchStartedAt) =>
      set((s) => ({
        wfJobs: lwwMerge(jobs, s.wfJobs, s.wsJobPatchAt, fetchStartedAt),
      })),

    setGridJobs: (jobs, fetchStartedAt) =>
      set((s) => {
        // I1-016: REST 路径同样执行结果棘轮截断（与 WS 增量路径的
        // slice(-MAX_GRID_RESULTS) 对齐 —— 旧实现高维网格结果全量入 store）
        const trimmed = (jobs ?? []).map((job) => ({
          ...job,
          results: (job.results ?? []).slice(-MAX_GRID_RESULTS),
        }))
        return { gridJobs: lwwMerge(trimmed, s.gridJobs, s.wsJobPatchAt, fetchStartedAt) }
      }),

    updateJobFromWs: (jobId, patch) =>
      set((s) => {
        const newJobs = new Map(s.jobs)
        const existing = newJobs.get(jobId)
        // BUG-BT-F301: 枚举校验 + 终态保护（无效/回跳 status 丢弃该字段，其余照常合并）
        const guardedStatus = guardWsStatus(patch.status, existing?.status)
        const patchToApply: Partial<BacktestJob> =
          guardedStatus === undefined && patch.status !== undefined
            ? (() => { const { status: _drop, ...rest } = patch; void _drop; return rest })()
            : guardedStatus !== undefined
              ? { ...patch, status: guardedStatus as BacktestJob['status'] }
              : patch
        if (existing) {
          newJobs.set(jobId, { ...existing, ...patchToApply })
        } else {
          // 未知 job_id upsert (2026-08-06 缺陷修复): WS backtest_update 可能先于
          // REST /api/backtest/jobs 轮询到达 (或任务由其它会话提交), 旧实现对
          // jobs Map 里不存在的 job_id 直接丢弃 patch, 导致新提交任务不随 WS
          // 事件出现在任务列表, 必须手动刷新/切换视图才可见。这里用最小字段
          // 骨架 upsert 进列表 (后续 REST 拉取会用完整字段覆盖同名 job_id)。
          newJobs.set(jobId, {
            job_id: jobId,
            strategy_id: '',
            symbol: '',
            start_date: '',
            end_date: '',
            initial_capital: 0,
            status: 'PENDING',
            progress: 0,
            created_at: Date.now(),
            ...patchToApply,
          })
        }
        return {
          jobs: newJobs,
          wsJobPatchAt: { ...s.wsJobPatchAt, [jobId]: Date.now() },
          // K2-032：backtest_update 同源刷新心跳（此前仅 updateSingleJob 维护，
          // upsert 路径不刷 → useBacktestWsStalled 对新任务误报停滞）。
          wsLastUpdateAt: { ...s.wsLastUpdateAt, [jobId]: Date.now() },
        }
      }),

    updateWfJob: (jobId, patch) => {
      const now = Date.now()
      set((s) => {
        const newMap = new Map(s.wfJobs)
        const existing = newMap.get(jobId)
        // 后端契约 (2026-08-08)：终态广播 segment=None 依赖此处「falsy 不追加」语义
        // 避免把 null 段追加进 segments；已由后端契约测试锁定
        // (tests/test_backtest_walkforward_ws_push.py)。改本行时不得破坏该语义。
        const segments = 'segment' in patch && patch.segment
          ? [...(existing?.segments ?? []), patch.segment]
          : existing?.segments ?? []
        // BUG-BT-F301: WF 路径枚举校验已有，此处补终态保护
        // （DONE/FAILED/CANCELLED 后滞留 RUNNING 帧不回跳）
        const wfStatusOk = (st: string | undefined, cur: string | undefined): st is WfJob['status'] =>
          st !== undefined
          && ['PENDING', 'RUNNING', 'DONE', 'FAILED', 'CANCELLED'].includes(st)
          && !(cur !== undefined && ['DONE', 'FAILED', 'CANCELLED'].includes(cur) && !['DONE', 'FAILED', 'CANCELLED'].includes(st))
        const updated: WfJob = existing
          ? {
              ...existing,
              segments,
              status: wfStatusOk(patch.status, existing.status) ? patch.status : existing.status,
              progress: patch.progress ?? existing.progress,
              // 失败原因：FAILED 终态广播携带；进度消息不带 error 键时保留原值
              error: patch.error ?? existing.error,
              updated_at: now,
            }
          : {
              job_id: jobId,
              status: wfStatusOk(patch.status, undefined) ? patch.status : 'PENDING',
              progress: patch.progress ?? 0,
              segments,
              started_at: patch.started_at ?? now,
              updated_at: now,
              ...(patch.error ? { error: patch.error } : {}),
            }
        newMap.set(jobId, updated)
        return {
          wfJobs: newMap,
          wsJobPatchAt: { ...s.wsJobPatchAt, [jobId]: now },
          // K2-032：walkforward_progress 同步刷新心跳（供 useBacktestWsStalled 服务 WF 任务）。
          wsLastUpdateAt: { ...s.wsLastUpdateAt, [jobId]: now },
        }
      })
    },

    updateGridJob: (jobId, patch) => {
      const now = Date.now()
      set((s) => {
        const newMap = new Map(s.gridJobs)
        const existing = newMap.get(jobId)
        // F2 修复 (2026-08-07)：定长截断保留最新尾部，防大网格长会话无界增长
        // 后端契约 (2026-08-08)：终态广播 latest=None 依赖此处「falsy 不追加」语义；
        // 由 tests/test_backtest_walkforward_ws_push.py 锁定，改本行时不得破坏。
        const results = 'latest' in patch && patch.latest
          ? [...(existing?.results ?? []), patch.latest].slice(-MAX_GRID_RESULTS)
          : existing?.results ?? []
        // BUG-BT-F301: Grid 路径枚举校验已有，此处补终态保护
        const gridStatusOk = (st: string | undefined, cur: string | undefined): st is GridJob['status'] =>
          st !== undefined
          && ['PENDING', 'RUNNING', 'DONE', 'FAILED', 'CANCELLED'].includes(st)
          && !(cur !== undefined && ['DONE', 'FAILED', 'CANCELLED'].includes(cur) && !['DONE', 'FAILED', 'CANCELLED'].includes(st))
        const updated: GridJob = existing
          ? {
              ...existing,
              status: gridStatusOk(patch.status, existing.status) ? patch.status : existing.status,
              progress: patch.progress ?? existing.progress,
              completed: patch.completed ?? existing.completed,
              total: patch.total ?? existing.total,
              results,
              // 失败原因：FAILED 终态广播携带；进度消息不带 error 键时保留原值
              error: patch.error ?? existing.error,
              updated_at: now,
            }
          : {
              job_id: jobId,
              status: gridStatusOk(patch.status, undefined) ? patch.status : 'PENDING',
              progress: patch.progress ?? 0,
              completed: patch.completed ?? 0,
              total: patch.total ?? 0,
              results,
              started_at: now,
              updated_at: now,
              ...(patch.error ? { error: patch.error } : {}),
            }
        newMap.set(jobId, updated)
        return {
          gridJobs: newMap,
          wsJobPatchAt: { ...s.wsJobPatchAt, [jobId]: now },
          // K2-032：grid_progress 同步刷新心跳（供 useBacktestWsStalled 服务 Grid 任务）。
          wsLastUpdateAt: { ...s.wsLastUpdateAt, [jobId]: now },
        }
      })
    },

    updateSingleJob: (jobId, patch) => {
      if (!jobId) return
      set((s) => {
        const existing = s.singleJobs[jobId] ?? {}
        const updated: SingleJobProgress = { ...existing }
        // BUG-BT-F301: 枚举校验 + 终态保护（与 updateJobFromWs 同规则）
        const guardedStatus = guardWsStatus(patch.status, existing.status)
        if (patch.progress !== undefined) updated.progress = patch.progress
        if (guardedStatus !== undefined) {
          updated.status = guardedStatus
        } else if (patch.status !== undefined && existing.status === undefined) {
          // 未知状态字符串且本地无基线 —— 保留后端原文供 UI 回退显示（getJobStatusLabel）
          updated.status = patch.status
        }
        if (patch.started_at !== undefined) updated.started_at = patch.started_at

        const snapshot = patch.equity_curve_snapshot
        const nextSnapshots = { ...s.equitySnapshots }
        if (snapshot && snapshot.length > 0) {
          const existingCurve = nextSnapshots[jobId] ?? []
          // C5 (2026-07-25): 定长截断保留最新尾部。旧实现无界 concat，
          // 长会话高频推送下每次 set 全量复制退化为 O(n²) 拷贝（20Hz×25点×1h ≈ 1.8M 点）。
          const merged = existingCurve.concat(snapshot)
          nextSnapshots[jobId] =
            merged.length > MAX_EQUITY_SNAPSHOT_POINTS
              ? merged.slice(merged.length - MAX_EQUITY_SNAPSHOT_POINTS)
              : merged
        }

        return {
          singleJobs: { ...s.singleJobs, [jobId]: updated },
          equitySnapshots: nextSnapshots,
          // R-BT-04 守卫：任意 backtest_update 到达即刷新心跳时间戳
          wsLastUpdateAt: { ...s.wsLastUpdateAt, [jobId]: Date.now() },
        }
      })
    },

    appendBacktestLog: (jobId, entry) =>
      set((s) => {
        const nextLogs = { ...s.logs }
        const existing = nextLogs[jobId] ?? []
        // F2 修复 (2026-08-07)：定长截断保留最新尾部，防高频日志长会话无界增长
        nextLogs[jobId] = existing.concat({
          ...entry,
          timestamp: entry.timestamp ?? Date.now(),
        }).slice(-MAX_LOG_LINES)
        return { logs: nextLogs }
      }),

    removeJob: (jobId) =>
      set((s) => {
        if (!s.jobs.has(jobId)) return {}
        const newJobs = new Map(s.jobs)
        newJobs.delete(jobId)
        return { jobs: newJobs }
      }),

    removeWfJob: (jobId) =>
      set((s) => {
        if (!s.wfJobs.has(jobId)) return {}
        const newMap = new Map(s.wfJobs)
        newMap.delete(jobId)
        return { wfJobs: newMap }
      }),

    removeGridJob: (jobId) =>
      set((s) => {
        if (!s.gridJobs.has(jobId)) return {}
        const newMap = new Map(s.gridJobs)
        newMap.delete(jobId)
        return { gridJobs: newMap }
      }),

    reset: () =>
      set(() => ({
        jobs: new Map(),
        experiments: new Map(),
        results: new Map(),
        wfJobs: new Map(),
        gridJobs: new Map(),
        singleJobs: {},
        equitySnapshots: {},
        logs: {},
        wsLastUpdateAt: {},
        wsJobPatchAt: {},
      })),
  }))

const EMPTY_EQUITY_CURVE: EquityPoint[] = []
const EMPTY_LOGS: BacktestLogEntry[] = []

export const selectJob = (jobId: string) => (s: BacktestDataState) => s.jobs.get(jobId)
export const selectResult = (jobId: string) => (s: BacktestDataState) => s.results.get(jobId)
export const selectWfJob = (jobId: string) => (s: BacktestDataState) => s.wfJobs.get(jobId)
export const selectGridJob = (jobId: string) => (s: BacktestDataState) => s.gridJobs.get(jobId)
export const selectSingleJob = (jobId: string) => (s: BacktestDataState) => s.singleJobs[jobId]
export const selectEquitySnapshots = (jobId: string) => (s: BacktestDataState) =>
  s.equitySnapshots[jobId] ?? EMPTY_EQUITY_CURVE
export const selectBacktestLogs = (jobId: string) => (s: BacktestDataState) =>
  s.logs[jobId] ?? EMPTY_LOGS

/**
 * R-BT-04 停推守卫 hook：任务处于活跃推流状态（RUNNING）但超过 ``stallMs``
 * 未收到 backtest_update 时返回 true，供 UI 显示降级提示（不改变状态判定）。
 *
 * 语义：
 *  - 已收到过推送 → 以最后一次到达时间为基准计时；
 *  - 从未收到推送 → 以本次订阅（挂载/任务切换）时刻为基准计时；
 *  - 恢复推送（updateSingleJob 刷新 wsLastUpdateAt）后立即解除告警。
 */
export function useBacktestWsStalled(
  jobId: string | undefined,
  active: boolean,
  stallMs: number = BACKTEST_WS_STALL_MS,
  tickMs = 5_000,
): boolean {
  const lastUpdateAt = useBacktestDataStore((s) =>
    jobId ? s.wsLastUpdateAt[jobId] : undefined,
  )
  // 从未收到推送时的计时基准（本次订阅时刻）
  const baselineRef = useRef(0)
  const [stalled, setStalled] = useState(false)

  useEffect(() => {
    if (!active || !jobId) {
      // 非活跃路径需同步清零告警；本 effect 其余部分是订阅外部系统
      //（store 心跳 + 定时器）并在回调中 setState，属标准订阅模式
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setStalled(false)
      return
    }
    baselineRef.current = Date.now()
    const check = () => {
      const last = useBacktestDataStore.getState().wsLastUpdateAt[jobId]
      const base = last ?? baselineRef.current
      setStalled(Date.now() - base > stallMs)
    }
    check()
    const timer = setInterval(check, tickMs)
    return () => clearInterval(timer)
  }, [jobId, active, stallMs, tickMs, lastUpdateAt])

  return stalled
}