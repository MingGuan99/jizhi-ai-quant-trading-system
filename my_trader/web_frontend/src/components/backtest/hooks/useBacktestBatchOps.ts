/**
 * 20260722 专项 P2-1：批量操作域 hook —— 自 useBacktestPageController 抽出。
 *
 * 职责（自 controller 原样搬迁，行为逐字保留）：
 *  - 单任务取消入口（弹确认框）
 *  - 批量删除 / 批量取消 / 批量暂停·恢复·取消（batchJobControl 进度 toast）
 *  - 实验树动作按 status 分流（运行中→取消；终态→删除）
 *  - F-P1-1 双段确认语义：混合选择先删后取消；放弃删除清空待取消子集
 *  - Delete 快捷键入口 handleDeleteSelected
 *
 * 与 controller 的边界：本 hook 直读/直写 useBacktestUiStore 的 pending 态与确认框态；
 * batchSelected 由 useBacktestCompare 传入；batchDelete/loadJobs 由 useBacktestJobLists 传入。
 */
import { useCallback } from 'react'
import { toast } from 'sonner'
import { batchJobControl } from '../shared/batchJobControl'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import type { BacktestJob } from '../shared/types'

/** E-P2-11: 运行中/排队中 → 取消；已完成/失败 → 删除确认
 * I1-027 (2026-08-17): 补 QUEUED —— 后端 _JOB_ACTIVE_STATUSES 含 Engine 排队态，
 * 缺失时 QUEUED 任务被误判为终态走删除路径（后端 409 拒绝）。 */
export const CANCELLABLE_JOB_STATUSES = new Set(['RUNNING', 'QUEUED', 'PENDING', 'PAUSED', 'RESUMED'])

export interface UseBacktestBatchOpsOptions {
  /** 多选集合（useBacktestCompare 会话态） */
  batchSelected: Set<string>
  /** 当前选中任务（Delete 快捷键无多选时回退单任务） */
  currentJob: BacktestJob | null
  /** useBacktestJobLists.batchDelete → POST /api/backtest/batch_delete */
  batchDelete: (jobIds: string[]) => Promise<import('../shared/backtestDataService').BatchDeleteResult>
  loadJobs: () => Promise<void>
}

export interface UseBacktestBatchOpsReturn {
  /** 单任务取消：写入 pending 并弹确认框 */
  cancelBacktest: (jobId: string) => Promise<void>
  /** 批量删除：写入 pending 并弹确认框（E-P1-7） */
  handleBatchDelete: (jobIds: string[]) => void
  /** E-P2-11 / E-P3-1: 树右键按 status 分流 cancel vs delete */
  handleJobTreeAction: (jobId: string) => void
  /** 批量删除确认回调（F-P1-1: 混合选择先删后取消） */
  confirmBatchDelete: () => Promise<void>
  /** 批量暂停/恢复/取消执行体（cancel 必须传可取消子集 explicitIds） */
  handleBatchJobAction: (action: 'cancel', explicitIds?: string[]) => Promise<void>
  /** 批量取消确认回调 */
  confirmBatchCancel: () => void
  /** 打开批量取消确认框（过滤出可取消子集；空集 toast 拒绝） */
  openBatchCancelConfirm: (ids?: string[]) => void
  /** Delete 快捷键：多选批量 / 单选分流，运行中与终态混合时先删后取消 */
  handleDeleteSelected: () => void
}

export function useBacktestBatchOps({
  batchSelected,
  currentJob,
  batchDelete,
  loadJobs,
}: UseBacktestBatchOpsOptions): UseBacktestBatchOpsReturn {
  const jobsMap = useBacktestDataStore((s) => s.jobs)

  const setPendingCancelJobId = useBacktestUiStore((s) => s.setPendingCancelJobId)
  const setCancelConfirmOpen = useBacktestUiStore((s) => s.setCancelConfirmOpen)
  const pendingBatchDeleteJobIds = useBacktestUiStore((s) => s.pendingBatchDeleteJobIds)
  const setPendingBatchDeleteJobIds = useBacktestUiStore((s) => s.setPendingBatchDeleteJobIds)
  const setBatchDeleteConfirmOpen = useBacktestUiStore((s) => s.setBatchDeleteConfirmOpen)
  // R-P2-2 / F-P1-1: 批量取消确认 + 待取消子集（与批删 pending 对称）
  const setBatchCancelConfirmOpen = useBacktestUiStore((s) => s.setBatchCancelConfirmOpen)
  const pendingBatchCancelJobIds = useBacktestUiStore((s) => s.pendingBatchCancelJobIds)
  const setPendingBatchCancelJobIds = useBacktestUiStore((s) => s.setPendingBatchCancelJobIds)

  const cancelBacktest = useCallback(async (jobId: string) => {
    setPendingCancelJobId(jobId)
    setCancelConfirmOpen(true)
  }, [setPendingCancelJobId, setCancelConfirmOpen])

  const handleBatchDelete = useCallback((jobIds: string[]) => {
    setPendingBatchDeleteJobIds(jobIds)
    setBatchDeleteConfirmOpen(true)
  }, [setPendingBatchDeleteJobIds, setBatchDeleteConfirmOpen])

  /** E-P2-11 / E-P3-1: 树右键按 status 分流 cancel vs delete */
  const handleJobTreeAction = useCallback((jobId: string) => {
    const job = jobsMap.get(jobId)
    if (!job) return
    if (CANCELLABLE_JOB_STATUSES.has(job.status)) {
      void cancelBacktest(jobId)
    } else {
      handleBatchDelete([jobId])
    }
  }, [jobsMap, cancelBacktest, handleBatchDelete])

  const confirmBatchDelete = useCallback(async () => {
    if (pendingBatchDeleteJobIds.length === 0) return
    try {
      // E-P1-7: batchDelete → POST /api/backtest/batch_delete
      const res = await batchDelete(pendingBatchDeleteJobIds)
      if (res.ok) {
        // I1-005: 按实删数分层提示 —— 运行中/排队中任务被后端拒删时
        // 不再报「全量成功」；失败明细列出 job_id 供用户自助
        if (res.failed.length > 0) {
          const ids = res.failed.slice(0, 3).map((f) => f.job_id.slice(0, 10)).join(', ')
          toast.warning(
            `已删除 ${res.deleted}/${pendingBatchDeleteJobIds.length} 个任务；` +
            `${res.failed.length} 个运行中任务无法删除${ids ? `（${ids}${res.failed.length > 3 ? '…' : ''}）` : ''}`,
          )
        } else {
          toast.success(`已删除 ${res.deleted} 个任务`)
        }
        void loadJobs()
        // F-P1-1: 混合选择时先删后取消，避免双确认框同开
        if (pendingBatchCancelJobIds.length > 0) {
          setBatchCancelConfirmOpen(true)
        }
      } else {
        toast.error('批量删除失败')
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
    setBatchDeleteConfirmOpen(false)
    setPendingBatchDeleteJobIds([])
  }, [
    pendingBatchDeleteJobIds,
    pendingBatchCancelJobIds.length,
    batchDelete,
    loadJobs,
    setBatchDeleteConfirmOpen,
    setPendingBatchDeleteJobIds,
    setBatchCancelConfirmOpen,
  ])

  const handleBatchJobAction = useCallback(async (
    action: 'cancel',
    /** F-P1-1: 显式 ids；cancel 必须传可取消子集，禁止默认全量 selected */
    explicitIds?: string[],
  ) => {
    const ids = explicitIds ?? Array.from(batchSelected)
    if (ids.length === 0) return
    const label = '取消'
    const progressToastId = toast.loading(`批量${label}中… 0/${ids.length}`)
    try {
      const actionResult = await batchJobControl(action, ids, (p) => {
        toast.loading(`批量${label}中… ${p.done}/${p.total}`, { id: progressToastId })
      })
      const okCount = actionResult.ok.length
      const failCount = actionResult.failed.length
      // I1-020 (2026-08-17 盲核): 失败明细附状态码 —— 403 给「需要管理员权限」
      // 中文提示（与 PauseResumeButton 单任务路径同口径），不再只有裸 job_id
      const suffix = failCount > 0
        ? `；失败 ${failCount}：${actionResult.failed.slice(0, 3).map((f) => {
            const reason = f.status === 403
              ? '（需要管理员权限）'
              : f.status
                ? `（HTTP ${f.status}）`
                : ''
            return `${f.job_id.slice(0, 10)}${reason}`
          }).join(', ')}${failCount > 3 ? '…' : ''}`
        : ''
      if (okCount === ids.length) {
        toast.success(`批量${label}成功 (${okCount}/${ids.length})`, { id: progressToastId })
      } else if (okCount > 0) {
        toast.warning(`批量${label}部分成功 (${okCount}/${ids.length})${suffix}`, { id: progressToastId })
      } else {
        toast.error(`批量${label}失败 (0/${ids.length})${suffix}`, { id: progressToastId })
      }
    } catch (e: unknown) {
      toast.error(`批量${label}异常: ${e instanceof Error ? e.message : String(e)}`, { id: progressToastId })
    }
    if (action === 'cancel') {
      setPendingBatchCancelJobIds([])
      setBatchCancelConfirmOpen(false)
    }
    void loadJobs()
  }, [batchSelected, loadJobs, setPendingBatchCancelJobIds, setBatchCancelConfirmOpen])

  const confirmBatchCancel = useCallback(() => {
    const ids = pendingBatchCancelJobIds
    if (ids.length === 0) {
      setBatchCancelConfirmOpen(false)
      return
    }
    void handleBatchJobAction('cancel', ids)
  }, [pendingBatchCancelJobIds, handleBatchJobAction, setBatchCancelConfirmOpen])

  const openBatchCancelConfirm = useCallback((ids?: string[]) => {
    const source = ids ?? Array.from(batchSelected)
    const toCancel = source.filter((id) => CANCELLABLE_JOB_STATUSES.has(jobsMap.get(id)?.status ?? ''))
    if (toCancel.length === 0) {
      toast.error('选中任务中没有可取消的运行中任务')
      return
    }
    setPendingBatchCancelJobIds(toCancel)
    setBatchCancelConfirmOpen(true)
  }, [batchSelected, jobsMap, setPendingBatchCancelJobIds, setBatchCancelConfirmOpen])

  const handleDeleteSelected = useCallback(() => {
    const ids = batchSelected.size > 0
      ? Array.from(batchSelected)
      : currentJob ? [currentJob.job_id] : []
    if (ids.length === 0) return
    if (ids.length === 1) {
      handleJobTreeAction(ids[0])
      return
    }
    const toDelete = ids.filter((id) => !CANCELLABLE_JOB_STATUSES.has(jobsMap.get(id)?.status ?? ''))
    const toCancel = ids.filter((id) => CANCELLABLE_JOB_STATUSES.has(jobsMap.get(id)?.status ?? ''))
    // F-P1-1: 可取消子集写入 pending；混合选择先弹删除，确认后再弹取消
    if (toCancel.length > 0) setPendingBatchCancelJobIds(toCancel)
    else setPendingBatchCancelJobIds([])
    if (toDelete.length > 0) {
      handleBatchDelete(toDelete)
    } else if (toCancel.length > 0) {
      setBatchCancelConfirmOpen(true)
    }
  }, [
    batchSelected,
    currentJob,
    handleJobTreeAction,
    handleBatchDelete,
    jobsMap,
    setPendingBatchCancelJobIds,
    setBatchCancelConfirmOpen,
  ])

  return {
    cancelBacktest,
    handleBatchDelete,
    handleJobTreeAction,
    confirmBatchDelete,
    handleBatchJobAction,
    confirmBatchCancel,
    openBatchCancelConfirm,
    handleDeleteSelected,
  }
}
