/**
 * 任务 9 (2026-08-06): 移出实验组逻辑 hook。
 *
 * 从 ExperimentTree 装配根拆出确认态 / 传输层调用 / 状态码分流 / 刷新
 * （N-P2-1 棘轮：experiment-tree/ExperimentTree.tsx 装配根 ≤ 450 行）。
 *
 * 后端端点: DELETE /api/backtest/experiments/{exp_id}/jobs/{job_id}
 * （admin 鉴权；404 实验不存在；409 不在组内/重复移出；viewer 403）。
 */
import { useState, useCallback } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { BacktestDataService } from '../shared/backtestDataService'
import type { BacktestExperiment } from '../shared/types'

/** 待确认的移出实验组操作（ConfirmDialog 确认后才真正调 DELETE） */
export interface PendingRemoveFromExperiment {
  jobId: string
  experimentId: string
  experimentName: string
}

export function useRemoveFromExperiment() {
  // 移出需 admin；viewer 菜单项禁用（与后端 403 语义对齐）
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [pendingRemove, setPendingRemove] = useState<PendingRemoveFromExperiment | null>(null)

  // 成功后刷新实验组数据：与 useBacktestJobLists.loadExperiments 同源
  // （experiments 权威存于 backtestDataStore，树 props 由 controller 从 store 派生）
  const refreshExperiments = useCallback(async () => {
    const exps = await BacktestDataService.getExperiments()
    if (exps !== null) {
      useBacktestDataStore.getState().setExperiments(exps)
    }
  }, [])

  /** ConfirmDialog 确认后执行：状态码分流给出中文提示，成功则 toast + 刷新 */
  const confirmRemove = useCallback(async () => {
    const pending = pendingRemove
    if (!pending) return
    try {
      const res = await BacktestDataService.removeJobFromExperiment(
        pending.experimentId,
        pending.jobId,
      )
      if (res.ok) {
        toast.success(`已从实验组「${pending.experimentName}」移出`)
        void refreshExperiments()
      } else if (res.status === 404) {
        toast.error('实验不存在或已被删除')
      } else if (res.status === 409) {
        toast.error('该任务不在此实验组内（可能已被移出）')
      } else if (res.status === 403) {
        toast.error('无权限：移出实验组需要管理员权限')
      } else {
        toast.error(`移出实验组失败${res.status ? ` (${res.status})` : ''}`)
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setPendingRemove(null)
    }
  }, [pendingRemove, refreshExperiments])

  /** 右键菜单点击后进入待确认态（experimentName 供确认文案展示） */
  const requestRemove = useCallback(
    (jobId: string, experimentId: string, experiments: BacktestExperiment[]) => {
      const exp = experiments.find((e) => e.id === experimentId)
      setPendingRemove({ jobId, experimentId, experimentName: exp?.name ?? experimentId })
    },
    [],
  )

  const cancelRemove = useCallback(() => setPendingRemove(null), [])

  return { isAdmin, pendingRemove, requestRemove, confirmRemove, cancelRemove }
}
