import React, { useCallback } from 'react'
import { toast } from 'sonner'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import { useMounted } from './useMounted'
import { useBacktestApi } from './useBacktestApi'
import type { BacktestResult } from '../shared/types'

export interface UseBacktestResultReturn {
  result: BacktestResult | undefined
  setResult: (jobId: string, result: BacktestResult) => void
  loading: boolean
  loadResult: (jobId: string) => Promise<void>
  /** 与 UiStore.currentJobId 同权威，保留别名供调用方兼容 */
  activeJob: string | null
  setActiveJob: (jobId: string | null) => void
}

/**
 * P1-1 (2026-07-23 r4): 选中 job 唯一权威为 useBacktestUiStore.currentJobId。
 * 本 hook 不再维护独立 activeJob state，避免与 Toolbar/Sidebar 派生选中漂移。
 */
export function useBacktestResult(): UseBacktestResultReturn {
  const [loading, setLoading] = React.useState(false)
  const activeJob = useBacktestUiStore((s) => s.currentJobId)
  const setCurrentJobId = useBacktestUiStore((s) => s.setCurrentJobId)

  // P2-1 修复 (2026-07-22): 无条件调用 hook, selector 内部判空, 避免条件 hook 调用违反 rules-of-hooks.
  const result = useBacktestDataStore((s) => (activeJob ? s.results.get(activeJob) : undefined))
  const setResultToStore = useBacktestDataStore((s) => s.setResult)
  const isMounted = useMounted()
  const { getResult } = useBacktestApi()

  const setActiveJob = useCallback((jobId: string | null) => {
    setCurrentJobId(jobId)
  }, [setCurrentJobId])

  // I1-023: 请求序号 —— 慢响应回跳覆盖最新选中（点 A 慢再点 B 快，A 后完成
  // 把 currentJobId 与 result 双双回跳成 A）
  const requestSeqRef = React.useRef(0)

  const loadResult = useCallback(async (jobId: string) => {
    if (!isMounted()) return
    const seq = ++requestSeqRef.current
    const isLatest = () => seq === requestSeqRef.current
    if (isLatest()) setLoading(true)
    try {
      const data = await getResult(jobId)
      if (!isMounted()) return
      if (data) {
        // I1-202 (2026-08-17 盲核): 对比/批量路径会并行 loadResult 多个任务
        // （Promise.all / forEach），若按 seq 丢弃非最新响应则只加载最后 1/N 个结果
        // —— 数据须无条件落 store（对比视图按 id 从 store 派生）；seq 守卫只保护
        // currentJobId 与 loading/toast，保住 I1-023「最新选中」语义。
        setResultToStore(jobId, data)
        if (isLatest()) setCurrentJobId(jobId)
      } else if (isLatest()) {
        // I1-029: getResult 返回 null（404/500）时静默无反馈 —— 提示用户可自助
        toast.error('结果加载失败：任务可能尚未完成或结果已删除')
      }
    } catch (e) {
      if (isMounted() && isLatest()) {
        toast.error(`加载结果失败: ${e instanceof Error ? e.message : String(e)}`)
      }
    } finally {
      if (isMounted() && isLatest()) setLoading(false)
    }
  }, [setResultToStore, getResult, isMounted, setCurrentJobId])

  const setResult = useCallback((jobId: string, result: BacktestResult) => {
    setResultToStore(jobId, result)
    setCurrentJobId(jobId)
  }, [setResultToStore, setCurrentJobId])

  return {
    result,
    setResult,
    loading,
    loadResult,
    activeJob,
    setActiveJob,
  }
}
