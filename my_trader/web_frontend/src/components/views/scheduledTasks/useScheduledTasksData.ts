/**
 * 计划任务页的数据拉取：概览与任务表一起取，页面可见时按间隔自动刷新。
 *
 * 刷新只替换数据，不动筛选、滚动与已打开的抽屉；刷新失败时保留上一份数据并标出失败。
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { getOverview, getTasks, type Overview, type TaskRow } from '@/lib/scheduledTasksApi'

export const REFRESH_INTERVAL_MS = 30_000
/** 超过此时长没有成功刷新，页头的「数据 N 秒前」转为告警色。 */
export const STALE_AFTER_S = 90

export interface ScheduledTasksData {
  overview: Overview | null
  tasks: TaskRow[]
  /** 任务表接口给出的观测时刻；概览缺失时退回它。 */
  observedAt: string | null
  loading: boolean
  /** 最近一次刷新失败（可能仍保留着上一份数据）。 */
  failed: boolean
  /** 最近一次成功刷新的本机时刻（毫秒）。 */
  lastOkMs: number | null
  /** 最近一次成功刷新时后端报告的物理数据年龄（秒）。 */
  cacheAgeS: number
  /** 每次成功刷新加一，供时间线等按需数据跟随刷新。 */
  generation: number
  refresh: (fresh?: boolean) => void
}

export function useScheduledTasksData(autoRefresh: boolean): ScheduledTasksData {
  const [overview, setOverview] = useState<Overview | null>(null)
  const [tasks, setTasks] = useState<TaskRow[]>([])
  const [observedAt, setObservedAt] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const [failed, setFailed] = useState(false)
  const [lastOkMs, setLastOkMs] = useState<number | null>(null)
  const [cacheAgeS, setCacheAgeS] = useState(0)
  const [generation, setGeneration] = useState(0)
  const flight = useRef<AbortController | null>(null)

  const load = useCallback((fresh: boolean) => {
    flight.current?.abort()
    const controller = new AbortController()
    flight.current = controller
    // 状态只在请求返回后的回调里更新，不在调用瞬间同步写。
    return Promise.all([getOverview(fresh, controller.signal), getTasks(false, controller.signal)])
      .then(([ov, list]) => {
        if (controller.signal.aborted) return
        if (ov.ok && ov.data && list.ok && list.data && Array.isArray(list.data.tasks)) {
          setOverview(ov.data)
          setTasks(list.data.tasks)
          setObservedAt(list.data.observed_at)
          setCacheAgeS(ov.data.cache_age_s)
          setLastOkMs(Date.now())
          setGeneration((value) => value + 1)
          setFailed(false)
        } else {
          setFailed(true)
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
      .finally(() => {
        if (flight.current === controller) setLoading(false)
      })
  }, [])

  useEffect(() => {
    void load(false)
    return () => flight.current?.abort()
  }, [load])

  useEffect(() => {
    if (!autoRefresh) return undefined
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') void load(false)
    }, REFRESH_INTERVAL_MS)
    return () => window.clearInterval(timer)
  }, [autoRefresh, load])

  const refresh = useCallback(
    (fresh = false) => {
      setLoading(true)
      void load(fresh)
    },
    [load],
  )

  return { overview, tasks, observedAt, loading, failed, lastOkMs, cacheAgeS, generation, refresh }
}
