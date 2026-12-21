/**
 * 后台只读作业的状态与轮询（SPEC §6.2：体检登记、演练结清）。
 *
 * 只在「作业运行中」或「刚提交、本次运行还没出现」时每 5 秒轮询一次；结束即停，
 * 不做常驻轮询。进入页面时读一次，用来显示上一次的结果。仅管理员使用：`enabled` 为假时
 * 不发任何请求。
 */
import { useCallback, useEffect, useState } from 'react'
import { getJob, startJob, type ActionResult, type JobName, type JobState } from '@/lib/scheduledTasksApi'

export const JOB_POLL_MS = 5_000
/** 提交后最多等多少次轮询才看到本次运行；超过即放弃等待，避免结果文件异常时无限轮询。 */
export const JOB_AWAIT_POLLS = 24

export interface JobHandle {
  state: JobState | null
  /** 读取失败（含无权限）；保留上一份数据。 */
  failed: boolean
  /** 运行中，或刚提交还在等本次结果出现：页面据此显示「运行中」。 */
  active: boolean
  start: () => Promise<ActionResult>
  refresh: () => void
}

interface Awaiting {
  runId: string
  polls: number
}

export function useJob(job: JobName, enabled: boolean): JobHandle {
  const [state, setState] = useState<JobState | null>(null)
  const [failed, setFailed] = useState(false)
  const [awaiting, setAwaiting] = useState<Awaiting | null>(null)

  const load = useCallback(
    (signal?: AbortSignal) =>
      getJob(job, signal)
        .then(({ ok, data }) => {
          if (signal?.aborted) return
          if (ok && data) {
            setState(data)
            setFailed(false)
          } else {
            setFailed(true)
          }
        })
        .catch(() => {
          if (!signal?.aborted) setFailed(true)
        }),
    [job],
  )

  useEffect(() => {
    if (!enabled) return undefined
    const controller = new AbortController()
    void load(controller.signal)
    return () => controller.abort()
  }, [enabled, load])

  const landed =
    awaiting !== null && state?.result?.run_id === awaiting.runId && state.running === false
  const waiting = awaiting !== null && !landed && awaiting.polls < JOB_AWAIT_POLLS
  const active = Boolean(state?.running) || waiting

  useEffect(() => {
    if (!enabled || !active) return undefined
    const timer = window.setInterval(() => {
      setAwaiting((value) => (value ? { ...value, polls: value.polls + 1 } : value))
      void load()
    }, JOB_POLL_MS)
    return () => window.clearInterval(timer)
  }, [enabled, active, load])

  const start = useCallback(async () => {
    const result = await startJob(job)
    if (result.ok) {
      setAwaiting({ runId: result.runId ?? '', polls: 0 })
      void load()
    }
    return result
  }, [job, load])

  const refresh = useCallback(() => void load(), [load])

  return { state, failed, active, start, refresh }
}
