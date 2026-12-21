import { useEffect, useState } from 'react'
import { getOverview } from '@/lib/scheduledTasksApi'

export const ATTENTION_POLL_MS = 60_000

/**
 * 顶栏角标：计划任务的异常数（损坏 + 未知 + 派发器或哨兵停摆各计 1）。
 *
 * 应用级每 60 秒取一次，页面不可见时不取；本机无计划任务环境时恒为 0（那不是故障）。
 * 取数失败不显示角标，也不打扰：角标只在确认有异常时出现。
 */
export function useScheduledTasksAttention(): number {
  const [attention, setAttention] = useState(0)

  useEffect(() => {
    let alive = true
    let flight: AbortController | null = null
    const poll = async () => {
      if (document.visibilityState !== 'visible') return
      flight?.abort()
      const controller = new AbortController()
      flight = controller
      try {
        const { ok, data } = await getOverview(false, controller.signal)
        if (!alive || controller.signal.aborted || !ok || !data) return
        const count = data.platform_supported ? data.attention : 0
        setAttention(Number.isFinite(count) && count > 0 ? Math.floor(count) : 0)
      } catch {
        /* 网络抖动：保留上一次的角标 */
      }
    }
    void poll()
    const timer = window.setInterval(() => void poll(), ATTENTION_POLL_MS)
    return () => {
      alive = false
      flight?.abort()
      window.clearInterval(timer)
    }
  }, [])

  return attention
}
