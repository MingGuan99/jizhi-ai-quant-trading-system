/** 人工停用登记的拉取：跟随页面数据的刷新代数重取，失败时保留上一份。 */
import { useCallback, useEffect, useState } from 'react'
import { getHolds, type HoldsData } from '@/lib/scheduledTasksHoldsApi'

export interface HoldsHandle {
  holds: HoldsData | null
  failed: boolean
  reload: () => void
}

export function useHolds(generation: number): HoldsHandle {
  const [holds, setHolds] = useState<HoldsData | null>(null)
  const [failed, setFailed] = useState(false)
  const [tick, setTick] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    getHolds(controller.signal)
      .then(({ ok, data }) => {
        if (controller.signal.aborted) return
        if (ok && data) {
          setHolds(data)
          setFailed(false)
        } else setFailed(true)
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
    return () => controller.abort()
  }, [generation, tick])
  const reload = useCallback(() => setTick((value) => value + 1), [])
  return { holds, failed, reload }
}
