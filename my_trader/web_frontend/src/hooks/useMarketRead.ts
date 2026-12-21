import { useEffect, useRef } from 'react'

const FIVE_MINUTES = 300_000

export function useMarketRead(
  read: (signal: AbortSignal) => Promise<void>,
  enabled: boolean,
  autoRefresh: boolean,
  refresh: number,
) {
  const currentRead = useRef<(() => void) | undefined>(undefined)

  useEffect(() => {
    if (!enabled) return
    let request: AbortController | undefined
    let needsRead = true
    let disposed = false

    const load = () => {
      if (document.hidden || disposed || request) return
      const controller = new AbortController()
      request = controller
      needsRead = false
      void read(controller.signal).finally(() => {
        if (request === controller) request = undefined
      })
    }

    const visibility = () => {
      if (document.hidden && request) {
        request.abort()
        request = undefined
        needsRead = true
      } else if (needsRead) {
        load()
      }
    }

    currentRead.current = load
    load()
    document.addEventListener('visibilitychange', visibility)
    return () => {
      disposed = true
      request?.abort()
      currentRead.current = undefined
      document.removeEventListener('visibilitychange', visibility)
    }
  }, [enabled, read, refresh])

  useEffect(() => {
    if (!enabled || !autoRefresh) return
    const load = () => currentRead.current?.()
    const timer = window.setInterval(load, FIVE_MINUTES)
    document.addEventListener('visibilitychange', load)
    return () => {
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', load)
    }
  }, [enabled, autoRefresh])
}
