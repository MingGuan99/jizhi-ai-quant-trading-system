import { useCallback, useEffect, useState } from 'react'
import { getMarketSnapshot, isMarketDate } from '@/lib/marketStateApi'
import type { MarketSnapshot, SnapshotRead } from '@/lib/marketStateApi'
import { onSessionEvent } from '@/lib/sessionBus'
import { useMarketRead } from './useMarketRead'

interface SnapshotState {
  date: string | null
  asOf: string | null
  state: SnapshotRead['state'] | 'loading'
  snapshot?: MarketSnapshot
  readAt?: string
}

export function useMarketSnapshot(date: string | null, autoRefresh: boolean, refresh = 0, enabled = true, asOf: string | null = null): SnapshotState {
  const initialState = date !== null && !isMarketDate(date) ? 'invalid-date' : 'loading'
  const [current, setCurrent] = useState<SnapshotState>({ date, asOf, state: initialState })
  const [sessionValid, setSessionValid] = useState(true)

  useEffect(() => {
    const invalidate = () => setSessionValid(false)
    const off = onSessionEvent('unauthorized', invalidate)
    const logout = onSessionEvent('logout', invalidate)
    return () => {
      off()
      logout()
    }
  }, [])

  const read = useCallback(async (signal: AbortSignal) => {
    let result: SnapshotRead
    try {
      result = await getMarketSnapshot(date, signal, asOf)
    } catch {
      result = { state: 'failed' }
    }
    if (signal.aborted) return
    const readAt = new Date().toISOString()
    setCurrent(previous => {
      if (result.state === 'ok') return { date, asOf, state: 'ok', snapshot: result.snapshot, readAt }
      if (previous.date === date && previous.asOf === asOf && ['failed', 'invalid-data', 'wrong-date'].includes(result.state)) {
        return { ...previous, state: result.state }
      }
      return { date, asOf, state: result.state, readAt: result.state === 'empty' ? readAt : undefined }
    })
  }, [date, asOf])
  useMarketRead(read, enabled && sessionValid && initialState !== 'invalid-date', date === null && autoRefresh, refresh)

  if (!sessionValid) return { date, asOf, state: 'unauthorized' }
  return current.date === date && current.asOf === asOf ? current : { date, asOf, state: initialState }
}
