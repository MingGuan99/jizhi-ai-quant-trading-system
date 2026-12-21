import { useCallback, useState } from 'react'
import { getCollectionSlots } from '@/lib/intelCollectionApi'
import type { CollectionSlots } from '@/lib/intelCollectionApi'
import { fields, isMarketDate, MARKET_STATE_TASK_ID } from '@/lib/marketStateApi'
import { useMarketRead } from './useMarketRead'

export function useMarketRunEvidence(date: string | null, refresh: number, autoRefresh: boolean, readable: boolean) {
  const [result, setResult] = useState<{ date: string | null; slots?: CollectionSlots; error?: string }>()
  const read = useCallback(async (signal: AbortSignal) => {
    try {
      const { data, ok, status } = await getCollectionSlots({ date: date ?? undefined, scope: 'downstream', task_id: MARKET_STATE_TASK_ID }, signal)
      if (signal.aborted) return
      if (ok && data && isMarketDate(data.requested_date) && (!date || date === data.requested_date) && Array.isArray(data.rows) && fields(data.day_context)) {
        setResult({ date, slots: data })
      } else {
        const error = status === 403 ? '采集批次权限不足' : '采集批次证据不可用'
        setResult({ date, error })
      }
    } catch {
      if (!signal.aborted) setResult({ date, error: '采集批次读取失败' })
    }
  }, [date])
  useMarketRead(read, readable && (date === null || isMarketDate(date)), autoRefresh, refresh)

  const current = result?.date === date && readable ? result : undefined
  return current
}
