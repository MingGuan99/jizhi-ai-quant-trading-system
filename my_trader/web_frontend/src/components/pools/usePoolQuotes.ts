import { useCallback, useEffect, useRef, useState } from 'react'
import { decodeQuoteMap } from '@/lib/initialData'
import { fetchWithAuth } from '@/lib/auth'
import { normalizeTimestamp } from '@/lib/format'
import { onSessionEvent } from '@/lib/sessionBus'
import { useAppStore } from '@/stores/app'
import type { PoolMember } from './poolTypes'

const MAX_BATCH = 100
const POOL_REQUEST_TIMEOUT_MS = 5_000
const POOL_RETRY_MS = 5_000
const LEASE_CLOSE_RETRY_WINDOW_MS = 600_000

/** 每个池请求有界；传输异常不响应取消时，逻辑队列仍能释放。 */
async function boundedRequest<T>(
  request: (signal: AbortSignal) => Promise<T>, lifetime?: AbortSignal,
): Promise<T | undefined> {
  if (lifetime?.aborted) return undefined
  const controller = new AbortController()
  const abort = () => controller.abort()
  const cancelled = new Promise<undefined>((resolve) => {
    controller.signal.addEventListener('abort', () => resolve(undefined), { once: true })
  })
  const timer = setTimeout(abort, POOL_REQUEST_TIMEOUT_MS)
  lifetime?.addEventListener('abort', abort, { once: true })
  try {
    return await Promise.race([request(controller.signal), cancelled])
  } catch {
    return undefined
  } finally {
    clearTimeout(timer)
    lifetime?.removeEventListener('abort', abort)
  }
}

type PoolWatch = { lease: string; revision: number }

async function requestWatch(
  subscribe: boolean, instruments: string[], scope: Partial<PoolWatch>, lifetime?: AbortSignal,
): Promise<PoolWatch | null | undefined> {
  const endpoint = subscribe ? '/api/quotes/subscribe' : '/api/quotes/unsubscribe'
  const result = await boundedRequest((signal) => fetchWithAuth<{ pool_watch?: PoolWatch }>(endpoint, {
    method: 'POST', body: JSON.stringify({ instruments, pool_watch: scope }), signal,
  }), lifetime)
  if (result?.status === 410) return null
  const ack = result?.data?.pool_watch
  if (result?.ok && typeof ack?.lease === 'string' && /^[0-9a-f]{32}$/.test(ack.lease)
    && (!scope.lease || ack.lease === scope.lease) && ack.revision === (scope.revision ?? 0)) return ack
  return undefined
}

class PoolQuoteSubscription {
  private scope: PoolWatch | null = null
  private readonly confirmed = new Set<string>()
  private readonly possible = new Set<string>()

  private reset(): void {
    this.scope = null
    this.confirmed.clear()
    this.possible.clear()
  }

  close(): void {
    const scope = this.scope
    this.reset()
    if (!scope) return
    const deadline = performance.now() + LEASE_CLOSE_RETRY_WINDOW_MS
    const tryClose = async () => {
      // 关闭确认可以晚于组件卸载。旧租约的重试不会影响新租约。
      const result = await requestWatch(false, [], { lease: scope.lease })
      if (result === undefined && performance.now() + POOL_RETRY_MS < deadline) {
        setTimeout(() => { void tryClose() }, POOL_RETRY_MS)
      }
    }
    void tryClose()
  }

  async reconcile(next: Set<string>, renew: boolean, signal: AbortSignal): Promise<boolean> {
    if (next.size === 0) {
      this.close()
      return true
    }
    if (!this.scope) {
      const opened = await requestWatch(true, [], {}, signal)
      if (!opened || signal.aborted) return false
      this.scope = opened
    }
    if (renew) this.confirmed.clear()
    const removed = [...this.possible].filter((id) => !next.has(id))
    const added = [...next].filter((id) => !this.confirmed.has(id))
    let ok = true
    for (const [subscribe, ids] of [[false, removed], [true, added]] as const) {
      for (let i = 0; i < ids.length; i += MAX_BATCH) {
        if (signal.aborted) return false
        const batch = ids.slice(i, i + MAX_BATCH)
        for (const id of batch) {
          if (subscribe) this.possible.add(id)
          else this.confirmed.delete(id)
        }
        const result = await requestWatch(subscribe, batch, {
          lease: this.scope.lease, revision: ++this.scope.revision,
        }, signal)
        if (signal.aborted) return false
        if (result === null) {
          this.reset()
          return false
        }
        if (!result) {
          ok = false
          continue
        }
        for (const id of batch) {
          if (subscribe) this.confirmed.add(id)
          else this.possible.delete(id)
        }
      }
    }
    return ok
  }
}

/** 差分订阅复用既有 WS；一次快照补齐首屏，失败可重试，重连后补订。 */
export function usePoolQuotes(
  members: PoolMember[],
  { enabled, snapshotEnabled = enabled }: { enabled: boolean; snapshotEnabled?: boolean },
): { failed: boolean; retry: () => void } {
  const connected = useAppStore((s) => s.connected)
  const subscription = useRef<PoolQuoteSubscription | null>(null)
  const pending = useRef(Promise.resolve())
  const reconnect = useRef(false)
  const [attempt, setAttempt] = useState(0)
  const [failed, setFailed] = useState(false)
  const retry = useCallback(() => setAttempt((n) => n + 1), [])
  const idsKey = [...new Set(members.filter((m) => m.instrument_id && !m.unresolved)
    .map((m) => m.instrument_id as string))].sort().join(',')

  useEffect(() => {
    const current = new PoolQuoteSubscription()
    subscription.current = current
    return () => current.close()
  }, [])

  useEffect(() => {
    const renew = () => { reconnect.current = true; retry() }
    const offAuth = onSessionEvent('ws-authenticated', renew)
    const offSnapshot = onSessionEvent('ws-snapshot-loaded', renew)
    // 复用全站120秒订阅续期，避免池成分触及引擎600秒watch TTL后断流。
    const offRefresh = onSessionEvent('watchlist-refresh', renew)
    return () => { offAuth(); offSnapshot(); offRefresh() }
  }, [retry])

  useEffect(() => {
    const current = subscription.current!
    const controller = new AbortController()
    const { signal } = controller
    let retryTimer: ReturnType<typeof setTimeout> | undefined
    const ids = idsKey ? idsKey.split(',') : []
    const next = new Set(enabled && connected ? ids : [])
    pending.current = pending.current.then(async () => {
      if (signal.aborted) return
      const renew = reconnect.current
      reconnect.current = false
      const watchConfirmed = await current.reconcile(next, renew, signal)
      if (signal.aborted) return
      let ok = watchConfirmed
      if (snapshotEnabled && ids.length > 0) {
        try {
          const result = await boundedRequest((requestSignal) => fetchWithAuth<unknown>('/api/quotes', {
            signal: requestSignal,
          }), signal)
          ok = ok && Boolean(result?.ok)
          if (result?.ok && !signal.aborted) {
            const wanted = new Set(ids)
            const current = useAppStore.getState().quotes
            const quotes = decodeQuoteMap(result.data).filter((q) => {
              if (!wanted.has(q.instrument_id)) return false
              const existing = current.get(q.instrument_id)
              return !existing || normalizeTimestamp(q.timestamp_ns) >= normalizeTimestamp(existing.timestamp_ns)
            })
            useAppStore.getState().mergeQuotes(quotes)
          }
        } catch {
          ok = false
        }
      }
      if (!signal.aborted) {
        if (!watchConfirmed) retryTimer = setTimeout(retry, POOL_RETRY_MS)
        setFailed(!ok)
      }
    })
    return () => { controller.abort(); clearTimeout(retryTimer) }
  }, [idsKey, enabled, snapshotEnabled, connected, attempt, retry])

  return { failed, retry }
}
