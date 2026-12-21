/**
 * usePoolSnapshotQuotes.ts —— 成分表行情：快照取数 + 可见行动态刷新
 *
 * 背景（2026-12-04 现场）：成分表原先让引擎逐只关注全部成分。引擎的运行期行情注册
 * 只有 200 只额度且不释放 —— 347 只的池子后 147 只永远是 `--`，而且额度用完后其它
 * 页面新看的股票也收不到行情（“有时能显示有时不能”），重启引擎才恢复。
 *
 * 行情源（迅投全推）本身覆盖全市场，瓶颈只在“逐只向引擎登记”。列表类页面不需要
 * 逐笔推送，改为向 Web 进程的快照旁路（`POST /api/quotes/snapshot` →
 * `xtdata.get_full_tick`）取数，不占引擎任何额度：
 *
 *  - **打开即全量**：一次取回整池行情（排序 / 涨跌筛选 / 导出用得到全池的值）；
 *  - **浏览到才刷新**：交易时段只对表格当前渲染的行按 3 秒刷新（沪深快照本身 3 秒一帧），
 *    滚动停稳即补刷新进入视口的行；没浏览到的行不占刷新；
 *  - **整池低频保鲜**：每 60 秒整池再取一次，保证筛选不落在太旧的值上；
 *  - **按行情列排序时整池实时**：排名取决于全部成分的值，此时每拍刷新整池（单池上限
 *    500 只 = 一次请求，与可见行刷新同频），供页面实时重排；
 *  - **非交易时段**：只取一帧（当日最后一帧 = 收盘行情），不轮询；历史日不取。
 *
 * 所有请求串行（单飞）：后端快照 RPC 有全局并发闸与超时冷却，前端不得并发堆请求。
 * 单只聚焦的实时推送（行情页 / 自选）仍走引擎关注，见 `usePoolQuotes`。
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { fetchWithAuth } from '@/lib/auth'
import { normalizeTimestamp } from '@/lib/format'
import { useAppStore } from '@/stores/app'
import type { QuoteData } from '@/types'
import type { PoolMember } from './poolTypes'

/** 与后端 `_MAX_SNAPSHOT_BATCH` 一致 */
export const SNAPSHOT_MAX_BATCH = 500
/** 可见行刷新间隔：沪深 L1 快照 3 秒一帧，再快没有新数据 */
export const VISIBLE_REFRESH_MS = 3_000
/** 整池保鲜间隔 */
export const FULL_REFRESH_MS = 60_000
/** 失败后的重试间隔（避开后端快照 RPC 超时后的冷却窗口） */
export const SNAPSHOT_RETRY_MS = 5_000
/**
 * 被后端限速（HTTP 429）后的暂停时长。限速桶按用户统计、全站接口共用（含下单），
 * 行情刷新不得在限速期间继续加压 —— 让出一整个限速窗口。
 */
export const SNAPSHOT_THROTTLED_PAUSE_MS = 60_000
/** 滚动停稳多久后补刷新进入视口的行 */
export const VISIBLE_SETTLE_MS = 150
/** 整池快照含逐只涨跌停回填，耗时随成分数线性增长，超时放宽 */
const SNAPSHOT_REQUEST_TIMEOUT_MS = 10_000

const NULLABLE_NUMBER_FIELDS = [
  'bid_price', 'ask_price', 'bid_size', 'ask_size', 'volume', 'turnover',
  'open', 'high', 'low', 'pre_close', 'upper_limit', 'lower_limit', 'num_trades',
] as const

function isFiniteNumber(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value)
}

/**
 * 解码 `POST /api/quotes/snapshot` 的响应。
 *
 * 快照不带十档数组，过不了 `/api/quotes` 的 `decodeQuoteMap`（那份合同要求数组字段），
 * 故单独解码；键与记录身份不一致、无有效现价或时间戳非法的记录被隔离。
 */
export function decodeQuoteSnapshots(payload: unknown): QuoteData[] {
  if (payload === null || typeof payload !== 'object') return []
  const snapshots = (payload as { snapshots?: unknown }).snapshots
  if (snapshots === null || typeof snapshots !== 'object' || Array.isArray(snapshots)) return []
  const quotes: QuoteData[] = []
  for (const [key, raw] of Object.entries(snapshots)) {
    if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) continue
    const record = raw as Record<string, unknown>
    if (record.instrument_id !== key || key.length === 0) continue
    const last = record.last_price
    const timestamp = record.timestamp_ns
    if (!isFiniteNumber(last) || last <= 0) continue
    if (!isFiniteNumber(timestamp) || timestamp < 0) continue
    const fields = Object.fromEntries(NULLABLE_NUMBER_FIELDS.map((field) => {
      const value = record[field]
      return [field, isFiniteNumber(value) ? value : null]
    })) as Pick<QuoteData, typeof NULLABLE_NUMBER_FIELDS[number]>
    quotes.push({
      instrument_id: key,
      exchange: typeof record.exchange === 'string' ? record.exchange : '',
      last_price: last,
      timestamp_ns: timestamp,
      ...fields,
    })
  }
  return quotes
}

/**
 * 单次请求有界：超时或作用域结束即放弃等待并取消请求，串行队列不会被一个不响应
 * 取消的请求卡死；请求抛出同样按“本批无结果”处理。
 */
async function boundedSnapshotRequest<T>(
  request: (signal: AbortSignal) => Promise<T>, lifetime: AbortSignal,
): Promise<T | undefined> {
  if (lifetime.aborted) return undefined
  const controller = new AbortController()
  const abort = () => controller.abort()
  const cancelled = new Promise<undefined>((resolve) => {
    controller.signal.addEventListener('abort', () => resolve(undefined), { once: true })
  })
  const timer = setTimeout(abort, SNAPSHOT_REQUEST_TIMEOUT_MS)
  lifetime.addEventListener('abort', abort, { once: true })
  try {
    return await Promise.race([request(controller.signal), cancelled])
  } catch {
    return undefined
  } finally {
    clearTimeout(timer)
    lifetime.removeEventListener('abort', abort)
  }
}

type SnapshotResponse = { snapshots?: unknown; source?: string }
type PullOutcome = 'ok' | 'failed' | 'throttled'

/** 串行分批取快照并并入行情仓库；任一批失败或旁路不可用即为失败，被限速立即停手。 */
async function pullSnapshots(ids: string[], lifetime: AbortSignal): Promise<PullOutcome> {
  let outcome: PullOutcome = 'ok'
  for (let i = 0; i < ids.length; i += SNAPSHOT_MAX_BATCH) {
    if (lifetime.aborted) return 'failed'
    const batch = ids.slice(i, i + SNAPSHOT_MAX_BATCH)
    const result = await boundedSnapshotRequest((signal) => fetchWithAuth<SnapshotResponse>('/api/quotes/snapshot', {
      method: 'POST', body: JSON.stringify({ instruments: batch }), signal,
    }), lifetime)
    if (lifetime.aborted) return 'failed'
    if (result?.status === 429) return 'throttled'
    if (!result?.ok || result.data?.source === 'unavailable') {
      outcome = 'failed'
      continue
    }
    const wanted = new Set(batch)
    const store = useAppStore.getState()
    // 只并入不比仓库旧的帧：聚焦标的由引擎实时推送，不能被稍旧的快照盖回去。
    const fresh = decodeQuoteSnapshots(result.data).filter((quote) => {
      if (!wanted.has(quote.instrument_id)) return false
      const existing = store.quotes.get(quote.instrument_id)
      return !existing
        || normalizeTimestamp(quote.timestamp_ns) >= normalizeTimestamp(existing.timestamp_ns)
    })
    if (fresh.length > 0) store.mergeQuotes(fresh)
  }
  return outcome
}

export function usePoolSnapshotQuotes(
  members: PoolMember[],
  { enabled, live, fullRefresh = false }: {
    /** 是否取行情（历史日视图关闭） */
    enabled: boolean
    /** 是否处于交易时段（开启可见行刷新与整池保鲜） */
    live: boolean
    /** 每拍刷新整池而非只刷可见行（按行情列排序时开启：排名取决于全部成分） */
    fullRefresh?: boolean
  },
): {
  failed: boolean
  retry: () => void
  /** 表格上报当前渲染行的标的；稳定引用，调用不触发重渲 */
  reportVisible: (instrumentIds: string[]) => void
} {
  const [attempt, setAttempt] = useState(0)
  const [failedRun, setFailedRun] = useState<string | null>(null)
  const retry = useCallback(() => setAttempt((n) => n + 1), [])
  const idsKey = [...new Set(members.filter((m) => m.instrument_id && !m.unresolved)
    .map((m) => m.instrument_id as string))].sort().join(',')
  const runKey = `${idsKey}|${enabled}|${live}|${attempt}`

  const visible = useRef<string[]>([])
  const visibleDirty = useRef(false)
  const wake = useRef<(() => void) | null>(null)
  const settleTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)
  const wantFull = useRef(fullRefresh)

  const reportVisible = useCallback((instrumentIds: string[]) => {
    const prev = visible.current
    if (prev.length === instrumentIds.length && prev.every((id, i) => id === instrumentIds[i])) return
    visible.current = instrumentIds
    clearTimeout(settleTimer.current)
    settleTimer.current = setTimeout(() => {
      visibleDirty.current = true
      wake.current?.()
    }, VISIBLE_SETTLE_MS)
  }, [])

  useEffect(() => () => { clearTimeout(settleTimer.current) }, [])

  // 切到整池实时（点了行情列排序）立即补一拍整池，排名不等下一个保鲜周期。
  useEffect(() => {
    wantFull.current = fullRefresh
    if (!fullRefresh) return
    visibleDirty.current = true
    wake.current?.()
  }, [fullRefresh])

  useEffect(() => {
    const ids = idsKey ? idsKey.split(',') : []
    if (!enabled || ids.length === 0) return
    const controller = new AbortController()
    const { signal } = controller
    const wanted = new Set(ids)

    /** 随作用域结束立即返回的等待；`wakeable` 时可被「可见行变化」提前唤醒 */
    const sleep = (ms: number, wakeable = true) => new Promise<void>((resolve) => {
      if (signal.aborted) { resolve(); return }
      const done = () => {
        clearTimeout(timer)
        signal.removeEventListener('abort', done)
        if (wake.current === done) wake.current = null
        resolve()
      }
      const timer = setTimeout(done, ms)
      signal.addEventListener('abort', done, { once: true })
      if (wakeable) wake.current = done
    })

    void (async () => {
      let outcome = await pullSnapshots(ids, signal)
      if (signal.aborted) return
      let fullOk = outcome === 'ok'
      setFailedRun(fullOk ? null : runKey)
      // 非交易时段：一帧收盘行情足够；失败由用户点「重试」。
      if (!live) return
      let lastFullAt = Date.now()
      // 固定节拍：下一拍从上一拍**发出**时算起，请求耗时不再叠加到 3 秒间隔上
      // （整池请求含涨跌停回填，旧写法实际周期 = 3 秒 + 请求耗时）。
      let lastPullAt = Date.now()
      let ok = fullOk
      let misses = ok ? 0 : 1
      visibleDirty.current = false
      while (!signal.aborted) {
        if (outcome === 'throttled') await sleep(SNAPSHOT_THROTTLED_PAUSE_MS, false)
        else if (!ok) await sleep(SNAPSHOT_RETRY_MS)
        else if (!visibleDirty.current) await sleep(Math.max(0, VISIBLE_REFRESH_MS - (Date.now() - lastPullAt)))
        if (signal.aborted) return
        outcome = 'ok'
        visibleDirty.current = false
        // 窗口不可见（最小化 / 切到别的标签）时不取数，回到前台后下一拍恢复。
        if (typeof document !== 'undefined' && document.visibilityState === 'hidden') {
          ok = true
          continue
        }
        const dueFull = !fullOk || wantFull.current || Date.now() - lastFullAt >= FULL_REFRESH_MS
        const target = dueFull ? ids : visible.current.filter((id) => wanted.has(id))
        if (target.length === 0) {
          ok = true
          continue
        }
        lastPullAt = Date.now()
        outcome = await pullSnapshots(target, signal)
        if (signal.aborted) return
        ok = outcome === 'ok'
        if (dueFull) {
          fullOk = ok
          if (ok) lastFullAt = Date.now()
        }
        misses = ok ? 0 : misses + 1
        // 单次可见行刷新失败不闪提示：整池失败或连续两拍失败才提示。
        setFailedRun(!fullOk || misses >= 2 ? runKey : null)
      }
    })()
    return () => { controller.abort() }
  }, [idsKey, enabled, live, runKey])

  return { failed: failedRun === runKey, retry, reportVisible }
}
