/**
 * P3-1: 批量 cancel 可靠封装。
 * 优先 POST /api/backtest/batch_control（经 BacktestDataService）；失败时降级并发单任务并汇总。
 * P0-04 (2026-11-03): pause/resume 随 qlib 回测泳道退役移除（NT 无断点机制，
 * 后端 batch_control action 已收窄为 cancel）。
 */
import { BacktestDataService } from './backtestDataService'

export type BatchControlAction = 'cancel'

export interface BatchControlFailedItem {
  job_id: string
  status?: number
  detail?: string
}

export interface BatchControlResult {
  action: BatchControlAction
  ok: string[]
  failed: BatchControlFailedItem[]
  /** 是否走了批量端点（false = 前端并发降级） */
  usedBatchEndpoint: boolean
}

export interface BatchControlProgress {
  done: number
  total: number
  lastJobId?: string
}

const CONCURRENCY = 4

async function runWithConcurrency<T>(
  items: T[],
  limit: number,
  worker: (item: T, index: number) => Promise<void>,
): Promise<void> {
  let cursor = 0
  async function next(): Promise<void> {
    const i = cursor++
    if (i >= items.length) return
    await worker(items[i], i)
    await next()
  }
  const runners = Array.from({ length: Math.min(limit, items.length) }, () => next())
  await Promise.all(runners)
}

async function fallbackSingleCalls(
  action: BatchControlAction,
  jobIds: string[],
  onProgress?: (p: BatchControlProgress) => void,
): Promise<BatchControlResult> {
  const ok: string[] = []
  const failed: BatchControlFailedItem[] = []
  let done = 0
  const total = jobIds.length

  await runWithConcurrency(jobIds, CONCURRENCY, async (id) => {
    let status: number | undefined
    try {
      // I1-020: cancel 失败带状态码（403 权限/409 状态冲突可分流提示）
      const r = await BacktestDataService.cancelJob(id)
      const success = r.ok
      status = r.status
      if (success) ok.push(id)
      else failed.push({ job_id: id, status, detail: 'request_failed' })
    } catch (e) {
      failed.push({ job_id: id, detail: e instanceof Error ? e.message : String(e) })
    }
    done += 1
    onProgress?.({ done, total, lastJobId: id })
  })

  return { action, ok, failed, usedBatchEndpoint: false }
}

export async function batchJobControl(
  action: BatchControlAction,
  jobIds: string[],
  onProgress?: (p: BatchControlProgress) => void,
): Promise<BatchControlResult> {
  const ids = [...new Set(jobIds.filter(Boolean))]
  if (ids.length === 0) {
    return { action, ok: [], failed: [], usedBatchEndpoint: true }
  }

  const res = await BacktestDataService.batchControl(action, ids)
  if (res.ok && res.data) {
    onProgress?.({ done: ids.length, total: ids.length })
    return {
      action: res.data.action ?? action,
      ok: res.data.ok ?? [],
      failed: res.data.failed ?? [],
      usedBatchEndpoint: true,
    }
  }

  return fallbackSingleCalls(action, ids, onProgress)
}
