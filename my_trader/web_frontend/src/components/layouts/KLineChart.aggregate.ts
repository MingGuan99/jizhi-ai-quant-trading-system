// Pure aggregation utilities and module-level state shared between
// `KLineChart.tsx` and its tests. Extracted so the component file holds
// only React components (满足 react-refresh/only-export-components).
import { type KLineData } from 'klinecharts'
import { cstDateKey, cstDayStartMs } from '@/lib/format'
import { devNoop } from '@/lib/utils'

export const MAX_BUCKETS = 480
export const MAX_TRACKED = 64

export interface Bucket {
  // 单位：秒。沿用既有 pure 函数 / 测试约定，传给 klinecharts 时再 ×1000。
  ts: number
  open: number
  high: number
  low: number
  close: number
  volume: number
  cumulVolBase: number
}

export const oneMinuteMap = new Map<string, Bucket[]>()
export const cumulVolStateMap = new Map<string, { lastVol: number }>()

export function bucketSec(tsMs: number, minutes: number): number {
  return Math.floor(tsMs / (minutes * 60_000)) * minutes * 60
}

// K2-004：dateKey 按分钟桶缓存——同一分钟内桶的 CST 日期恒定，
// 日线聚合每 tick 重扫 ≤480 桶时避免逐桶 formatToParts。跨日自然换 key，超上限清空重建。
const _dateKeyCache = new Map<number, string>()
const DATE_KEY_CACHE_LIMIT = 4096

export function dateKey(exchTsMs: number): string {
  if (!Number.isFinite(exchTsMs)) return ''
  const bucket = Math.floor(exchTsMs / 60_000) * 60_000
  const hit = _dateKeyCache.get(bucket)
  if (hit !== undefined) return hit
  const key = cstDateKey(exchTsMs)
  if (_dateKeyCache.size >= DATE_KEY_CACHE_LIMIT) _dateKeyCache.clear()
  _dateKeyCache.set(bucket, key)
  return key
}

export function aggregate1m(instId: string, px: number, cumulVol: number, exchTsMs: number): Bucket | null {
  if (!Number.isFinite(px) || px <= 0) {
    devNoop('aggregate1m:invalidPrice', { instId, px })
    return null
  }
  if (!Number.isFinite(cumulVol) || cumulVol < 0) {
    devNoop('aggregate1m:invalidCumulVol', { instId, cumulVol })
    cumulVol = 0
  }
  let arr = oneMinuteMap.get(instId)
  if (!arr) {
    arr = []
    oneMinuteMap.set(instId, arr)
    if (oneMinuteMap.size > MAX_TRACKED) {
      const oldest = oneMinuteMap.keys().next().value as string
      if (oldest !== instId) {
        oneMinuteMap.delete(oldest)
        cumulVolStateMap.delete(oldest)
      }
    }
  }
  const bts = bucketSec(exchTsMs, 1)
  const last = arr[arr.length - 1]
  if (last && bts < last.ts) {
    devNoop('aggregate1m:clockBackward', { instId, bts, lastTs: last.ts })
    return null
  }

  const cs = cumulVolStateMap.get(instId)
  if (!last || last.ts !== bts) {
    arr.push({ ts: bts, open: px, high: px, low: px, close: px, volume: 0, cumulVolBase: cumulVol })
    if (arr.length > MAX_BUCKETS) arr.shift()
  } else {
    last.high = Math.max(last.high, px)
    last.low = Math.min(last.low, px)
    last.close = px
    last.volume = Math.max(0, cumulVol - last.cumulVolBase)
  }
  const curr = arr[arr.length - 1]
  if (cs && cumulVol < cs.lastVol && curr) {
    devNoop('aggregate1m:cumulVolRegress', { instId, cumulVol, prev: cs.lastVol })
    curr.cumulVolBase = cumulVol
    curr.volume = 0
  }
  cumulVolStateMap.set(instId, { lastVol: cumulVol })
  return curr
}

export type ChartBar = { time: number; open: number; high: number; low: number; close: number; volume?: number; synthetic?: boolean }
export type ChartBars = ChartBar[]

// DQ-XTC-053 (2026-08-19): 主图合成数据判定 —— REST 历史柱与 WS 实时柱
// 统一走本 helper，供 KLineChart 顶部数据质量横幅消费。
export function anySynthetic(bars: ChartBars): boolean {
  return bars.some(b => b.synthetic === true)
}

// Round 6: 校验服务端 WS 'kline' 频道推来的 bar payload. 与 Round 5 在 ``aggregate1m``
// 加 devNoop 同型, 给对偶的服务端推送路径补对应观测. 返回 false 时调用方应跳过
// 此 bar (不写 pendingBarRef, 不喂 klinecharts) 以防 NaN candle 渲染异常.
export function _validateServerKlineBar(bar: { t: number; o: number; h: number; l: number; c: number; v?: number; instrument_id?: string }): boolean {
  if (!Number.isFinite(bar.t) || bar.t <= 0) {
    devNoop('kline-bar-bus:invalidTimestamp', { instId: bar.instrument_id, t: bar.t })
    return false
  }
  if (!Number.isFinite(bar.o) || !Number.isFinite(bar.h) || !Number.isFinite(bar.l) || !Number.isFinite(bar.c)) {
    devNoop('kline-bar-bus:invalidOhlc', { instId: bar.instrument_id, o: bar.o, h: bar.h, l: bar.l, c: bar.c })
    return false
  }
  // Round 24: 与 aggregate1m (Round 5) + restore_from_records (Round 7) + xtdata_history (Round 10)
  // 同型, 拒掉非正价 bar — 序列化丢精度 / quote_update 真实 0 / 字节损坏会让 klinecharts 画到 y=0 比例尺压扁整图.
  if (bar.o <= 0 || bar.h <= 0 || bar.l <= 0 || bar.c <= 0) {
    devNoop('kline-bar-bus:nonPositivePrice', { instId: bar.instrument_id, o: bar.o, h: bar.h, l: bar.l, c: bar.c })
    return false
  }
  if (bar.v != null && (!Number.isFinite(bar.v) || bar.v < 0)) {
    devNoop('kline-bar-bus:invalidVolume', { instId: bar.instrument_id, v: bar.v })
    return false
  }
  return true
}

export function aggregateToPeriod(arr: Bucket[], minutes: number): ChartBars {
  if (minutes === 1) {
    return arr.map((b) => ({ time: b.ts, open: b.open, high: b.high, low: b.low, close: b.close, volume: b.volume }))
  }
  const out: ChartBars = []
  let cur: ChartBar | null = null
  let curBts = -1
  for (const b of arr) {
    const bts = bucketSec(b.ts * 1000, minutes)
    if (bts !== curBts) {
      if (cur) out.push(cur)
      cur = { time: bts, open: b.open, high: b.high, low: b.low, close: b.close, volume: b.volume }
      curBts = bts
    } else if (cur) {
      cur.high = Math.max(cur.high, b.high)
      cur.low = Math.min(cur.low, b.low)
      cur.close = b.close
      cur.volume = (cur.volume ?? 0) + (b.volume ?? 0)
    }
  }
  if (cur) out.push(cur)
  return out
}

export function aggregateToDay(arr: Bucket[]): ChartBars {
  const dayBuckets = new Map<string, ChartBar>()
  for (const b of arr) {
    const dk = dateKey(b.ts * 1000)
    const existing = dayBuckets.get(dk)
    if (!existing) {
      // K2-001：当日柱 time 归一为 CST 当日 0 点（而非首根 1m 桶 ts），
      // 与 REST（归一后）/ WS 1d 柱口径一致，避免同交易日重复柱 / 服务端柱被丢弃。
      dayBuckets.set(dk, { time: cstDayStartMs(b.ts * 1000) / 1000, open: b.open, high: b.high, low: b.low, close: b.close, volume: b.volume })
    } else {
      existing.high = Math.max(existing.high, b.high)
      existing.low = Math.min(existing.low, b.low)
      existing.close = b.close
      existing.volume = (existing.volume ?? 0) + (b.volume ?? 0)
    }
  }
  return Array.from(dayBuckets.values())
}

/**
 * K2-001：把 1d 柱的 time 统一归一为 CST 当日 0 点（幂等）。
 * 后端 REST 历史 1d 柱 t = UTC 0 点（CST 08:00），归一后与 WS/本地兜底口径一致。
 * 非 1d 周期请勿调用（分钟线 time 语义是桶起点）。
 */
export function normalizeDayBarTimes(bars: ChartBars): ChartBars {
  let changed = false
  const out = bars.map((b) => {
    const t = cstDayStartMs(b.time * 1000) / 1000
    if (t !== b.time) {
      changed = true
      return { ...b, time: t }
    }
    return b
  })
  return changed ? out : bars
}

/**
 * K2-001 配套：live 桶合并的 pure 化（原 KLineChart buildBars 内联逻辑）。
 * 仅追加 ts 严格晚于历史最后一根的柱；同 ts 由 klinecharts update 语义完成覆盖。
 */
export function mergeLiveTail(hist: ChartBars, live: ChartBars): ChartBars {
  if (live.length === 0) return hist
  if (hist.length === 0) return live
  const lastT = hist[hist.length - 1].time
  const tail = live.filter((d) => d.time > lastT)
  return tail.length > 0 ? [...hist, ...tail] : hist
}

export function toKLineData(bars: ChartBars): KLineData[] {
  return bars.map((b) => ({
    timestamp: b.time * 1000,
    open: b.open,
    high: b.high,
    low: b.low,
    close: b.close,
    volume: b.volume ?? 0,
  }))
}

export function _resetKLineMaps(): void {
  oneMinuteMap.clear()
  cumulVolStateMap.clear()
}
