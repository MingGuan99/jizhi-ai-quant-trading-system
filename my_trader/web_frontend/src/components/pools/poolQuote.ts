/**
 * poolQuote.ts —— 行情派生（纯函数；不发请求、不订阅、不做格式化）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §3.1 / §7.1。
 *
 * 红线：
 *  - 格式化一律复用 `@/lib/format` 的 `fmt` / `fmtPct` / `decimalsFromTickSize`
 *    —— 本模块只返回 number，不写 toFixed（SPEC §0-R1 同语义双实现红线）。
 *  - 涨跌幅算法**收敛到 `@/lib/quoteMath` 的 `pctChange` 单一权威**（本仓唯一实现）。
 *    历史同语义副本（本文件旧实现 / `PoolsView.tsx` 的筛选与 CSV 导出 /
 *    `Watchlist.tsx:129`）已全部收编。旧表述「与 `Watchlist.tsx:129` 逐字对齐」**失实**：
 *    对方无法派生时返回 `0`（且 `last_price` 缺失会产出 `-100%` 畸形值），
 *    `pctChange` 则返回 `null`。差异与迁移详见 `lib/quoteMath.ts` docstring 与 SPEC §10-P1-2。
 *  - `timestamp_ns` 量纲不固定（ns/μs/ms/s 四档），必须经 `normalizeTimestamp` 归一
 *    后再与 `nowMs` 比较，否则 μs 会被误判为 ns、差 1000 倍（SPEC §0-R4）。
 */

import { normalizeTimestamp } from '@/lib/format'
import { pctChange } from '@/lib/quoteMath'
import type { QuoteData } from '@/types'
import type { PoolMember } from './poolTypes'

export interface PoolQuoteCell {
  last: number | null
  /** 百分数，2.35 表示 +2.35%；null = 无法派生（无 pre_close / pre_close<=0 / 无 last） */
  pctChg: number | null
  open: number | null
  /** 交易时段内 >QUOTE_STALE_MS 无 tick */
  stale: boolean
  /** 无 QuoteData（未订阅 / WS 离线 / 未解析标的） */
  offline: boolean
}

export const QUOTE_STALE_MS = 30_000

/**
 * 从 QuoteData 派生表格单元格所需的全部字段。
 *
 * @param q     行情快照；undefined = 离线/未订阅
 * @param opts  inSession: 是否处于交易时段（决定 stale 是否启用）；
 *              nowMs:     调用方当前毫秒时间（测试注入，避免 Date.now() 副作用）
 */
export function deriveQuoteCell(
  q: QuoteData | undefined,
  opts: { inSession: boolean; nowMs: number },
): PoolQuoteCell {
  if (!q) {
    return { last: null, pctChg: null, open: null, stale: false, offline: true }
  }
  const last = q.last_price ?? null
  const pc = q.pre_close ?? null
  const pctChg = pctChange(last, pc)
  const open = q.open ?? null
  const tickMs = normalizeTimestamp(q.timestamp_ns)
  const stale = opts.inSession && tickMs > 0 && opts.nowMs - tickMs > QUOTE_STALE_MS
  return { last, pctChg, open, stale, offline: false }
}

/** 排序快照单行：只保留可排的行情派生字段（不含 stale/offline —— 与排序无关） */
export interface PoolQuoteSnapshot {
  last: number | null
  /** 百分数，2.35 表示 +2.35%；null = 无法派生 */
  pctChg: number | null
  open: number | null
}

/**
 * 对整份成分表取一次行情派生快照（SPEC §4.1「排序取快照，防行在鼠标下跳动」）。
 *
 * 由 `PoolsView` 在**用户点击表头排序**的时刻调用一次，把 `last` / `pctChg` / `open`
 * 固化下来；其后排序始终用快照值，直到用户点「重排」重新取。这样行情刷数不会
 * 让列表在用户眼皮底下跳行。
 *
 * 派生复用唯一权威 `deriveQuoteCell`（→ `pctChange`），本函数只做聚合、不另立算式。
 *
 * @param members 当前成分表
 * @param quotes  store 行情 Map（`instrument_id` → QuoteData）
 * @param opts    inSession / nowMs 透传给 `deriveQuoteCell`（nowMs 由调用方注入，避免渲染期取钟）
 */
export function snapshotQuotes(
  members: PoolMember[],
  quotes: Map<string, QuoteData>,
  opts: { inSession: boolean; nowMs: number },
): Map<string, PoolQuoteSnapshot> {
  const out = new Map<string, PoolQuoteSnapshot>()
  for (const m of members) {
    const cell = deriveQuoteCell(m.instrument_id ? quotes.get(m.instrument_id) : undefined, opts)
    out.set(m.code, { last: cell.last, pctChg: cell.pctChg, open: cell.open })
  }
  return out
}
