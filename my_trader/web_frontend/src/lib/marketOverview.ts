/**
 * marketOverview.ts —— 市场概览派生（纯函数；不格式化、不发请求、不订阅）
 *
 * 唯一权威：涨跌家数与三类榜单（涨幅 / 跌幅 / 成交额）在此计算一次，
 * 供「市场概览」独立页（`components/views/MarketOverviewView.tsx`）消费。
 * 2026-12-09 用户裁决：市场概览从首页仪表盘移出为单独页面，首页只保留权益曲线等
 * 账户侧信息 —— 本模块随之从 `views/DashboardView.tsx` 内联 useMemo 下沉，
 * 避免首页与独立页各留一份同语义实现。
 *
 * 口径（与原仪表盘实现一致，迁移不改变语义）：
 *   - `total`：行情快照条数（含昨收缺失者）；
 *   - `valid`：能派生涨跌幅的条数（`pre_close` 有效且 `pctChange` 非 null）；
 *   - 涨 / 跌按最新价与昨收严格比较，平盘 = `valid - up - down`；
 *   - 昨收无效者既不进涨跌家数，也不进榜单（不伪造 0%）。
 *
 * 格式化纪律：本模块只返回 number，展示一律复用 `@/lib/format` 的 `fmtPct` / `fmtAmt`。
 */

import type { QuoteData } from '@/types'
import { getInstrumentName } from '@/lib/format'
import { pctChange } from '@/lib/quoteMath'

export interface MarketMover {
  id: string
  name: string
  last: number
  preClose: number
  change: number
  /** 百分数（`+2.35` 表示 +2.35%），已由 `pctChange` 判定可派生 */
  changePct: number
  volume: number
  turnover: number
}

export interface MarketOverview {
  /** 行情快照总条数（含昨收无效者） */
  total: number
  /** 能派生涨跌幅的条数（榜单与涨跌家数的分母） */
  valid: number
  upCount: number
  downCount: number
  flatCount: number
  topGainers: MarketMover[]
  topLosers: MarketMover[]
  topTurnover: MarketMover[]
}

/** 榜单默认长度：独立页一屏可读，且不因全市场 5000+ 标的做全量渲染。 */
export const MARKET_OVERVIEW_TOP_N = 10

/**
 * 维护「按 score 降序」的 Top-N 列表：单趟插入 O(N)，避免为三个榜单各做一次全量排序。
 * 同分保持先到先得（`findIndex` 只找严格更小的），列表顺序稳定可复现。
 */
function insertTop(
  list: MarketMover[],
  item: MarketMover,
  score: (mover: MarketMover) => number,
  limit: number,
): void {
  const itemScore = score(item)
  const idx = list.findIndex((existing) => score(existing) < itemScore)
  if (idx === -1) {
    if (list.length < limit) list.push(item)
    return
  }
  list.splice(idx, 0, item)
  if (list.length > limit) list.pop()
}

export function buildMarketOverview(
  quotes: Iterable<QuoteData>,
  topN: number = MARKET_OVERVIEW_TOP_N,
): MarketOverview {
  const limit = Number.isFinite(topN) && topN > 0 ? Math.floor(topN) : MARKET_OVERVIEW_TOP_N
  const topGainers: MarketMover[] = []
  const topLosers: MarketMover[] = []
  const topTurnover: MarketMover[] = []

  let total = 0
  let valid = 0
  let upCount = 0
  let downCount = 0

  for (const q of quotes) {
    total++
    if (q.pre_close == null || q.last_price == null) continue
    // pctChange 已拦截非有限值与 pre_close <= 0（无法派生时返回 null，不伪造 0）
    const changePct = pctChange(q.last_price, q.pre_close)
    if (changePct == null) continue

    const last = q.last_price
    const preClose = q.pre_close
    valid++
    if (last > preClose) upCount++
    else if (last < preClose) downCount++

    const mover: MarketMover = {
      id: q.instrument_id,
      name: getInstrumentName(q.instrument_id, q.name ?? null),
      last,
      preClose,
      change: last - preClose,
      changePct,
      volume: q.volume ?? 0,
      turnover: q.turnover ?? 0,
    }
    insertTop(topGainers, mover, (m) => m.changePct, limit)
    insertTop(topLosers, mover, (m) => -m.changePct, limit)
    insertTop(topTurnover, mover, (m) => (Number.isFinite(m.turnover) ? m.turnover : -Infinity), limit)
  }

  return {
    total,
    valid,
    upCount,
    downCount,
    flatCount: valid - upCount - downCount,
    topGainers,
    topLosers,
    topTurnover,
  }
}
