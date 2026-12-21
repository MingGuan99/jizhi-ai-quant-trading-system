import { fetchWithAuth } from '@/lib/auth'
import type { UniverseConfig } from './types'

/**
 * V2.12 Universe 标的池 API 封装（对齐 web_monitor/routers/extras.py 实测端点）：
 * - GET  /api/backtest/universes/predefined|industries|concepts
 * - POST /api/backtest/universes/preview  Body: {type, value, max_size?, n?}
 */

/** 预览请求 n 上限（后端校验 n ∈ [1, 100]，默认 20） */
export const UNIVERSE_PREVIEW_N = 10

/** 预览响应（python/universes.py preview_universe 实测结构） */
export interface UniversePreviewResult {
  /** 前 n 只标的 */
  symbols: string[]
  /** 标的池总数 */
  total: number
  /** true=stub 占位数据（xtquant/东财/同花顺均不可用），结果不可用于生产评估 */
  is_mock?: boolean
  /** 数据来源：xtquant / eastmoney / tonghuashun / stub */
  source?: string
  /** 预览失败时的错误信息（如 unknown predefined universe） */
  error?: string
  /** stub 兜底时的提示文案 */
  note?: string
}

export interface PredefinedUniverseInfo {
  id: string
  name?: string
  count?: number
  is_mock?: boolean
  [k: string]: unknown
}

export interface SectorInfo {
  name: string
  is_mock?: boolean
  source?: string
  [k: string]: unknown
}

/**
 * 把草稿中的 universe 值转换为后端 wire 格式。
 *
 * 实测契约（python/universes.py resolve_universe）：custom 类型的 value 必须是
 * ``{"symbols": [...]}`` dict，而 BacktestDraft.universe.value 按已定稿 types.ts
 * 存逗号分隔字符串。preview 与提交 run 时都需先经此转换
 * （提交链路：useBacktestSubmissions.buildBacktestRequestBody，与 previewUniverse 共用）。
 */
export function buildUniverseWireValue(
  universe: UniverseConfig,
): string | { symbols: string[] } {
  if (universe.type !== 'custom') return universe.value.trim()
  const symbols = universe.value
    .split(/[,，\s]+/)
    .map((s) => s.trim())
    .filter(Boolean)
  return { symbols }
}

/** 预览标的池：返回前 UNIVERSE_PREVIEW_N 只 + 总数。请求失败/后端 error 均抛 Error。 */
export async function previewUniverse(universe: UniverseConfig): Promise<UniversePreviewResult> {
  const { data, ok, status } = await fetchWithAuth<UniversePreviewResult>(
    '/api/backtest/universes/preview',
    {
      method: 'POST',
      body: JSON.stringify({
        type: universe.type,
        value: buildUniverseWireValue(universe),
        max_size: universe.max_size,
        n: UNIVERSE_PREVIEW_N,
      }),
    },
  )
  if (!ok) {
    const detail = (data as { detail?: string } | null)?.detail
    throw new Error(detail ?? `预览失败 (HTTP ${status})`)
  }
  const result = data ?? { symbols: [], total: 0 }
  if (result.error) throw new Error(result.error)
  return result
}

/** 预定义指数成分列表（HS300/ZZ500/CYB50/KCB50/CB_ALL/ETF_ALL/A_STOCK_ALL） */
export async function listPredefinedUniverses(): Promise<PredefinedUniverseInfo[]> {
  const { data, ok } = await fetchWithAuth<{ universes?: PredefinedUniverseInfo[]; error?: string }>(
    '/api/backtest/universes/predefined',
  )
  // I1-014: 非 2xx 抛出（与 previewUniverse 口径一致），面板显错误而非空列表
  if (!ok) throw new Error(data?.error ?? '加载预定义指数列表失败')
  return data?.universes ?? []
}

/** 行业列表（申万一级） */
export async function listIndustries(): Promise<SectorInfo[]> {
  const { data, ok } = await fetchWithAuth<{ industries?: SectorInfo[]; error?: string }>(
    '/api/backtest/universes/industries',
  )
  if (!ok) throw new Error(data?.error ?? '加载行业列表失败')
  return data?.industries ?? []
}

/** 概念列表（东财/同花顺/stub 兜底） */
export async function listConcepts(): Promise<SectorInfo[]> {
  const { data, ok } = await fetchWithAuth<{ concepts?: SectorInfo[]; error?: string }>(
    '/api/backtest/universes/concepts',
  )
  if (!ok) throw new Error(data?.error ?? '加载概念列表失败')
  return data?.concepts ?? []
}
