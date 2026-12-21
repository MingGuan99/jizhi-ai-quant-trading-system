import type { BacktestDraft, BacktestJob, UniverseConfig } from './types'

/**
 * ISS-006 修复 (2026-07-23): 克隆任务 → 草稿的结构化全字段映射。
 *
 * 修复前 handleCloneJob 仅复制 strategy_id/symbol/起止/资金/parameters 6 字段，
 * venue_config(7 子字段)/data_type/data_source/universe/strategies 全部丢失，
 * 克隆出的草稿与原任务配置不一致，"克隆复现"名不副实。
 *
 * 设计：以 BacktestDraft 字段全集为契约，从 job 同名/映射属性拾取，
 * 缺失或非法字段回退 current 现值（不污染草稿）。
 *
 * 不可恢复字段（后端 job 记录未持久化，types.ts BacktestJob 无此字段）：
 * sizing_method/sizing_params/extra_venues/conditional_orders —— 保持 current
 * 现值。fill_price_mode/adjust_mode/data_period/exec_algorithms 后端 job dict
 * 实际持久化（I1-021 已补类型），克隆时一并还原。
 */

const VALID_DATA_TYPES: ReadonlySet<string> = new Set(['bar', 'tick', 'orderbook_deltas'])
const VALID_UNIVERSE_TYPES: ReadonlySet<string> = new Set([
  'predefined', 'industry', 'concept', 'custom',
])

function asString(v: unknown): string | undefined {
  return typeof v === 'string' && v.length > 0 ? v : undefined
}

function asFiniteNumber(v: unknown): number | undefined {
  return typeof v === 'number' && Number.isFinite(v) ? v : undefined
}

/** universe.value 线上形态：string（非 custom）或 {symbols: string[]}（custom），还原为 UI 逗号分隔文本 */
function restoreUniverseValue(v: unknown): string | undefined {
  const s = asString(v)
  if (s) return s
  if (v && typeof v === 'object' && !Array.isArray(v)) {
    const symbols = (v as Record<string, unknown>).symbols
    if (Array.isArray(symbols)) {
      const list = symbols.filter((x): x is string => typeof x === 'string' && x.length > 0)
      if (list.length > 0) return list.join(',')
    }
  }
  return undefined
}

function restoreUniverse(u: unknown): UniverseConfig | undefined {
  if (!u || typeof u !== 'object' || Array.isArray(u)) return undefined
  const rec = u as Record<string, unknown>
  const type = asString(rec.type)
  const value = restoreUniverseValue(rec.value)
  if (!type || !VALID_UNIVERSE_TYPES.has(type) || !value) return undefined
  const maxSize = asFiniteNumber(rec.max_size)
  return {
    type: type as UniverseConfig['type'],
    value,
    ...(maxSize != null ? { max_size: maxSize } : {}),
  }
}

function restoreStrategies(
  list: unknown,
): Array<{ strategy_id: string; parameters: string }> | undefined {
  if (!Array.isArray(list) || list.length === 0) return undefined
  const mapped = list
    .map((item) => {
      if (!item || typeof item !== 'object' || Array.isArray(item)) return null
      const rec = item as Record<string, unknown>
      const sid = asString(rec.strategy_id)
      if (!sid) return null
      const p = rec.parameters
      return {
        strategy_id: sid,
        parameters: typeof p === 'string' ? p : JSON.stringify(p ?? {}),
      }
    })
    .filter((s): s is { strategy_id: string; parameters: string } => s !== null)
  return mapped.length > 0 ? mapped : undefined
}

/**
 * 由 job 构建克隆草稿：job 携带的配置字段全覆盖，缺失/非法字段回退 current 现值。
 */
export function buildDraftFromJob(job: BacktestJob, current: BacktestDraft): BacktestDraft {
  const vc: Record<string, unknown> =
    job.venue_config && typeof job.venue_config === 'object' ? job.venue_config : {}

  const next: BacktestDraft = {
    ...current,
    strategy_id: job.strategy_id,
    symbol: job.symbol,
    start_date: job.start_date,
    end_date: job.end_date,
    // I1-017: 骨架/畸形 job（WS upsert 骨架 initial_capital:0、字段缺失的旧记录）
    // 直取原值会克隆出 0/NaN 资金；与 venue 7 子字段同走 asFiniteNumber 守卫
    initial_capital: asFiniteNumber(job.initial_capital) ?? current.initial_capital,
    parameters:
      typeof job.parameters === 'string'
        ? job.parameters
        : JSON.stringify(job.parameters ?? {}),
    // venue_config 7 子字段（与 buildVenueConfig 打包口径互逆）
    oms_type: asString(vc.oms_type) ?? current.oms_type,
    account_type: asString(vc.account_type) ?? current.account_type,
    book_type: asString(vc.book_type) ?? current.book_type,
    currency: asString(vc.base_currency) ?? current.currency,
    commission_rate: asFiniteNumber(vc.commission_rate) ?? current.commission_rate,
    slippage: asFiniteNumber(vc.slippage) ?? current.slippage,
    stamp_tax: asFiniteNumber(vc.stamp_tax) ?? current.stamp_tax,
  }

  if (job.data_type && VALID_DATA_TYPES.has(job.data_type)) {
    next.data_type = job.data_type as BacktestDraft['data_type']
  }
  const dataSource = asString(job.data_source)
  if (dataSource) next.data_source = dataSource

  const universe = restoreUniverse(job.universe)
  if (universe) {
    next.instrument_mode = 'universe'
    next.universe = universe
  }

  const strategies = restoreStrategies(job.strategies)
  if (strategies) next.strategies = strategies

  // I1-021: 后端 job dict 持久化的高级字段一并还原（旧实现静默丢失，
  // 克隆出的 job 以默认 fill/复权/周期运行，「克隆复现」名不副实）
  const fillPriceMode = asString(job.fill_price_mode)
  if (fillPriceMode === 'close' || fillPriceMode === 'next_open') {
    next.fill_price_mode = fillPriceMode
  }
  const adjustMode = asString(job.adjust_mode)
  if (adjustMode === 'none' || adjustMode === 'front' || adjustMode === 'back') {
    next.adjust_mode = adjustMode
  }
  const dataPeriod = asString(job.data_period)
  if (dataPeriod) {
    next.data_period = dataPeriod as BacktestDraft['data_period']
  }
  if (Array.isArray(job.exec_algorithms) && job.exec_algorithms.length > 0) {
    next.exec_algorithms = job.exec_algorithms.filter((x): x is string => typeof x === 'string')
  }

  return next
}
