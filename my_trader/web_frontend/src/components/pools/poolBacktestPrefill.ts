import type { UniverseConfig } from '@/components/backtest/shared/types'
import { POOL_BACKTEST_PREFILL_KEY } from './poolTypes'
import { inferExchangeSuffix } from '@/lib/exchangeSuffix'

export interface PoolBacktestPrefill {
  codes: string[]
  date?: string
  poolId?: string
}

type PrefillStorage = Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>

/** 模块级缓存：StrictMode 二次挂载仍能读到已消费的预填，且不会再次打开脏向导。 */
let _consumed: PoolBacktestPrefill | null | undefined

export function resetPoolBacktestPrefillForTests(): void {
  _consumed = undefined
}

/** 6 位裸码 → 回测 custom universe 用的 venue 形；已带后缀则原样保留。
 *
 * 后缀权威 = `@/lib/exchangeSuffix`（镜像后端 code_resolver，920 段优先于 9XX→SH）。
 * 无歧义段 fail-close 返回 null（旧实现兜底成 .SZ，会把沪市代码路由到深市）。
 * 回测宇宙面额外接受深 B 股（`acceptSzBShare`），对齐后端 `200 → .SZ`；
 * 自选面口径见 `SuffixPolicy`。
 *
 * 已带 `.SH/.SZ/.BJ` 后缀的输入**原样透传**（不按代码段复核）—— 与后端
 * `pools_ui.normalize_code` 同口径，钉子固定在测试中（差异 O-3）；
 * 其余后缀（如 `.XSHE`/`.XSHG`）剥离后按代码段重新推断（回测宇宙只吃三市场后缀）。
 */
export function toBacktestSymbol(raw: string): string | null {
  const text = String(raw || '').trim().toUpperCase()
  if (!text) return null
  if (/^\d{6}\.(SH|SZ|BJ)$/.test(text)) return text
  const bare = text.split('.')[0] ?? ''
  if (!/^\d{6}$/.test(bare)) return null
  const suffix = inferExchangeSuffix(bare, { acceptSzBShare: true })
  return suffix ? `${bare}.${suffix}` : null
}

export function parsePoolBacktestPrefill(raw: string | null | undefined): PoolBacktestPrefill | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw) as { codes?: unknown; date?: unknown; poolId?: unknown }
    const codes = Array.isArray(parsed.codes)
      ? parsed.codes.filter((c): c is string => typeof c === 'string' && c.trim().length > 0)
      : []
    if (!codes.length) return null
    return {
      codes,
      date: typeof parsed.date === 'string' ? parsed.date : undefined,
      poolId: typeof parsed.poolId === 'string' ? parsed.poolId : undefined,
    }
  } catch {
    return null
  }
}

export function writePoolBacktestPrefill(
  payload: PoolBacktestPrefill,
  storage: Pick<Storage, 'setItem'> = sessionStorage,
): void {
  _consumed = undefined
  storage.setItem(POOL_BACKTEST_PREFILL_KEY, JSON.stringify(payload))
}

export function consumePoolBacktestPrefill(
  storage: PrefillStorage = sessionStorage,
): PoolBacktestPrefill | null {
  if (_consumed !== undefined) return _consumed
  const parsed = parsePoolBacktestPrefill(storage.getItem(POOL_BACKTEST_PREFILL_KEY))
  try {
    storage.removeItem(POOL_BACKTEST_PREFILL_KEY)
  } catch {
    /* sessionStorage 不可用时仍返回解析结果 */
  }
  _consumed = parsed
  return parsed
}

/** 预填名单 → 回测标的，并把无法判定交易所的代码**显式回报**（不静默丢弃）。
 *
 * 独立审计 2026-09-16 (B-2)：fail-close 会丢码，旧接口只返回可用清单，
 * 被丢的代码无任何信号（用户只能从两次 toast 的数字差间接察觉）。
 */
export function prefillUniverseSelection(prefill: PoolBacktestPrefill): {
  symbols: string[]
  dropped: string[]
} {
  const symbols: string[] = []
  const dropped: string[] = []
  const seen = new Set<string>()
  const seenDropped = new Set<string>()
  for (const raw of prefill.codes) {
    const symbol = toBacktestSymbol(raw)
    if (!symbol) {
      // 去重后再计（独立审计 S-3）：同一坏码重复出现只报一次，避免 toast 计数虚高
      const key = String(raw)
      if (!seenDropped.has(key)) {
        seenDropped.add(key)
        dropped.push(key)
      }
      continue
    }
    if (seen.has(symbol)) continue
    seen.add(symbol)
    symbols.push(symbol)
  }
  return { symbols, dropped }
}

/** 可用标的清单（等价于 `prefillUniverseSelection(...).symbols`）。 */
export function prefillUniverseSymbols(prefill: PoolBacktestPrefill): string[] {
  return prefillUniverseSelection(prefill).symbols
}

export function applyPrefillToDraft<T extends {
  symbol?: string
  universe?: UniverseConfig
}>(draft: T, prefill: PoolBacktestPrefill): T {
  const symbols = prefillUniverseSymbols(prefill)
  if (!symbols.length) return draft
  return {
    ...draft,
    symbol: symbols[0] ?? draft.symbol,
    universe: {
      type: 'custom',
      value: symbols.join(','),
      max_size: Math.min(500, Math.max(symbols.length, 1)),
    },
  }
}
