import type { BacktestJob } from '../shared/types'

/** F6: 工具栏排序 select 取值；created_desc 为默认 */
export type SortMode = 'created_desc' | 'created_asc' | 'strategy' | 'symbol'

/**
 * 纯函数排序，返回新数组不改入参。
 * 现代 JS Array.prototype.sort 为稳定排序，created_at 相等时保持原相对次序。
 */
export function sortJobs(jobs: BacktestJob[], mode: SortMode): BacktestJob[] {
  const arr = [...jobs]
  switch (mode) {
    case 'created_asc':
      return arr.sort((a, b) => a.created_at - b.created_at)
    case 'strategy':
      return arr.sort((a, b) => a.strategy_id.localeCompare(b.strategy_id))
    case 'symbol':
      return arr.sort((a, b) => a.symbol.localeCompare(b.symbol))
    case 'created_desc':
    default:
      return arr.sort((a, b) => b.created_at - a.created_at)
  }
}
