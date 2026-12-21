import {
  returnsFromEquity,
  sharpeRatio,
  sortinoRatio,
  calmarRatio,
  annualizedReturn,
  inferPeriodsPerYear,
  maxDrawdown,
} from '@/lib/analytics'
import { normalizeTimestamp } from '@/lib/format'
import type { BacktestResult, BacktestMetrics } from './types'

/**
 * 由 BacktestResult 计算 BacktestStats 汇总指标。
 *
 * 统一实现：BacktestPage 与 DashboardView 此前各自维护一份 computeStats，逻辑漂移
 * 风险高（如 win_rate 口径、metrics 优先级）。本函数以 BacktestPage 原实现为权威源：
 *  - total_return / annualized_return / max_drawdown / total_trades 由 equity_curve 与 trades 现算
 *  - sharpe / sortino / calmar / win_rate / profit_factor 优先取后端 metrics 权威源，
 *    缺失时再用本地兜底（sharpe 等用 analytics；win_rate / profit_factor 用
 *    computeTradeFallbacks 由 trades 配对现算，与 _backtest_helpers.py collect_results 对齐）
 *  - win_rate 在 metrics 中以 win_rate_pct（0-100）存储，需 /100 还原为 0-1
 *
 * 数据不足（equity_curve < 2 点）时返回 null。
 */

/** trades 本地兜底结果（win_rate / profit_factor） */
export interface TradeFallbacks {
  win_rate: number
  profit_factor: number
}

type FallbackTrade = BacktestResult['trades'][number]

/**
 * F8 修复 (2026-07-18): win_rate / profit_factor 的本地兜底（metrics 缺失时使用）。
 *
 * 旧实现 `(m.win_rate_pct ?? 0) / 100`、`m.profit_factor ?? 0` 在 metrics 缺失时恒 0，
 * 与文件头注释承诺的"本地兜底"不符。本函数按同 symbol 队列式 FIFO 配对 BUY→SELL
 * 粗算每笔盈亏 (sell.price - buy.price) * matched_qty：
 *  - win_rate      = 盈利笔数 / 总配对笔数（无配对时 0）
 *  - profit_factor = 总盈利 / 总亏损绝对值；总亏损为 0 时按约定返回 0
 *    （全盈本应是 Infinity，但 UI 无法友好展示 Infinity，故约定为 0；全零亦为 0）
 *
 * 审计返工 (2026-07-18): 与后端 _backtest_helpers.py _extract_trade_pnls_fifo 对齐——
 *  - BUY 全部入队（队列式），SELL 逐笔消耗队首，残余数量保留继续配对
 *    （旧前端实现：连续 BUY 丢单、qty 取 min 后残余丢失，加仓/分批平仓场景偏离后端）；
 *  - price<=0 / qty<=0 的脏数据跳过（与后端一致），排序前经 normalizeTimestamp
 *    归一（秒/毫秒混排时仍按真实时间先后配对）。
 * 仅作兜底展示，权威值仍以后端 metrics 为准。
 */
export function computeTradeFallbacks(trades: FallbackTrade[]): TradeFallbacks {
  const bySymbol = new Map<string, FallbackTrade[]>()
  for (const t of trades ?? []) {
    const arr = bySymbol.get(t.symbol)
    if (arr) arr.push(t)
    else bySymbol.set(t.symbol, [t])
  }

  let pairs = 0
  let wins = 0
  let grossProfit = 0
  let grossLoss = 0 // 以绝对值累计

  for (const arr of bySymbol.values()) {
    // 组内按归一化时间升序，保证 FIFO 配对顺序（秒/毫秒混排不致错序）
    arr.sort((a, b) => normalizeTimestamp(a.time) - normalizeTimestamp(b.time))
    // 队列式 FIFO：BUY 入队，SELL 从队首逐笔消耗（对齐后端 deque 实现）
    const queue: Array<{ price: number; qty: number }> = []
    for (const t of arr) {
      const side = t.side?.toUpperCase()
      // 脏数据守卫（对齐后端 price<=0 or qty<=0 跳过）
      if (!Number.isFinite(t.price) || !Number.isFinite(t.quantity) || t.price <= 0 || t.quantity <= 0) {
        continue
      }
      if (side === 'BUY') {
        queue.push({ price: t.price, qty: t.quantity })
      } else if (side === 'SELL') {
        let remaining = t.quantity
        while (remaining > 0 && queue.length > 0) {
          const head = queue[0]
          const matched = Math.min(head.qty, remaining)
          const pnl = (t.price - head.price) * matched
          pairs += 1
          if (pnl > 0) {
            wins += 1
            grossProfit += pnl
          } else {
            grossLoss += -pnl // pnl<=0：累计亏损绝对值（pnl=0 对两端均无影响）
          }
          head.qty -= matched
          remaining -= matched
          if (head.qty <= 0) queue.shift()
        }
      }
    }
  }

  const win_rate = pairs > 0 ? wins / pairs : 0
  // 亏损为 0 时真实盈亏比为 Infinity（全盈）或 NaN（无配对），UI 无法展示，
  // 按约定统一返回 0
  const profit_factor = grossLoss > 0 ? grossProfit / grossLoss : 0
  return { win_rate, profit_factor }
}

export function computeStats(r: BacktestResult): BacktestMetrics | null {
  if (!r.equity_curve || r.equity_curve.length < 2) return null
  const rets = returnsFromEquity(r.equity_curve)
  const firstVal = r.equity_curve[0].value
  const lastVal = r.equity_curve[r.equity_curve.length - 1].value
  const total = firstVal === 0 ? 0 : (lastVal / firstVal - 1) * 100
  const ppy = inferPeriodsPerYear(r.equity_curve)
  const annReturn = annualizedReturn(rets, ppy) * 100
  const { dd } = maxDrawdown(r.equity_curve)
  const trades = r.trades?.length ?? 0
  const m = r.metrics ?? ({} as BacktestMetrics)
  const fb = computeTradeFallbacks(r.trades ?? [])
  return {
    total_return_pct: total,
    annualized_return_pct: annReturn,
    max_drawdown_pct: dd * 100,
    sharpe_ratio: m.sharpe_ratio ?? sharpeRatio(rets, 0, ppy),
    sortino_ratio: m.sortino_ratio ?? sortinoRatio(rets, 0, ppy),
    calmar_ratio: m.calmar_ratio ?? calmarRatio(rets, r.equity_curve, ppy),
    total_trades: trades,
    win_rate_pct: m.win_rate_pct != null ? m.win_rate_pct : fb.win_rate * 100,
    profit_factor: m.profit_factor ?? fb.profit_factor,
  }
}
