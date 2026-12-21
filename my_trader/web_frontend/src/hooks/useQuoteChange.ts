import { useMemo } from 'react'
import type { QuoteData } from '@/types'
import { pctChange } from '@/lib/quoteMath'

/**
 * 昨收价可作分母的下限（元）。
 *
 * 低于此值视为「行情数据不可用」而非「有效极低价」：旧实现据此返回**伪造 0**；
 * 本次（批次 2 收敛）改为与「无法派生」**同口径**返回 `null`，由显示端渲染 `—`，
 * 杜绝 `(last - preClose) / preClose` 在畸形分母下产出数百万百分比的畸变值。
 */
const MIN_PRECLOSE = 0.001

export interface QuoteChangeResult {
  /** 绝对涨跌（`last - preClose`）；无法派生时为 `null`（**不伪造 0**）。 */
  change: number | null
  /** 涨跌幅（百分数）；无法派生时为 `null`（**不伪造 0**）。 */
  changePct: number | null
  /** 涨跌色 class；无法派生时为空串。 */
  changeClass: string
}

/**
 * 选中标的的涨跌派生。
 *
 * 收敛（SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §3.1 / §10-P1-2）：
 * 涨跌幅**唯一权威**为 `@/lib/quoteMath.pctChange`（本 hook 不再内联 `(change / pc) * 100`）。
 *
 * 无法派生（无 `quote` / 昨收缺失 / 最新价缺失 / 昨收过小不可作分母 / 非有限值）时，
 * 三个字段退化为 `{ change: null, changePct: null, changeClass: '' }` —— **不再伪造 `0`**。
 * 调用方遇 `null` 一律渲染 `—`，**绝不进算术 / 比较 / 格式化**：
 * `null >= 0` 在 JS 中为 `true`（隐式转 0），直接比较会造成涨跌方向误判。
 */
export function useQuoteChange(quote: QuoteData | undefined): QuoteChangeResult {
  return useMemo((): QuoteChangeResult => {
    const last = quote?.last_price
    const preClose = quote?.pre_close
    // 产品阈值（**非**权威职责，故非重复实现 —— 权威 `pctChange` 只判 `preClose <= 0`，
    // 不含本 0.001 下限）：昨收过小/缺失不可作分母；`last == null` 一并拦截兼作类型收窄。
    //
    // ⚠️ **两处阈值有意分叉（审计 ⑰ 要求写明）**：本 hook 用 `preClose < 0.001`，
    //    权威 `pctChange` 用 `preClose <= 0`。二者在区间 **`0 < preClose < 0.001`** 上
    //    **判定相反**：本 hook 判「数据不可用」→ null（显示 `—`）；若跳过本下限直接调权威，
    //    则会照常算出「数倍于本金」的畸变百分比。故此处**不能**省掉本下限去直接依赖权威：
    //    以本 hook 的产品阈值为准，权威的 `<= 0` 只兜住「非正分母」这一层。
    if (last == null || preClose == null || preClose < MIN_PRECLOSE) {
      return { change: null, changePct: null, changeClass: '' }
    }
    // 有效性（null / 非有限值 / preClose<=0）**全部**交由完备权威派生；
    // 权威补丁后此处不再自持有限性判据（否则即同语义双实现）。
    const changePct = pctChange(last, preClose)
    if (changePct == null) {
      return { change: null, changePct: null, changeClass: '' }
    }
    const change = last - preClose
    const changeClass = change > 0 ? 'text-up' : change < 0 ? 'text-down' : ''
    return { change, changePct, changeClass }
  }, [quote])
}
