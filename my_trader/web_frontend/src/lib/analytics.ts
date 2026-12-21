import { normalizeTimestamp } from './format'

/**
 * 量化交易常用统计与风险指标
 *
 * 输入：等距的收益率序列（小数，0.01=1%）或权益曲线点
 * 输出：单一标量或派生序列
 *
 * 这些公式刻意保持简洁、可在浏览器内对几千点数据 O(n) 运算。
 * 不做向量化优化（无 SIMD 需求），便于 SSR / web worker 复用。
 */

export interface EquityPoint { time: number; value: number; pnl?: number }

export function returnsFromEquity(curve: EquityPoint[]): number[] {
  if (curve.length < 2) return []
  const out: number[] = []
  for (let i = 1; i < curve.length; i++) {
    const prev = curve[i - 1].value
    const curr = curve[i].value
    // LOW-30: 非有限值（及 prev<=0 除零/负权益）改为标记 NaN 不跳过，
    // 保持 returns.length 与时间跨度一致；下游 meanOf/stdOf/downsideStdOf/
    // annualizedReturn 已过滤非有限值，annualizedReturn 用 returns.length 推年化时长
    if (!Number.isFinite(prev) || !Number.isFinite(curr) || prev <= 0) {
      out.push(NaN)
    } else {
      out.push((curr - prev) / prev)
    }
  }
  return out
}

export function meanOf(xs: number[]): number {
  if (xs.length === 0) return 0
  let s = 0
  let count = 0
  for (const x of xs) {
    if (Number.isFinite(x)) { s += x; count++ }
  }
  return count > 0 ? s / count : 0
}

export function stdOf(xs: number[]): number {
  if (xs.length < 2) return 0
  const m = meanOf(xs)
  let s = 0
  let count = 0
  for (const x of xs) {
    // 与 meanOf 口径一致：跳过 NaN/Infinity，方差分母用有效计数而非 xs.length-1
    if (!Number.isFinite(x)) continue
    s += (x - m) * (x - m)
    count++
  }
  if (count < 2) return 0
  return Math.sqrt(s / (count - 1))
}

export function downsideStdOf(xs: number[], mar = 0): number {
  // LOW-29: 分母改用 neg.length（Sortino 传统约定），不再使用 n-1 无偏修正，
  // 避免本地 fallback 计算的 Sortino 略大于业界约定
  const neg = xs.filter((x) => x < mar).map((x) => x - mar)
  if (neg.length === 0) return 0
  let s = 0
  for (const x of neg) s += x * x
  return Math.sqrt(s / neg.length)
}

export function sharpeRatio(returns: number[], rfPerPeriod = 0, periodsPerYear = 252): number {
  const std = stdOf(returns)
  if (std === 0) return NaN
  return ((meanOf(returns) - rfPerPeriod) / std) * Math.sqrt(periodsPerYear)
}

export function sortinoRatio(returns: number[], mar = 0, periodsPerYear = 252): number {
  const dd = downsideStdOf(returns, mar)
  if (dd === 0) return NaN
  return ((meanOf(returns) - mar) / dd) * Math.sqrt(periodsPerYear)
}

// LOW-33: periodsPerYear 默认 252 为日频假设；分钟频/tick 频等非日频数据需显式传参，
// 否则年化收益会严重失真。保留可选参数与默认值以保证向后兼容（调用方未传参时行为不变）。
export function annualizedReturn(returns: number[], periodsPerYear = 252): number {
  if (returns.length === 0) return 0
  let prod = 1
  for (const r of returns) {
    if (!Number.isFinite(r)) continue  // LOW-30 配套：跳过 NaN 标记，但保留 returns.length 时间跨度
    // LOW-32: 单期 r <= -1 视为 100% 爆仓，直接返回 -1，不再跳过导致结果偏乐观
    if (r <= -1) return -1
    prod *= 1 + r
  }
  if (!Number.isFinite(prod) || prod <= 0) return 0
  const years = returns.length / periodsPerYear
  if (years <= 0) return 0
  return Math.pow(prod, 1 / years) - 1
}

/**
 * P0-2 修复 (2026-07-20): 按 equity_curve 相邻点的时间间隔动态推算 periodsPerYear,
 * 消除「分钟频/tick 频回测按日频 252 年化导致夏普/年化收益严重失真」的隐患.
 *
 * 算法:
 * - curve.length < 2 → 252 (向后兼容, 与旧默认值一致)
 * - 取相邻点时间间隔(归一到毫秒)的中位数 median_ms:
 *   - median_ms >= 86_400_000 (≥1 个日历日) → 日频及以上, ppy = 252 (A 股 252 交易日/年)
 *   - median_ms <  86_400_000 (intraday) → ppy = 252 * (14_400_000 / median_ms)
 *     (A 股每日 4 小时交易 = 240 分钟 = 14_400_000 ms; bar/日 = 14_400_000/median_ms;
 *      bar/年 = bar/日 * 252)
 *
 * 边界:
 * - 日频(86400s) → 252
 * - 1 分钟(60s) → 252 * 240 = 60480
 * - 5 分钟(300s) → 252 * 48 = 12096
 * - 15 分钟(900s) → 252 * 16 = 4032
 *
 * 已知取舍: 本函数按 wall-clock 间隔推算, 假设 intraday bar 在交易时段内连续排列
 * (无收盘跳过); 若回测数据含跨日跳过 (如 1 分钟 bar 跨夜), 中位数仍为 intraday 间隔,
 * 推算结果正确. tick 频 (interval < 1s) 也可推算, 但结果可能极大, 调用方需自行
 * 评估合理性. 间隔异常 (<=0 或非有限) 的点跳过; 全部异常时回退 252.
 */
export function inferPeriodsPerYear(curve: EquityPoint[]): number {
  if (!curve || curve.length < 2) return 252
  const intervals: number[] = []
  for (let i = 1; i < curve.length; i++) {
    const a = normalizeTimestamp(curve[i - 1].time)
    const b = normalizeTimestamp(curve[i].time)
    const dt = b - a
    if (Number.isFinite(dt) && dt > 0) intervals.push(dt)
  }
  if (intervals.length === 0) return 252
  intervals.sort((a, b) => a - b)
  const median = intervals[Math.floor(intervals.length / 2)]
  // 日历日阈值: 86400 秒 = 86_400_000 ms
  if (median >= 86_400_000) return 252
  // intraday: A 股每日 4 小时 = 14_400_000 ms 交易时段
  const ppy = Math.round(252 * (14_400_000 / median))
  // 防御性下界: 至少 1 (避免极端大间隔导致 ppy < 1 触发 annualizedReturn 的 years<=0 分支)
  return ppy < 1 ? 1 : ppy
}

export function annualizedVolatility(returns: number[], periodsPerYear = 252): number {
  return stdOf(returns) * Math.sqrt(periodsPerYear)
}

export function maxDrawdown(curve: EquityPoint[]): { dd: number; peakIdx: number; troughIdx: number } {
  // LOW-31: 全非有限输入（或有效有限点 < 2）应返回 dd: NaN，而非 dd: 0
  // （0 会被误判为"无回撤"，掩盖数据缺失；calmarRatio 据此返回 NaN）
  const validCount = curve.filter((p) => Number.isFinite(p.value)).length
  if (validCount < 2) return { dd: NaN, peakIdx: -1, troughIdx: -1 }
  // peak 初始化为 -Infinity：curve[0] 非有限时不会被污染，第一个有限值会通过 v > peak 顶上来
  let peak = -Infinity
  let peakIdx = 0
  let dd = 0
  let troughIdx = 0
  for (let i = 0; i < curve.length; i++) {
    const v = curve[i].value
    if (!Number.isFinite(v)) continue   // 跳过 NaN/Infinity，防止 peak 被污染导致后续回撤失真
    if (v > peak) { peak = v; peakIdx = i }
    // K2-015：peak 为负（全负值曲线/亏损账户）时也须计算相对回撤——旧实现
    // `peak > 0` 守卫使负值曲线恒返回 dd:0，最大回撤被完全掩盖、calmarRatio 恒 NaN。
    // |peak| 归一：正/负曲线统一为「相对峰值下跌幅度」，且与旧正曲线口径等价。
    const cur = peak !== 0 && Number.isFinite(peak) ? (v - peak) / Math.abs(peak) : 0
    if (cur < dd) { dd = cur; troughIdx = i }
  }
  return { dd, peakIdx, troughIdx }
}

export function calmarRatio(returns: number[], curve: EquityPoint[], periodsPerYear = 252): number {
  const ar = annualizedReturn(returns, periodsPerYear)
  const { dd } = maxDrawdown(curve)
  if (dd === 0) return NaN
  return ar / Math.abs(dd)
}

/** 已过滤并排序的样本共用计算叶子，保持 VaR/CVaR 各自的尾部取值口径。 */
function varFromSorted(sorted: number[], conf: number): number {
  const idx = Math.floor((1 - conf) * sorted.length)
  return -sorted[Math.min(idx, sorted.length - 1)]
}

function cvarFromSorted(sorted: number[], conf: number): number {
  const cut = Math.max(1, Math.floor((1 - conf) * sorted.length))
  let s = 0
  for (let i = 0; i < cut; i++) s += sorted[i]
  return -s / cut
}

/** 历史模拟法 VaR：分位点法 (LOW-30 同款先滤非有限值, 防 NaN 扰动分位下标) */
export function historicalVaR(returns: number[], conf = 0.95): number {
  const clean = returns.filter((r) => Number.isFinite(r))
  if (clean.length === 0) return 0
  return varFromSorted(clean.sort((a, b) => a - b), conf)
}

/** 条件 VaR / Expected Shortfall (同上先滤非有限值) */
export function historicalCVaR(returns: number[], conf = 0.95): number {
  const clean = returns.filter((r) => Number.isFinite(r))
  if (clean.length === 0) return 0
  return cvarFromSorted(clean.sort((a, b) => a - b), conf)
}

/** 同批展示两个指标时仅清洗、排序一次；不缓存、不修改原始收益序列。 */
export function historicalTailRisk(returns: number[], conf = 0.95): { var: number; cvar: number } {
  const clean = returns.filter((r) => Number.isFinite(r))
  if (clean.length === 0) return { var: 0, cvar: 0 }
  const sorted = clean.sort((a, b) => a - b)
  return { var: varFromSorted(sorted, conf), cvar: cvarFromSorted(sorted, conf) }
}

/** Pearson 相关系数 (LOW-30 同款先滤非有限值) */
export function correlation(x: number[], y: number[]): number {
  const pairs: Array<[number, number]> = []
  const n0 = Math.min(x.length, y.length)
  for (let i = 0; i < n0; i++) {
    if (Number.isFinite(x[i]) && Number.isFinite(y[i])) pairs.push([x[i], y[i]])
  }
  const n = pairs.length
  if (n < 2) return 0
  const mx = pairs.reduce((s, p) => s + p[0], 0) / n
  const my = pairs.reduce((s, p) => s + p[1], 0) / n
  let num = 0, dx = 0, dy = 0
  for (const [a0, b0] of pairs) {
    const a = a0 - mx
    const b = b0 - my
    num += a * b
    dx += a * a
    dy += b * b
  }
  const denom = Math.sqrt(dx * dy)
  return denom === 0 ? 0 : num / denom
}

/** 把日序列聚合成月度收益矩阵 [year][month] */
export function monthlyReturnMatrix(curve: EquityPoint[]): { years: number[]; matrix: Record<number, (number | null)[]> } {
  if (curve.length < 2) return { years: [], matrix: {} }
  const byMonth = new Map<string, { first: number; last: number }>()
  // 按 Asia/Shanghai(CST)归集月度：跨时区用户也会把 CST 收盘数据归到正确的 CST 月份，
  // 而非本地时区月份。时间戳归一复用 format.normalizeTimestamp（毫秒），删除内联双实现。
  const monthFmt = new Intl.DateTimeFormat('en-US', { timeZone: 'Asia/Shanghai', year: 'numeric', month: 'numeric' })
  for (const p of curve) {
    if (!Number.isFinite(p.value)) continue
    const ts = normalizeTimestamp(p.time)
    const parts = monthFmt.formatToParts(new Date(ts))
    const y = Number(parts.find((part) => part.type === 'year')?.value ?? '0')
    // 0-11 下标语义与原 getMonth() 一致，矩阵按 0-11 存
    const m = Number(parts.find((part) => part.type === 'month')?.value ?? '1') - 1
    const key = `${y}-${m}`
    const existing = byMonth.get(key)
    if (!existing) byMonth.set(key, { first: p.value, last: p.value })
    else existing.last = p.value
  }
  // T3 审计 (2026-09-15): 月度收益基点改为上一月最末点 (last(M)/last(M-1)-1)。
  // 后端 equity_curve 为事件驱动 (仅 fill/balance 事件加点), 每月首点已是该月
  // 第一笔成交后的权益 —— 旧口径 (last/first-1) 把「上一月末 → 本月首笔成交」
  // 的盈亏系统性漏出该月 (某月仅首日有交易时该月显示 0%)。
  // 曲线首月无基线 → null (诚实空); 消费方 (MonthlyHeatmap/PerformanceView) 均按 null 跳过。
  const keys = [...byMonth.keys()].sort((a, b) => {
    const [ya, ma] = a.split('-').map(Number)
    const [yb, mb] = b.split('-').map(Number)
    return ya - yb || ma - mb
  })
  const matrix: Record<number, (number | null)[]> = {}
  const years = new Set<number>()
  let prevMonthKey: string | null = null
  for (const k of keys) {
    const [y, m] = k.split('-').map(Number)
    years.add(y)
    if (!matrix[y]) matrix[y] = Array(12).fill(null)
    const v = byMonth.get(k)!
    let ret: number | null = null
    if (prevMonthKey !== null) {
      const base = byMonth.get(prevMonthKey)!.last
      ret = base > 0 ? (v.last - base) / base : null
    }
    matrix[y][m] = ret
    prevMonthKey = k
  }
  return { years: [...years].sort((a, b) => a - b), matrix }
}

/** RSI 14：常用动量震荡指标 */
export function rsi(closes: number[], period = 14): number[] {
  const out: number[] = []
  if (closes.length <= period) return out
  let gain = 0, loss = 0
  for (let i = 1; i <= period; i++) {
    const ch = closes[i] - closes[i - 1]
    if (ch >= 0) gain += ch
    else loss -= ch
  }
  let avgG = gain / period
  let avgL = loss / period
  out.push(avgL === 0 ? 100 : 100 - 100 / (1 + avgG / avgL))
  for (let i = period + 1; i < closes.length; i++) {
    const ch = closes[i] - closes[i - 1]
    const g = ch > 0 ? ch : 0
    const l = ch < 0 ? -ch : 0
    avgG = (avgG * (period - 1) + g) / period
    avgL = (avgL * (period - 1) + l) / period
    out.push(avgL === 0 ? 100 : 100 - 100 / (1 + avgG / avgL))
  }
  return out
}

export function clamp(n: number, lo: number, hi: number): number {
  return Math.max(lo, Math.min(hi, n))
}
