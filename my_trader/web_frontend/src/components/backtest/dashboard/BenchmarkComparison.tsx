import { useMemo, useEffect, useState } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
import { normalizeTimestamp } from '@/lib/format'
import { formatLocalYearMonth } from '@/components/backtest/shared/backtestFormat'
import { getBenchmark } from '../shared/backtestApi'
import type { BenchmarkApiResponse } from '../shared/backtestApi'
// F5 修复 (2026-07-18): 语义单色统一引用 CHART_COLORS token（策略权益→up、网格线→grid）；
// 基准参考线蓝色无语义 token 对应，保留原值并就地注释。
import { CHART_COLORS } from '@/lib/chart-theme'
import { asTooltipParams, seriesNumericValue } from '@/lib/echarts-types'
import { ChartEmptyState } from '../shared/ChartEmptyState'
import type { BacktestResult } from '../shared/types'

interface BenchmarkComparisonProps {
  result: BacktestResult
  /** 基准年化收益率（小数，0.05=5%），默认 0.05 */
  annualRate?: number
  /** 基准 symbol，默认 "hs300"，支持切换不同基准 */
  benchmarkSymbol?: string
}

const BENCHMARK_OPTIONS = [
  { value: 'hs300', label: '沪深300' },
  { value: 'csi500', label: '中证500' },
  { value: 'csi1000', label: '中证1000' },
  { value: 'sz50', label: '上证50' },
]

/** 归一化基准值：两条曲线统一首日 = 100，消除量纲差 (2026-07-22 P1 修复) */
const REBASE_BASE = 100

/** 按 Asia/Shanghai 日历日取 YYYY-MM-DD key（与 lib/analytics.ts 月度归集时区约定一致）。
 *  PERF (2026-07-25 实测): toLocaleDateString 每次调用都重建 Intl 对象，
 *  5 万点曲线下 dailyReturns 调用 5 万次 ≈ 11s（CDP Profiler 实测选中大结果任务后的
 *  主线程冻结主因，占 60%）。模块级共享 formatter 后同量 <100ms，输出格式不变。 */
const dateKeyFmt = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Shanghai' })
function dateKey(ms: number): string {
  return dateKeyFmt.format(ms)
}

/** 日收益率序列: 先取「每日最后一点」（点序按时间升序，同日多点覆盖为末点），
 *  再对相邻日算 r_i = v_i/v_{i-1} - 1；前日值非正跳过（防御口径）。
 *  导出供单测。BUG-BT-F501 (2026-08-19): 旧实现逐点 Map.set(dateKey, v_i/v_{i-1}-1)，
 *  分钟频同日多点互相覆盖 —— 丢失「前日末点 → 当日首点」的跨日段收益，
 *  Alpha/Beta/跟踪误差/信息比率随之偏差；日频（每日一点）行为不变。 */
export function dailyReturns(points: Array<{ t: number; v: number }>): Map<string, number> {
  const lastOfDay = new Map<string, number>()
  for (const p of points) {
    lastOfDay.set(dateKey(p.t), p.v)
  }
  const out = new Map<string, number>()
  let prev: { key: string; v: number } | null = null
  for (const [key, v] of lastOfDay) {
    if (prev !== null && prev.v > 0) {
      out.set(key, v / prev.v - 1)
    }
    prev = { key, v }
  }
  return out
}

interface CompareMetrics {
  /** 累计超额收益 (百分点) */
  excessReturnPct: number
  /** 年化 Alpha (小数); 基准常收益 / 重叠不足时为 null */
  alphaAnnual: number | null
  beta: number | null
  /** 年化跟踪误差 (小数) */
  trackingError: number | null
  informationRatio: number | null
}

/**
 * 超额收益 + Alpha/Beta/跟踪误差/信息比率.
 * Alpha/Beta 需 >= 20 个重叠日收益且基准收益方差 > 0 (合成常收益基准 var=0, 退化).
 * 导出供单测 (T3 2026-09-15: 窗口对齐口径变更需值级断言).
 */
export function computeCompareMetrics(
  strategy: Array<{ t: number; v: number }>,
  benchmark: Array<{ t: number; v: number }>,
): CompareMetrics | null {
  if (strategy.length < 2 || benchmark.length < 2) return null
  const sFirst = strategy[0].v
  const bFirst = benchmark[0].v
  if (sFirst <= 0 || bFirst <= 0) return null
  // T3 审计 (2026-09-15): 基准数据起点晚于回测起点时, 两条全区间累计收益的
  // 时间跨度不同, 「超额收益」把基准覆盖窗口外的策略段全部计入 —— 数值失真。
  // 窗口对齐: 策略侧同样取「基准首点时刻(含)之后」的子区间起值 (无当日点则取
  // 其后首点), 两条累计同窗比较; 基准覆盖全区间时与旧口径一致。
  const bStartT = benchmark[0].t
  const sEnd = strategy[strategy.length - 1].v
  let sBase = -1
  for (const p of strategy) {
    if (p.t >= bStartT) {
      sBase = p.v
      break
    }
  }
  const sCum = sBase > 0 ? sEnd / sBase - 1 : strategy[strategy.length - 1].v / sFirst - 1
  const bCum = benchmark[benchmark.length - 1].v / bFirst - 1
  const base: CompareMetrics = {
    excessReturnPct: (sCum - bCum) * 100,
    alphaAnnual: null,
    beta: null,
    trackingError: null,
    informationRatio: null,
  }

  const sRets = dailyReturns(strategy)
  const bRets = dailyReturns(benchmark)
  const pairs: Array<[number, number]> = []
  for (const [k, rs] of sRets) {
    const rb = bRets.get(k)
    if (rb !== undefined) pairs.push([rs, rb])
  }
  if (pairs.length < 20) return base

  const n = pairs.length
  const meanS = pairs.reduce((a, p) => a + p[0], 0) / n
  const meanB = pairs.reduce((a, p) => a + p[1], 0) / n
  let cov = 0
  let varB = 0
  let varD = 0
  for (const [rs, rb] of pairs) {
    cov += (rs - meanS) * (rb - meanB)
    varB += (rb - meanB) * (rb - meanB)
    varD += (rs - rb - (meanS - meanB)) * (rs - rb - (meanS - meanB))
  }
  if (varB < 1e-12) return base // 常收益合成基准: Beta 退化, 仅报累计超额

  const beta = cov / varB
  const alphaAnnual = (meanS - beta * meanB) * 252
  const trackingError = Math.sqrt(varD / (n - 1)) * Math.sqrt(252)
  const informationRatio = trackingError > 1e-12 ? ((meanS - meanB) * 252) / trackingError : null
  return { ...base, alphaAnnual, beta, trackingError, informationRatio }
}

export function BenchmarkComparison({ result, annualRate = 0.05, benchmarkSymbol: initialSymbol = 'hs300' }: BenchmarkComparisonProps) {
  const [selectedSymbol, setSelectedSymbol] = useState(initialSymbol)
  const [loading, setLoading] = useState(true)
  const [realBenchmark, setRealBenchmark] = useState<BenchmarkApiResponse | null>(null)

  useEffect(() => {
    let cancelled = false
    async function fetchBenchmark() {
      setLoading(true)
      try {
        const { data, ok } = await getBenchmark(selectedSymbol)
        if (!cancelled && ok && data?.available) {
          setRealBenchmark(data)
        } else if (!cancelled) {
          setRealBenchmark(null)
        }
      } catch {
        if (!cancelled) setRealBenchmark(null)
      } finally {
        if (!cancelled) setLoading(false)
      }
    }
    fetchBenchmark()
    return () => {
      cancelled = true
    }
  }, [selectedSymbol])

  // 策略曲线 (ms 时间戳 + 原值)
  const strategyPoints = useMemo(() => {
    if (!result?.equity_curve || result.equity_curve.length < 2) return []
    return result.equity_curve.map((p) => ({ t: normalizeTimestamp(p.time), v: p.value }))
  }, [result])

  // 2026-07-22 P1 修复: 基准点按策略回测区间过滤 (seed 数据固定 2020 起, 不过滤则
  // x 轴上两条曲线可能完全不相交); 重叠 < 2 点视为不可用, 回落模拟基准.
  const alignedBench = useMemo(() => {
    if (strategyPoints.length < 2) return null
    if (!realBenchmark?.equity_curve || realBenchmark.equity_curve.length < 2) return null
    const t0 = strategyPoints[0].t
    const t1 = strategyPoints[strategyPoints.length - 1].t
    const pts = realBenchmark.equity_curve
      .map((p) => ({ t: normalizeTimestamp(p.time), v: p.value }))
      .filter((p) => p.t >= t0 && p.t <= t1)
      .sort((a, b) => a.t - b.t)
    return pts.length >= 2 ? pts : null
  }, [strategyPoints, realBenchmark])

  const isSimulated = !alignedBench
  // R11-A-2: 后端播种的基准是**近似参考值**（source='reference'，按固定年化率复利
  // 外推的合成序列），不是真实指数行情。必须显式标注，避免被当成真实基准读数。
  const isReference = realBenchmark?.source === 'reference'

  // 对比指标 (归一化前原值序列上计算, 与 rebase 无关)
  const metrics = useMemo<CompareMetrics | null>(() => {
    if (strategyPoints.length < 2) return null
    const bench = alignedBench ?? strategyPoints.map((p) => {
      // 与图表一致的模拟基准 (时间外推年化复利)
      const years = (p.t - strategyPoints[0].t) / (365.25 * 24 * 3600 * 1000)
      return { t: p.t, v: strategyPoints[0].v * Math.pow(1 + annualRate, years) }
    })
    return computeCompareMetrics(strategyPoints, bench)
  }, [strategyPoints, alignedBench, annualRate])

  const option = useMemo<EChartsOption | null>(() => {
    if (strategyPoints.length < 2) return null

    // 两条曲线统一 rebase 到首日 = REBASE_BASE (2026-07-22 P1: 原实现原始值同轴,
    // 策略 ~1e6 与基准起始 1.0 差 6 个数量级, 基准贴地视觉失效).
    const s0 = strategyPoints[0].v
    const strategyData = strategyPoints.map((p) => [p.t, (p.v / s0) * REBASE_BASE] as [number, number])

    let benchData: Array<[number, number]>
    if (alignedBench) {
      const b0 = alignedBench[0].v
      benchData = alignedBench.map((p) => [p.t, (p.v / b0) * REBASE_BASE] as [number, number])
    } else {
      // 模拟基准：按传入的 annualRate 年化复利增长 (时间外推, 兼容日频/分钟频)
      const t0 = strategyPoints[0].t
      benchData = strategyPoints.map((p) => {
        const years = (p.t - t0) / (365.25 * 24 * 3600 * 1000)
        return [p.t, REBASE_BASE * Math.pow(1 + annualRate, years)] as [number, number]
      })
    }

    return {
      tooltip: {
        trigger: 'axis',
        formatter: (params: unknown) => {
          const list = asTooltipParams(params)
          const p0 = list[0]
          const ts = p0?.axisValue
          const dateStr = ts ? new Date(ts).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : ''
          let html = `<div class="text-[var(--bt-font-sm)]">${dateStr}</div>`
          for (const p of list) {
            const num = seriesNumericValue(p.value, Array.isArray(p.value) ? 1 : 0)
            html += `<div>${p.marker ?? ''} ${p.seriesName ?? ''}：${num != null ? num.toFixed(2) : '—'}</div>`
          }
          return html
        },
      },
      legend: {
        data: ['策略', '基准'],
        top: 0,
        textStyle: { fontSize: 10 },
      },
      grid: { left: 60, right: 20, top: 30, bottom: 30 },
      xAxis: {
        type: 'time',
        axisLabel: {
          fontSize: 10,
          formatter: formatLocalYearMonth,
        },
      },
      yAxis: {
        type: 'value',
        name: '净值 (首日=100)',
        nameTextStyle: { fontSize: 10 },
        axisLabel: {
          fontSize: 10,
          formatter: (value: number) => value.toFixed(0),
        },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
      },
      series: [
        {
          name: '策略',
          type: 'line',
          data: strategyData,
          smooth: true,
          symbol: 'none',
          lineStyle: { color: CHART_COLORS.up, width: 1.5 },
        },
        {
          name: '基准',
          type: 'line',
          data: benchData,
          smooth: true,
          symbol: 'none',
          // F5: 基准参考线用 accent token（非涨跌语义参考线，master P0-3 已统一）
          lineStyle: { color: CHART_COLORS.accent, width: 1.5, type: 'dashed' },
        },
      ],
    }
  }, [strategyPoints, alignedBench, annualRate])

  return (
    <Card>
      <CardHeader className="pb-2">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <CardTitle className="text-xs">基准对比</CardTitle>
            {loading && (
              <span className="text-[var(--bt-font-sm)] text-muted-foreground">加载中…</span>
            )}
            {!loading && isSimulated && (
              <Badge variant="outline" className="h-4 text-[var(--bt-font-sm)] bg-amber-500/10 text-amber-600 border-amber-500/30">
                模拟基准
              </Badge>
            )}
            {!loading && !isSimulated && isReference && (
              <span
                data-testid="benchmark-reference-note"
                className="text-[var(--bt-font-sm)] text-amber-600"
              >
                近似参考值（公开统计口径），非真实指数行情
              </span>
            )}
          </div>
          <select
            value={selectedSymbol}
            onChange={(e) => setSelectedSymbol(e.target.value)}
            className="h-6 rounded border bg-background px-1 text-[var(--bt-font-sm)] focus:outline-none focus:ring-1 focus:ring-primary"
            aria-label="选择基准"
          >
            {BENCHMARK_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </div>
      </CardHeader>
      <CardContent>
        {!option ? (
          <div className="flex min-h-[200px] items-center justify-center rounded border border-dashed">
            <ChartEmptyState
              requirement="需策略权益曲线 + 所选基准指数的历史数据"
              hint="基准数据缺失时可在工具栏「更多 → 播种基准数据」生成近似参考值（公开统计口径，非真实指数行情）"
            />
          </div>
        ) : (
          <div className="min-h-[200px]">
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              aria-label="基准对比图: 策略与基准净值走势对比 (归一化, 首日=100)"
            />
            {metrics && (
              <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 border-t pt-2 text-[var(--bt-font-sm)] text-muted-foreground">
                <span>
                  超额收益{' '}
                  <span className={metrics.excessReturnPct >= 0 ? 'text-up' : 'text-down'}>
                    {metrics.excessReturnPct >= 0 ? '+' : ''}
                    {metrics.excessReturnPct.toFixed(2)}%
                  </span>
                </span>
                {metrics.alphaAnnual !== null && metrics.beta !== null && (
                  <>
                    <span>
                      Alpha(年化){' '}
                      <span className={metrics.alphaAnnual >= 0 ? 'text-up' : 'text-down'}>
                        {(metrics.alphaAnnual * 100).toFixed(2)}%
                      </span>
                    </span>
                    <span>Beta {metrics.beta.toFixed(3)}</span>
                    {metrics.trackingError !== null && (
                      <span>跟踪误差 {(metrics.trackingError * 100).toFixed(2)}%</span>
                    )}
                    {metrics.informationRatio !== null && (
                      <span>信息比率 {metrics.informationRatio.toFixed(3)}</span>
                    )}
                  </>
                )}
                {metrics.alphaAnnual === null && (
                  <span>重叠区间不足或基准为常收益合成数据, 仅报累计超额</span>
                )}
              </div>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  )
}
