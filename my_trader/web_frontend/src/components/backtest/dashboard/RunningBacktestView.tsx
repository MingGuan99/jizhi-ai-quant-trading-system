import { useMemo } from 'react'
import { Loader2, LineChart } from 'lucide-react'
import { normalizeTimestamp, fmtPct } from '@/lib/format'
import { formatLocalMonthDay } from '@/components/backtest/shared/backtestFormat'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { CHART_COLORS, withAlpha } from '@/lib/chart-theme'
import { useBacktestDataStore, selectEquitySnapshots, useBacktestWsStalled } from '@/stores/backtestDataStore'
import type { EChartsOption } from 'echarts'
import type { BacktestJob } from '../shared/types'

// G-06 (2026-07-21): 基于已收到权益点实时计算运行中 KPI.
// 仅用纯函数 + mergedCurve, 不依赖完整 BacktestStats (运行中无法算 sharpe/sortino).
interface RunningKpi {
  currentEquity: number
  totalReturnPct: number
  maxDrawdownPct: number // 永远 <= 0 (回撤为负数)
}

function computeRunningKpi(
  curve: Array<{ time: number; value: number }>,
  initialCapital: number,
): RunningKpi | null {
  if (!curve || curve.length < 2) return null
  const last = curve[curve.length - 1].value
  const base = initialCapital > 0 ? initialCapital : curve[0].value
  const totalReturnPct = base > 0 ? ((last - base) / base) * 100 : 0
  // 截至当前的最大回撤: 跟踪历史峰值, 当前值相对峰值的回撤
  let peak = curve[0].value
  let maxDdPct = 0
  for (const p of curve) {
    if (p.value > peak) peak = p.value
    if (peak > 0) {
      const dd = ((p.value - peak) / peak) * 100
      if (dd < maxDdPct) maxDdPct = dd
    }
  }
  return { currentEquity: last, totalReturnPct, maxDrawdownPct: maxDdPct }
}

// G-01: 回测运行中实时权益曲线缩略图 (120px 高度)
export function RunningBacktestView({
  job,
  equityCurve,
}: {
  job: BacktestJob | undefined
  equityCurve: Array<{ time: number; value: number }>
}) {
  const jobId = job?.job_id ?? ''
  // 订阅 store 中的实时权益快照;REST 拉回的完整曲线由 prop 提供,两者合并去重.
  const snapshotCurve = useBacktestDataStore(selectEquitySnapshots(jobId))
  // R-BT-04 停推守卫：RUNNING 但长时间未收到 backtest_update → 降级提示
  // （仅 UI 提示，不改变任务状态判定，状态以后端为准）
  const wsStalled = useBacktestWsStalled(job?.job_id, job?.status === 'RUNNING')

  const mergedCurve = useMemo(() => {
    const base = equityCurve ?? []
    const snaps = snapshotCurve ?? []
    if (snaps.length === 0) return base
    if (base.length === 0) return snaps
    // 以 prop 为基准,追加比 prop 最后时间点更新的快照点,避免 run-time 与最终曲线重复.
    const lastBaseTime = base[base.length - 1].time
    const newPoints = snaps.filter((p) => p.time > lastBaseTime)
    return newPoints.length > 0 ? [...base, ...newPoints] : base
  }, [equityCurve, snapshotCurve])

  const option = useMemo<EChartsOption | null>(() => {
    if (!mergedCurve || mergedCurve.length < 2) return null
    const times = mergedCurve.map((p) => normalizeTimestamp(p.time))
    const values = mergedCurve.map((p) => p.value)
    return {
      animation: true,
      animationDuration: 300,
      grid: { left: 50, right: 16, top: 8, bottom: 20 },
      xAxis: {
        type: 'time',
        axisLabel: { fontSize: 9, formatter: formatLocalMonthDay},
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        axisLabel: {
          fontSize: 9,
          formatter: (value: number) => {
            if (Math.abs(value) >= 1e6) return (value / 1e6).toFixed(1) + 'M'
            return value.toFixed(0)
          },
        },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
      },
      series: [
        {
          name: '权益',
          type: 'line',
          data: times.map((t, i) => [t, values[i]]),
          smooth: true,
          symbol: 'none',
          // F-08: A股红涨绿跌 — 权益上行线用 up(红)，渐变经 withAlpha 派生，禁止裸 hex/rgba
          lineStyle: { color: CHART_COLORS.up, width: 1.5 },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0, y: 0, x2: 0, y2: 1,
              colorStops: [
                { offset: 0, color: withAlpha(CHART_COLORS.up, 0.2) },
                { offset: 1, color: withAlpha(CHART_COLORS.up, 0.02) },
              ],
            },
          },
        },
      ],
    }
  }, [mergedCurve])

  // G-06: 运行中实时 KPI (基于 mergedCurve, 不依赖完整 BacktestStats)
  const runningKpi = useMemo(
    () => computeRunningKpi(mergedCurve, job?.initial_capital ?? 0),
    [mergedCurve, job?.initial_capital],
  )

  const progress = job?.progress ?? 0
  const progressPct = Math.round(progress * 100)
  const stageLabel = job?.stage_message
    || ({
      loading_data: '加载数据',
      warmup: '暖机',
      running: '运行策略',
      aggregating: '汇总结果',
    } as Record<string, string>)[job?.stage ?? '']
    || null

  return (
    <div className="flex flex-col items-stretch gap-3 border-b bg-card p-4" data-testid="running-backtest-compact">
      {/* R-BT-04 停推降级提示：任务可能已失联，提示刷新/取消 */}
      {wsStalled && (
        <div
          data-testid="backtest-stall-warning"
          role="alert"
          className="rounded border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive"
        >
          进度推送中断，可能任务已失联，可尝试刷新或取消
        </div>
      )}
      <div className="flex items-center gap-2 text-sm text-muted-foreground">
        <Loader2 className="h-4 w-4 animate-spin text-primary" />
        <span>
          回测运行中… {progressPct}%
          {stageLabel ? (
            <span data-testid="running-stage" className="ml-2 text-foreground/80">
              · {stageLabel}
            </span>
          ) : null}
        </span>
      </div>
      {/* 进度条 */}
      <div className="w-full max-w-md h-1.5 rounded-full bg-muted">
        <div
          className="h-full rounded-full bg-primary transition-all duration-500"
          style={{ width: `${Math.max(progressPct, 1)}%` }}
        />
      </div>
      {/* 权益曲线缩略图 */}
      <div className="w-full max-w-2xl rounded border bg-card">
        <div className="flex items-center gap-1.5 border-b px-3 py-1.5">
          <LineChart className="h-3 w-3 text-primary" />
          <span className="text-xs font-semibold">
            实时权益曲线 ({mergedCurve.length} 点)
          </span>
        </div>
        <div className="p-2">
          {option ? (
            <EChartsWrapper
              option={option}
              style={{ height: 'var(--bt-chart-h-sm, 120px)' }}
              aria-label="运行中权益曲线: 实时累计权益"
            />
          ) : (
            <div className="flex items-center justify-center text-xs text-muted-foreground" style={{ height: 'var(--bt-chart-h-sm, 120px)' }}>
              {mergedCurve.length === 0 ? '等待权益数据…' : '数据不足，无法渲染'}
            </div>
          )}
        </div>
      </div>
      {/* G-06: 运行中实时 KPI 行 (权益点 >= 2 才渲染, 避免空数据误导) */}
      {runningKpi && (
        <div
          data-testid="running-kpi-row"
          className="grid w-full max-w-2xl grid-cols-3 gap-2 text-center tabular-nums"
        >
          <div className="rounded border bg-card px-2 py-1.5">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">当前权益</div>
            <div className="font-mono text-xs font-semibold">
              {runningKpi.currentEquity.toLocaleString('en-US')}
            </div>
          </div>
          <div className="rounded border bg-card px-2 py-1.5">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">累计收益率</div>
            <div
              className={`font-mono text-xs font-semibold ${
                runningKpi.totalReturnPct >= 0 ? 'text-up' : 'text-down'
              }`}
            >
              {fmtPct(runningKpi.totalReturnPct)}
            </div>
          </div>
          <div className="rounded border bg-card px-2 py-1.5">
            <div className="text-[var(--bt-font-xs)] text-muted-foreground">最大回撤</div>
            <div className="font-mono text-xs font-semibold text-down">
              {fmtPct(runningKpi.maxDrawdownPct)}
            </div>
          </div>
        </div>
      )}
      {job?.strategy_id && (
        <div className="text-xs text-muted-foreground">
          {job.strategy_id} · {job.symbol} · {job.start_date}~{job.end_date}
        </div>
      )}
    </div>
  )
}
