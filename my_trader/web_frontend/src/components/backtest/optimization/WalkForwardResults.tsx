import { manifestLabel } from '../shared/backtestManifest'
import { XCircle } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { ScrollArea } from '@/components/ui/scroll-area'
import { JobCard } from '../shared/JobCard'
import { EmptyState } from '../shared/EmptyState'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { CHART_COLORS } from '@/lib/chart-theme'
import type { WfJob, WfSegment } from '../shared/types'
import { useConfirm } from '@/hooks/useConfirm'

const IS_COLOR = CHART_COLORS.info
const OOS_COLOR = CHART_COLORS.oos

interface WalkForwardResultsProps {
  jobs: WfJob[]
  active: string | null
  onActiveChange: (id: string | null) => void
  // F-03 修复 (2026-07-21): RUNNING/PENDING 任务可从 UI 取消 (后端 cancel 端点已存在).
  // 不传则不渲染取消按钮 (向后兼容).
  onCancel?: (jobId: string) => void
}

/** OOS 关键指标优先展示顺序；命中存在的键才渲染。
 * I1-326 (2026-08-17 盲核): 键名对齐 oos_metrics 真实产出 —— hyperopt/run_walk_forward
 * 写 total_return_pct/max_drawdown_pct（旧 total_return/max_drawdown 永不命中,
 * 「总收益/最大回撤」标签恒不显示、列退化为英文原始键） */
const OOS_PREFERRED_KEYS: Array<{ key: string; label: string }> = [
  { key: 'total_return_pct', label: '总收益' },
  { key: 'sharpe_ratio', label: '夏普' },
  { key: 'max_drawdown_pct', label: '最大回撤' },
]

const PARAMS_MAX_LEN = 40

function formatMetric(v: unknown): string {
  return typeof v === 'number' && Number.isFinite(v) ? v.toFixed(4) : '-'
}

function compactParams(params: Record<string, unknown> | null | undefined): { text: string; full: string } {
  if (!params || typeof params !== 'object') return { text: '-', full: '' }
  let full: string
  try { full = JSON.stringify(params) } catch { return { text: '-', full: '' } }
  if (!full || full === '{}') return { text: '-', full }
  const text = full.length > PARAMS_MAX_LEN ? `${full.slice(0, PARAMS_MAX_LEN)}…` : full
  return { text, full }
}

function OosMetricsCell({ seg }: { seg: WfSegment }) {
  const metrics = seg.oos_metrics
  if (!metrics || typeof metrics !== 'object') return <span className="text-muted-foreground">-</span>
  const entries: Array<[string, unknown]> = []
  for (const { key, label } of OOS_PREFERRED_KEYS) {
    if (key in metrics) entries.push([label, metrics[key]])
  }
  if (entries.length === 0) {
    for (const k of Object.keys(metrics).slice(0, 3)) entries.push([k, metrics[k]])
  }
  if (entries.length === 0) return <span className="text-muted-foreground">-</span>
  return (
    <span className="font-mono">
      {entries.map(([label, v], i) => (
        <span key={label}>
          {i > 0 && <span className="text-muted-foreground"> · </span>}
          <span className="text-muted-foreground">{label} </span>
          {formatMetric(v)}
        </span>
      ))}
    </span>
  )
}

// --- G-04: OOS 可视化新增工具函数 ---

function getSegCurves(seg: WfSegment): { is: Array<{ time: number; value: number }>; oos: Array<{ time: number; value: number }> } | null {
  if (seg.equity_curve_is && seg.equity_curve_oos && seg.equity_curve_is.length > 0 && seg.equity_curve_oos.length > 0) {
    return { is: seg.equity_curve_is, oos: seg.equity_curve_oos }
  }
  return null
}

function computeReturn(curve: Array<{ time: number; value: number }>): number {
  if (curve.length < 2) return 0
  const first = curve[0].value
  const last = curve[curve.length - 1].value
  return first > 0 ? (last - first) / first : 0
}

function formatReturn(ret: number): string {
  return `${ret >= 0 ? '+' : ''}${(ret * 100).toFixed(2)}%`
}

function buildSegmentOption(curves: { is: Array<{ time: number; value: number }>; oos: Array<{ time: number; value: number }> }) {
  const isData = curves.is.map((p) => [p.time, p.value])
  const oosData = curves.oos.map((p) => [p.time, p.value])
  return {
    tooltip: { trigger: 'axis' as const },
    grid: { left: 40, right: 20, top: 30, bottom: 30 },
    xAxis: { type: 'time' as const },
    yAxis: { type: 'value' as const, scale: true },
    series: [
      { name: 'IS', type: 'line' as const, data: isData, lineStyle: { color: IS_COLOR, width: 2 }, itemStyle: { color: IS_COLOR }, showSymbol: false },
      { name: 'OOS', type: 'line' as const, data: oosData, lineStyle: { color: OOS_COLOR, width: 2 }, itemStyle: { color: OOS_COLOR }, showSymbol: false },
    ],
    legend: { data: ['IS', 'OOS'], top: 0, textStyle: { fontSize: 10 } },
  }
}

function chainNormalize(curves: Array<Array<{ time: number; value: number }>>): Array<{ time: number; value: number }> {
  const out: Array<{ time: number; value: number }> = []
  let scaleFactor = 1.0
  for (const curve of curves) {
    if (curve.length === 0) continue
    const segStart = curve[0].value
    const segScale = segStart > 0 ? scaleFactor / segStart : 1.0
    for (const p of curve) out.push({ time: p.time, value: p.value * segScale })
    scaleFactor = out.length > 0 ? out[out.length - 1].value : 1.0
  }
  return out
}

function buildSummaryOption(segments: WfSegment[]) {
  const isCurves = segments.map((s) => s.equity_curve_is).filter((c): c is Array<{ time: number; value: number }> => !!c && c.length > 0)
  const oosCurves = segments.map((s) => s.equity_curve_oos).filter((c): c is Array<{ time: number; value: number }> => !!c && c.length > 0)
  if (isCurves.length === 0 || oosCurves.length === 0) return null
  const isChain = chainNormalize(isCurves)
  const oosChain = chainNormalize(oosCurves)
  return {
    tooltip: { trigger: 'axis' as const },
    grid: { left: 40, right: 20, top: 30, bottom: 30 },
    xAxis: { type: 'time' as const },
    yAxis: { type: 'value' as const, scale: true },
    series: [
      { name: 'IS 链式', type: 'line' as const, data: isChain.map((p) => [p.time, p.value]), lineStyle: { color: IS_COLOR, width: 2 }, itemStyle: { color: IS_COLOR }, showSymbol: false },
      { name: 'OOS 链式', type: 'line' as const, data: oosChain.map((p) => [p.time, p.value]), lineStyle: { color: OOS_COLOR, width: 2 }, itemStyle: { color: OOS_COLOR }, showSymbol: false },
    ],
    legend: { data: ['IS 链式', 'OOS 链式'], top: 0, textStyle: { fontSize: 10 } },
  }
}

// --- 原有 SegmentTable ---

function SegmentTable({ segments }: { segments: WfSegment[] }) {
  return (
    <table data-testid="wf-segments-table" className="w-full text-[var(--bt-font-sm)]">
      <thead>
        <tr className="text-left text-muted-foreground">
          <th className="py-1 pr-2 font-medium">段号</th>
          <th className="py-1 pr-2 font-medium">IS 天数</th>
          <th className="py-1 pr-2 font-medium">OOS 天数</th>
          <th className="py-1 pr-2 font-medium">IS 目标值</th>
          <th className="py-1 pr-2 font-medium">OOS 关键指标</th>
          <th className="py-1 pr-2 font-medium">最优参数</th>
          <th className="py-1 font-medium">状态</th>
        </tr>
      </thead>
      <tbody>
        {segments.map((seg, idx) => {
          const params = compactParams(seg.best_params)
          return (
            <tr key={seg.segment_id ?? seg.segment ?? idx} className="border-t border-muted/50">
              <td className="py-1 pr-2">{seg.segment ?? idx + 1}</td>
              <td className="py-1 pr-2 font-mono">{seg.is_days ?? '-'}</td>
              <td className="py-1 pr-2 font-mono">{seg.oos_days ?? '-'}</td>
              <td className="py-1 pr-2 font-mono">{formatMetric(seg.is_value)}</td>
              <td className="py-1 pr-2"><OosMetricsCell seg={seg} /></td>
              <td className="py-1 pr-2 font-mono max-w-[160px] truncate" title={params.full || undefined}>{params.text}</td>
              <td className="py-1">
                {seg.error ? <span className="text-down" title={seg.error}>错误</span> : <span className="text-muted-foreground">正常</span>}
              </td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

export function WalkForwardResults({ jobs, active, onActiveChange, onCancel }: WalkForwardResultsProps) {
  // R-P2-7: 取消确认改用 useConfirm，替代原生 window.confirm
  const { confirm, ConfirmDialog: CancelConfirmDialog } = useConfirm()

  if (jobs.length === 0) {
    return <EmptyState title="暂无 Walk-forward 任务" description="启动 Walk-forward 分析后，结果将显示在这里" />
  }

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between">
        <h4 className="text-xs font-semibold">Walk-forward 结果</h4>
        <span className="text-[var(--bt-font-sm)] text-muted-foreground">{jobs.length} 个任务</span>
      </div>

      <ScrollArea className="h-64">
        <div className="space-y-2 pr-2">
          {jobs.map((job) => {
            const segments = job.result?.segments ?? job.segments ?? []
            const result = job.result
            const hasOosMean = Number.isFinite(result?.oos_mean_value)
            const hasOosStd = Number.isFinite(result?.oos_std_value)

            // G-04: 收集所有段的曲线用于汇总
            const hasSegCharts = segments.some((s) => getSegCurves(s) !== null)

            return (
              <div key={job.job_id}>
                {/* F-03 修复 (2026-07-21): flex 包裹 JobCard 与取消按钮同行;
                    RUNNING/PENDING 渲染取消按钮, confirm 后回调; 终态不渲染 */}
                <div className="flex items-start gap-1">
                  <div className="min-w-0 flex-1">
                    <JobCard
                      job={{ job_manifest: job.job_manifest, research_only: job.research_only, diagnostic_only: job.diagnostic_only, risk_engine_bypass: job.risk_engine_bypass, job_id: job.job_id, status: job.status, progress: job.progress, symbol: job.symbol, strategy_id: job.strategy_id, error: job.error }}
                      active={active === job.job_id}
                      onClick={() => onActiveChange(active === job.job_id ? null : job.job_id)}
                    />
                  </div>
                  {onCancel && (job.status === 'RUNNING' || job.status === 'PENDING') && (
                    <Button
                      variant="ghost"
                      size="sm"
                      aria-label="取消任务"
                      className="h-6 w-6 shrink-0 p-0 text-muted-foreground hover:text-destructive"
                      onClick={() => {
                        void (async () => {
                          const ok = await confirm({
                            title: '取消 Walk-Forward 任务',
                            message: `确认取消任务 ${job.job_id.slice(0, 10)}…？`,
                            confirmLabel: '取消任务',
                            variant: 'destructive',
                          })
                          if (ok) onCancel(job.job_id)
                        })()
                      }}
                    >
                      <XCircle className="h-3.5 w-3.5" />
                    </Button>
                  )}
                </div>
                {active === job.job_id && (
                  <div className="ml-1 border-l-2 border-muted pl-3 mt-1 space-y-2">
                    <p className="text-xs text-muted-foreground">{manifestLabel(job)}</p>
                    {(hasOosMean || hasOosStd) && (
                      <div data-testid="wf-oos-summary" className="flex items-center gap-3 text-[var(--bt-font-sm)] text-muted-foreground">
                        {hasOosMean && <span>样本外均值 <span className="font-mono text-foreground">{result!.oos_mean_value.toFixed(4)}</span></span>}
                        {hasOosStd && <span>样本外标准差 <span className="font-mono text-foreground">{result!.oos_std_value.toFixed(4)}</span></span>}
                      </div>
                    )}

                    {/* G-04: 分段权益曲线对比图 */}
                    {hasSegCharts && segments.map((seg, idx) => {
                      const curves = getSegCurves(seg)
                      if (!curves) return null
                      const isRet = computeReturn(curves.is)
                      const oosRet = computeReturn(curves.oos)
                      return (
                        <div key={idx} data-testid={`wf-segment-chart-${idx}`} className="rounded border p-2">
                          <EChartsWrapper
                            option={buildSegmentOption(curves)}
                            style={{ height: 'var(--bt-chart-h, 300px)' }}
                            aria-label="Walk-forward 段权益曲线图: 实线为 IS 样本内, 虚线为 OOS 样本外"
                          />
                          <div className="mt-1 flex justify-between text-xs text-muted-foreground">
                            <span>IS {seg.is_start ?? '?'} ~ {seg.is_end ?? '?'} {formatReturn(isRet)}</span>
                            <span>OOS {seg.oos_start ?? '?'} ~ {seg.oos_end ?? '?'} {formatReturn(oosRet)}</span>
                          </div>
                        </div>
                      )
                    })}

                    {/* G-04: 汇总对比图 */}
                    {(() => {
                      const summaryOpt = buildSummaryOption(segments)
                      return summaryOpt ? (
                        <div data-testid="wf-summary-chart" className="rounded border p-2">
                          <div className="mb-1 text-xs font-semibold">IS vs OOS 汇总对比</div>
                          <EChartsWrapper
                            option={summaryOpt}
                            style={{ height: 'var(--bt-chart-h, 300px)' }}
                            aria-label="Walk-forward 汇总图: 各段 IS 与 OOS 收益率对比"
                          />
                        </div>
                      ) : null
                    })()}

                    {segments.length > 0 ? (
                      <SegmentTable segments={segments} />
                    ) : (
                      <EmptyState title="暂无段数据" description="任务完成后将展示段级明细" />
                    )}
                  </div>
                )}
              </div>
            )
          })}
        </div>
      </ScrollArea>
      <CancelConfirmDialog />
    </div>
  )
}