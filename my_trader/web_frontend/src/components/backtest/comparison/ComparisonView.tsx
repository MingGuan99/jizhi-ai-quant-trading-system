import { useEffect, useMemo, useState } from 'react'
import { X } from 'lucide-react'
import { comparisonLabel, manifestLabel } from '../shared/backtestManifest'
import { compareBacktests } from '../shared/backtestApi'
import type { CompareBacktestsResponse } from '../shared/backtestApi'
import { normalizeTimestamp } from '@/lib/format'
import { Button } from '@/components/ui/button'
import type { BacktestResult, BacktestJob } from '../shared/types'
import { VersionTimeline } from './VersionTimeline'
import { EquityOverlayChart } from './EquityOverlayChart'
import { SignificanceMatrix } from './SignificanceMatrix'
import { CorrelationMatrix } from './CorrelationMatrix'

// T-P3-3 (2026-07-24): 显著性矩阵 / 相关性矩阵 / 权益叠加图抽为同域子组件
// (各自连数据获取逻辑整体迁移, DOM/testid 不变), 本装配根只保留:
// 指标对比表、对比摘要卡、参数差异表、版本时间线. compare-summary-card
// 留在本文件, N-P3-2 棘轮断言位置不变.

export interface ComparisonViewProps {
  jobIds: string[]
  results: BacktestResult[]
  onClose: () => void
  /** 可选: 每个 jobId 对应的参数字典，用于参数差异对比 */
  jobParameters?: Record<string, Record<string, unknown>>
  /** 可选: 所有任务列表，用于版本时间线展示 */
  jobs?: BacktestJob[]
  /** 可选: 当前策略 ID，用于版本时间线过滤 */
  strategyId?: string
  /** 可选: 选择任务回调，用于版本时间线 */
  onSelectJobs?: (jobIds: string[]) => void
}

// 指标行：key 直接对应后端 result.metrics 字段（权威源）。
// HIGH-05 修复 (2026-07-16): 前 3 行 key 名与后端 _backtest_helpers.compute_metrics_manual
// 输出对齐 (total_return_pct / annualized_return_pct / max_drawdown_pct, 均为 0-100 量级),
// format 改为 `${v.toFixed(2)}%` (后端已 *100, 不再前端 *100). 此前 key 缺 _pct 后缀导致
// 恒显示 '-', 即便改 key 旧 format (v*100) 会把 0-100 再 *100 → 10000% 错误数值.
// win_rate_pct 后端输出 0-100, format 直接 toFixed(1)%.
const METRIC_ROWS = [
  { key: 'total_return_pct', label: '累计收益', format: (v: number) => `${v.toFixed(2)}%` },
  { key: 'annualized_return_pct', label: '年化收益', format: (v: number) => `${v.toFixed(2)}%` },
  { key: 'max_drawdown_pct', label: '最大回撤', format: (v: number) => `${v.toFixed(2)}%` },
  { key: 'sharpe_ratio', label: 'Sharpe', format: (v: number) => v?.toFixed(3) ?? '-' },
  { key: 'sortino_ratio', label: 'Sortino', format: (v: number) => v?.toFixed(3) ?? '-' },
  { key: 'calmar_ratio', label: 'Calmar', format: (v: number) => v?.toFixed(3) ?? '-' },
  { key: 'total_trades', label: '总交易', format: (v: number) => v?.toString() ?? '-' },
  { key: 'win_rate_pct', label: '胜率', format: (v: number) => `${v.toFixed(1)}%` },
]

// F3 修复 (2026-07-18): 区间日期格式化为零填充 YYYY-MM-DD (Asia/Shanghai 时区).
// zh-CN toLocaleDateString 默认输出 "2024/1/1" (斜杠+不补零), 用 formatToParts
// 手工拼 `${y}-${m}-${d}` 保证区间列表可读且测试可断言.
function fmtRangeDate(ms: number): string {
  const parts = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(new Date(ms))
  const y = parts.find((p) => p.type === 'year')?.value ?? ''
  const m = parts.find((p) => p.type === 'month')?.value ?? ''
  const d = parts.find((p) => p.type === 'day')?.value ?? ''
  return `${y}-${m}-${d}`
}

export function ComparisonView({ jobIds, results, onClose, jobParameters, jobs, strategyId, onSelectJobs }: ComparisonViewProps) {
  // LOW-36 修复 (2026-07-16): 按 jobIds 对齐列, 缺失结果显示"加载失败"占位, 不静默丢列.
  // 上游 handleCompareJobs 已用 Promise.allSettled, 但 filter 掉 rejected/空数据后
  // results.length 可能 < jobIds.length, 列错位且用户不知哪列失败. 此处按 jobId 反查
  // result, 找不到的列渲染"加载失败", 保留列对齐与失败可见性.
  // 性能审计 (2026-07-18): columns 包 useMemo, 避免每次 render 重建打断下游 memo 链.
  const columns = useMemo(
    () =>
      jobIds.map((jid) => ({
        jobId: jid,
        result: results.find((x) => x.job_id === jid),
      })),
    [jobIds, results],
  )

  // F3 修复 (2026-07-18): 对比区间对齐校验 — 每个列 result 的 equity_curve
  // 首末元素 time (normalizeTimestamp 归一为 ms) 构成 [start,end] 区间.
  // ≥2 个有效 result 且任一 start/end 不同时, 指标/相关性对比口径不一致,
  // 结论可能失真, 顶部渲染黄色警告 banner; 区间完全一致或有效曲线 <2 时不显示.
  const alignment = useMemo(() => {
    const ranges = jobIds.map((jid) => {
      const result = results.find((x) => x.job_id === jid)
      const curve = result?.equity_curve
      if (!curve || curve.length === 0) return null
      const start = normalizeTimestamp(curve[0].time)
      const end = normalizeTimestamp(curve[curve.length - 1].time)
      // normalizeTimestamp 对非法输入归一为 0, 视为无效区间不参与对齐判断
      if (start <= 0 || end <= 0) return null
      return { jobId: jid, start, end }
    })
    const valid = ranges.filter((r): r is { jobId: string; start: number; end: number } => r !== null)
    const aligned =
      valid.length < 2 || valid.every((r) => r.start === valid[0].start && r.end === valid[0].end)
    return { aligned, ranges }
  }, [jobIds, results])

  // 参数差异分析
  const paramKeys = useMemo(() => {
    if (!jobParameters) return []
    const keys = new Set<string>()
    for (const params of Object.values(jobParameters)) {
      for (const k of Object.keys(params ?? {})) {
        keys.add(k)
      }
    }
    return Array.from(keys).sort()
  }, [jobParameters])

  const paramValues = useMemo(() => {
    const map: Record<string, Record<string, unknown>> = {}
    for (const key of paramKeys) {
      map[key] = {}
      for (const jid of jobIds) {
        map[key][jid] = jobParameters?.[jid]?.[key] ?? undefined
      }
    }
    return map
  }, [paramKeys, jobIds, jobParameters])

  // 判断参数是否有差异
  const hasParamDiff = useMemo(() => {
    if (!jobParameters || paramKeys.length === 0) return false
    for (const key of paramKeys) {
      const vals = jobIds.map((jid) => jobParameters[jid]?.[key])
      const first = vals[0]
      if (vals.some((v) => JSON.stringify(v) !== JSON.stringify(first))) return true
    }
    return false
  }, [jobParameters, paramKeys, jobIds])

  // P2: 对比摘要数据获取 — 接入此前未使用的 /api/backtest/compare 端点
  const [compareSummary, setCompareSummary] = useState<{
    error: string | null
    differences?: Record<string, unknown>
    comparisons: CompareBacktestsResponse['comparisons']
  } | null>(null)

  useEffect(() => {
    if (jobIds.length < 2) return
    let cancelled = false
    compareBacktests(jobIds)
      .then((resp) => {
        if (cancelled) return
        const data = resp.data
        if (!data?.comparisons) {
          setCompareSummary({ error: '请求失败', comparisons: [] })
          return
        }
        setCompareSummary({ error: null, comparisons: data.comparisons, differences: data.comparison_differences })
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setCompareSummary({
          error: e instanceof Error ? e.message : String(e),
          comparisons: [],
        })
      })
    return () => {
      cancelled = true
    }
  }, [jobIds])

  if (jobIds.length === 0) {
    return (
      <div className="flex h-48 items-center justify-center rounded-md border border-dashed text-xs text-muted-foreground">
        选择任务进行对比
      </div>
    )
  }

  return (
    <div className="overflow-x-auto">
      {/* 集成走查修复 (2026-07-18) + P0-2: onClose 此前传入即闲置, 顶部补显式退出按钮.
          F3: 对比区间不一致警告 banner (黄色系, 与参数差异高亮同色系),
          仅 ≥2 个有效区间且不完全一致时渲染; role=alert 使屏幕阅读器可感知 */}
      <div className="mb-2 flex items-center justify-between">
        <div>
          <span className="text-xs font-medium text-muted-foreground">对比 {jobIds.length} 个任务</span>
          {/* E-P2-14: 明示对比指标来源 */}
          <p className="mt-0.5 text-[var(--bt-font-xs)] text-muted-foreground">
            对比指标以本地拉取的完整结果为准
          </p>
        </div>
        <Button variant="ghost" size="sm" aria-label="退出对比" onClick={onClose}>
          <X className="h-3.5 w-3.5" />
          退出对比
        </Button>
      </div>
      {!alignment.aligned && (
        <div role="alert" className="mb-3 rounded-md border border-yellow-300 bg-yellow-100 px-3 py-2 text-xs text-yellow-900 dark:border-yellow-800 dark:bg-yellow-950/30 dark:text-yellow-200">
          <div className="font-medium">对比区间不一致，结论可能失真</div>
          <ul className="mt-1 space-y-0.5">
            {alignment.ranges.map((r) =>
              r ? (
                <li key={r.jobId} className="font-mono">
                  {r.jobId}: {fmtRangeDate(r.start)} ~ {fmtRangeDate(r.end)}
                </li>
              ) : null,
            )}
          </ul>
        </div>
      )}
      <p role="status" className="mb-2 text-xs text-muted-foreground">{comparisonLabel(compareSummary?.differences)}</p>
      <table className="w-full text-xs">
        <thead>
          <tr className="border-b">
            <th className="px-3 py-2 text-left font-medium text-muted-foreground">指标</th>
            {columns.map(({ jobId, result: _result }) => (
              <th key={jobId} className="px-3 py-2 text-right font-medium text-muted-foreground">
                <span className="font-mono" title={jobId}>
                  {jobId.length > 10 ? `${jobId.slice(0, 10)}...` : jobId}
                </span>
                <p className="font-normal">{_result ? manifestLabel(_result) : '结果未提供'}</p>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {METRIC_ROWS.map((row) => (
            <tr key={row.key} className="border-b last:border-0 hover:bg-muted/30">
              <td className="px-3 py-2 text-muted-foreground">{row.label}</td>
              {columns.map(({ jobId, result }) => {
                // LOW-36: 加载失败的列显示"加载失败"占位, 不静默丢弃
                if (!result) {
                  return (
                    <td key={jobId} className="px-3 py-2 text-right font-mono text-muted-foreground">
                      加载失败
                    </td>
                  )
                }
                // 改读后端 metrics 权威源（computeStats 从不写 result.stats，旧实现读不到值）
                const val = result.metrics?.[row.key]
                // FE-13 修复 (2026-07-17-R2): 旧守卫 `val != null` 漏过 NaN/Infinity
                // (NaN != null 为 true), 走入 row.format(NaN) → `${NaN.toFixed(2)}%`
                // = "NaN%" 脏 UI. 来源: 后端空回测 (0 交易日 → total_return_pct=0/0=NaN),
                // 0 方差 (sharpe_ratio=NaN), 极端市场数据. 改用 Number.isFinite 守卫,
                // 同时挡住 null/undefined (旧 != null 已挡) 与 NaN/Infinity (新挡).
                return (
                  <td key={jobId} className="px-3 py-2 text-right font-mono">
                    {Number.isFinite(val) ? row.format(val as number) : '-'}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>

      {/* R7/F-03 (2026-07-25 实测): 后端对比摘要不可用时的显式占位。
          旧行为：端点失败/无数据时摘要卡整块静默缺失，用户无从区分「没有差异」与「加载失败」 */}
      {compareSummary && compareSummary.comparisons.length === 0 && (
        <div
          className="mt-4 rounded-md border border-dashed px-3 py-2 text-[var(--bt-font-xs)] text-muted-foreground"
          data-testid="compare-summary-unavailable"
        >
          对比摘要不可用（{compareSummary.error ?? '端点未返回数据'}）——上方指标表与叠加曲线基于本地拉取的完整结果。
        </div>
      )}

      {/* 参数差异表格 */}
      {compareSummary?.comparisons && compareSummary.comparisons.length > 0 && (
        <div className="mt-4">
          <div className="mb-1.5 text-[var(--bt-font-base)] font-semibold text-muted-foreground">对比摘要</div>
          <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
            {compareSummary.comparisons.map((c) => (
              <div key={c.job_id} className="rounded border px-3 py-2 text-xs" data-testid="compare-summary-card">
                <div className="font-mono text-[var(--bt-font-sm)]" title={c.job_id}>
                  {c.job_id.length > 10 ? `${c.job_id.slice(0, 10)}...` : c.job_id}
                </div>
                <div className="text-muted-foreground">标的: {c.summary.symbol || '-'}</div>
                {c.summary.strategy_id ? (
                  <div className="text-muted-foreground">策略: {c.summary.strategy_id}</div>
                ) : null}
                <div className="text-muted-foreground">交易数: {c.summary.trades}</div>
                {c.summary.total_return_pct != null && (
                  <div className="text-muted-foreground">收益: {Number(c.summary.total_return_pct).toFixed(2)}%</div>
                )}
                {c.summary.max_drawdown_pct != null && (
                  <div className="text-muted-foreground">回撤: {Number(c.summary.max_drawdown_pct).toFixed(2)}%</div>
                )}
                {c.summary.sharpe_ratio != null && (
                  <div className="text-muted-foreground">Sharpe: {Number(c.summary.sharpe_ratio).toFixed(2)}</div>
                )}
              </div>
            ))}
          </div>
        </div>
      )}

      {jobParameters && paramKeys.length > 0 && (
        <div className="mt-4">
          <div className="mb-1.5 text-[var(--bt-font-base)] font-semibold text-muted-foreground">参数差异</div>
          {hasParamDiff ? (
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b">
                  <th className="px-3 py-2 text-left font-medium text-muted-foreground">参数名</th>
                  {columns.map(({ jobId }) => (
                    <th key={jobId} className="px-3 py-2 text-right font-medium text-muted-foreground">
                      <span className="font-mono" title={jobId}>
                        {jobId.length > 10 ? `${jobId.slice(0, 10)}...` : jobId}
                      </span>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {paramKeys.map((key) => {
                  const vals = jobIds.map((jid) => paramValues[key]?.[jid])
                  const firstVal = vals[0]
                  const allSame = vals.every((v) => JSON.stringify(v) === JSON.stringify(firstVal))
                  return (
                    <tr key={key} className="border-b last:border-0 hover:bg-muted/30">
                      <td className="px-3 py-2 font-mono text-muted-foreground">{key}</td>
                      {vals.map((val, idx) => (
                        <td
                          key={jobIds[idx]}
                          className={`px-3 py-2 text-right font-mono ${!allSame ? 'bg-yellow-100 dark:bg-yellow-950/30' : ''}`}
                        >
                          {val != null ? String(val) : '-'}
                        </td>
                      ))}
                    </tr>
                  )
                })}
              </tbody>
            </table>
          ) : (
            <div className="rounded border px-3 py-4 text-center text-xs text-muted-foreground">
              所有参数相同
            </div>
          )}
        </div>
      )}

      {/* P1-2: 权益曲线叠加图 (T-P3-3 抽为子组件, 内部自营 option 构建) */}
      <EquityOverlayChart results={results} />

      {/* P1-3: 统计显著性检验 (T-P3-3 抽为子组件, 内部自营数据获取) */}
      <SignificanceMatrix jobIds={jobIds} />

      {/* FE-07: 策略版本时间线 */}
      {jobs && strategyId && onSelectJobs && (
        <div className="mt-4">
          <VersionTimeline
            jobs={jobs}
            strategyId={strategyId}
            onSelectJobs={onSelectJobs}
          />
        </div>
      )}

      {/* G-10 P2: 相关性矩阵 (T-P3-3 抽为子组件, 内部自营 method 切换与数据获取) */}
      <CorrelationMatrix jobIds={jobIds} />
    </div>
  )
}
