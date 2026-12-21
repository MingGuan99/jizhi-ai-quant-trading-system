import { useState, useEffect } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { AlertTriangle, GitCompare } from 'lucide-react'
import { getBaselineCompare } from '../shared/backtestApi'
import type { BaselineCompareResponse } from '../shared/backtestApi'

interface BaselineComparePanelProps {
  jobId: string
}

const GRADE_VARIANT: Record<string, 'success' | 'warning' | 'destructive'> = {
  A: 'success',
  B: 'warning',
  C: 'destructive',
}

function gradeVariant(grade: string): 'success' | 'warning' | 'destructive' {
  return GRADE_VARIANT[grade] ?? 'destructive'
}

function fmtNum(value: number | undefined | null, digits = 4): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return value.toFixed(digits)
}

/**
 * FE-17 (P2): BaselineComparePanel
 *
 * 调用 `GET /api/backtest/baseline/compare/{job_id}` 渲染基线对比详情：
 * - 综合评级 Badge (A/B/C)
 * - 整体退化标记
 * - 各指标值 / 评级 / 基线 / delta_pct / 单项退化标记
 *
 * 防竞态: 用 AbortController + mounted ref, 切换 job 时旧请求被 abort,
 * unmount 后不 setState (与 BaselineTrendPanel cancelled 旗标等价模式).
 *
 * 安全: 全部走 React JSX 默认 escape, 无 dangerouslySetInnerHTML. delta_pct
 * 的色标由条件 className 决定, 不与服务端字符串拼合 HTML.
 */
const LOW_IS_BETTER_METRICS = new Set(['max_drawdown_pct'])

export function BaselineComparePanel({ jobId }: BaselineComparePanelProps) {
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [data, setData] = useState<BaselineCompareResponse | null>(null)

  useEffect(() => {
    const controller = new AbortController()
    let mounted = true
    setLoading(true)
    setError(null)
    getBaselineCompare(jobId, controller.signal)
      .then(({ data: payload, ok, status }) => {
        if (!mounted) return
        if (!ok) throw new Error(`HTTP ${status}`)
        // C-P2-7 / FE-17: backtestApi 经 fetchWithAuth；JSON 解析失败时 data=null，显式错误分支
        if (!payload) throw new Error('空响应')
        setData(payload)
        setLoading(false)
      })
      .catch((err: unknown) => {
        if (!mounted) return
        if (err instanceof DOMException && err.name === 'AbortError') return
        const msg = err instanceof Error ? err.message : String(err)
        setError(msg)
        setLoading(false)
      })
    return () => {
      mounted = false
      controller.abort()
    }
  }, [jobId])

  const renderContent = () => {
    if (loading) {
      return (
        <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
          加载中...
        </div>
      )
    }
    if (error) {
      return (
        <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
          加载失败: {error}
        </div>
      )
    }
    if (!data) return null
    if (!data.has_baseline) {
      return (
        <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
          暂无基线，请先在策略管理中设置基线任务
        </div>
      )
    }
    return (
      <div className="space-y-2">
        <div className="flex items-center gap-2 text-xs">
          <span className="text-muted-foreground">综合评级:</span>
          <Badge variant={gradeVariant(data.overall_grade)}>{data.overall_grade}</Badge>
          {data.degraded ? (
            <Badge variant="destructive" className="ml-1">
              <AlertTriangle className="mr-0.5 h-3 w-3" />
              检出退化
            </Badge>
          ) : (
            <Badge variant="success" className="ml-1">无退化</Badge>
          )}
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-[var(--bt-font-sm)] tabular-nums">
            <thead>
              <tr className="border-b text-left text-muted-foreground">
                <th className="py-1 pr-2 font-medium">指标</th>
                <th className="py-1 pr-2 font-medium text-right">当前值</th>
                <th className="py-1 pr-2 font-medium text-center">评级</th>
                <th className="py-1 pr-2 font-medium text-right">基线</th>
                <th className="py-1 pr-2 font-medium text-right">偏离 %</th>
                <th className="py-1 font-medium text-center">状态</th>
              </tr>
            </thead>
            <tbody>
              {data.comparisons.map((c) => {
                const higherIsBetter = !LOW_IS_BETTER_METRICS.has(c.metric)
                const delta = c.delta_pct
                const deltaSign = delta != null && delta > 0 ? '+' : ''
                const isGood =
                  delta != null && Number.isFinite(delta)
                    ? higherIsBetter
                      ? delta >= 0
                      : delta <= 0
                    : true
                return (
                  <tr key={c.metric} className="border-b border-border/30">
                    <td className="py-1 pr-2">{c.label}</td>
                    <td className="py-1 pr-2 text-right font-mono">{fmtNum(c.value, 2)}</td>
                    <td className="py-1 pr-2 text-center">
                      <Badge variant={gradeVariant(c.grade)} className="px-1 py-0 text-[var(--bt-font-xs)]">
                        {c.grade}
                      </Badge>
                    </td>
                    <td className="py-1 pr-2 text-right font-mono text-muted-foreground">
                      {fmtNum(c.baseline, 2)}
                    </td>
                    <td
                      className={
                        delta == null
                          ? 'py-1 pr-2 text-right font-mono text-muted-foreground'
                          : `py-1 pr-2 text-right font-mono ${isGood ? 'text-up' : 'text-down'}`
                      }
                    >
                      {delta == null || !Number.isFinite(delta)
                        ? '—'
                        : `${deltaSign}${delta.toFixed(2)}%`}
                    </td>
                    <td className="py-1 text-center">
                      {c.degraded ? (
                        <span className="text-down font-semibold">退化</span>
                      ) : c.baseline != null ? (
                        <span className="text-up">正常</span>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </div>
    )
  }

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center gap-2 text-sm">
          <GitCompare className="h-4 w-4" />
          基线对比详情
          {data?.baseline_job_id && (
            <span
              className="ml-auto font-mono text-[var(--bt-font-sm)] text-muted-foreground"
              title={data.baseline_job_id}
            >
              基线: {data.baseline_job_id.slice(0, 12)}…
            </span>
          )}
        </CardTitle>
      </CardHeader>
      <CardContent>{renderContent()}</CardContent>
    </Card>
  )
}
