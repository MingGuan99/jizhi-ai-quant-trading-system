import { useState, useEffect } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { FlaskConical, Loader2, AlertCircle, RefreshCw, CheckCircle2, XCircle } from 'lucide-react'
import { runStatisticalTests } from '../shared/backtestApi'
import { toast } from 'sonner'
import { cn } from '@/lib/utils'

// 类型上移至 shared/backtestApi.ts（F2 收敛）；此处 re-export 保持既有导入兼容
export type {
  TTestResult,
  SharpeBootstrapResult,
  StatisticalTestsData,
  StatisticalTestsResponse,
} from '../shared/backtestApi'
import type { StatisticalTestsResponse } from '../shared/backtestApi'

interface StatisticalTestsPanelProps {
  /** 回测 job_id */
  jobId: string
  /** 是否默认折叠展示（默认展开） */
  defaultExpanded?: boolean
}

function isErrorResult(result: unknown): result is { error: string } {
  return typeof result === 'object' && result !== null && 'error' in result
}

function Metric({
  label,
  value,
  className,
}: {
  label: string
  value: React.ReactNode
  className?: string
}) {
  return (
    <div className={cn('rounded bg-muted/20 px-2 py-1.5', className)}>
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-mono text-xs font-semibold tabular-nums">{value}</div>
    </div>
  )
}

function SignificanceBadge({ significant }: { significant: boolean }) {
  return significant ? (
    <span className="inline-flex items-center gap-1 rounded bg-emerald-100 px-1.5 py-0.5 text-xs font-medium text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-400">
      <CheckCircle2 className="h-3 w-3" />
      5% 水平显著
    </span>
  ) : (
    <span className="inline-flex items-center gap-1 rounded bg-muted px-1.5 py-0.5 text-xs font-medium text-muted-foreground">
      <XCircle className="h-3 w-3" />
      不显著
    </span>
  )
}

function SharpeInterpretation({ lower, upper }: { lower: number; upper: number }) {
  if (lower > 0) {
    return (
      <span className="text-xs text-emerald-600 dark:text-emerald-400">
        95% CI 完全大于 0，夏普比率大概率显著为正。
      </span>
    )
  }
  if (upper < 0) {
    return (
      <span className="text-xs text-destructive">
        95% CI 完全小于 0，夏普比率大概率显著为负。
      </span>
    )
  }
  return (
    <span className="text-xs text-muted-foreground">
      95% CI 跨越 0，尚不能断定夏普比率显著异于 0。
    </span>
  )
}

/**
 * 统计检验面板：对已完成回测任务展示 t-test 与 bootstrap Sharpe 置信区间。
 *
 * 调用 POST /api/backtest/statistical_tests/{job_id}，渲染如下内容：
 * - 单笔交易 PnL 的单样本 t-test（H0: mean=0）
 * - 基于日收益 bootstrap 的 Sharpe Ratio 95% 置信区间
 */
export function StatisticalTestsPanel({ jobId, defaultExpanded = true }: StatisticalTestsPanelProps) {
  const [loading, setLoading] = useState(false)
  const [data, setData] = useState<StatisticalTestsResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [expanded, setExpanded] = useState(defaultExpanded)
  const [reloadToken, setReloadToken] = useState(0)

  useEffect(() => {
    if (!jobId) return
    const controller = new AbortController()
    let mounted = true
    ;(async () => {
      if (!mounted) return
      setLoading(true)
      setError(null)
      try {
        const res = await runStatisticalTests(jobId, controller.signal)
        if (!mounted) return
        if (!res.ok) {
          const msg =
            res.status === 404
              ? '任务不存在或无结果'
              : res.status === 403
                ? '需要管理员权限'
                : `请求失败 (HTTP ${res.status})`
          setError(msg)
          toast.error(`统计检验失败: ${msg}`)
          setLoading(false)
          return
        }
        setData(res.data)
        setLoading(false)
      } catch (e: unknown) {
        if (!mounted) return
        if (e instanceof DOMException && e.name === 'AbortError') return
        const msg = e instanceof Error ? e.message : String(e)
        setError(msg)
        toast.error(`统计检验失败: ${msg}`)
        setLoading(false)
      }
    })()
    return () => {
      mounted = false
      controller.abort()
    }
  }, [jobId, reloadToken])

  const tTest = data?.statistical_tests?.t_test
  const sharpe = data?.statistical_tests?.sharpe_bootstrap

  return (
    <Card data-testid="statistical-tests-panel">
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center justify-between text-xs">
          <div className="flex items-center gap-1.5">
            <FlaskConical className="h-3.5 w-3.5 text-primary" />
            统计检验
          </div>
          <div className="flex items-center gap-1">
            <Button
              variant="ghost"
              size="sm"
              className="h-6 px-1.5 text-xs"
              onClick={() => setReloadToken((t) => t + 1)}
              disabled={loading}
              aria-label="刷新统计检验"
            >
              <RefreshCw className={cn('h-3 w-3', loading && 'animate-spin')} />
            </Button>
            <Button
              variant="ghost"
              size="sm"
              className="h-6 px-1.5 text-xs"
              onClick={() => setExpanded((v) => !v)}
              aria-expanded={expanded}
              aria-label={expanded ? '折叠' : '展开'}
            >
              {expanded ? '折叠' : '展开'}
            </Button>
          </div>
        </CardTitle>
      </CardHeader>
      {expanded && (
        <CardContent>
          {loading && (
            <div className="flex min-h-[120px] items-center justify-center gap-2 text-xs text-muted-foreground">
              <Loader2 className="h-4 w-4 animate-spin" />
              正在计算统计检验…
            </div>
          )}

          {!loading && error && (
            <div className="flex items-start gap-2 rounded border border-destructive/20 bg-destructive/5 p-3 text-xs text-destructive">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <div className="space-y-1">
                <div className="font-medium">统计检验失败</div>
                <div className="font-mono opacity-90">{error}</div>
              </div>
            </div>
          )}

          {!loading && !error && !data && (
            <div className="flex min-h-[120px] flex-col items-center justify-center gap-2 rounded border text-xs text-muted-foreground">
              <FlaskConical className="h-5 w-5" />
              <span>暂无统计检验数据</span>
            </div>
          )}

          {!loading && data && (
            <div className="space-y-4">
              {/* t-test */}
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <div className="text-xs font-medium">单笔交易 PnL t-test</div>
                  {tTest && !isErrorResult(tTest) && (
                    <SignificanceBadge significant={tTest.significant_at_5pct} />
                  )}
                </div>
                {tTest && !isErrorResult(tTest) ? (
                  <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
                    <Metric label="t 统计量" value={tTest.t_statistic.toFixed(4)} />
                    <Metric label="p 值" value={tTest.p_value.toFixed(4)} />
                    <Metric label="平均 PnL" value={tTest.mean_pnl.toFixed(4)} />
                    <Metric label="PnL 标准差" value={tTest.std_pnl.toFixed(4)} />
                    <Metric label="交易笔数" value={tTest.n_trades} />
                    <Metric
                      label="结论"
                      value={
                        tTest.significant_at_5pct ? (
                          <span className="text-emerald-600 dark:text-emerald-400">拒绝 H0</span>
                        ) : (
                          <span className="text-muted-foreground">不拒绝 H0</span>
                        )
                      }
                    />
                  </div>
                ) : (
                  <div className="rounded border border-dashed p-2 text-xs text-muted-foreground">
                    {isErrorResult(tTest)
                      ? `t-test 不可用：${tTest.error}`
                      : 't-test 数据缺失'}
                  </div>
                )}
              </div>

              {/* Bootstrap Sharpe CI */}
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <div className="text-xs font-medium">Bootstrap Sharpe 95% CI</div>
                </div>
                {sharpe && !isErrorResult(sharpe) ? (
                  <div className="space-y-2">
                    <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
                      <Metric label="CI 下限" value={sharpe.ci_95_lower.toFixed(4)} />
                      <Metric label="CI 上限" value={sharpe.ci_95_upper.toFixed(4)} />
                      <Metric label="均值 Sharpe" value={sharpe.mean_sharpe.toFixed(4)} />
                      <Metric label="Bootstrap 次数" value={sharpe.n_bootstrap} />
                      <Metric label="日收益样本数" value={sharpe.n_daily_returns} />
                    </div>
                    <SharpeInterpretation lower={sharpe.ci_95_lower} upper={sharpe.ci_95_upper} />
                  </div>
                ) : (
                  <div className="rounded border border-dashed p-2 text-xs text-muted-foreground">
                    {isErrorResult(sharpe)
                      ? `Bootstrap 不可用：${sharpe.error}`
                      : 'Bootstrap Sharpe CI 数据缺失'}
                  </div>
                )}
              </div>
            </div>
          )}
        </CardContent>
      )}
    </Card>
  )
}
