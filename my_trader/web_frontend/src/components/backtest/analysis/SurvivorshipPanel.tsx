import { useState, useEffect } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Loader2, AlertCircle, RefreshCw, ShieldCheck, ShieldAlert } from 'lucide-react'
import { runSurvivorshipCheck } from '../shared/backtestApi'
import { toast } from 'sonner'

/**
 * Stage 2 (2026-07-21): 幸存者偏差检查面板.
 *
 * 接入后端 POST /api/backtest/survivorship/{job_id} 端点 (extras.py:5358),
 * 该端点调用 _backtest_helpers.check_survivorship_bias 检查标的在回测期间是否存续
 * (上市日期 vs start_date / 退市日期 vs end_date).
 *
 * 后端返回结构:
 *   { job_id, survivorship: SurvivorshipResult }
 * SurvivorshipResult.status: 'ok' | 'warning' | 'error' | 'not_applicable'
 *   - ok: 标的存续正常, survivorship_bias_risk=false
 *   - warning: 存在幸存者偏差风险 (如退市日期早于回测结束日), warnings 列出原因
 *   - error: start_date/end_date 格式无效或符号解析失败, reason 给出原因
 *   - not_applicable: 非 A 股标的, reason 给出原因
 */

// 类型上移至 shared/backtestApi.ts（F2 收敛）；此处 re-export 保持既有导入兼容
export type { SurvivorshipResult } from '../shared/backtestApi'
import type { SurvivorshipResult } from '../shared/backtestApi'

interface SurvivorshipPanelProps {
  /** 回测 job_id; 为空时展示占位提示 */
  jobId: string | null | undefined
}

export function SurvivorshipPanel({ jobId }: SurvivorshipPanelProps) {
  const [loading, setLoading] = useState(false)
  const [result, setResult] = useState<SurvivorshipResult | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [reloadToken, setReloadToken] = useState(0)

  useEffect(() => {
    if (!jobId) return
    const controller = new AbortController()
    let mounted = true
    ;(async () => {
      if (!mounted) return
      setLoading(true)
      setError(null)
      setResult(null)
      try {
        const { ok, data, status } = await runSurvivorshipCheck(jobId, controller.signal)
        if (!mounted) return
        if (!ok) {
          const detail =
            (data as unknown as { detail?: string } | null)?.detail ?? `HTTP ${status}`
          throw new Error(detail)
        }
        if (!data?.survivorship) {
          throw new Error('响应格式异常')
        }
        setResult(data.survivorship)
        setLoading(false)
      } catch (e: unknown) {
        if (!mounted) return
        if (e instanceof DOMException && e.name === 'AbortError') return
        const msg = e instanceof Error ? e.message : String(e)
        setError(msg)
        toast.error(`幸存者偏差检查失败: ${msg}`)
        setLoading(false)
      }
    })()
    return () => {
      mounted = false
      controller.abort()
    }
  }, [jobId, reloadToken])

  if (!jobId) {
    return (
      <Card data-testid="survivorship-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <ShieldCheck className="h-3 w-3" />
            幸存者偏差检查
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] flex-col items-center justify-center gap-2 text-sm text-muted-foreground">
            <AlertCircle className="h-5 w-5" />
            <span>选择回测任务后进行幸存者偏差检查</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (loading && !result) {
    return (
      <Card data-testid="survivorship-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <ShieldCheck className="h-3 w-3" />
            幸存者偏差检查
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] items-center justify-center gap-2 text-sm text-muted-foreground">
            <Loader2 className="h-4 w-4 animate-spin" />
            <span>正在检查幸存者偏差…</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (error) {
    return (
      <Card data-testid="survivorship-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <ShieldCheck className="h-3 w-3" />
            幸存者偏差检查
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] flex-col items-center justify-center gap-2 text-sm text-amber-600 dark:text-amber-400">
            <AlertCircle className="h-5 w-5" />
            <span>{error}</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (!result) {
    return null
  }

  const { status, reason, warnings, survivorship_bias_risk, ipo_date, delist_date } = result

  const isWarning = status === 'warning' || (survivorship_bias_risk ?? false)
  const isError = status === 'error'
  const isNotApplicable = status === 'not_applicable'

  const interpretation = isError
    ? `检查失败: ${reason ?? '未知错误'}`
    : isNotApplicable
      ? reason ?? '当前标的不适用幸存者偏差检查'
      : isWarning
        ? '存在幸存者偏差风险: 回测期间标的可能未上市或已退市, 回测结果可能存在存续偏差.'
        : '无明显幸存者偏差风险: 标的在回测期间正常存续.'

  return (
    <Card data-testid="survivorship-panel">
      <CardHeader className="pb-2">
        <CardTitle className="text-xs flex items-center gap-1.5">
          {isWarning || isError ? (
            <ShieldAlert className="h-3 w-3" />
          ) : (
            <ShieldCheck className="h-3 w-3" />
          )}
          幸存者偏差检查
        </CardTitle>
      </CardHeader>
      <CardContent>
        <div className="grid grid-cols-2 gap-2 text-xs tabular-nums sm:grid-cols-3">
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">检查状态</span>
            <div
              className={`font-mono font-semibold ${
                isWarning || isError
                  ? 'text-down'
                  : isNotApplicable
                    ? 'text-muted-foreground'
                    : 'text-up'
              }`}
            >
              {status === 'ok'
                ? '正常'
                : status === 'warning'
                  ? '有风险'
                  : status === 'error'
                    ? '错误'
                    : '不适用'}
            </div>
          </div>
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">上市日期</span>
            <div className="font-mono font-semibold">{ipo_date ?? '—'}</div>
          </div>
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">退市日期</span>
            <div className="font-mono font-semibold">
              {delist_date === null || delist_date === undefined ? '未退市' : delist_date}
            </div>
          </div>
        </div>

        {/* P1-3 修复: 统一使用 text-xs (默认 12px, ≥11px) */}
        <div
          className={`mt-3 rounded border p-2 text-xs leading-relaxed ${
            isWarning || isError
              ? 'border-amber-500/30 bg-amber-500/5 text-amber-700 dark:text-amber-300'
              : 'bg-muted/20'
          }`}
        >
          {interpretation}
        </div>

        {warnings && warnings.length > 0 && (
          <ul className="mt-2 list-disc space-y-1 pl-5 text-xs text-amber-700 dark:text-amber-300">
            {warnings.map((w, i) => (
              <li key={i}>{w}</li>
            ))}
          </ul>
        )}

        <div className="mt-2 flex justify-end">
          <Button
            variant="outline"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={() => setReloadToken((t) => t + 1)}
            disabled={loading}
            data-testid="survivorship-refresh"
          >
            <RefreshCw className="mr-1 h-3 w-3" />
            重新检查
          </Button>
        </div>
      </CardContent>
    </Card>
  )
}
