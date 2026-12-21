import { useState, useEffect } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Loader2, AlertCircle, RefreshCw, Activity } from 'lucide-react'
import { runOverfittingAnalysis } from '../shared/backtestApi'
import type { OverfittingScores } from '../shared/backtestApi'
import { toast } from 'sonner'

interface OverfittingPanelProps {
  /** 回测 job_id；为空时展示占位提示 */
  jobId: string | null | undefined
}

function formatNumber(n: number | undefined, digits = 4): string {
  if (n === undefined || !Number.isFinite(n)) return '—'
  return n.toFixed(digits)
}

function Metric({
  label,
  value,
  highlight,
}: {
  label: string
  value: string
  highlight?: 'up' | 'down'
}) {
  return (
    <div className="rounded bg-muted/20 px-2 py-1.5">
      <span className="text-muted-foreground">{label}</span>
      <div
        className={`font-mono font-semibold ${
          highlight === 'down' ? 'text-down' : highlight === 'up' ? 'text-up' : ''
        }`}
      >
        {value}
      </div>
    </div>
  )
}

export function OverfittingPanel({ jobId }: OverfittingPanelProps) {
  const [loading, setLoading] = useState(false)
  const [scores, setScores] = useState<OverfittingScores | null>(null)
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
      setScores(null)
      try {
        const { ok, data, status } = await runOverfittingAnalysis(jobId, controller.signal)
        if (!mounted) return
        if (!ok) {
          const detail =
            (data as unknown as { detail?: string } | null)?.detail ?? `HTTP ${status}`
          throw new Error(detail)
        }
        if (!data?.overfitting) {
          throw new Error('响应格式异常')
        }
        setScores(data.overfitting)
        setLoading(false)
      } catch (e: unknown) {
        if (!mounted) return
        if (e instanceof DOMException && e.name === 'AbortError') return
        const msg = e instanceof Error ? e.message : String(e)
        setError(msg)
        toast.error(`过拟合检测失败: ${msg}`)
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
      <Card data-testid="overfitting-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <Activity className="h-3 w-3" />
            过拟合检测
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] flex-col items-center justify-center gap-2 text-sm text-muted-foreground">
            <AlertCircle className="h-5 w-5" />
            <span>选择回测任务后进行过拟合检测</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (loading && !scores) {
    return (
      <Card data-testid="overfitting-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <Activity className="h-3 w-3" />
            过拟合检测
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] items-center justify-center gap-2 text-sm text-muted-foreground">
            <Loader2 className="h-4 w-4 animate-spin" />
            <span>正在计算过拟合指标…</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (error || scores?.error) {
    return (
      <Card data-testid="overfitting-panel">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5">
            <Activity className="h-3 w-3" />
            过拟合检测
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex min-h-[120px] flex-col items-center justify-center gap-2 text-sm text-amber-600 dark:text-amber-400">
            <AlertCircle className="h-5 w-5" />
            <span>{error ?? scores?.error}</span>
          </div>
        </CardContent>
      </Card>
    )
  }

  if (!scores) {
    return null
  }

  // I1-107: scipy 缺失时后端返回 {error} 对象而非数值
  const dsrRaw = scores.deflated_sharpe_ratio
  const dsr = typeof dsrRaw === 'number' ? dsrRaw : 0
  const dsrUnavailable = typeof dsrRaw !== 'number'
  // I1-107: 同 dsr —— scipy 缺失时 psr 也是 {error} 对象
  const psrRaw = scores.probabilistic_sharpe_ratio
  const psr = typeof psrRaw === 'number' ? psrRaw : 0
  const sharpe = scores.sharpe_ratio ?? 0
  const skew = scores.skewness ?? 0
  const kurt = scores.excess_kurtosis ?? 0
  const pbo = scores.pbo
  const warning = pbo?.overfitting_warning ?? false
  // I1-366 (2026-08-17 盲核): PBO 样本不足时后端返回 {error, pbo_method} ——
  // 旧实现整卡静默缺失且解读可宣称「PBO 较安全」（PBO 根本不存在）
  const pboUnavailable = !!pbo && !!pbo.error

  const interpretation = dsrUnavailable
    ? 'Deflated/Probabilistic Sharpe 不可用（服务端缺少 scipy），无法给出 DSR 口径的过拟合判定，请结合蒙特卡洛与敏感性分析评估。'
    : pboUnavailable
      ? 'PBO 不可用（IS/OOS 样本不足），以下解读仅基于 DSR：'
        + (warning || dsr < 0.5
          ? '过拟合风险较高，建议降低参数自由度或增加样本外验证。'
          : dsr >= 0.8
            ? 'DSR 处于较安全区间，建议结合蒙特卡洛与敏感性分析进一步验证。'
            : 'DSR 处于临界区间，建议结合蒙特卡洛与敏感性分析进一步验证。')
      : warning || dsr < 0.5
        ? '过拟合风险较高：IS/OOS 表现差异大或 Deflated Sharpe 偏低，建议降低参数自由度或增加样本外验证。'
        : dsr >= 0.8 && !warning
          ? '过拟合迹象不明显：DSR 与 PBO 均处于较安全区间，策略鲁棒性较好。'
          : '过拟合风险中等：指标处于临界区间，建议结合蒙特卡洛与敏感性分析进一步验证。'

  return (
    <Card data-testid="overfitting-panel">
      <CardHeader className="pb-2">
        <CardTitle className="text-xs flex items-center gap-1.5">
          <Activity className="h-3 w-3" />
          过拟合检测
        </CardTitle>
      </CardHeader>
      <CardContent>
        <div className="grid grid-cols-2 gap-2 text-xs tabular-nums sm:grid-cols-3">
          <Metric
            label="Deflated Sharpe"
            // I1-365 (2026-08-17 盲核): scipy 缺失时旧实现把 {error} 折叠成 0 并
            // 红色高亮「0.0000」+ 解读「DSR 偏低」，与「DSR 不可用」警示条自相矛盾
            value={dsrUnavailable ? '—' : formatNumber(dsr, 4)}
            highlight={!dsrUnavailable && (warning || dsr < 0.5) ? 'down' : undefined}
          />
          <Metric
            label="Probabilistic Sharpe"
            value={psrRaw && typeof psrRaw !== 'number' ? '—' : formatNumber(psr, 4)}
          />
          <Metric label="Sharpe Ratio" value={formatNumber(sharpe, 4)} />
          <Metric label="偏度 (Skewness)" value={formatNumber(skew, 4)} />
          <Metric label="超额峰度 (Kurtosis)" value={formatNumber(kurt, 4)} />
          {pbo && !pbo.error && (
            <Metric
              label="PBO 预警"
              value={warning ? '是' : '否'}
              highlight={warning ? 'down' : 'up'}
            />
          )}
        </div>

        {/* I1-366: PBO 样本不足时显式降级提示（旧实现整卡静默缺失） */}
        {pboUnavailable && (
          <div className="mt-2 rounded border border-amber-300 bg-amber-50 p-2 text-xs text-amber-700 dark:bg-amber-950/20">
            PBO 不可用：{pbo?.error}
          </div>
        )}

        {pbo && !pbo.error && (
          <div className="mt-2 text-xs text-muted-foreground">
            IS Sharpe: {formatNumber(pbo.is_sharpe, 4)} · OOS Sharpe:{' '}
            {formatNumber(pbo.oos_sharpe, 4)}
            {/* I1-101: 简化单切 PBO 仅作参考（后端注释明示不可作为过拟合决策依据） */}
            {pbo.pbo_method === 'simplified_single_split' && (
              <span className="ml-2 text-amber-600">（简化单次切分，仅供参考，不可作为过拟合决策依据）</span>
            )}
          </div>
        )}
        {dsrUnavailable && (
          <div className="mt-2 rounded border border-amber-300 bg-amber-50 p-2 text-xs text-amber-700 dark:bg-amber-950/20">
            Deflated/Probabilistic Sharpe 不可用（服务端缺少 scipy），DSR 解读仅供参考。
          </div>
        )}

        {/* P1-3 修复：统一使用 text-xs（默认 12px，≥11px） */}
        <div className="mt-3 rounded border bg-muted/20 p-2 text-xs leading-relaxed">
          {interpretation}
        </div>

        <div className="mt-2 flex justify-end">
          <Button
            variant="outline"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={() => setReloadToken((t) => t + 1)}
            disabled={loading}
            data-testid="overfitting-refresh"
          >
            <RefreshCw className="mr-1 h-3 w-3" />
            重新检测
          </Button>
        </div>
      </CardContent>
    </Card>
  )
}
