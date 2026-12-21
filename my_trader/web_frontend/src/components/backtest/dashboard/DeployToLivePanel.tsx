import { useState, useCallback, useEffect, useMemo } from 'react'
import { Rocket, Loader2, AlertTriangle, CheckCircle, XCircle, ShieldCheck, Info } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import {
  getLiveDeployStatus,
  deployToLive,
  getDeployThresholds,
  resolveDeployThresholds,
} from '../shared/backtestApi'
import type {
  DeployToLiveResponse,
  DeployThresholds,
  LiveDeployStatus,
} from '../shared/backtestApi'
import { fmtPct } from '@/lib/format'
import { toast } from 'sonner'
import type { BacktestResult, BacktestStats } from '../shared/types'
import { computeStats } from '../shared/computeStats'
import { DeploySuccessCard } from './DeploySuccessCard'
import { DeployFailureCard } from './DeployFailureCard'

interface DeployToLivePanelProps {
  result: BacktestResult
  strategyId?: string
  symbol?: string
  parameters?: Record<string, unknown>
}

interface CheckItem {
  key: string
  label: string
  passed: boolean
  value: string
  threshold: string
}

/**
 * I1-060 (2026-08-17): 前端缺省阈值（与后端 _DEPLOY_* 常量同值）——实际判定以
 * GET /api/strategy/deploy/thresholds 拉取的服务端阈值（env/每策略覆盖）为准；
 * 拉取失败（如 viewer 403）时回退本组缺省值并明示「以服务端为准」。
 */
const DEFAULT_THRESHOLDS: DeployThresholds = {
  min_win_rate: 0.40,
  min_sharpe: 0.50,
  max_drawdown: 0.30,
}

export function DeployToLivePanel({
  result,
  strategyId,
  symbol,
  parameters,
}: DeployToLivePanelProps) {
  const [confirmOpen, setConfirmOpen] = useState(false)
  const [extraConfirm, setExtraConfirm] = useState(false)
  const [deploying, setDeploying] = useState(false)
  const [deployResult, setDeployResult] = useState<DeployToLiveResponse | null>(null)
  const [deployError, setDeployError] = useState<string | null>(null)
  const [deployStatusCode, setDeployStatusCode] = useState<number | null>(null)
  const [liveStatus, setLiveStatus] = useState<LiveDeployStatus | null>(null)
  const [statusLoading, setStatusLoading] = useState(true)
  // I1-073: 拉取异常与门控关闭区分 —— 状态未知不冒充「dry-run 模式」
  const [statusUnknown, setStatusUnknown] = useState(false)
  // I1-060: 服务端阈值（env/每策略覆盖后的实判值）
  const [thresholds, setThresholds] = useState<DeployThresholds>(DEFAULT_THRESHOLDS)
  // I1-282 (2026-08-17 盲核): 阈值拉取失败标记 —— 展示缺省值时必须明示「以服务端为准」
  const [thresholdsUnknown, setThresholdsUnknown] = useState(false)
  // I1-285: 后端 400 附带的 safety_checks 未过项明细
  const [deploySafetyWarnings, setDeploySafetyWarnings] = useState<string[]>([])

  // I1-063: computeStats 含 O(n) 曲线扫描 + FIFO 逐笔配对，必须 memoize
  const stats: BacktestStats | null = useMemo(() => computeStats(result), [result])

  useEffect(() => {
    let cancelled = false
    async function loadStatus() {
      try {
        const res = await getLiveDeployStatus()
        if (!cancelled) {
          if (res.ok) {
            setLiveStatus(res.data ?? { allow_live_trading: false, dry_run: true })
            setStatusUnknown(false)
          } else {
            // I1-281: 非 2xx（fetchWithAuth 不抛）错误体被解析成「dry-run 模式」—— 置「状态未知」
            setLiveStatus({ allow_live_trading: false, dry_run: true })
            setStatusUnknown(true)
          }
        }
      } catch {
        if (!cancelled) {
          // I1-073: fail-closed 方向不变（禁止部署），但文案区分「状态未知」
          setLiveStatus({ allow_live_trading: false, dry_run: true })
          setStatusUnknown(true)
        }
      } finally {
        if (!cancelled) {
          setStatusLoading(false)
        }
      }
    }
    loadStatus()
    // I1-060: 拉取服务端实判阈值（策略级覆盖优先）；失败回退前端缺省
    getDeployThresholds().then((res) => {
      // I1-282（与 #3517 I1-201 同根）: 非 2xx 错误体（500 {detail}）不是阈值载荷，
      // 会解析成空阈值致检查全红 —— 仅 ok 时应用；失败保留缺省并标记未知
      if (!cancelled && res.ok && res.data) {
        setThresholds(resolveDeployThresholds(res.data, strategyId, DEFAULT_THRESHOLDS))
      } else if (!cancelled) {
        setThresholdsUnknown(true)
      }
    }).catch(() => {
      if (!cancelled) setThresholdsUnknown(true)
    })
    return () => {
      cancelled = true
    }
  }, [strategyId])

  const safetyChecks: CheckItem[] = []
  if (stats) {
    // I1-060: 用服务端解析后的阈值判定（env/每策略覆盖）
    safetyChecks.push({
      key: 'win_rate',
      label: '胜率',
      passed: stats.win_rate_pct >= thresholds.min_win_rate * 100,
      value: fmtPct(stats.win_rate_pct),
      threshold: `≥ ${fmtPct(thresholds.min_win_rate * 100)}`,
    })
    safetyChecks.push({
      key: 'sharpe',
      label: 'Sharpe Ratio',
      passed: stats.sharpe_ratio >= thresholds.min_sharpe,
      value: Number.isFinite(stats.sharpe_ratio) ? stats.sharpe_ratio.toFixed(2) : '—',
      threshold: `≥ ${thresholds.min_sharpe.toFixed(2)}`,
    })
    // I1-059: 后端 metrics 为正值、前端 stats 为负值 —— 统一取绝对值再比阈值，
    // 否则 metrics 缺失时负回撤恒 <= 上限，35% 回撤被标「通过」跳过二次确认
    const drawdownValue = typeof result.metrics?.max_drawdown_pct === 'number' ? result.metrics.max_drawdown_pct : stats.max_drawdown_pct
    const drawdownAbs = Math.abs(drawdownValue)
    safetyChecks.push({
      key: 'drawdown',
      label: '最大回撤',
      passed: drawdownAbs <= thresholds.max_drawdown * 100,
      // I1-284 (2026-08-17 盲核): fmtPct 对正值输出「+35.00%▲」，箭头语义与回撤
      // 相反且与同面板回撤 KPI（负号口径）冲突 —— 检查项改用中性格式
      value: `${drawdownAbs.toFixed(2)}%`,
      threshold: `≤ ${(thresholds.max_drawdown * 100).toFixed(2)}%`,
    })
  }

  const safetyWarnings = safetyChecks.filter((c) => !c.passed)
  const needsExtraConfirm = safetyWarnings.length > 0
  const liveEnabled = liveStatus?.allow_live_trading ?? false

  const handleDeploy = useCallback(async (override = false) => {
    setDeploying(true)
    setDeployError(null)
    setDeployResult(null)
    setDeployStatusCode(null)
    setDeploySafetyWarnings([])
    try {
      const res = await deployToLive({
        strategy_id: strategyId ?? '',
        parameters: parameters ?? {},
        source_job_id: result.job_id,
        symbol: symbol ?? '',
        risk_limits: {},
        // F-A02 修复 (2026-08-16): 后端强制校验 confirm_override,
        // 用户走过「我了解风险」二次确认后才可放行 (extraConfirm 已置 true)。
        // I1-285: 前端判过/后端 400（阈值被管理员调高或 metrics 被精简）时,
        // 失败卡片提供「携带确认继续」出口 → override=true 直接带 confirm_override。
        ...(extraConfirm || override ? { confirm_override: true } : {}),
      })
      if (!res.ok) {
        setDeployStatusCode(res.status)
        const errData = res.data as unknown as {
          detail?: string | { message?: string; safety_checks?: { warnings?: string[] } }
        }
        const rawDetail = errData?.detail
        let detail: string
        if (typeof rawDetail === 'string') {
          detail = rawDetail
        } else if (rawDetail && typeof rawDetail === 'object') {
          // I1-285: 解析 safety_checks 未过项（旧实现丢弃明细且 400 后无恢复路径 → 死循环）
          const warnings = rawDetail.safety_checks?.warnings
          if (Array.isArray(warnings) && warnings.length > 0) {
            setDeploySafetyWarnings(warnings.map(String))
            detail = `安全阈值未通过：${warnings.join('；')}`
          } else {
            detail = rawDetail.message ?? `HTTP ${res.status}`
          }
        } else {
          detail = `HTTP ${res.status}`
        }
        throw new Error(detail)
      }
      if (res.data) {
        setDeployResult(res.data)
        // I1-287: notified=false 时配置落盘但引擎未确认加载 —— 不喊「已部署到实盘」
        if (res.data.hot_reload?.notified === false) {
          toast.warning('配置已写入，Engine 未确认加载（详见部署结果卡片）')
        } else {
          toast.success(`策略 ${strategyId ?? 'unknown'} 已部署到实盘`)
        }
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      setDeployError(msg)
      toast.error(`部署失败: ${msg}`)
    } finally {
      setDeploying(false)
      setConfirmOpen(false)
      setExtraConfirm(false)
    }
  }, [result.job_id, strategyId, symbol, parameters, extraConfirm])

  const reset = useCallback(() => {
    setConfirmOpen(false)
    setExtraConfirm(false)
    setDeployResult(null)
    setDeployError(null)
    setDeployStatusCode(null)
    setDeploySafetyWarnings([])
  }, [])

  if (deployResult) {
    return <DeploySuccessCard result={deployResult} />
  }

  if (deployError) {
    return (
      <DeployFailureCard
        statusCode={deployStatusCode}
        error={deployError}
        safetyWarnings={deploySafetyWarnings}
        onRetryOverride={() => { void handleDeploy(true) }}
        onReset={reset}
      />
    )
  }

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs flex items-center gap-1.5">
          <Rocket className="h-3 w-3" />
          实盘部署
          {statusLoading ? (
            <Loader2 className="ml-auto h-3 w-3 animate-spin text-muted-foreground" />
          ) : liveEnabled ? (
            <Badge variant="default" className="ml-auto text-xs h-4 bg-emerald-600">
              实盘交易已启用
            </Badge>
          ) : (
            <Badge variant="destructive" className="ml-auto text-xs h-4">
              实盘交易未启用
            </Badge>
          )}
        </CardTitle>
      </CardHeader>
      <CardContent>
        {!confirmOpen ? (
          <div className="space-y-2">
            {/* MT_LIVE_TRADING_ALLOW 状态提示 */}
            {!statusLoading && !liveEnabled && (
              <div
                className="rounded border border-amber-300 bg-amber-50 p-2 dark:bg-amber-950/20"
                data-testid={statusUnknown ? 'deploy-status-unknown' : 'deploy-dry-run'}
              >
                <div className="flex items-center gap-1 text-xs font-semibold text-amber-700">
                  <Info className="h-3 w-3" />
                  {statusUnknown ? '实盘门控状态未知' : '当前处于 dry-run 模式'}
                </div>
                <p className="mt-1 text-xs text-amber-600">
                  {statusUnknown
                    ? '无法获取 MT_LIVE_TRADING_ALLOW 门控状态（网络/服务异常）。已按最保守策略禁止部署，请检查 Web Monitor 服务后刷新重试。'
                    : 'MT_LIVE_TRADING_ALLOW=0，部署到实盘被拒绝。请联系管理员开启门控后再试。'}
                </p>
              </div>
            )}

            {/* I1-058/I1-204/I1-283（#3517 I1-204 同根）: 参数为空或 undefined 时明示「将以默认参数部署」 */}
            {(!parameters || Object.keys(parameters).length === 0) && (
              <div
                data-testid="deploy-empty-params-notice"
                className="rounded border border-amber-300 bg-amber-50 p-2 text-xs text-amber-700 dark:bg-amber-950/20 dark:text-amber-400"
              >
                未携带任何策略参数 —— 实盘将以策略默认参数运行（可能与回测参数不一致），请确认后继续。
              </div>
            )}

            {/* 策略参数摘要 */}
            <div className="rounded border bg-muted/20 p-2 text-xs">
              <div className="font-semibold mb-1">策略参数摘要</div>
              <div className="grid grid-cols-2 gap-x-3 gap-y-0.5">
                <div>
                  <span className="text-muted-foreground">策略:</span>{' '}
                  <span className="font-mono">{strategyId ?? '—'}</span>
                </div>
                <div>
                  <span className="text-muted-foreground">标的:</span>{' '}
                  <span className="font-mono">{symbol ?? '—'}</span>
                </div>
                {parameters &&
                  Object.entries(parameters)
                    .slice(0, 6)
                    .map(([k, v]) => (
                      <div key={k}>
                        <span className="text-muted-foreground">{k}:</span>{' '}
                        <span className="font-mono">{JSON.stringify(v)}</span>
                      </div>
                    ))}
              </div>
            </div>

            {/* 部署前安全检查列表 */}
            {stats ? (
              <div className="rounded border bg-muted/20 p-2 text-xs">
                <div className="font-semibold mb-1 flex items-center gap-1">
                  <ShieldCheck className="h-3 w-3" />
                  部署前安全检查
                </div>
                <ul className="space-y-1">
                  {safetyChecks.map((check) => (
                    <li key={check.key} className="flex items-center justify-between">
                      <span className="text-muted-foreground">{check.label}</span>
                      <div className="flex items-center gap-2">
                        <span className="sr-only">{`${check.label} ${check.value} / ${check.threshold}`}</span>
                        <span className="font-mono" aria-hidden="true">
                          {check.value} <span className="text-muted-foreground">/ {check.threshold}</span>
                        </span>
                        {check.passed ? (
                          <CheckCircle className="h-3 w-3 text-emerald-600" />
                        ) : (
                          <XCircle className="h-3 w-3 text-destructive" />
                        )}
                      </div>
                    </li>
                  ))}
                </ul>
                {/* I1-286: 阈值拉取失败时明示缺省口径（旧注释宣称「明示」但 UI 无文案） */}
                {thresholdsUnknown && (
                  <p className="mt-1.5 text-xs text-amber-600" data-testid="deploy-thresholds-unknown">
                    未获取服务端部署阈值，以下为前端缺省值 —— 最终判定以服务端为准。
                  </p>
                )}
                {needsExtraConfirm ? (
                  <p className="mt-1.5 text-xs text-amber-600">
                    存在 {safetyWarnings.length} 项检查未通过，需二次确认后方可部署。
                  </p>
                ) : (
                  <p className="mt-1.5 text-xs text-emerald-600">全部安全检查通过。</p>
                )}
              </div>
            ) : (
              /* 空状态：无回测统计 */
              <div className="rounded border border-dashed bg-muted/20 p-3 text-center text-xs">
                <Info className="mx-auto h-4 w-4 text-muted-foreground" />
                <p className="mt-1 text-muted-foreground">暂无可用回测指标</p>
                <p className="text-xs text-muted-foreground/70">权益曲线数据不足，无法执行部署前安全检查。</p>
              </div>
            )}

            {/* 核心回测指标 */}
            {stats && (
              <div className="rounded border bg-muted/20 p-2 text-xs">
                <div className="font-semibold mb-1">回测核心指标</div>
                <div className="grid grid-cols-4 gap-x-2 gap-y-0.5">
                  <div>
                    <span className="text-muted-foreground">Sharpe</span>
                    <span
                      className={cn(
                        'ml-1 font-mono',
                        stats.sharpe_ratio >= 1
                          ? 'text-up'
                          : stats.sharpe_ratio < 0.5
                            ? 'text-down'
                            : '',
                      )}
                    >
                      {Number.isFinite(stats.sharpe_ratio) ? stats.sharpe_ratio.toFixed(2) : '—'}
                    </span>
                  </div>
                  <div>
                    <span className="text-muted-foreground">胜率</span>
                    <span
                      className={cn(
                        'ml-1 font-mono',
                        stats.win_rate_pct >= 50 ? 'text-up' : 'text-down',
                      )}
                    >
                      {fmtPct(stats.win_rate_pct)}
                    </span>
                  </div>
                  <div>
                    <span className="text-muted-foreground">回撤</span>
                    <span
                      className={cn(
                        'ml-1 font-mono',
                        // I1-066: 该值为负（drawdown≤0），旧 >30 恒假；按绝对值强调
                        stats.max_drawdown_pct < -30 ? 'text-down' : '',
                      )}
                    >
                      {fmtPct(stats.max_drawdown_pct)}
                    </span>
                  </div>
                  <div>
                    <span className="text-muted-foreground">年化</span>
                    <span
                      className={cn(
                        'ml-1 font-mono',
                        stats.annualized_return_pct >= 0 ? 'text-up' : 'text-down',
                      )}
                    >
                      {fmtPct(stats.annualized_return_pct)}
                    </span>
                  </div>
                </div>
              </div>
            )}

            {/* 风险警告 */}
            {safetyWarnings.length > 0 && (
              <div className="rounded border border-amber-300 bg-amber-50 p-2 dark:bg-amber-950/20">
                <div className="flex items-center gap-1 text-xs font-semibold text-amber-700">
                  <AlertTriangle className="h-3 w-3" />
                  风险提示
                </div>
                <ul className="mt-1 list-inside list-disc text-xs text-amber-600">
                  {safetyWarnings.map((w) => (
                    <li key={w.key}>{w.label} 未通过（{w.value}）</li>
                  ))}
                </ul>
              </div>
            )}

            {/* 部署按钮（首次确认） */}
            <Button
              className="w-full h-8 text-xs"
              onClick={() => setConfirmOpen(true)}
              disabled={deploying || !strategyId || !stats || !liveEnabled || statusLoading}
              title={!strategyId ? '当前任务缺少 strategy_id，无法部署' : undefined}
            >
              <Rocket className="mr-1 h-3 w-3" />
              部署到实盘
            </Button>
          </div>
        ) : !extraConfirm && needsExtraConfirm ? (
          /* 二次确认（指标不满足阈值时） */
          <div className="space-y-2">
            <div className="rounded border border-destructive/30 bg-destructive/5 p-2">
              <div className="flex items-center gap-1.5 text-xs font-semibold text-destructive">
                <ShieldCheck className="h-3 w-3" />
                部署风险确认
              </div>
              <p className="mt-1 text-xs text-muted-foreground">
                以下回测指标不满足建议阈值，部署到实盘可能存在亏损风险。请确认是否继续：
              </p>
              <ul className="mt-1 list-inside list-disc text-xs text-destructive/80">
                {safetyWarnings.map((w) => (
                  <li key={w.key}>{w.label}：{w.value}（要求 {w.threshold}）</li>
                ))}
              </ul>
            </div>
            <div className="flex gap-2">
              <Button
                variant="destructive"
                size="sm"
                className="flex-1 h-7 text-xs"
                onClick={() => setExtraConfirm(true)}
              >
                <AlertTriangle className="mr-1 h-3 w-3" />
                我了解风险，继续部署
              </Button>
              <Button
                variant="outline"
                size="sm"
                className="h-7 text-xs"
                onClick={reset}
              >
                取消
              </Button>
            </div>
          </div>
        ) : (
          /* 最终确认 */
          <div className="space-y-2">
            <div className="rounded border bg-muted/20 p-2 text-xs">
              <div className="flex items-center gap-1.5 font-semibold">
                <Rocket className="h-3 w-3 text-primary" />
                最终确认
              </div>
              <p className="mt-1 text-muted-foreground">
                将策略 <strong>{strategyId}</strong> 部署到实盘环境。此操作将写入实盘配置文件并通知
                Engine 热加载策略。
              </p>
              {safetyWarnings.length > 0 && (
                <p className="mt-1 text-amber-600">
                  已确认 {safetyWarnings.length} 项风险警告，仍然继续部署。
                </p>
              )}
            </div>
            <div className="flex gap-2">
              <Button
                className="flex-1 h-7 text-xs"
                onClick={() => { void handleDeploy() }}
                disabled={deploying}
              >
                {deploying ? (
                  <>
                    <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                    部署中…
                  </>
                ) : (
                  <>
                    <Rocket className="mr-1 h-3 w-3" />
                    确认部署
                  </>
                )}
              </Button>
              <Button
                variant="outline"
                size="sm"
                className="h-7 text-xs"
                onClick={reset}
              >
                取消
              </Button>
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  )
}
