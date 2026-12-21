import { useEffect, useRef, useState } from 'react'
import { Database, RefreshCw, AlertTriangle, CheckCircle2, Beaker } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'

interface QualityReport {
  success?: boolean
  report_at: string
  total_validations: number
  total_passed: number
  total_failed: number
  average_score: number
  details: Array<Record<string, unknown>>
  alerts: string[]
}

interface ValidateResult {
  success: boolean
  passed: boolean
  total_checks: number
  passed_checks: number
  failed_checks: number
  errors: string[]
  warnings: string[]
  quality_score: number
}

const SAMPLE_ROWS = `[
  {"instrument_id": "600000.SH", "last_price": 10.5, "bid_price": 10.49, "ask_price": 10.51, "volume": 12345},
  {"instrument_id": "600519.SH", "last_price": 1700.0, "bid_price": 1699.8, "ask_price": 1700.2, "volume": 678}
]`

function ScoreBadge({ score }: { score: number }) {
  const v = Math.max(0, Math.min(100, score))
  const cls = v >= 95 ? 'text-up' : v >= 80 ? 'text-amber-500' : 'text-destructive'
  return <span className={cn('font-mono tabular-nums', cls)}>{v.toFixed(1)}</span>
}

export function DataQualityView() {
  const [report, setReport] = useState<QualityReport | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [rowsText, setRowsText] = useState(SAMPLE_ROWS)
  const [validateResult, setValidateResult] = useState<ValidateResult | null>(null)
  const [validating, setValidating] = useState(false)
  // R40-02：mount/unmount 守卫 — 15s 轮询 in-flight 在卸载后 resolve 不再调 setState
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  async function refresh() {
    if (!mountedRef.current) return
    setLoading(true)
    setError(null)
    try {
      const { data, ok, status } = await fetchWithAuth<QualityReport>('/api/data_quality/report')
      if (!mountedRef.current) return
      if (ok && data) {
        setReport(data)
      } else {
        setError(`HTTP ${status} —— Engine 内 DataQualityMonitor 可能未启用。`)
      }
    } catch {
      if (mountedRef.current) setError('网络错误')
    } finally {
      if (mountedRef.current) setLoading(false)
    }
  }

  useEffect(() => {
    // 初始拉取 + 15s 轮询 — refresh 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh()
    const id = setInterval(refresh, 15000)
    return () => clearInterval(id)
  }, [])

  async function validate() {
    let parsed: unknown
    try {
      parsed = JSON.parse(rowsText)
    } catch (e) {
      toast.error(`JSON 解析失败: ${(e as Error).message}`)
      return
    }
    if (!Array.isArray(parsed) || parsed.length === 0) {
      toast.error('rows 必须是非空数组')
      return
    }
    if (!mountedRef.current) return
    setValidating(true)
    setValidateResult(null)
    try {
      const res = await fetch(apiUrl('/api/data_quality/validate_quotes'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify({ rows: parsed }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const result = (await res.json().catch(() => null)) as ValidateResult | null
      if (!mountedRef.current) return
      if (!res.ok || !result) {
        toast.error(`校验失败: ${(result as unknown as { detail?: string })?.detail || res.status}`)
        return
      }
      setValidateResult(result)
      if (result.passed) toast.success(`校验通过，质量分 ${result.quality_score.toFixed(1)}`)
      else toast.warning(`校验未通过，${result.failed_checks} 项失败`)
    } catch {
      if (mountedRef.current) toast.error('网络错误')
    } finally {
      if (mountedRef.current) setValidating(false)
    }
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <Database className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">数据质量</span>
        {report && (
          <span className="font-mono text-[10px] text-muted-foreground">
            校验 {report.total_validations} 次 · 通过 {report.total_passed} · 失败 {report.total_failed} · 平均分 {report.average_score.toFixed(1)}
          </span>
        )}
        <div className="ml-auto flex items-center gap-1.5">
          {/* [Phase 3 PR-F] AskAI — 数据质量异常 / 根因分析 */}
                    <Button
            size="sm"
            variant="ghost"
            className="h-7 px-2 text-[11px]"
            onClick={refresh}
            disabled={loading}
            aria-label="刷新数据质量报告"
            title="刷新"
          >
            <RefreshCw className={cn('h-3 w-3', loading && 'animate-spin')} aria-hidden="true" />
          </Button>
        </div>
      </div>

      <Tabs defaultValue="report" className="flex flex-1 flex-col overflow-hidden">
        <TabsList className="mx-3 mt-2 w-auto justify-start">
          <TabsTrigger value="report" className="text-[11px] gap-1"><Database className="h-3 w-3" />实时报告</TabsTrigger>
          <TabsTrigger value="validate" className="text-[11px] gap-1"><Beaker className="h-3 w-3" />批量校验</TabsTrigger>
        </TabsList>

        <TabsContent value="report" className="flex-1 overflow-auto mt-0 data-[state=active]:flex data-[state=active]:flex-col">
          <ScrollArea className="flex-1">
            <div className="space-y-3 p-3">
              {error ? (
                <Card className="border-l-4 border-l-amber-500 bg-amber-500/5">
                  <CardHeader className="space-y-1 p-3">
                    <CardTitle className="text-xs text-amber-600">{error}</CardTitle>
                    <CardDescription className="text-[10px]">
                      Engine 内 data_quality.DataQualityMonitor 单例尚未初始化或未做过校验。
                      可在「批量校验」tab 上传一份样本数据触发首次校验。
                    </CardDescription>
                  </CardHeader>
                </Card>
              ) : !report ? (
                <div className="flex h-32 items-center justify-center text-[11px] text-muted-foreground">加载中…</div>
              ) : (
                <>
                  <div className="grid grid-cols-2 gap-2 md:grid-cols-3 lg:grid-cols-5">
                    {([
                      ['校验总数', String(report.total_validations), ''],
                      ['通过', String(report.total_passed), 'text-up'],
                      ['失败', String(report.total_failed), 'text-destructive'],
                      ['平均质量分', report.average_score.toFixed(2), report.average_score >= 95 ? 'text-up' : report.average_score >= 80 ? 'text-amber-500' : 'text-destructive'],
                      ['报告时间', report.report_at?.slice(11, 19) || '—', 'text-muted-foreground'],
                    ] as const).map(([label, val, cls]) => (
                      <Card key={label}>
                        <CardHeader className="space-y-0.5 p-2">
                          <span className="text-[9px] text-muted-foreground">{label}</span>
                          <CardTitle className={cn('font-mono text-base tabular-nums', cls)}>{val}</CardTitle>
                        </CardHeader>
                      </Card>
                    ))}
                  </div>

                  <Card>
                    <CardHeader className="space-y-2 p-3">
                      <CardTitle className="text-xs">最近告警 ({report.alerts.length})</CardTitle>
                      {report.alerts.length === 0 ? (
                        <p className="text-[10px] text-muted-foreground">无告警</p>
                      ) : (
                        <ul className="space-y-1 text-[10px]">
                          {report.alerts.map((a, i) => (
                            <li key={i} className="flex items-start gap-2">
                              <AlertTriangle className="h-3 w-3 mt-0.5 shrink-0 text-amber-500" />
                              <span className="font-mono">{a}</span>
                            </li>
                          ))}
                        </ul>
                      )}
                    </CardHeader>
                  </Card>

                  <Card>
                    <CardHeader className="space-y-2 p-3">
                      <CardTitle className="text-xs">最近 {report.details.length} 次校验明细</CardTitle>
                      {report.details.length === 0 ? (
                        <p className="text-[10px] text-muted-foreground">尚无明细。运行批量校验后会出现。</p>
                      ) : (
                        <table className="w-full text-[10px] tabular-nums">
                          <thead>
                            <tr className="text-muted-foreground">
                              <th className="py-1 text-left font-medium">时间</th>
                              <th className="py-1 text-left font-medium">类型</th>
                              <th className="py-1 text-right font-medium">通过</th>
                              <th className="py-1 text-right font-medium">总数</th>
                              <th className="py-1 text-right font-medium">质量分</th>
                              <th className="py-1 text-left font-medium">错误</th>
                            </tr>
                          </thead>
                          <tbody>
                            {report.details.slice().reverse().map((d, i) => {
                              const passed = Boolean(d.passed)
                              const score = Number(d.quality_score ?? 0)
                              const errs = Array.isArray(d.errors) ? (d.errors as string[]) : []
                              return (
                                <tr key={i} className="border-t border-border/30">
                                  <td className="py-1 font-mono">{String(d.timestamp ?? d.report_at ?? '—').slice(11, 19)}</td>
                                  <td className="py-1 font-mono">{String(d.data_type ?? d.type ?? '—')}</td>
                                  <td className={cn('py-1 text-right font-mono', passed ? 'text-up' : 'text-destructive')}>
                                    {passed ? <CheckCircle2 className="ml-auto h-3 w-3" /> : <AlertTriangle className="ml-auto h-3 w-3" />}
                                  </td>
                                  <td className="py-1 text-right font-mono">{String(d.total_checks ?? '—')}</td>
                                  <td className="py-1 text-right">
                                    <ScoreBadge score={score} />
                                  </td>
                                  <td className="py-1 text-[9px] text-muted-foreground truncate max-w-[200px]">
                                    {errs.length === 0 ? '—' : errs.slice(0, 2).join('; ')}
                                  </td>
                                </tr>
                              )
                            })}
                          </tbody>
                        </table>
                      )}
                    </CardHeader>
                  </Card>
                  <p className="text-[10px] text-muted-foreground">
                    数据源：data_quality.DataQualityMonitor（同进程历史；MT_DQ_HISTORY_LIMIT 控制上限）。
                  </p>
                </>
              )}
            </div>
          </ScrollArea>
        </TabsContent>

        <TabsContent value="validate" className="flex-1 overflow-auto mt-0">
          <div className="space-y-3 p-3">
            <Card>
              <CardHeader className="space-y-2 p-3">
                <CardTitle className="text-xs">批量校验行情数据</CardTitle>
                <CardDescription className="text-[10px]">
                  上传 JSON 数组（最多 100,000 条），后端会做缺失字段、价差合理性、价格区间、停牌识别等检查。
                </CardDescription>
                <textarea
                  value={rowsText}
                  onChange={(e) => setRowsText(e.target.value)}
                  rows={10}
                  className="w-full rounded border bg-background px-2 py-1.5 font-mono text-[10px]"
                  spellCheck={false}
                />
                <div className="flex gap-2">
                  <Button size="sm" variant="default" className="h-7 px-3 text-[11px]" onClick={validate} disabled={validating}>
                    {validating ? <RefreshCw className="mr-1 h-3 w-3 animate-spin" /> : <Beaker className="mr-1 h-3 w-3" />}
                    {validating ? '校验中...' : '提交校验'}
                  </Button>
                  <Button size="sm" variant="outline" className="h-7 px-3 text-[11px]" onClick={() => setRowsText(SAMPLE_ROWS)}>
                    重置示例
                  </Button>
                </div>
              </CardHeader>
            </Card>

            {validateResult && (
              <Card className={cn('border-l-4', validateResult.passed ? 'border-l-up bg-up/5' : 'border-l-destructive bg-destructive/5')}>
                <CardHeader className="space-y-2 p-3">
                  <div className="flex items-center justify-between">
                    <CardTitle className="text-xs">
                      {validateResult.passed ? '校验通过' : '校验失败'}
                    </CardTitle>
                    <Badge variant={validateResult.passed ? 'success' : 'destructive'} className="text-[10px]">
                      质量分 <ScoreBadge score={validateResult.quality_score} />
                    </Badge>
                  </div>
                  <div className="grid grid-cols-3 gap-2 text-[11px]">
                    <div className="rounded border bg-card p-2">
                      <div className="text-[9px] text-muted-foreground">总检查</div>
                      <div className="font-mono">{validateResult.total_checks}</div>
                    </div>
                    <div className="rounded border bg-card p-2">
                      <div className="text-[9px] text-muted-foreground">通过</div>
                      <div className="font-mono text-up">{validateResult.passed_checks}</div>
                    </div>
                    <div className="rounded border bg-card p-2">
                      <div className="text-[9px] text-muted-foreground">失败</div>
                      <div className="font-mono text-destructive">{validateResult.failed_checks}</div>
                    </div>
                  </div>
                  {validateResult.errors.length > 0 && (
                    <div>
                      <div className="text-[10px] text-destructive font-semibold">错误（{validateResult.errors.length}）</div>
                      <ul className="space-y-0.5 text-[10px]">
                        {validateResult.errors.map((e, i) => (
                          <li key={i} className="font-mono">• {e}</li>
                        ))}
                      </ul>
                    </div>
                  )}
                  {validateResult.warnings.length > 0 && (
                    <div>
                      <div className="text-[10px] text-amber-500 font-semibold">警告（{validateResult.warnings.length}）</div>
                      <ul className="space-y-0.5 text-[10px]">
                        {validateResult.warnings.map((w, i) => (
                          <li key={i} className="font-mono">• {w}</li>
                        ))}
                      </ul>
                    </div>
                  )}
                </CardHeader>
              </Card>
            )}
          </div>
        </TabsContent>
      </Tabs>
    </div>
  )
}
