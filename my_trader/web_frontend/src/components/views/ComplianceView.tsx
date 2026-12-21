import { cstDateKey } from '@/lib/format'
import { useEffect, useMemo, useRef, useState } from 'react'
import { Shield, RefreshCw, FileText, Download, AlertTriangle, CheckCircle2 } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { fmtAmt } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'

interface ReportListItem {
  trade_date: string
  generated_at_iso: string
  total_trades: number | null
  available?: boolean
  reason?: string
}

interface ComplianceReport {
  report_type?: string
  trade_date: string
  generated_at?: number
  generated_at_iso: string
  trading_summary: {
    total_trades?: number
    total_buy_qty?: number
    total_sell_qty?: number
    total_buy_amount?: number
    total_sell_amount?: number
    total_commission?: number
    instruments?: Record<string, { net_qty?: number; total_amount?: number; trade_count?: number }>
    error?: string
    available?: boolean
  }
  risk_events: {
    circuit_breaker?: { state?: string; failure_count?: number | null } | null
    daily_loss?: { realized_pnl?: string | number | null; triggered?: boolean | null } | null
    position_guard?: { positions?: Record<string, number> | null; default_max?: number | null } | null
  }
  audit_summary: {
    total_commands?: number
    commands?: Record<string, number>
    error?: string
    available?: boolean
  }
}

function todayStr() {
  const d = new Date()
  return cstDateKey(d.getTime())
}

export function ComplianceView() {
  const [reports, setReports] = useState<ReportListItem[]>([])
  const [loading, setLoading] = useState(false)
  const [generating, setGenerating] = useState(false)
  const [tradeDate, setTradeDate] = useState(todayStr())
  const [report, setReport] = useState<ComplianceReport | null>(null)
  const [reportError, setReportError] = useState<string | null>(null)
  // R40-02：mount/unmount 守卫 — refreshList / generateReport / loadReport 长 IO，组件卸载后不再 setState
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  async function refreshList() {
    if (!mountedRef.current) return
    setLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<{ reports: ReportListItem[] }>('/compliance/list')
      if (mountedRef.current && ok && data?.reports) {
        setReports([...data.reports].sort((a, b) => (b.trade_date || '').localeCompare(a.trade_date || '')))
      }
    } catch {
      if (mountedRef.current) toast.error('查询合规报告列表失败')
    } finally {
      if (mountedRef.current) setLoading(false)
    }
  }

  async function generateReport() {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
      toast.error('日期格式应为 YYYY-MM-DD')
      return
    }
    if (!mountedRef.current) return
    setGenerating(true)
    setReportError(null)
    try {
      const params = new URLSearchParams({ trade_date: tradeDate })
      const res = await fetch(apiUrl(`/compliance/generate?${params}`), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const detail = await res.text().catch(() => '')
        if (mountedRef.current) {
          toast.error(`生成失败: ${detail || res.status}`)
          setReportError(detail || `HTTP ${res.status}`)
        }
        return
      }
      const data = (await res.json()) as ComplianceReport
      if (mountedRef.current) {
        setReport(data)
        toast.success(`合规报告 ${tradeDate} 已生成`)
        void refreshList()
      }
    } catch {
      if (mountedRef.current) toast.error('网络错误')
    } finally {
      if (mountedRef.current) setGenerating(false)
    }
  }

  async function loadReport(date: string) {
    if (!mountedRef.current) return
    setReportError(null)
    try {
      const params = new URLSearchParams({ trade_date: date, format: 'json' })
      const { data, ok } = await fetchWithAuth<ComplianceReport>(`/compliance/export?${params}`)
      if (!mountedRef.current) return
      if (ok && data) {
        setTradeDate(date)
        setReport(data)
      } else {
        toast.error('载入失败，请尝试重新生成')
      }
    } catch {
      if (mountedRef.current) toast.error('网络错误')
    }
  }

  // P3 修复：导出跟随「当前展示的报告」日期（report?.trade_date），而非输入框日期 ——
  // 修复前加载历史报告后改动日期输入框再点导出，会去取另一个日期的文件
  function downloadCsv() {
    const params = new URLSearchParams({ trade_date: report?.trade_date ?? tradeDate, format: 'csv' })
    const url = apiUrl(`/compliance/export?${params}`)
    // noopener+noreferrer：阻断 reverse-tabnabbing（即便同源也应深度防御）
    window.open(url, '_blank', 'noopener,noreferrer')
  }

  function downloadHtml() {
    const params = new URLSearchParams({ trade_date: report?.trade_date ?? tradeDate, format: 'html' })
    const url = apiUrl(`/compliance/export?${params}`)
    window.open(url, '_blank', 'noopener,noreferrer')
  }

  useEffect(() => {
    // 挂载即拉取一次合规列表 — refreshList 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refreshList()
  }, [])

  const instruments = useMemo(() => {
    if (!report) return [] as Array<[string, NonNullable<ComplianceReport['trading_summary']['instruments']>[string]]>
    return Object.entries(report.trading_summary.instruments || {}).sort((a, b) =>
      Math.abs((b[1].total_amount ?? 0)) - Math.abs((a[1].total_amount ?? 0))
    )
  }, [report])

  const cmdRows = useMemo(() => {
    if (!report) return [] as Array<[string, number]>
    return Object.entries(report.audit_summary.commands || {}).sort((a, b) => b[1] - a[1])
  }, [report])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <Shield className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">合规报告</span>
        <span className="font-mono text-[10px] text-muted-foreground">{reports.length} 个历史报告</span>
        <div className="ml-auto flex items-center gap-2">
          <Input
            type="date"
            value={tradeDate}
            onChange={(e) => setTradeDate(e.target.value)}
            className="h-7 w-36 text-[11px]"
          />
          <Button size="sm" variant="default" className="h-7 px-2 text-[11px]" onClick={generateReport} disabled={generating}>
            {generating ? <RefreshCw className="mr-1 h-3 w-3 animate-spin" /> : <FileText className="mr-1 h-3 w-3" />}
            {generating ? '生成中...' : '生成报告'}
          </Button>
          <Button size="sm" variant="outline" className="h-7 px-2 text-[11px]" onClick={downloadCsv} disabled={!report}>
            <Download className="mr-1 h-3 w-3" />CSV
          </Button>
          <Button size="sm" variant="outline" className="h-7 px-2 text-[11px]" onClick={downloadHtml} disabled={!report}>
            <Download className="mr-1 h-3 w-3" />HTML
          </Button>
          <Button
            size="sm"
            variant="ghost"
            className="h-7 px-2 text-[11px]"
            onClick={refreshList}
            disabled={loading}
            aria-label="刷新合规报告列表"
            title="刷新"
          >
            <RefreshCw className={cn('h-3 w-3', loading && 'animate-spin')} aria-hidden="true" />
          </Button>
          {/* [Phase 3 PR-E] AskAI — 合规报告解读 / 违规归因 */}
                  </div>
      </div>

      <div className="flex flex-1 overflow-hidden">
        <Card className="m-2 w-56 shrink-0">
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-[11px]">历史报告</CardTitle>
            <CardDescription className="text-[10px]">点击载入，文件存于 logs/reports/。</CardDescription>
            <ScrollArea className="max-h-[calc(100vh-240px)]">
              {reports.length === 0 ? (
                <div className="text-[10px] text-muted-foreground">尚无报告</div>
              ) : (
                <ul className="space-y-1">
                  {reports.map((r) => (
                    <li key={r.trade_date}>
                      <button
                        className={cn(
                          'flex w-full items-baseline justify-between rounded border px-2 py-1 text-left text-[11px] transition-colors hover:bg-muted',
                          r.trade_date === tradeDate ? 'border-primary/50 bg-primary/5' : ''
                        )}
                        onClick={() => loadReport(r.trade_date)}
                      >
                        <span className="font-mono">{r.trade_date}</span>
                        <span title={r.reason} className="font-mono text-[9px] text-muted-foreground">{r.available === false || r.total_trades == null ? '不可用' : `${r.total_trades} 笔`}</span>
                      </button>
                    </li>
                  ))}
                </ul>
              )}
            </ScrollArea>
          </CardHeader>
        </Card>

        <ScrollArea className="flex-1">
          <div className="space-y-3 p-3">
            {!report && !reportError ? (
              <div className="flex h-32 items-center justify-center text-[11px] text-muted-foreground">
                选择左侧报告或点击「生成报告」
              </div>
            ) : reportError ? (
              <Card className="border-l-4 border-l-destructive bg-destructive/5">
                <CardHeader className="space-y-1 p-3">
                  <CardTitle className="text-xs text-destructive">报告生成失败</CardTitle>
                  <CardDescription className="text-[10px]">{reportError}</CardDescription>
                </CardHeader>
              </Card>
            ) : report ? (
              <>
                {/* 顶部信息卡 */}
                <Card>
                  <CardHeader className="space-y-1 p-3">
                    <div className="flex items-center justify-between">
                      <div>
                        <CardTitle className="text-sm">{report.trade_date} 合规报告</CardTitle>
                        <CardDescription className="text-[10px]">
                          生成时间 {report.generated_at_iso}
                        </CardDescription>
                      </div>
                      <Badge variant="info" className="text-[10px]">{report.report_type || 'compliance_daily'}</Badge>
                    </div>
                  </CardHeader>
                </Card>

                {/* 交易概览 */}
                <Card>
                  <CardHeader className="space-y-2 p-3">
                    <CardTitle className="text-xs">交易概览</CardTitle>
                    {report.trading_summary.error || report.trading_summary.available === false ? (
                      <p className="text-[10px] text-destructive">{report.trading_summary.error || '交易概览不可用'}</p>
                    ) : (
                      <>
                        <div className="grid grid-cols-2 gap-2 md:grid-cols-3 lg:grid-cols-6">
                          {([
                            ['总成交笔数', report.trading_summary.total_trades ?? 0, ''],
                            ['总买入数量', report.trading_summary.total_buy_qty ?? 0, 'text-up'],
                            ['总卖出数量', report.trading_summary.total_sell_qty ?? 0, 'text-down'],
                            ['总买入金额', fmtAmt(report.trading_summary.total_buy_amount ?? 0), 'text-up'],
                            ['总卖出金额', fmtAmt(report.trading_summary.total_sell_amount ?? 0), 'text-down'],
                            ['总手续费', fmtAmt(report.trading_summary.total_commission ?? 0), 'text-muted-foreground'],
                          ] as const).map(([label, val, cls]) => (
                            <div key={label} className="rounded border bg-card p-2">
                              <div className="text-[9px] text-muted-foreground">{label}</div>
                              <div className={cn('font-mono text-sm tabular-nums', cls)}>{val}</div>
                            </div>
                          ))}
                        </div>
                        {instruments.length > 0 && (
                          <div className="mt-2">
                            <div className="mb-1 text-[10px] text-muted-foreground">分标的明细（按金额）</div>
                            <table className="w-full text-[10px] tabular-nums">
                              <thead>
                                <tr className="text-muted-foreground">
                                  <th className="py-1 text-left font-medium">标的</th>
                                  <th className="py-1 text-right font-medium">净持仓</th>
                                  <th className="py-1 text-right font-medium">总金额</th>
                                  <th className="py-1 text-right font-medium">成交笔数</th>
                                </tr>
                              </thead>
                              <tbody>
                                {instruments.map(([id, data]) => (
                                  <tr key={id} className="border-t border-border/30">
                                    <td className="py-1 font-mono">{id}</td>
                                    <td className={cn('py-1 text-right font-mono', (data.net_qty ?? 0) >= 0 ? 'text-up' : 'text-down')}>
                                      {data.net_qty ?? 0}
                                    </td>
                                    <td className="py-1 text-right font-mono">{fmtAmt(data.total_amount ?? 0)}</td>
                                    <td className="py-1 text-right font-mono">{data.trade_count ?? 0}</td>
                                  </tr>
                                ))}
                              </tbody>
                            </table>
                          </div>
                        )}
                      </>
                    )}
                  </CardHeader>
                </Card>

                {/* 风控事件 */}
                <Card>
                  <CardHeader className="space-y-2 p-3">
                    <CardTitle className="text-xs">风控事件</CardTitle>
                    <div className="grid grid-cols-1 gap-2 md:grid-cols-3">
                      <div className="rounded border bg-card p-2">
                        <div className="mb-1 flex items-center gap-1">
                          <span className="text-[10px] text-muted-foreground">熔断器</span>
                          {report.risk_events.circuit_breaker?.state === 'CLOSED'
                            ? <CheckCircle2 className="h-3 w-3 text-up" />
                            : report.risk_events.circuit_breaker?.state
                            ? <AlertTriangle className="h-3 w-3 text-amber-500" />
                            : null}
                        </div>
                        <div className="font-mono text-[11px]">{report.risk_events.circuit_breaker?.state || '—'}</div>
                        {report.risk_events.circuit_breaker?.failure_count != null && (
                          <div className="text-[9px] text-muted-foreground">失败 {report.risk_events.circuit_breaker.failure_count} 次</div>
                        )}
                      </div>
                      <div className="rounded border bg-card p-2">
                        <div className="mb-1 flex items-center gap-1">
                          <span className="text-[10px] text-muted-foreground">日内亏损</span>
                          {report.risk_events.daily_loss?.triggered === true ? <AlertTriangle className="h-3 w-3 text-destructive" /> : report.risk_events.daily_loss?.triggered === false ? <CheckCircle2 className="h-3 w-3 text-up" /> : <AlertTriangle className="h-3 w-3 text-muted-foreground" />}
                        </div>
                        <div className={cn('font-mono text-[11px]', report.risk_events.daily_loss?.triggered === true ? 'text-destructive' : '')}>
                          {report.risk_events.daily_loss?.triggered === true ? '已触发' : report.risk_events.daily_loss?.triggered === false ? '正常' : '不可用'}
                        </div>
                        {report.risk_events.daily_loss?.realized_pnl != null && (
                          <div className="text-[9px] text-muted-foreground">已实现 PnL {String(report.risk_events.daily_loss.realized_pnl)}</div>
                        )}
                      </div>
                      <div className="rounded border bg-card p-2">
                        <div className="mb-1 text-[10px] text-muted-foreground">持仓守卫</div>
                        <div className="font-mono text-[11px]">默认上限 {report.risk_events.position_guard?.default_max ?? '—'}</div>
                        <div className="text-[9px] text-muted-foreground">
                          标的数 {report.risk_events.position_guard?.positions != null ? Object.keys(report.risk_events.position_guard.positions).length : '不可用'}
                        </div>
                      </div>
                    </div>
                  </CardHeader>
                </Card>

                {/* 审计摘要 */}
                <Card>
                  <CardHeader className="space-y-2 p-3">
                    <CardTitle className="text-xs">
                      审计摘要
                      <span className="ml-2 text-[10px] font-normal text-muted-foreground">
                        总命令数 {report.audit_summary.error || report.audit_summary.available === false ? '不可用' : report.audit_summary.total_commands ?? '不可用'}
                      </span>
                    </CardTitle>
                    {report.audit_summary.error || report.audit_summary.available === false ? (
                      <p className="text-[10px] text-destructive">{report.audit_summary.error || '审计摘要不可用'}</p>
                    ) : cmdRows.length === 0 ? (
                      <p className="text-[10px] text-muted-foreground">无审计记录</p>
                    ) : (
                      <table className="w-full text-[10px] tabular-nums">
                        <thead>
                          <tr className="text-muted-foreground">
                            <th className="py-1 text-left font-medium">命令</th>
                            <th className="py-1 text-right font-medium">次数</th>
                          </tr>
                        </thead>
                        <tbody>
                          {cmdRows.map(([cmd, n]) => (
                            <tr key={cmd} className="border-t border-border/30">
                              <td className="py-1 font-mono">{cmd}</td>
                              <td className="py-1 text-right font-mono">{n}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    )}
                  </CardHeader>
                </Card>

                <p className="text-[10px] text-muted-foreground">
                  数据源：compliance_report.ComplianceReport（持久化到 logs/reports/compliance_*.json）；交易概览来自 eod_reconciliation，风控来自 engine_snapshot。
                </p>
              </>
            ) : null}
          </div>
        </ScrollArea>
      </div>
    </div>
  )
}
