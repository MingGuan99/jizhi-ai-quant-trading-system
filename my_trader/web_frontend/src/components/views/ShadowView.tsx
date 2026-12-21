import { cstDateKey } from '@/lib/format'
/**
 * ShadowView — Phase 4 S4.1 影子模型日报面板 + Sprint 1-C 启停开关 (2026-05-19).
 *
 * 后端: python/shadow/ (ShadowRunner + ShadowReportBuilder)
 * 端点:
 *   GET  /api/shadow/report           today 聚合 → {success, report: DailyShadowReport | null, warning?}
 *   GET  /api/shadow/report/range     时间窗（历史趋势按日循环）
 *   GET  /api/shadow/journal/tail?n=N 近 N 条 → {success, total, items: ShadowRecord[]}
 *   GET  /api/shadow/status           当前 enabled + source (Sprint 1-C)
 *   POST /api/shadow/toggle           设置 / 清除 runtime_override (Sprint 1-C)
 *
 * Sprint 1-C 起默认启用; 启停经 runtime_override > env > default(true) 三态优先级.
 */
import { useEffect, useState, useCallback, useMemo } from 'react'
import { Eye, RefreshCw, FileText, Power, RotateCcw, LineChart } from 'lucide-react'
import type { EChartsOption } from 'echarts'
import { Card, CardHeader, CardTitle, CardContent, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { EmptyState } from '@/components/ui/empty-state'
import { Switch } from '@/components/ui/switch'
import { Input } from '@/components/ui/input'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { useAppStore } from '@/stores/app'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'

interface ShadowVersionReport {
  version_id: string
  n_pairs: number
  n_errors: number
  n_timeouts: number
  agreement_mean: number | null
  agreement_p50: number | null
  agreement_p10: number | null
  agreement_min: number | null
  latency_us_mean: number | null
  latency_us_p50: number | null
  latency_us_p99: number | null
  latency_us_max: number | null
  avg_bias: number | null
  avg_abs_bias: number | null
  sample_error_messages: string[]
}

interface DailyShadowReport {
  generated_at: string
  period_start: string
  period_end: string
  model_id: string | null
  champion_version_ids: string[]
  total_records: number
  versions: ShadowVersionReport[]
}

interface ShadowReportResponse {
  success: boolean
  report: DailyShadowReport | null
  warning?: string
}

interface ShadowVersionRecord {
  version_id: string
  pred?: unknown[]
  latency_us?: number
  error?: string | null
  timed_out?: boolean
  agreement?: number | null
}

interface ShadowRecord {
  ts: string
  request_id?: string
  model_id: string
  champion_version_id: string
  champion_pred?: unknown[]
  champion_latency_us?: number
  shadows: ShadowVersionRecord[]
  feature_meta?: Record<string, unknown>
  tag?: string
}

interface JournalTailResponse {
  success: boolean
  total: number
  items: ShadowRecord[]
}

type ShadowSource = 'instance_override' | 'runtime_override' | 'env' | 'default'

interface ShadowStatusResponse {
  success: boolean
  enabled: boolean
  source: ShadowSource
  runtime_override: boolean | null
  env_value: string | null
  default: boolean
  // XFU-117 (2026-08-19): 后端 shadow.py /status 已下发但前端此前零消费 ——
  // 生产影子推理跑在 AI Service 进程, 单通道终端不启动该进程, enabled=true
  // 只是配置默认; runner_in_process=false 时「运行中」是幽灵状态 (K1-002)
  runner_in_process?: boolean
  /** runtime_override 仅作用于 web_monitor 进程内 runner, 不跨进程生效 */
  scope?: string
  note?: string | null
}

type HistMetric = 'agreement_mean' | 'n_pairs' | 'latency_us_p99'
type HistChart = 'line' | 'bar'

interface HistPoint {
  date: string
  version_id: string
  agreement_mean: number | null
  n_pairs: number
  latency_us_p99: number | null
}

function _fmtYmd(d: Date): string {
  return cstDateKey(d.getTime())
}

function _todayLocal(): string {
  return _fmtYmd(new Date())
}

function _daysAgoLocal(n: number): string {
  const d = new Date()
  d.setUTCDate(d.getUTCDate() - n)
  return _fmtYmd(d)
}

function _eachDayInclusive(from: string, to: string): string[] {
  const mFrom = /^(\d{4})-(\d{2})-(\d{2})$/.exec(from)
  const mTo = /^(\d{4})-(\d{2})-(\d{2})$/.exec(to)
  if (!mFrom || !mTo) return []
  const start = new Date(`${mFrom[1]}-${mFrom[2]}-${mFrom[3]}T00:00:00+08:00`)
  const end = new Date(`${mTo[1]}-${mTo[2]}-${mTo[3]}T00:00:00+08:00`)
  if (Number.isNaN(start.getTime()) || Number.isNaN(end.getTime()) || start > end) return []
  const out: string[] = []
  const cur = new Date(start)
  while (cur <= end) {
    out.push(_fmtYmd(cur))
    cur.setUTCDate(cur.getUTCDate() + 1)
  }
  return out
}

function _nextDayLocal(day: string): string {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(day)
  if (!m) return day
  const d = new Date(`${m[1]}-${m[2]}-${m[3]}T00:00:00+08:00`)
  d.setUTCDate(d.getUTCDate() + 1)
  return _fmtYmd(d)
}

function fmtPct(v: number | null): string {
  if (v == null || !Number.isFinite(v)) return '—'
  return `${(v * 100).toFixed(1)}%`
}

function fmtMs(us: number | null): string {
  if (us == null || !Number.isFinite(us)) return '—'
  return `${(us / 1000).toFixed(2)}`
}

function fmtNum(v: number | null, digits = 4): string {
  if (v == null || !Number.isFinite(v)) return '—'
  return v.toFixed(digits)
}

function fmtTs(ts: string): string {
  if (!ts) return '—'
  const d = new Date(ts)
  if (Number.isNaN(d.getTime())) return ts
  return d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

function agreementBadgeVariant(v: number | null): 'default' | 'secondary' | 'destructive' | 'outline' {
  if (v == null || !Number.isFinite(v)) return 'outline'
  if (v >= 0.95) return 'default'
  if (v >= 0.8) return 'secondary'
  return 'destructive'
}

function describeSource(s: ShadowSource): string {
  switch (s) {
    case 'instance_override':
      return '实例级强制'
    case 'runtime_override':
      return '运行时覆盖'
    case 'env':
      return '环境变量'
    case 'default':
      return '默认 (Sprint 1-C 起为开)'
    default:
      return s
  }
}

function metricLabel(m: HistMetric): string {
  switch (m) {
    case 'agreement_mean':
      return '一致率 mean'
    case 'n_pairs':
      return '对照对数'
    case 'latency_us_p99':
      return '延迟 p99 (μs)'
    default:
      return m
  }
}

function pickMetric(p: HistPoint, m: HistMetric): number | null {
  if (m === 'agreement_mean') return p.agreement_mean
  if (m === 'n_pairs') return p.n_pairs
  return p.latency_us_p99
}

export function ShadowView() {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: ShadowConfirmDialog } = useConfirm()
  const [report, setReport] = useState<DailyShadowReport | null>(null)
  const [warning, setWarning] = useState<string | null>(null)
  const [journal, setJournal] = useState<ShadowRecord[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [status, setStatus] = useState<ShadowStatusResponse | null>(null)
  const [toggling, setToggling] = useState(false)

  const [histFrom, setHistFrom] = useState(() => _daysAgoLocal(6))
  const [histTo, setHistTo] = useState(() => _todayLocal())
  const [histMetric, setHistMetric] = useState<HistMetric>('agreement_mean')
  const [histChart, setHistChart] = useState<HistChart>('line')
  const [histLoading, setHistLoading] = useState(false)
  const [histPoints, setHistPoints] = useState<HistPoint[]>([])
  const [histError, setHistError] = useState<string | null>(null)
  // XFU-123 (S-cand-10): journal/status 子接口失败态（此前静默）
  const [journalError, setJournalError] = useState<string | null>(null)
  const [statusError, setStatusError] = useState<string | null>(null)

  const refresh = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const [r1, r2, r3] = await Promise.all([
        fetch(apiUrl('/api/shadow/report'), { credentials: 'include', headers: await authHeaders() }),
        fetch(apiUrl('/api/shadow/journal/tail?n=20'), { credentials: 'include', headers: await authHeaders() }),
        fetch(apiUrl('/api/shadow/status'), { credentials: 'include', headers: await authHeaders() }),
      ])
      if (await handleAuthError(r1)) return
      if (await handleAuthError(r2)) return
      if (await handleAuthError(r3)) return
      if (!r1.ok) {
        const t = await r1.text().catch(() => '')
        setError(`报告接口 ${r1.status}: ${t.slice(0, 200)}`)
        setReport(null)
        setWarning(null)
      } else {
        const body = (await r1.json()) as ShadowReportResponse
        setReport(body?.report ?? null)
        setWarning(body?.warning ?? null)
      }
      // XFU-123 (2026-08-19, S-cand-10): r2/r3 失败不再静默 —— 旧实现 503
      // (shadow 模块 import 失败) 时 status=null 徽章永久「状态加载中」+开关死锁,
      // 无任何错误文案。失败态显式标注来源。
      if (r2.ok) {
        const j = (await r2.json()) as JournalTailResponse
        setJournal(Array.isArray(j?.items) ? j.items : [])
        setJournalError(null)
      } else {
        setJournal([])
        setJournalError(`journal 接口 ${r2.status}`)
      }
      if (r3.ok) {
        const s = (await r3.json()) as ShadowStatusResponse
        setStatus(s)
        setStatusError(null)
      } else {
        setStatus(null)
        setStatusError(`status 接口 ${r3.status}（shadow 模块不可用?）`)
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : '网络异常'
      setError(msg)
      toast.error(`影子模型数据加载失败: ${msg}`)
      devNoop('ShadowView:refresh')
    } finally {
      setLoading(false)
    }
  }, [])

  const loadHistory = useCallback(async () => {
    setHistLoading(true)
    setHistError(null)
    try {
      const days = _eachDayInclusive(histFrom, histTo)
      if (days.length === 0) {
        setHistError('日期范围无效（需 YYYY-MM-DD 且起 ≤ 止）')
        setHistPoints([])
        return
      }
      if (days.length > 31) {
        setHistError('最多查询 31 天')
        setHistPoints([])
        return
      }
      const headers = await authHeaders()
      // J-031: 逐日请求由串行改为并行 (Promise.all), 保留逐日错误收集, 结果按 days 顺序拼接
      const dayResults = await Promise.all(days.map(async (day) => {
        const since = `${day}T00:00:00.000+08:00`
        const until = `${_nextDayLocal(day)}T00:00:00.000+08:00`
        const qs = new URLSearchParams({ since, until })
        const r = await fetch(apiUrl(`/api/shadow/report/range?${qs.toString()}`), { credentials: 'include', headers })
        return { day, r }
      }))
      const points: HistPoint[] = []
      for (const { day, r } of dayResults) {
        if (await handleAuthError(r)) return
        if (!r.ok) {
          const t = await r.text().catch(() => '')
          setHistError(`range ${day} ${r.status}: ${t.slice(0, 160)}`)
          setHistPoints([])
          return
        }
        const body = (await r.json()) as ShadowReportResponse
        const vers = body?.report?.versions ?? []
        for (const v of vers) {
          points.push({
            date: day,
            version_id: v.version_id,
            agreement_mean: v.agreement_mean,
            n_pairs: v.n_pairs,
            latency_us_p99: v.latency_us_p99,
          })
        }
      }
      setHistPoints(points)
    } catch (e) {
      const msg = e instanceof Error ? e.message : '网络异常'
      setHistError(msg)
      setHistPoints([])
      toast.error(`影子历史加载失败: ${msg}`)
      devNoop('ShadowView:loadHistory')
    } finally {
      setHistLoading(false)
    }
  }, [histFrom, histTo])

  const postToggle = useCallback(
    async (body: Record<string, unknown>) => {
      setToggling(true)
      try {
        const headers = { ...(await authHeaders()), 'Content-Type': 'application/json' }
        const r = await fetch(apiUrl('/api/shadow/toggle'), {
          credentials: 'include',
          method: 'POST',
          headers,
          body: JSON.stringify(body),
        })
        if (await handleAuthError(r)) return
        if (!r.ok) {
          const t = await r.text().catch(() => '')
          toast.error(`切换失败 ${r.status}: ${t.slice(0, 200)}`)
          return
        }
        const next = (await r.json()) as ShadowStatusResponse
        setStatus(next)
        // XFU-117: toggle 仅作用于 web_monitor 进程内 runner —— 后端 note 如实透出,
        // 防止「已关闭」的假反馈(对 AI Service 进程里的真实影子推理无效)
        toast.success(`影子推理已${next.enabled ? '启用' : '关闭'} (${describeSource(next.source)})${next.note ? ` — ${next.note}` : ''}`)
      } catch (e) {
        toast.error(`切换异常: ${e instanceof Error ? e.message : '网络异常'}`)
      } finally {
        setToggling(false)
      }
    },
    [],
  )

  const onToggleSwitch = useCallback(
    async (checked: boolean) => {
      const ok = await confirmDialog({
        title: checked ? '确认启用影子推理' : '确认关闭影子推理',
        message: checked
          ? '确认启用影子推理？将在旁路运行对照模型（不直连发单）。'
          : '确认关闭影子推理？',
        confirmLabel: checked ? '确认启用' : '确认关闭',
        variant: 'destructive',
      })
      if (!ok) return
      void postToggle({ enabled: checked })
    },
    [postToggle, confirmDialog],
  )

  const onResetOverride = useCallback(async () => {
    const ok = await confirmDialog({
      title: '确认清除运行时覆盖',
      message: '确认清除影子推理运行时覆盖，回退到配置默认值？',
      confirmLabel: '确认清除',
      variant: 'destructive',
    })
    if (!ok) return
    void postToggle({ reset: true })
  }, [postToggle, confirmDialog])

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载触发 refresh, 与 ChatView/AlertsView 等现有 view 同 pattern
    void refresh()
  }, [refresh])

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载触发 loadHistory, 与 ChatView/AlertsView 等现有 view 同 pattern
    void loadHistory()
  // eslint-disable-next-line react-hooks/exhaustive-deps -- 仅 mount 初载; 后续靠「查询」按钮
  }, [])

  const histChartOption: EChartsOption = useMemo(() => {
    const dates = [...new Set(histPoints.map((p) => p.date))].sort()
    const vids = [...new Set(histPoints.map((p) => p.version_id))].sort()
    if (dates.length === 0 || vids.length === 0) {
      return {
        title: {
          text: histLoading ? '加载中…' : '暂无历史数据',
          left: 'center',
          top: 'middle',
          textStyle: { color: '#7e8795', fontSize: 11 },
        },
      }
    }
    const byKey = new Map<string, HistPoint>()
    for (const p of histPoints) {
      byKey.set(`${p.date}\0${p.version_id}`, p)
    }
    return {
      animation: false,
      tooltip: { trigger: 'axis' },
      legend: { data: vids, textStyle: { fontSize: 10 }, type: 'scroll' },
      grid: { left: 48, right: 16, top: 36, bottom: 28 },
      xAxis: {
        type: 'category',
        data: dates,
        axisLabel: { fontSize: 10, color: '#7e8795' },
      },
      yAxis: {
        type: 'value',
        name: metricLabel(histMetric),
        nameTextStyle: { fontSize: 10, color: '#7e8795' },
        axisLabel: { fontSize: 10, color: '#7e8795' },
        splitLine: { lineStyle: { color: '#1b2230' } },
      },
      series: vids.map((vid) => ({
        name: vid,
        type: histChart,
        data: dates.map((d) => {
          const p = byKey.get(`${d}\0${vid}`)
          if (!p) return null
          const v = pickMetric(p, histMetric)
          return v == null || !Number.isFinite(v) ? null : v
        }),
        showSymbol: histChart === 'line',
        smooth: histChart === 'line',
      })),
    }
  }, [histPoints, histMetric, histChart, histLoading])

  const versions = report?.versions ?? []
  const championIds = report?.champion_version_ids ?? []

  return (
    <ScrollArea className="h-full">
      <div className="space-y-4 p-4">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Eye className="h-4 w-4 text-primary" />
            <h2 className="text-sm font-semibold">影子模型日报 — Phase 4 S4.1</h2>
            {status ? (
              <Badge
                variant={status.enabled && status.runner_in_process !== false ? 'default' : 'secondary'}
                className="text-[10px]"
                aria-label={`shadow-${status.enabled ? 'on' : 'off'}-${status.source}`}
                title={status.note ?? undefined}
              >
                {status.enabled
                  ? status.runner_in_process === false
                    ? '未运行 · 进程外无 runner（配置默认开）'
                    : '运行中'
                  : '已关闭'}{' '}
                · {describeSource(status.source)}
              </Badge>
            ) : statusError ? (
              <Badge variant="destructive" className="text-[10px]" title={statusError}>
                状态不可用 · {statusError}
              </Badge>
            ) : (
              <Badge variant="outline" className="text-[10px]">状态加载中</Badge>
            )}
          </div>
          <div className="flex gap-2">
                        <Button size="sm" variant="outline" onClick={() => void refresh()} disabled={loading}>
              <RefreshCw className={loading ? 'mr-1 h-3.5 w-3.5 animate-spin' : 'mr-1 h-3.5 w-3.5'} />
              刷新
            </Button>
          </div>
        </div>

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-2 text-xs">
              <Power className="h-3.5 w-3.5" />
              启停开关 — Sprint 1-C
            </CardTitle>
            <CardDescription className="text-[10px]">
              三态优先级:运行时覆盖 &gt; 环境变量 &gt; 默认 (Sprint 1-C 起默认开启).
              {status?.runtime_override != null && (
                <span className="ml-1">当前已强制 <code>{String(status.runtime_override)}</code>;</span>
              )}
              {status?.env_value != null && (
                <span className="ml-1"><code>MT_SHADOW_ENABLED={status.env_value}</code>;</span>
              )}
            </CardDescription>
          </CardHeader>
          <CardContent className="flex items-center gap-3 pt-2">
            <Switch
              checked={Boolean(status?.enabled)}
              onCheckedChange={onToggleSwitch}
              disabled={!isAdmin || toggling || !status}
              label="影子推理启停"
            />
            <span className="text-[11px] text-muted-foreground">
              {status?.enabled
                ? status.runner_in_process === false
                  ? '配置为开启,但本终端无影子推理进程(AI Service 未启动)'
                  : '影子推理正在并行运行'
                : '影子推理已关闭'}
              {!isAdmin && '（非 admin 只读）'}
            </span>
            <Button
              size="sm"
              variant="ghost"
              className="ml-auto"
              onClick={onResetOverride}
              disabled={!isAdmin || toggling || !status || status.runtime_override == null}
            >
              <RotateCcw className="mr-1 h-3.5 w-3.5" />
              重置覆盖
            </Button>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-2 text-xs">
              <LineChart className="h-3.5 w-3.5" />
              历史趋势 — report/range
            </CardTitle>
            <CardDescription className="text-[10px]">
              按日调用 /api/shadow/report/range（+08:00 日界），最多 31 天；指标取自 versions[].
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3 pt-2">
            <div className="flex flex-wrap items-end gap-2">
              <label className="space-y-1">
                <span className="text-[10px] text-muted-foreground">起</span>
                <Input
                  type="date"
                  value={histFrom}
                  onChange={(e) => setHistFrom(e.target.value)}
                  className="h-8 w-[140px] text-[11px]"
                />
              </label>
              <label className="space-y-1">
                <span className="text-[10px] text-muted-foreground">止</span>
                <Input
                  type="date"
                  value={histTo}
                  onChange={(e) => setHistTo(e.target.value)}
                  className="h-8 w-[140px] text-[11px]"
                />
              </label>
              <label className="space-y-1">
                <span className="text-[10px] text-muted-foreground">指标</span>
                <select
                  value={histMetric}
                  onChange={(e) => setHistMetric(e.target.value as HistMetric)}
                  className="flex h-8 rounded-md border border-input bg-background px-2 text-[11px]"
                  aria-label="历史指标"
                >
                  <option value="agreement_mean">一致率 mean</option>
                  <option value="n_pairs">对照对数</option>
                  <option value="latency_us_p99">延迟 p99 (μs)</option>
                </select>
              </label>
              <label className="space-y-1">
                <span className="text-[10px] text-muted-foreground">图表</span>
                <select
                  value={histChart}
                  onChange={(e) => setHistChart(e.target.value as HistChart)}
                  className="flex h-8 rounded-md border border-input bg-background px-2 text-[11px]"
                  aria-label="图表类型"
                >
                  <option value="line">折线</option>
                  <option value="bar">柱状</option>
                </select>
              </label>
              <Button
                size="sm"
                variant="outline"
                className="h-8"
                onClick={() => void loadHistory()}
                disabled={histLoading}
                aria-label="查询影子历史"
              >
                <RefreshCw className={histLoading ? 'mr-1 h-3.5 w-3.5 animate-spin' : 'mr-1 h-3.5 w-3.5'} />
                查询
              </Button>
            </div>
            {histError && (
              <p className="text-[11px] text-destructive">{histError}</p>
            )}
            <div role="img" aria-label="影子历史趋势图">
              <EChartsWrapper
                option={histChartOption}
                style={{ height: 240 }}
                aria-label="影子策略历史趋势图: 横轴为日期, 纵轴为 agreement/n_pairs/latency 值"
              />
            </div>
          </CardContent>
        </Card>

        {error && (
          <Card className="border-destructive/40 bg-destructive/5">
            <CardContent className="p-3 text-xs text-destructive">{error}</CardContent>
          </Card>
        )}

        {warning && !error && (
          <Card className="border-amber-500/40 bg-amber-500/5">
            <CardContent className="p-3 text-[11px] text-amber-700 dark:text-amber-400">
              {warning === 'no_shadow_journal_files'
                ? '尚未生成 shadow_predictions.jsonl — 检查 MT_SHADOW_ENABLED / MT_SHADOW_LOG_DIR'
                : warning}
            </CardContent>
          </Card>
        )}

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs">影子 vs 冠军 一致率</CardTitle>
            <CardDescription className="text-[10px]">
              {report
                ? `期间: ${report.period_start || '—'} → ${report.period_end || '—'} · 样本 ${report.total_records} · 冠军版本 ${championIds.length ? championIds.join(', ') : '—'}`
                : 'shadow == champion (version_id) 自动跳过. 影子永远不发单, 只观测.'}
            </CardDescription>
          </CardHeader>
          <CardContent className="p-0">
            {loading && !report ? (
              <div className="space-y-2 p-3">
                <div className="h-4 w-3/4 animate-pulse rounded bg-muted" />
                <div className="h-4 w-1/2 animate-pulse rounded bg-muted" />
              </div>
            ) : versions.length === 0 ? (
              <EmptyState
                icon={Eye}
                title={
                  status == null
                    ? '加载状态中…'
                    : status.enabled
                    ? '今日暂无影子记录'
                    : '影子推理当前已关闭'
                }
                description={
                  status == null
                    ? ''
                    : status.enabled
                    ? '已启用,需要至少一个 shadow_version_id 注册到 InferenceGateway 才会出对照'
                    : `通过"启停开关"或环境变量 MT_SHADOW_ENABLED 重新启用; 当前 source=${describeSource(status.source)}`
                }
              />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-[11px]">
                  <thead className="bg-muted/40">
                    <tr>
                      <th className="px-2 py-1 text-left font-medium">影子版本</th>
                      <th className="px-2 py-1 text-right font-medium">对照</th>
                      <th className="px-2 py-1 text-right font-medium">错误</th>
                      <th className="px-2 py-1 text-right font-medium">超时</th>
                      <th className="px-2 py-1 text-right font-medium">一致率 (mean)</th>
                      <th className="px-2 py-1 text-right font-medium">一致率 (p10)</th>
                      <th className="px-2 py-1 text-right font-medium">|偏差| 均值</th>
                      <th className="px-2 py-1 text-right font-medium">延迟 p99 (ms)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {versions.map((v) => (
                      <tr key={v.version_id} className="border-t">
                        <td className="px-2 py-1 font-mono">{v.version_id}</td>
                        <td className="px-2 py-1 text-right tabular-nums">{v.n_pairs}</td>
                        <td className="px-2 py-1 text-right tabular-nums">
                          {v.n_errors > 0 ? (
                            <span className="text-destructive">{v.n_errors}</span>
                          ) : (
                            v.n_errors
                          )}
                        </td>
                        <td className="px-2 py-1 text-right tabular-nums">
                          {v.n_timeouts > 0 ? (
                            <span className="text-amber-600">{v.n_timeouts}</span>
                          ) : (
                            v.n_timeouts
                          )}
                        </td>
                        <td className="px-2 py-1 text-right tabular-nums">
                          <Badge variant={agreementBadgeVariant(v.agreement_mean)} className="text-[10px]">
                            {fmtPct(v.agreement_mean)}
                          </Badge>
                        </td>
                        <td className="px-2 py-1 text-right tabular-nums text-muted-foreground">{fmtPct(v.agreement_p10)}</td>
                        <td className="px-2 py-1 text-right tabular-nums">{fmtNum(v.avg_abs_bias)}</td>
                        <td className="px-2 py-1 text-right tabular-nums">{fmtMs(v.latency_us_p99)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-2 text-xs">
              <FileText className="h-3.5 w-3.5" />
              Journal Tail (近 20 条)
            </CardTitle>
            <CardDescription className="text-[10px]">
              {/* XFU-117: 与实现对齐 —— /journal/tail 读 web_monitor 进程内内存 journal
                  (shadow.py docstring 明示生产影子推理在 AI Service 进程, 本地多半为空),
                  旧文案声称"jsonl 直读"会误导用户去排查 MT_SHADOW_LOG_DIR */}
              进程内 journal 尾读(单通道终端常为空; 生产影子推理在 AI Service 进程).
            </CardDescription>
          </CardHeader>
          <CardContent>
            {journal.length === 0 ? (
              <p className="text-[11px] text-muted-foreground">
                {journalError ? <span className="text-destructive">加载失败（{journalError}）</span> : '暂无记录'}
              </p>
            ) : (
              <div className="space-y-1 font-mono text-[10px]">
                {journal.map((rec, i) => {
                  const shadows = rec.shadows ?? []
                  return (
                    <div key={rec.request_id ?? i} className="flex items-center gap-2 border-b border-border/40 py-1">
                      <span className="text-muted-foreground">{fmtTs(rec.ts)}</span>
                      <span className="text-primary">{rec.model_id}</span>
                      <span className="text-muted-foreground">
                        vs {shadows.length} shadow{shadows.length === 1 ? '' : 's'}
                      </span>
                    </div>
                  )
                })}
              </div>
            )}
          </CardContent>
        </Card>
      </div>
      <ShadowConfirmDialog />
    </ScrollArea>
  )
}
