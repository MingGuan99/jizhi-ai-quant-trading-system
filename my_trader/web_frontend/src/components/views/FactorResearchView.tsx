type RankedFactor = FactorMetric & { expression: string; id: string; status: string }
import type { ApiResponse, ParseResult } from './factor/types'
import { useEffect, useState, useCallback, useRef } from 'react'
import { FlaskConical, Search, TrendingUp, Loader2, History, Code2, RefreshCw, Play, Square, BarChart3, Radio, PowerOff, CheckCircle2, XCircle, LineChart, Layers } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Textarea } from '@/components/ui/textarea'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { parseNumberInput } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'
import { consumeFactorTab, FACTOR_TAB_EVENT, type FactorTab } from '@/lib/navIntent'
import { useConfirm } from '@/hooks/useConfirm'
import { ICVisualizationPanel } from '@/components/views/factor/ICVisualizationPanel'
import { FactorExpressionEditor } from '@/components/views/factor/FactorExpressionEditor'

// Owner 发布/停用必须携带完整 CoreLedger 运行上下文 descriptor（后端强制 fail-closed）；
// 页面不自行编造运行身份，由管理员粘贴编排器/CLI 生成的 descriptor。
const RUNTIME_CONTEXT_PLACEHOLDER =
  '{"ledger_path": "D:/runtime/core.sqlite", "source_revision": "...", "target_revision": "...", "candidate_id": "...", "platform_run_id": "...", "quality_evidence_ref": {"quality_evidence_id": "..."}, "quality_receipt_id": "...", "bridge": "record_quality_manifest_pair"}'

function parseRuntimeContext(raw: string): Record<string, unknown> | null {
  const text = raw.trim()
  if (!text) return null
  try {
    const parsed: unknown = JSON.parse(text)
    return parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : null
  } catch {
    return null
  }
}

function apiErrorMessage(payload: unknown, fallback: string): string {
  if (payload !== null && typeof payload === 'object') {
    const record = payload as Record<string, unknown>
    if (typeof record.detail === 'string' && record.detail.trim()) return record.detail
    if (typeof record.error === 'string' && record.error.trim()) return record.error
  }
  return fallback
}

interface FactorStats {
  total_factors: number
  by_status: Record<string, number>
  by_source: Record<string, number>
  total_evolution_runs: number
  total_metric_records: number
}

interface FactorEntry {
  id: string
  expression: string
  display_name: string | null
  category: string | null
  source: string
  status: string
  created_at: string
  description?: string | null
}

interface FactorMetric {
  ic: number
  rank_ic: number
  sharpe: number
  max_drawdown: number
  turnover?: number
  eval_date: string
  universe: string
}

interface EvolutionRun {
  run_id: string
  config_json: string
  best_expression: string
  best_ic: number
  best_rank_ic: number
  best_fitness: number
  n_generations: number
  elapsed_s: number
  created_at: string
}


interface PipelineState {
  running: boolean
  stage: string
  progress: number
  started_at: string | null
  error: string | null
  result_summary: {
    n_candidates: number
    n_backtest: number
    n_registered: number
    best_sharpe: number
    total_elapsed_s: number
  } | null
  params?: Record<string, unknown>
}

interface DiagnoseResult {
  expression: string
  score: number
  verdict: string
  decay: {
    horizons: number[]
    ic_by_horizon: Record<string, number>
    half_life_days: number | null
    decay_curve: { horizons: number[]; ic: number[]; rank_ic: number[]; ic_ir: number[] }
  } | null
  quantile: {
    n_quantiles: number
    quantile_returns: Record<string, number>
    long_short_spread: number
    spread_monotonic: boolean
    quantile_curve: { quantiles: number[]; returns: number[] }
  } | null
  stability: {
    ic_ir: number
    ic_mean: number
    ic_std: number
    ic_positive_ratio: number
    rank_autocorr: number
  } | null
}


interface SignalCheckData {
  passed: boolean
  ic_ir: number
  ic_ir_ok: boolean
  spread: number
  spread_ok: boolean
  score: number
  score_ok: boolean
  ic_positive_ratio: number
  ic_positive_ratio_ok: boolean
  rank_autocorr: number
  rank_autocorr_ok: boolean
  reasons: string[]
  diagnostics: { score: number; verdict: string }
}

interface SignalPublishData {
  factor_id: string
  expression: string
  n_dates: number
  n_instruments_avg: number
  signal_root: string
  diagnostics_snapshot: Record<string, unknown>
  thresholds: Record<string, number>
  check_result: Record<string, unknown>
}

interface ActiveSignal {
  factor_id: string
  active: boolean
  metadata: SignalPublishData | null
}

interface SignalThresholds {
  ic_ir_min: number
  spread_min: number
  score_min: number
}

const SOURCE_LABELS: Record<string, string> = { manual: '手动', auto_gen: '自动', imported: '导入' }
const STATUS_COLORS: Record<string, string> = {
  candidate: 'bg-slate-500', selected: 'bg-amber-500', active: 'bg-emerald-500',
  retired: 'bg-gray-400', rejected: 'bg-destructive',
}
const STATUS_LABELS: Record<string, string> = {
  candidate: '候选', selected: '选中', active: '生产', retired: '退役', rejected: '淘汰',
}

const STAGE_LABELS: Record<string, string> = {
  idle: '空闲', starting: '启动中', loading: '加载数据', evolving: '遗传演化',
  diagnosing: '因子诊断', backtesting: '回测验证', storing: '入库保存',
  reporting: '生成报告', done: '完成', error: '错误', stopped: '已停止',
}

function ICBadge({ value }: { value: number | null | undefined }) {
  const v = value ?? 0
  // 红涨绿跌设计令牌（色盲模式自动切换安全配色），弱正档保留 amber 提示强度不足
  const cls = v >= 0.05 ? 'text-up' : v >= 0.03 ? 'text-amber-400' : v <= -0.03 ? 'text-down' : 'text-muted-foreground'
  return <span className={cn('font-mono tabular-nums text-sm', cls)}>{v >= 0 ? '+' : ''}{v.toFixed(4)}</span>
}

const CHART_THEME = {
  textStyle: { color: '#94a3b8' },
  backgroundColor: 'transparent',
}

export function FactorResearchView() {
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: FactorResearchConfirmDialog } = useConfirm()
  const [stats, setStats] = useState<FactorStats | null>(null)
  const [factors, setFactors] = useState<FactorEntry[]>([])
  const [topFactors, setTopFactors] = useState<(RankedFactor)[]>([])
  const [evolutions, setEvolutions] = useState<EvolutionRun[]>([])
  const [loading, setLoading] = useState(false)
  const [searchQ, setSearchQ] = useState('')
  const [searchResults, setSearchResults] = useState<FactorEntry[]>([])
  const [parseResult, setParseResult] = useState<ParseResult | null>(null)
  const [parseError, setParseError] = useState<string | null>(null)
  const [selectedFactor, setSelectedFactor] = useState<string | null>(null)
  const [factorDetail, setFactorDetail] = useState<{
    factor: FactorEntry
    metrics: FactorMetric[]
  } | null>(null)
  const [activeTab, setActiveTab] = useState<FactorTab>(() => consumeFactorTab('top'))
  useEffect(() => {
    const onTab = (e: Event) => {
      const tab = (e as CustomEvent<{ tab?: FactorTab }>).detail?.tab
      if (tab) {
        setActiveTab(tab)
        consumeFactorTab(tab)
      }
    }
    window.addEventListener(FACTOR_TAB_EVENT, onTab)
    return () => window.removeEventListener(FACTOR_TAB_EVENT, onTab)
  }, [])
  const [statusFilter, setStatusFilter] = useState('')
  const [sourceFilter, setSourceFilter] = useState('')

  const [pipelineState, setPipelineState] = useState<PipelineState>({
    running: false, stage: 'idle', progress: 0, started_at: null, error: null, result_summary: null,
  })

  const [diagnoseResult, setDiagnoseResult] = useState<DiagnoseResult | null>(null)
  const [diagnoseLoading, setDiagnoseLoading] = useState(false)
  const [diagnoseError, setDiagnoseError] = useState<string | null>(null)

  const [signalCheckResult, setSignalCheckResult] = useState<SignalCheckData | null>(null)
  const [signalCheckLoading, setSignalCheckLoading] = useState(false)
  const [signalPublishResult, setSignalPublishResult] = useState<SignalPublishData | null>(null)
  const [signalPublishLoading, setSignalPublishLoading] = useState(false)
  const [signalPublishError, setSignalPublishError] = useState<string | null>(null)
  const [activeSignals, setActiveSignals] = useState<ActiveSignal[]>([])
  const [signalThresholds, setSignalThresholds] = useState<SignalThresholds>({
    ic_ir_min: 0.5, spread_min: 0.002, score_min: 3.0,
  })
  const [runtimeContextJson, setRuntimeContextJson] = useState('')

  const [chartTab, setChartTab] = useState('decay')

  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null)
  // J-018: startPipeline 连点 in-flight 守卫 (pollRef 覆盖泄漏的根因防线)
  const pipelineStartingRef = useRef(false)
  // R40-02：mount/unmount 守卫 — pipeline 2s 轮询及多个手动触发的 fetch 在组件卸载后 resolve 不再调 setState
  const mountedRef = useRef(true)
  // 续 poll 自引用绕行：interval 回调经 ref 取最新 loadPipelineStatus，
  // 避免在 useCallback 自身初始化器里引用自身（react-hooks/immutability 告警 + TDZ 风险）。
  const loadPipelineStatusRef = useRef<() => Promise<void>>(async () => {})
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  const loadStats = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<FactorStats>>(apiUrl('/api/factors/stats'))
      if (mountedRef.current && r.ok && r.data?.success) setStats(r.data.data)
    } catch { /* silent */ }
  }, [])

  const loadTop = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<(RankedFactor)[]>>(
        apiUrl('/api/factors/top?limit=50&min_ic=0'))
      if (mountedRef.current && r.ok && r.data?.success) setTopFactors(r.data.data)
    } catch { /* silent */ }
  }, [])

  const loadEvolutions = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<EvolutionRun[]>>(apiUrl('/api/factors/evolution_runs?limit=20'))
      if (mountedRef.current && r.ok && r.data?.success) setEvolutions(r.data.data)
    } catch { /* silent */ }
  }, [])

  const loadFactors = useCallback(async () => {
    if (!mountedRef.current) return
    setLoading(true)
    try {
      const params = new URLSearchParams()
      if (statusFilter) params.set('status', statusFilter)
      if (sourceFilter) params.set('source', sourceFilter)
      params.set('limit', '100')
      const r = await fetchWithAuth<ApiResponse<FactorEntry[]>>(apiUrl(`/api/factors/list?${params}`))
      if (mountedRef.current && r.ok && r.data?.success) setFactors(r.data.data)
    } catch { /* silent */ }
    finally { if (mountedRef.current) setLoading(false) }
  }, [statusFilter, sourceFilter])

  const doSearch = useCallback(async () => {
    if (!searchQ.trim()) return
    try {
      const r = await fetchWithAuth<ApiResponse<FactorEntry[]>>(
        apiUrl(`/api/factors/search?q=${encodeURIComponent(searchQ)}&limit=30`))
      if (mountedRef.current && r.ok && r.data?.success) setSearchResults(r.data.data)
    } catch { /* silent */ }
  }, [searchQ])

  const doParse = useCallback(async () => {
    if (!searchQ.trim()) return
    try {
      const r = await fetchWithAuth<ApiResponse<ParseResult>>(
        apiUrl(`/api/factors/parse?expr=${encodeURIComponent(searchQ)}`))
      if (!mountedRef.current) return
      const j = r.data
      if (j?.success) {
        setParseResult(j.data)
        setParseError(null)
      } else {
        setParseResult(null)
        setParseError(j?.error || 'Parse failed')
      }
    } catch { /* silent */ }
  }, [searchQ])

  const doDiagnose = useCallback(async (expr: string) => {
    if (!mountedRef.current) return
    setDiagnoseLoading(true)
    setDiagnoseError(null)
    try {
      const r = await fetchWithAuth<ApiResponse<DiagnoseResult>>(
        apiUrl(`/api/factors/diagnose?expr=${encodeURIComponent(expr)}`))
      if (!mountedRef.current) return
      if (r.data?.success) {
        setDiagnoseResult(r.data.data)
      } else {
        setDiagnoseResult(null)
        setDiagnoseError(r.data?.error || 'Diagnose failed')
      }
    } catch (e) {
      if (mountedRef.current) {
        setDiagnoseError(String(e))
        setDiagnoseResult(null)
      }
    } finally {
      if (mountedRef.current) setDiagnoseLoading(false)
    }
  }, [])

  const doSignalCheck = useCallback(async (expr: string) => {
    if (!mountedRef.current) return
    setSignalCheckLoading(true)
    setSignalCheckResult(null)
    setSignalPublishError(null)
    try {
      const res = await fetch(apiUrl('/api/factors/signal/check'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ expression: expr, thresholds: signalThresholds }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (!mountedRef.current) return
      if (j.success) {
        setSignalCheckResult(j.data)
      } else {
        setSignalPublishError(j.error || '检查失败')
      }
    } catch (e) {
      if (mountedRef.current) setSignalPublishError(String(e))
    } finally {
      if (mountedRef.current) setSignalCheckLoading(false)
    }
  }, [signalThresholds])

  const loadActiveSignals = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<ActiveSignal[]>>(apiUrl('/api/factors/signal/list'))
      if (mountedRef.current && r.ok && r.data?.success) setActiveSignals(r.data.data)
    } catch { /* silent */ }
  }, [])

  const doSignalPublish = useCallback(async (expr: string) => {
    if (!mountedRef.current) return
    const runtimeContext = parseRuntimeContext(runtimeContextJson)
    if (runtimeContext === null) {
      setSignalPublishError('发布信号需要 CoreLedger 运行上下文 descriptor（JSON 对象）')
      return
    }
    const ok = await confirmDialog({
      title: '确认发布因子信号',
      message: `确认发布因子信号？\n表达式: ${expr.slice(0, 120)}\n阈值: IC_IR≥${signalThresholds.ic_ir_min} / spread≥${signalThresholds.spread_min} / score≥${signalThresholds.score_min}\n发布后策略端可订阅。`,
      confirmLabel: '确认发布',
      variant: 'destructive',
    })
    if (!ok) return
    setSignalPublishLoading(true)
    setSignalPublishResult(null)
    setSignalPublishError(null)
    try {
      const res = await fetch(apiUrl('/api/factors/signal/publish'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({
          expression: expr,
          thresholds: signalThresholds,
          runtime_context: runtimeContext,
        }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (!mountedRef.current) return
      if (j.success) {
        setSignalPublishResult(j.data)
        toast.success(`信号已发布: ${j.data.factor_id}`)
        loadActiveSignals()
      } else {
        const message = apiErrorMessage(j, '发布失败')
        setSignalPublishError(message)
        toast.error(message)
      }
    } catch (e) {
      if (mountedRef.current) {
        setSignalPublishError(String(e))
        toast.error('发布失败')
      }
    } finally {
      if (mountedRef.current) setSignalPublishLoading(false)
    }
  }, [signalThresholds, runtimeContextJson, loadActiveSignals, confirmDialog])

  const deactivateSignal = useCallback(async (factorId: string) => {
    const runtimeContext = parseRuntimeContext(runtimeContextJson)
    if (runtimeContext === null) {
      toast.error('停用信号需要 CoreLedger 运行上下文 descriptor（JSON 对象）')
      return
    }
    const ok = await confirmDialog({
      title: '确认停用因子信号',
      message: `确认停用因子信号「${factorId}」？策略端将不再消费该信号。`,
      confirmLabel: '确认停用',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl('/api/factors/signal/deactivate'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ factor_id: factorId, runtime_context: runtimeContext }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (j.success) {
        toast.success(`信号已停用: ${factorId}`)
        loadActiveSignals()
      } else {
        toast.error(apiErrorMessage(j, '停用失败'))
      }
    } catch {
      toast.error('停用失败')
    }
  }, [runtimeContextJson, loadActiveSignals, confirmDialog])

  const loadPipelineStatus = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<PipelineState>>(apiUrl('/api/factors/pipeline/status'))
      if (mountedRef.current && r.ok && r.data?.success) {
        setPipelineState(r.data.data)
        if (r.data.data.running && !pollRef.current) {
          // 重挂载续 poll：组件卸载时清理了 interval，若 pipeline 仍在跑，
          // 仅在 startPipeline 里起轮询会导致重进页面后状态永远停在中间态。
          pollRef.current = setInterval(() => { void loadPipelineStatusRef.current() }, 2000)
        } else if (!r.data.data.running && pollRef.current) {
          clearInterval(pollRef.current)
          pollRef.current = null
          loadStats()
          loadTop()
          loadEvolutions()
          toast.success('Pipeline 完成')
        }
      }
    } catch { /* silent */ }
  }, [loadStats, loadTop, loadEvolutions])

  // 同步最新实现到 ref — 续 poll 的 interval 回调经此间接调用（见 loadPipelineStatusRef 声明注释）
  useEffect(() => { loadPipelineStatusRef.current = loadPipelineStatus }, [loadPipelineStatus])

  const startPipeline = useCallback(async () => {
    // J-018: 连点启动会覆盖 pollRef 使旧 interval 引用丢失永不清理, 2s 轮询翻倍泄漏;
    // in-flight 守卫拒掉并发第二次, 成功分支起 interval 前再清一次兜底
    if (pipelineStartingRef.current) return
    pipelineStartingRef.current = true
    try {
      const res = await fetch(apiUrl('/api/factors/pipeline/run'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ diagnose: true, correlate: true, cost_scan: false, rolling: false }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (j.success) {
        toast.success('Pipeline 已启动')
        loadPipelineStatus()
        if (pollRef.current) clearInterval(pollRef.current)
        pollRef.current = setInterval(loadPipelineStatus, 2000)
      } else {
        toast.error(j.error || '启动失败')
      }
    } catch {
      toast.error('启动 Pipeline 失败')
    } finally {
      pipelineStartingRef.current = false
    }
  }, [loadPipelineStatus])

  const stopPipeline = useCallback(async () => {
    try {
      const res = await fetch(apiUrl('/api/factors/pipeline/stop'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders() },
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false }))
      if (j.success) toast.success('Pipeline 已请求停止')
    } catch {
      toast.error('停止失败')
    }
  }, [])

  const loadDetail = useCallback(async (id: string) => {
    try {
      const r = await fetchWithAuth<ApiResponse<{ factor: FactorEntry; metrics: FactorMetric[] }>>(
        apiUrl(`/api/factors/${id}`))
      if (mountedRef.current && r.ok && r.data?.success) {
        setSelectedFactor(id)
        setFactorDetail(r.data.data)
      }
    } catch { /* silent */ }
  }, [])

  const updateStatus = useCallback(async (id: string, status: string) => {
    try {
      const res = await fetch(apiUrl(`/api/factors/${id}/status`), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ status }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (res.ok) {
        toast.success(`Factor ${id} → ${STATUS_LABELS[status] || status}`)
        loadTop()
        loadFactors()
        loadStats()
      }
    } catch {
      toast.error('Update failed')
    }
  }, [loadTop, loadFactors, loadStats])

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 挂载时批量 fetch 因子研究面板初始数据，多个 setState 由后端响应触发；mount-only
    loadStats()
    loadTop()
    loadEvolutions()
    loadActiveSignals()
    loadPipelineStatus()
    return () => { if (pollRef.current) clearInterval(pollRef.current) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 切到 browse tab 时按需懒加载因子列表，由用户交互门控（activeTab）
    if (activeTab === 'browse') loadFactors()
  }, [activeTab, loadFactors])

  const decayChartOption = diagnoseResult?.decay?.decay_curve ? {
    ...CHART_THEME,
    tooltip: { trigger: 'axis' as const },
    legend: { data: ['IC', 'Rank IC'], textStyle: { color: '#94a3b8' } },
    xAxis: {
      type: 'category' as const,
      data: diagnoseResult.decay.decay_curve.horizons.map(h => `T+${h}`),
      axisLabel: { color: '#94a3b8', fontSize: 10 },
    },
    yAxis: {
      type: 'value' as const,
      axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v: number) => v.toFixed(4) },
    },
    series: [
      {
        name: 'IC',
        type: 'line' as const,
        data: diagnoseResult.decay.decay_curve.ic,
        smooth: true,
        itemStyle: { color: '#f59e0b' },
        lineStyle: { width: 2 },
      },
      {
        name: 'Rank IC',
        type: 'line' as const,
        data: diagnoseResult.decay.decay_curve.rank_ic,
        smooth: true,
        itemStyle: { color: '#3b82f6' },
        lineStyle: { width: 2 },
      },
    ],
    grid: { top: 40, right: 16, bottom: 30, left: 50 },
  } : null

  const quantileChartOption = diagnoseResult?.quantile?.quantile_curve ? {
    ...CHART_THEME,
    tooltip: { trigger: 'axis' as const },
    title: {
      // J-006: 数据不足时后端返回 null (NaN 经 JSONResponse 转 null), 显示 — 而非 0.00% 伪数值
      text: `Long-Short Spread: ${Number.isFinite(diagnoseResult.quantile.long_short_spread) ? (diagnoseResult.quantile.long_short_spread * 100).toFixed(2) + '%' : '—'}`,
      textStyle: { color: '#94a3b8', fontSize: 11 },
    },
    xAxis: {
      type: 'category' as const,
      data: diagnoseResult.quantile.quantile_curve.quantiles.map(q => `Q${q}`),
      axisLabel: { color: '#94a3b8', fontSize: 10 },
    },
    yAxis: {
      type: 'value' as const,
      axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v: number) => (v * 100).toFixed(3) + '%' },
    },
    series: [{
      type: 'bar' as const,
      data: diagnoseResult.quantile.quantile_curve.returns.map((v, i) => ({
        value: v,
        itemStyle: {
          color: i === 0 ? '#10b981'
            : i === diagnoseResult.quantile!.quantile_curve.returns.length - 1 ? '#ef4444'
            : '#3b82f6',
        },
      })),
      barWidth: '60%',
    }],
    grid: { top: 40, right: 16, bottom: 30, left: 60 },
  } : null

  return (
    <div className="flex flex-col h-full p-4 gap-4">
      {/* Header */}
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-3">
          <FlaskConical className="h-6 w-6 text-amber-400" />
          <div>
            <h2 className="text-lg font-semibold">因子研究</h2>
            <p className="text-xs text-muted-foreground">
              因子自动挖掘 · IC 排名 · 表达式解析 · 诊断图表 · 生命周期管理
            </p>
          </div>
        </div>
        <div className="flex gap-2">
          {/* Pipeline controls */}
          {pipelineState.running ? (
            <>
              <div className="flex items-center gap-2 text-xs bg-amber-950/60 border border-amber-800/40 rounded px-2">
                <Loader2 className="h-3.5 w-3.5 animate-spin text-amber-400" />
                <span className="text-amber-300">
                  {STAGE_LABELS[pipelineState.stage] || pipelineState.stage} {(pipelineState.progress * 100).toFixed(0)}%
                </span>
              </div>
              <Button variant="outline" size="sm" onClick={stopPipeline} className="text-destructive border-destructive/40">
                <Square className="h-4 w-4 mr-1" />停止
              </Button>
            </>
          ) : (
            <Button variant="default" size="sm" onClick={startPipeline} className="bg-amber-600 hover:bg-amber-700">
              <Play className="h-4 w-4 mr-1" />启动 Pipeline
            </Button>
          )}
          <Button variant="outline" size="sm" onClick={() => { loadStats(); loadTop(); loadEvolutions(); loadPipelineStatus() }}>
            <RefreshCw className="h-4 w-4 mr-1" />刷新
          </Button>
          {/* [Phase 3 PR-E] AskAI — 因子提议 / IC 解读 / 下一步实验 */}
                  </div>
      </div>

      {/* Pipeline error */}
      {pipelineState.error && (
        <Card className="border-destructive/40 bg-destructive/10">
          <CardContent className="py-3">
            <div className="text-xs text-destructive">{pipelineState.error}</div>
          </CardContent>
        </Card>
      )}

      {/* Pipeline result summary */}
      {pipelineState.result_summary && (
        <Card className="border-emerald-900/40 bg-emerald-950/20">
          <CardContent className="py-2 px-4">
            <div className="flex gap-6 text-xs">
              <span>候选: <b className="text-emerald-400">{pipelineState.result_summary.n_candidates}</b></span>
              <span>回测: <b className="text-emerald-400">{pipelineState.result_summary.n_backtest}</b></span>
              <span>入库: <b className="text-emerald-400">{pipelineState.result_summary.n_registered}</b></span>
              <span>最佳 Sharpe: <b className="text-emerald-400">{Number.isFinite(pipelineState.result_summary.best_sharpe) ? pipelineState.result_summary.best_sharpe.toFixed(3) : '—'}</b></span>
              <span>耗时: <b className="text-emerald-400">{Number.isFinite(pipelineState.result_summary.total_elapsed_s) ? `${pipelineState.result_summary.total_elapsed_s.toFixed(1)}s` : '—'}</b></span>
            </div>
          </CardContent>
        </Card>
      )}

      {/* Pipeline progress bar (if running) */}
      {pipelineState.running && (
        <div className="bg-card border rounded h-1.5 overflow-hidden">
          <div
            className="h-full bg-amber-500 transition-all duration-500 rounded"
            style={{ width: `${(pipelineState.progress * 100).toFixed(1)}%` }}
          />
        </div>
      )}

      {/* Stats bar */}
      {stats && (
        <div className="grid grid-cols-5 gap-3">
          <Card className="py-2 px-3">
            <div className="text-xs text-muted-foreground">因子总数</div>
            <div className="text-xl font-bold tabular-nums">{stats.total_factors}</div>
          </Card>
          <Card className="py-2 px-3">
            <div className="text-xs text-muted-foreground">生产中</div>
            <div className="text-xl font-bold tabular-nums text-emerald-400">{stats.by_status.active || 0}</div>
          </Card>
          <Card className="py-2 px-3">
            <div className="text-xs text-muted-foreground">自动生成</div>
            <div className="text-xl font-bold tabular-nums text-amber-400">{stats.by_source.auto_gen || 0}</div>
          </Card>
          <Card className="py-2 px-3">
            <div className="text-xs text-muted-foreground">演化运行</div>
            <div className="text-xl font-bold tabular-nums">{stats.total_evolution_runs}</div>
          </Card>
          <Card className="py-2 px-3">
            <div className="text-xs text-muted-foreground">指标记录</div>
            <div className="text-xl font-bold tabular-nums">{stats.total_metric_records}</div>
          </Card>
        </div>
      )}

      {/* Tabs */}
      <Tabs value={activeTab} onValueChange={(v) => setActiveTab(v as FactorTab)} className="flex-1 flex flex-col min-h-0">
        <TabsList className="w-fit flex-wrap">
          <TabsTrigger value="top"><TrendingUp className="h-4 w-4 mr-1" />IC 排名</TabsTrigger>
          <TabsTrigger value="evolution"><History className="h-4 w-4 mr-1" />演化运行</TabsTrigger>
          <TabsTrigger value="diagnose"><BarChart3 className="h-4 w-4 mr-1" />因子诊断</TabsTrigger>
          <TabsTrigger value="browse"><Code2 className="h-4 w-4 mr-1" />因子浏览</TabsTrigger>
          <TabsTrigger value="explore"><Search className="h-4 w-4 mr-1" />表达式</TabsTrigger>
          <TabsTrigger value="signal"><Radio className="h-4 w-4 mr-1" />信号发布</TabsTrigger>
          <TabsTrigger value="ic-viz"><LineChart className="h-4 w-4 mr-1" />IC 可视化</TabsTrigger>
          <TabsTrigger value="editor"><Layers className="h-4 w-4 mr-1" />表达式编辑器</TabsTrigger>
        </TabsList>

        {/* IC 排名 */}
        <TabsContent value="top" className="flex-1 min-h-0 mt-3">
          <Card className="h-full flex flex-col">
            <CardHeader className="pb-2">
              <CardTitle className="text-sm">按 IC 排序</CardTitle>
            </CardHeader>
            <CardContent className="flex-1 min-h-0 p-0">
              <ScrollArea className="h-full">
                <table className="w-full text-xs">
                  <thead className="sticky top-0 bg-card border-b">
                    <tr className="text-muted-foreground">
                      <th className="text-left py-2 px-3 w-16">IC</th>
                      <th className="text-left py-2 px-3 w-16">Rank IC</th>
                      <th className="text-left py-2 px-3">表达式</th>
                      <th className="text-left py-2 px-3 w-20">状态</th>
                      <th className="text-left py-2 px-3 w-24">操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {topFactors.filter(t => t.ic != null).slice(0, 60).map((t, i) => (
                      <tr key={`${t.id}-${i}`} className="border-b border-border/30 hover:bg-accent/30 cursor-pointer"
                        onClick={() => loadDetail(t.id)}>
                        <td className="py-1.5 px-3"><ICBadge value={t.ic} /></td>
                        <td className="py-1.5 px-3"><ICBadge value={t.rank_ic} /></td>
                        <td className="py-1.5 px-3 font-mono truncate max-w-[400px]">{t.expression}</td>
                        <td className="py-1.5 px-3">
                          <Badge className={cn('text-[10px]', STATUS_COLORS[t.status] || 'bg-slate-500')}>
                            {STATUS_LABELS[t.status] || t.status}
                          </Badge>
                        </td>
                        <td className="py-1.5 px-3">
                          <div className="flex gap-1">
                            {t.status !== 'selected' && (
                              <Button variant="ghost" size="sm" className="h-5 text-[10px] px-1.5"
                                onClick={(e) => { e.stopPropagation(); updateStatus(t.id, 'selected') }}>选中</Button>
                            )}
                            {t.status !== 'active' && (
                              <Button variant="ghost" size="sm" className="h-5 text-[10px] px-1.5 text-emerald-400"
                                onClick={(e) => { e.stopPropagation(); updateStatus(t.id, 'active') }}>启用</Button>
                            )}
                          </div>
                        </td>
                      </tr>
                    ))}
                    {topFactors.length === 0 && (
                      <tr><td colSpan={5} className="text-center py-8 text-muted-foreground">暂无因子数据。运行 Pipeline 后刷新。</td></tr>
                    )}
                  </tbody>
                </table>
              </ScrollArea>
            </CardContent>
          </Card>
        </TabsContent>

        {/* 演化运行 */}
        <TabsContent value="evolution" className="flex-1 min-h-0 mt-3">
          <Card className="h-full flex flex-col">
            <CardHeader className="pb-2">
              <CardTitle className="text-sm">遗传算法演化运行记录</CardTitle>
            </CardHeader>
            <CardContent className="flex-1 min-h-0 p-0">
              <ScrollArea className="h-full">
                <table className="w-full text-xs">
                  <thead className="sticky top-0 bg-card border-b">
                    <tr className="text-muted-foreground">
                      <th className="text-left py-2 px-3">时间</th>
                      <th className="text-left py-2 px-3">最佳表达式</th>
                      <th className="text-left py-2 px-3 w-16">IC</th>
                      <th className="text-left py-2 px-3 w-16">Rank IC</th>
                      <th className="text-left py-2 px-3 w-16">代数</th>
                      <th className="text-left py-2 px-3 w-16">耗时</th>
                    </tr>
                  </thead>
                  <tbody>
                    {evolutions.map((e) => (
                      <tr key={e.run_id} className="border-b border-border/30">
                        <td className="py-1.5 px-3">{e.created_at?.slice(0, 19).replace('T', ' ')}</td>
                        <td className="py-1.5 px-3 font-mono truncate max-w-[400px]">{e.best_expression}</td>
                        <td className="py-1.5 px-3"><ICBadge value={e.best_ic} /></td>
                        <td className="py-1.5 px-3"><ICBadge value={e.best_rank_ic} /></td>
                        <td className="py-1.5 px-3 tabular-nums">{e.n_generations}</td>
                        <td className="py-1.5 px-3 tabular-nums">{e.elapsed_s?.toFixed(1)}s</td>
                      </tr>
                    ))}
                    {evolutions.length === 0 && (
                      <tr><td colSpan={6} className="text-center py-8 text-muted-foreground">暂无演化运行记录。</td></tr>
                    )}
                  </tbody>
                </table>
              </ScrollArea>
            </CardContent>
          </Card>
        </TabsContent>

        {/* 因子诊断 (新 Tab) */}
        <TabsContent value="diagnose" className="flex-1 min-h-0 mt-3">
          <div className="grid grid-cols-2 gap-3 h-full">
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">因子诊断</CardTitle>
                <CardDescription>输入因子表达式，生成衰减分析 + 分层回测 + 稳定性指标</CardDescription>
              </CardHeader>
              <CardContent className="flex-1 flex flex-col gap-3">
                <div className="flex gap-2">
                  <Input
                    placeholder="如 ts_mean(close,5) / ts_mean(close,20) - 1"
                    value={searchQ}
                    onChange={(e) => setSearchQ(e.target.value)}
                    className="font-mono text-xs"
                    onKeyDown={(e) => e.key === 'Enter' && doDiagnose(searchQ)}
                  />
                  <Button
                    variant="default"
                    size="sm"
                    onClick={() => doDiagnose(searchQ)}
                    disabled={diagnoseLoading || !searchQ.trim()}
                  >
                    {diagnoseLoading ? <Loader2 className="h-4 w-4 animate-spin" /> : <Search className="h-4 w-4" />}
                    诊断
                  </Button>
                </div>
                {diagnoseError && (
                  <div className="text-xs text-destructive bg-destructive/10 rounded p-2">{diagnoseError}</div>
                )}
                {diagnoseResult && (
                  <div className="flex-1 min-h-0 space-y-2">
                    <div className="flex items-center gap-3 text-xs bg-accent/30 rounded p-2">
                      <div className={cn(
                        'px-2 py-0.5 rounded text-white font-bold',
                        diagnoseResult.score >= 6 ? 'bg-emerald-600'
                          : diagnoseResult.score >= 3 ? 'bg-amber-600'
                            : diagnoseResult.score >= 1 ? 'bg-slate-600'
                              : 'bg-red-600',
                      )}>
                        {diagnoseResult.score.toFixed(1)}
                      </div>
                      <div className="text-amber-400 font-mono text-[11px] truncate">{diagnoseResult.expression}</div>
                      <Badge variant="outline" className="text-[10px]">{diagnoseResult.verdict}</Badge>
                    </div>

                    {/* Stability */}
                    {diagnoseResult.stability && (
                      <div className="bg-accent/20 rounded p-2 text-xs grid grid-cols-3 gap-1">
                        <span>IC_IR: <b>{Number.isFinite(diagnoseResult.stability.ic_ir) ? diagnoseResult.stability.ic_ir.toFixed(3) : '—'}</b></span>
                        <span>IC Mean: <b>{Number.isFinite(diagnoseResult.stability.ic_mean) ? `${diagnoseResult.stability.ic_mean >= 0 ? '+' : ''}${diagnoseResult.stability.ic_mean.toFixed(4)}` : '—'}</b></span>
                        <span>IC σ: <b>{Number.isFinite(diagnoseResult.stability.ic_std) ? diagnoseResult.stability.ic_std.toFixed(4) : '—'}</b></span>
                        <span>IC&gt;0: <b>{Number.isFinite(diagnoseResult.stability.ic_positive_ratio) ? `${(diagnoseResult.stability.ic_positive_ratio * 100).toFixed(1)}%` : '—'}</b></span>
                        <span>Rank AC: <b>{Number.isFinite(diagnoseResult.stability.rank_autocorr) ? diagnoseResult.stability.rank_autocorr.toFixed(3) : '—'}</b></span>
                        {diagnoseResult.decay?.half_life_days && (
                          <span>半衰期: <b>{diagnoseResult.decay.half_life_days}d</b></span>
                        )}
                      </div>
                    )}

                    {/* Chart tabs */}
                    <div className="flex gap-1">
                      <Button variant={chartTab === 'decay' ? 'default' : 'outline'} size="sm" className="text-[10px] h-6"
                        onClick={() => setChartTab('decay')}>衰减曲线</Button>
                      <Button variant={chartTab === 'quantile' ? 'default' : 'outline'} size="sm" className="text-[10px] h-6"
                        onClick={() => setChartTab('quantile')}>分层收益</Button>
                    </div>

                    {/* R43-02：EChartsWrapper 外包裹 role=img + aria-label，让 AT 朗读图表语义 */}
                    {chartTab === 'decay' && decayChartOption && (
                      <div role="img" aria-label="因子衰减曲线图">
                        <EChartsWrapper
                          option={decayChartOption}
                          style={{ height: '220px' }}
                        />
                      </div>
                    )}

                    {chartTab === 'quantile' && quantileChartOption && (
                      <div role="img" aria-label="因子分层收益图">
                        <EChartsWrapper
                          option={quantileChartOption}
                          style={{ height: '220px' }}
                        />
                      </div>
                    )}

                    {!decayChartOption && !quantileChartOption && (
                      <div className="text-xs text-muted-foreground text-center py-4">图表数据不可用</div>
                    )}
                  </div>
                )}
                {!diagnoseResult && !diagnoseLoading && (
                  <div className="text-xs text-muted-foreground text-center py-8">
                    输入表达式并点击诊断按钮
                  </div>
                )}
              </CardContent>
            </Card>

            {/* Factor detail panel (reused from browse) */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">因子详情</CardTitle>
              </CardHeader>
              <CardContent className="flex-1 min-h-0 p-0">
                <ScrollArea className="h-full px-3">
                  {!factorDetail ? (
                    <div className="text-xs text-muted-foreground text-center py-8">
                      点击 IC 排名或因子浏览中的条目查看详情
                    </div>
                  ) : (
                    <div className="space-y-3 py-2">
                      <div>
                        <div className="text-[10px] text-muted-foreground">表达式</div>
                        <div className="font-mono text-xs text-amber-400 break-all">{factorDetail.factor.expression}</div>
                      </div>
                      <div className="grid grid-cols-3 gap-2 text-xs">
                        <div>
                          <div className="text-[10px] text-muted-foreground">ID</div>
                          <div className="font-mono">{selectedFactor}</div>
                        </div>
                        <div>
                          <div className="text-[10px] text-muted-foreground">来源</div>
                          <div>{SOURCE_LABELS[factorDetail.factor.source] || factorDetail.factor.source}</div>
                        </div>
                        <div>
                          <div className="text-[10px] text-muted-foreground">创建</div>
                          <div>{factorDetail.factor.created_at?.slice(0, 10)}</div>
                        </div>
                      </div>
                      {factorDetail.metrics.length > 0 && (
                        <div>
                          <div className="text-[10px] text-muted-foreground mb-1">指标记录</div>
                          <table className="w-full text-[10px]">
                            <thead>
                              <tr className="text-muted-foreground border-b">
                                <th className="text-left py-0.5">日期</th>
                                <th className="text-left py-0.5">IC</th>
                                <th className="text-left py-0.5">Rank IC</th>
                                <th className="text-left py-0.5">Sharpe</th>
                                <th className="text-left py-0.5">MDD</th>
                              </tr>
                            </thead>
                            <tbody>
                              {factorDetail.metrics.map(renderFactorMetricRow)}
                            </tbody>
                          </table>
                        </div>
                      )}
                      <div className="flex gap-2 pt-2">
                        {factorDetail.factor.status !== 'selected' && (
                          <Button size="sm" variant="outline" onClick={() => updateStatus(selectedFactor!, 'selected')}>标记选中</Button>
                        )}
                        {factorDetail.factor.status !== 'active' && (
                          <Button size="sm" variant="outline" className="text-emerald-400" onClick={() => updateStatus(selectedFactor!, 'active')}>启用</Button>
                        )}
                        {factorDetail.factor.status !== 'retired' && (
                          <Button size="sm" variant="outline" className="text-muted-foreground" onClick={() => updateStatus(selectedFactor!, 'retired')}>退役</Button>
                        )}
                      </div>
                    </div>
                  )}
                </ScrollArea>
              </CardContent>
            </Card>
          </div>
        </TabsContent>

        {/* 因子浏览 */}
        <TabsContent value="browse" className="flex-1 min-h-0 mt-3">
          <Card className="h-full flex flex-col">
            <CardHeader className="pb-2">
              <div className="flex items-center gap-3">
                <CardTitle className="text-sm">因子库</CardTitle>
                <select value={statusFilter} onChange={(e) => setStatusFilter(e.target.value)}
                  className="h-7 text-xs bg-background border rounded px-2">
                  <option value="">全部状态</option>
                  <option value="candidate">候选</option>
                  <option value="selected">选中</option>
                  <option value="active">生产</option>
                </select>
                <select value={sourceFilter} onChange={(e) => setSourceFilter(e.target.value)}
                  className="h-7 text-xs bg-background border rounded px-2">
                  <option value="">全部来源</option>
                  <option value="auto_gen">自动</option>
                  <option value="manual">手动</option>
                </select>
              </div>
            </CardHeader>
            <CardContent className="flex-1 min-h-0 p-0">
              <ScrollArea className="h-full">
                <table className="w-full text-xs">
                  <thead className="sticky top-0 bg-card border-b">
                    <tr className="text-muted-foreground">
                      <th className="text-left py-2 px-3 w-24">ID</th>
                      <th className="text-left py-2 px-3">表达式</th>
                      <th className="text-left py-2 px-3 w-16">来源</th>
                      <th className="text-left py-2 px-3 w-16">状态</th>
                      <th className="text-left py-2 px-3 w-28">创建时间</th>
                    </tr>
                  </thead>
                  <tbody>
                    {loading ? (
                      <tr><td colSpan={5} className="text-center py-8"><Loader2 className="h-5 w-5 animate-spin inline" /></td></tr>
                    ) : factors.length === 0 ? (
                      <tr><td colSpan={5} className="text-center py-8 text-muted-foreground">暂无因子</td></tr>
                    ) : (
                      factors.map((f) => (
                        <tr key={f.id} className="border-b border-border/30 hover:bg-accent/30 cursor-pointer"
                          onClick={() => loadDetail(f.id)}>
                          <td className="py-1.5 px-3 font-mono text-[10px]">{f.id}</td>
                          <td className="py-1.5 px-3 font-mono truncate max-w-[420px]">{f.expression}</td>
                          <td className="py-1.5 px-3">{SOURCE_LABELS[f.source] || f.source}</td>
                          <td className="py-1.5 px-3">
                            <Badge className={cn('text-[10px]', STATUS_COLORS[f.status] || 'bg-slate-500')}>
                              {STATUS_LABELS[f.status] || f.status}
                            </Badge>
                          </td>
                          <td className="py-1.5 px-3">{f.created_at?.slice(0, 10)}</td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </ScrollArea>
            </CardContent>
          </Card>
        </TabsContent>

        {/* 表达式工具 */}
        <TabsContent value="explore" className="flex-1 min-h-0 mt-3">
          <div className="grid grid-cols-2 gap-3 h-full">
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">表达式解析 / 搜索</CardTitle>
                <CardDescription>输入因子表达式，解析结构或搜索相似因子</CardDescription>
              </CardHeader>
              <CardContent className="flex-1 flex flex-col gap-3">
                <div className="flex gap-2">
                  <Input
                    placeholder="如 ts_mean(close, 5) / ts_mean(close, 20) - 1"
                    value={searchQ}
                    onChange={(e) => setSearchQ(e.target.value)}
                    className="font-mono text-xs"
                    onKeyDown={(e) => e.key === 'Enter' && (doParse(), doSearch())}
                  />
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => { doParse(); doSearch() }}
                    aria-label="解析并搜索因子表达式"
                    title="解析并搜索"
                  >
                    <Search className="h-4 w-4" aria-hidden="true" />
                  </Button>
                </div>
                {parseResult && (
                  <div className="bg-accent/30 rounded p-3 space-y-2 text-xs">
                    <div className="font-mono text-amber-400 break-all">{parseResult.expression}</div>
                    {parseResult.simplified && (
                      <div>
                        <span className="text-muted-foreground text-[10px]">简化: </span>
                        <span className="font-mono text-emerald-400">{parseResult.simplified}</span>
                      </div>
                    )}
                    <div className="flex gap-4 text-muted-foreground">
                      <span>节点: <b className="text-foreground">{parseResult.node_count}</b></span>
                      <span>深度: <b className="text-foreground">{parseResult.depth}</b></span>
                    </div>
                    <div className="flex gap-2 flex-wrap">
                      {parseResult.variables.map((v) => (
                        <Badge key={v} variant="outline" className="text-[10px]">{v}</Badge>
                      ))}
                    </div>
                    <div className="flex gap-2 flex-wrap">
                      {parseResult.functions.map((fn) => (
                        <Badge key={fn} className="text-[10px] bg-blue-600">{fn}</Badge>
                      ))}
                    </div>
                    <Button size="sm" variant="outline" className="text-[10px] h-6"
                      onClick={() => { setActiveTab('diagnose'); doDiagnose(searchQ) }}>
                      <BarChart3 className="h-3 w-3 mr-1" />运行诊断
                    </Button>
                  </div>
                )}
                {parseError && (
                  <div className="text-xs text-destructive bg-destructive/10 rounded p-2">{parseError}</div>
                )}
                {searchResults.length > 0 && (
                  <div className="flex-1 min-h-0">
                    <div className="text-xs text-muted-foreground mb-1">相似因子</div>
                    <ScrollArea className="h-40">
                      {searchResults.map((r) => (
                        <div key={r.id} className="py-1 px-2 text-xs font-mono hover:bg-accent/30 cursor-pointer border-b border-border/20"
                          role="button"
                          tabIndex={0}
                          onClick={() => loadDetail(r.id)}
                          onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                              e.preventDefault()
                              loadDetail(r.id)
                            }
                          }}>
                          {r.expression}
                        </div>
                      ))}
                    </ScrollArea>
                  </div>
                )}
              </CardContent>
            </Card>

            {/* Factor detail */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">因子详情</CardTitle>
              </CardHeader>
              <CardContent className="flex-1 min-h-0 p-0">
                <ScrollArea className="h-full px-3">
                  {!factorDetail ? (
                    <div className="text-xs text-muted-foreground text-center py-8">
                      点击 IC 排名或因子浏览中的条目查看详情
                    </div>
                  ) : (
                    <div className="space-y-3 py-2">
                      <div>
                        <div className="text-[10px] text-muted-foreground">表达式</div>
                        <div className="font-mono text-xs text-amber-400 break-all">{factorDetail.factor.expression}</div>
                      </div>
                      <div className="grid grid-cols-3 gap-2 text-xs">
                        <div>
                          <div className="text-[10px] text-muted-foreground">ID</div>
                          <div className="font-mono">{selectedFactor}</div>
                        </div>
                        <div>
                          <div className="text-[10px] text-muted-foreground">来源</div>
                          <div>{SOURCE_LABELS[factorDetail.factor.source] || factorDetail.factor.source}</div>
                        </div>
                        <div>
                          <div className="text-[10px] text-muted-foreground">创建</div>
                          <div>{factorDetail.factor.created_at?.slice(0, 10)}</div>
                        </div>
                      </div>
                      {factorDetail.metrics.length > 0 && (
                        <div>
                          <div className="text-[10px] text-muted-foreground mb-1">指标记录</div>
                          <table className="w-full text-[10px]">
                            <thead>
                              <tr className="text-muted-foreground border-b">
                                <th className="text-left py-0.5">日期</th>
                                <th className="text-left py-0.5">IC</th>
                                <th className="text-left py-0.5">Rank IC</th>
                                <th className="text-left py-0.5">Sharpe</th>
                                <th className="text-left py-0.5">MDD</th>
                              </tr>
                            </thead>
                            <tbody>
                              {factorDetail.metrics.map(renderFactorMetricRow)}
                            </tbody>
                          </table>
                        </div>
                      )}
                      <div className="flex gap-2 pt-2">
                        {factorDetail.factor.status !== 'selected' && (
                          <Button size="sm" variant="outline" onClick={() => updateStatus(selectedFactor!, 'selected')}>标记选中</Button>
                        )}
                        {factorDetail.factor.status !== 'active' && (
                          <Button size="sm" variant="outline" className="text-emerald-400" onClick={() => updateStatus(selectedFactor!, 'active')}>启用</Button>
                        )}
                        {factorDetail.factor.status !== 'retired' && (
                          <Button size="sm" variant="outline" className="text-muted-foreground" onClick={() => updateStatus(selectedFactor!, 'retired')}>退役</Button>
                        )}
                      </div>
                    </div>
                  )}
                </ScrollArea>
              </CardContent>
            </Card>
          </div>
        </TabsContent>

        {/* 信号发布 */}
        <TabsContent value="signal" className="flex-1 min-h-0 mt-3">
          <div className="grid grid-cols-2 gap-3 h-full">
            {/* 信号发布面板 */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">信号发布</CardTitle>
                <CardDescription>输入因子表达式，检查资格 → 发布信号至策略</CardDescription>
              </CardHeader>
              <CardContent className="flex-1 flex flex-col gap-3">
                <div className="flex flex-col gap-2 text-xs">
                  <div className="text-muted-foreground">发布阈值</div>
                  <div className="flex gap-2">
                    <label className="flex items-center gap-1">
                      IC_IR≥
                      <Input
                        type="number" step="0.1" min="0" max="5"
                        value={signalThresholds.ic_ir_min}
                        onChange={(e) => {
                          // R30-02：用 Number.isFinite 守卫，避免 `+v || default` 的 falsy-coercion bug
                          // —— `input min="0"` 明确允许 0（"无下限"），但 `+"0" || 0.5` 会把它静默回退到 0.5
                          // R55-01：parseFloat 升级为 parseNumberInput 严格解析，避免 "100,50" → 100 静默截断
                          const v = parseNumberInput(e.target.value)
                          setSignalThresholds(prev => ({ ...prev, ic_ir_min: Number.isFinite(v) && v >= 0 ? v : 0.5 }))
                        }}
                        className="w-16 h-7 text-xs" />
                    </label>
                    <label className="flex items-center gap-1">
                      Spread≥
                      <Input
                        type="number" step="0.001" min="0" max="1"
                        value={signalThresholds.spread_min}
                        onChange={(e) => {
                          const v = parseNumberInput(e.target.value)
                          setSignalThresholds(prev => ({ ...prev, spread_min: Number.isFinite(v) && v >= 0 ? v : 0.002 }))
                        }}
                        className="w-20 h-7 text-xs" />
                    </label>
                    <label className="flex items-center gap-1">
                      Score≥
                      <Input
                        type="number" step="0.5" min="0" max="10"
                        value={signalThresholds.score_min}
                        onChange={(e) => {
                          const v = parseNumberInput(e.target.value)
                          setSignalThresholds(prev => ({ ...prev, score_min: Number.isFinite(v) && v >= 0 ? v : 3.0 }))
                        }}
                        className="w-16 h-7 text-xs" />
                    </label>
                  </div>
                </div>
                <div className="flex gap-2">
                  <Input
                    placeholder="因子表达式，如 ts_mean(close,5) / ts_mean(close,20) - 1"
                    value={searchQ}
                    onChange={(e) => setSearchQ(e.target.value)}
                    className="font-mono text-xs"
                  />
                </div>
                <div className="space-y-1">
                  <div className="flex items-center justify-between">
                    <label htmlFor="factor-runtime-context" className="text-xs text-muted-foreground">
                      CoreLedger 运行上下文（JSON，发布/停用必需）
                    </label>
                    <Badge variant="outline" className="text-[10px]">
                      {parseRuntimeContext(runtimeContextJson) === null ? '待填写' : '已就绪'}
                    </Badge>
                  </div>
                  <Textarea
                    id="factor-runtime-context"
                    value={runtimeContextJson}
                    onChange={(e) => setRuntimeContextJson(e.target.value)}
                    placeholder={RUNTIME_CONTEXT_PLACEHOLDER}
                    aria-label="CoreLedger 运行上下文 descriptor"
                    className="font-mono text-[10px] h-20"
                  />
                  {runtimeContextJson.trim() && parseRuntimeContext(runtimeContextJson) === null ? (
                    <div className="text-[10px] text-destructive">运行上下文必须是 JSON 对象</div>
                  ) : (
                    <div className="text-[10px] text-muted-foreground">
                      由编排器/CLI 生成完整 descriptor 后粘贴；缺失时发布与停用不可用。
                    </div>
                  )}
                </div>
                <div className="flex gap-2">
                  <Button
                    variant="outline" size="sm"
                    onClick={() => doSignalCheck(searchQ)}
                    disabled={signalCheckLoading || !searchQ.trim()}
                  >
                    {signalCheckLoading ? <Loader2 className="h-4 w-4 animate-spin" /> : <CheckCircle2 className="h-4 w-4" />}
                    检查资格
                  </Button>
                  <Button
                    variant="default" size="sm" className="bg-emerald-600 hover:bg-emerald-700"
                    onClick={() => doSignalPublish(searchQ)}
                    disabled={signalPublishLoading || !searchQ.trim() || parseRuntimeContext(runtimeContextJson) === null}
                    title={parseRuntimeContext(runtimeContextJson) === null ? '先填写 CoreLedger 运行上下文 descriptor' : undefined}
                  >
                    {signalPublishLoading ? <Loader2 className="h-4 w-4 animate-spin" /> : <Radio className="h-4 w-4" />}
                    发布信号
                  </Button>
                </div>

                {signalPublishError && (
                  <div className="text-xs text-destructive bg-destructive/10 rounded p-2">{signalPublishError}</div>
                )}

                {/* 检查结果 */}
                {signalCheckResult && (
                  <div className={cn(
                    'rounded p-3 space-y-2 text-xs',
                    signalCheckResult.passed ? 'bg-emerald-950/40 border border-emerald-800/40' : 'bg-amber-950/40 border border-amber-800/40',
                  )}>
                    <div className="flex items-center gap-2">
                      {signalCheckResult.passed
                        ? <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                        : <XCircle className="h-4 w-4 text-amber-400" />}
                      <span className={signalCheckResult.passed ? 'text-emerald-400 font-semibold' : 'text-amber-400 font-semibold'}>
                        {signalCheckResult.passed ? '通过资格审查' : '未通过资格审查'}
                      </span>
                    </div>
                    <div className="grid grid-cols-2 gap-y-1">
                      <span>IC_IR: <b className={signalCheckResult.ic_ir_ok ? 'text-emerald-400' : 'text-red-400'}>
                        {Number.isFinite(signalCheckResult.ic_ir) ? signalCheckResult.ic_ir.toFixed(3) : '—'}</b></span>
                      <span>Spread: <b className={signalCheckResult.spread_ok ? 'text-emerald-400' : 'text-red-400'}>
                        {Number.isFinite(signalCheckResult.spread) ? `${(signalCheckResult.spread * 100).toFixed(3)}%` : '—'}</b></span>
                      <span>Score: <b className={signalCheckResult.score_ok ? 'text-emerald-400' : 'text-red-400'}>
                        {Number.isFinite(signalCheckResult.score) ? signalCheckResult.score.toFixed(1) : '—'}</b></span>
                      <span>IC&gt;0: <b className={signalCheckResult.ic_positive_ratio_ok ? 'text-emerald-400' : 'text-red-400'}>
                        {Number.isFinite(signalCheckResult.ic_positive_ratio) ? `${(signalCheckResult.ic_positive_ratio * 100).toFixed(1)}%` : '—'}</b></span>
                      <span>Rank AC: <b className={signalCheckResult.rank_autocorr_ok ? 'text-emerald-400' : 'text-red-400'}>
                        {Number.isFinite(signalCheckResult.rank_autocorr) ? signalCheckResult.rank_autocorr.toFixed(3) : '—'}</b></span>
                      <span>诊断评分: <b>{Number.isFinite(signalCheckResult.diagnostics.score) ? signalCheckResult.diagnostics.score.toFixed(1) : '—'}</b></span>
                    </div>
                    {signalCheckResult.reasons.length > 0 && (
                      <div className="text-[10px] text-amber-400">
                        {signalCheckResult.reasons.join('; ')}
                      </div>
                    )}
                  </div>
                )}

                {/* 发布结果 */}
                {signalPublishResult && (
                  <div className="rounded p-3 space-y-2 text-xs bg-emerald-950/40 border border-emerald-800/40">
                    <div className="flex items-center gap-2">
                      <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                      <span className="text-emerald-400 font-semibold">信号已发布</span>
                    </div>
                    <div className="grid grid-cols-2 gap-y-1">
                      <span>Factor ID: <b className="font-mono text-[10px]">{signalPublishResult.factor_id}</b></span>
                      <span>日期数: <b>{signalPublishResult.n_dates}</b></span>
                      <span>平均标的: <b>{signalPublishResult.n_instruments_avg.toFixed(0)}</b></span>
                    </div>
                    <div className="text-[10px] text-muted-foreground">
                      表达式: <span className="font-mono text-amber-400">{signalPublishResult.expression.slice(0, 80)}</span>
                    </div>
                  </div>
                )}

                {!signalCheckResult && !signalPublishResult && !signalCheckLoading && !signalPublishLoading && (
                  <div className="text-xs text-muted-foreground text-center py-4">
                    输入因子表达式，先检查资格再发布
                  </div>
                )}
              </CardContent>
            </Card>

            {/* 活跃信号列表 */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <div className="flex items-center justify-between">
                  <CardTitle className="text-sm">活跃信号</CardTitle>
                  <Button variant="outline" size="sm" onClick={loadActiveSignals} className="h-7 text-[10px]">
                    <RefreshCw className="h-3 w-3 mr-1" />刷新
                  </Button>
                </div>
                <CardDescription>当前已发布的因子信号（策略端可订阅）</CardDescription>
              </CardHeader>
              <CardContent className="flex-1 min-h-0 p-0">
                <ScrollArea className="h-full">
                  {activeSignals.length === 0 ? (
                    <div className="text-xs text-muted-foreground text-center py-8">暂无活跃信号</div>
                  ) : (
                    <div className="space-y-2 p-2">
                      {activeSignals.map((s) => (
                        <div key={s.factor_id} className="border rounded p-2 hover:bg-accent/30 transition-colors">
                          <div className="flex items-center justify-between mb-1">
                            <div className="flex items-center gap-2">
                              <Radio className="h-3.5 w-3.5 text-emerald-400" />
                              <span className="font-mono text-[11px] text-amber-400">{s.factor_id}</span>
                            </div>
                            <Button
                              variant="ghost" size="sm" className="h-6 text-[10px] text-destructive hover:text-destructive/80 px-1.5"
                              onClick={() => deactivateSignal(s.factor_id)}
                              disabled={parseRuntimeContext(runtimeContextJson) === null}
                              title={parseRuntimeContext(runtimeContextJson) === null ? '先填写 CoreLedger 运行上下文 descriptor' : undefined}
                            >
                              <PowerOff className="h-3 w-3 mr-1" />停用
                            </Button>
                          </div>
                          {s.metadata && (
                            <div className="text-[10px] text-muted-foreground space-y-0.5">
                              <div className="font-mono truncate">{s.metadata.expression?.slice(0, 70)}</div>
                              <div className="grid grid-cols-3 gap-1">
                                <span>日期: {s.metadata.n_dates}</span>
                                <span>标的: {s.metadata.n_instruments_avg?.toFixed(0)}</span>
                                <span>阈值: IC_IR≥{s.metadata.thresholds?.ic_ir_min}</span>
                              </div>
                            </div>
                          )}
                        </div>
                      ))}
                    </div>
                  )}
                </ScrollArea>
              </CardContent>
            </Card>
          </div>
        </TabsContent>

        {/* IC 可视化 */}
        <TabsContent value="ic-viz" className="flex-1 min-h-0 mt-3">
          <ICVisualizationPanel factors={topFactors} />
        </TabsContent>

        {/* 表达式编辑器 */}
        <TabsContent value="editor" className="flex-1 min-h-0 mt-3">
          <FactorExpressionEditor />
        </TabsContent>
      </Tabs>
      <FactorResearchConfirmDialog />
    </div>
  )
}

const renderFactorMetricRow = (m: FactorMetric, i: number) => (
  <tr key={i} className="border-b border-border/20">
    <td className="py-0.5">{m.eval_date}</td>
    <td className="py-0.5"><ICBadge value={m.ic} /></td>
    <td className="py-0.5"><ICBadge value={m.rank_ic} /></td>
    <td className="py-0.5 tabular-nums">{m.sharpe?.toFixed(2)}</td>
    <td className="py-0.5 tabular-nums">{m.max_drawdown != null ? (m.max_drawdown * 100).toFixed(1) + '%' : '-'}</td>
  </tr>
)
