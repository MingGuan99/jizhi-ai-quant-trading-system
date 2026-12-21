/**
 * CounterfactualView — Phase 4 S4.3 反事实模拟器面板.
 *
 * 后端: python/counterfactual/ (5 Mutators + Simulator + ScenarioRegistry)
 * 端点:
 *   GET    /api/cf/presets               (Sprint 3-C)
 *   POST   /api/cf/scenarios/from_preset (Sprint 3-C)
 *   GET    /api/cf/scenarios
 *   POST   /api/cf/scenarios             (自定义创建, admin)
 *   POST   /api/cf/scenarios/{id}/run
 *   POST   /api/cf/scenarios/{id}/archive
 *   GET    /api/cf/runs?n=20
 *   GET    /api/cf/report[/ {id}]
 *
 * 字段对齐 CFScenario / CFRunResult：title、status、metadata、delta_pnl、error.
 */
import { useEffect, useState, useCallback } from 'react'
import {
  GitBranch, RefreshCw, PlayCircle, Archive, Zap, FileBarChart, Plus, Pencil,
} from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { ScrollArea } from '@/components/ui/scroll-area'
import { EmptyState } from '@/components/ui/empty-state'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { useAppStore } from '@/stores/app'
import { devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'

// OF-005: 唯一注册 predictor (lgbm_champion) 只消费 price_shift/position_scale;
// 其余三类 run 会显式落 mutation_not_consumed_by_predictor 错误, 下拉如实标注
const MUTATION_TYPE_OPTIONS = [
  { value: 'price_shift', label: 'price_shift' },
  { value: 'model_swap', label: 'model_swap（lgbm_champion 不支持）' },
  { value: 'position_scale', label: 'position_scale' },
  { value: 'risk_threshold', label: 'risk_threshold（lgbm_champion 不支持）' },
  { value: 'latency_inject', label: 'latency_inject（lgbm_champion 不支持）' },
]

const LGBM_SUPPORTED_MUTATIONS = new Set(['price_shift', 'position_scale'])

interface CFMutationDisplay { type: string; params: Record<string, unknown> }

interface Scenario {
  scenario_id: string
  title: string
  description?: string
  status: 'draft' | 'active' | 'archived'
  metadata: Record<string, unknown>
  created_at?: number
  name?: string
  archived?: boolean
  mutations?: Array<{ kind?: string; type?: string; params?: Record<string, unknown> }>
  baseline_state?: Record<string, unknown>
}

interface CFRun {
  run_id: string
  scenario_id: string
  ts: number
  success: boolean
  delta_pnl?: number | null
  error?: string | null
}

interface CFPreset {
  preset_id: string
  label: string
  description: string
  mutation_type: string
  mutation_params: Record<string, unknown>
}

interface CFReportRow {
  scenario_id: string
  n_runs: number
  n_errors: number
  delta_pnl_mean?: number | null
  delta_pnl_min?: number | null
  delta_pnl_max?: number | null
  sample_errors?: string[]
}

function normalizeScenario(raw: Record<string, unknown>): Scenario {
  const title =
    (typeof raw.title === 'string' && raw.title) ||
    (typeof raw.name === 'string' && raw.name) ||
    String(raw.scenario_id ?? '')
  let status: Scenario['status'] = 'active'
  if (raw.status === 'draft' || raw.status === 'active' || raw.status === 'archived') {
    status = raw.status
  } else if (raw.archived === true) {
    status = 'archived'
  }
  const metadata =
    raw.metadata && typeof raw.metadata === 'object' && !Array.isArray(raw.metadata)
      ? (raw.metadata as Record<string, unknown>)
      : {}
  return {
    scenario_id: String(raw.scenario_id ?? ''),
    title,
    description: typeof raw.description === 'string' ? raw.description : undefined,
    status,
    metadata,
    created_at: typeof raw.created_at === 'number' ? raw.created_at : undefined,
    name: typeof raw.name === 'string' ? raw.name : undefined,
    archived: status === 'archived',
    // OF-005 收紧暴露的既有缺陷: 顶层 mutations 此前从未被归一化提取,
    // extractMutations 的 fallback 分支是死代码 (旧测试靠下拉同名文本碰瓷假绿)
    mutations: Array.isArray(raw.mutations)
      ? (raw.mutations as Scenario['mutations'])
      : undefined,
    baseline_state:
      raw.baseline_state && typeof raw.baseline_state === 'object' && !Array.isArray(raw.baseline_state)
        ? (raw.baseline_state as Record<string, unknown>)
        : {},
  }
}

function extractMutations(s: Scenario): CFMutationDisplay[] {
  const meta = s.metadata ?? {}
  const out: CFMutationDisplay[] = []
  const pushOne = (m: unknown) => {
    if (!m || typeof m !== 'object') return
    const o = m as Record<string, unknown>
    const type = String(o.type ?? o.kind ?? '')
    if (!type) return
    out.push({
      type,
      params:
        o.params && typeof o.params === 'object' && !Array.isArray(o.params)
          ? (o.params as Record<string, unknown>)
          : {},
    })
  }
  if (meta.preset_mutation) pushOne(meta.preset_mutation)
  if (Array.isArray(meta.mutations)) for (const m of meta.mutations) pushOne(m)
  if (out.length === 0 && Array.isArray(s.mutations)) for (const m of s.mutations) pushOne(m)
  return out
}

function mutationsForRun(s: Scenario): Array<{ type: string; params: Record<string, unknown> }> {
  const meta = s.metadata ?? {}
  if (Array.isArray(meta.mutations) && meta.mutations.length > 0) {
    return meta.mutations
      .filter((m): m is Record<string, unknown> => !!m && typeof m === 'object')
      .map((m) => ({
        type: String(m.type ?? m.kind ?? ''),
        params:
          m.params && typeof m.params === 'object' && !Array.isArray(m.params)
            ? (m.params as Record<string, unknown>)
            : {},
      }))
      .filter((m) => m.type)
  }
  if (meta.preset_mutation && typeof meta.preset_mutation === 'object') {
    const m = meta.preset_mutation as Record<string, unknown>
    const type = String(m.type ?? m.kind ?? '')
    if (type) {
      return [{
        type,
        params:
          m.params && typeof m.params === 'object' && !Array.isArray(m.params)
            ? (m.params as Record<string, unknown>)
            : {},
      }]
    }
  }
  return []
}

function normalizeRun(raw: Record<string, unknown>): CFRun {
  const error = raw.error == null || raw.error === '' ? null : String(raw.error)
  const delta =
    typeof raw.delta_pnl === 'number'
      ? raw.delta_pnl
      : typeof raw.pnl_delta === 'number'
        ? raw.pnl_delta
        : null
  return {
    run_id: String(raw.run_id ?? ''),
    scenario_id: String(raw.scenario_id ?? ''),
    ts: typeof raw.ts === 'number' ? raw.ts : 0,
    success: !error,
    delta_pnl: delta,
    error,
  }
}

// J-011: 报告日界固定按东八区 (Asia/Shanghai) 换算 —— 后端 since/until 为 epoch 秒
// 且按绝对秒过滤; 若用 `new Date('YYYY-MM-DDT00:00:00')` 会按浏览器本地时区解析,
// 非东八区环境窗口整体偏移. 东八区日初 00:00 = UTC 前一日 16:00,
// 故用 Date.UTC(当日 00:00) - 8h 构造 start, + 86399.999s 构造 end, 与浏览器时区无关.
const CST_OFFSET_S = 8 * 3600
const DAY_END_OFFSET_S = 86399.999

function dateToEpochStart(dateStr: string): number | null {
  if (!dateStr) return null
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(dateStr)
  if (!m) return null
  const base = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]))
  if (Number.isNaN(base)) return null
  return Math.floor(base / 1000 - CST_OFFSET_S)
}

function dateToEpochEnd(dateStr: string): number | null {
  if (!dateStr) return null
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(dateStr)
  if (!m) return null
  const base = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]))
  if (Number.isNaN(base)) return null
  return Math.floor(base / 1000 - CST_OFFSET_S + DAY_END_OFFSET_S)
}

function formatDelta(v: number | null | undefined): string | null {
  if (typeof v !== 'number' || Number.isNaN(v)) return null
  return `${v >= 0 ? '+' : ''}${v.toFixed(2)}`
}

export function CounterfactualView() {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: CounterfactualConfirmDialog } = useConfirm()
  const [scenarios, setScenarios] = useState<Scenario[]>([])
  const [runs, setRuns] = useState<CFRun[]>([])
  const [presets, setPresets] = useState<CFPreset[]>([])
  const [presetBusy, setPresetBusy] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const [formTitle, setFormTitle] = useState('')
  const [formDesc, setFormDesc] = useState('')
  const [formMutType, setFormMutType] = useState('price_shift')
  const [formParamsJson, setFormParamsJson] = useState('{"delta_pct": -0.5}')
  // O-001: baseline_state 输入（含 feature_vec/price/position）, 否则生产 predictor 必报缺字段
  const [formBaselineStateJson, setFormBaselineStateJson] = useState('{}')
  const [formBaselineJson, setFormBaselineJson] = useState('{"pnl": 0}')
  const [formPredictorId, setFormPredictorId] = useState('lgbm_champion')
  const [creating, setCreating] = useState(false)
  // XFU-121 (2026-08-19, S-cand-4): 行级操作防重 —— run/archive/补全均无 busy 态,
  // 确认弹窗后 in-flight 期间可重复点击 → 双写 CF journal / 二次归档 404
  const [actionBusy, setActionBusy] = useState<string | null>(null)

  const [reportScenarioId, setReportScenarioId] = useState('')
  const [reportSince, setReportSince] = useState('')
  const [reportUntil, setReportUntil] = useState('')
  const [reports, setReports] = useState<CFReportRow[]>([])
  const [reportBusy, setReportBusy] = useState(false)

  const refresh = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const [r1, r2, r3] = await Promise.all([
        fetch(apiUrl('/api/cf/scenarios'), { credentials: 'include', headers: await authHeaders() }),
        fetch(apiUrl('/api/cf/runs?n=20'), { credentials: 'include', headers: await authHeaders() }),
        fetch(apiUrl('/api/cf/presets'), { credentials: 'include', headers: await authHeaders() }),
      ])
      if (await handleAuthError(r1)) return
      if (await handleAuthError(r2)) return
      if (await handleAuthError(r3)) return
      if (!r1.ok) setError(`scenarios ${r1.status}`)
      else {
        const j = await r1.json()
        const items = Array.isArray(j?.scenarios)
          ? j.scenarios
          : Array.isArray(j?.items)
            ? j.items
            : Array.isArray(j)
              ? j
              : []
        setScenarios((items as Record<string, unknown>[]).map((it) => normalizeScenario(it)))
      }
      if (r2.ok) {
        const j = await r2.json()
        const items = Array.isArray(j?.runs)
          ? j.runs
          : Array.isArray(j?.items)
            ? j.items
            : Array.isArray(j)
              ? j
              : []
        setRuns((items as Record<string, unknown>[]).map((it) => normalizeRun(it)))
      }
      if (r3.ok) {
        const j = await r3.json()
        setPresets(Array.isArray(j?.presets) ? j.presets : [])
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : '网络异常'
      setError(msg)
      toast.error(`反事实数据加载失败: ${msg}`)
      devNoop('CounterfactualView:refresh')
    } finally {
      setLoading(false)
    }
  }, [])

  async function handleFromPreset(preset: CFPreset) {
    const ok = await confirmDialog({
      title: '确认从模板创建反事实场景',
      message: `确认从模板「${preset.label}」创建反事实场景？需要 admin 权限。`,
      confirmLabel: '确认创建',
      variant: 'destructive',
    })
    if (!ok) return
    setPresetBusy(preset.preset_id)
    try {
      const res = await fetch(apiUrl('/api/cf/scenarios/from_preset'), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({ preset_id: preset.preset_id }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`一键创建失败 ${res.status}`)
        return
      }
      toast.success(`已创建场景: ${preset.label}`)
      // O-001: preset 场景缺 baseline_state, 运行前需经 PATCH/自定义表单补全, 显式提示防死路
      toast.info('场景已创建，但缺少 baseline_state（feature_vec/price/position），运行前需补全，否则模拟必失败')
      void refresh()
    } catch (e) {
      toast.error(`一键创建失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setPresetBusy(null)
    }
  }

  // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载
  useEffect(() => { void refresh() }, [refresh])

  async function handleCreate() {
    if (!formTitle.trim()) {
      toast.error('请填写 Scenario 标题')
      return
    }
    let params: Record<string, unknown>
    let baselineState: Record<string, unknown>
    let baseline: Record<string, unknown>
    try {
      params = JSON.parse(formParamsJson) as Record<string, unknown>
    } catch {
      toast.error('params JSON 无效')
      return
    }
    try {
      baselineState = JSON.parse(formBaselineStateJson) as Record<string, unknown>
    } catch {
      toast.error('baseline_state JSON 无效')
      return
    }
    try {
      baseline = JSON.parse(formBaselineJson) as Record<string, unknown>
    } catch {
      toast.error('baseline_outcome JSON 无效')
      return
    }
    // OF-010: 空 baseline_state 创建后 run 必失败 (predictor 缺 feature_vec),
    // 与 preset 路径同口径给出显式警告而非静默通过
    if (Object.keys(baselineState).length === 0) {
      toast.warning('baseline_state 为空：该场景运行将失败（predictor 需要 feature_vec/price/position），请补全后再创建')
    }
    const ok = await confirmDialog({
      title: '确认创建反事实场景',
      message: `确认创建反事实场景「${formTitle.trim()}」？需要 admin 权限。`,
      confirmLabel: '确认创建',
      variant: 'destructive',
    })
    if (!ok) return
    setCreating(true)
    try {
      const body = {
        title: formTitle.trim(),
        description: formDesc.trim(),
        status: 'active' as const,
        baseline_state: baselineState,
        baseline_outcome: baseline,
        metadata: {
          mutations: [{ type: formMutType, params }],
          predictor_id: formPredictorId.trim() || 'lgbm_champion',
        },
      }
      const res = await fetch(apiUrl('/api/cf/scenarios'), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`创建失败 ${res.status}`)
        return
      }
      toast.success('已创建 Scenario')
      setFormTitle('')
      setFormDesc('')
      void refresh()
    } catch (e) {
      toast.error(`创建失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setCreating(false)
    }
  }

  async function handleRun(s: Scenario) {
    if (actionBusy) return
    const busyKey = `run:${s.scenario_id}`
    const mutations = mutationsForRun(s)
    const predictorId =
      (typeof s.metadata?.predictor_id === 'string' && s.metadata.predictor_id) || 'lgbm_champion'
    if (mutations.length === 0) {
      toast.error('该 Scenario 缺少 mutations（请检查 metadata.mutations / preset_mutation）')
      return
    }
    const ok = await confirmDialog({
      title: '确认运行反事实场景',
      message: `确认运行反事实场景「${s.title}」？将写入 CF journal。`,
      confirmLabel: '确认运行',
      variant: 'destructive',
    })
    if (!ok) return
    setActionBusy(busyKey)
    try {
      const res = await fetch(apiUrl(`/api/cf/scenarios/${s.scenario_id}/run`), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({ predictor_id: predictorId, mutations }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`触发失败 ${res.status}`)
        return
      }
      // O-021: run 结果即时回显 delta/error, 不必翻「最近运行」列表
      const j = await res.json()
      const result = j?.result as { delta_pnl?: number | null; error?: string | null } | undefined
      if (result?.error) {
        toast.error(`模拟失败: ${result.error}`)
      } else {
        const d = result?.delta_pnl
        toast.success(`已触发模拟${typeof d === 'number' ? ` · ΔPnL ${d >= 0 ? '+' : ''}${d.toFixed(2)}（估算）` : ''}`)
      }
      void refresh()
    } catch (e) {
      toast.error(`触发失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setActionBusy(null)
    }
  }
  // OF-004: 补全 baseline_state 的 PATCH 入口 —— preset 一键创建/空表单创建的
  // 场景缺 baseline_state 时 run 必失败, 此前无任何 UI 补全路径 (只能删除重建)
  async function handleCompleteBaseline(s: Scenario) {
    if (actionBusy) return
    const busyKey = `patch:${s.scenario_id}`
    const raw = window.prompt(
      `补全场景「${s.title}」的 baseline_state JSON（需含 feature_vec/price/position）：`,
      '{"feature_vec": [1.0], "price": 10.0, "position": 100}',
    )
    if (raw === null) return
    let baselineState: Record<string, unknown>
    try {
      baselineState = JSON.parse(raw) as Record<string, unknown>
    } catch {
      toast.error('baseline_state JSON 无效')
      return
    }
    setActionBusy(busyKey)
    try {
      const res = await fetch(apiUrl(`/api/cf/scenarios/${s.scenario_id}`), {
        credentials: 'include',
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({ baseline_state: baselineState }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`补全失败 ${res.status}`)
        return
      }
      toast.success(`已补全 baseline_state: ${s.title}`)
      void refresh()
    } catch (e) {
      toast.error(`补全失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setActionBusy(null)
    }
  }

  async function handleArchive(s: Scenario) {
    if (actionBusy) return
    const busyKey = `archive:${s.scenario_id}`
    const ok = await confirmDialog({
      title: '确认归档场景',
      message: `确认归档场景「${s.title}」？`,
      confirmLabel: '确认归档',
      variant: 'destructive',
    })
    if (!ok) return
    setActionBusy(busyKey)
    try {
      const res = await fetch(apiUrl(`/api/cf/scenarios/${s.scenario_id}/archive`), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`归档失败 ${res.status}`)
        return
      }
      toast.success('已归档')
      void refresh()
    } catch (e) {
      toast.error(`归档失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setActionBusy(null)
    }
  }

  async function handleLoadReport() {
    setReportBusy(true)
    try {
      const qs = new URLSearchParams()
      const since = dateToEpochStart(reportSince)
      const until = dateToEpochEnd(reportUntil)
      if (since != null) qs.set('since', String(since))
      if (until != null) qs.set('until', String(until))
      const q = qs.toString()
      const path = reportScenarioId.trim()
        ? `/api/cf/report/${encodeURIComponent(reportScenarioId.trim())}${q ? `?${q}` : ''}`
        : `/api/cf/report${q ? `?${q}` : ''}`
      const res = await fetch(apiUrl(path), { credentials: 'include', headers: await authHeaders() })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`报告加载失败 ${res.status}`)
        return
      }
      const j = await res.json()
      let rows: CFReportRow[] = []
      if (Array.isArray(j?.reports)) rows = j.reports
      else if (j?.report) rows = [j.report]
      setReports(rows)
      if (rows.length === 0) toast.info(j?.warning ? `无报告: ${j.warning}` : '暂无报告数据')
    } catch (e) {
      toast.error(`报告加载失败: ${e instanceof Error ? e.message : '网络异常'}`)
    } finally {
      setReportBusy(false)
    }
  }

  return (
    <ScrollArea className="h-full">
      <div className="space-y-4 p-4">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <GitBranch className="h-4 w-4 text-primary" />
            <h2 className="text-sm font-semibold">反事实模拟器 — Phase 4 S4.3</h2>
            <Badge variant="outline" className="text-[10px]">默认开 · Sprint 3-C 起 (MT_CF_ENABLED)</Badge>
          </div>
          <div className="flex gap-2">
                        <Button size="sm" variant="outline" onClick={() => void refresh()} disabled={loading}>
              <RefreshCw className={loading ? 'mr-1 h-3.5 w-3.5 animate-spin' : 'mr-1 h-3.5 w-3.5'} />
              刷新
            </Button>
          </div>
        </div>

        {error && (
          <Card className="border-destructive/40 bg-destructive/5">
            <CardContent className="p-3 text-xs text-destructive">{error}</CardContent>
          </Card>
        )}

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-1.5 text-xs">
              <Zap className="h-3.5 w-3.5 text-amber-500" />
              快捷模板 (Sprint 3-C)
            </CardTitle>
            <CardDescription className="text-[10px]">
              一键创建常见反事实场景（需 admin）, 自动写入 preset_mutation 到 scenario metadata.
              {!isAdmin && ' 当前角色为只读，无法从模板创建。'}
            </CardDescription>
          </CardHeader>
          <CardContent>
            {presets.length === 0 ? (
              <p className="text-[11px] text-muted-foreground">暂无可用模板</p>
            ) : (
              <div className="flex flex-wrap gap-1.5" role="list" aria-label="快捷模板">
                {presets.map((p) => (
                  <Button
                    key={p.preset_id}
                    role="listitem"
                    size="sm"
                    variant="outline"
                    className="h-7 gap-1 px-2 text-[11px]"
                    title={
                      LGBM_SUPPORTED_MUTATIONS.has(p.mutation_type)
                        ? p.description
                        : `${p.description}\n（OF-005 警示: 当前唯一 predictor lgbm_champion 不消费 ${p.mutation_type}, run 将报 mutation_not_consumed_by_predictor）`
                    }
                    disabled={!isAdmin || presetBusy !== null}
                    onClick={() => void handleFromPreset(p)}
                  >
                    {presetBusy === p.preset_id ? (
                      <RefreshCw className="h-3 w-3 animate-spin" />
                    ) : (
                      <Zap className="h-3 w-3 text-amber-500" />
                    )}
                    {p.label}
                    {!LGBM_SUPPORTED_MUTATIONS.has(p.mutation_type) && (
                      <span className="text-[9px] text-amber-600 dark:text-amber-400">⚠</span>
                    )}
                  </Button>
                ))}
              </div>
            )}
          </CardContent>
        </Card>

        <Card data-testid="cf-create-form">
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-1.5 text-xs">
              <Plus className="h-3.5 w-3.5" />
              自定义 Scenario
            </CardTitle>
            <CardDescription className="text-[10px]">
              写操作需 admin 权限；创建前会二次确认。mutations / predictor_id 写入 metadata，供后续 run 使用。
              {!isAdmin && ' 当前为只读，创建按钮已禁用。'}
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-2">
            <div className="grid gap-2 md:grid-cols-2">
              <Input placeholder="标题 title" value={formTitle} onChange={(e) => setFormTitle(e.target.value)} className="h-8 text-[11px]" aria-label="Scenario 标题" />
              <Input placeholder="描述 description" value={formDesc} onChange={(e) => setFormDesc(e.target.value)} className="h-8 text-[11px]" aria-label="Scenario 描述" />
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <label htmlFor="cf-mutation-type" className="text-[10px] text-muted-foreground">mutation type</label>
              <Select id="cf-mutation-type" options={MUTATION_TYPE_OPTIONS} value={formMutType} onChange={(e) => setFormMutType(e.target.value)} className="h-8" />
              <Input placeholder="predictor_id" value={formPredictorId} onChange={(e) => setFormPredictorId(e.target.value)} className="h-8 w-40 text-[11px]" aria-label="predictor_id" />
            </div>
            <div className="grid gap-2 md:grid-cols-2">
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">params JSON</div>
                <textarea className="min-h-[64px] w-full rounded-md border border-input bg-background px-2 py-1 font-mono text-[10px]" value={formParamsJson} onChange={(e) => setFormParamsJson(e.target.value)} aria-label="params JSON" />
              </div>
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">baseline_state JSON（feature_vec/price/position）</div>
                <textarea className="min-h-[64px] w-full rounded-md border border-input bg-background px-2 py-1 font-mono text-[10px]" value={formBaselineStateJson} onChange={(e) => setFormBaselineStateJson(e.target.value)} aria-label="baseline_state JSON" />
              </div>
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">baseline_outcome JSON</div>
                <textarea className="min-h-[64px] w-full rounded-md border border-input bg-background px-2 py-1 font-mono text-[10px]" value={formBaselineJson} onChange={(e) => setFormBaselineJson(e.target.value)} aria-label="baseline_outcome JSON" />
              </div>
            </div>
            <Button size="sm" onClick={() => void handleCreate()} disabled={!isAdmin || creating} data-testid="cf-create-submit">
              <Plus className="mr-1 h-3.5 w-3.5" />
              {creating ? '创建中…' : '创建 Scenario'}
            </Button>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs">Scenario 列表</CardTitle>
            <CardDescription className="text-[10px]">
              5 mutators: price_shift / model_swap / position_scale / risk_threshold / latency_inject
            </CardDescription>
          </CardHeader>
          <CardContent className="p-0">
            {scenarios.length === 0 ? (
              <EmptyState icon={GitBranch} title="尚无 Scenario" description="通过快捷模板或上方自定义表单创建" />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-[11px]">
                  <thead className="bg-muted/40">
                    <tr>
                      <th className="px-2 py-1 text-left">名称</th>
                      <th className="px-2 py-1 text-left">Mutations</th>
                      <th className="px-2 py-1 text-left">状态</th>
                      <th className="px-2 py-1 text-right">操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {scenarios.map((s) => {
                      const muts = extractMutations(s)
                      const archived = s.status === 'archived'
                      // OF-004: 缺 baseline_state 的场景 (preset 一键建/空表单) 需可补全
                      const needsBaseline = Object.keys(s.baseline_state ?? {}).length === 0
                      return (
                        <tr key={s.scenario_id} className="border-t">
                          <td className="px-2 py-1 font-mono">{s.title}</td>
                          <td className="px-2 py-1">
                            <div className="flex flex-wrap gap-1">
                              {muts.map((m, i) => (
                                <Badge key={i} variant="secondary" className="text-[9px]">{m.type}</Badge>
                              ))}
                            </div>
                          </td>
                          <td className="px-2 py-1">
                            {archived ? (
                              <Badge variant="destructive" className="text-[10px]">已归档</Badge>
                            ) : s.status === 'draft' ? (
                              <Badge variant="outline" className="text-[10px]">草稿</Badge>
                            ) : (
                              <Badge variant="default" className="text-[10px]">活动</Badge>
                            )}
                          </td>
                          <td className="px-2 py-1 text-right">
                            {!archived && (
                              <>
                                {needsBaseline && (
                                  <Button size="sm" variant="ghost" aria-label={`补全 baseline ${s.title}`} disabled={!isAdmin || actionBusy !== null} onClick={() => void handleCompleteBaseline(s)}>
                                    <Pencil className="h-3.5 w-3.5" />
                                  </Button>
                                )}
                                {/* O-009: draft 场景后端拒跑, 前端同步隐藏运行按钮;
                                    XFU-121(S-cand-5): run 为 require_admin, 按钮同口径禁用 */}
                                {s.status !== 'draft' && (
                                  <Button size="sm" variant="ghost" aria-label={`运行 ${s.title}`} disabled={!isAdmin || actionBusy !== null} onClick={() => void handleRun(s)}>
                                    <PlayCircle className="h-3.5 w-3.5" />
                                  </Button>
                                )}
                                <Button size="sm" variant="ghost" aria-label={`归档 ${s.title}`} disabled={!isAdmin || actionBusy !== null} onClick={() => void handleArchive(s)}>
                                  <Archive className="h-3.5 w-3.5" />
                                </Button>
                              </>
                            )}
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>

        <Card data-testid="cf-report-panel">
          <CardHeader className="pb-2">
            <CardTitle className="flex items-center gap-1.5 text-xs">
              <FileBarChart className="h-3.5 w-3.5" />
              聚合报告
            </CardTitle>
            <CardDescription className="text-[10px]">
              GET /api/cf/report 或 /api/cf/report/&#123;id&#125;；since/until 为 epoch 秒（日期控件自动换算日初/日末）。
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-2">
            <div className="flex flex-wrap items-end gap-2">
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">scenario_id（空=全部）</div>
                <Input className="h-8 w-44 text-[11px]" value={reportScenarioId} onChange={(e) => setReportScenarioId(e.target.value)} placeholder="全部" aria-label="报告 scenario_id" />
              </div>
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">since</div>
                <Input type="date" className="h-8 text-[11px]" value={reportSince} onChange={(e) => setReportSince(e.target.value)} aria-label="报告 since" />
              </div>
              <div>
                <div className="mb-0.5 text-[10px] text-muted-foreground">until</div>
                <Input type="date" className="h-8 text-[11px]" value={reportUntil} onChange={(e) => setReportUntil(e.target.value)} aria-label="报告 until" />
              </div>
              <Button size="sm" onClick={() => void handleLoadReport()} disabled={reportBusy}>
                {reportBusy ? '加载中…' : '查询报告'}
              </Button>
            </div>
            {reports.length === 0 ? (
              <p className="text-[11px] text-muted-foreground">选择条件后查询报告</p>
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-[11px]">
                  <thead className="bg-muted/40">
                    <tr>
                      <th className="px-2 py-1 text-left">scenario_id</th>
                      <th className="px-2 py-1 text-right">n_runs</th>
                      <th className="px-2 py-1 text-right">n_errors</th>
                      <th className="px-2 py-1 text-right">Δpnl mean</th>
                      <th className="px-2 py-1 text-right">min</th>
                      <th className="px-2 py-1 text-right">max</th>
                      <th className="px-2 py-1 text-left">sample_errors</th>
                    </tr>
                  </thead>
                  <tbody>
                    {reports.map((r) => (
                      <tr key={r.scenario_id} className="border-t">
                        <td className="px-2 py-1 font-mono">{r.scenario_id}</td>
                        <td className="px-2 py-1 text-right tabular-nums">{r.n_runs}</td>
                        <td className="px-2 py-1 text-right tabular-nums">{r.n_errors}</td>
                        <td className="px-2 py-1 text-right font-mono">{formatDelta(r.delta_pnl_mean) ?? '—'}</td>
                        <td className="px-2 py-1 text-right font-mono">{formatDelta(r.delta_pnl_min) ?? '—'}</td>
                        <td className="px-2 py-1 text-right font-mono">{formatDelta(r.delta_pnl_max) ?? '—'}</td>
                        <td className="px-2 py-1 text-[10px] text-muted-foreground">{(r.sample_errors ?? []).slice(0, 3).join('; ') || '—'}</td>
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
            <CardTitle className="text-xs">最近运行</CardTitle>
          </CardHeader>
          <CardContent>
            {runs.length === 0 ? (
              <p className="text-[11px] text-muted-foreground">暂无运行记录</p>
            ) : (
              <div className="space-y-1 font-mono text-[10px]">
                {runs.map((r) => (
                  <div key={r.run_id} className="flex items-center gap-2 border-b border-border/40 py-1">
                    <span className="text-muted-foreground">{new Date(r.ts * 1000).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}</span>
                    <span className="text-primary">{r.scenario_id}</span>
                    {r.success ? (
                      <Badge variant="default" className="text-[9px]">success</Badge>
                    ) : (
                      <Badge variant="destructive" className="text-[9px]">fail</Badge>
                    )}
                    {typeof r.delta_pnl === 'number' && (
                      <span className={r.delta_pnl >= 0 ? 'text-up' : 'text-down'}>
                        ΔPnL {r.delta_pnl >= 0 ? '+' : ''}{r.delta_pnl.toFixed(2)}（估算）
                      </span>
                    )}
                    {/* O-001: 失败原因可见, 否则 fail badge 无解释 */}
                    {r.error && (
                      <span className="truncate text-destructive" title={r.error}>{r.error}</span>
                    )}
                  </div>
                ))}
              </div>
            )}
          </CardContent>
        </Card>
      </div>
      <CounterfactualConfirmDialog />
    </ScrollArea>
  )
}
