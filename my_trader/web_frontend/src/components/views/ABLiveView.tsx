import { cstDateKey } from '@/lib/format'
/**
 * ABLiveView — Phase 4 S4.2 A/B 灰度发单管理面板 + Sprint 2-C 1% 真灰度增强.
 *
 * 后端:
 *   GET   /api/ab/experiments                  实验列表 (含 description / traffic_pct / lowercase status)
 *   POST  /api/ab/experiments                  创建实验 (admin)
 *   GET   /api/ab/experiments/{id}             单实验详情
 *   PATCH /api/ab/experiments/{id}             局部更新 (admin)
 *   POST  /api/ab/experiments/{id}/archive     软删除 (admin)
 *   GET   /api/ab/report?since=&until=         per-experiment 聚合
 *   GET   /api/ab/route                        手动触发 (调试)
 *
 * Sprint 2-C 关键扩展:
 *   1. 修复前后端 schema 不一致 (后端是 description / traffic_pct / lowercase status)
 *   2. 展开行显示:当日决策计数 + 7 日 win_rate / avg_pnl 对比
 *   3. 临时开关 (active ↔ paused) → PATCH status
 *   4. 一键 archive 保留
 *
 * 红线: 默认 MT_ABLIVE_ENABLED=0, 后端路由器返回 champion + forced_reason=global_disabled.
 */
import { useEffect, useMemo, useState, useCallback } from 'react'
import { Split, RefreshCw, Plus, Archive, Pause, Play, ChevronDown, ChevronRight } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Input } from '@/components/ui/input'
import { Dialog, DialogFooter } from '@/components/ui/dialog'
import { ScrollArea } from '@/components/ui/scroll-area'
import { EmptyState } from '@/components/ui/empty-state'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { cstDayStartMs } from '@/lib/format'
import { useAppStore } from '@/stores/app'
import { devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'
import { ABLiveSLOPanel } from './ABLiveSLOPanel'  // Sprint 2-C followup (2026-05-19)

// 与 python/ab_live/types.py 严格对齐 (Sprint 2-C 修正)
type ABStatus = 'draft' | 'active' | 'paused' | 'completed' | 'archived'
type ABVariant = 'champion' | 'candidate'

interface Experiment {
  experiment_id: string
  description: string
  traffic_pct: number   // 0-100 整数
  status: ABStatus
  sticky: boolean
  final_variant: ABVariant
  metadata: Record<string, unknown>
  created_at: number
  updated_at: number
}

interface VariantStats {
  variant: ABVariant
  n_decisions: number
  n_outcomes: number
  n_success: number
  n_errors: number
  win_rate: number | null
  avg_pnl: number | null
  sum_pnl: number | null
  latency_ms_p50: number | null
  latency_ms_p99: number | null
  latency_ms_max: number | null
  sample_error_msgs: string[]
}

interface ExperimentReport {
  experiment_id: string
  generated_at: string
  period_start: number
  period_end: number
  total_decisions: number
  total_outcomes: number
  variants: VariantStats[]
  forced_reasons: Record<string, number>
}

const STATUS_TONE: Record<ABStatus, 'default' | 'secondary' | 'outline' | 'destructive'> = {
  draft: 'outline',
  active: 'default',
  paused: 'secondary',
  completed: 'secondary',
  archived: 'destructive',
}

// 7 日 / 当日 epoch 秒区间
// 导出供单测 (T3 2026-09-15: 日界口径变更需值级断言)
// eslint-disable-next-line react-refresh/only-export-components -- 单测值级断言, 不新增 lint 债
export function todayStartEpoch(nowMs: number = Date.now()): number {
  // T3 审计 (2026-09-15): 日界按中国市场 (Asia/Shanghai, cstDayStartMs 权威) ——
  // 旧实现 UTC 0 点 = 北京 08:00, 凌晨 00:00-07:59 产生的决策被归入前一「今日」。
  return Math.floor(cstDayStartMs(nowMs) / 1000)
}

function sevenDaysAgoEpoch(): number {
  return todayStartEpoch() - 6 * 86400  // 含今日, 共 7 天
}

function formatPnl(v: number | null | undefined): string {
  if (v == null) return '—'
  return v.toFixed(2)
}

function formatPct(v: number | null | undefined): string {
  if (v == null) return '—'
  return `${(v * 100).toFixed(1)}%`
}

function readArrayPayload(data: unknown): Experiment[] {
  // 优先后端规范字段 .experiments; 兼容老 mock 的 .items; 兜底裸数组
  if (Array.isArray(data)) return data as Experiment[]
  if (data && typeof data === 'object') {
    const d = data as Record<string, unknown>
    if (Array.isArray(d.experiments)) return d.experiments as Experiment[]
    if (Array.isArray(d.items)) return d.items as Experiment[]
  }
  return []
}

function readReports(data: unknown): ExperimentReport[] {
  if (data && typeof data === 'object') {
    const d = data as Record<string, unknown>
    if (Array.isArray(d.reports)) return d.reports as ExperimentReport[]
  }
  return []
}

export function ABLiveView() {
  const [items, setItems] = useState<Experiment[]>([])
  const [todayReports, setTodayReports] = useState<Map<string, ExperimentReport>>(new Map())
  const [weekReports, setWeekReports] = useState<Map<string, ExperimentReport>>(new Map())
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [createOpen, setCreateOpen] = useState(false)
  const [expanded, setExpanded] = useState<Set<string>>(new Set())
  const [form, setForm] = useState({
    experiment_id: '',
    description: '',
    traffic_pct: 1,
  })
  // R58：统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: ABLiveConfirmDialog } = useConfirm()
  // V5 (2026-08-07): 创建/PATCH/archive 后端均为 require_admin (routers/ab_live.py)；
  // 非 admin 禁用按钮 + handler 兜底拦截, 避免 viewer 触发 403 噪音
  const isAdmin = useAppStore((s) => s.userRole === 'admin')

  // signal 供卸载时中止：中止后静默返回，不再 setState 到已卸载组件
  const refresh = useCallback(async (signal?: AbortSignal) => {
    setLoading(true)
    setError(null)
    try {
      // 并行拉:实验列表 + 今日聚合 + 7 日聚合
      const todaySince = todayStartEpoch()
      const weekSince = sevenDaysAgoEpoch()
      const headers = await authHeaders()
      const [expRes, todayRes, weekRes] = await Promise.all([
        fetch(apiUrl('/api/ab/experiments'), { credentials: 'include', headers, signal }),
        fetch(apiUrl(`/api/ab/report?since=${todaySince}`), { credentials: 'include', headers, signal }),
        fetch(apiUrl(`/api/ab/report?since=${weekSince}`), { credentials: 'include', headers, signal }),
      ])
      if (signal?.aborted) return
      if (await handleAuthError(expRes)) return
      if (!expRes.ok) {
        setError(`接口 ${expRes.status}`)
        return
      }
      setItems(readArrayPayload(await expRes.json()))

      if (todayRes.ok) {
        const tMap = new Map<string, ExperimentReport>()
        for (const r of readReports(await todayRes.json())) tMap.set(r.experiment_id, r)
        setTodayReports(tMap)
      }
      if (weekRes.ok) {
        const wMap = new Map<string, ExperimentReport>()
        for (const r of readReports(await weekRes.json())) wMap.set(r.experiment_id, r)
        setWeekReports(wMap)
      }
    } catch (e) {
      if (signal?.aborted) return
      const msg = e instanceof Error ? e.message : '网络异常'
      setError(msg)
      toast.error(`实验列表加载失败: ${msg}`)
      devNoop('ABLiveView:refresh')
    } finally {
      if (!signal?.aborted) setLoading(false)
    }
  }, [])

  useEffect(() => {
    const ctrl = new AbortController()
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载触发 refresh, 与 ChatView/AlertsView 等现有 view 同 pattern
    void refresh(ctrl.signal)
    return () => ctrl.abort()
  }, [refresh])

  async function handleCreate() {
    if (!isAdmin) { toast.error('无权限：仅 admin 可创建实验'); return }
    // J-035: 创建路径对齐扩缩容路径严格校验 (Number.isFinite + 0-100 范围 + Math.round),
    // 避免 `Number(x) | 0` 截断小数 / NaN 静默变 0
    const rawTraffic = Number(form.traffic_pct)
    if (!Number.isFinite(rawTraffic) || rawTraffic < 0 || rawTraffic > 100) {
      toast.error('流量需为 0-100 的数值')
      return
    }
    const traffic = Math.round(rawTraffic)
    // R58：P0 灰度实验创建影响真实发单路由，统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认创建灰度实验',
      message: `确认创建灰度实验「${form.experiment_id}」？\n流量=${traffic}%（champion sticky）。\n启用后可能影响真实发单路由。`,
      confirmLabel: '确认创建',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const body = {
        experiment_id: form.experiment_id,
        description: form.description,
        traffic_pct: traffic,
        status: 'active' as ABStatus,
        sticky: true,
        final_variant: 'champion' as ABVariant,
      }
      const res = await fetch(apiUrl('/api/ab/experiments'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const t = await res.text().catch(() => '')
        toast.error(`创建失败: ${t.slice(0, 200)}`)
        return
      }
      toast.success('实验已创建')
      setCreateOpen(false)
      setForm({ experiment_id: '', description: '', traffic_pct: 1 })
      void refresh()
    } catch (e) {
      toast.error(`创建失败: ${e instanceof Error ? e.message : '网络异常'}`)
    }
  }

  async function handlePatchStatus(id: string, status: ABStatus, successMsg: string) {
    if (!isAdmin) { toast.error('无权限：仅 admin 可切换实验状态'); return }
    // R58：灰度实验状态切换影响真实发单路由，统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: status === 'active' ? '确认恢复灰度' : '确认暂停灰度',
      message:
        status === 'active'
          ? `确认恢复灰度实验「${id}」？恢复后 challenger 流量将重新生效。`
          : `确认暂停灰度实验「${id}」？暂停后流量回落 champion。`,
      confirmLabel: status === 'active' ? '确认恢复' : '确认暂停',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ab/experiments/${id}`), {
        credentials: 'include',
        method: 'PATCH',
        headers: await authHeaders(true),
        body: JSON.stringify({ status }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`切换失败 ${res.status}`)
        return
      }
      toast.success(successMsg)
      void refresh()
    } catch (e) {
      toast.error(`切换失败: ${e instanceof Error ? e.message : '网络异常'}`)
    }
  }

  async function handlePatchTraffic(id: string, pct: number) {
    if (!isAdmin) { toast.error('无权限：仅 admin 可调整实验流量'); return }
    // PR-2 D (2026-08): 扩缩容 PATCH traffic_pct (后端 ab_live.py ExperimentPatch 已支持).
    // 流量比例变更直接影响真实发单路由, 走 useConfirm destructive.
    const ok = await confirmDialog({
      title: '确认调整灰度流量',
      message: `确认将实验「${id}」的 candidate 流量调整为 ${pct}%？\n变更立即生效, 影响真实发单路由。`,
      confirmLabel: '确认调整',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ab/experiments/${id}`), {
        credentials: 'include',
        method: 'PATCH',
        headers: await authHeaders(true),
        body: JSON.stringify({ traffic_pct: pct }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`调整流量失败 ${res.status}`)
        return
      }
      toast.success(`已将「${id}」流量调整为 ${pct}%`)
      void refresh()
    } catch (e) {
      toast.error(`调整流量失败: ${e instanceof Error ? e.message : '网络异常'}`)
    }
  }

  async function handleArchive(id: string) {
    if (!isAdmin) { toast.error('无权限：仅 admin 可归档实验'); return }
    // R58：P0 归档为终态不可逆，统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认归档灰度实验',
      message: `确认归档灰度实验「${id}」？归档为终态，不可再恢复。`,
      confirmLabel: '确认归档',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ab/experiments/${id}/archive`), {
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
    }
  }

  function toggleExpand(id: string) {
    setExpanded(prev => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  const todayTotalAll = useMemo(() => {
    let total = 0
    for (const r of todayReports.values()) total += r.total_decisions
    return total
  }, [todayReports])

  return (
    <ScrollArea className="h-full">
      <div className="space-y-4 p-4">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Split className="h-4 w-4 text-primary" />
            <h2 className="text-sm font-semibold">A/B 灰度发单 — Sprint 2-C 1% 真灰度</h2>
            <Badge variant="outline" className="text-[10px]">MT_ABLIVE_ENABLED 控制全局启用</Badge>
            <Badge variant="secondary" className="text-[10px]" data-testid="today-total">
              今日决策数 {todayTotalAll}
            </Badge>
          </div>
          <div className="flex gap-2">
                        <Button size="sm" variant="outline" onClick={() => void refresh()} disabled={loading}>
              <RefreshCw className={loading ? 'mr-1 h-3.5 w-3.5 animate-spin' : 'mr-1 h-3.5 w-3.5'} />
              刷新
            </Button>
            <Button
              size="sm"
              onClick={() => setCreateOpen(true)}
              disabled={!isAdmin}
              title={isAdmin ? undefined : '仅 admin 可创建实验'}
            >
              <Plus className="mr-1 h-3.5 w-3.5" />
              新建实验
            </Button>
          </div>
        </div>

        {error && (
          <Card className="border-destructive/40 bg-destructive/5">
            <CardContent className="p-3 text-xs text-destructive">{error}</CardContent>
          </Card>
        )}

        <ABLiveSLOPanel />  {/* Sprint 2-C followup: 本周 SLO 卡 */}

        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs">实验列表</CardTitle>
            <CardDescription className="text-[10px]">
              5 状态机 (draft → active ↔ paused → completed / archived); sticky 哈希分桶 1-99%;
              archived/paused 强制 100% champion + forced_reason. 展开行查看 win_rate 与 avg_pnl 对比.
            </CardDescription>
          </CardHeader>
          <CardContent className="p-0">
            {items.length === 0 ? (
              <EmptyState
                icon={Split}
                title="尚无实验"
                description="点击右上角'新建实验'创建一个 champion vs candidate 配置 (建议 1% 灰度起步)"
              />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-[11px]">
                  <thead className="bg-muted/40">
                    <tr>
                      <th className="w-6 px-2 py-1" />
                      <th className="px-2 py-1 text-left">实验 id</th>
                      <th className="px-2 py-1 text-left">描述</th>
                      <th className="px-2 py-1 text-left">状态</th>
                      <th className="px-2 py-1 text-right">流量%</th>
                      <th className="px-2 py-1 text-right">今日决策数</th>
                      <th className="px-2 py-1 text-right">操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {items.map((e) => {
                      const isExpanded = expanded.has(e.experiment_id)
                      const tReport = todayReports.get(e.experiment_id)
                      const wReport = weekReports.get(e.experiment_id)
                      const champ = wReport?.variants.find(v => v.variant === 'champion')
                      const cand = wReport?.variants.find(v => v.variant === 'candidate')
                      return (
                        <ExperimentRow
                          key={e.experiment_id}
                          experiment={e}
                          isExpanded={isExpanded}
                          isAdmin={isAdmin}
                          tReport={tReport}
                          wReport={wReport}
                          champ={champ}
                          cand={cand}
                          onToggle={() => toggleExpand(e.experiment_id)}
                          onPause={() => void handlePatchStatus(e.experiment_id, 'paused', '已停灰')}
                          onResume={() => void handlePatchStatus(e.experiment_id, 'active', '已恢复灰度')}
                          onArchive={() => void handleArchive(e.experiment_id)}
                          onPatchTraffic={(pct) => void handlePatchTraffic(e.experiment_id, pct)}
                        />
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>
      </div>

      <Dialog open={createOpen} onClose={() => setCreateOpen(false)} title="新建 A/B 实验">
        <div className="space-y-3 py-2">
          <label className="block text-xs">
            <div className="mb-1 text-muted-foreground">实验 id (snake_case, 全局唯一)</div>
            <Input
              value={form.experiment_id}
              onChange={(e) => setForm({ ...form, experiment_id: e.target.value })}
              placeholder="bollinger_breakout_canary_v1"
            />
          </label>
          <label className="block text-xs">
            <div className="mb-1 text-muted-foreground">描述</div>
            <Input
              value={form.description}
              onChange={(e) => setForm({ ...form, description: e.target.value })}
              placeholder="BollingerBreakout width 调参 (2.0σ vs 2.5σ)"
            />
          </label>
          <label className="block text-xs">
            <div className="mb-1 text-muted-foreground">candidate 流量百分比 (0-100, 1% 起步)</div>
            <Input
              type="number"
              min={0}
              max={100}
              value={form.traffic_pct}
              onChange={(e) => setForm({ ...form, traffic_pct: Number(e.target.value) })}
            />
          </label>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => setCreateOpen(false)}>取消</Button>
          <Button
            onClick={() => void handleCreate()}
            disabled={!form.experiment_id || !form.description}
          >
            创建
          </Button>
        </DialogFooter>
      </Dialog>
      <ABLiveConfirmDialog />
    </ScrollArea>
  )
}


// ──────────────────────────────────────────────────────────────────
// ExperimentRow — 单行 + 展开后的 win_rate 对比卡
// ──────────────────────────────────────────────────────────────────


interface ExperimentRowProps {
  experiment: Experiment
  isExpanded: boolean
  isAdmin: boolean
  tReport: ExperimentReport | undefined
  wReport: ExperimentReport | undefined
  champ: VariantStats | undefined
  cand: VariantStats | undefined
  onToggle: () => void
  onPause: () => void
  onResume: () => void
  onArchive: () => void
  onPatchTraffic: (pct: number) => void
}

function ExperimentRow({
  experiment: e,
  isExpanded,
  isAdmin,
  tReport,
  wReport,
  champ,
  cand,
  onToggle,
  onPause,
  onResume,
  onArchive,
  onPatchTraffic,
}: ExperimentRowProps) {
  const isActive = e.status === 'active'
  const isPaused = e.status === 'paused'
  const isTerminal = e.status === 'archived' || e.status === 'completed'
  const todayN = tReport?.total_decisions ?? 0
  // PR-2 D: 扩缩容表单局部 state (初始值 = 当前流量)
  const [pctInput, setPctInput] = useState<string>(String(e.traffic_pct))
  // J-022: 行以 experiment_id 为 key 复用, 刷新后 pctInput 保留旧值;
  // 后端 traffic_pct 变化时同步输入框, 避免基于过期流量值操作
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- props 变化时同步受控输入框现值
    setPctInput(String(e.traffic_pct))
  }, [e.traffic_pct])
  return (
    <>
      <tr className="border-t hover:bg-muted/20">
        <td className="px-2 py-1 text-center">
          <button
            type="button"
            aria-label={isExpanded ? '收起' : '展开'}
            onClick={onToggle}
            className="text-muted-foreground hover:text-foreground"
          >
            {isExpanded
              ? <ChevronDown className="h-3.5 w-3.5" />
              : <ChevronRight className="h-3.5 w-3.5" />}
          </button>
        </td>
        <td className="px-2 py-1 font-mono">{e.experiment_id}</td>
        <td className="px-2 py-1 text-muted-foreground" title={e.description}>
          {e.description.length > 60 ? `${e.description.slice(0, 60)}…` : e.description}
        </td>
        <td className="px-2 py-1">
          <Badge variant={STATUS_TONE[e.status]} className="text-[10px]">{e.status}</Badge>
        </td>
        <td className="px-2 py-1 text-right tabular-nums">{e.traffic_pct}%</td>
        <td className="px-2 py-1 text-right tabular-nums">{todayN}</td>
        <td className="px-2 py-1 text-right">
          <div className="inline-flex gap-1">
            {isActive && (
              <Button
                size="sm"
                variant="ghost"
                onClick={onPause}
                disabled={!isAdmin}
                aria-label="临时停灰"
                title={isAdmin ? '临时停灰 (active → paused)' : '仅 admin 可操作'}
              >
                <Pause className="h-3.5 w-3.5" />
              </Button>
            )}
            {isPaused && (
              <Button
                size="sm"
                variant="ghost"
                onClick={onResume}
                disabled={!isAdmin}
                aria-label="恢复灰度"
                title={isAdmin ? '恢复灰度 (paused → active)' : '仅 admin 可操作'}
              >
                <Play className="h-3.5 w-3.5" />
              </Button>
            )}
            {!isTerminal && (
              <Button
                size="sm"
                variant="ghost"
                onClick={onArchive}
                disabled={!isAdmin}
                aria-label="归档"
                title={isAdmin ? '归档 (软删除, 终态)' : '仅 admin 可操作'}
              >
                <Archive className="h-3.5 w-3.5" />
              </Button>
            )}
            {/* PR-2 D: 扩缩容 — 行内快速表单, PATCH {traffic_pct} */}
            {!isTerminal && (
              <span className="ml-1 inline-flex items-center gap-1">
                <Input
                  type="number"
                  min={0}
                  max={100}
                  value={pctInput}
                  onChange={(ev) => setPctInput(ev.target.value)}
                  disabled={!isAdmin}
                  className="h-6 w-14 text-[10px]"
                  aria-label={`实验 ${e.experiment_id} 流量百分比`}
                />
                <Button
                  size="sm"
                  variant="outline"
                  className="h-6 px-1.5 text-[10px]"
                  disabled={!isAdmin}
                  title={isAdmin ? undefined : '仅 admin 可操作'}
                  onClick={() => {
                    const v = Number(pctInput)
                    if (!Number.isFinite(v) || v < 0 || v > 100) {
                      toast.error('流量需为 0-100 的数值')
                      return
                    }
                    onPatchTraffic(Math.round(v))
                  }}
                  aria-label="应用流量调整"
                >
                  扩缩容
                </Button>
              </span>
            )}
          </div>
        </td>
      </tr>
      {isExpanded && (
        <tr className="border-t bg-muted/10">
          <td colSpan={7} className="px-3 py-2">
            <ExpandedDetail wReport={wReport} champ={champ} cand={cand} experiment={e} />
          </td>
        </tr>
      )}
    </>
  )
}


function ExpandedDetail({
  wReport,
  champ,
  cand,
  experiment,
}: {
  wReport: ExperimentReport | undefined
  champ: VariantStats | undefined
  cand: VariantStats | undefined
  experiment: Experiment
}) {
  if (!wReport || wReport.total_decisions === 0) {
    return (
      <div className="text-[11px] text-muted-foreground">
        近 7 日尚无决策数据.
        设 <code className="font-mono">MT_ABLIVE_ENABLED=1</code> 并让策略调用 <code>ABRouter.route()</code> 后即可看到.
      </div>
    )
  }
  return (
    <div className="space-y-2">
      <div className="text-[10px] text-muted-foreground">
        7 日窗口 ({cstDateKey(wReport.period_start * 1000)} ~ 今日);
        总决策 <strong>{wReport.total_decisions}</strong>, 总回报 <strong>{wReport.total_outcomes}</strong>;
        sticky={experiment.sticky ? 'true' : 'false'}
      </div>
      <table className="w-full text-[11px]">
        <thead className="bg-muted/30">
          <tr>
            <th className="px-2 py-1 text-left">variant</th>
            <th className="px-2 py-1 text-right">决策数</th>
            <th className="px-2 py-1 text-right">回报数</th>
            <th className="px-2 py-1 text-right">win_rate</th>
            <th className="px-2 py-1 text-right">avg_pnl</th>
            <th className="px-2 py-1 text-right">sum_pnl</th>
            <th className="px-2 py-1 text-right">p99 latency</th>
            <th className="px-2 py-1 text-right">errors</th>
          </tr>
        </thead>
        <tbody>
          {/* V5 (2026-08-07): 流量标签随 experiment.traffic_pct 动态渲染 —
              此前硬编码 99%/1%, 扩缩容后展示与真实流量失真 */}
          <VariantStatsRow label={`champion (旧版 ${100 - experiment.traffic_pct}%)`} stats={champ} highlightWinner={cand} />
          <VariantStatsRow label={`candidate (新版 ${experiment.traffic_pct}%)`} stats={cand} highlightWinner={champ} />
        </tbody>
      </table>
      {Object.keys(wReport.forced_reasons).length > 0 && (
        <div className="text-[10px] text-muted-foreground">
          强制 champion 计数:
          {Object.entries(wReport.forced_reasons).map(([reason, count]) => (
            <Badge key={reason} variant="outline" className="ml-1 text-[10px]">
              {reason}: {count}
            </Badge>
          ))}
        </div>
      )}
      {(champ?.sample_error_msgs.length ?? 0) > 0 && (
        <div className="text-[10px] text-destructive">
          champion 主要 error: {champ?.sample_error_msgs.slice(0, 3).join(' | ')}
        </div>
      )}
      {(cand?.sample_error_msgs.length ?? 0) > 0 && (
        <div className="text-[10px] text-destructive">
          candidate 主要 error: {cand?.sample_error_msgs.slice(0, 3).join(' | ')}
        </div>
      )}
    </div>
  )
}


function VariantStatsRow({
  label,
  stats,
  highlightWinner,
}: {
  label: string
  stats: VariantStats | undefined
  highlightWinner: VariantStats | undefined
}) {
  if (!stats) {
    return (
      <tr className="border-t">
        <td className="px-2 py-1 font-mono text-muted-foreground">{label}</td>
        <td className="px-2 py-1 text-right text-muted-foreground" colSpan={7}>无数据</td>
      </tr>
    )
  }
  const wins = stats.win_rate != null && highlightWinner?.win_rate != null
    && stats.win_rate > highlightWinner.win_rate
  return (
    <tr className="border-t">
      <td className="px-2 py-1 font-mono">{label}</td>
      <td className="px-2 py-1 text-right tabular-nums">{stats.n_decisions}</td>
      <td className="px-2 py-1 text-right tabular-nums">{stats.n_outcomes}</td>
      <td className={`px-2 py-1 text-right tabular-nums ${wins ? 'font-semibold text-emerald-600 dark:text-emerald-400' : ''}`}>
        {formatPct(stats.win_rate)}
      </td>
      <td className="px-2 py-1 text-right tabular-nums">{formatPnl(stats.avg_pnl)}</td>
      <td className="px-2 py-1 text-right tabular-nums">{formatPnl(stats.sum_pnl)}</td>
      <td className="px-2 py-1 text-right tabular-nums">{formatPnl(stats.latency_ms_p99)}</td>
      <td className="px-2 py-1 text-right tabular-nums">{stats.n_errors}</td>
    </tr>
  )
}
