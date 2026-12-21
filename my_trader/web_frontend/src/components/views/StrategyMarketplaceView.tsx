import { useMemo, useState, useCallback, useEffect } from 'react'
import {
  Play, Square, Pause, Loader2, Search, Store,
  TrendingUp, BarChart3, ShieldAlert,
  LayoutGrid, Rocket, Settings2,
  Clock, Info,
} from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Badge } from '@/components/ui/badge'
import { Card, CardHeader } from '@/components/ui/card'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { Dialog } from '@/components/ui/dialog'
import { fmtPnl, fmtPct, parseNumberInput } from '@/lib/format'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { cn, devNoop } from '@/lib/utils'

const CATEGORY_LABELS: Record<string, string> = {
  trend: '趋势跟踪',
  mean_reversion: '均值回归',
  momentum: '动量',
  grid: '网格',
  arbitrage: '套利',
  market_making: '做市',
  custom: '自定义',
}

const CATEGORY_ICONS: Record<string, string> = {
  trend: '📈',
  mean_reversion: '🔄',
  momentum: '🚀',
  grid: '📐',
  arbitrage: '💎',
  market_making: '🏪',
  custom: '⚡',
}

interface TemplateData {
  template_id: string
  name: string
  category: string
  description: string
  author: string
  version: string
  market_compat: string
  timeframe: string
  params: Array<{
    name: string
    type: string
    default: unknown
    min: number | null
    max: number | null
    step: number | null
    description: string
    recommended_range: [number, number] | null
  }>
  backtest: {
    annual_return: number
    annual_volatility: number
    sharpe_ratio: number
    max_drawdown: number
    win_rate: number
    calmar_ratio: number
    benchmark: string
    test_period: string
    notes: string
  } | null
  tags: string[]
  icon: string
  dependencies: string[]
}

interface InstanceData {
  instance_id: string
  template_id: string
  name: string
  status: string
  symbols: string[]
  daily_pnl: number
  total_pnl: number
  deployed_at: string
  error_message: string
}

interface CategoryInfo {
  value: string
  label: string
  count: number
}

async function fetchJSON(url: string): Promise<unknown> {
  const res = await fetch(apiUrl(url), {
    headers: await authHeaders(),
    credentials: 'include',
  })
  if (await handleAuthError(res)) throw new Error('认证已过期，请重新登录')
  if (!res.ok) {
    let detail = ''
    try { const j = await res.json(); detail = j?.detail ?? j?.error ?? '' } catch { devNoop('StrategyMarketplaceView:jsonParse1') }
    throw new Error(`HTTP ${res.status}: ${detail || res.statusText}`)
  }
  return res.json()
}

async function postJSON(url: string, body: unknown): Promise<unknown> {
  const res = await fetch(apiUrl(url), {
    method: 'POST',
    headers: await authHeaders(true),
    credentials: 'include',
    body: JSON.stringify(body),
  })
  if (await handleAuthError(res)) throw new Error('认证已过期，请重新登录')
  if (!res.ok) {
    let detail = ''
    try { const j = await res.json(); detail = j?.detail ?? j?.error ?? '' } catch { devNoop('StrategyMarketplaceView:jsonParse2') }
    throw new Error(`HTTP ${res.status}: ${detail || res.statusText}`)
  }
  return res.json()
}

function BacktestChip({ backtest }: { backtest: TemplateData['backtest'] }) {
  if (!backtest) return null
  return (
    <div className="flex flex-wrap items-center gap-1.5 text-[10px]">
      <Tooltip>
        <TooltipTrigger asChild>
          <span className={cn('font-mono', backtest.annual_return >= 0 ? 'text-up' : 'text-down')}>
            <TrendingUp className="inline h-2.5 w-2.5 mr-0.5" />
            {fmtPct(backtest.annual_return * 100)}
          </span>
        </TooltipTrigger>
        <TooltipContent side="top">年化收益</TooltipContent>
      </Tooltip>
      <Tooltip>
        <TooltipTrigger asChild>
          <span className="font-mono text-muted-foreground">
            <ShieldAlert className="inline h-2.5 w-2.5 mr-0.5" />
            {fmtPct(backtest.max_drawdown * 100)}
          </span>
        </TooltipTrigger>
        <TooltipContent side="top">最大回撤</TooltipContent>
      </Tooltip>
      <Tooltip>
        <TooltipTrigger asChild>
          <span className={cn('font-mono', backtest.sharpe_ratio > 1 ? 'text-up' : 'text-muted-foreground')}>
            <BarChart3 className="inline h-2.5 w-2.5 mr-0.5" />
            {backtest.sharpe_ratio.toFixed(2)}
          </span>
        </TooltipTrigger>
        <TooltipContent side="top">夏普比率</TooltipContent>
      </Tooltip>
    </div>
  )
}

export function StrategyMarketplaceView() {
  const [templates, setTemplates] = useState<TemplateData[]>([])
  const [categories, setCategories] = useState<CategoryInfo[]>([])
  const [instances, setInstances] = useState<InstanceData[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  const [search, setSearch] = useState('')
  const [activeCategory, setActiveCategory] = useState<string | null>(null)
  const [deployOpen, setDeployOpen] = useState<string | null>(null)
  const [paramValues, setParamValues] = useState<Record<string, string>>({})
  const [symbolInput, setSymbolInput] = useState('')
  const [nameInput, setNameInput] = useState('')
  const [deploying, setDeploying] = useState(false)
  const [instancePending, setInstancePending] = useState<Record<string, string>>({})

  const loadData = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const [catResp, tplResp, instResp] = await Promise.all([
        fetchJSON('/api/marketplace/categories'),
        fetchJSON('/api/marketplace/templates'),
        fetchJSON('/api/marketplace/instances'),
      ])
      const catData = catResp as { categories?: CategoryInfo[] }
      const tplData = tplResp as { templates?: TemplateData[] }
      const instData = instResp as { instances?: InstanceData[] }
      setCategories(catData?.categories ?? [])
      setTemplates(tplData?.templates ?? [])
      setInstances(instData?.instances ?? [])
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载失败')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    // 初始拉取 + 30s 轮询模板/实例 — loadData 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    loadData()
    const id = setInterval(loadData, 30000)
    return () => clearInterval(id)
  }, [loadData])

  const filtered = useMemo(() => {
    let result = templates
    if (activeCategory) {
      result = result.filter((t) => t.category === activeCategory)
    }
    const q = search.trim().toLowerCase()
    if (q) {
      result = result.filter(
        (t) =>
          t.name.toLowerCase().includes(q) ||
          t.description.toLowerCase().includes(q) ||
          t.tags.some((tag) => tag.toLowerCase().includes(q)),
      )
    }
    return result
  }, [templates, activeCategory, search])

  const totalInstances = useMemo(() => instances.length, [instances])
  const runningInstances = useMemo(
    () => instances.filter((i) => i.status === 'running').length,
    [instances],
  )

  function openDeploy(templateId: string) {
    const tpl = templates.find((t) => t.template_id === templateId)
    if (!tpl) return
    const defaults: Record<string, string> = {}
    for (const p of tpl.params) {
      defaults[p.name] = String(p.default ?? '')
    }
    setParamValues(defaults)
    setSymbolInput('')
    setNameInput('')
    setDeployOpen(templateId)
  }

  async function handleDeploy() {
    if (!deployOpen) return
    const tpl = templates.find((t) => t.template_id === deployOpen)
    if (!tpl) return

    const params: Record<string, unknown> = {}
    for (const p of tpl.params) {
      const raw = paramValues[p.name] ?? ''
      if (p.type === 'int') {
        // 用 parseNumberInput + Number.isInteger 而非 parseInt：parseInt("3.5") = 3 会
        // 静默截断小数 → 策略部署时收到与用户输入不符的整数（R27-03 + R55-01 严格化）
        const v = parseNumberInput(raw)
        if (!Number.isFinite(v) || !Number.isInteger(v)) { toast.error(`参数 ${p.name} 必须是整数`); return }
        params[p.name] = v
      } else if (p.type === 'float') {
        const v = parseNumberInput(raw)
        if (!Number.isFinite(v)) { toast.error(`参数 ${p.name} 必须是数字`); return }
        params[p.name] = v
      } else if (p.type === 'bool') {
        params[p.name] = raw.toLowerCase() === 'true'
      } else {
        params[p.name] = raw
      }
    }

    const symbols = symbolInput
      .split(/[,;]/)
      .map((s) => s.trim())
      .filter(Boolean)

    setDeploying(true)
    try {
      const result = await postJSON('/api/marketplace/deploy', {
        template_id: deployOpen,
        params,
        symbols: symbols.length > 0 ? symbols : undefined,
        name: nameInput.trim() || undefined,
      })
      const r = result as { success?: boolean; error?: string; instance_id?: string }
      if (r?.success) {
        toast.success(`策略已部署: ${r.instance_id ?? deployOpen}`)
        setDeployOpen(null)
        loadData()
      } else {
        toast.error(`部署失败: ${r?.error ?? '未知错误'}`)
      }
    } catch (e) {
      toast.error(`部署失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setDeploying(false)
    }
  }

  async function handleInstanceControl(instanceId: string, action: string) {
    setInstancePending((p) => ({ ...p, [instanceId]: action }))
    try {
      const result = await postJSON(`/api/marketplace/instances/${encodeURIComponent(instanceId)}/${action}`, {})
      const r = result as { success?: boolean; error?: string }
      if (r?.success) {
        const labels: Record<string, string> = { start: '启动', pause: '暂停', resume: '恢复', stop: '停止' }
        toast.success(`已发送${labels[action] ?? action}命令`)
        loadData()
      } else {
        toast.error(`操作失败: ${r?.error ?? '未知错误'}`)
      }
    } catch (e) {
      toast.error(`操作失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setInstancePending((p) => {
        const next = { ...p }
        delete next[instanceId]
        return next
      })
    }
  }

  const deployTemplate = deployOpen ? templates.find((t) => t.template_id === deployOpen) : null

  if (loading && templates.length === 0) {
    return (
      <div className="flex h-full items-center justify-center bg-background">
        <Loader2 className="h-5 w-5 animate-spin text-muted-foreground" />
        <span className="ml-2 text-xs text-muted-foreground">加载策略模板市场...</span>
      </div>
    )
  }

  return (
    <div className="flex h-full flex-col bg-background">
      {/* Header */}
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Store className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">
          策略模板市场
          <span className="ml-1 text-muted-foreground">({filtered.length}/{templates.length})</span>
        </span>

        {totalInstances > 0 && (
          <Badge variant="up" className="text-[9px]">
            {runningInstances} 运行 / {totalInstances} 已部署
          </Badge>
        )}

        {error && (
          <Badge variant="destructive" className="text-[9px] bg-destructive/10 text-destructive">
            {error}
          </Badge>
        )}

        <div className="ml-auto flex items-center gap-2">
          <Button
            size="sm"
            variant="ghost"
            className="h-6 px-2 text-[9px]"
            onClick={loadData}
            disabled={loading}
          >
            {loading ? <Loader2 className="h-3 w-3 animate-spin" /> : '刷新'}
          </Button>
          <div className="relative">
            <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="搜索模板名称、描述、标签"
              className="h-7 w-52 pl-7 text-xs"
            />
          </div>
        </div>
      </div>

      {/* Category tabs */}
      <div className="flex items-center gap-1 border-b bg-muted/20 px-3 py-1.5 overflow-x-auto">
        <button
          onClick={() => setActiveCategory(null)}
          className={cn(
            'shrink-0 rounded-full px-2.5 py-0.5 text-[10px] transition-colors',
            !activeCategory ? 'bg-primary text-primary-foreground' : 'hover:bg-muted text-muted-foreground',
          )}
        >
          全部 ({templates.length})
        </button>
        {categories.map((cat) => (
          <button
            key={cat.value}
            onClick={() => setActiveCategory(activeCategory === cat.value ? null : cat.value)}
            className={cn(
              'shrink-0 rounded-full px-2.5 py-0.5 text-[10px] transition-colors',
              activeCategory === cat.value
                ? 'bg-primary text-primary-foreground'
                : 'hover:bg-muted text-muted-foreground',
            )}
          >
            {CATEGORY_ICONS[cat.value] ?? ''} {cat.label} ({cat.count})
          </button>
        ))}
      </div>

      {/* Template cards */}
      <ScrollArea className="flex-1">
        {filtered.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            {templates.length === 0 ? '暂无策略模板（Engine 未就绪或未注册模板）' : '无匹配结果'}
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-3 p-3 md:grid-cols-2 xl:grid-cols-3">
            {filtered.map((tpl) => {
              const isDeployed = instances.some((i) => i.template_id === tpl.template_id && i.status === 'running')
              return (
                <Card
                  key={tpl.template_id}
                  className={cn(
                    'group cursor-pointer transition-all hover:ring-1 hover:ring-primary/30',
                    isDeployed && 'ring-1 ring-green-500/30',
                  )}
                  role="button"
                  tabIndex={0}
                  onClick={() => openDeploy(tpl.template_id)}
                  onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); openDeploy(tpl.template_id) } }}
                >
                  <CardHeader className="p-3">
                    {/* Top row: icon + name + badges */}
                    <div className="flex items-start gap-2">
                      <span className="text-lg">{tpl.icon || CATEGORY_ICONS[tpl.category] || '📈'}</span>
                      <div className="min-w-0 flex-1">
                        <div className="flex items-center gap-1.5">
                          <span className="text-[11px] font-semibold truncate">{tpl.name}</span>
                          {isDeployed && (
                            <Badge variant="up" className="text-[8px] px-1 py-0">已部署</Badge>
                          )}
                          <span className="text-[9px] text-muted-foreground shrink-0">v{tpl.version}</span>
                        </div>
                        <p className="mt-0.5 text-[10px] text-muted-foreground line-clamp-2 leading-relaxed">
                          {tpl.description}
                        </p>
                      </div>
                    </div>

                    {/* Tags */}
                    {tpl.tags.length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-1">
                        {tpl.tags.map((tag) => (
                          <Badge key={tag} variant="secondary" className="text-[8px] px-1.5 py-0">
                            {tag}
                          </Badge>
                        ))}
                      </div>
                    )}

                    {/* Backtest metrics */}
                    {tpl.backtest && (
                      <div className="mt-2 rounded bg-muted/30 px-2 py-1.5">
                        <BacktestChip backtest={tpl.backtest} />
                        {tpl.backtest.notes && (
                          <p className="mt-0.5 text-[9px] text-muted-foreground/70 truncate">
                            {tpl.backtest.notes}
                          </p>
                        )}
                      </div>
                    )}

                    {/* Meta row */}
                    <div className="mt-2 flex items-center gap-2 text-[9px] text-muted-foreground">
                      <span className="flex items-center gap-0.5">
                        <Clock className="h-2.5 w-2.5" />
                        {tpl.timeframe}
                      </span>
                      {tpl.dependencies.length > 0 && (
                        <span className="flex items-center gap-0.5">
                          <Info className="h-2.5 w-2.5" />
                          {tpl.dependencies.join(', ')}
                        </span>
                      )}
                      <span className="ml-auto">{tpl.params.length} 个参数</span>
                    </div>

                    {/* Action row */}
                    <div className="mt-2 flex items-center gap-1.5">
                      <Button
                        size="sm"
                        variant="default"
                        className="h-6 px-2 text-[9px] flex-1"
                        onClick={(e) => {
                          e.stopPropagation()
                          openDeploy(tpl.template_id)
                        }}
                      >
                        <Rocket className="h-3 w-3 mr-1" />
                        一键部署
                      </Button>
                      <Button
                        size="sm"
                        variant="ghost"
                        className="h-6 px-1.5 text-[9px]"
                        onClick={(e) => {
                          e.stopPropagation()
                          openDeploy(tpl.template_id)
                        }}
                      >
                        <Settings2 className="h-3 w-3" />
                      </Button>
                    </div>
                  </CardHeader>
                </Card>
              )
            })}
          </div>
        )}
      </ScrollArea>

      {/* Deployed instances section */}
      {instances.length > 0 && (
        <div className="border-t bg-card">
          <div className="flex items-center gap-2 border-b bg-muted/20 px-3 py-1.5">
            <LayoutGrid className="h-3 w-3 text-muted-foreground" />
            <span className="text-[10px] font-semibold text-muted-foreground">
              已部署实例 ({instances.length})
            </span>
          </div>
          <div className="max-h-48 overflow-y-auto">
            <table className="w-full text-[10px] tabular-nums">
              <thead>
                <tr className="border-b text-muted-foreground sticky top-0 bg-card">
                  <th className="py-1 pl-3 text-left font-medium">名称</th>
                  <th className="py-1 text-left font-medium">模板</th>
                  <th className="py-1 text-left font-medium">状态</th>
                  <th className="py-1 text-left font-medium">标的</th>
                  <th className="py-1 text-right font-medium">日盈亏</th>
                  <th className="py-1 text-right font-medium">总盈亏</th>
                  <th className="py-1 pr-3 text-right font-medium">操作</th>
                </tr>
              </thead>
              <tbody>
                {instances.map((inst) => {
                  const isRunning = inst.status === 'running'
                  const isPaused = inst.status === 'paused'
                  const inFlight = instancePending[inst.instance_id]
                  const pnlCls = (inst.total_pnl ?? 0) > 0 ? 'text-up' : (inst.total_pnl ?? 0) < 0 ? 'text-down' : ''
                  const tpl = templates.find((t) => t.template_id === inst.template_id)
                  return (
                    <tr key={inst.instance_id} className="border-b border-border/30 hover:bg-muted/50">
                      <td className="py-1 pl-3 font-semibold truncate max-w-[120px]">{inst.name}</td>
                      <td className="py-1 text-muted-foreground">{tpl?.name ?? inst.template_id}</td>
                      <td className="py-1">
                        <Badge
                          variant={
                            isRunning ? 'up' : isPaused ? 'secondary' : inst.status === 'error' ? 'destructive' : 'outline'
                          }
                          className={cn(
                            'text-[8px]',
                            isPaused && 'text-amber-500',
                          )}
                        >
                          {inst.status}
                        </Badge>
                      </td>
                      <td className="py-1 text-muted-foreground max-w-[100px] truncate">
                        {inst.symbols.length > 0 ? inst.symbols.join(', ') : '--'}
                      </td>
                      <td className={cn('py-1 text-right font-mono', pnlCls)}>
                        {fmtPnl(inst.daily_pnl)}
                      </td>
                      <td className={cn('py-1 text-right font-mono', pnlCls)}>
                        {fmtPnl(inst.total_pnl)}
                      </td>
                      <td className="py-1 pr-3 text-right">
                        <span className="flex justify-end gap-0.5">
                          {!isRunning && !isPaused && (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-5 px-1.5 text-[8px]"
                              disabled={inFlight !== undefined}
                              onClick={() => handleInstanceControl(inst.instance_id, 'start')}
                            >
                              {inFlight === 'start' ? <Loader2 className="h-2.5 w-2.5 animate-spin" /> : <Play className="h-2.5 w-2.5" />}
                            </Button>
                          )}
                          {isRunning && (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-5 px-1.5 text-[8px]"
                              disabled={inFlight !== undefined}
                              onClick={() => handleInstanceControl(inst.instance_id, 'pause')}
                            >
                              {inFlight === 'pause' ? <Loader2 className="h-2.5 w-2.5 animate-spin" /> : <Pause className="h-2.5 w-2.5" />}
                            </Button>
                          )}
                          {isPaused && (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-5 px-1.5 text-[8px]"
                              disabled={inFlight !== undefined}
                              onClick={() => handleInstanceControl(inst.instance_id, 'resume')}
                            >
                              {inFlight === 'resume' ? <Loader2 className="h-2.5 w-2.5 animate-spin" /> : <Play className="h-2.5 w-2.5" />}
                            </Button>
                          )}
                          {(isRunning || isPaused) && (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-5 px-1.5 text-[8px]"
                              disabled={inFlight !== undefined}
                              onClick={() => handleInstanceControl(inst.instance_id, 'stop')}
                            >
                              {inFlight === 'stop' ? <Loader2 className="h-2.5 w-2.5 animate-spin" /> : <Square className="h-2.5 w-2.5" />}
                            </Button>
                          )}
                        </span>
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Deploy Dialog */}
      <Dialog
        open={deployOpen !== null}
        onClose={() => setDeployOpen(null)}
        title={deployTemplate ? `部署策略: ${deployTemplate.name}` : '部署策略'}
      >
        {deployTemplate && (
          <div className="space-y-4" style={{ maxWidth: 480, minWidth: 360 }}>
            {/* Template info */}
            <div className="rounded-lg bg-muted/30 p-3">
              <div className="flex items-center gap-2">
                <span className="text-xl">{deployTemplate.icon || CATEGORY_ICONS[deployTemplate.category] || '📈'}</span>
                <div>
                  <div className="text-sm font-semibold">{deployTemplate.name}</div>
                  <div className="text-[10px] text-muted-foreground">
                    {CATEGORY_LABELS[deployTemplate.category] ?? deployTemplate.category} · v{deployTemplate.version} · {deployTemplate.timeframe}
                  </div>
                </div>
              </div>
              <p className="mt-1.5 text-[10px] text-muted-foreground">{deployTemplate.description}</p>
              {deployTemplate.backtest && (
                <div className="mt-2">
                  <BacktestChip backtest={deployTemplate.backtest} />
                </div>
              )}
            </div>

            {/* Strategy name */}
            <div>
              <label htmlFor="sm-instance-name" className="text-[10px] font-medium text-muted-foreground">实例名称（可选）</label>
              <Input
                id="sm-instance-name"
                value={nameInput}
                onChange={(e) => setNameInput(e.target.value)}
                placeholder={deployTemplate.name}
                className="mt-0.5 h-7 text-xs"
              />
            </div>

            {/* Symbols */}
            <div>
              <label htmlFor="sm-symbols" className="text-[10px] font-medium text-muted-foreground">交易标的（逗号分隔，可选）</label>
              <Input
                id="sm-symbols"
                value={symbolInput}
                onChange={(e) => setSymbolInput(e.target.value)}
                placeholder="e.g. 600000.SH, 000001.SZ"
                className="mt-0.5 h-7 text-xs font-mono"
              />
            </div>

            {/* Parameters */}
            <div>
              <span className="text-[10px] font-medium text-muted-foreground">
                策略参数 ({deployTemplate.params.length})
              </span>
              <div className="mt-1 space-y-1.5 max-h-60 overflow-y-auto rounded border bg-muted/10 p-2">
                {deployTemplate.params.map((p) => (
                  <div key={p.name} className="flex items-center gap-2">
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <label htmlFor={`sm-param-${p.name}`} className="w-28 shrink-0 text-[10px] text-muted-foreground truncate cursor-help">
                          {p.name}
                        </label>
                      </TooltipTrigger>
                      <TooltipContent side="left">
                        <div className="text-[10px]">
                          <div>{p.description || p.name}</div>
                          <div className="text-muted-foreground">
                            类型: {p.type}
                            {p.min != null && p.max != null && ` · 范围: [${p.min}, ${p.max}]`}
                            {p.recommended_range && p.recommended_range.length >= 2 && ` · 推荐: [${p.recommended_range[0]}, ${p.recommended_range[1]}]`}
                          </div>
                        </div>
                      </TooltipContent>
                    </Tooltip>
                    <Input
                      id={`sm-param-${p.name}`}
                      value={paramValues[p.name] ?? String(p.default ?? '')}
                      onChange={(e) =>
                        setParamValues((prev) => ({ ...prev, [p.name]: e.target.value }))
                      }
                      className="h-6 flex-1 font-mono text-[10px]"
                    />
                    <span className="w-10 text-right text-[9px] text-muted-foreground shrink-0">
                      {p.type}
                    </span>
                  </div>
                ))}
              </div>
            </div>

            {/* Actions */}
            <div className="flex justify-end gap-2 pt-2 border-t">
              <Button
                size="sm"
                variant="ghost"
                className="h-6 text-[10px]"
                onClick={() => setDeployOpen(null)}
              >
                取消
              </Button>
              <Button
                size="sm"
                variant="default"
                className="h-6 text-[10px]"
                disabled={deploying}
                onClick={handleDeploy}
              >
                {deploying ? (
                  <Loader2 className="h-3 w-3 animate-spin mr-1" />
                ) : (
                  <Rocket className="h-3 w-3 mr-1" />
                )}
                确认部署
              </Button>
            </div>
          </div>
        )}
      </Dialog>
    </div>
  )
}
