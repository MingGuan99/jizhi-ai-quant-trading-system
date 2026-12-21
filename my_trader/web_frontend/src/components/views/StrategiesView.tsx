import { useMemo, useState } from 'react'
import { Play, Square, Pause, Loader2, ChevronDown, ChevronRight, FileText, Search, PlayCircle, BarChart3 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Select } from '@/components/ui/select'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { StatusBadge } from '@/components/common/StatusBadge'
import { useAppStore } from '@/stores/app'
import { fmtPnl, fmtPct } from '@/lib/format'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { cn, devNoop } from '@/lib/utils'
import { StrategyLogViewer } from '@/components/layouts/StrategyLogViewer'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import { useResizableColumns } from '@/lib/useResizableColumns'
import { ColumnResizer, ColumnPickerButton } from '@/lib/resizable-columns'
import { useRowDensity } from '@/contexts/row-density.hooks'
import { useConfirm } from '@/hooks/useConfirm'
import { useDebounce } from '@/hooks/useDebounce'

// 展开 / 名称 / 状态 / 持仓 / 订单 / 总盈亏 / 胜率 / 夏普 / 操作
const STRATEGIES_COL_WIDTHS_KEY = 'hx-strategies-col-widths-v1'
const DEFAULT_STRATEGIES_COL_WIDTHS: readonly number[] = [20, 200, 90, 70, 70, 90, 80, 80, 200]
const STRATEGIES_COL_LABELS: readonly string[] = ['', '名称', '状态', '持仓', '订单', '总盈亏', '胜率', '夏普', '操作']
const STRATEGIES_COL_LOCKED = new Set<number>([0, 1, 8])

function MiniPnlSparkline({ pnl, width = 40, height = 14 }: { pnl: number; width?: number; height?: number }) {
  const fontZoom = useFontZoom()
  const scaledW = Math.round(width * fontZoom)
  const scaledH = Math.round(height * fontZoom)
  const segments = 8
  const pts: string[] = []
  const absPnl = Math.abs(pnl)
  for (let i = 0; i < segments; i++) {
    const x = (i / (segments - 1)) * scaledW
    const direction = pnl >= 0 ? 1 : -1
    const progress = i / (segments - 1)
    const y = scaledH / 2 - direction * (absPnl * 0.0001 + 1) * progress * scaledH * 0.3
    pts.push(`${x.toFixed(1)},${y.toFixed(1)}`)
  }
  // A 股约定红涨绿跌，与 index.css --up:#e24c4b / --down:#10b97a 一致
  const color = pnl >= 0 ? '#e24c4b' : '#10b97a'
  return (
    <>
      <svg width={scaledW} height={scaledH} className="inline-block" role="img" aria-label="示意曲线（非真实历史）">
        <title>示意曲线（非真实历史）</title>
        <polyline fill="none" stroke={color} strokeWidth={fontZoom} points={pts.join(' ')} />
      </svg>
      <span className="ml-0.5 align-middle text-[9px] text-muted-foreground">示意</span>
    </>
  )
}

async function postStrategyAction(strategyId: string, action: 'start' | 'stop' | 'pause' | 'resume'): Promise<void> {
  const res = await fetch(apiUrl(`/api/strategies/${encodeURIComponent(strategyId)}/${action}`), {
    credentials: 'include',
    method: 'POST',
    headers: await authHeaders(true),
  })
  if (await handleAuthError(res)) throw new Error('认证已过期，请重新登录')
  if (!res.ok) {
    let detail = ''
    try {
      const j = await res.json()
      detail = j?.detail ?? j?.error ?? ''
    } catch { devNoop('StrategiesView:jsonParse') }
    throw new Error(`HTTP ${res.status}: ${detail || res.statusText}`)
  }
}

export function StrategiesView() {
  // R58:统一用项目标准 useConfirm 替代 window.confirm,中等风险操作需确认
  const { confirm: confirmDialog, ConfirmDialog: StrategiesConfirmDialog } = useConfirm()
  const strategies = useAppStore((s) => s.strategies)
  // J-034：viewer 前端禁用启停/调参按钮, 避免误导性 403 (后端 require_admin 兜底不变)
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [pending, setPending] = useState<Record<string, 'start' | 'stop' | 'pause' | 'resume' | undefined>>({})
  const [expanded, setExpanded] = useState<Set<string>>(new Set())
  const [logViewing, setLogViewing] = useState<string | null>(null)
  const [editingParams, setEditingParams] = useState<string | null>(null)
  const [paramDraft, setParamDraft] = useState<Record<string, string>>({})
  const [savingParams, setSavingParams] = useState(false)
  const [query, setQuery] = useState('')
  const debouncedQuery = useDebounce(query, 300)
  const [statusFilter, setStatusFilter] = useState<string>('all')

  const { gridTemplate: gridCols, startResize, hidden, toggleHidden, showAll } = useResizableColumns(
    STRATEGIES_COL_WIDTHS_KEY,
    DEFAULT_STRATEGIES_COL_WIDTHS,
  )
  const { rowPaddingClass, headerPaddingClass } = useRowDensity()

  const sorted = useMemo(
    () => [...strategies].sort((a, b) => a.strategy_name.localeCompare(b.strategy_name)),
    [strategies],
  )

  const filtered = useMemo(() => {
    let result = sorted
    if (statusFilter !== 'all') {
      result = result.filter((s) => s.status === statusFilter)
    }
    const q = debouncedQuery.trim().toLowerCase()
    if (q) {
      result = result.filter(
        (s) =>
          s.strategy_id.toLowerCase().includes(q) ||
          s.strategy_name.toLowerCase().includes(q),
      )
    }
    return result
  }, [sorted, statusFilter, debouncedQuery])

  async function handleAction(id: string, action: 'start' | 'stop' | 'pause' | 'resume') {
    // P1 中等风险:停止策略后可能错过行情、订单/持仓需要后续手动处理
    if (action === 'stop') {
      const ok = await confirmDialog({
        title: '确认停止策略',
        message: `确认停止策略「${id}」？停止后可能错过当前行情窗口,持仓与未成交订单需手动处理。`,
        confirmLabel: '停止',
        variant: 'destructive',
      })
      if (!ok) return
    }
    setPending((p) => ({ ...p, [id]: action }))
    try {
      await postStrategyAction(id, action)
      const actionLabel = action === 'start' ? '启动' : action === 'pause' ? '暂停' : action === 'resume' ? '恢复' : '停止'
      toast.success(`已发送${actionLabel}命令: ${id}`)
    } catch (e) {
      toast.error(`${action === 'start' ? '启动' : action === 'pause' ? '暂停' : action === 'resume' ? '恢复' : '停止'}失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setPending((p) => {
        const next = { ...p }
        delete next[id]
        return next
      })
    }
  }

  function toggleExpand(id: string) {
    setExpanded((prev) => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <span className="text-xs font-semibold">策略 ({filtered.length}/{strategies.length})</span>
        <Select
          value={statusFilter}
          onChange={(e) => setStatusFilter(e.target.value)}
          options={[
            { value: 'all', label: '全部状态' },
            { value: 'RUNNING', label: '运行中' },
            { value: 'PAUSED', label: '已暂停' },
            { value: 'STOPPED', label: '已停止' },
            { value: 'ERROR', label: '错误' },
          ]}
          className="w-24"
        />
        <div className="relative ml-auto">
          <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="搜索策略名称/ID"
            className="h-7 w-48 pl-7 text-xs"
          />
        </div>
        {/* [Phase 3 PR-D] AskAI — 策略诊断 / 调参建议 */}
                <ColumnPickerButton
          labels={STRATEGIES_COL_LABELS}
          hidden={hidden}
          onToggle={toggleHidden}
          onShowAll={showAll}
          lockedIndices={STRATEGIES_COL_LOCKED}
        />
      </div>
      <div
        className={cn('grid gap-2 border-b bg-muted px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: gridCols }}
      >
        <span />
        <span className="relative">名称<ColumnResizer onMouseDown={startResize(1)} label="名称" /></span>
        <span className="relative">状态<ColumnResizer onMouseDown={startResize(2)} label="状态" /></span>
        <span className="relative text-right">持仓<ColumnResizer onMouseDown={startResize(3)} label="持仓" /></span>
        <span className="relative text-right">订单<ColumnResizer onMouseDown={startResize(4)} label="订单" /></span>
        <span className="relative text-right">总盈亏<ColumnResizer onMouseDown={startResize(5)} label="总盈亏" /></span>
        <span className="relative text-right">胜率<ColumnResizer onMouseDown={startResize(6)} label="胜率" /></span>
        <span className="relative text-right">夏普<ColumnResizer onMouseDown={startResize(7)} label="夏普" /></span>
        <span className="text-right">操作</span>
      </div>
      <ScrollArea className="flex-1">
        {filtered.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
            {strategies.length === 0 ? '暂无策略；启动 Engine 并注册后会出现' : '无匹配结果'}
          </div>
        ) : (
          filtered.map((s) => {
            const isRunning = s.status === 'RUNNING'
            const isPaused = s.status === 'PAUSED'
            const inFlight = pending[s.strategy_id]
            const pnlCls = (s.total_pnl ?? 0) > 0 ? 'text-up' : (s.total_pnl ?? 0) < 0 ? 'text-down' : ''
            const isExpanded = expanded.has(s.strategy_id)
            return (
              <div key={s.strategy_id} className="border-b border-border/50">
                <div
                  className={cn('grid items-center gap-2 px-3 tabular-nums hover:bg-muted/50', rowPaddingClass)}
                  style={{ gridTemplateColumns: gridCols }}
                >
                  <button
                    onClick={() => toggleExpand(s.strategy_id)}
                    aria-expanded={isExpanded}
                    aria-label={isExpanded ? '折叠策略详情' : '展开策略详情'}
                    className="flex h-5 w-5 items-center justify-center text-muted-foreground hover:text-foreground"
                  >
                    {isExpanded ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />}
                  </button>
                  <span className="text-[11px]">
                    <span className="font-semibold">{s.strategy_name}</span>
                    <span className="ml-1 font-mono text-[10px] text-muted-foreground">{s.strategy_id}</span>
                  </span>
                  <StatusBadge status={s.status} label={s.status} />
                  <span className="text-right font-mono text-[11px]">{s.position_count}</span>
                  <span className="text-right font-mono text-[11px]">{s.order_count}</span>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <span className={cn('text-right font-mono text-[11px]', pnlCls)}>
                        {fmtPnl(s.total_pnl ?? 0)}
                        <MiniPnlSparkline pnl={s.total_pnl ?? 0} />
                      </span>
                    </TooltipTrigger>
                    <TooltipContent side="top">
                      <div className="text-[10px]">
                        <div>总盈亏: {fmtPnl(s.total_pnl ?? 0)}</div>
                        <div>最大回撤: {fmtPct((s.max_drawdown ?? 0) * 100)}</div>
                        <div>盈亏比: {Number.isFinite(s.sharpe_ratio) ? (s.sharpe_ratio as number).toFixed(2) : '--'}</div>
                      </div>
                    </TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <span className="text-right font-mono text-[11px]">{fmtPct((s.win_rate ?? 0) * 100)}</span>
                    </TooltipTrigger>
                    <TooltipContent side="top">
                      <div className="text-[10px]">胜率: {fmtPct((s.win_rate ?? 0) * 100)}</div>
                    </TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <span className="text-right font-mono text-[11px]">
                        {Number.isFinite(s.sharpe_ratio) ? (s.sharpe_ratio as number).toFixed(2) : '--'}
                      </span>
                    </TooltipTrigger>
                    <TooltipContent side="top">
                      <div className="text-[10px]">夏普比率衡量风险调整后收益，{'>'}1 为优秀</div>
                    </TooltipContent>
                  </Tooltip>
                  <span className="flex justify-end gap-1">
                    {!isRunning && !isPaused && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 px-2 text-[10px]"
                        disabled={!isAdmin || inFlight !== undefined}
                        onClick={() => handleAction(s.strategy_id, 'start')}
                      >
                        {inFlight === 'start'
                          ? <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                          : <Play className="mr-1 h-3 w-3" />}
                        启动
                      </Button>
                    )}
                    {isRunning && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 px-2 text-[10px]"
                        disabled={!isAdmin || inFlight !== undefined}
                        onClick={() => handleAction(s.strategy_id, 'pause')}
                      >
                        {inFlight === 'pause'
                          ? <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                          : <Pause className="mr-1 h-3 w-3" />}
                        暂停
                      </Button>
                    )}
                    {isPaused && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 px-2 text-[10px]"
                        disabled={!isAdmin || inFlight !== undefined}
                        onClick={() => handleAction(s.strategy_id, 'resume')}
                      >
                        {inFlight === 'resume'
                          ? <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                          : <PlayCircle className="mr-1 h-3 w-3" />}
                        恢复
                      </Button>
                    )}
                    {(isRunning || isPaused) && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 px-2 text-[10px]"
                        disabled={!isAdmin || inFlight !== undefined}
                        onClick={() => handleAction(s.strategy_id, 'stop')}
                      >
                        {inFlight === 'stop'
                          ? <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                          : <Square className="mr-1 h-3 w-3" />}
                        停止
                      </Button>
                    )}
                  </span>
                </div>
                {isExpanded && (
                  <div className="bg-muted/30 px-8 py-2 text-[11px]">
                    <div className="grid grid-cols-2 gap-x-6 gap-y-1">
                      <div>
                        <span className="text-muted-foreground">最大回撤：</span>
                        <span className="font-mono">{fmtPct((s.max_drawdown ?? 0) * 100)}</span>
                      </div>
                      <div>
                        <span className="text-muted-foreground">今日交易：</span>
                        <span className="font-mono">{s.trades_today}</span>
                      </div>
                      <div>
                        <span className="text-muted-foreground">胜率：</span>
                        <span className="font-mono">{fmtPct((s.win_rate ?? 0) * 100)}</span>
                      </div>
                      <div>
                        <span className="text-muted-foreground">夏普比率：</span>
                        <span className="font-mono">{Number.isFinite(s.sharpe_ratio) ? (s.sharpe_ratio as number).toFixed(2) : '--'}</span>
                      </div>
                    </div>
                    {s.parameters && Object.keys(s.parameters).length > 0 && (
                      <div className="mt-2 border-t border-border/30 pt-2">
                        <div className="flex items-center gap-2">
                          <span className="text-muted-foreground">参数：</span>
                          {editingParams === s.strategy_id ? (
                            <div className="flex-1 space-y-1">
                              {Object.entries(s.parameters).map(([k, v]) => (
                                <div key={k} className="flex items-center gap-1">
                                  <span className="w-20 text-[10px] text-muted-foreground">{k}</span>
                                  <Input
                                    value={paramDraft[k] ?? JSON.stringify(v)}
                                    onChange={(e) =>
                                      setParamDraft((d) => ({ ...d, [k]: e.target.value }))
                                    }
                                    className="h-5 flex-1 font-mono text-[10px]"
                                  />
                                </div>
                              ))}
                              <div className="flex gap-1 pt-1">
                                <Button
                                  size="sm"
                                  variant="default"
                                  className="h-5 px-2 text-[9px]"
                                  disabled={!isAdmin || savingParams}
                                  onClick={async () => {
                                    setSavingParams(true)
                                    try {
                                      const newParams: Record<string, unknown> = {}
                                      for (const [k, v] of Object.entries(s.parameters || {})) {
                                        const raw = paramDraft[k] ?? JSON.stringify(v)
                                        try {
                                          const parsed = JSON.parse(raw)
                                          // BUG-S1 修复：typeof 对 array/object 都返回 "object"，用 Array.isArray 区分；
                                          // null 原值无法推断期望类型故跳过（后端 schema 兜底）
                                          if (v !== null && v !== undefined) {
                                            const vIsArr = Array.isArray(v)
                                            const pIsArr = Array.isArray(parsed)
                                            if (typeof parsed !== typeof v || vIsArr !== pIsArr) {
                                              toast.error(`参数 ${k} 类型不匹配：期望 ${vIsArr ? 'array' : typeof v}，得到 ${pIsArr ? 'array' : typeof parsed}`)
                                              return
                                            }
                                          }
                                          newParams[k] = parsed
                                        } catch {
                                          toast.error(`参数 ${k} 格式错误：${raw}`)
                                          return
                                        }
                                      }
                                      const res = await fetch(
                                        apiUrl(`/api/strategies/${encodeURIComponent(s.strategy_id)}/parameters`),
                                        {
                                          method: 'PUT',
                                          headers: await authHeaders(true),
                                          body: JSON.stringify(newParams),
                                        },
                                      )
                                      if (await handleAuthError(res)) throw new Error('认证已过期，请重新登录')
                                      if (!res.ok) {
                                        let detail = ''
                                        try {
                                          const j = await res.json()
                                          detail = j?.detail ?? j?.error ?? ''
                                        } catch { devNoop('StrategiesView:jsonParse2') }
                                        throw new Error(`HTTP ${res.status}: ${detail || res.statusText}`)
                                      }
                                      toast.success('参数已更新')
                                      setEditingParams(null)
                                      setParamDraft({})
                                    } catch (e) {
                                      toast.error(`更新失败: ${e instanceof Error ? e.message : String(e)}`)
                                    } finally {
                                      setSavingParams(false)
                                    }
                                  }}
                                >
                                  保存
                                </Button>
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  className="h-5 px-2 text-[9px]"
                                  onClick={() => { setEditingParams(null); setParamDraft({}) }}
                                >
                                  取消
                                </Button>
                              </div>
                            </div>
                          ) : (
                            <>
                              <span className="font-mono text-[10px]">
                                {Object.entries(s.parameters)
                                  .map(([k, v]) => `${k}=${JSON.stringify(v)}`)
                                  .join(', ')}
                              </span>
                              <Button
                                size="sm"
                                variant="ghost"
                                className="h-4 px-1 text-[8px]"
                                onClick={() => {
                                  setEditingParams(s.strategy_id)
                                  const draft: Record<string, string> = {}
                                  for (const [k, v] of Object.entries(s.parameters || {})) {
                                    draft[k] = JSON.stringify(v)
                                  }
                                  setParamDraft(draft)
                                }}
                              >
                                编辑
                              </Button>
                            </>
                          )}
                        </div>
                      </div>
                    )}
                    <div className="mt-2 border-t border-border/30 pt-2">
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-5 px-2 text-[9px]"
                        onClick={() => setLogViewing(logViewing === s.strategy_id ? null : s.strategy_id)}
                      >
                        <FileText className="mr-1 h-3 w-3" />
                        {logViewing === s.strategy_id ? '隐藏日志' : '查看日志'}
                      </Button>
                    </div>
                    {logViewing === s.strategy_id && (
                      <div className="mt-2">
                        <StrategyLogViewer strategyId={s.strategy_id} strategyName={s.strategy_name} />
                      </div>
                    )}
                  </div>
                )}
              </div>
            )
          })
        )}
      </ScrollArea>
      <div className="border-t bg-card px-3 py-2">
        <div className="mb-1.5 flex items-center gap-2">
          <BarChart3 className="h-3.5 w-3.5 text-muted-foreground" />
          <span className="text-xs font-semibold">绩效比较</span>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-[10px] tabular-nums">
            <thead>
              <tr className="border-b text-muted-foreground">
                <th className="py-1 text-left font-medium">策略</th>
                <th className="py-1 text-right font-medium">总盈亏</th>
                <th className="py-1 text-right font-medium">胜率</th>
                <th className="py-1 text-right font-medium">夏普比率</th>
                <th className="py-1 text-right font-medium">最大回撤</th>
                <th className="py-1 text-right font-medium">持仓数</th>
                <th className="py-1 text-right font-medium">订单数</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((s) => {
                const pnlCls = (s.total_pnl ?? 0) > 0 ? 'text-up' : (s.total_pnl ?? 0) < 0 ? 'text-down' : ''
                return (
                  <tr key={s.strategy_id} className="border-b border-border/30 hover:bg-muted/50">
                    <td className="py-1 font-semibold">{s.strategy_name}</td>
                    <td className={cn('py-1 text-right font-mono', pnlCls)}>{fmtPnl(s.total_pnl ?? 0)}</td>
                    <td className="py-1 text-right font-mono">{fmtPct((s.win_rate ?? 0) * 100)}</td>
                    <td className="py-1 text-right font-mono">{Number.isFinite(s.sharpe_ratio) ? (s.sharpe_ratio as number).toFixed(2) : '--'}</td>
                    <td className="py-1 text-right font-mono">{fmtPct((s.max_drawdown ?? 0) * 100)}</td>
                    <td className="py-1 text-right font-mono">{s.position_count}</td>
                    <td className="py-1 text-right font-mono">{s.order_count}</td>
                  </tr>
                )
              })}
        </tbody>
      </table>
        </div>
      </div>
      <StrategiesConfirmDialog />
    </div>
  )
}
