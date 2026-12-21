import { useCallback, useEffect, useRef, useState, useMemo, type ComponentType } from 'react'
import { Bell, Trash2, TriangleAlert, XCircle, Info } from 'lucide-react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { normalizeTimestamp } from '@/lib/format'
import { Button } from '@/components/ui/button'
import { useAppStore } from '@/stores/app'
import { cn, devNoop } from '@/lib/utils'
import { authHeaders, apiUrl, fetchWithAuth, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'
import { classifyAlertKind } from './alertKinds'

interface BackendAlert {
  id?: number
  level: string
  title: string
  message: string
  timestamp: number
  acknowledged?: boolean
  silenced_until?: number | null
}

type Severity = 'critical' | 'warning' | 'info'

const SEVERITY_INFO: Record<Severity, {
  label: string
  // 4px 左色条 class
  barClass: string
  // 整行淡背景
  bgClass: string
  // 标题文字颜色
  titleClass: string
  icon: ComponentType<{ className?: string }>
}> = {
  critical: {
    label: '严重',
    barClass: 'border-l-destructive',
    bgClass: 'bg-destructive/5',
    titleClass: 'text-destructive',
    icon: XCircle,
  },
  warning: {
    label: '警告',
    barClass: 'border-l-amber-500',
    bgClass: 'bg-amber-500/5',
    titleClass: 'text-amber-500',
    icon: TriangleAlert,
  },
  info: {
    label: '信息',
    barClass: 'border-l-blue-500',
    bgClass: 'bg-blue-500/5',
    titleClass: 'text-blue-500 dark:text-blue-400',
    icon: Info,
  },
}

function toSeverity(level: string): Severity {
  if (level === 'critical' || level === 'CRITICAL' || level === 'error' || level === 'ERROR') return 'critical'
  if (level === 'warning' || level === 'WARNING' || level === 'warn' || level === 'WARN') return 'warning'
  return 'info'
}

interface AlertItem {
  // R5-04：后端告警 id 为自增 number；本地 store 告警 id 为 string（仅后端 id 开放行内操作）
  id?: number | string
  level: string
  title: string
  message: string
  timestamp: number
  source: 'local' | 'backend'
  severity: Severity
  acknowledged?: boolean
  silenced_until?: number | null
}

/** 单条告警行：左 4px 严重度色条 + icon + 标题 + 消息 + 时间 + R5-04 行内操作（确认/静默） */
function AlertRow({
  alert: a,
  now,
  onAck,
  onSilence,
}: {
  alert: AlertItem
  now: number
  onAck?: (id: number) => void
  onSilence?: (id: number) => void
}) {
  const tone = SEVERITY_INFO[a.severity]
  const Icon = tone.icon
  // R11-B-4（2026-09-23）：公司行为等非系统类告警的 kind 角标。未命中注册表 → null，
  // 渲染与改造前逐字相同（只影响展示，不动 ack/silence 行为）。
  const kindMeta = classifyAlertKind(a.title)
  const ts = new Date(normalizeTimestamp(a.timestamp)).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
  const silenced = typeof a.silenced_until === 'number' && a.silenced_until > now
  return (
    <div
      // R39-06：每条告警在 list 容器内对应一个 listitem，AT 朗读为"列表项 X / N"
      role="listitem"
      className={cn(
        'flex items-start gap-3 border-b border-l-4 border-border/50 px-3 py-2',
        tone.barClass,
        tone.bgClass,
        // R5-04：已确认灰显（不删除，保留历史）
        a.acknowledged && 'opacity-50',
      )}
    >
      {/* R39-06：严重度图标是装饰性的，文本已带"严重 / 警告 / 信息"语义 — 屏蔽 AT 重复朗读 */}
      <Icon className={cn('mt-0.5 h-4 w-4 shrink-0', tone.titleClass)} aria-hidden="true" />
      <div className="min-w-0 flex-1">
        <div className="flex items-center gap-2">
          <span className={cn('text-[11px] font-semibold', tone.titleClass)}>{a.title}</span>
          {kindMeta && (
            <span
              data-testid="alert-kind-badge"
              data-kind={kindMeta.kind}
              className={cn('rounded px-1.5 py-0.5 text-[9px] font-bold', kindMeta.className)}
            >
              {kindMeta.label}
            </span>
          )}
          <span className="rounded bg-muted px-1.5 py-0.5 text-[9px] font-bold text-muted-foreground">
            {a.source === 'local' ? '前端' : '服务端'}
          </span>
          {a.acknowledged && (
            <span className="rounded bg-emerald-500/15 px-1.5 py-0.5 text-[9px] font-bold text-emerald-600 dark:text-emerald-400">
              已确认
            </span>
          )}
          {silenced && (
            <span className="rounded bg-slate-500/15 px-1.5 py-0.5 text-[9px] font-bold text-slate-500 dark:text-slate-400">
              已静默
            </span>
          )}
        </div>
        <p className="mt-0.5 text-[11px] text-muted-foreground">{a.message}</p>
      </div>
      {/* R5-04：行内操作仅对服务端告警（有 id）开放；本地告警走 store 自有语义 */}
      {a.source === 'backend' && typeof a.id === 'number' && (
        <div className="flex shrink-0 items-center gap-1">
          {!a.acknowledged && onAck && (
            <button
              type="button"
              onClick={() => onAck(a.id as number)}
              className="rounded px-1.5 py-0.5 text-[10px] text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              确认
            </button>
          )}
          {!silenced && onSilence && (
            <button
              type="button"
              onClick={() => onSilence(a.id as number)}
              className="rounded px-1.5 py-0.5 text-[10px] text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              静默30分
            </button>
          )}
        </div>
      )}
      <span className="shrink-0 font-mono text-[10px] text-muted-foreground">{ts}</span>
    </div>
  )
}

export function AlertsView() {
  const localAlerts = useAppStore((s) => s.alerts)
  const clearAlerts = useAppStore((s) => s.clearAlerts)
  const wsConnected = useAppStore((s) => s.connected)
  const [backendAlerts, setBackendAlerts] = useState<BackendAlert[]>([])
  const [filter, setFilter] = useState<'all' | Severity>('all')
  const [loading, setLoading] = useState(true)
  // 时钟只在 effect 中读取，避免 render 阶段 Date.now() 破坏 React 幂等性。
  const [now, setNow] = useState(0)
  // BUG-AL1 修复：清除服务端告警时 bump version，让 in-flight 的轮询 fetchAlerts 丢弃 stale 数据
  const clearVersionRef = useRef(0)
  const mountedRef = useRef(true)
  // R58：统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: AlertsConfirmDialog } = useConfirm()

  const fetchAlerts = useCallback(async () => {
    const myVersion = clearVersionRef.current
    try {
      const { data, ok } = await fetchWithAuth<{ alerts: BackendAlert[] }>('/api/monitor/alerts?limit=200')
      if (!mountedRef.current || !ok || !data) return
      // BUG-AL1 修复：fetch 期间若发生清除操作，丢弃这批 stale 数据避免覆写空列表
      if (clearVersionRef.current !== myVersion) return
      if (Array.isArray(data.alerts)) {
        setBackendAlerts(data.alerts)
      }
    } catch {
      if (mountedRef.current) toast.error('加载告警失败')
    } finally {
      if (mountedRef.current) setLoading(false)
    }
  }, [])

  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  useEffect(() => {
    const update = () => setNow(Date.now())
    update()
    const timer = window.setInterval(update, 60_000)
    return () => window.clearInterval(timer)
  }, [])

  // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载
  useEffect(() => { void fetchAlerts() }, [fetchAlerts])

  // C4 修复（2026-08-07）：去掉 10s 盲轮询。在线新告警本就走 WS `alert` 推送
  // （websocket.ts → store.pushAlert → 上方 localAlerts 列表）；轮询唯一覆盖的
  // 场景是「断线窗口内错过的服务端历史」，改为精确地在 WS 重连成功后补拉一次。
  const prevConnectedRef = useRef(wsConnected)
  useEffect(() => {
    const was = prevConnectedRef.current
    prevConnectedRef.current = wsConnected
    if (wsConnected && !was) void fetchAlerts()
  }, [wsConnected, fetchAlerts])

  async function handleClearBackend() {
    // R58：P1 DELETE 服务端告警不可恢复，统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认清除服务端告警',
      message: '确认清除服务端全部告警？此操作不可撤销。',
      confirmLabel: '确认清除',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl('/api/monitor/alerts'), { credentials: 'include', method: 'DELETE', headers: await authHeaders(true) })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        let detail = '清除服务端告警失败'
        try { const j = await res.json(); detail = j?.detail || detail } catch { devNoop('AlertsView:jsonParse') }
        toast.error(detail)
        return
      }
      // BUG-AL1 修复：bump version 让 in-flight 的轮询 fetchAlerts 丢弃 stale 数据
      clearVersionRef.current++
      setBackendAlerts([])
    } catch {
      toast.error('网络错误，无法清除服务端告警')
    }
  }

  // P3 修复：清除本地同样走二次确认（与服务端清除的 destructive confirm 对称）
  async function handleClearLocal() {
    const ok = await confirmDialog({
      title: '确认清除本地告警',
      message: '确认清除本地全部告警？',
      confirmLabel: '确认清除',
      variant: 'destructive',
    })
    if (!ok) return
    clearAlerts()
  }

  // R5-04（2026-09-20）：单条确认 —— 灰显不删除，审计留痕 ACK_ALERT
  async function handleAck(alertId: number) {
    try {
      const res = await fetch(apiUrl(`/api/monitor/alerts/${alertId}/ack`), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error('确认告警失败')
        return
      }
      setBackendAlerts((prev) => prev.map((a) => (a.id === alertId ? { ...a, acknowledged: true } : a)))
    } catch {
      toast.error('网络错误，无法确认告警')
    }
  }

  // R5-04（2026-09-20）：单条静默 30 分钟 —— 判火闸同步抑制，审计留痕 SILENCE_ALERT
  async function handleSilence(alertId: number) {
    try {
      const res = await fetch(apiUrl('/api/monitor/alerts/silence'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify({ alert_id: alertId, minutes: 30 }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        let detail = '静默告警失败'
        try { const j = await res.json(); detail = j?.detail || detail } catch { devNoop('AlertsView:jsonParse') }
        toast.error(detail)
        return
      }
      const until = Date.now() + 30 * 60 * 1000
      setBackendAlerts((prev) => prev.map((a) => (a.id === alertId ? { ...a, silenced_until: until } : a)))
      toast.success('已静默 30 分钟')
    } catch {
      toast.error('网络错误，无法静默告警')
    }
  }

  // F-048（P2）：后端告警 timestamp 单位混合（内部 monotonic 毫秒 / 外部 epoch 秒，
  // 见 ws_manager.py:774-780 与 alertmanager.py:48），原始值直接排序会把秒级新告警
  // 排在毫秒级旧告警之后、critical 被掩埋；统一按 normalizeTimestamp 归一化后排序。
  const allAlerts = useMemo(() => [
    ...localAlerts.map((a) => ({ ...a, source: 'local' as const, severity: toSeverity(a.level) })),
    ...backendAlerts.map((a) => ({ ...a, source: 'backend' as const, severity: toSeverity(a.level) })),
  ].sort((a, b) => normalizeTimestamp(b.timestamp) - normalizeTimestamp(a.timestamp)), [localAlerts, backendAlerts])

  const filtered = useMemo(() => filter === 'all'
    ? allAlerts
    : allAlerts.filter((a) => a.severity === filter), [filter, allAlerts])

  // 各严重度计数（顶部 filter pill 显示数字徽标）
  const severityCounts = useMemo(() => {
    const c: Record<Severity, number> = { critical: 0, warning: 0, info: 0 }
    for (const a of allAlerts) c[a.severity]++
    return c
  }, [allAlerts])

  // 分组渲染：filter='all' 时按 critical → warning → info 顺序分组；
  // 选中具体级别时 flat 列表（语义即"只看这一级"）
  const groups = useMemo(() => {
    if (filter !== 'all') return null
    const order: Severity[] = ['critical', 'warning', 'info']
    return order
      .map((sev) => ({ severity: sev, items: filtered.filter((a) => a.severity === sev) }))
      .filter((g) => g.items.length > 0)
  }, [filter, filtered])

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Bell className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">告警 ({filtered.length})</span>
        <div className="flex gap-1 text-[11px]">
          {(['all', 'critical', 'warning', 'info'] as const).map((f) => {
            const count = f === 'all' ? allAlerts.length : severityCounts[f]
            const isCritical = f === 'critical' && count > 0
            return (
              <button
                key={f}
                type="button"
                onClick={() => setFilter(f)}
                aria-pressed={filter === f}
                className={cn(
                  'flex items-center gap-1 rounded px-2 py-0.5 transition-colors',
                  filter === f ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
                  isCritical && filter !== 'critical' && 'animate-pulse text-destructive',
                )}
              >
                {f === 'all' ? '全部' : SEVERITY_INFO[f].label}
                {count > 0 && (
                  <span className={cn(
                    'rounded-full px-1.5 text-[9px] font-mono tabular-nums',
                    f === 'critical' ? 'bg-destructive/20 text-destructive'
                    : f === 'warning' ? 'bg-amber-500/20 text-amber-600 dark:text-amber-400'
                    : f === 'info' ? 'bg-blue-500/20 text-blue-600 dark:text-blue-400'
                    : 'bg-muted text-muted-foreground',
                  )}>
                    {count}
                  </span>
                )}
              </button>
            )
          })}
        </div>
        <div className="ml-auto flex items-center gap-1.5">
          {/* [Phase 3 PR-D] AskAI — 告警处置建议 / 相似归并 */}
                    <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={handleClearLocal}>
            清除本地
          </Button>
          <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={handleClearBackend}>
            <Trash2 className="mr-1 h-3 w-3" />
            清除服务端
          </Button>
        </div>
      </div>
      <ScrollArea className="flex-1">
        {loading ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground" role="status" aria-live="polite">
            加载告警…
          </div>
        ) : filtered.length === 0 ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground" role="status">
            暂无告警
          </div>
        ) : groups ? (
          // R39-06：分组渲染（filter='all'）— 每组用 role=list，组内 AlertRow 为 listitem
          groups.map((g) => (
            <div key={g.severity}>
              <div className="flex items-center gap-2 border-b border-border/50 bg-muted/30 px-3 py-1 text-[10px] font-semibold uppercase tracking-wider">
                {/* 大写英文区分 filter pill（中文）的同名歧义 */}
                <span className={SEVERITY_INFO[g.severity].titleClass}>{g.severity}</span>
                <span className="font-mono tabular-nums text-muted-foreground">({g.items.length})</span>
              </div>
              <div role="list" aria-label={`${g.severity} 级告警，共 ${g.items.length} 条`}>
                {g.items.map((a) => <AlertRow key={`${a.source}-${a.id ?? `${a.timestamp}-${a.title}`}`} alert={a} now={now} onAck={handleAck} onSilence={handleSilence} />)}
              </div>
            </div>
          ))
        ) : (
          // R39-06：flat 渲染（filter ∈ critical/warning/info）— 整个为一个 list
          <div role="list" aria-label={`告警列表，共 ${filtered.length} 条`}>
            {filtered.map((a) => <AlertRow key={`${a.source}-${a.id ?? `${a.timestamp}-${a.title}`}`} alert={a} now={now} onAck={handleAck} onSilence={handleSilence} />)}
          </div>
        )}
      </ScrollArea>
      <AlertsConfirmDialog />
    </div>
  )
}
