import { useMemo, useState, useEffect, type ComponentType } from 'react'
import { Bell, Trash2, TriangleAlert, XCircle, Info, Bot, BellOff, ArrowRight } from 'lucide-react'
import { Popover } from '@/components/ui/popover'
import { Button } from '@/components/ui/button'
import { useAppStore } from '@/stores/app'
import { cn } from '@/lib/utils'
import { normalizeTimestamp } from '@/lib/format'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { requestNotifyPermission } from '@/lib/notify'
import { useConfirm } from '@/hooks/useConfirm'

/**
 * 顶栏通知中心 —— 与 AlertsView 共享同一套严重度分级 + 视觉语言。
 *
 * - bell icon 上 unread badge：5 分钟内的未读数
 * - 当存在 critical 未读时：bell icon 变红 + ``animate-pulse``，badge 同款
 * - 行级 4px 左侧色条 + 三态着色（critical/warning/info），与 AlertsView 一致
 * - 时间用相对显示（"5min 前"），完整时间 hover tooltip
 *
 * [Phase 4 §5.8.4] AI 待办审批专项类型：
 *   - category==='approval' 强提醒：紫色边框 + Bot 角标，行可点击 → 跳 ApprovalsView
 *   - bell 上额外紫色 dot 表示存在 approval 待办
 *   - 桌面通知（Notification API）可选开关，新增 approval alert 时弹出
 */

type Severity = 'critical' | 'warning' | 'info'

const SEVERITY_INFO: Record<Severity, {
  barClass: string
  bgClass: string
  titleClass: string
  icon: ComponentType<{ className?: string }>
}> = {
  critical: { barClass: 'border-l-destructive',  bgClass: 'bg-destructive/5',     titleClass: 'text-destructive',                       icon: XCircle },
  warning:  { barClass: 'border-l-amber-500',    bgClass: 'bg-amber-500/5',       titleClass: 'text-amber-500',                         icon: TriangleAlert },
  info:     { barClass: 'border-l-blue-500',     bgClass: 'bg-blue-500/5',        titleClass: 'text-blue-500 dark:text-blue-400',       icon: Info },
}

// approval 类型独立配色，覆盖 severity（紫色突出"AI 待办审批"）
const APPROVAL_TONE = {
  barClass: 'border-l-violet-500',
  bgClass: 'bg-violet-500/10',
  titleClass: 'text-violet-600 dark:text-violet-400',
  icon: Bot,
}

const DESKTOP_NOTIFY_LS_KEY = 'hx-desktop-notify'

function toSeverity(level: string): Severity {
  if (level === 'critical' || level === 'CRITICAL' || level === 'error' || level === 'ERROR') return 'critical'
  if (level === 'warning' || level === 'WARNING' || level === 'warn' || level === 'WARN') return 'warning'
  return 'info'
}

function fmtRelativeTime(tsMs: number, nowMs: number): string {
  const diff = Math.max(0, Math.floor((nowMs - tsMs) / 1000))
  if (diff < 60) return `${diff}s 前`
  if (diff < 3600) return `${Math.floor(diff / 60)}min 前`
  if (diff < 86400) return `${Math.floor(diff / 3600)}h 前`
  return `${Math.floor(diff / 86400)}d 前`
}

function readDesktopNotifyPref(): boolean {
  try {
    return safeGetLs(DESKTOP_NOTIFY_LS_KEY) === 'true'
  } catch {
    return false
  }
}

interface Props {
  /** 接 Sidebar 的 setView：approval 通知点击后跳到对应 AppView */
  onNavigate?: (view: string) => void
}

export function NotificationCenter({ onNavigate }: Props = {}) {
  const alerts = useAppStore((s) => s.alerts)
  const clearAlerts = useAppStore((s) => s.clearAlerts)

  const recentAlerts = useMemo(() => alerts.slice(0, 20), [alerts])
  const [now, setNow] = useState(Date.now)
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), 60_000)
    return () => clearInterval(id)
  }, [])

  const [popoverOpen, setPopoverOpen] = useState(false)
  const [desktopNotify, setDesktopNotify] = useState<boolean>(() => readDesktopNotifyPref())

  // K2-093: 其他窗口/标签页修改 hx-desktop-notify 时经 storage 事件同步开关状态
  useEffect(() => {
    const onStorage = (e: StorageEvent) => {
      if (e.key === DESKTOP_NOTIFY_LS_KEY) setDesktopNotify(readDesktopNotifyPref())
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [])

  // K2-092: 「清除全部」二次确认 — 文案含 approval 待办条数
  const { confirm, ConfirmDialog } = useConfirm()
  const approvalTotal = useMemo(
    () => alerts.filter((a) => a.category === 'approval').length,
    [alerts],
  )
  const handleClearAll = async () => {
    const ok = await confirm({
      title: '清除全部通知',
      message:
        approvalTotal > 0
          ? `将清除全部 ${alerts.length} 条通知，其中包含 ${approvalTotal} 条 AI 待办审批待办，确认继续？`
          : `将清除全部 ${alerts.length} 条通知，确认继续？`,
      confirmLabel: '确认清除',
      variant: 'destructive',
    })
    if (ok) clearAlerts()
  }

  // 未读 = 最近 5 分钟内的告警
  const { unreadCount, criticalUnread, approvalUnread } = useMemo(() => {
    let unread = 0
    let crit = 0
    let approval = 0
    for (const a of alerts) {
      const tsMs = normalizeTimestamp(a.timestamp)
      // K2-090: 未来时间戳加 60s 容差上界 (容忍轻微时钟漂移), 超过视为无效时间不计未读,
      // 避免远端时钟超前导致未读数虚高
      if (tsMs > 0 && tsMs <= now + 60_000 && now - tsMs < 300_000) {
        unread++
        if (toSeverity(a.level) === 'critical') crit++
        if (a.category === 'approval') approval++
      }
    }
    return { unreadCount: unread, criticalUnread: crit, approvalUnread: approval }
  }, [alerts, now])

  const hasCritical = criticalUnread > 0
  const hasApproval = approvalUnread > 0

  const handleToggleDesktopNotify = async () => {
    if (desktopNotify) {
      try { safeSetLs(DESKTOP_NOTIFY_LS_KEY, 'false') } catch { /* ignore */ }
      setDesktopNotify(false)
      return
    }
    // 打开：通过 lib/notify 走 Tauri 或 Web Notification 的权限申请
    const granted = await requestNotifyPermission().catch(() => false)
    if (granted) {
      try { safeSetLs(DESKTOP_NOTIFY_LS_KEY, 'true') } catch { /* ignore */ }
      setDesktopNotify(true)
    } else {
      // 浏览器中 Web Notification API 不存在时也走这里，保持关闭
      try { safeSetLs(DESKTOP_NOTIFY_LS_KEY, 'false') } catch { /* ignore */ }
      setDesktopNotify(false)
    }
  }

  const handleAlertClick = (alert: { actionView?: string; category?: string }) => {
    if (!alert.actionView || !onNavigate) return
    onNavigate(alert.actionView)
    setPopoverOpen(false)
  }

  // bell 配色：critical 优先于 approval；都没有时灰色
  const bellTone = hasCritical
    ? 'text-destructive hover:bg-destructive/10'
    : hasApproval
      ? 'text-violet-500 hover:bg-violet-500/10 dark:text-violet-400'
      : 'text-muted-foreground hover:bg-muted hover:text-foreground'

  return (
    <>
      <Popover
        align="end"
        open={popoverOpen}
        onOpenChange={setPopoverOpen}
        trigger={
        <button
          aria-label={`通知${unreadCount > 0 ? ` (${unreadCount}条未读${hasCritical ? `，含 ${criticalUnread} 条严重` : ''}${hasApproval ? `，含 ${approvalUnread} 条 AI 待审批` : ''})` : ''}`}
          className={cn(
            'relative flex h-9 w-9 items-center justify-center rounded-md transition-colors',
            bellTone,
          )}
        >
          <Bell className={cn('h-4 w-4', (hasCritical || hasApproval) && 'animate-pulse')} />
          {/* K2-091: 未读数变化经 aria-live=polite 播报, 不整栏 role=status 轰炸读屏 */}
          <span aria-live="polite" className="sr-only">
            {unreadCount > 0 ? `${unreadCount} 条未读通知` : ''}
          </span>
          {unreadCount > 0 && (
            <span
              className={cn(
                'absolute -right-0.5 -top-0.5 flex h-3.5 min-w-3.5 items-center justify-center rounded-full px-1 text-[8px] font-bold',
                hasCritical
                  ? 'bg-destructive text-destructive-foreground animate-pulse'
                  : hasApproval
                    ? 'bg-violet-500 text-white animate-pulse'
                    : 'bg-amber-500 text-white',
              )}
            >
              {unreadCount > 9 ? '9+' : unreadCount}
            </span>
          )}
          {/* approval 但无 critical：左下角额外紫色小圆点提示"AI 待办" */}
          {hasApproval && !hasCritical && (
            <span
              aria-hidden="true"
              className="absolute -bottom-0.5 -left-0.5 h-2 w-2 rounded-full bg-violet-500 ring-2 ring-card"
            />
          )}
        </button>
      }
    >
      <div className="w-80">
        <div className="flex items-center justify-between border-b px-1 pb-2">
          <div className="flex items-center gap-2">
            <span className="text-xs font-semibold">
              通知 ({alerts.length}
              {unreadCount > 0 && <span className="font-mono text-[10px] text-muted-foreground"> · {unreadCount} 未读</span>}
              )
            </span>
          </div>
          <div className="flex items-center gap-1">
            <Button
              size="sm"
              variant="ghost"
              className={cn(
                'h-5 px-1.5 text-[9px]',
                desktopNotify ? 'text-violet-600 dark:text-violet-400' : 'text-muted-foreground',
              )}
              onClick={handleToggleDesktopNotify}
              // K2-010: 开关语义明示 — useAlertNotifier 对 critical / approval 强提醒始终发
              // OS 通知 (安全设计), 本开关仅影响 warning/info 普通告警; 文案不让用户误以为能关掉强提醒
              aria-label={
                desktopNotify
                  ? '关闭桌面通知（critical 与 AI 待办审批等强提醒始终通知，本开关仅影响普通告警）'
                  : '开启桌面通知（critical 与 AI 待办审批等强提醒始终通知，本开关仅影响普通告警）'
              }
              aria-pressed={desktopNotify}
              title={
                desktopNotify
                  ? '桌面通知已开启 — 点击关闭'
                  : '开启桌面通知（强提醒 critical / AI 待办审批 始终通知，本开关仅影响普通告警）'
              }
            >
              {desktopNotify ? <Bell className="mr-1 h-2.5 w-2.5" /> : <BellOff className="mr-1 h-2.5 w-2.5" />}
              桌面通知
              <span className="sr-only">强提醒（critical / AI 待办审批）始终通知</span>
            </Button>
            {alerts.length > 0 && (
              <Button
                size="sm"
                variant="ghost"
                className="h-5 px-1.5 text-[9px] text-muted-foreground"
                onClick={() => void handleClearAll()}
              >
                <Trash2 className="mr-1 h-2.5 w-2.5" />
                清除全部
              </Button>
            )}
          </div>
        </div>
        {recentAlerts.length === 0 ? (
          <div className="py-6 text-center text-[11px] text-muted-foreground">暂无通知</div>
        ) : (
          <div className="max-h-72 space-y-1 overflow-y-auto py-1">
            {recentAlerts.map((a, idx) => {
              const isApproval = a.category === 'approval'
              const severity = toSeverity(a.level)
              const tone = isApproval ? APPROVAL_TONE : SEVERITY_INFO[severity]
              const Icon = tone.icon
              const tsMs = normalizeTimestamp(a.timestamp)
              // 兜底 tsMs 合法性: normalizeTimestamp 对非法输入返回 0, new Date(0) 会显示 1970 误导用户;
              // 非法时显示 "—" 而非 "Invalid Date" / 1970 (不在 render 调 Date.now() 以遵守 purity)。
              const tsValid = Number.isFinite(tsMs) && tsMs > 0
              const tsAbs = tsValid
                ? new Date(tsMs).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
                : '—'
              const clickable = Boolean(a.actionView && onNavigate)
              return (
                <div
                  key={a.id ?? `${a.timestamp}-${a.title}-${a.level}-${idx}`}
                  role={clickable ? 'button' : undefined}
                  tabIndex={clickable ? 0 : undefined}
                  onClick={clickable ? () => handleAlertClick(a) : undefined}
                  onKeyDown={clickable ? (e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault()
                      handleAlertClick(a)
                    }
                  } : undefined}
                  className={cn(
                    'flex items-start gap-2 rounded border-l-4 px-2 py-1.5',
                    tone.barClass,
                    tone.bgClass,
                    clickable && 'cursor-pointer hover:bg-opacity-100 focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring',
                  )}
                  title={tsAbs}
                >
                  <Icon className={cn('mt-0.5 h-3 w-3 shrink-0', tone.titleClass)} />
                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-1">
                      <span className={cn('truncate text-[10px] font-semibold', tone.titleClass)}>
                        {a.title}
                      </span>
                      {isApproval && (
                        <span className="rounded bg-violet-500/15 px-1 text-[8px] font-medium text-violet-600 dark:text-violet-400">
                          AI 待办
                        </span>
                      )}
                    </div>
                    <p className="text-[9px] text-muted-foreground">{a.message}</p>
                    <span className="font-mono text-[8px] text-muted-foreground">
                      {tsMs > 0 ? fmtRelativeTime(tsMs, now) : '—'}
                    </span>
                  </div>
                  {clickable && (
                    <ArrowRight className={cn('mt-0.5 h-3 w-3 shrink-0 opacity-60', tone.titleClass)} />
                  )}
                </div>
              )
            })}
          </div>
        )}
      </div>
      </Popover>
      {/* K2-092: 清除全部二次确认对话框 (useConfirm portal) — 必须放 Popover 外:
        Popover 对内容外 mousedown 会关闭自身并卸载内容子树, 放内容里会导致确认按钮
        click 前对话框就被卸载、confirm promise 永不 resolve. 且 useConfirm 返回的
        ConfirmDialog 是每次 render 新建的内联组件, 必须函数调用内联渲染 (避免组件
        identity 变化触发对话框整树重挂载、点击期间 DOM 节点被替换) */}
      {ConfirmDialog()}
    </>
  )
}
