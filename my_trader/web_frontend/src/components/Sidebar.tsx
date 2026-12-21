import { useState, useEffect, useRef, useCallback, useMemo } from 'react'
import {
  LayoutGrid, Wallet, ListChecks, Bot, OctagonX,
  Sun, Moon, Settings, Wifi, WifiOff, Receipt,
  FlaskConical, Award, ShieldAlert, Boxes,
  Store, Newspaper, Radio, BarChart3,
  Layers,
  Network,
  ClipboardList,
  Eye, Split, GitBranch, Ticket,
  Database, Bell, ScrollText, Scale, Activity, Gauge,
} from 'lucide-react'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { useAppStore } from '@/stores/app'
import { useTheme } from '@/hooks/useTheme'
import { cn, devNoop } from '@/lib/utils'
import { authHeaders, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { OPEN_SETTINGS_EVENT } from '@/lib/uiEvents'
import { useConfirm } from '@/hooks/useConfirm'
import { wsManager } from '@/stores/websocket'
import { UserProfileDropdown } from '@/components/layouts/UserProfileDropdown'
import { NotificationCenter } from '@/components/layouts/NotificationCenter'
import { ensureDshRunning, openDshConsole } from '@/lib/dshConsole'
import { AccountSwitcher } from '@/components/common/AccountSwitcher'
import { isAppView, type AppView } from '@/components/Sidebar.routes'
import {
  researchEntryVisible,
  useResearchAvailability,
} from '@/hooks/useResearchAvailability'

// 类型 / APP_VIEWS / isAppView 已迁至 ``Sidebar.routes.ts``，
// 为保持既有 ``import { type AppView } from '@/components/Sidebar'`` 兼容，
// 此处仅做 type-only 重新导出（不触发 react-refresh/only-export-components）。
export type { AppView } from '@/components/Sidebar.routes'

interface Props {
  active: AppView
  onSelect: (v: AppView) => void
  onFontZoomChange?: (v: number) => void
}

interface SidebarItem {
  id: AppView
  icon: React.ComponentType<{ className?: string }>
  label: string
}

// 「专业终端为主」范式：sidebar 只保留管理类 / 全屏单任务的 view。
// 行情联动型（compare/timeSales/dom/tca/scanner/heatmap/attribution）已迁入 workspace 作为 dockview 面板。
// 5 组：1) 概览  2) 交易执行  3) 策略与回测  4) 风险与系统  5) 🤖 AI 助手
// [Phase 3 PR-G 视觉精调] AI 三入口独立分组, 与现有四组并列, 体现 AI 原生平台地位.
const ITEM_GROUPS: SidebarItem[][] = [
  // 概览
  [
    { id: 'dashboard', icon: LayoutGrid, label: '仪表盘' },
    // 2026-12-09 用户裁决：市场概览独立成页（首页只保留账户与权益曲线）
    { id: 'marketOverview', icon: BarChart3, label: '市场概览' },
    { id: 'decisionDaily', icon: ScrollText, label: '决策日报' },
    { id: 'policyNews', icon: Radio, label: '盘中政策快讯' },
    { id: 'news', icon: Newspaper, label: '财经资讯' },
    { id: 'workspace', icon: Boxes, label: '交易终端 / 工作区' },
  ],
  // 交易执行
  [
    { id: 'positions', icon: Wallet, label: '持仓' },
    { id: 'orders', icon: ListChecks, label: '委托' },
    { id: 'trades', icon: Receipt, label: '成交' },
    // R11 ⚖B-5/B-8=b (2026-09-24 裁决): 条件单 / 打新恢复精简 UI（低频高危，止损与打新是散户刚需）。
    { id: 'conditional', icon: GitBranch, label: '条件单' },
    { id: 'ipo', icon: Ticket, label: '新股申购' },
    // [AI原生平台 2026-05-16] 算法订单 / 篮子下单 / 逆回购 / 盘后 维持 AI-only; 走 OrderEntry 或 AI 工具.
  ],
  // 策略与回测
  [
    { id: 'strategies', icon: Bot, label: '策略' },
    { id: 'marketplace', icon: Store, label: '策略市场' },
    { id: 'pools', icon: Layers, label: '股票池' },
    // R12 P-4（2026-09-24 裁决执行单元 E5）：题材库入口（后端 /api/intel/themes 既有公开端点）。
    { id: 'preopenBrief', icon: Newspaper, label: '盘前简报' },
    { id: 'themes', icon: Network, label: '题材库' },
    { id: 'marketState', icon: Gauge, label: '市场自适应' },
    // R12-e O-1 裁决 B（2026-09-24 执行单元 E8）：st 假设台账（读=登录 / 写=admin）。
    { id: 'sthypo', icon: ClipboardList, label: 'st 假设台账' },
    { id: 'backtest', icon: FlaskConical, label: '回测' },
    { id: 'performance', icon: Award, label: '业绩' },
    // [2026-05-16] journal 入口已迁至顶部 "交易" 菜单二级 (AppView / 路由保留)
    { id: 'factorResearch', icon: FlaskConical, label: '因子研究' },
  ],
  // 风险与系统
  // [2026-05-16] dataQuality / diagnostics 顶级 UI 仍走顶栏二级菜单;
  // [P0-2 审计修复 2026-08-05] alerts / audit / compliance 恢复侧边栏入口
  //   (对应视图 App.tsx 早已路由: AlertsView / AuditLogView / ComplianceView),
  //   消除 07-19 审计「5 个系统视图从 Sidebar 撤掉」遗留项.
  [
    { id: 'risk', icon: ShieldAlert, label: '风险' },
    { id: 'alerts', icon: Bell, label: '告警' },
    { id: 'intelOps', icon: Activity, label: '投研平台运维' },
    { id: 'intelCollection', icon: Database, label: '信息采集' },
    { id: 'audit', icon: ScrollText, label: '审计日志' },
    { id: 'compliance', icon: Scale, label: '合规报告' },
  ],
  // 🤖 AI 助手 — 独立分组, 蓝色 accent (CSS 见 sidebar group renderer)
  // DSH 迁移 (2026-08-17): 对话/Agent 控制台/溯源/RLHF/KG/多模态入口随自研
  // AI 层删除 (AI 对话控制台移交 dsh); 保留审批与 ml 域 (影子/AB/反事实).
  [
    // [Phase 1 S1.6] AI 工具审批工作流
    { id: 'approvals', icon: Bot, label: 'AI 审批' },
    // [Phase 4 闭环 & 持续学习] S4.1-S4.3 — 3 sprint 运营面板
    { id: 'shadow', icon: Eye, label: '影子模型日报' },
    { id: 'abLive', icon: Split, label: 'A/B 灰度发单' },
    { id: 'counterfactual', icon: GitBranch, label: '反事实模拟' },
    // [Phase 2 S2.1-S2.3 L1 集成, 2026-05-24] Lakehouse 浏览
    { id: 'lakehouse', icon: Database, label: '数据底座 / Lakehouse' },
    // [P1-7 审计修复 2026-08-05] factorResearch 交叉入口: 主入口在"策略与回测"组,
    // AI 组提供第二入口 (因子研究与 AI 决策链路强相关), 路由同一 FactorResearchView.
    { id: 'factorResearch', icon: FlaskConical, label: '因子研究 (AI 交叉入口)' },
  ],
]

// 用 AI 组的索引来给 Sidebar renderer 加视觉差异化 (蓝色 accent 边).
const AI_GROUP_INDEX = ITEM_GROUPS.length - 1

export function Sidebar({ active, onSelect, onFontZoomChange: _onFontZoomChange }: Props) {
  const connected = useAppStore((s) => s.connected)
  const { theme, toggle: toggleTheme } = useTheme()
  const [emergencyLoading, setEmergencyLoading] = useState(false)
  const [dshLoading, setDshLoading] = useState(false)
  const [wsLatency, setWsLatency] = useState(0)
  const { confirm, ConfirmDialog } = useConfirm()
  const navRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    const id = setInterval(() => {
      setWsLatency(wsManager.latencyMs)
    }, 2000)
    return () => clearInterval(id)
  }, [])

  // R11-A-5：研究面入口按可用性收口 —— 发行形态（qlib / 因子数据不随包）撤下
  // 「因子研究」两个入口（策略组主入口 + AI 组交叉入口），不留「可点而永不成立」。
  // `?? []` 是渲染期防御：后端若返回非数组（异常载荷）也不让导航整体炸掉。
  const researchAvailability = useResearchAvailability()
  const navGroups = useMemo(
    () =>
      (ITEM_GROUPS ?? []).map((group) =>
        (group ?? []).filter(
          (it) => researchEntryVisible(researchAvailability) || it.id !== 'factorResearch',
        ),
      ),
    [researchAvailability],
  )

  const allItems = useMemo(() => (navGroups ?? []).flat(), [navGroups])
  const activeIndex = allItems.findIndex((it) => it.id === active)

  const handleNavKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault()
        const direction = e.key === 'ArrowDown' ? 1 : -1
        const nextIndex = (activeIndex + direction + allItems.length) % allItems.length
        const nextId = allItems[nextIndex].id
        onSelect(nextId)
        navRef.current?.querySelector<HTMLButtonElement>(`[data-id="${nextId}"]`)?.focus()
      }
    },
    [activeIndex, allItems, onSelect],
  )

  async function handleEmergencyStop() {
    const ok = await confirm({ title: '紧急停止', message: '确认紧急停止？将撤销所有未决订单并停止所有策略。', confirmLabel: '紧急停止', variant: 'destructive' })
    if (!ok) return
    setEmergencyLoading(true)
    try {
      const { apiUrl } = await import('@/lib/auth')
      const res = await fetch(apiUrl('/api/commands/emergency_stop'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        let detail = '操作失败'
        try { const j = await res.json(); detail = j?.detail || detail } catch { devNoop('Sidebar:jsonParse') }
        // 新发现2修复：与 auth.ts triggerEmergencyStop 对齐 403/503 友好提示
        // （B7-002/B7-003 只修了 auth.ts，Sidebar 同名实现漏同步）
        if (res.status === 403) {
          toast.error('权限不足，紧急停止需要管理员角色')
        } else if (res.status === 503) {
          toast.error('后端IPC桥未就绪，请稍后重试或联系运维')
        } else {
          toast.error(`紧急停止失败: ${detail}`)
        }
        return
      }
      toast.success('紧急停止已执行：所有未决订单已撤销，策略已停止')
    } catch {
      toast.error('网络错误，无法执行紧急停止')
    } finally {
      setEmergencyLoading(false)
    }
  }

  async function handleOpenDshConsole() {
    setDshLoading(true)
    try {
      const url = await ensureDshRunning()
      openDshConsole(url)
    } catch (err) {
      toast.error(err instanceof Error ? err.message : 'AI 研究控制台启动失败')
    } finally {
      setDshLoading(false)
    }
  }

  return (
    <>
    <ConfirmDialog />
    <aside className="flex h-full w-12 shrink-0 flex-col border-r bg-card">
      <nav
        ref={navRef}
        aria-label="主导航"
        onKeyDown={handleNavKeyDown}
        className="flex min-h-0 flex-1 flex-col items-center gap-1 overflow-y-auto py-2 [scrollbar-width:none] [&::-webkit-scrollbar]:hidden"
      >
        {navGroups.map((group, gi) => {
          const isAIGroup = gi === AI_GROUP_INDEX
          return (
            <div
              key={gi}
              data-ai-group={isAIGroup ? 'true' : undefined}
              className={cn(
                'flex w-full flex-col items-center gap-1',
                // AI 组视觉强化: 蓝色侧边条 + 半透明蓝底
                isAIGroup && 'mt-1 border-l-2 border-blue-500/50 bg-blue-500/[0.04] py-1',
              )}
            >
              {gi > 0 && !isAIGroup && <div className="my-1 h-px w-7 bg-border" aria-hidden="true" />}
              {isAIGroup && (
                <div
                  className="my-0.5 flex w-7 items-center justify-center text-[8px] font-semibold tracking-wider text-blue-600 dark:text-blue-400"
                  aria-hidden="true"
                  title="AI 助手"
                >
                  AI
                </div>
              )}
              {group.map((it) => {
                const Icon = it.icon
                const isActive = active === it.id
                return (
                  <Tooltip key={it.id}>
                    <TooltipTrigger asChild>
                      <button
                        data-id={it.id}
                        onClick={() => onSelect(it.id)}
                        className={cn(
                          'relative flex h-9 w-9 shrink-0 items-center justify-center rounded-md transition-all',
                          'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card',
                          isActive
                            ? isAIGroup
                              ? 'bg-blue-500/20 text-blue-600 dark:text-blue-300 shadow-sm shadow-blue-500/20'
                              : 'bg-primary/15 text-primary'
                            : isAIGroup
                              ? 'text-blue-600/70 dark:text-blue-400/70 hover:bg-blue-500/15 hover:text-blue-700 dark:hover:text-blue-300'
                              : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                        )}
                        aria-label={it.label}
                        aria-current={isActive ? 'page' : undefined}
                      >
                        <Icon className="h-4 w-4" />
                      </button>
                    </TooltipTrigger>
                    <TooltipContent side="right">{it.label}</TooltipContent>
                  </Tooltip>
                )
              })}
            </div>
          )
        })}
      </nav>

      <div className="flex w-full shrink-0 flex-col items-center gap-1 border-t bg-card py-2">

      <Tooltip>
        <TooltipTrigger asChild>
          <button
            onClick={handleEmergencyStop}
            disabled={emergencyLoading}
            className={cn(
              'flex h-9 w-9 items-center justify-center rounded-md transition-colors',
              'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card',
              emergencyLoading
                ? 'animate-pulse text-destructive'
                : 'text-destructive/70 hover:bg-destructive/10 hover:text-destructive',
            )}
            aria-label="紧急停止"
          >
            <OctagonX className="h-4 w-4" />
          </button>
        </TooltipTrigger>
        <TooltipContent side="right" className="border-destructive/30">
          <span className="text-destructive">紧急停止 (Kill Switch)</span>
        </TooltipContent>
      </Tooltip>

      <Tooltip>
        <TooltipTrigger asChild>
          <button
            onClick={() => window.dispatchEvent(new CustomEvent(OPEN_SETTINGS_EVENT))}
            className="flex h-9 w-9 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card"
            aria-label="设置"
          >
            <Settings className="h-4 w-4" />
          </button>
        </TooltipTrigger>
        <TooltipContent side="right">设置</TooltipContent>
      </Tooltip>

      <Tooltip>
        <TooltipTrigger asChild>
          <button
            onClick={() => { void handleOpenDshConsole() }}
            disabled={dshLoading}
            className={cn(
              'flex h-9 w-9 items-center justify-center rounded-md transition-colors',
              'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card',
              dshLoading ? 'animate-pulse text-blue-500' : 'text-muted-foreground hover:bg-muted hover:text-foreground',
            )}
            aria-label="AI 研究控制台"
            data-testid="dsh-console-button"
          >
            <Bot className="h-4 w-4" />
          </button>
        </TooltipTrigger>
        <TooltipContent side="right">AI 研究控制台（DSH · 127.0.0.1:3081）</TooltipContent>
      </Tooltip>

      <Tooltip>
        <TooltipTrigger asChild>
          <button
            onClick={toggleTheme}
            className="flex h-9 w-9 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card"
            aria-label={theme === 'dark' ? '切换亮色模式' : '切换暗色模式'}
          >
            {theme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
          </button>
        </TooltipTrigger>
        <TooltipContent side="right">{theme === 'dark' ? '亮色模式' : '暗色模式'}</TooltipContent>
      </Tooltip>

      <AccountSwitcher />
      <NotificationCenter onNavigate={(v) => { if (isAppView(v)) onSelect(v) }} />
      <UserProfileDropdown />

      <Tooltip>
        <TooltipTrigger asChild>
          <span
            role="status"
            tabIndex={0}
            className={cn(
              'mb-1 flex h-9 w-9 flex-col items-center justify-center rounded-md',
              'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-card',
              connected ? '' : 'text-muted-foreground',
            )}
            aria-label={connected ? `已连接 (${wsLatency}ms)` : '离线'}
          >
            {connected ? (
              <Wifi className={cn('h-3.5 w-3.5', wsLatency < 50 ? 'text-up' : wsLatency < 200 ? 'text-amber-500' : 'text-destructive')} />
            ) : (
              <WifiOff className="h-3.5 w-3.5" />
            )}
            {connected && (
              <span className={cn(
                'text-[7px] font-mono tabular-nums',
                wsLatency < 50 ? 'text-up' : wsLatency < 200 ? 'text-amber-500' : 'text-destructive',
              )}>
                {wsLatency}ms
              </span>
            )}
          </span>
        </TooltipTrigger>
        <TooltipContent side="right">
          {connected ? `WebSocket 已连接 (${wsLatency}ms)` : 'WebSocket 离线'}
        </TooltipContent>
      </Tooltip>
      </div>
    </aside>
    </>
  )
}
