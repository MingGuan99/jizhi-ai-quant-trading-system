import { useState, useEffect, useRef, useCallback, useMemo } from 'react'
import { type AppView, isAppView } from '@/components/Sidebar.routes'
import { getIsTauri, startDraggingWindow } from '@/lib/tauri'
import { WindowControls } from './WindowControls'
import { TradeChannelSwitcher } from '@/components/common/TradeChannelSwitcher'
import { cn } from '@/lib/utils'
import { openSettings, resolveMenuNav } from '@/lib/navIntent'
import {
  researchEntryVisible,
  useResearchAvailability,
} from '@/hooks/useResearchAvailability'
import { useScheduledTasksAttention } from '@/hooks/useScheduledTasksAttention'

type MenuChild = {
  id: AppView | string
  label: string
  hotkey?: string
  desc?: string
  badge?: string
  /** 异常计数角标（红色）；0 或缺省不显示。 */
  alertCount?: number
}

interface MenuGroup {
  id: string
  label: string
  primary?: AppView
  icon?: string
  children: MenuChild[]
}

const MENU_GROUPS: MenuGroup[] = [
  {
    id: 'home',
    label: '首页',
    primary: 'dashboard',
    children: [
      { id: 'dashboard', label: '仪表盘', hotkey: '⌃1', desc: '全局概览 PnL / 敞口 / 风险' },
      { id: 'decisionDaily', label: '决策日报', desc: '完整日报阅读' },
      { id: 'policyNews', label: '盘中政策快讯', desc: '实时政策事件阅读' },
      { id: 'workspace', label: '工作区', hotkey: '⌃9', desc: '多面板自由布局' },
    ],
  },
  {
    id: 'market',
    label: '行情',
    // [2026-06-25] 行情列表页 (quotes) 已下线 —— 看盘交给同花顺 / 东方财富。
    // 点击"行情"顶级标签落到 workspace (内含自选股 / K线 / 盘口面板)。
    primary: 'workspace',
    children: [
      // 2026-12-09 用户裁决：市场概览独立成页（涨跌家数 + 涨幅/跌幅/成交额榜）
      { id: 'marketOverview', label: '市场概览', desc: '涨跌家数 · 涨幅/跌幅/成交额榜' },
      { id: 'kline', label: 'K线图', desc: '日K / 周K / 月K' },
      { id: 'intraday', label: '分时图', desc: 'Tick 级分时走势' },
      { id: 'history', label: '历史数据', desc: '历史行情数据查询' },
      { id: 'replay', label: '行情回放', desc: '录制文件回放分析' },
      { id: 'scanner', label: '扫描器', desc: '全市场条件筛选扫描' },
      { id: 'news', label: '资讯', desc: '财经资讯与公告' },
      { id: 'deep_research', label: '深度研究', desc: '龙虎榜 / 机构调研' },
    ],
  },
  {
    id: 'trade',
    label: '交易',
    primary: 'positions',
    children: [
      { id: 'positions', label: '持仓', hotkey: '⌃3', desc: '实时持仓与盈亏' },
      { id: 'orders', label: '委托', hotkey: '⌃4', desc: '当日委托列表' },
      { id: 'modify_order', label: '改单', desc: '修改未成交委托' },
      { id: 'trades', label: '成交', hotkey: '⌃0', desc: '当日成交明细' },
      // [2026-05-16] sidebar 入口撤掉, journal 归到"交易"分组 (操作记录本质属于交易回顾)
      { id: 'journal', label: '交易日志', desc: '操作记录与复盘' },
      // [AI原生平台 2026-05-16] 算法订单 / 篮子下单 / 条件单 / 逆回购 / IPO / 盘后 顶级 UI 已隐藏,
      // 走 OrderEntry "执行方式" 下拉或 AI 工具.
      { id: 'tca', label: 'TCA 分析', desc: '交易成本归因分析' },
    ],
  },
  {
    id: 'strategy',
    label: '策略',
    primary: 'strategies',
    children: [
      { id: 'strategies', label: '策略管理', hotkey: '⌃5', desc: '运行中策略状态监控' },
      { id: 'marketplace', label: '策略市场', desc: '浏览 / 部署策略模板' },
      { id: 'backtest', label: '回测引擎', desc: '历史数据策略回测' },
      { id: 'walkforward', label: '前瞻分析', desc: 'Walk-Forward 前瞻检验' },
      { id: 'performance', label: '业绩分析', hotkey: '⌃7', desc: '策略 / 组合归因分析' },
      // [2026-05-16] journal 已挪到"交易"菜单 (更贴近交易回顾, 不属于策略研究环节)
      { id: 'factorResearch', label: '因子研究', desc: 'Alpha 因子挖掘与验证' },
      { id: 'factor_signal', label: '因子信号', desc: '因子信号发布与管理' },
    ],
  },
  {
    id: 'pools',
    label: '股票池',
    primary: 'pools',
    children: [
      { id: 'pools', label: '股票池', desc: '三泳道 universe 治理 · 可投性 · 部署' },
    ],
  },
  {
    id: 'research',
    label: '研究',
    children: [
      { id: 'preopenBrief', label: '盘前简报', desc: '盘前事实、情景与证据' },
      { id: 'themes', label: '题材库', desc: '题材强度、成分证据与关联' },
      { id: 'marketState', label: '市场自适应', desc: '市场状态、数据质量与双日对比' },
      { id: 'news', label: '资讯中心', desc: '财经新闻与公告' },
      { id: 'deep_research', label: '深度研究', desc: '龙虎榜 / 机构调研 / 北向资金' },
      { id: 'tca', label: 'TCA 分析', desc: '交易执行质量评估' },
      { id: 'attribution', label: '归因分析', desc: '收益来源分解' },
      { id: 'liquidity', label: '流动性', desc: '流动性检查与压力测试' },
    ],
  },
  {
    id: 'risk',
    label: '风控',
    primary: 'risk',
    children: [
      { id: 'risk', label: '风险监控', hotkey: '⌃8', desc: '实时风险指标仪表盘' },
      { id: 'alerts', label: '告警中心', hotkey: '⌃6', desc: '价格 / 仓位 / 策略告警' },
      { id: 'audit', label: '审计日志', desc: '操作审计追踪' },
      { id: 'compliance', label: '合规报告', desc: '监管合规检查报告' },
      { id: 'dataQuality', label: '数据质量', desc: '行情 / 交易数据校验' },
      { id: 'stressTest', label: '压力测试', desc: '历史情景压力模拟' },
      { id: 'guards', label: 'Pre-Trade 守卫', desc: '下单前风控规则状态' },
    ],
  },
  {
    id: 'funds',
    label: '资金',
    children: [
      { id: 'funds_balance', label: '资金余额', desc: '账户可用资金查询' },
      { id: 'funds_transfer', label: '资金调拨', desc: '出入金操作' },
      { id: 'funds_history', label: '资金流水', desc: '历史调拨记录' },
    ],
  },
  {
    id: 'system',
    label: '系统',
    primary: 'diagnostics',
    children: [
      { id: 'diagnostics', label: '系统诊断', desc: '连接 / 延迟 / 资源状态' },
      // R17 (2026-08-27): 门禁健康页 —— L3 兜底/心跳/增量 junit/周频/真连三班聚合
      { id: 'gateHealth', label: '门禁健康', desc: 'L3 兜底 / 门禁产物 / 真连三班状态' },
      // W2：计划任务一览（派发器 / 哨兵 / 全部任务的配置与运行状态，只读）
      { id: 'scheduledTasks', label: '计划任务', desc: '派发器、哨兵与全部计划任务状态' },
      { id: 'intelOps', label: '投研平台运维', desc: '核心候选与后置域启用状态' },
      { id: 'intelCollection', label: '信息采集', desc: '批次运行、来源健康与产物' },
      { id: 'connections', label: '连接状态', desc: 'IPC / WebSocket 连接详情' },
      { id: 'settings', label: '设置', desc: '系统配置与偏好' },
      { id: 'layouts', label: '布局管理', desc: '保存 / 加载 / 切换布局' },
      // R10-F-4-4 (2026-09-22 第十轮复核批次 8): 关于 / 数据管理 独立入口 ——
      // 客户报障（版本 + 构建提交）、查数据盘水位、导出换机数据包、录入授权码
      // 都要常驻可达，不该藏在「设置」弹层里。
      { id: 'about', label: '关于 / 数据管理', desc: '版本 / 报障信息 / 数据盘水位 / 换机导出 / 授权' },
    ],
  },
]

interface Props {
  active: AppView
  onSelect: (v: AppView) => void
}

/** 异常计数角标：颜色之外带数字与无障碍文字，不只靠颜色。 */
function AlertCount({ count, testId }: { count: number; testId?: string }) {
  if (count <= 0) return null
  return (
    <span
      data-testid={testId}
      aria-label={`${count} 项异常`}
      className="ml-1 inline-flex min-w-4 shrink-0 items-center justify-center rounded-full bg-destructive px-1 text-[9px] font-semibold leading-4 tabular-nums text-destructive-foreground"
    >
      {count > 99 ? '99+' : count}
    </span>
  )
}

function DropdownMenu({
  group,
  active,
  onSelect,
  onClose,
  menuId,
  keyboardOpened,
  returnFocus,
}: {
  group: MenuGroup
  active: AppView
  onSelect: (v: AppView) => void
  onClose: () => void
  menuId: string
  keyboardOpened: boolean
  returnFocus: () => void
}) {
  const ref = useRef<HTMLDivElement>(null)
  // R48-01: 菜单项 ref 数组用于 roving tabindex 的程序化 focus()
  const itemRefs = useRef<Array<HTMLButtonElement | null>>([])
  // R48-01: highlightIndex 实现 roving tabindex
  // 初始值：键盘打开时定位到当前激活项（无则首项）；鼠标打开时 -1（让 hover 接管，不抢焦点）
  const initialIndex = (() => {
    if (!keyboardOpened) return -1
    const idx = group.children.findIndex((c) => isAppView(c.id) && c.id === active)
    return idx >= 0 ? idx : 0
  })()
  const [highlightIndex, setHighlightIndex] = useState<number>(initialIndex)

  // R48-01: 键盘打开时挂载后立即聚焦初始 highlight 项
  // 与 WAI-ARIA APG "menu button" 模式 "Opens the menu and moves focus to the first item" 一致
  // 只在 mount 时执行；后续焦点跟随由方向键 handler 直接 focus() 触发（避免鼠标 hover 抢焦点）
  useEffect(() => {
    if (keyboardOpened && highlightIndex >= 0) {
      itemRefs.current[highlightIndex]?.focus()
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  useEffect(() => {
    function onClick(e: MouseEvent) {
      if (ref.current && !ref.current.contains(e.target as Node)) onClose()
    }
    // R47-02 / R48-02: Escape 关闭菜单并把焦点交还触发器（WAI-ARIA "menu button" 模式硬性要求）
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') {
        e.preventDefault()
        returnFocus()
        onClose()
      }
    }
    document.addEventListener('mousedown', onClick)
    document.addEventListener('keydown', onKey)
    return () => {
      document.removeEventListener('mousedown', onClick)
      document.removeEventListener('keydown', onKey)
    }
  }, [onClose, returnFocus])

  // R48-01: 菜单容器键盘事件（ArrowDown/Up/Home/End/Tab）
  // Enter/Space 由 menuitem 原生 <button> 直接处理 onClick，无需额外接管
  // 在键盘 handler 内直接 focus() 新项 — 不通过 highlightIndex 变更的 useEffect，避免鼠标 hover 同样抢焦点
  const handleKeyDown = useCallback((e: React.KeyboardEvent<HTMLDivElement>) => {
    const count = group.children.length
    if (count === 0) return
    let next: number | null = null
    switch (e.key) {
      case 'ArrowDown':
        e.preventDefault()
        next = highlightIndex < count - 1 && highlightIndex >= 0 ? highlightIndex + 1 : 0
        break
      case 'ArrowUp':
        e.preventDefault()
        next = highlightIndex > 0 ? highlightIndex - 1 : count - 1
        break
      case 'Home':
        e.preventDefault()
        next = 0
        break
      case 'End':
        e.preventDefault()
        next = count - 1
        break
      case 'Tab':
        // Tab 关闭菜单（遵循 WAI-ARIA APG "menu button" 模式），让浏览器自然 Tab 到下一可聚焦元素
        onClose()
        return
    }
    if (next !== null) {
      setHighlightIndex(next)
      itemRefs.current[next]?.focus()
    }
  }, [group.children.length, highlightIndex, onClose])

  return (
    <div
      ref={ref}
      // R47-01: 与触发按钮的 aria-haspopup="menu" + aria-controls={menuId} 对应
      // 让 AT 用户正确识别该容器为菜单 + 通过 aria-label 标注菜单组名
      id={menuId}
      role="menu"
      aria-label={`${group.label} 子菜单`}
      // R48-01: 容器级键盘事件接管方向键 / Home / End / Tab
      onKeyDown={handleKeyDown}
      className="absolute left-0 top-full z-50 mt-0 min-w-[200px] rounded-md border border-border bg-popover text-popover-foreground shadow-xl shadow-black/40"
    >
      <div className="py-1">
        {group.children.map((item, idx) => {
          const isActive = isAppView(item.id) && active === item.id
          const isHighlighted = idx === highlightIndex
          return (
            <button
              key={item.id}
              type="button"
              // R47-01: 菜单项语义化为 menuitem，与父容器 role="menu" 严格对齐
              role="menuitem"
              // R48-01: roving tabindex — 仅 highlighted 项 tabindex=0，其余 -1
              // 与 WAI-ARIA APG "menu button" 模式 "only one item is in the tab sequence" 一致
              // 鼠标场景 highlightIndex=-1 时所有项 tabindex=-1，由父容器接管焦点不破坏 hover 体验
              tabIndex={isHighlighted ? 0 : -1}
              ref={(el) => { itemRefs.current[idx] = el }}
              onClick={() => { onSelect(item.id as AppView); onClose() }}
              // R48-01: 鼠标 hover 也同步 highlightIndex，让方向键导航的起点跟随鼠标位置
              onMouseEnter={() => setHighlightIndex(idx)}
              className={cn(
                'flex w-full items-center gap-2 px-4 py-2 text-[13px] transition-colors text-left cursor-pointer',
                isActive
                  ? 'bg-primary/15 text-primary font-semibold'
                  : isHighlighted
                    ? 'bg-accent text-accent-foreground'
                    : 'text-popover-foreground hover:bg-accent',
              )}
            >
              <span className="flex-1 truncate">{item.label}</span>
              {item.hotkey && (
                <span className="text-[10px] text-muted-foreground/80 font-mono shrink-0">{item.hotkey}</span>
              )}
              <AlertCount count={item.alertCount ?? 0} testId={`menu-alert-${item.id}`} />
              {item.badge && (
                <span className="text-[9px] px-1 py-0.5 rounded bg-primary/20 text-primary font-medium shrink-0">{item.badge}</span>
              )}
              <svg width="6" height="10" viewBox="0 0 6 10" fill="none" stroke="currentColor" strokeWidth="1.2" className="shrink-0 opacity-50" aria-hidden="true">
                <path d="M1 1l4 4-4 4" strokeLinecap="round" strokeLinejoin="round" />
              </svg>
            </button>
          )
        })}
      </div>
    </div>
  )
}

export function TopTabBar({ active, onSelect }: Props) {
  const [openMenu, setOpenMenu] = useState<string | null>(null)
  // R48-02: 记录菜单是否由键盘打开（决定 DropdownMenu 是否抢焦点到首项）
  // 鼠标 hover/click 打开时为 false，方向键/Enter/Space 打开时为 true
  const [openedByKeyboard, setOpenedByKeyboard] = useState(false)
  // R11-A-5（2026-09-23）：研究面入口按可用性收口 —— 发行形态 qlib / 因子数据不随包，
  // 「因子研究 / 因子信号」指向的页面在客户机上永不成立，故整项撤下（`?? []` 渲染期
  // 防御：后端异常载荷也不让整个顶栏炸掉）。`resolveActiveGroup` 同源用本变量，
  // 否则隐藏后仍会点亮「策略」组。
  const researchAvailability = useResearchAvailability()
  const scheduledAttention = useScheduledTasksAttention()
  const showResearch = researchEntryVisible(researchAvailability)
  const menuGroups = useMemo(
    () =>
      (MENU_GROUPS ?? []).map((group) => ({
        ...group,
        children: (group.children ?? [])
          .filter(
            (child) =>
              showResearch || (child.id !== 'factorResearch' && child.id !== 'factor_signal'),
          )
          .map((child) =>
            child.id === 'scheduledTasks' ? { ...child, alertCount: scheduledAttention } : child,
          ),
      })),
    [showResearch, scheduledAttention],
  )
  // R48-02: 触发按钮 ref 表，用于 Escape/Tab 关闭时把焦点交还触发器
  const triggerRefs = useRef<Record<string, HTMLButtonElement | null>>({})
  const hoverTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  // R45-01: 卸载时清理 hoverTimerRef，避免菜单关闭定时器在 unmount 后回调
  // 触发 setOpenMenu(null) 引起 React state-on-unmounted 警告与内存泄漏
  useEffect(() => {
    return () => {
      if (hoverTimerRef.current) {
        clearTimeout(hoverTimerRef.current)
        hoverTimerRef.current = null
      }
    }
  }, [])

  const handleMenuEnter = useCallback((id: string) => {
    if (hoverTimerRef.current) clearTimeout(hoverTimerRef.current)
    if (openMenu) {
      // R48-02: 鼠标 hover 切换菜单组时，重置键盘标志，避免抢走鼠标用户焦点
      setOpenedByKeyboard(false)
      setOpenMenu(id)
    }
  }, [openMenu])

  const handleMenuLeave = useCallback(() => {
    hoverTimerRef.current = setTimeout(() => setOpenMenu(null), 180)
  }, [])

  async function handleDragStart(e: React.MouseEvent) {
    if ((e.target as HTMLElement).closest('[data-tauri-drag-region="false"]')) return
    if ((e.target as HTMLElement).closest('button')) return
    if (e.button !== 0) return
    // P2-2 修复 (2026-07-22): 改走 lib/tauri.ts 统一桥的 startDraggingWindow,
    // 不再直接动态 import @tauri-apps/api/window 绕过桥.
    await startDraggingWindow()
  }

  function resolveActiveGroup(): string | null {
    for (const g of menuGroups) {
      if (g.children.some((c) => isAppView(c.id) && c.id === active)) return g.id
    }
    return null
  }

  const activeGroup = resolveActiveGroup()

  function handleSelect(viewId: AppView | string) {
    // 非 AppView 菜单项（K线/扫描器/资金/压测等）经 resolveMenuNav 写入面板/Tab 意图后跳转
    const resolved = resolveMenuNav(viewId)
    if (resolved.kind === 'settings') {
      openSettings()
      return
    }
    onSelect(resolved.view)
  }

  return (
    <nav
      className="relative z-50 flex h-[30px] shrink-0 select-none overflow-visible border-b border-border/60 bg-card/95 backdrop-blur-md"
      data-tauri-drag-region
      onMouseDown={handleDragStart}
      aria-label="顶部导航"
    >
      <div className="flex shrink-0 items-center border-r border-border/40 px-4" data-tauri-drag-region>
        <span className="text-[11px] font-bold tracking-wide text-primary whitespace-nowrap">极智AI量化交易终端</span>
      </div>

      <div className="flex flex-1 min-w-0 items-stretch" data-tauri-drag-region>
        {menuGroups.map((group) => {
          const isGroupActive = activeGroup === group.id
          const isOpen = openMenu === group.id
          const hasDropdown = group.children.length > 1 || (group.children.length === 1 && group.primary !== (group.children[0]?.id as AppView))
          // R47-01: 菜单容器稳定 id，用于触发按钮 aria-controls 关联
          const menuId = `top-menu-${group.id}`

          return (
            <div
              key={group.id}
              className="relative flex items-stretch"
              onMouseEnter={() => handleMenuEnter(group.id)}
              onMouseLeave={handleMenuLeave}
            >
              <button
                type="button"
                ref={(el) => { triggerRefs.current[group.id] = el }}
                onClick={() => {
                  if (group.primary) handleSelect(group.primary)
                  // R48-02: 点击 = 鼠标交互；切换打开状态时清除键盘标志
                  setOpenedByKeyboard(false)
                  setOpenMenu(isOpen ? null : group.id)
                }}
                // R48-02: 键盘打开菜单（ArrowDown / Enter / Space）+ 标记为键盘打开以触发首项自动聚焦
                // 与 WAI-ARIA APG "menu button" 模式 "Down Arrow: Opens menu and focuses first item" 一致
                onKeyDown={(e) => {
                  if (!hasDropdown) return
                  if (e.key === 'ArrowDown' || (e.key === 'Enter' && !isOpen) || (e.key === ' ' && !isOpen)) {
                    e.preventDefault()
                    setOpenedByKeyboard(true)
                    setOpenMenu(group.id)
                  } else if (e.key === 'Escape' && isOpen) {
                    // 触发按钮上的 Escape 也兜底关闭（与 DropdownMenu 内部监听双重保险）
                    e.preventDefault()
                    setOpenMenu(null)
                  }
                }}
                // R46-01: 补 ARIA dropdown 三联（aria-haspopup / aria-expanded / aria-current）
                // R47-01: 追加 aria-controls 关联到 menuId（仅 isOpen 时挂载，未展开时无对应节点）
                // 与 AccountSwitcher / Popover / Sidebar 等已合规组件一致 — 让 AT 用户感知该按钮触发菜单及当前激活态
                {...(hasDropdown
                  ? {
                      'aria-haspopup': 'menu' as const,
                      'aria-expanded': isOpen,
                      ...(isOpen ? { 'aria-controls': menuId } : {}),
                    }
                  : {})}
                aria-current={isGroupActive ? 'page' : undefined}
                className={cn(
                  'flex h-full items-center gap-0.5 px-2 text-[11px] transition-all duration-100 cursor-pointer whitespace-nowrap',
                  isGroupActive
                    ? 'text-primary font-semibold bg-primary/[0.08]'
                    : 'text-muted-foreground hover:text-foreground hover:bg-white/[0.04]',
                )}
                data-tauri-drag-region={false}
              >
                {group.label}
                <AlertCount
                  count={group.children.reduce((sum, child) => sum + (child.alertCount ?? 0), 0)}
                  testId={`group-alert-${group.id}`}
                />
                {hasDropdown && (
                  <svg width="6" height="4" viewBox="0 0 6 4" fill="currentColor" className={cn(
                    'opacity-40 transition-transform duration-150',
                    isOpen && 'rotate-180',
                  )} aria-hidden="true">
                    <path d="M0 0l3 4 3-4z" />
                  </svg>
                )}
              </button>

              {isOpen && hasDropdown && (
                <DropdownMenu
                  group={group}
                  active={active}
                  onSelect={handleSelect}
                  onClose={() => setOpenMenu(null)}
                  menuId={menuId}
                  keyboardOpened={openedByKeyboard}
                  // R48-02: Escape/Tab 关闭时把焦点交还触发按钮，避免焦点丢失到 body
                  returnFocus={() => { triggerRefs.current[group.id]?.focus() }}
                />
              )}
            </div>
          )
        })}
      </div>

      <TradeChannelSwitcher />

      {/* 窗口控制按钮：仅 Tauri 桌面壳渲染 (K2-062: 浏览器环境是死按钮, 不渲染) */}
      {getIsTauri() && <WindowControls className="ml-auto" />}
    </nav>
  )
}
