import { useState, useRef, useEffect } from 'react'
import { BarChart3, TrendingUp, AlertTriangle, Activity, ChevronDown, Clock, Network, SlidersHorizontal, FileText } from 'lucide-react'
import { cn } from '@/lib/utils'
import type { BTTab } from '@/stores/backtestUiStore'

export type { BTTab }

export interface BacktestTabBarProps {
  active: BTTab
  onChange: (t: BTTab) => void
  hasOpt: boolean
  /** E-P1-6: 非 admin 对「定时」Tab 提示权限（仍可只读进入） */
  isAdmin?: boolean
}

interface TabDef {
  key: BTTab
  label: string
  icon: React.ReactNode
  /** 2026-07-23 修复 (评估报告 #2): 归因「仅实盘」徽标 — 用 CSS 伪元素渲染, 不进 textContent
   *  (BacktestTabBar 测试对 tab 文本做全等断言), 视觉上仍明确标注回测场景无数据. */
  badgeClass?: string
}

const PRIMARY_TABS: TabDef[] = [
  { key: 'overview', label: '概览', icon: <BarChart3 className="h-3 w-3" /> },
  { key: 'trades', label: '交易', icon: <TrendingUp className="h-3 w-3" /> },
  { key: 'risk', label: '风险', icon: <AlertTriangle className="h-3 w-3" /> },
]

// C-P1-4: 回测壳移除「归因」入口（管线无 attribution 字段，避免恒空 Tab）
const ANALYSIS_TABS: TabDef[] = [
  { key: 'events', label: '事件', icon: <Activity className="h-3 w-3" /> },
  { key: 'logs', label: '日志', icon: <FileText className="h-3 w-3" /> },
  { key: 'correlation', label: '相关性', icon: <Network className="h-3 w-3" /> },
]

const ADVANCED_TABS: TabDef[] = [
  { key: 'opt', label: '寻优', icon: <SlidersHorizontal className="h-3 w-3" /> },
  { key: 'scheduled', label: '定时', icon: <Clock className="h-3 w-3" /> },
]

const ALL_TABS = [...PRIMARY_TABS, ...ANALYSIS_TABS, ...ADVANCED_TABS]

type OpenMenu = 'none' | 'analysis' | 'advanced' | 'mobile'

export function BacktestTabBar({ active, onChange, hasOpt, isAdmin = true }: BacktestTabBarProps) {
  const [openMenu, setOpenMenu] = useState<OpenMenu>('none')
  const containerRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    const handleClickOutside = (event: MouseEvent) => {
      const target = event.target as Node
      if (containerRef.current?.contains(target)) return
      setOpenMenu('none')
    }
    document.addEventListener('mousedown', handleClickOutside)
    return () => document.removeEventListener('mousedown', handleClickOutside)
  }, [])

  // ISS-008 修复 (2026-07-23): Esc 关闭已展开下拉并把焦点还回触发按钮
  // (ARIA menu button 实践: Esc closes menu, focus returns to trigger)。
  useEffect(() => {
    if (openMenu === 'none') return
    const handleEscape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      setOpenMenu('none')
      document.getElementById(`bt-tab-trigger-${openMenu}`)?.focus()
    }
    document.addEventListener('keydown', handleEscape)
    return () => document.removeEventListener('keydown', handleEscape)
  }, [openMenu])

  const activeTab = ALL_TABS.find(t => t.key === active)
  const analysisActive = ANALYSIS_TABS.some(t => t.key === active)
  const advancedActive = ADVANCED_TABS.some(t => t.key === active)

  const renderTabButton = (t: typeof PRIMARY_TABS[0], idx: number) => (
    <button
      key={t.key}
      type="button"
      role="tab"
      aria-selected={active === t.key}
      tabIndex={active === t.key ? 0 : -1}
      onClick={() => onChange(t.key)}
      onKeyDown={(e) => {
        // E-P3-3: 左右箭头在 ALL_TABS 全量 tab 间循环（含分析/高级下拉项）
        if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
          e.preventDefault()
          const allIdx = ALL_TABS.findIndex((tab) => tab.key === active)
          const cur = allIdx >= 0 ? allIdx : idx
          const nextIdx = (cur + (e.key === 'ArrowRight' ? 1 : ALL_TABS.length - 1)) % ALL_TABS.length
          onChange(ALL_TABS[nextIdx].key)
        }
      }}
      className={cn(
        'flex items-center gap-1.5 border-b-2 px-4 py-2 text-[var(--bt-font-lg)] transition-colors hover:bg-muted/40 shrink-0',
        active === t.key
          ? 'border-primary font-semibold text-primary'
          : 'border-transparent text-muted-foreground hover:text-foreground',
      )}
      data-testid={`bt-tab-${t.key}`}
    >
      {t.icon}
      {t.label}
    </button>
  )

  const renderDropdownItem = (t: typeof PRIMARY_TABS[0]) => (
    <button
      key={t.key}
      type="button"
      role="menuitem"
      onClick={() => {
        onChange(t.key)
        setOpenMenu('none')
      }}
      title={
        t.key === 'scheduled' && !isAdmin
          ? '需要管理员权限才能新建/启停定时任务（可查看列表）'
          : undefined
      }
      className={cn(
        'flex items-center gap-2 w-full px-3 py-2 text-left text-sm transition-colors',
        active === t.key
          ? 'bg-primary/10 text-primary font-semibold'
          : 'text-foreground hover:bg-muted',
        t.badgeClass,
      )}
    >
      {t.icon}
      {t.label}
      {t.key === 'opt' && hasOpt && (
        <span className="ml-0.5 flex h-2 w-2 items-center justify-center rounded-full bg-primary" />
      )}
    </button>
  )

  const renderDropdownMenu = (
    label: string,
    tabs: typeof PRIMARY_TABS,
    menuType: Exclude<OpenMenu, 'none' | 'mobile'>,
    isActive: boolean,
  ) => (
    <div className="relative shrink-0">
      <button
        type="button"
        id={`bt-tab-trigger-${menuType}`}
        aria-haspopup="menu"
        aria-expanded={openMenu === menuType}
        aria-controls={`bt-tab-menu-${menuType}`}
        onClick={() => setOpenMenu(openMenu === menuType ? 'none' : menuType)}
        className={cn(
          'flex items-center gap-1.5 border-b-2 px-4 py-2 text-[var(--bt-font-lg)] transition-colors hover:bg-muted/40',
          isActive
            ? 'border-primary font-semibold text-primary'
            : 'border-transparent text-muted-foreground hover:text-foreground',
        )}
      >
        {label}
        <ChevronDown className={cn('h-3 w-3 transition-transform', openMenu === menuType ? 'rotate-180' : '')} />
      </button>

      {openMenu === menuType && (
        <div
          id={`bt-tab-menu-${menuType}`}
          role="menu"
          aria-label={label}
          className="absolute top-full right-0 mt-1 bg-card border rounded-md shadow-lg z-50"
        >
          {tabs.map(renderDropdownItem)}
        </div>
      )}
    </div>
  )

  return (
    <div className="flex items-center border-b bg-card" role="tablist" aria-label="回测结果面板" ref={containerRef}>
      <div className="hidden md:flex items-center flex-1 overflow-x-auto scrollbar-hide">
        {PRIMARY_TABS.map((t, idx) => renderTabButton(t, idx))}
        {renderDropdownMenu('分析', ANALYSIS_TABS, 'analysis', analysisActive)}
        {renderDropdownMenu('高级', ADVANCED_TABS, 'advanced', advancedActive)}
      </div>

      <div className="md:hidden relative flex-1">
        <button
          type="button"
          id="bt-tab-trigger-mobile"
          aria-haspopup="menu"
          aria-expanded={openMenu === 'mobile'}
          aria-controls="bt-tab-menu-mobile"
          onClick={() => setOpenMenu(openMenu === 'mobile' ? 'none' : 'mobile')}
          className={cn(
            'flex items-center justify-between w-full px-3 py-2 text-left transition-colors',
            'border-b-2',
            active ? 'border-primary text-primary' : 'border-transparent text-foreground',
          )}
        >
          <div className="flex items-center gap-1.5">
            {activeTab?.icon}
            <span className="font-semibold">{activeTab?.label}</span>
          </div>
          <ChevronDown className={cn('h-4 w-4 transition-transform', openMenu === 'mobile' ? 'rotate-180' : '')} />
        </button>

        {openMenu === 'mobile' && (
          <div
            id="bt-tab-menu-mobile"
            role="menu"
            aria-label="全部标签页"
            className="absolute top-full left-0 right-0 mt-1 bg-card border rounded-md shadow-lg z-50"
          >
            {ALL_TABS.map(renderDropdownItem)}
          </div>
        )}
      </div>
    </div>
  )
}
