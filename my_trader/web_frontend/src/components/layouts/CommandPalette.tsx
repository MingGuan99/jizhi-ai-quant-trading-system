import { trapTabFocus } from '@/lib/focusTrap'
import { useReducer, useEffect, useId, useRef, useCallback, useMemo, useState, type ComponentType, type ReactNode } from 'react'
import { createPortal } from 'react-dom'
import {
  Search,
  LayoutGrid, Wallet, ListChecks, Bot, Activity, Bell, Shield, Boxes,
  Sun, Moon, RefreshCw,
  AlertOctagon, Keyboard, ZoomIn, ZoomOut, Rows3, History,
  Gauge, FlaskConical, ArrowRightLeft, LineChart, Store, FileText, Layers, Info,
  GitBranch, Ticket, CalendarClock,
} from 'lucide-react'
import { useTheme, systemPrefersLight, type Theme } from '@/hooks/useTheme'
import { wsManager } from '@/stores/websocket'
import { cn, devNoop } from '@/lib/utils'
import type { AppView } from '@/components/Sidebar'
import { useFontZoomState } from '@/contexts/font-zoom.hooks'
import { useRowDensity } from '@/contexts/row-density.hooks'
import { triggerEmergencyStop } from '@/lib/auth'
import { toggleShortcutsOverlay } from '@/components/layouts/ShortcutsOverlay.controller'
import { useConfirm } from '@/hooks/useConfirm'

/**
 * 命令面板（Ctrl+K）—— 顶级量化终端门面之一
 *
 * 视觉与交互参考 Linear / Slack / Bloomberg 命令窗：
 *   - 按 category 分组渲染，组标题灰色小字
 *   - 最近使用 5 条置顶（持久化到 LS），让"再来一次"操作零摩擦
 *   - 右侧显示快捷键 kbd，让用户学到按键路径
 *   - query 命中字符 <mark> 高亮，模糊匹配可见
 *   - 底部固定键盘提示栏（↑↓ 选择 · ↵ 执行 · ESC 关闭）
 *   - 图标按 category 着色（导航 / 交易 / 操作 / 危险）
 */

type CommandCategory = 'recent' | '导航' | '交易' | '操作' | '危险'

interface CommandItem {
  id: string
  label: string
  category: CommandCategory
  icon: ComponentType<{ className?: string }>
  action: () => void
  /** 显示在右侧的快捷键提示，例如 "Ctrl+1" / "Shift+?" */
  shortcut?: string
  /** 仅参与搜索匹配、不显示的同义词（如「派发 / 调度」命中「计划任务」）。 */
  keywords?: string
}

interface Props {
  open: boolean
  onClose: () => void
  onNavigate: (view: AppView) => void
}

const CATEGORY_TONE: Record<CommandCategory, { color: string; label: string }> = {
  recent: { color: 'text-muted-foreground', label: '最近使用' },
  导航: { color: 'text-primary', label: '导航' },
  交易: { color: 'text-amber-500', label: '交易' },
  操作: { color: 'text-blue-500 dark:text-blue-400', label: '操作' },
  危险: { color: 'text-destructive', label: '危险操作' },
}

// AI 分组始终排第一 — 自然语言 fallback 是 Cmd+K 时代的"主动作".
const CATEGORY_ORDER: CommandCategory[] = ['recent', '导航', '交易', '操作', '危险']

const VIEW_ITEMS: Array<{ id: AppView; label: string; icon: ComponentType<{ className?: string }>; category: CommandCategory; shortcut?: string; keywords?: string }> = [
  { id: 'dashboard', label: '仪表盘', icon: LayoutGrid, category: '导航', shortcut: 'Ctrl+1' },
  { id: 'marketOverview', label: '市场概览', icon: LineChart, category: '导航', keywords: '涨跌家数 涨幅榜 跌幅榜 成交额榜 市场宽度' },
  { id: 'decisionDaily', label: '决策日报', icon: FileText, category: '导航' },
  { id: 'policyNews', label: '盘中政策快讯', icon: FileText, category: '导航' },
  { id: 'news', label: '财经资讯', icon: FileText, category: '导航' },
  { id: 'positions', label: '持仓', icon: Wallet, category: '导航', shortcut: 'Ctrl+3' },
  { id: 'orders', label: '委托', icon: ListChecks, category: '导航', shortcut: 'Ctrl+4' },
  { id: 'trades', label: '成交', icon: History, category: '导航', shortcut: 'Ctrl+0' },
  { id: 'strategies', label: '策略', icon: Bot, category: '导航', shortcut: 'Ctrl+5' },
  { id: 'marketplace', label: '策略市场', icon: Store, category: '导航' },
  { id: 'pools', label: '股票池', icon: Layers, category: '导航' },
  { id: 'preopenBrief', label: '盘前简报', icon: FileText, category: '导航' },
  { id: 'themes', label: '题材库', icon: Layers, category: '导航' },
  { id: 'marketState', label: '市场自适应', icon: Gauge, category: '导航' },
  { id: 'intelCollection', label: '信息采集', icon: Activity, category: '导航' },
  { id: 'backtest', label: '回测引擎', icon: FlaskConical, category: '导航', shortcut: 'Ctrl+9' },
  { id: 'performance', label: '业绩分析', icon: LineChart, category: '导航', shortcut: 'Ctrl+7' },
  { id: 'risk', label: '风险监控', icon: Gauge, category: '导航', shortcut: 'Ctrl+8' },
  { id: 'alerts', label: '告警', icon: Bell, category: '导航', shortcut: 'Ctrl+6' },
  { id: 'audit', label: '审计', icon: Shield, category: '导航' },
  { id: 'compliance', label: '合规报告', icon: FileText, category: '导航' },
  { id: 'diagnostics', label: '系统诊断', icon: Activity, category: '导航' },
  // W2：计划任务一览；关键词让「派发 / 调度 / schtasks」也能搜到
  { id: 'scheduledTasks', label: '计划任务', icon: CalendarClock, category: '导航', keywords: '派发 调度 schtasks 派发器 哨兵' },
  // R10-F-4-4 (2026-09-22 第十轮复核批次 8): 关于 / 数据管理 —— 报障三件套
  // （版本 + 构建提交）、数据盘水位、换机导出、授权录入的直达入口。
  { id: 'about', label: '关于 / 数据管理', icon: Info, category: '导航' },
  { id: 'fundsTransfer', label: '资金调拨', icon: ArrowRightLeft, category: '交易' },
  // R11 ⚖B-5/B-8=b (2026-09-24 裁决): 条件单 / 打新恢复精简 UI。
  { id: 'conditional', label: '条件单', icon: GitBranch, category: '交易' },
  { id: 'ipo', label: '新股申购', icon: Ticket, category: '交易' },
  { id: 'workspace', label: '交易终端 / 工作区', icon: Boxes, category: '导航', shortcut: 'Ctrl+2' },
  // [AI 原生平台] reverseRepo / afterHours 维持 AI-only, 入口未恢复（内核保留在 python/ai_tools/tools/）。
]

type PaletteState = { query: string; selectedIndex: number; openSeq: number }
type PaletteAction =
  | { type: 'open' }
  | { type: 'set_query'; query: string }
  | { type: 'set_index'; index: number }
  | { type: 'arrow_down'; max: number }
  | { type: 'arrow_up'; max: number }

function paletteReducer(state: PaletteState, action: PaletteAction): PaletteState {
  switch (action.type) {
    case 'open':
      return { query: '', selectedIndex: 0, openSeq: state.openSeq + 1 }
    case 'set_query':
      return { ...state, query: action.query, selectedIndex: 0 }
    case 'set_index':
      return { ...state, selectedIndex: action.index }
    case 'arrow_down':
      return { ...state, selectedIndex: Math.min(state.selectedIndex + 1, action.max) }
    case 'arrow_up':
      return { ...state, selectedIndex: Math.max(state.selectedIndex - 1, 0) }
    default:
      return state
  }
}

const RECENT_LS_KEY = 'hx-command-palette-recent'
const RECENT_MAX = 5

function loadRecent(): string[] {
  try {
    const raw = localStorage.getItem(RECENT_LS_KEY)
    if (!raw) return []
    const parsed = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed.filter((x): x is string => typeof x === 'string').slice(0, RECENT_MAX)
  } catch {
    return []
  }
}

function saveRecent(ids: string[]): void {
  try { localStorage.setItem(RECENT_LS_KEY, JSON.stringify(ids.slice(0, RECENT_MAX))) } catch { devNoop('CommandPalette:saveRecent') }
}

/** 2026-08 复验修复: 命令面板打开时实时解析当前主题 — 不依赖本组件
 * useTheme 实例的挂载时缓存 (各组件独立读 localStorage, 别处切主题后
 * 本实例 state 可能 stale → 标签与实际主题不同步).
 * 优先级: hx-theme 显式值 > system 偏好实时解析 > 组件内 hook 解析值
 * > documentElement dark class 兜底. */
function resolveCurrentTheme(hookTheme: Theme): Theme {
  try {
    const stored = localStorage.getItem('hx-theme')
    if (stored === 'dark' || stored === 'light') return stored
    if (stored === 'system') return systemPrefersLight() ? 'light' : 'dark'
  } catch { /* privacy mode */ }
  if (typeof document !== 'undefined') {
    const cl = document.documentElement.classList
    if (cl.contains('dark')) return 'dark'
    if (cl.contains('light')) return 'light'
  }
  return hookTheme
}

/** 把 label 中第一处匹 query 子串包成 <mark>，未命中原样返回。 */
function highlightMatch(label: string, query: string): ReactNode {
  if (!query) return label
  const idx = label.toLowerCase().indexOf(query.toLowerCase())
  if (idx < 0) return label
  return (
    <>
      {label.slice(0, idx)}
      <mark className="rounded-sm bg-primary/30 px-0.5 text-foreground">
        {label.slice(idx, idx + query.length)}
      </mark>
      {label.slice(idx + query.length)}
    </>
  )
}

/** "Ctrl+Shift+E" 拆分为 kbd 元素列表 */
function ShortcutKbd({ shortcut }: { shortcut: string }) {
  const keys = shortcut.split('+')
  return (
    <span className="flex items-center gap-0.5">
      {keys.map((k, i) => (
        <kbd
          key={i}
          className="rounded border border-border/60 bg-muted px-1 py-0.5 font-mono text-[9px] text-muted-foreground"
        >
          {k}
        </kbd>
      ))}
    </span>
  )
}

export function CommandPalette({ open, onClose, onNavigate }: Props) {
  const [state, dispatch] = useReducer(paletteReducer, { query: '', selectedIndex: 0, openSeq: 0 })
  const inputRef = useRef<HTMLInputElement>(null)
  const listRef = useRef<HTMLDivElement>(null)
  const panelRef = useRef<HTMLDivElement>(null)
  // R28-01：记录打开前焦点，关闭时还原 — 避免触发命令后焦点黑洞
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const { theme, toggle: toggleTheme } = useTheme()
  // 2026-08 复验修复: 打开时实时重读主题 (不依赖挂载时缓存), 保证
  // 「切换亮/暗色模式」标签与当前实际主题同步
  const [liveTheme, setLiveTheme] = useState<Theme>(theme)
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 打开时实时重读主题, 与 KGView/ABLiveView 同 pattern
    if (open) setLiveTheme(resolveCurrentTheme(theme))
  }, [open, theme])
  const { fontZoom, setFontZoom } = useFontZoomState()
  const { cycle: cycleDensity, label: densityLabel } = useRowDensity()
  // K2-057: 初始 false — 首次挂载即 open 也走「捕获焦点 + dispatch(open) + 聚焦输入框」分支
  const prevOpenRef = useRef(false)
  // K2-059: 打开前 body 的 overflow 原值, 关闭/卸载时还原
  const prevBodyOverflowRef = useRef('')
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined
  const [recentIds, setRecentIds] = useState<string[]>(loadRecent)
  // K2-058: 危险命令 (紧急停止) 二次确认 — 复用项目标准 useConfirm
  const { confirm: confirmDanger, ConfirmDialog: DangerConfirmDialog } = useConfirm()

  // R50-01：WAI-ARIA APG Combobox + Listbox（aria-activedescendant 变体）模式
  // 命令面板是典型的"输入框 + 候选列表"组合框：用 useId 生成稳定 id 前缀（跨实例隔离），
  // 输入框挂 aria-controls/aria-activedescendant 指向当前高亮 option，AT 屏幕阅读器
  // 在 ArrowDown/Up 时朗读当前高亮命令名（避免"视觉高亮变化但 AT 静默"的盲操作陷阱）。
  // 与 AccountSwitcher 的 listbox 变体同款合规基线（id 前缀 + aria-activedescendant）。
  const reactId = useId()
  const idPrefix = `command-palette-${reactId}`
  const LISTBOX_ID = `${idPrefix}-listbox`
  const optionIdAt = (idx: number) => `${idPrefix}-option-${idx}`

  useEffect(() => {
    const wasOpen = prevOpenRef.current
    prevOpenRef.current = open
    if (open && !wasOpen) {
      previousFocusRef.current = (document.activeElement as HTMLElement) ?? null
      dispatch({ type: 'open' })
      // K2-059: 打开时锁定 body 滚动 (backdrop 下背景不可滚), 关闭/卸载时恢复原值
      prevBodyOverflowRef.current = document.body.style.overflow
      document.body.style.overflow = 'hidden'
      requestAnimationFrame(() => inputRef.current?.focus())
      return () => {
        document.body.style.overflow = prevBodyOverflowRef.current
      }
    } else if (!open && wasOpen) {
      // 关闭：还原焦点到打开前的元素
      // K2-060: 原焦点元素可能已被卸载 (isConnected=false), 校验后聚焦兜底目标,
      // 避免 focus 游离节点造成的焦点黑洞
      const prev = previousFocusRef.current
      if (prev && prev.isConnected) {
        prev.focus()
      } else {
        document.body.focus()
      }
      previousFocusRef.current = null
    }
  }, [open])

  // R28-01：Tab 焦点陷阱 — 让 Tab/Shift+Tab 在面板内循环，不要逃逸到背景层
  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      if (e.key !== 'Tab') return
      trapTabFocus(panelRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open])

  // K2-058: 紧急停止 = 危险命令, 执行前二次确认; triggerEmergencyStop 返回
  // Promise<boolean> (成功 true / 失败 false, 失败反馈由 lib/auth 内 toast 承担),
  // 失败时面板保持打开, 不自动 onClose.
  const handleEmergencyStop = useCallback(async () => {
    const ok = await confirmDanger({
      title: '紧急停止',
      message: '将撤销所有未决订单并停止所有策略。此操作不可逆，确认继续？',
      confirmLabel: '确认紧急停止',
      variant: 'destructive',
    })
    if (!ok) return
    const success = await triggerEmergencyStop().catch(() => false)
    if (success) onClose()
  }, [confirmDanger, onClose])

  // 命令清单 —— 视图导航来自 VIEW_ITEMS，操作类放后面
  const allCommands = useMemo<CommandItem[]>(() => [
    ...VIEW_ITEMS.map((v) => ({
      id: `nav-${v.id}`,
      label: v.label,
      category: v.category,
      icon: v.icon,
      shortcut: v.shortcut,
      keywords: v.keywords,
      action: () => { onNavigate(v.id); onClose() },
    })),
    {
      id: 'toggle-theme',
      label: liveTheme === 'dark' ? '切换亮色模式' : '切换暗色模式',
      category: '操作',
      icon: liveTheme === 'dark' ? Sun : Moon,
      action: () => { toggleTheme(); onClose() },
    },
    {
      id: 'reconnect',
      label: '重新连接',
      category: '操作',
      icon: RefreshCw,
      action: () => { wsManager.forceReconnect(); onClose() },
    },
    {
      id: 'shortcuts-help',
      label: '显示快捷键帮助',
      category: '操作',
      icon: Keyboard,
      shortcut: 'Shift+?',
      action: () => { toggleShortcutsOverlay(); onClose() },
    },
    {
      id: 'zoom-in',
      label: `放大字体（当前 ${(fontZoom * 100).toFixed(0)}%）`,
      category: '操作',
      icon: ZoomIn,
      action: () => { setFontZoom(fontZoom + 0.1); onClose() },
    },
    {
      id: 'zoom-out',
      label: `缩小字体（当前 ${(fontZoom * 100).toFixed(0)}%）`,
      category: '操作',
      icon: ZoomOut,
      action: () => { setFontZoom(fontZoom - 0.1); onClose() },
    },
    {
      id: 'cycle-density',
      label: `切换行密度（当前：${densityLabel}）`,
      category: '操作',
      icon: Rows3,
      action: () => { cycleDensity(); onClose() },
    },
    {
      id: 'emergency-stop',
      label: '紧急停止（撤所有未决单 + 停所有策略）',
      category: '危险',
      icon: AlertOctagon,
      shortcut: 'Ctrl+Shift+E',
      action: () => { void handleEmergencyStop() },
    },
  ], [liveTheme, toggleTheme, fontZoom, setFontZoom, cycleDensity, densityLabel, onNavigate, onClose, handleEmergencyStop])

  // filter / 分组
  const filtered = useMemo<CommandItem[]>(() => {
    const q = state.query.trim().toLowerCase()
    if (!q) {
      // 无 query：最近使用置顶（重写 category 为 'recent'）
      const recentCmds: CommandItem[] = recentIds
        .map((id) => allCommands.find((c) => c.id === id))
        .filter((c): c is CommandItem => c !== undefined)
        .map((c) => ({ ...c, category: 'recent' as const }))
      const others = allCommands.filter((c) => !recentIds.includes(c.id))
      return [...recentCmds, ...others]
    }
    const matched = allCommands.filter(
      (c) =>
        c.label.toLowerCase().includes(q) ||
        (c.keywords?.toLowerCase().includes(q) ?? false) ||
        c.category.toLowerCase().includes(q),
    )
    // AI 候选项始终垫一份(query 非空时), 让用户即便有 deterministic 命中
    // 也能 ArrowDown 切到自然语言路径
    return matched
  }, [allCommands, recentIds, state.query])

  // 分组渲染（保留 CATEGORY_ORDER 顺序）
  const groups = useMemo(() => {
    const result: Array<{ category: CommandCategory; items: CommandItem[] }> = []
    for (const cat of CATEGORY_ORDER) {
      const items = filtered.filter((c) => c.category === cat)
      if (items.length > 0) result.push({ category: cat, items })
    }
    return result
  }, [filtered])

  // flatList：键盘导航在分组之间连续
  const flatList = useMemo(() => groups.flatMap((g) => g.items), [groups])

  // R50-01：当前高亮 option 的稳定 id（输入框 aria-activedescendant 引用）
  // 仅在有候选项且 selectedIndex 命中范围时挂载，避免 AT 朗读"幽灵 option"
  const activeOptionId = flatList.length > 0 && state.selectedIndex >= 0 && state.selectedIndex < flatList.length
    ? optionIdAt(state.selectedIndex)
    : undefined

  const executeAt = useCallback((idx: number) => {
    const cmd = flatList[idx]
    if (!cmd) return
    // 真实底层 id（recent 重写过 category 但 id 不变）
    const next = [cmd.id, ...recentIds.filter((x) => x !== cmd.id)].slice(0, RECENT_MAX)
    setRecentIds(next)
    saveRecent(next)
    cmd.action()
  }, [flatList, recentIds])

  // K2-005: ESC/方向键/Enter 从 input 上移到面板容器 (panelRef div) 处理 —
  // 焦点在「清除」按钮/候选项上时 ESC 也能关面板、方向键也能导航;
  // 输入框聚焦时行为不变 (Enter 执行高亮项、上下键导航)。
  // Enter 且目标为 BUTTON (候选项/清除按钮) 时交给原生 click 语义, 避免双执行。
  function handleKeyDown(e: React.KeyboardEvent) {
    if (e.key === 'Escape') {
      onClose()
      return
    }
    if (e.key === 'Enter' && (e.target as HTMLElement | null)?.tagName === 'BUTTON') {
      return
    }
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      // K2-061: 空列表时 early-return, 避免 selectedIndex 落入非法态 -1
      if (flatList.length === 0) return
      if (e.key === 'ArrowDown') {
        dispatch({ type: 'arrow_down', max: flatList.length - 1 })
      } else {
        dispatch({ type: 'arrow_up', max: flatList.length - 1 })
      }
      return
    }
    if (e.key === 'Enter') {
      e.preventDefault()
      executeAt(state.selectedIndex)
    }
  }

  useEffect(() => {
    if (!open) return
    const el = listRef.current?.querySelector(`[data-flat-index="${state.selectedIndex}"]`)
    el?.scrollIntoView({ block: 'nearest' })
  }, [state.selectedIndex, open])

  if (!open) return null

  return createPortal(
    <div
      className="fixed inset-0 z-[60] flex items-start justify-center bg-black/60 pt-[18vh] backdrop-blur-sm"
      style={zoomStyle}
      role="dialog"
      aria-modal="true"
      aria-label="命令面板"
      onClick={(e) => { if (e.target === e.currentTarget) onClose() }}
    >
      <div
        ref={panelRef}
        className="w-full min-w-[320px] max-w-xl overflow-hidden rounded-xl border bg-card shadow-2xl"
        onKeyDown={handleKeyDown}
      >
        {/* 输入栏 */}
        <div className="flex items-center gap-2 border-b px-3.5">
          <Search className="h-4 w-4 shrink-0 text-muted-foreground" />
          <input
            ref={inputRef}
            value={state.query}
            onChange={(e) => dispatch({ type: 'set_query', query: e.target.value })}
            placeholder="输入命令或搜索…"
            aria-label="命令搜索"
            className="flex-1 border-0 bg-transparent py-3.5 text-sm outline-none placeholder:text-muted-foreground"
            // R50-01：WAI-ARIA Combobox 模式 — 让 AT 在 Ctrl+K 打开后正确朗读
            // "组合框，命令搜索，X 个候选" 并随 ArrowDown/Up 朗读当前高亮命令
            role="combobox"
            aria-autocomplete="list"
            aria-expanded={flatList.length > 0}
            aria-controls={LISTBOX_ID}
            {...(activeOptionId ? { 'aria-activedescendant': activeOptionId } : {})}
          />
          {state.query && (
            <button
              type="button"
              onClick={() => dispatch({ type: 'set_query', query: '' })}
              className="rounded px-1 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
              aria-label="清除搜索"
            >
              清除
            </button>
          )}
        </div>

        {/* 命令列表 */}
        <div
          ref={listRef}
          className="max-h-80 overflow-y-auto py-1"
          // R50-01：listbox 容器锚 id（combobox aria-controls 关联目标）+ role + 命名
          id={LISTBOX_ID}
          role="listbox"
          aria-label="命令列表"
        >
          {flatList.length === 0 ? (
            <div className="py-8 text-center text-sm text-muted-foreground" role="presentation">无匹配结果</div>
          ) : (
            groups.map((group) => {
              const tone = CATEGORY_TONE[group.category]
              return (
                <div key={group.category}>
                  <div className="flex items-center gap-1.5 px-3 pb-1 pt-2 text-[9px] font-semibold uppercase tracking-wider text-muted-foreground">
                    {group.category === 'recent' && <History className="h-3 w-3" />}
                    {tone.label}
                  </div>
                  {group.items.map((cmd) => {
                    const flatIdx = flatList.indexOf(cmd)
                    const selected = flatIdx === state.selectedIndex
                    const Icon = cmd.icon
                    return (
                      <button
                        key={cmd.id}
                        data-flat-index={flatIdx}
                        // R50-01：每个候选项挂稳定 id + role=option + aria-selected
                        // 让 aria-activedescendant 命中并让 AT 朗读"X 选项 of N"
                        id={optionIdAt(flatIdx)}
                        role="option"
                        aria-selected={selected}
                        tabIndex={-1}
                        className={cn(
                          'group flex w-full items-center gap-3 px-3 py-2 text-sm transition-colors',
                          selected
                            ? 'bg-primary/10 text-foreground'
                            : 'text-muted-foreground hover:bg-muted',
                        )}
                        onClick={() => executeAt(flatIdx)}
                        onMouseEnter={() => dispatch({ type: 'set_index', index: flatIdx })}
                      >
                        {/* 选中态左侧色条 */}
                        <span
                          className={cn(
                            'h-5 w-0.5 rounded-full transition-opacity',
                            selected ? 'bg-primary opacity-100' : 'opacity-0',
                          )}
                          aria-hidden="true"
                        />
                        <Icon className={cn('h-4 w-4 shrink-0', tone.color)} />
                        <span className="flex-1 text-left">
                          {highlightMatch(cmd.label, state.query.trim())}
                        </span>
                        {cmd.shortcut && <ShortcutKbd shortcut={cmd.shortcut} />}
                      </button>
                    )
                  })}
                </div>
              )
            })
          )}
        </div>

        {/* 底部键盘提示栏 */}
        <div className="flex items-center gap-3 border-t bg-muted/30 px-3.5 py-1.5 text-[10px] text-muted-foreground">
          <span className="flex items-center gap-1">
            <kbd className="rounded border border-border/60 bg-card px-1 py-0.5 font-mono text-[9px]">↑</kbd>
            <kbd className="rounded border border-border/60 bg-card px-1 py-0.5 font-mono text-[9px]">↓</kbd>
            选择
          </span>
          <span className="flex items-center gap-1">
            <kbd className="rounded border border-border/60 bg-card px-1 py-0.5 font-mono text-[9px]">↵</kbd>
            执行
          </span>
          <span className="flex items-center gap-1">
            <kbd className="rounded border border-border/60 bg-card px-1 py-0.5 font-mono text-[9px]">ESC</kbd>
            关闭
          </span>
          <span className="ml-auto font-mono">{flatList.length} 条命令</span>
        </div>
      </div>
      {/* K2-058: 危险命令二次确认对话框 (useConfirm portal) — 函数调用内联渲染,
        避免 useConfirm 每 render 新建 ConfirmDialog 组件 identity 导致对话框重挂载 */}
      {DangerConfirmDialog()}
    </div>,
    document.body,
  )
}
