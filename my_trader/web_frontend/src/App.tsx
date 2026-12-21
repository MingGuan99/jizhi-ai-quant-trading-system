import type { useShortcutRegistration } from '@/hooks/useShortcuts'
import { useEffect, useState, useRef, useCallback, type CSSProperties, Suspense } from 'react'
import { TooltipProvider } from '@/components/ui/tooltip'
import { Toaster } from '@/components/ui/sonner'
import { Sidebar, type AppView } from '@/components/Sidebar'
import { isAppView } from '@/components/Sidebar.routes'
import { TopTabBar } from '@/components/layouts/TopTabBar'
import { WindowChrome } from '@/components/layouts/WindowChrome'
import { ErrorBoundary } from '@/components/ErrorBoundary'
import { LoginPage } from '@/components/views/LoginPage'
import { requestNotifyPermission } from '@/lib/notify'
import { ConnectionBanner, MarketSessionBadge } from '@/components/layouts/ConnectionBanner'
import { useTradingSession } from '@/lib/tradingSession'
// R11 ⚖C-8（2026-09-24 裁决）：Windows 待重启防御 —— 只读检测（后端）→ 顶部横幅
import { HostRebootBanner } from '@/components/layouts/HostRebootBanner'
import { PolicyTurnAlarm } from '@/components/layouts/PolicyTurnAlarm'
// R11-C-5①：后端多次启动失败（退避放弃）后的自救弹窗 —— 此前 Rust 侧
// `backend-restart-gave-up` 事件**零消费**，5 次崩溃后前端静默躺平。
import { BackendCrashRecovery } from '@/components/common/BackendCrashRecovery'
import { lazyWithRetry } from '@/lib/lazyWithRetry'
import { useConnectionToast } from '@/hooks/useConnectionToast'
import { useUrlInstrument, isFocusWindow, getInitialViewFromUrl } from '@/hooks/useUrlInstrument'
import { useResearchNavigation } from '@/hooks/useResearchNavigation'
import { useInstrumentSync, broadcastInstrumentChange } from '@/hooks/useMultiWindow'
import { useNotifications } from '@/hooks/useNotifications'
import { useAlertNotifier } from '@/hooks/useAlertNotifier'
import { useApprovalNotifier } from '@/hooks/useApprovalNotifier'
import { useGlobalShortcuts, registerShortcut, unregisterShortcut } from '@/hooks/useShortcuts'
import { triggerEmergencyStop, fetchAuthConfig } from '@/lib/auth'
import { clearAuthStorage } from '@/lib/jwt'
import {
  onTrayEmergencyStop,
  setTrayStatus,
  getIsTauri,
  startSshTunnel,
  tunnelStatus,
  getCurrentWindowLabel,
} from '@/lib/tauri'
import { loadTunnelConfig, migrateLegacyTunnelData } from '@/lib/secureStore'
import { useSessionTimeout } from '@/hooks/useSessionTimeout'
import { useSessionRefresh } from '@/hooks/useSessionRefresh'
import { useCrossTabAuthSync } from '@/hooks/useCrossTabAuthSync'
import { useAppStore } from '@/stores/app'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { setPendingPanel } from '@/lib/navIntent'
import type { DockviewPanelId } from '@/components/layouts/dockviewPanels.registry'
import { FontZoomProvider } from '@/contexts/font-zoom'
import { useFontZoomState } from '@/contexts/font-zoom.hooks'
import { RowDensityProvider } from '@/contexts/row-density'
import { ShortcutsOverlay } from '@/components/layouts/ShortcutsOverlay'
import { toggleShortcutsOverlay } from '@/components/layouts/ShortcutsOverlay.controller'
import { SessionTimeoutWarning } from '@/components/layouts/SessionTimeoutWarning'
import { useTradingShortcuts } from '@/hooks/useTradingShortcuts'
import { CommandPalette } from '@/components/layouts/CommandPalette'
import { SettingsPanel } from '@/components/views/SettingsPanel'
import { OPEN_SETTINGS_EVENT } from '@/lib/uiEvents'
import { BottomStatusBar } from '@/components/layouts/BottomStatusBar'
import { cn } from '@/lib/utils'
// K2-020：websocket 单例不再静态副作用导入——公开分享页（?share=TOKEN，免登录）也走
// App 模块图，静态 import 会让分享页无条件发起 WS 连接/leader 选举（已登录同源浏览器
// 还以 follower 加入 BroadcastChannel 接收全量交易状态帧）。改为 AppInner 挂载后动态加载。
// P1-3 修复 (2026-07-22): 接线分享视图路由 (?share=TOKEN), 此前 SharedBacktestView 实现完整但 App.tsx 未挂载.
import { SharedBacktestView } from '@/components/backtest'

// ============================================================
// Lazy-loaded views — 按业务域分组
// ============================================================

// 布局
const FocusedSymbolLayout = lazyWithRetry(() => import('@/components/layouts/FocusedSymbolLayout').then(m => ({ default: m.FocusedSymbolLayout })))

// 核心视图
const SetupView = lazyWithRetry(() => import('@/components/views/SetupView').then(m => ({ default: m.SetupView })))
const DashboardView = lazyWithRetry(() => import('@/components/views/DashboardView').then(m => ({ default: m.DashboardView })))
// 2026-12-09 用户裁决：市场概览独立页（首页不再承担全市场榜单阅读）
const MarketOverviewView = lazyWithRetry(() => import('@/components/views/MarketOverviewView').then(m => ({ default: m.MarketOverviewView })))
const PreopenBriefView = lazyWithRetry(() => import('@/components/views/PreopenBriefView').then(m => ({ default: m.PreopenBriefView })))
const IntelReadingView = lazyWithRetry(() => import('@/components/views/IntelReadingView').then(m => ({ default: m.IntelReadingView })))
const NewsView = lazyWithRetry(() => import('@/components/views/NewsView').then(m => ({ default: m.NewsView })))
const WorkspaceView = lazyWithRetry(() => import('@/components/views/WorkspaceView').then(m => ({ default: m.WorkspaceView })))
const DiagnosticsView = lazyWithRetry(() => import('@/components/views/DiagnosticsView').then(m => ({ default: m.DiagnosticsView })))
const GateHealthView = lazyWithRetry(() => import('@/components/views/GateHealthView').then(m => ({ default: m.GateHealthView })))
const ScheduledTasksView = lazyWithRetry(() => import('@/components/views/ScheduledTasksView').then(m => ({ default: m.ScheduledTasksView })))
const IntelOpsView = lazyWithRetry(() => import('@/components/views/IntelOpsView').then(m => ({ default: m.IntelOpsView })))
const IntelCollectionView = lazyWithRetry(() => import('@/components/views/IntelCollectionView').then(m => ({ default: m.IntelCollectionView })))

// 交易执行
const PositionsView = lazyWithRetry(() => import('@/components/views/PositionsView').then(m => ({ default: m.PositionsView })))
const OrdersView = lazyWithRetry(() => import('@/components/views/OrdersView').then(m => ({ default: m.OrdersView })))
const TradesView = lazyWithRetry(() => import('@/components/views/TradesView').then(m => ({ default: m.TradesView })))
const FundsTransferView = lazyWithRetry(() => import('@/components/views/FundsTransferView').then(m => ({ default: m.FundsTransferView })))
// [AI原生平台] 算法订单 (TWAP/VWAP/ICEBERG/POV) 顶级 UI 已隐藏 (2026-05-16):
//   - AI 工具 place_algo_order / place_algo_order_by_preset (自然语言入口) — 保留
//   - OrderEntry "执行方式" 下拉 + 10 个内置 preset — 保留
//   - RemoteStrategy.execute_algo() 策略层 — 保留
//   - AlgoOrdersView.tsx 文件保留供未来 feature flag 复用, 不再挂顶级路由
// const AlgoOrdersView = lazy(...)
// 篮子下单顶级 UI 已隐藏 (2026-05-16):
//   - AI 工具 submit_basket_order — 保留
//   - RemoteStrategy.execute_basket() 策略层 — 保留
//   - BasketView.tsx + basket.ts buffer 文件保留供未来 feature flag 复用
// const BasketView = lazy(...)

// 特品交易
// [AI原生平台] 以下功能已下沉为 AI 工具，前端入口已移除。
// 内核保留于 python/ai_tools/tools/cash_management.py / conditional.py / overnight.py / after_hours.py。
// R11 ⚖B-5/B-8=b (2026-09-24 用户裁决): 条件单 + 打新恢复**精简 UI**（止损与打新是散户刚需
//   且低频高危；条件单引擎全链现成，UI 是薄层）。其余（逆回购/盘后/篮子）**维持 AI-only**。
const ConditionalOrdersView = lazyWithRetry(() => import('@/components/views/ConditionalOrdersView').then(m => ({ default: m.ConditionalOrdersView })))
const IpoView = lazyWithRetry(() => import('@/components/views/IpoView').then(m => ({ default: m.IpoView })))
// const ReverseRepoView = lazy(...)
// const OvernightOrdersView = lazy(...)
// const AfterHoursView = lazy(...) — 盘后固定价格交易维持 AI-only（after_hours_* 工具）

// 风控与合规
const RiskView = lazyWithRetry(() => import('@/components/views/RiskView').then(m => ({ default: m.RiskView })))
const AlertsView = lazyWithRetry(() => import('@/components/views/AlertsView').then(m => ({ default: m.AlertsView })))
const AuditLogView = lazyWithRetry(() => import('@/components/views/AuditLogView').then(m => ({ default: m.AuditLogView })))
// [AI原生平台 Phase 1 S1.6] AI 工具审批工作流
const ApprovalsView = lazyWithRetry(() => import('@/components/views/ApprovalsView').then(m => ({ default: m.ApprovalsView })))
// DSH 迁移 (2026-08-17): AgentRunView / ChatView / ExplainView / RLHFView /
// KGView / MultimodalView 随自研 AI 层删除 —— AI 对话控制台移交 dsh.
// [AI原生平台 Phase 4 闭环 & 持续学习] S4.1-S4.3 运营面板
const ShadowView = lazyWithRetry(() => import('@/components/views/ShadowView').then(m => ({ default: m.ShadowView })))
const ABLiveView = lazyWithRetry(() => import('@/components/views/ABLiveView').then(m => ({ default: m.ABLiveView })))
const CounterfactualView = lazyWithRetry(() => import('@/components/views/CounterfactualView').then(m => ({ default: m.CounterfactualView })))
// [Phase 2 S2.1-S2.3 L1 集成, 2026-05-24] Lakehouse 浏览 (Iceberg + DuckDB + in-house FeatureStore)
// 集成审计 F5 修复 — lakehouse 模块本来"无 REST 路由 / 看不见", 本视图填这个缺
const LakehouseView = lazyWithRetry(() => import('@/components/views/LakehouseView').then(m => ({ default: m.LakehouseView })))
const ComplianceView = lazyWithRetry(() => import('@/components/views/ComplianceView').then(m => ({ default: m.ComplianceView })))
const DataQualityView = lazyWithRetry(() => import('@/components/views/DataQualityView').then(m => ({ default: m.DataQualityView })))
// 策略与研究
const StrategiesView = lazyWithRetry(() => import('@/components/views/StrategiesView').then(m => ({ default: m.StrategiesView })))
const StrategyMarketplaceView = lazyWithRetry(() => import('@/components/views/StrategyMarketplaceView').then(m => ({ default: m.StrategyMarketplaceView })))
const BacktestView = lazyWithRetry(() => import('@/components/views/BacktestView').then(m => ({ default: m.BacktestView })))
const PerformanceView = lazyWithRetry(() => import('@/components/views/PerformanceView').then(m => ({ default: m.PerformanceView })))
const JournalView = lazyWithRetry(() => import('@/components/views/JournalView').then(m => ({ default: m.JournalView })))
const FactorResearchView = lazyWithRetry(() => import('@/components/views/FactorResearchView').then(m => ({ default: m.FactorResearchView })))
const PoolsView = lazyWithRetry(() => import('@/components/views/PoolsView').then(m => ({ default: m.PoolsView })))
// R12 P-4（2026-09-24 裁决执行单元 E5）：题材库浏览页（后端 /api/intel/themes 既有公开端点）。
const ThemesView = lazyWithRetry(() => import('@/components/views/ThemesView').then(m => ({ default: m.ThemesView })))
const MarketStateView = lazyWithRetry(() => import('@/components/views/MarketStateView').then(m => ({ default: m.MarketStateView })))
// R12-e O-1 裁决 B（2026-09-24 执行单元 E8）：st 逻辑假设台账（读=登录 / 写=admin）。
const StHypothesesView = lazyWithRetry(() => import('@/components/views/StHypothesesView').then(m => ({ default: m.StHypothesesView })))
// R10-F-4-4: 关于 / 数据管理 独立视图（此前仅经 SettingsPanel 内嵌渲染）
const AboutView = lazyWithRetry(() => import('@/components/views/AboutView'))

const LS_VIEW = 'hx-active-view'
const VALID_VIEWS: AppView[] = [
  'dashboard', 'marketOverview', 'workspace', 'preopenBrief', 'decisionDaily', 'policyNews', 'news',
  'positions', 'orders', 'trades',
  // [AI原生平台 2026-05-16] 'algo' / 'basket' / 'afterHours' 顶级 UI 已隐藏:
  //   - algo: AI 工具 + OrderEntry "执行方式" 二级 + RemoteStrategy.execute_algo() (3 层非 UI 入口仍可用)
  //   - basket: AI 工具 submit_basket_order + RemoteStrategy.execute_basket() (2 层非 UI 入口仍可用)
  //   - afterHours: AI 工具 after_hours_*
  // R11 ⚖B-5/B-8=b: 'conditional' / 'ipo' 恢复精简 UI（其余维持 AI-only）。
  'conditional', 'ipo',
  'strategies', 'marketplace', 'backtest', 'performance', 'journal',
  'risk', 'alerts', 'audit', 'compliance', 'dataQuality', 'diagnostics',
  // R17 (2026-08-27): 门禁健康页
  'gateHealth',
  // W2：计划任务一览
  'scheduledTasks',
  'intelOps',
  'intelCollection',
  'factorResearch',
  'pools',
  // R12 P-4（E5）：题材库浏览页
  'themes',
  'marketState',
  // R12-e O-1 裁决 B（E8）：st 假设台账
  'sthypo',
  'fundsTransfer',
  'approvals',
  // Phase 4 闭环 & 持续学习
  'shadow', 'abLive', 'counterfactual',
  // Phase 2 S2.1-S2.3 L1 集成
  'lakehouse',
  // R10-F-4-4 (2026-09-22 第十轮复核批次 8): 关于 / 数据管理 顶级视图
  'about',
]

// 旧本地存储 / URL 中可能仍有 'algo' / 'basket' / 'quotes' view 名; 自动重定向到 workspace
// ('quotes' 行情列表页已下线 —— 看盘交给同花顺 / 东方财富, 自选股仍保留在 workspace 面板)
// DSH 迁移 (2026-08-17): agentRun / chat / explain / rlhf / kg / multimodal /
// modelSettings 顶级视图随自研 AI 层删除, 旧 LS/URL 引用统一重定向 workspace.
const REMOVED_VIEWS = new Set<string>([
  'algo', 'basket', 'quotes', 'visualEditor',
  'agentRun', 'chat', 'explain', 'rlhf', 'kg', 'multimodal', 'modelSettings',
])

// 旧版本里这些 view 是独立全屏页，现已统一搬入 workspace 作为 dockview 面板。
// 读到旧值时自动重定向到 'workspace'，让用户在 workspace 里"添加面板 → X"看到对应内容。
const LEGACY_VIEW_TO_PANEL = new Set([
  'classic',  // 旧 classic 终端布局已是 workspace 内置预设
  'compare', 'timeSales', 'dom', 'tca', 'scanner', 'heatmap', 'attribution',
])

function migrateLegacyView(raw: string | null): AppView | null {
  if (!raw) return null
  if (LEGACY_VIEW_TO_PANEL.has(raw)) {
    if (raw === 'classic') {
      if (!safeGetLs('hx-workspace-preset')) {
        safeSetLs('hx-workspace-preset', 'classic')
      }
    } else {
      // C-P2-3: 研究工作区等子窗 view=compare/news… → workspace 并挂起对应 dock 面板
      setPendingPanel(raw as DockviewPanelId)
      if (raw === 'compare' && !safeGetLs('hx-workspace-preset')) {
        safeSetLs('hx-workspace-preset', 'research')
      }
    }
    return 'workspace'
  }
  // algo / basket 顶级 UI 已隐藏; 旧 LS / URL 引用回退到 workspace, 用户改走 OrderEntry "执行方式" / AI Copilot
  if (REMOVED_VIEWS.has(raw)) return 'workspace'
  // [A5 审计修复 2026-08-05] walkforward / factor_signal 为 TopTabBar 非 AppView 菜单项,
  // 正常点击经 navIntent.resolveMenuNav 分别落到 backtest / factorResearch;
  // 旧 LS_VIEW / URL 直达值同步映射, 避免被当无效值丢弃后回到 workspace.
  if (raw === 'walkforward') return 'backtest'
  if (raw === 'factor_signal') return 'factorResearch'
  return VALID_VIEWS.includes(raw as AppView) ? (raw as AppView) : null
}

// a11y：每个顶层视图的中文标题，渲染为 sr-only <h1> 供屏幕阅读器 landmark 导航。
// 与 Sidebar/TopTabBar 的视觉标签同源；新增 AppView 时须同步补此处。
const VIEW_TITLES: Record<AppView, string> = {
  setup: '系统设置',
  dashboard: '仪表盘',
  marketOverview: '市场概览',
  decisionDaily: '决策日报',
  policyNews: '盘中政策快讯',
  news: '财经资讯',
  workspace: '交易终端',
  positions: '持仓',
  orders: '委托',
  trades: '成交',
  fundsTransfer: '资金调拨',
  // R11 ⚖B-5/B-8=b：条件单 / 打新恢复精简 UI
  conditional: '条件单',
  ipo: '新股申购',
  strategies: '策略',
  marketplace: '策略市场',
  backtest: '回测引擎',
  performance: '业绩分析',
  journal: '交易日志',
  risk: '风险监控',
  diagnostics: '系统诊断',
  gateHealth: '门禁健康',
  scheduledTasks: '计划任务',
  intelOps: '投研平台运维',
  intelCollection: '信息采集',
  alerts: '告警',
  audit: '审计日志',
  compliance: '合规报告',
  dataQuality: '数据质量',
  factorResearch: '因子研究',
  pools: '股票池',
  preopenBrief: '盘前简报',
  themes: '题材库',
  marketState: '市场自适应',
  sthypo: 'st 假设台账',
  approvals: 'AI 工具审批',
  shadow: '影子交易',
  abLive: 'A/B 实验',
  counterfactual: '反事实分析',
  lakehouse: 'Lakehouse 浏览',
  about: '关于 / 数据管理',
}

function AppInner() {
  const tradingSession = useTradingSession()
  const focused = isFocusWindow()
  const authenticated = useAppStore((s) => s.authenticated)
  const authRequired = useAppStore((s) => s.authRequired)
  const setAuth = useAppStore((s) => s.setAuth)
  const setAuthRequired = useAppStore((s) => s.setAuthRequired)
  const enterAuthDisabledMode = useAppStore((s) => s.enterAuthDisabledMode)

  const { view, navigate: setView, context, updateContext } = useResearchNavigation(() => {
    // 子窗口启动时若 URL 指定了 ?view=foo，优先用它（多屏布局预设需要）
    const fromUrl = migrateLegacyView(getInitialViewFromUrl())
    if (fromUrl) return fromUrl
    const fromLs = migrateLegacyView(safeGetLs(LS_VIEW))
    // 首次启动 (Tauri 桌面壳): 若从未完成设置向导，引导到 SetupView
    if (getIsTauri() && !safeGetLs('hx-setup-completed')) {
      return 'setup'
    }
    return fromLs ?? 'workspace'
  })
  const researchViewProps = { context, onContextChange: updateContext, onNavigate: setView }
  const [commandPaletteOpen, setCommandPaletteOpen] = useState(false)
  const [settingsOpen, setSettingsOpen] = useState(false)
  const [sidebarCollapsed, setSidebarCollapsed] = useState<boolean>(() => {
    return safeGetLs('hx-sidebar-collapsed') === '1'
  })
  useEffect(() => {
    safeSetLs('hx-sidebar-collapsed', sidebarCollapsed ? '1' : '0')
  }, [sidebarCollapsed])

  const { fontZoom, setFontZoom } = useFontZoomState()
  const colorblindMode = useAppStore((s) => s.colorblindMode)

  useEffect(() => { safeSetLs(LS_VIEW, view) }, [view])

  // Sidebar / NoProviderBanner / navIntent.openSettings 等 dispatch → 弹开设置
  useEffect(() => {
    const onOpen = () => setSettingsOpen(true)
    window.addEventListener(OPEN_SETTINGS_EVENT, onOpen)
    return () => window.removeEventListener(OPEN_SETTINGS_EVENT, onOpen)
  }, [])

  // SetupView 首次完成设置后 dispatch → 导航到指定视图
  useEffect(() => {
    const onNavigate = (e: Event) => {
      const detail = (e as CustomEvent<{ view: string }>).detail
      if (detail?.view && isAppView(detail.view)) {
        setView(detail.view as AppView)
      }
    }
    window.addEventListener('hx:navigate', onNavigate)
    return () => window.removeEventListener('hx:navigate', onNavigate)
  }, [setView])

  // 同步当前 view 到 CopilotContext 的 effect 已随 Copilot 删除 (DSH 迁移 2026-08-17)

  // 2026-07-24：启动探测后端鉴权开关。MT_WEB_REQUIRE_AUTH=false 时跳过 LoginPage，
  // 影子会话与登录后 admin 同权（enterAuthDisabledMode）；探测失败保守按「需要登录」处理。
  // 2026-08-13：后端改由 Rust 侧在 setup 阶段自动拉起（仅 release 构建），前端只负责
  // 带重试探测后端鉴权开关——后端冷启动需数秒，避免误判「需要登录」直进登录页报网络错误。
  useEffect(() => {
    let cancelled = false
    void (async () => {
      let cfg: Awaited<ReturnType<typeof fetchAuthConfig>> = null
      const deadline = Date.now() + 15_000
      while (!cancelled && Date.now() < deadline) {
        cfg = await fetchAuthConfig()
        if (cfg !== null) break
        await new Promise((r) => setTimeout(r, 500))
      }
      if (cancelled) return
      if (cfg === null) {
        setAuthRequired(true)
        return
      }
      if (!cfg.require_auth) {
        enterAuthDisabledMode()
        return
      }
      // 后端开启鉴权：清掉上次免认证残留的匿名影子，避免误跳过登录
      if (safeGetLs('hx_auth_mode') === 'disabled') {
        clearAuthStorage()
        setAuth(false, '', '')
      }
      setAuthRequired(true)
    })()
    return () => { cancelled = true }
  }, [setAuthRequired, enterAuthDisabledMode, setAuth])

  // K2-020：websocket 单例延迟到主界面挂载后加载（模块加载即 wsManager.connect()），
  // 分享页（?share=TOKEN）提前 return 不执行此 effect，不再发起 WS 连接/leader 选举。
  // ES 模块缓存保证只加载一次，StrictMode 双挂载也无害。
  useEffect(() => {
    void import('@/stores/websocket')
  }, [])

  useConnectionToast()
  useUrlInstrument()
  // 多窗口 instrument 同步 (接线 useInstrumentSync + broadcastInstrumentChange, 非重复建设):
  //   useUrlInstrument 管"单窗口 URL ↔ store"; useInstrumentSync 管"窗口间 store 同步" (BroadcastChannel)。
  //   - 主窗口 selectedInstrument 变化 → broadcastInstrumentChange 推给 sibling
  //   - sibling 挂载时 useInstrumentSync 发 request_current → 主窗口回 current → sibling setSelectedInstrument
  //   - skipFirstBroadcastRef 跳过首次: 避免 sibling 挂载时广播 LS 旧值覆盖主窗口当前值
  //   - getCurrentInstrumentId 直接读 store (useCallback 空依赖), 避免 useInstrumentSync useEffect 频繁重注册
  const selectedInstrument = useAppStore((s) => s.selectedInstrument)
  const setSelectedInstrument = useAppStore((s) => s.setSelectedInstrument)
  const getCurrentInstrumentId = useCallback(() => useAppStore.getState().selectedInstrument ?? null, [])
  useInstrumentSync(setSelectedInstrument, getCurrentInstrumentId)
  const skipFirstBroadcastRef = useRef(true)
  useEffect(() => {
    if (skipFirstBroadcastRef.current) {
      skipFirstBroadcastRef.current = false
      return
    }
    if (selectedInstrument) broadcastInstrumentChange(selectedInstrument)
  }, [selectedInstrument])
  useNotifications()
  useAlertNotifier()
  // [Phase 4 §5.8.4] 顶层轮询 AI 工具审批 pending 增量 -> NotificationCenter
  useApprovalNotifier()
  useGlobalShortcuts()
  const { ConfirmDialog: TradingShortcutsConfirmDialog } = useTradingShortcuts()
  const { showWarning: showSessionWarning, remainingSec, extend: extendSession, logout: sessionLogout } = useSessionTimeout()
  // D-002: 会话静默续期（后端 JWT TTL 60min vs 前端 8h 本地超时脱钩的修复）
  useSessionRefresh()
  // D-005: 跨标签页登出同步（storage 事件联动）
  useCrossTabAuthSync()

  // 鉴权后请求 OS 通知权限（点击页面后再请求，避免被浏览器拦截）
  useEffect(() => {
    if (!authenticated) return
    const handler = () => {
      void requestNotifyPermission()
      window.removeEventListener('pointerdown', handler)
    }
    window.addEventListener('pointerdown', handler, { once: true })
    return () => window.removeEventListener('pointerdown', handler)
  }, [authenticated])

  // 启动 / 登录成功后立即拉取全市场股票列表等初始数据。
  // 不依赖 WebSocket：WS 未连通时（端口被拦、后端 ws 未起）自选股 / 工作区面板也必须有
  // 全市场股票列表。WS 后续 auth_success / snapshot_loaded 会再调一次，
  // 由 initialData.ts 的 _fetchInProgress 互斥锁吞掉。
  //
  // PR-1 G6：cleanup 不再 abortFetch。根因：React StrictMode 双挂载时，第一次挂载的
  // cleanup 会 abort 在飞批量请求，而 _fetchInProgress 互斥锁让第二次挂载的调用被
  // 吞掉 → 全量 ERR_ABORTED 且永不重试。现改由 initialData 内部负责：
  // 认证丢失时自行 abort 且不重试；请求失败（含 AbortError）走 5s 重试。
  useEffect(() => {
    if (!authenticated) return
    import('@/lib/initialData').then(({ fetchInitialData, resetFetchRetryCount }) => {
      resetFetchRetryCount()
      void fetchInitialData()
    }).catch(() => {
      import('sonner').then(({ toast }) => {
        toast.warning('初始化数据加载失败，请刷新重试')
      }).catch(() => { /* sonner 不可用 */ })
    })
  }, [authenticated])

  // 系统托盘"紧急停止"菜单 → 直接走 triggerEmergencyStop
  useEffect(() => {
    let unlisten: (() => void) | undefined
    onTrayEmergencyStop(() => { void triggerEmergencyStop() }).then((u) => { unlisten = u })
    return () => { if (unlisten) unlisten() }
  }, [])

  // SEC-10 / R-P2-8: 隧道迁移与自动重连仅主窗执行（shell capability 仅授予 main）
  useEffect(() => {
    if (!getIsTauri() || !authenticated) return
    let cancelled = false
    ;(async () => {
      const label = await getCurrentWindowLabel()
      if (label !== 'main') return
      // 迁移旧 localStorage 数据到 Tauri Store + Keyring
      await migrateLegacyTunnelData()
      // 加载保存的隧道配置
      const cfg = await loadTunnelConfig()
      if (!cfg || !cfg.user_host.trim()) return
      // 检查隧道是否已在运行
      const status = await tunnelStatus()
      if (status?.running) return
      // 自动启动隧道
      if (cancelled) return
      const r = await startSshTunnel(cfg)
      if (r?.running && !cancelled) {
        if (import.meta.env.DEV) console.info('[App] SSH 隧道已自动重连')
      }
    })()
    return () => { cancelled = true }
  }, [authenticated])

  // 每秒把 PnL / 连接状态推到托盘 tooltip（仅 Tauri 桌面壳）
  const dashboardForTray = useAppStore((s) => s.dashboard)
  const connectedForTray = useAppStore((s) => s.connected)
  useEffect(() => {
    if (!getIsTauri() || !authenticated) return
    function pushTray() {
      const pnl = dashboardForTray?.total_pnl ?? 0
      const conn = connectedForTray ? '🟢 已连接' : '🔴 已断开'
      const text = `${conn} · 当日 PnL ${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)}\n极智AI量化交易终端`
      void setTrayStatus(text)
    }
    pushTray()
    const id = setInterval(pushTray, 1000)
    return () => clearInterval(id)
  }, [authenticated, dashboardForTray, connectedForTray])

  useEffect(() => {
    const defs: Parameters<typeof useShortcutRegistration>[0] = [
      { key: '?', shift: true, description: '显示快捷键帮助', action: toggleShortcutsOverlay },
      { key: '1', ctrl: true, description: '切换到仪表盘', action: () => setView('dashboard') },
      { key: '2', ctrl: true, description: '切换到行情（工作区）', action: () => setView('workspace') }, // Ctrl+2 行情: 浮层列表与 defs[] 同步, 实际跳转到 workspace 面板
      { key: '3', ctrl: true, description: '切换到持仓', action: () => setView('positions') },
      { key: '4', ctrl: true, description: '切换到委托', action: () => setView('orders') },
      { key: '5', ctrl: true, description: '切换到策略', action: () => setView('strategies') },
      { key: '6', ctrl: true, description: '切换到告警', action: () => setView('alerts') },
      { key: '7', ctrl: true, description: '切换到业绩', action: () => setView('performance') },
      { key: '8', ctrl: true, description: '切换到风险', action: () => setView('risk') },
      // C-P3-5: Ctrl+9 原与 Ctrl+2 重复指向 workspace，改挂回测入口
      { key: '9', ctrl: true, description: '切换到回测', action: () => setView('backtest') },
      { key: '0', ctrl: true, description: '切换到成交', action: () => setView('trades') },
      { key: 'j', ctrl: true, shift: true, description: '切换到交易日志', action: () => setView('journal') },
      // [AI原生平台 2026-05-16] Ctrl+Shift+B (篮子) / Ctrl+Shift+A (算法) 顶级快捷键已撤销; 走 OrderEntry / AI Copilot
      { key: 'e', ctrl: true, shift: true, description: '紧急停止 (Kill Switch)', action: () => { void triggerEmergencyStop() } },
      { key: 'b', ctrl: true, description: '折叠 / 展开 侧栏', action: () => setSidebarCollapsed((v) => !v) },
    ]
    defs.forEach(d => registerShortcut(d))
    return () => defs.forEach(d => unregisterShortcut(d.key, d.ctrl, d.shift, d.alt))
  }, [setView])

  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      // K2-024：输入框/编辑器内 Ctrl+K 不得被劫持（useGlobalShortcuts 同款 tag 守卫）——
      // 否则在搜索框/CodeMirror 等输入场景按 Ctrl+K 会吞掉默认行为并弹出命令面板。
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        setCommandPaletteOpen((v) => !v)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  // Alt+/ Copilot 抽屉快捷键已随 Copilot 删除 (DSH 迁移 2026-08-17)

  useEffect(() => {
    if (focused) return
    function onKey(e: KeyboardEvent) {
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      if (e.ctrlKey && e.shiftKey && e.key.toLowerCase() === 'l') {
        e.preventDefault()
        setView(view === 'workspace' ? 'dashboard' : 'workspace')
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [focused, setView, view])

  // 鉴权探测未完成：短暂占位，避免闪一下 LoginPage 再进主界面
  if (authRequired === null) {
    return (
      <TooltipProvider delayDuration={150}>
        <div
          data-testid="auth-bootstrap-loading"
          className="flex h-screen items-center justify-center bg-background text-sm text-muted-foreground"
        >
          正在检查认证配置…
        </div>
        <Toaster />
      </TooltipProvider>
    )
  }

  if (authRequired && !authenticated) {
    return (
      <TooltipProvider delayDuration={150}>
        <LoginPage
          onLoginSuccess={(role) => {
            const username = safeGetLs('hx_username') || ''
            setAuth(true, role, username)
          }}
        />
        <Toaster />
      </TooltipProvider>
    )
  }

  if (focused) {
    return (
      <TooltipProvider delayDuration={150}>
        <div className="fixed inset-0 flex flex-col overflow-hidden bg-background text-foreground">
          <WindowChrome />
          <div className="flex-1 overflow-hidden">
            <ErrorBoundary scope="聚焦标的窗口">
              <Suspense fallback={<div className="flex items-center justify-center h-full text-muted-foreground">加载中...</div>}>
              <FocusedSymbolLayout />
              </Suspense>
            </ErrorBoundary>
          </div>
        </div>
        {showSessionWarning && (
          <SessionTimeoutWarning
            remainingSec={remainingSec}
            onExtend={extendSession}
            onLogout={sessionLogout}
          />
        )}
      </TooltipProvider>
    )
  }

  const isStdZoom = Math.abs(fontZoom - 1) < 1e-6
  const innerScaleStyle: CSSProperties = isStdZoom
    ? {}
    : {
        width: `${100 / fontZoom}%`,
        height: `${100 / fontZoom}%`,
        transform: `scale(${fontZoom})`,
        transformOrigin: 'top left',
      }

  return (
    <TooltipProvider delayDuration={150}>
      <Toaster />
      {/* 重大政策转折点最高级别警报（2026-12-05 用户裁决）：只挂主壳，登录页/分享页不挂 */}
      <PolicyTurnAlarm />
      <div className={cn('fixed inset-0 overflow-hidden bg-background text-foreground', colorblindMode && 'colorblind-mode')} style={{ fontFamily: 'var(--font-sans)', fontSize: 12 }}>
        <div style={innerScaleStyle} className="flex h-full w-full flex-col overflow-hidden">
        <TopTabBar active={view} onSelect={setView} />
        <div className="flex flex-1 overflow-hidden">
        {sidebarCollapsed ? (
          <button
            type="button"
            onClick={() => setSidebarCollapsed(false)}
            aria-label="展开侧栏（Ctrl+B）"
            title="展开侧栏（Ctrl+B）"
            className="h-full w-1 shrink-0 cursor-pointer border-r bg-card hover:w-2 hover:bg-primary/40 transition-all"
          />
        ) : (
          <Sidebar active={view} onSelect={setView} onFontZoomChange={setFontZoom} />
        )}
        <div className="flex flex-1 flex-col overflow-hidden">
          {/* 顶部 HUD 已于 2026-12-09 按用户要求整体移除（含 PnL/敞口/资金与
              主标的徽章），不再恢复；连接状态由底部状态栏（离线可点立即重连）
              与断线 toast 承载。视觉回归据此刷新基线。 */}
          {/* 顶部环境型横幅（行情/命令/待重启）是否露出取决于宿主状态与异步
              就绪时机，故统一包一层稳定容器：视觉回归在截图期固定其占位高度
              （见 e2e/fixtures/visual.ts 的 VISUAL_STABILIZE_STYLE），避免整页
              重排把视图基线带偏。容器本身不改变原有堆叠与外观。 */}
          <div data-testid="top-banners" className="flex shrink-0 flex-col">
            {/* ConnectionBanner 只在"WS 连上但行情通道断流 / 命令通道异常 /
                MiniQMT 启动失败"时露出；纯 WS 离线由底部状态栏连接灯与
                断线 toast（含「立即重试」）承载 */}
            <ConnectionBanner session={tradingSession} />
            {/* R11 ⚖C-8：系统待重启横幅（仅 state=required 时露出；可关闭） */}
            <HostRebootBanner />
          </div>
          {/* R11-C-5①：后端退避重启放弃后的自救通道（常驻，任何视图下都能弹出） */}
          <BackendCrashRecovery />
          <main className="flex-1 overflow-hidden">
          {/* a11y：sr-only h1 让屏幕阅读器可 landmark 导航到当前视图主标题 */}
          <h1 className="sr-only">{VIEW_TITLES[view] ?? view}</h1>
          <ErrorBoundary scope={view}>
            <Suspense fallback={<div className="flex items-center justify-center h-full text-muted-foreground">加载中...</div>}>
            {view === 'setup' && <SetupView />}
            {view === 'dashboard' && <DashboardView onNavigate={setView} />}
            {view === 'marketOverview' && <MarketOverviewView onNavigate={setView} />}
            {view === 'preopenBrief' && <PreopenBriefView onNavigate={setView} />}
            {view === 'decisionDaily' && <IntelReadingView kind="daily" />}
            {view === 'policyNews' && <IntelReadingView kind="policy" />}
            {view === 'news' && <NewsView />}
            {view === 'workspace' && <WorkspaceView onSwitchView={setView} />}
            {view === 'positions' && <PositionsView onOpenMarketState={() => setView('marketState')} />}
            {view === 'orders' && <OrdersView />}
            {view === 'trades' && <TradesView />}
            {view === 'fundsTransfer' && <FundsTransferView />}
            {/* [AI原生平台] 算法订单 / 篮子下单顶级 UI 已隐藏, 走 OrderEntry "执行方式" 下拉或 AI 工具 */}
            {/* [AI原生平台] afterHours / reverseRepo 维持 AI-only，前端入口未恢复 */}
            {/* R11 ⚖B-5/B-8=b (2026-09-24 裁决): 条件单 / 打新恢复精简 UI */}
            {view === 'conditional' && <ConditionalOrdersView />}
            {view === 'ipo' && <IpoView />}
            {view === 'strategies' && <StrategiesView />}
            {view === 'marketplace' && <StrategyMarketplaceView />}
            {view === 'backtest' && <BacktestView />}
            {view === 'performance' && <PerformanceView />}
            {view === 'journal' && <JournalView />}
            {view === 'risk' && <RiskView />}
            {view === 'diagnostics' && <DiagnosticsView />}
            {view === 'gateHealth' && <GateHealthView />}
            {view === 'scheduledTasks' && <ScheduledTasksView onNavigate={setView} />}
            {view === 'intelOps' && <IntelOpsView />}
            {view === 'intelCollection' && <IntelCollectionView {...researchViewProps} />}
            {view === 'alerts' && <AlertsView />}
            {view === 'audit' && <AuditLogView />}
            {view === 'compliance' && <ComplianceView />}
            {view === 'dataQuality' && <DataQualityView />}
            {view === 'factorResearch' && <FactorResearchView />}
            {view === 'pools' && <PoolsView onSwitchView={setView} />}
            {/* R12 P-4（E5）：题材库浏览页 */}
            {view === 'themes' && <ThemesView {...researchViewProps} />}
            {view === 'marketState' && <MarketStateView {...researchViewProps} />}
            {/* R12-e O-1 裁决 B（E8）：st 假设台账 */}
            {view === 'sthypo' && <StHypothesesView />}
            {/* [A5 审计修复 2026-08-05] TopTabBar「前瞻分析 walkforward」「因子信号 factor_signal」
                为非 AppView 菜单项, 正常点击经 navIntent.resolveMenuNav 分别路由到
                backtest / factorResearch; 以下为防御性渲染分支 — 任何旧状态残留都
                保证落到对应视图, 不再出现点击后主区空白的死链. */}
            {(view as string) === 'walkforward' && <BacktestView />}
            {(view as string) === 'factor_signal' && <FactorResearchView />}
            {/* [AI原生平台 Phase 1 S1.6] AI 工具审批工作流 */}
            {view === 'approvals' && <ApprovalsView />}
            {/* DSH 迁移 (2026-08-17): agentRun/chat/explain/rlhf/kg/multimodal
                渲染分支随视图删除 */}
            {/* [AI原生平台 Phase 4] 闭环 & 持续学习 — S4.1-S4.3 */}
            {view === 'shadow' && <ShadowView />}
            {view === 'abLive' && <ABLiveView />}
            {view === 'counterfactual' && <CounterfactualView />}
            {/* [Phase 2 S2.1-S2.3 L1 集成] Lakehouse 浏览 */}
            {view === 'lakehouse' && <LakehouseView />}
            {/* R10-F-4-4：关于 / 数据管理（报障三件套 / 数据盘水位 / 换机导出 / 授权） */}
            {view === 'about' && <AboutView />}
            </Suspense>
            </ErrorBoundary>
        </main>
          <BottomStatusBar marketSession={<MarketSessionBadge session={tradingSession} />} />
        </div>
        </div>
        </div>
      </div>
      <ShortcutsOverlay />
      <CommandPalette open={commandPaletteOpen} onClose={() => setCommandPaletteOpen(false)} onNavigate={setView} />
      <SettingsPanel open={settingsOpen} onClose={() => setSettingsOpen(false)} onFontZoomChange={setFontZoom} />
      {/* CopilotDrawer 已随自研 AI 层删除 (DSH 迁移 2026-08-17) */}
      {/* R58 收尾：F1/F2 快捷键 useConfirm 二次确认的 portal 渲染 */}
      {TradingShortcutsConfirmDialog ? <TradingShortcutsConfirmDialog /> : null}
      {showSessionWarning && (
        <SessionTimeoutWarning
          remainingSec={remainingSec}
          onExtend={extendSession}
          onLogout={sessionLogout}
        />
      )}
    </TooltipProvider>
  )
}

export default function App() {
  // P1-3 修复 (2026-07-22): ?share=TOKEN 公开分享页, 绕过鉴权直接渲染 SharedBacktestView.
  // ExportDialog 生成的分享链接终点此前无 UI, 现接线. token 经 URL 传递, 组件内 fetch 公开端点.
  // 放在 App 组件顶部 (所有 hooks 之前), 避免 AppInner 内 rules-of-hooks 违规;
  // 分享页为只读视图, 不需要 FontZoom/RowDensity/Copilot provider.
  const shareToken = typeof window !== 'undefined'
    ? new URLSearchParams(window.location.search).get('share')
    : null
  if (shareToken) {
    return (
      <TooltipProvider delayDuration={150}>
        {/* F-P3-11: 提供退出入口——去掉 share 参数回到主应用 */}
        <SharedBacktestView
          token={shareToken}
          onExit={() => {
            const url = new URL(window.location.href)
            url.searchParams.delete('share')
            window.location.replace(url.pathname + url.search + url.hash)
          }}
        />
        <Toaster />
      </TooltipProvider>
    )
  }
  return (
    <FontZoomProvider>
      <RowDensityProvider>
        <AppInner />
      </RowDensityProvider>
    </FontZoomProvider>
  )
}
