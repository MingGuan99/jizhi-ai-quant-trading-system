/**
 * 顶栏 / 命令面板 → 目标视图的「导航意图」总线。
 *
 * TopTabBar 有大量非 AppView 菜单项（K线、扫描器、资金调拨、压力测试等）。
 * 此前点击一律 fallback 到 workspace，用户看不到对应面板/子 Tab。
 * 本模块把菜单 id 解析成：目标 AppView + 可选子意图（面板 / Tab / 打开设置）。
 *
 * 同视图再点菜单时 React 不会 remount，因此子意图除写 LS 外还发 CustomEvent，
 * 已挂载的视图监听事件即时切 Tab / 面板。
 */

import type { AppView } from '@/components/Sidebar.routes'
import { isAppView } from '@/components/Sidebar.routes'
import type { DockviewPanelId } from '@/components/layouts/dockviewPanels.ids'
import { DOCKVIEW_PANEL_IDS } from '@/components/layouts/dockviewPanels.ids'
import { OPEN_SETTINGS_EVENT } from '@/lib/uiEvents'
import { safeGetLs, safeRemoveLs, safeSetLs } from '@/lib/safeLs'

export const PENDING_PANEL_KEY = 'hx-pending-workspace-panel'
export const RISK_TAB_KEY = 'hx-risk-tab'
export const DIAG_TAB_KEY = 'hx-diagnostics-tab'
export const FACTOR_TAB_KEY = 'hx-factor-tab'
export const NEWS_TAB_KEY = 'hx-news-tab'

export const WORKSPACE_PANEL_EVENT = 'hx:workspace-panel'
export const RISK_TAB_EVENT = 'hx:risk-tab'
export const DIAG_TAB_EVENT = 'hx:diagnostics-tab'
export const FACTOR_TAB_EVENT = 'hx:factor-tab'
export const NEWS_TAB_EVENT = 'hx:news-tab'

export type RiskTab = 'metrics' | 'guards' | 'stress'
export type DiagnosticsTab = 'metrics' | 'connections' | 'engine' | 'infra'
export type FactorTab = 'top' | 'evolution' | 'diagnose' | 'browse' | 'explore' | 'signal' | 'ic-viz' | 'editor'
export type NewsTab =
  | 'all'
  | 'news'
  | 'announcement'
  | 'calendar'
  | 'dragon_tiger'
  | 'research_report'
  | 'institutional_survey'

const PANEL_IDS: ReadonlySet<string> = new Set(DOCKVIEW_PANEL_IDS)
const RISK_TABS = new Set<string>(['metrics', 'guards', 'stress'])
const DIAG_TABS = new Set<string>(['metrics', 'connections', 'engine', 'infra'])
const FACTOR_TABS = new Set<string>(['top', 'evolution', 'diagnose', 'browse', 'explore', 'signal', 'ic-viz', 'editor'])
const NEWS_TABS = new Set<string>([
  'all', 'news', 'announcement', 'calendar',
  'dragon_tiger', 'research_report', 'institutional_survey',
])

export type NavResolution =
  | { kind: 'view'; view: AppView }
  | { kind: 'settings' }

export function setPendingPanel(panel: DockviewPanelId): void {
  safeSetLs(PENDING_PANEL_KEY, panel)
  window.dispatchEvent(new CustomEvent(WORKSPACE_PANEL_EVENT, { detail: { panel } }))
}

export function consumePendingPanel(): DockviewPanelId | null {
  const raw = safeGetLs(PENDING_PANEL_KEY)
  safeRemoveLs(PENDING_PANEL_KEY)
  if (raw && PANEL_IDS.has(raw)) return raw as DockviewPanelId
  return null
}

export function setRiskTab(tab: RiskTab): void {
  safeSetLs(RISK_TAB_KEY, tab)
  window.dispatchEvent(new CustomEvent(RISK_TAB_EVENT, { detail: { tab } }))
}

export function consumeRiskTab(fallback: RiskTab = 'metrics'): RiskTab {
  const raw = safeGetLs(RISK_TAB_KEY)
  safeRemoveLs(RISK_TAB_KEY)
  if (raw && RISK_TABS.has(raw)) return raw as RiskTab
  return fallback
}

export function setDiagnosticsTab(tab: DiagnosticsTab): void {
  safeSetLs(DIAG_TAB_KEY, tab)
  window.dispatchEvent(new CustomEvent(DIAG_TAB_EVENT, { detail: { tab } }))
}

export function consumeDiagnosticsTab(fallback: DiagnosticsTab = 'metrics'): DiagnosticsTab {
  const raw = safeGetLs(DIAG_TAB_KEY)
  safeRemoveLs(DIAG_TAB_KEY)
  if (raw && DIAG_TABS.has(raw)) return raw as DiagnosticsTab
  return fallback
}

export function setFactorTab(tab: FactorTab): void {
  safeSetLs(FACTOR_TAB_KEY, tab)
  window.dispatchEvent(new CustomEvent(FACTOR_TAB_EVENT, { detail: { tab } }))
}

export function consumeFactorTab(fallback: FactorTab = 'top'): FactorTab {
  const raw = safeGetLs(FACTOR_TAB_KEY)
  safeRemoveLs(FACTOR_TAB_KEY)
  if (raw && FACTOR_TABS.has(raw)) return raw as FactorTab
  return fallback
}

export function setNewsTab(tab: NewsTab): void {
  safeSetLs(NEWS_TAB_KEY, tab)
  window.dispatchEvent(new CustomEvent(NEWS_TAB_EVENT, { detail: { tab } }))
}

export function consumeNewsTab(fallback: NewsTab = 'all'): NewsTab {
  const raw = safeGetLs(NEWS_TAB_KEY)
  safeRemoveLs(NEWS_TAB_KEY)
  if (raw && NEWS_TABS.has(raw)) return raw as NewsTab
  return fallback
}

export function openSettings(): void {
  window.dispatchEvent(new CustomEvent(OPEN_SETTINGS_EVENT))
}

export function resolveMenuNav(menuId: string): NavResolution {
  if (isAppView(menuId)) {
    return { kind: 'view', view: menuId }
  }

  switch (menuId) {
    case 'kline':
    case 'history':
      setPendingPanel('kline')
      return { kind: 'view', view: 'workspace' }
    case 'intraday':
      // PR-1 断链修复：分时导航到独立 intraday 面板（此前全 fallback 到 kline）
      setPendingPanel('intraday')
      return { kind: 'view', view: 'workspace' }
    case 'replay':
      // PR-1 断链修复：回放导航到 replay 面板
      setPendingPanel('replay')
      return { kind: 'view', view: 'workspace' }
    case 'scanner':
      setPendingPanel('scanner')
      return { kind: 'view', view: 'workspace' }
    case 'deep_research':
      setNewsTab('dragon_tiger')
      return { kind: 'view', view: 'news' }
    case 'modify_order':
      return { kind: 'view', view: 'orders' }
    case 'tca':
      setPendingPanel('tca')
      return { kind: 'view', view: 'workspace' }
    case 'walkforward':
      return { kind: 'view', view: 'backtest' }
    case 'factor_signal':
      setFactorTab('signal')
      return { kind: 'view', view: 'factorResearch' }
    case 'attribution':
      setPendingPanel('attribution')
      return { kind: 'view', view: 'workspace' }
    case 'liquidity':
      setRiskTab('stress')
      return { kind: 'view', view: 'risk' }
    case 'stressTest':
      setRiskTab('stress')
      return { kind: 'view', view: 'risk' }
    case 'guards':
      setRiskTab('guards')
      return { kind: 'view', view: 'risk' }
    case 'funds_balance':
    case 'funds_transfer':
    case 'funds_history':
      return { kind: 'view', view: 'fundsTransfer' }
    case 'connections':
      setDiagnosticsTab('connections')
      return { kind: 'view', view: 'diagnostics' }
    case 'settings':
      return { kind: 'settings' }
    case 'layouts':
      return { kind: 'view', view: 'workspace' }
    default:
      return { kind: 'view', view: 'workspace' }
  }
}
