/**
 * dockview 面板 id 的单一事实源（叶子模块：不 import 任何组件/store）。
 *
 * O-1 消解 (2026-07-25)：此前 navIntent 为校验面板 id 直接 import
 * dockviewPanels.registry，形成 navIntent → registry → dockviewPanels
 * → NewsView → navIntent 的壳层循环。现 id 列表独立成本叶子模块：
 * registry（id→组件映射）与 navIntent（id 校验）都从这里取，谁也不import谁。
 *
 * 漂移防护：src/__tests__/no-circular-deps-ratchet 断言 DOCKVIEW_PANEL_IDS
 * 与 registry 映射键、PANEL_TITLES 键完全一致，增删面板漏改任一处都会红。
 */

export const DOCKVIEW_PANEL_IDS = [
  'watchlist',
  'kline',
  'depth',
  'level2Agg',
  'level2Metrics',
  'level2Image',
  'orderEntry',
  'compare',
  'timeSales',
  'tca',
  'correlation',
  'drawdown',
  'dom',
  'news',
  'scanner',
  'heatmap',
  'attribution',
  // [P0-3/A3/P1-4 审计修复 2026-08-05] AI 面板 + 算法单 + 协作图
  'approvalTodo',
  'algoOrders',
  // [全链路走查 2026-08-06] 分时图/行情回放面板
  'intraday',
  'replay',
] as const

export type DockviewPanelId = (typeof DOCKVIEW_PANEL_IDS)[number]
