// dockview 面板注册表 + 标题映射。
//
// 从 dockviewPanels.tsx 拆出，让 .tsx 只导出组件以满足
// react-refresh/only-export-components。注册表本身是 panel id → component
// 的 const 映射，仍保留 `as const` 以让 keyof typeof 推断 DockviewPanelId。

import {
  WatchlistPanel,
  KLinePanel,
  DepthPanelDV,
  Level2PanelDV,
  Level2MetricsPanelDV,
  Level2ImagePanelDV,
  OrderEntryPanel,
  ComparePanel,
  TimeSalesPanel,
  TcaPanel,
  CorrelationPanel,
  DrawdownPanel,
  DomPanel,
  NewsPanel,
  ScannerPanel,
  HeatmapPanel,
  AttributionPanel,
  ApprovalTodoPanel,
  AlgoOrdersPanelDV,
  IntradayPanel,
  ReplayPanel,
} from './dockviewPanels'
// id 单一事实源在 ./dockviewPanels.ids（叶子）；本文件只做 id→组件映射，
// 不反向成为 navIntent 等模块的依赖目标，O-1 环在此断开。
import type { DockviewPanelId } from './dockviewPanels.ids'

export const dockviewPanels = {
  watchlist: WatchlistPanel,
  kline: KLinePanel,
  depth: DepthPanelDV,
  level2Agg: Level2PanelDV,
  level2Metrics: Level2MetricsPanelDV,
  level2Image: Level2ImagePanelDV,
  orderEntry: OrderEntryPanel,
  compare: ComparePanel,
  timeSales: TimeSalesPanel,
  tca: TcaPanel,
  correlation: CorrelationPanel,
  drawdown: DrawdownPanel,
  dom: DomPanel,
  news: NewsPanel,
  scanner: ScannerPanel,
  heatmap: HeatmapPanel,
  attribution: AttributionPanel,
  // [P0-3/A3/P1-4 审计修复 2026-08-05] AI 面板 + 算法单 + 协作图
  approvalTodo: ApprovalTodoPanel,
  algoOrders: AlgoOrdersPanelDV,
  intraday: IntradayPanel,
  replay: ReplayPanel,
} as const

export type { DockviewPanelId } from './dockviewPanels.ids'

export const PANEL_TITLES: Record<DockviewPanelId, string> = {
  watchlist: '自选 / 行情',
  kline: 'K 线 / 分时',
  depth: '盘口',
  level2Agg: 'L2 聚合盘口',
  level2Metrics: 'L2 衍生指标',
  level2Image: 'L2 深度图',
  orderEntry: '下单',
  compare: '多标的对比',
  timeSales: '逐笔成交',
  tca: 'TCA 成本分析',
  correlation: '相关性',
  drawdown: '回撤',
  dom: 'DOM 阶梯',
  news: '资讯',
  scanner: '扫描器',
  heatmap: '热力图',
  attribution: 'PnL 归因',
  approvalTodo: '待办审批',
  algoOrders: '算法订单',
  intraday: '分时',
  replay: '行情回放',
}
