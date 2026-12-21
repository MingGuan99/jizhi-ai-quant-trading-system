/**
 * Sidebar 顶层视图路由表 —— 从 ``Sidebar.tsx`` 拆出，
 * 让 .tsx 只导出组件以满足 react-refresh/only-export-components。
 *
 * AppView 是顶层全屏路由。
 * 注意：compare / timeSales / dom / tca / scanner / heatmap / attribution
 * 这 7 个原本作为独立 view 存在，现已统一搬入 workspace 作为 dockview 面板。
 * 它们不再出现在 sidebar 入口，AppView 类型也不再列出（旧 LS_VIEW 值由 App.tsx 自动迁移到 'workspace'）。
 *
 * R10-F-4-4 (2026-09-22 第十轮复核批次 8)：新增 ``about`` —— 「关于 / 数据管理」
 * 从「仅设置弹层可达」升级为顶级视图（报障三件套 / 数据盘水位 / 换机导出 / 授权）。
 */

export const APP_VIEWS = [
  'setup',
  'dashboard',
  // 2026-12-09 用户裁决：市场概览（涨跌家数 + 涨幅/跌幅/成交额榜）从首页拆除，
  // 独立成顶层视图，避免把首页仪表盘撑高、挤掉权益曲线。
  'marketOverview',
  'preopenBrief',
  'decisionDaily',
  'policyNews',
  'news',
  'workspace',
  'positions',
  'orders',
  'trades',
  // [AI原生平台 2026-05-16] algo / basket / reverseRepo / afterHours 顶级 UI 已隐藏:
  //   - algo: AI 工具 + OrderEntry "执行方式" 二级 + RemoteStrategy.execute_algo() (3 层非 UI 入口仍可用)
  //   - basket: AI 工具 submit_basket_order + RemoteStrategy.execute_basket() (2 层非 UI 入口仍可用)
  //   - 其它: AI 工具 cash_management_* / after_hours_* / overnight_*
  // R11 ⚖B-5/B-8=b (2026-09-24 用户裁决): 条件单 + 打新恢复**精简 UI**，其余维持 AI-only。
  'conditional',
  'ipo',
  'strategies',
  'marketplace',
  'backtest',
  'performance',
  'journal',
  'risk',
  'alerts',
  'audit',
  'compliance',
  'dataQuality',
  'diagnostics',
  // R17 (2026-08-27): 门禁健康页（TopTabBar「系统」组）
  'gateHealth',
  // W2（2026-11-27）：计划任务一览（TopTabBar「系统」组，只读）
  'scheduledTasks',
  // A 股投研平台升级：核心候选与后置域运维状态只读页
  'intelOps',
  'intelCollection',
  'factorResearch',
  'pools',
  // R12 P-4（2026-09-24 裁决执行单元 E5）：题材库浏览页 —— 后端既有公开端点
  // `/api/intel/themes`；此前只有 API 无 UI 入口，客户无法在终端内看到题材库。
  'themes',
  'marketState',
  // R12-e O-1 裁决 B（2026-09-24 执行单元 E8）：st 逻辑假设台账（读=登录 / 写=admin）。
  'sthypo',
  // 资金调拨（TopTabBar「资金」组入口；此前 View 已实现但无 AppView 路由）
  'fundsTransfer',
  // [AI原生平台 Phase 1 S1.6] AI 工具审批工作流
  'approvals',
  // DSH 迁移 (2026-08-17): agentRun / chat / explain / rlhf / kg / multimodal /
  // modelSettings 顶级视图随自研 AI 层删除 —— AI 对话控制台移交 dsh.
  // [AI原生平台 Phase 4 闭环 & 持续学习] S4.1-S4.3
  'shadow',
  'abLive',
  'counterfactual',
  // [Phase 2 S2.1-S2.3 L1 集成, 2026-05-24] Lakehouse 浏览 — Iceberg + DuckDB + FeatureStore
  'lakehouse',
  // R10-F-4-4 (2026-09-22 第十轮复核批次 8): 「关于 / 数据管理」独立导航入口。
  // 此前 AboutView 只能经「设置」弹层到达 —— 客户报障要报版本/查数据盘水位/导出
  // 换机数据包时得先猜到它藏在设置里。独立成顶层视图后 TopTabBar / 命令面板可直接
  // 抵达，报障路径从「设置 → 关于」两步缩为一步。
  'about',
] as const

export type AppView = (typeof APP_VIEWS)[number]

const APP_VIEW_SET: ReadonlySet<string> = new Set(APP_VIEWS)

export function isAppView(v: string): v is AppView {
  return APP_VIEW_SET.has(v)
}
