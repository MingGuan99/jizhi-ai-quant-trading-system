/**
 * P1-2 / N-P2-1: Tab 内容映射。
 * UI 会话态（activeTab）直订 UiStore，削减 prop drilling。
 * T-P3-2 (2026-07-24): 寻优域改由 OptimizationView 自装配（useOptimizationController），
 * TabContent 只透传主草稿 / 当前任务 / optInfra，不再逐条转发 19 个寻优 props。
 */
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import { TradesTable } from './shared'
import { ErrorBoundary } from './shared/ErrorBoundary'
import { DashboardView } from './dashboard/DashboardView'
import { RiskPanel } from './dashboard/RiskPanel'
import { EventsTimeline } from './dashboard/EventsTimeline'
import { MonteCarloPanel } from './dashboard/MonteCarloPanel'
import { RunningBacktestView } from './dashboard/RunningBacktestView'
import { OptimizationView } from './optimization/OptimizationView'
import type { OptimizationInfra } from './optimization/useOptimizationController'
import { CorrelationMatrixPanel } from './report/CorrelationMatrixPanel'
import { ScheduledBacktestPanel } from './scheduled/ScheduledBacktestPanel'
import { LiveLogPanel } from './shared/LiveLogPanel'
import type {
  BacktestDraft,
  BacktestJob,
  BacktestResult,
} from './shared/types'

export interface BacktestTabContentProps {
  result: BacktestResult | null | undefined
  currentJob: BacktestJob | null | undefined
  singleJobStatus: string | undefined
  jobs: BacktestJob[]
  /** 主回测草稿（寻优提交取 venue 配置 / 日期 / 资金 / 参数） */
  draft: BacktestDraft
  /** C-P1-3: 寻优 strategy/symbol 身份（controller 经 resolveOptIdentity 装配） */
  optDraft: { strategy_id: string; symbol: string }
  /** 寻优页面级基础设施（加载 / 取消 / 激活切换） */
  optInfra: OptimizationInfra
  onCompareBaseline: (jobId: string, strategyId: string) => void | Promise<void>
}

export function BacktestTabContent({
  result,
  currentJob,
  singleJobStatus,
  jobs,
  draft,
  optDraft,
  optInfra,
  onCompareBaseline,
}: BacktestTabContentProps) {
  const activeTab = useBacktestUiStore((s) => s.activeTab)

  /* A1-2（2026-07-24）：外层宿主已改 overflow-hidden，每个 Tab 分支自理滚动
     （单滚动容器契约，见 .trae/rules/frontend_layout.md）。
     overview 完成态由 DashboardView 内部 ScrollArea 承担（AuditLogPanel 已并入其滚动区）。 */
  return (
    <ErrorBoundary>
      {activeTab === 'overview' && result && (
        <>
          {/* E-P1-3: RUNNING 只渲染紧凑实时视图，避免与完整 Dashboard 叠占垂直空间 */}
          {(singleJobStatus ?? currentJob?.status) === 'RUNNING' ? (
            <div className="h-full overflow-y-auto">
              <RunningBacktestView
                job={currentJob ?? undefined}
                equityCurve={result.equity_curve ?? []}
              />
            </div>
          ) : (
            <DashboardView
              result={result}
              strategyId={currentJob?.strategy_id}
              job={currentJob ?? undefined}
              onCompareBaseline={onCompareBaseline}
            />
          )}
        </>
      )}

      {activeTab === 'trades' && result && (
        <div className="h-full overflow-y-auto p-2">
          {result.trades && result.trades.length > 0 && (
            <div className="mb-1 text-[var(--bt-font-sm)] font-semibold">
              成交记录 ({result.trades.length})
            </div>
          )}
          <TradesTable trades={result.trades ?? []} />
        </div>
      )}

      {activeTab === 'risk' && result && (
        <div className="h-full space-y-2 overflow-y-auto p-2">
          <RiskPanel result={result} />
          <MonteCarloPanel jobId={result.job_id} />
        </div>
      )}

      {activeTab === 'events' && result && (
        <div className="h-full overflow-y-auto p-2">
          <EventsTimeline result={result} />
        </div>
      )}

      {activeTab === 'logs' && (
        // LiveLogPanel 自带 h-full flex 列 + 内部 ScrollArea，无需额外滚动宿主
        <LiveLogPanel jobId={result?.job_id} />
      )}

      {activeTab === 'correlation' && (
        <div className="h-full overflow-y-auto">
          <CorrelationMatrixPanel jobs={jobs} />
        </div>
      )}

      {activeTab === 'opt' && (
        <div className="h-full overflow-y-auto p-2">
          {/* T-P3-2: 寻优视图自装配，仅透传主草稿 / 寻优身份 / 基础设施包 */}
          <OptimizationView draft={draft} optDraft={optDraft} infra={optInfra} />
        </div>
      )}

      {activeTab === 'scheduled' && (
        // F-P3-7: 面板自带滚动，对齐 logs 分支——不外包 overflow-y-auto
        <div className="h-full p-2">
          <ScheduledBacktestPanel seedJob={currentJob} />
        </div>
      )}
    </ErrorBoundary>
  )
}
