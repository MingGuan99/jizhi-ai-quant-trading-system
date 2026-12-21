// N-P2-1: 装配逻辑见 useBacktestPageController；本文件仅 JSX 壳。
// T-P3-1 (2026-07-24): controller 返回面按域分组（toolbarProps / wizardProps 等），
// 各分区一个 spread 完成装配，不再逐字段消费 ~78 个平铺字段。
import { Loader2 } from 'lucide-react'
import { Sheet } from '@/components/ui/sheet'
import { ErrorBoundary } from './shared/ErrorBoundary'
import { ConfigWizard } from './config-wizard/ConfigWizard'
import { BacktestSidebar } from './BacktestSidebar'
import { BacktestTabBar } from './BacktestTabBar'
import { ExportDialog } from './report/ExportDialog'
import { ConfirmDialog } from './shared/ConfirmDialog'
import { JobErrorPanel } from './shared/JobErrorPanel'
import { ComparisonView } from './comparison/ComparisonView'
import { BatchSummaryView } from './batch/BatchSummaryView'
import { BacktestTabContent } from './BacktestTabContent'
import { BacktestToolbar } from './BacktestToolbar'
import { ExperimentTree } from './experiment-tree/ExperimentTree'
import { useBacktestPageController } from './hooks/useBacktestPageController'

export function BacktestPage() {
  const c = useBacktestPageController()

  return (
    <div className="flex h-full flex-col overflow-hidden" style={c.densityVars}>
      <BacktestToolbar {...c.toolbarProps} />

      {c.jobError && (
        <JobErrorPanel
          jobId={c.jobError.jobId}
          error={c.jobError.error}
          errorCode={c.jobError.errorCode}
          onDismiss={() => c.setJobError(null)}
        />
      )}

      <div className="grid flex-1 grid-cols-1 overflow-hidden md:grid-cols-[minmax(200px,280px)_1fr]">
        <div className="hidden flex-col overflow-hidden border-r md:flex">
          <BacktestSidebar {...c.sidebarProps} />
          <div className="flex-1 overflow-hidden">
            <ExperimentTree
              {...c.experimentTreeProps}
              onSelectJob={c.handleSelectJobFromTree}
            />
          </div>
        </div>

        <div className="flex flex-col overflow-hidden">
          {c.loading ? (
            <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />加载结果中…
            </div>
          ) : c.compareMode ? (
            <ErrorBoundary fallbackTitle="对比视图渲染出错">
              <ComparisonView {...c.compareViewProps} />
            </ErrorBoundary>
          ) : c.batchSummaryMode ? (
            <ErrorBoundary fallbackTitle="批量汇总视图渲染出错">
              <BatchSummaryView {...c.batchSummaryProps} />
            </ErrorBoundary>
          ) : !c.showMainWorkbench ? (
            <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
              选择左侧任务查看结果，或点击上方「新建回测」
            </div>
          ) : (
            <div className="flex h-full flex-col overflow-hidden">
              <BacktestTabBar {...c.tabBarProps} />

              {/* A1-2（2026-07-24）：外层不再滚动（曾与 DashboardView 内层 ScrollArea 形成双滚动嵌套），
                  滚动职责下放给各 Tab 分支自理（见 .trae/rules/frontend_layout.md 单滚动容器契约） */}
              <div className="min-h-0 flex-1 overflow-hidden">
                <BacktestTabContent {...c.tabContentProps} />
              </div>
            </div>
          )}
        </div>
      </div>

      <ConfigWizard {...c.wizardProps} />

      <ExportDialog {...c.exportDialogProps} />

      <Sheet open={c.sheet.open} onClose={c.sheet.onClose} side="left" title="回测任务">
        <BacktestSidebar {...c.sidebarProps} onDismiss={c.sheet.onClose} />
        <div className="flex-1 overflow-hidden">
          <ExperimentTree
            {...c.experimentTreeProps}
            onSelectJob={c.sheet.onSelectJob}
          />
        </div>
      </Sheet>

      <ConfirmDialog
        open={c.dialogs.cancelConfirmOpen}
        onClose={() => c.dialogs.setCancelConfirmOpen(false)}
        onConfirm={c.dialogs.confirmCancelBacktest}
        title="确认取消回测"
        description={`确定要取消任务 ${c.dialogs.pendingCancelJobId?.slice(0, 10)}… 吗？此操作无法撤销。`}
        confirmText="取消回测"
        destructive
      />

      <ConfirmDialog
        open={c.dialogs.batchDeleteConfirmOpen}
        onClose={() => {
          c.dialogs.setBatchDeleteConfirmOpen(false)
          // F-P1-1: 放弃删除时一并清空待取消子集，避免幽灵确认
          c.dialogs.setPendingBatchCancelJobIds([])
        }}
        onConfirm={c.dialogs.confirmBatchDelete}
        title="确认批量删除"
        description={`确定要删除选中的 ${c.dialogs.pendingBatchDeleteJobIds.length} 个任务吗？此操作无法撤销。`}
        confirmText="删除"
        destructive
      />

      <ConfirmDialog
        open={c.dialogs.batchCancelConfirmOpen}
        onClose={() => {
          c.dialogs.setBatchCancelConfirmOpen(false)
          c.dialogs.setPendingBatchCancelJobIds([])
        }}
        onConfirm={c.dialogs.confirmBatchCancel}
        title="确认批量取消"
        description={`确定要取消选中的 ${c.dialogs.pendingBatchCancelJobIds.length} 个可取消任务吗？此操作无法撤销。`}
        confirmText="取消任务"
        destructive
      />
    </div>
  )
}
