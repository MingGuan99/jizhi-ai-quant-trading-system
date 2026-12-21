import { cn } from '@/lib/utils'
import { GridSearchConfig } from './GridSearchConfig'
import { GridSearchResults } from './GridSearchResults'
import { WalkForwardConfig } from './WalkForwardConfig'
import { WalkForwardResults } from './WalkForwardResults'
import {
  useOptimizationController,
  type UseOptimizationControllerOptions,
} from './useOptimizationController'

/**
 * T-P3-2 (2026-07-24): 寻优视图自拥有行为面。
 *
 * 修复前经 BacktestPage → BacktestTabContent 钻取 19 个 props；
 * 现仅需主草稿 + 当前任务 + 页面级基础设施包（optInfra），
 * 草稿 / 提交 / 列表 / 激活项 / 子 Tab 均由 useOptimizationController 内部装配。
 */
type OptimizationViewProps = UseOptimizationControllerOptions

export function OptimizationView({ draft, optDraft, infra }: OptimizationViewProps) {
  const {
    gridJobs, wfJobs,
    gridActive, wfActive,
    gridDraft, setGridDraft, gridSubmitting, submitGrid,
    wfDraft, setWfDraft, wfSubmitting, submitWalkforward,
    tab, setTab,
    formDisabled,
    cancelGrid, cancelWf,
    onGridActiveChange, onWfActiveChange,
  } = useOptimizationController({ draft, optDraft, infra })

  return (
    <div className="flex flex-col gap-4">
      {/* 子标签栏 */}
      <div className="flex gap-1 rounded-md bg-muted p-1">
        <button
          onClick={() => setTab('grid')}
          className={cn(
            'flex-1 rounded-sm px-3 py-1.5 text-xs font-medium transition-colors',
            tab === 'grid'
              ? 'bg-background text-foreground shadow-sm'
              : 'text-muted-foreground hover:text-foreground',
          )}
        >
          网格搜索
        </button>
        <button
          onClick={() => setTab('walkforward')}
          className={cn(
            'flex-1 rounded-sm px-3 py-1.5 text-xs font-medium transition-colors',
            tab === 'walkforward'
              ? 'bg-background text-foreground shadow-sm'
              : 'text-muted-foreground hover:text-foreground',
          )}
        >
          Walk-forward
        </button>
      </div>

      {/* 当前标签页内容 */}
      {tab === 'grid' && (
        <div className="flex flex-col gap-4">
          <GridSearchConfig
            draft={gridDraft}
            onDraftChange={setGridDraft}
            disabled={formDisabled}
            submitting={gridSubmitting}
            onSubmit={submitGrid}
          />
          <GridSearchResults
            jobs={gridJobs}
            active={gridActive}
            onActiveChange={onGridActiveChange}
            onCancel={cancelGrid}
          />
        </div>
      )}

      {tab === 'walkforward' && (
        <div className="flex flex-col gap-4">
          <WalkForwardConfig
            draft={wfDraft}
            onDraftChange={setWfDraft}
            disabled={formDisabled}
            submitting={wfSubmitting}
            onSubmit={submitWalkforward}
          />
          <WalkForwardResults
            jobs={wfJobs}
            active={wfActive}
            onActiveChange={onWfActiveChange}
            onCancel={cancelWf}
          />
        </div>
      )}
    </div>
  )
}
