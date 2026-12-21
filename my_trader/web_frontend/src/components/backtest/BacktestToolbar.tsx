/**
 * P1-1 (2026-07-23): 自 BacktestPage 抽出的顶栏工具带。
 * 纯展示 + 回调；密度/寻优子页等态由 Page 经 useBacktestUiStore 注入。
 */
import {
  RefreshCw, Download, Loader2, Activity, XCircle, Table2, GitBranch,
  Menu, Keyboard, RotateCcw, Wrench, Flame, DatabaseZap, Plus, MoreHorizontal,
} from 'lucide-react'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Popover } from '@/components/ui/popover'
import { ProgressBar } from './shared/ProgressBar'
import { SHORTCUTS } from './shared/shortcuts'
import { getJobStatusLabel } from './shared/statusLabels'
import type { BacktestJob, BacktestResult } from './shared/types'
import type { SingleJobProgress } from '@/stores/backtestJobProgress.types'
import type { DensityMode, OptSubTab, WfEngineFilter } from '@/stores/backtestUiStore'

export interface BacktestToolbarProps {
  currentJob: BacktestJob | null
  result: BacktestResult | null | undefined
  singleJob: SingleJobProgress | undefined
  densityMode: DensityMode
  optSubTab: OptSubTab
  activeTabIsOpt: boolean
  wfEngineFilter: WfEngineFilter
  isAdmin: boolean
  adminBusy: 'warmup' | 'seed' | null
  onOpenSidebar: () => void
  onOpenWizard: () => void
  onCancel: (jobId: string) => void
  onSetBaseline: (jobId: string, strategyId: string) => void
  onRerun: (job: BacktestJob) => void
  onExport: () => void
  onOpenGrid: () => void
  onOpenWalkforward: () => void
  onWfEngineFilterChange: (f: WfEngineFilter) => void
  onWarmupUniverses: () => void
  onSeedBenchmark: () => void
  onDensityChange: (m: DensityMode) => void
  onRefresh: () => void
}

export function BacktestToolbar({
  currentJob,
  result,
  singleJob,
  densityMode,
  optSubTab,
  activeTabIsOpt,
  wfEngineFilter,
  isAdmin,
  adminBusy,
  onOpenSidebar,
  onOpenWizard,
  onCancel,
  onSetBaseline,
  onRerun,
  onExport,
  onOpenGrid,
  onOpenWalkforward,
  onWfEngineFilterChange,
  onWarmupUniverses,
  onSeedBenchmark,
  onDensityChange,
  onRefresh,
}: BacktestToolbarProps) {
  return (
    <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5 sm:gap-3">
      <Button
        variant="ghost"
        size="sm"
        className="h-7 w-7 p-0 md:hidden"
        onClick={onOpenSidebar}
        aria-label="打开侧边栏"
      >
        <Menu className="h-4 w-4" />
      </Button>
      <Activity className="h-4 w-4 shrink-0 text-primary" />
      <span className="text-xs font-semibold shrink-0">策略回测</span>
      <Button
        variant="default"
        size="sm"
        className="h-7 px-2 text-[var(--bt-font-sm)] shrink-0"
        onClick={onOpenWizard}
        data-testid="backtest-new-button"
        title={isAdmin ? '新建回测' : '可配置草稿；提交需管理员权限'}
      >
        <Plus className="mr-1 h-3 w-3" />
        新建回测
      </Button>
      {result && currentJob && (
        <>
          <span className="hidden text-muted-foreground sm:inline">·</span>
          <Badge variant={currentJob.status === 'DONE' ? 'default' : currentJob.status === 'FAILED' ? 'destructive' : currentJob.status === 'CANCELLED' ? 'outline' : 'secondary'}>
            {getJobStatusLabel(currentJob.status)}
          </Badge>
          {(singleJob?.status ?? currentJob.status) === 'RUNNING' && (
            <ProgressBar
              progress={singleJob?.progress ?? currentJob.progress}
              startedAt={singleJob?.started_at ?? currentJob.started_at}
              showEta={true}
              className="w-[120px] max-w-[40vw] sm:w-[160px]"
            />
          )}
          <span className="font-mono text-[var(--bt-font-sm)] text-muted-foreground truncate max-w-[7rem]">
            {result.job_id.slice(0, 10)}…
          </span>
          <span className="hidden font-mono text-[var(--bt-font-sm)] truncate max-w-[10rem] md:inline">
            {currentJob.strategy_id}
          </span>
          <span className="hidden font-mono text-[var(--bt-font-sm)] text-muted-foreground lg:inline">
            · {currentJob.symbol} · {currentJob.start_date}~{currentJob.end_date}
          </span>
        </>
      )}
      <div className="ml-auto flex flex-wrap items-center justify-end gap-1.5">
        {result && currentJob && (
          <>
            {(currentJob.status === 'RUNNING' || currentJob.status === 'PENDING') && (
              <Button
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-[var(--bt-font-sm)] text-destructive"
                onClick={() => onCancel(currentJob.job_id)}
              >
                <XCircle className="mr-1 h-3 w-3" />
                取消
              </Button>
            )}
            {/* P0-04 (2026-11-03): PauseResumeButton 随 qlib 回测泳道退役删除
                （NT 无断点机制，唯一支持暂停的 research job 泳道已移除） */}
            {currentJob.status === 'DONE' && (
              <Button
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-[var(--bt-font-sm)]"
                onClick={() => void onSetBaseline(currentJob.job_id, currentJob.strategy_id)}
              >
                设为基线
              </Button>
            )}
            {currentJob.status === 'DONE' && (
              <Button
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-[var(--bt-font-sm)]"
                onClick={() => void onRerun(currentJob)}
              >
                <RotateCcw className="mr-1 h-3 w-3" />
                重新运行
              </Button>
            )}
            <Button
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-[var(--bt-font-sm)]"
              onClick={onExport}
            >
              <Download className="mr-1 h-3 w-3" />
              导出
            </Button>
          </>
        )}
        <Button variant="outline" size="sm" className="h-7 px-2 text-[var(--bt-font-sm)]" onClick={onRefresh}>
          <RefreshCw className="mr-1 h-3 w-3" />刷新
        </Button>
        {/* E-P2-9: Grid/Walk-forward 收入「更多」；密度/快捷键/admin 同 Popover */}
        <Popover
          align="end"
          className="w-64"
          trigger={
            <Button
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-[var(--bt-font-sm)]"
              title="更多"
              aria-label="更多"
              data-testid="toolbar-more"
            >
              <MoreHorizontal className="mr-1 h-3.5 w-3.5" />
              更多
            </Button>
          }
        >
          <div className="space-y-3 text-xs">
            <div className="space-y-1 border-b pb-2">
              <div className="mb-1 font-semibold text-foreground">参数寻优</div>
              <button
                type="button"
                data-testid="toolbar-open-grid"
                className={cn(
                  'flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left transition-colors hover:bg-muted',
                  activeTabIsOpt && optSubTab === 'grid' && 'bg-primary/10 text-primary font-semibold',
                )}
                onClick={onOpenGrid}
              >
                <Table2 className="h-3.5 w-3.5 shrink-0" />
                Grid 搜索
              </button>
              <button
                type="button"
                data-testid="toolbar-open-walkforward"
                className={cn(
                  'flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left transition-colors hover:bg-muted',
                  activeTabIsOpt && optSubTab === 'walkforward' && 'bg-primary/10 text-primary font-semibold',
                )}
                onClick={onOpenWalkforward}
              >
                <GitBranch className="h-3.5 w-3.5 shrink-0" />
                Walk-forward
              </button>
              {optSubTab === 'walkforward' && (
                <select
                  value={wfEngineFilter}
                  onChange={(e) => onWfEngineFilterChange(e.target.value as WfEngineFilter)}
                  className="mt-1 h-7 w-full rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
                  title="按数据来源过滤 walkforward 列表"
                  aria-label="walkforward 数据来源过滤器"
                >
                  <option value="all">全部来源</option>
                  <option value="unknown">来源不可确认</option>
                  <option value="nt">NT (NautilusTrader)</option>
                  {/* P0-04 (2026-11-03): qlib 过滤选项随 research_worker 泳道退役移除 */}
                </select>
              )}
            </div>
            <div>
              <div className="mb-1.5 font-semibold text-foreground">界面密度</div>
              <div className="flex items-center rounded border border-input bg-background" role="group" aria-label="界面密度">
                {(['compact', 'normal', 'comfortable'] as const).map((m) => {
                  const label = m === 'compact' ? '紧凑' : m === 'normal' ? '标准' : '舒适'
                  return (
                    <button
                      key={m}
                      type="button"
                      className={cn(
                        'h-7 flex-1 px-1.5 text-[var(--bt-font-sm)] transition-colors',
                        densityMode === m
                          ? 'bg-primary text-primary-foreground font-semibold'
                          : 'text-muted-foreground hover:text-foreground hover:bg-muted',
                      )}
                      onClick={() => onDensityChange(m)}
                      aria-label={`密度：${label}`}
                      title={label}
                    >
                      {label}
                    </button>
                  )
                })}
              </div>
            </div>
            <div className="border-t pt-2">
              <div className="mb-1.5 flex items-center gap-1 font-semibold text-foreground">
                <Keyboard className="h-3.5 w-3.5" />
                键盘快捷键
              </div>
              <div className="space-y-1.5 text-muted-foreground">
                {SHORTCUTS.map((item) => (
                  <div key={item.id} className="flex items-center justify-between">
                    <span>{item.desc}</span>
                    <kbd className="rounded border bg-muted px-1.5 py-0.5 font-mono text-[var(--bt-font-sm)] text-foreground">
                      {item.keys}
                    </kbd>
                  </div>
                ))}
              </div>
            </div>
            {isAdmin && (
              <div className="space-y-1 border-t pt-2">
                <div className="mb-1 flex items-center gap-1 font-semibold text-foreground">
                  <Wrench className="h-3.5 w-3.5" />
                  管理
                </div>
                <button
                  type="button"
                  data-testid="admin-warmup-universes"
                  disabled={adminBusy !== null}
                  onClick={() => void onWarmupUniverses()}
                  className="flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left text-xs transition-colors hover:bg-muted disabled:opacity-50"
                >
                  {adminBusy === 'warmup' ? (
                    <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin text-muted-foreground" />
                  ) : (
                    <Flame className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  )}
                  <span className="flex-1">
                    <span className="block font-medium">预热标的池</span>
                    <span className="block text-[var(--bt-font-xs)] text-muted-foreground">
                      同步板块/指数权重元数据
                    </span>
                  </span>
                </button>
                <button
                  type="button"
                  data-testid="admin-seed-benchmark"
                  disabled={adminBusy !== null}
                  onClick={() => void onSeedBenchmark()}
                  className="flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left text-xs transition-colors hover:bg-muted disabled:opacity-50"
                >
                  {adminBusy === 'seed' ? (
                    <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin text-muted-foreground" />
                  ) : (
                    <DatabaseZap className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  )}
                  <span className="flex-1">
                    <span className="block font-medium">播种基准数据</span>
                    <span className="block text-[var(--bt-font-xs)] text-muted-foreground">
                      近似参考值（公开统计口径，非真实指数行情）
                    </span>
                  </span>
                </button>
              </div>
            )}
          </div>
        </Popover>
      </div>
    </div>
  )
}
