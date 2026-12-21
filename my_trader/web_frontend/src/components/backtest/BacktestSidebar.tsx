import { useState } from 'react'
import { Plus, Trash2, XCircle, CheckSquare, GitCompare } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { EmptyState } from './shared/EmptyState'
import type { SelectionMode } from '@/stores/backtestUiStore'
import type { BacktestJob } from './shared/types'

export type BatchExportFormat = 'json' | 'csv'

/** C-P1-5: 收缩为真实使用字段；列表/实验职责已在 ExperimentTree */
export interface BacktestSidebarProps {
  jobs: BacktestJob[]
  /** E-P1-1: 多选模式 */
  selectionMode: SelectionMode
  batchSelectedCount: number
  /** E-P1-6: 批量提交需 admin（后端 batchSubmit require_admin） */
  isAdmin?: boolean
  onEnterBatchMode: () => void
  onEnterCompareMode: () => void
  onExitSelectionMode: () => void
  onBatchSubmit: () => void
  onBatchExport: (format: BatchExportFormat) => void
  /** 2026-07-22 P2#8: 批量暂停/恢复/取消 */
  onBatchCancel: () => void
  onCompareJobs: () => void
  onBatchDelete: () => void
  onOpenWizard: () => void
  onDismiss?: () => void
}

/**
 * 回测侧边栏 — 工具栏 + 批量操作.
 *
 * 任务列表/搜索/筛选/排序/实验分组在 ExperimentTree。
 * E-P1-1: compare/batch 多选经 selectionMode 与树同源。
 */
export function BacktestSidebar({
  jobs,
  selectionMode,
  batchSelectedCount,
  isAdmin = false,
  onEnterBatchMode,
  onEnterCompareMode,
  onExitSelectionMode,
  onBatchSubmit,
  onBatchExport,
  onBatchCancel,
  onCompareJobs,
  onBatchDelete,
  onOpenWizard,
  onDismiss,
}: BacktestSidebarProps) {
  const inBatch = selectionMode === 'batch'
  const inCompare = selectionMode === 'compare'
  const [exportFormat, setExportFormat] = useState<BatchExportFormat>('json')

  return (
    <div className="flex shrink-0 flex-col">
      <div className="border-b p-4">
        <div className="flex items-center justify-between mb-3">
          <h2 className="font-semibold">回测任务</h2>
          <Button variant="outline" size="sm" onClick={onOpenWizard}>
            <Plus className="h-4 w-4 mr-1" />
            新建
          </Button>
        </div>

        {inBatch && (
          <div className="flex flex-wrap items-center gap-2 mb-3 p-2 bg-muted rounded-md">
            <span className="text-sm text-muted-foreground">已选择 {batchSelectedCount} 个任务</span>
            <Button variant="ghost" size="sm" onClick={onExitSelectionMode}>取消</Button>
            {isAdmin ? (
              <Button variant="outline" size="sm" onClick={onBatchSubmit} data-testid="sidebar-batch-submit">
                提交
              </Button>
            ) : (
              <Button
                variant="outline"
                size="sm"
                disabled
                title="需要管理员权限"
                data-testid="sidebar-batch-submit-disabled"
              >
                提交
              </Button>
            )}
            <div className="flex items-center gap-1">
              <select
                value={exportFormat}
                onChange={(e) => setExportFormat(e.target.value as BatchExportFormat)}
                className="h-7 rounded border border-input bg-background px-1.5 text-xs"
                aria-label="批量导出格式"
                data-testid="batch-export-format"
              >
                <option value="json">JSON</option>
                <option value="csv">CSV</option>
              </select>
              <Button
                variant="outline"
                size="sm"
                data-testid="batch-export-btn"
                onClick={() => onBatchExport(exportFormat)}
              >
                导出
              </Button>
            </div>
            {/* P0-04 (2026-11-03): 批量暂停/恢复按钮随 qlib 回测泳道退役删除 */}
            <Button variant="outline" size="sm" title="批量取消" onClick={onBatchCancel}>
              <XCircle className="h-3 w-3" />
            </Button>
            <Button variant="destructive" size="sm" title="批量删除" onClick={onBatchDelete}>
              <Trash2 className="h-3 w-3" />
            </Button>
          </div>
        )}

        {inCompare && (
          <div className="flex flex-wrap items-center gap-2 mb-3 p-2 bg-muted rounded-md">
            <span className="text-sm text-muted-foreground">对比模式 · 已选 {batchSelectedCount} 个</span>
            <Button variant="ghost" size="sm" onClick={onExitSelectionMode}>取消</Button>
            {batchSelectedCount >= 2 && (
              <Button
                variant="ghost"
                size="sm"
                onClick={onCompareJobs}
                data-testid="sidebar-compare-selected"
              >
                对比选中 ({batchSelectedCount})
              </Button>
            )}
          </div>
        )}

        {selectionMode === 'none' && jobs.length > 0 && (
          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="ghost"
              size="sm"
              onClick={onEnterBatchMode}
              data-testid="sidebar-enter-batch"
            >
              <CheckSquare className="h-3 w-3 mr-1" />
              批量
            </Button>
            <Button
              variant="ghost"
              size="sm"
              onClick={onEnterCompareMode}
              data-testid="sidebar-enter-compare"
            >
              <GitCompare className="h-3 w-3 mr-1" />
              对比
            </Button>
          </div>
        )}
      </div>

      {jobs.length === 0 && (
        <div className="p-4">
          <EmptyState
            title="暂无回测任务"
            description="点击上方「新建」或下方按钮创建回测"
            action={{ label: '立即创建', onClick: onOpenWizard }}
          />
        </div>
      )}

      {onDismiss && (
        <div className="border-t p-4">
          <Button variant="outline" className="w-full" onClick={onDismiss}>关闭</Button>
        </div>
      )}
    </div>
  )
}
