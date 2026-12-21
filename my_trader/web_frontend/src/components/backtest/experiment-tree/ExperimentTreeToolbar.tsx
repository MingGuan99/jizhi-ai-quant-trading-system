import { CheckSquare, Search, Trash2, X } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import type { SelectionMode } from '@/stores/backtestUiStore'
import type { SortMode } from './sortJobs'

interface ExperimentTreeToolbarProps {
  search: string
  onSearchChange: (v: string) => void
  sortMode: SortMode
  onSortModeChange: (v: SortMode) => void
  /** E-P1-1: 多选模式 — compare 对比 / batch 批量 */
  selectionMode: SelectionMode
  selectedCount: number
  onToggleSelection: () => void
  /** 从 none 进入 batch 多选（Sidebar 亦可触发） */
  onEnterBatchMode?: () => void
  onBatchDelete?: () => void
}

/** 搜索 / 排序 / 对比·批量多选 / 批量删除工具条 */
export function ExperimentTreeToolbar({
  search,
  onSearchChange,
  sortMode,
  onSortModeChange,
  selectionMode,
  selectedCount,
  onToggleSelection,
  onEnterBatchMode,
  onBatchDelete,
}: ExperimentTreeToolbarProps) {
  const inCompare = selectionMode === 'compare'
  const inBatch = selectionMode === 'batch'
  const selectionActive = selectionMode !== 'none'

  const compareLabel = inCompare
    ? selectedCount >= 2
      ? '确认对比'
      : '取消对比'
    : '对比'

  const batchLabel = inBatch ? '取消批量' : '批量'

  return (
    <div className="flex items-center gap-2">
      <div className="relative flex-1">
        <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
        <Input
          className="h-7 pl-7 pr-6 text-xs"
          placeholder="搜索..."
          value={search}
          onChange={(e) => onSearchChange(e.target.value)}
          data-testid="experiment-tree-search"
          aria-label="搜索回测任务"
          role="searchbox"
        />
        {search && (
          <button
            className="absolute right-2 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
            onClick={() => onSearchChange('')}
          >
            <X className="h-3 w-3" />
          </button>
        )}
      </div>
      <select
        aria-label="排序方式"
        className="h-7 rounded-md border border-input bg-background px-1 text-xs"
        value={sortMode}
        onChange={(e) => onSortModeChange(e.target.value as SortMode)}
      >
        <option value="created_desc">创建时间↓</option>
        <option value="created_asc">创建时间↑</option>
        <option value="strategy">策略 A-Z</option>
        <option value="symbol">标的 A-Z</option>
      </select>
      <Button
        variant={inCompare ? 'default' : 'ghost'}
        size="sm"
        className="h-7 px-2 text-xs"
        aria-pressed={inCompare}
        data-testid="experiment-tree-compare"
        onClick={onToggleSelection}
      >
        <CheckSquare className="h-3 w-3" />
        {compareLabel}
      </Button>
      {onEnterBatchMode && (
        <Button
          variant={inBatch ? 'default' : 'ghost'}
          size="sm"
          className="h-7 px-2 text-xs"
          aria-pressed={inBatch}
          data-testid="experiment-tree-batch"
          onClick={onEnterBatchMode}
          title={inBatch ? '退出批量多选' : '进入批量多选'}
        >
          {batchLabel}
        </Button>
      )}
      {selectionActive && selectedCount > 0 && onBatchDelete && (
        <Button
          variant="ghost"
          size="sm"
          className="h-7 px-2 text-xs text-destructive"
          aria-label={`批量删除 ${selectedCount} 个任务`}
          onClick={onBatchDelete}
        >
          <Trash2 className="h-3 w-3" />
          删除 ({selectedCount})
        </Button>
      )}
    </div>
  )
}
