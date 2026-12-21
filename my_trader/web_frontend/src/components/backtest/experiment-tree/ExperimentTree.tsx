import { useState, useMemo, useRef, useCallback, useEffect } from 'react'
import { useVirtualizer } from '@tanstack/react-virtual'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import { useDebounce } from '@/hooks/useDebounce'
import { LS_JOB_TAGS } from '../shared/storageKeys'
import { safeParseRecord } from '../shared/safeJsonParse'
import { buildVirtualItems } from './buildVirtualItems'
import { ExperimentTreeToolbar } from './ExperimentTreeToolbar'
import {
  ITEM_HEIGHT,
  type ExperimentTreeProps,
  type VirtualItem,
} from './experimentTreeTypes'
import type { BacktestExperiment } from '../shared/types'
import { renderVirtualItem, readLocalJobTagsMap, type JobTreeItemHandlers } from './JobTreeItem'
import { ExperimentConfirmDialogs } from './ExperimentConfirmDialogs'
import { sortJobs, type SortMode } from './sortJobs'
import { useExperimentTreeKeyboard } from './useExperimentTreeKeyboard'
import { useRemoveFromExperiment } from './useRemoveFromExperiment'

export { sortJobs, type SortMode } from './sortJobs'
export type { ExperimentTreeProps } from './experimentTreeTypes'

/**
 * 实验树装配根：排序/虚拟列表/行渲染/键盘已拆至同目录模块。
 * N-P2-1 清零：原 ~787 LOC God 组件收敛为编排层。
 */
export function ExperimentTree(props: ExperimentTreeProps) {
  const {
    jobs,
    activeJob,
    onSelectJob,
    onCompareJobs,
    onBatchDelete,
    experiments,
    onCreateExperiment,
    onDeleteExperiment,
    onCloneJob,
    onCancelJob,
    onDeleteJob,
    onBatchDeleteJobs,
    onAssignToExperiment,
  } = props
  const batchDelete = onBatchDeleteJobs ?? onBatchDelete

  // R3 (2026-07-25 实测): 搜索输入 300ms 防抖（与 Orders/Strategies/Positions 同一
  // useDebounce 标杆）——10k 任务 + 百组下逐键过滤实测 2.64s / 26 个长任务。
  const [searchInput, setSearchInput] = useState('')
  const search = useDebounce(searchInput, 300)
  const searchActive = search.trim().length > 0
  const [sortMode, setSortMode] = useState<SortMode>('created_desc')
  const [expandedFolders, setExpandedFolders] = useState<Set<string>>(new Set(['unassigned']))
  // E-P1-1: 多选权威统一到 UiStore.selectionMode（compare/batch 互斥）
  const selectionMode = useBacktestUiStore((s) => s.selectionMode)
  const setSelectionMode = useBacktestUiStore((s) => s.setSelectionMode)
  const batchSelectedIds = useBacktestUiStore((s) => s.batchSelectedIds)
  const setBatchSelectedIds = useBacktestUiStore((s) => s.setBatchSelectedIds)
  const selectionActive = selectionMode !== 'none'
  const selected = useMemo(() => new Set(batchSelectedIds), [batchSelectedIds])
  const [newExpName, setNewExpName] = useState('')
  const [showNewExpInput, setShowNewExpInput] = useState(false)
  const [deleteExpTarget, setDeleteExpTarget] = useState<BacktestExperiment | null>(null)  // I1-083 删除确认态
  const [editingTagsJobId, setEditingTagsJobId] = useState<string | null>(null)
  const [editingTags, setEditingTags] = useState<string[]>([])
  const [newTag, setNewTag] = useState('')
  const [focusedJobId, setFocusedJobId] = useState<string | null>(null)

  // 任务 9: 移出实验组（确认态/传输层/状态码分流/刷新见 useRemoveFromExperiment）
  const { isAdmin, pendingRemove, requestRemove, confirmRemove, cancelRemove } =
    useRemoveFromExperiment()

  const saveTags = useCallback((jobId: string, tags: string[]) => {
    // Q-P2-2: 损坏的 bt_tags 不得抛错阻断标签保存
    const { value, reset } = safeParseRecord(localStorage.getItem(LS_JOB_TAGS), {})
    if (reset) {
      toast.warning('标签缓存已损坏并重置')
    }
    const existing: Record<string, string[]> = {}
    for (const [k, v] of Object.entries(value)) {
      if (Array.isArray(v) && v.every((t) => typeof t === 'string')) {
        existing[k] = v
      }
    }
    existing[jobId] = tags
    localStorage.setItem(LS_JOB_TAGS, JSON.stringify(existing))
  }, [])

  const assignedIds = useMemo(() => {
    const ids = new Set<string>()
    experiments.forEach((exp) => exp.job_ids.forEach((id) => ids.add(id)))
    return ids
  }, [experiments])

  // R3: id→job 查表一次性构建，替代过滤/展开链路里的 jobs.find 线性扫描
  // （旧实现复杂度 O(组数 × 组内任务 × 总任务)，万级规模下每次击键 ~3×10⁷ 次比较）。
  const jobById = useMemo(() => new Map(jobs.map((j) => [j.job_id, j])), [jobs])

  const unassignedJobs = useMemo(
    () => jobs.filter((j) => !assignedIds.has(j.job_id)),
    [jobs, assignedIds],
  )

  const filteredUnassigned = useMemo(() => {
    if (!search) return unassignedJobs
    const q = search.toLowerCase()
    return unassignedJobs.filter(
      (j) =>
        j.job_id.toLowerCase().includes(q) ||
        j.strategy_id.toLowerCase().includes(q) ||
        j.symbol.toLowerCase().includes(q) ||
        j.start_date.includes(q) ||
        j.end_date.includes(q),
    )
  }, [unassignedJobs, search])

  const sortedUnassigned = useMemo(
    () => sortJobs(filteredUnassigned, sortMode),
    [filteredUnassigned, sortMode],
  )

  const filteredExperiments = useMemo<Array<BacktestExperiment & { matchedJobs?: string[] }>>(() => {
    if (!search) return experiments
    const q = search.toLowerCase()
    return experiments
      .map((exp) => {
        const matchedJobs = exp.job_ids.filter((id) => {
          const job = jobById.get(id)
          if (!job) return false
          return (
            job.job_id.toLowerCase().includes(q) ||
            job.strategy_id.toLowerCase().includes(q) ||
            job.symbol.toLowerCase().includes(q) ||
            job.start_date.includes(q) ||
            job.end_date.includes(q)
          )
        })
        return { ...exp, matchedJobs }
      })
      .filter((exp) => exp.name.toLowerCase().includes(q) || exp.matchedJobs.length > 0)
  }, [experiments, search, jobById])

  // R5: 搜索命中折叠组内任务时自动展开命中组（派生叠加，不改写用户手动折叠态）。
  // 旧行为：命中行被折叠组吞掉，用户只看到组名看不到任务（实测复现的可发现性缺陷）。
  const effectiveExpandedFolders = useMemo(() => {
    if (!searchActive) return expandedFolders
    const next = new Set(expandedFolders)
    next.add('unassigned')
    for (const exp of filteredExperiments) {
      if ((exp.matchedJobs?.length ?? 0) > 0) next.add(exp.id)
    }
    return next
  }, [searchActive, expandedFolders, filteredExperiments])

  function toggleFolder(key: string) {
    setExpandedFolders((prev) => {
      const next = new Set(prev)
      if (next.has(key)) next.delete(key)
      else next.add(key)
      return next
    })
  }

  const toggleSelect = useCallback((jobId: string) => {
    const prev = new Set(useBacktestUiStore.getState().batchSelectedIds)
    if (prev.has(jobId)) prev.delete(jobId)
    else prev.add(jobId)
    setBatchSelectedIds(Array.from(prev))
  }, [setBatchSelectedIds])

  const clearSelection = useCallback(() => {
    setBatchSelectedIds([])
    setSelectionMode('none')
  }, [setBatchSelectedIds, setSelectionMode])

  function handleCreateExperiment() {
    const name = newExpName.trim()
    if (!name) return
    onCreateExperiment(name)
    setNewExpName('')
    setShowNewExpInput(false)
  }

  const virtualItems = useMemo<VirtualItem[]>(
    () =>
      buildVirtualItems({
        sortedUnassigned,
        experiments,
        filteredExperiments,
        expandedFolders: effectiveExpandedFolders,
        jobById,
        sortMode,
      }),
    [effectiveExpandedFolders, sortedUnassigned, filteredExperiments, experiments, jobById, sortMode],
  )

  const parentRef = useRef<HTMLDivElement>(null)
  // eslint-disable-next-line react-hooks/incompatible-library
  const rowVirtualizer = useVirtualizer({
    count: virtualItems.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => ITEM_HEIGHT,
    // I1-086: measureElement 实测行高 —— RUNNING 进度条/标签编辑内联展开使
    // 实际行高 > 30px，固定估计导致 translateY 定位与下一行视觉重叠
    measureElement: (el) => el.getBoundingClientRect().height,
    overscan: 5,
  })

  // I1-087: 删除成功后按 jobs 变化修剪失联选择（取消路径选择保留）
  const jobIdSet = useMemo(() => new Set(jobs.map((j) => j.job_id)), [jobs])
  useEffect(() => {
    const cur = useBacktestUiStore.getState().batchSelectedIds
    const next = cur.filter((id) => jobIdSet.has(id))
    if (next.length !== cur.length) setBatchSelectedIds(next)
  }, [jobIdSet, setBatchSelectedIds])

  // C-P3-1: 移除无 onDragEnd 的 DnD 空壳（Sortable 仅视觉、无持久化）

  const itemHandlers = useMemo<JobTreeItemHandlers>(
    () => ({
      expandedFolders: effectiveExpandedFolders,
      compareMode: selectionActive,
      selected,
      activeJob,
      focusedJobId,
      experiments,
      editingTagsJobId,
      editingTags,
      newTag,
      localJobTags: readLocalJobTagsMap(),
      onToggleFolder: toggleFolder,
      onShowNewExpInput: () => setShowNewExpInput(true),
      onDeleteExperiment: (folderKey) => {
        // I1-083: 仅打开确认框，真正删除在 ConfirmDialog 确认回调
        const exp = experiments.find((e) => e.id === folderKey)
        if (exp) setDeleteExpTarget(exp)
      },
      onSelectJob,
      onSetFocusedJobId: setFocusedJobId,
      onToggleSelect: toggleSelect,
      onSetCompareMode: (active: boolean) => {
        setSelectionMode(active ? 'compare' : 'none')
      },
      onAddToCompare: (jobId) => {
        if (selectionMode === 'none') setSelectionMode('compare')
        const prev = new Set(useBacktestUiStore.getState().batchSelectedIds)
        prev.add(jobId)
        setBatchSelectedIds(Array.from(prev))
      },
      onCloneJob,
      onCancelJob,
      onDeleteJob,
      onAssignToExperiment,
      canRemoveFromExperiment: isAdmin,
      onRequestRemoveFromExperiment: (jobId, experimentId) =>
        requestRemove(jobId, experimentId, experiments),
      onStartEditTags: (jobId) => {
        // I1-080: 打开编辑时预载既有标签（旧实现编辑 B 任务残留 A 的标签即被覆盖）
        const { value } = safeParseRecord(localStorage.getItem(LS_JOB_TAGS), {})
        const existing = Array.isArray(value[jobId]) && value[jobId].every((t) => typeof t === 'string')
          ? (value[jobId] as string[])
          : []
        setEditingTags(existing)
        setEditingTagsJobId(jobId)
        setNewTag('') // I1-328 清输入缓冲
      },
      onSetNewTag: setNewTag,
      onAddEditingTag: (tag) => {
        setEditingTags((prev) => (prev.includes(tag) ? prev : [...prev, tag]))
      },
      onRemoveEditingTag: (tag) => {
        setEditingTags((prev) => prev.filter((t) => t !== tag))
      },
      onSaveTags: (jobId) => {
        saveTags(jobId, editingTags)
        setEditingTags([])
        setEditingTagsJobId(null)
      },
    }),
    [
      effectiveExpandedFolders,
      selectionActive,
      selected,
      activeJob,
      focusedJobId,
      experiments,
      editingTagsJobId,
      editingTags,
      newTag,
      onSelectJob,
      onCloneJob,
      onCancelJob,
      onDeleteJob,
      onAssignToExperiment,
      isAdmin,
      requestRemove,
      saveTags,
      toggleSelect,
      selectionMode,
      setSelectionMode,
      setBatchSelectedIds,
    ],
  )

  const renderItem = useCallback(
    (item: VirtualItem) => renderVirtualItem(item, itemHandlers),
    [itemHandlers],
  )

  const jobIdsInOrder = useMemo(
    () =>
      virtualItems
        .filter((i): i is Extract<VirtualItem, { type: 'job' }> => i.type === 'job')
        .map((i) => i.job.job_id),
    [virtualItems],
  )

  const handleTreeKeyDown = useExperimentTreeKeyboard({
    jobIdsInOrder,
    focusedJobId,
    activeJob,
    virtualItems,
    rowVirtualizer,
    compareMode: selectionActive,
    onSelectJob,
    onToggleSelect: toggleSelect,
    setFocusedJobId,
  })

  const handleToggleSelection = useCallback(() => {
    if (selectionMode === 'compare') {
      if (selected.size >= 2) {
        onCompareJobs(Array.from(selected))
        clearSelection()
      } else {
        clearSelection()
      }
    } else {
      setSelectionMode('compare')
    }
  }, [selectionMode, selected, onCompareJobs, clearSelection, setSelectionMode])

  return (
    <div className="flex h-full min-h-0 flex-col gap-3">
      <ExperimentTreeToolbar
        search={searchInput}
        onSearchChange={setSearchInput}
        sortMode={sortMode}
        onSortModeChange={setSortMode}
        selectionMode={selectionMode}
        selectedCount={selected.size}
        onToggleSelection={handleToggleSelection}
        onEnterBatchMode={() => {
          if (selectionMode === 'batch') clearSelection()
          else setSelectionMode('batch')
        }}
        onBatchDelete={
          batchDelete
            ? () => {
                // I1-087: 不在弹框前清空选择 —— 用户点「取消」后原多选应保留
                // （旧实现先清空再弹框，取消即丢失多选）；确认成功后在 jobs
                // 变化效应中修剪已删除任务的失联选择
                batchDelete(Array.from(selected))
              }
            : undefined
        }
      />

      {showNewExpInput && (
        <div className="flex items-center gap-1 px-2 pb-1">
          <Input
            className="h-6 text-xs flex-1"
            placeholder="实验名称"
            value={newExpName}
            onChange={(e) => setNewExpName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') handleCreateExperiment()
            }}
          />
          <Button size="sm" className="h-6 px-2 text-xs" onClick={handleCreateExperiment}>
            新建
          </Button>
          <Button
            variant="ghost"
            size="sm"
            className="h-6 px-2 text-xs"
            onClick={() => {
              setShowNewExpInput(false)
              setNewExpName('')
            }}
          >
            取消
          </Button>
        </div>
      )}

      <div className="flex min-h-0 flex-1 flex-col">
        <div
          ref={parentRef}
          className="min-h-0 flex-1 overflow-auto pr-2 focus:outline-none focus-visible:ring-1 focus-visible:ring-primary/50"
          role="tree"
          tabIndex={0}
          data-testid="experiment-tree"
          aria-label="实验分组与回测任务列表"
          aria-multiselectable={selectionActive ? 'true' : 'false'}
          onKeyDown={handleTreeKeyDown}
        >
          <div style={{ height: rowVirtualizer.getTotalSize(), position: 'relative' }}>
            {rowVirtualizer.getVirtualItems().map((virtualRow) => {
              const item = virtualItems[virtualRow.index]
              const content = renderItem(item)
              return (
                <div
                  key={item.key}
                  ref={rowVirtualizer.measureElement}
                  data-index={virtualRow.index}
                  style={{
                    position: 'absolute',
                    top: 0,
                    left: 0,
                    width: '100%',
                    transform: `translateY(${virtualRow.start}px)`,
                  }}
                >
                  {content}
                </div>
              )
            })}
          </div>
        </div>
      </div>

      <ExperimentConfirmDialogs
        pendingRemove={pendingRemove}
        cancelRemove={cancelRemove}
        confirmRemove={confirmRemove}
        deleteExpTarget={deleteExpTarget}
        onCancelDeleteExp={() => setDeleteExpTarget(null)}
        onConfirmDeleteExp={() => {
          if (deleteExpTarget) onDeleteExperiment(deleteExpTarget.id)
          setDeleteExpTarget(null)
        }}
      />

    </div>
  )
}
