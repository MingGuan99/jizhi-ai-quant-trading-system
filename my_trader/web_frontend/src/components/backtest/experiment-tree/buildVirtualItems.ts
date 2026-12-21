import type { BacktestExperiment, BacktestJob } from '../shared/types'
import { sortJobs, type SortMode } from './sortJobs'
import type { VirtualItem } from './experimentTreeTypes'

export interface BuildVirtualItemsInput {
  sortedUnassigned: BacktestJob[]
  experiments: BacktestExperiment[]
  filteredExperiments: Array<BacktestExperiment & { matchedJobs?: string[] }>
  expandedFolders: Set<string>
  /** R3: id→job 查表（替代 jobs 数组线性 find；万级规模搜索/展开的关键路径 O(1) 化） */
  jobById: Map<string, BacktestJob>
  sortMode: SortMode
}

/** 扁平化可见项为虚拟列表（纯函数，便于单测） */
export function buildVirtualItems({
  sortedUnassigned,
  experiments,
  filteredExperiments,
  expandedFolders,
  jobById,
  sortMode,
}: BuildVirtualItemsInput): VirtualItem[] {
  const items: VirtualItem[] = []

  items.push({
    type: 'header',
    key: 'h-unassigned',
    label: '未分类',
    // R5: 搜索态显示命中数（sortedUnassigned 已过滤）；非搜索态与总数相等
    count: sortedUnassigned.length,
    folderKey: 'unassigned',
  })
  if (expandedFolders.has('unassigned')) {
    if (sortedUnassigned.length === 0) {
      items.push({ type: 'empty', key: 'e-unassigned', text: '暂无任务' })
    } else {
      sortedUnassigned.forEach((job) => {
        items.push({ type: 'job', key: `j-unassigned-${job.job_id}`, job })
      })
    }
  }

  items.push({
    type: 'header',
    key: 'h-experiments',
    label: '实验',
    count: experiments.length,
    folderKey: '__experiments__',
  })
  filteredExperiments.forEach((exp) => {
    const isExpanded = expandedFolders.has(exp.id)
    // R5: 搜索态命中组自动展开（expandedFolders 为派生叠加集）且只渲染命中任务，
    // 组计数徽章同步显示命中数而非总数
    const visibleJobIds = exp.matchedJobs ?? exp.job_ids
    items.push({
      type: 'header',
      key: `h-${exp.id}`,
      label: exp.name,
      count: visibleJobIds.length,
      folderKey: exp.id,
    })
    if (isExpanded) {
      const expJobs = sortJobs(
        visibleJobIds
          .map((id) => jobById.get(id))
          .filter(Boolean) as BacktestJob[],
        sortMode,
      )
      if (expJobs.length === 0) {
        items.push({ type: 'empty', key: `e-${exp.id}`, text: '暂无任务' })
      } else {
        expJobs.forEach((job) => {
          // I1-081: key 加实验前缀 —— 一个任务可同时属于多个实验组，两实验均
          // 展开时旧 `j-${job_id}` 重复 key → React 复用错乱/焦点挂错行
          items.push({ type: 'job', key: `j-${exp.id}-${job.job_id}`, job })
        })
      }
    }
  })

  return items
}
