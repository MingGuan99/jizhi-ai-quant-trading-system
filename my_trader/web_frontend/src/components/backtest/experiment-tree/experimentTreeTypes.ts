import type { BacktestJob, BacktestExperiment } from '../shared/types'

export interface ExperimentTreeProps {
  jobs: BacktestJob[]
  activeJob: string | null
  onSelectJob: (jobId: string) => void
  onCompareJobs: (jobIds: string[]) => void
  /**
   * @deprecated 请用 onBatchDeleteJobs；保留以兼容旧调用方。
   * 若两者皆传，优先 onBatchDeleteJobs。
   */
  onBatchDelete?: (jobIds: string[]) => void
  experiments: BacktestExperiment[]
  onCreateExperiment: (name: string) => void
  onDeleteExperiment: (id: string) => void
  onCloneJob: (job: BacktestJob) => void
  /** E-P3-1: 单任务取消（运行中/排队）— 优先于 onDeleteJob */
  onCancelJob?: (jobId: string) => void
  /** @deprecated 请用 onCancelJob；保留兼容 */
  onDeleteJob?: (jobId: string) => void
  /** L-36: 批量删除 (compare 模式下选中多条后触发) */
  onBatchDeleteJobs?: (jobIds: string[]) => void
  /** F-13: 任务归档 — 右键「加入实验」 */
  onAssignToExperiment?: (jobId: string, experimentId: string) => void
}

export type VirtualItem =
  | { type: 'header'; key: string; label: string; count: number; folderKey: string }
  | { type: 'job'; key: string; job: BacktestJob }
  | { type: 'empty'; key: string; text: string }

export const STATUS_MAP: Record<
  string,
  { variant: 'success' | 'info' | 'warning' | 'destructive' | 'outline'; label: string }
> = {
  DONE: { variant: 'success', label: '完成' },
  RUNNING: { variant: 'info', label: '运行中' },
  PENDING: { variant: 'warning', label: '等待' },
  QUEUED: { variant: 'warning', label: '排队中' },
  FAILED: { variant: 'destructive', label: '失败' },
  CANCELLED: { variant: 'outline', label: '已取消' },
  // I1-013 (2026-08-17): 补 PAUSED/RESUMED —— 与 statusLabels 权威源对齐，
  // 缺失时树徽章显示英文原文且 variant=secondary
  PAUSED: { variant: 'outline', label: '已暂停' },
  RESUMED: { variant: 'info', label: '已恢复' },
}

export const ITEM_HEIGHT = 30

export function resolveStatus(s: string) {
  return STATUS_MAP[s] ?? { variant: 'secondary' as const, label: s }
}
