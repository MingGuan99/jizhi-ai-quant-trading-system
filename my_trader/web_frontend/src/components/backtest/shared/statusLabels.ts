import type { BacktestJob } from './types'

/**
 * ISS-009 修复 (2026-07-23): 任务状态中文化映射（I1-027 补 QUEUED 后为 8 态）.
 *
 * 文案与既有约定一致 (BacktestProgressPanel / JobCard / ExperimentTree):
 * 等待中/排队中/运行中/已暂停/已完成/失败/已取消/已恢复.
 * 键集合与 BacktestJob['status'] union 一一对应 (Record 全键约束, 漏键即 TS 报错).
 */
export const JOB_STATUS_LABELS: Record<BacktestJob['status'], string> = {
  PENDING: '等待中',
  QUEUED: '排队中',
  RUNNING: '运行中',
  PAUSED: '已暂停',
  DONE: '已完成',
  FAILED: '失败',
  CANCELLED: '已取消',
  RESUMED: '已恢复',
}

/** 状态 → 中文标签; 未知状态 (后端新增未同步) 回退原文, 不渲染空白. */
export function getJobStatusLabel(status: string): string {
  return JOB_STATUS_LABELS[status as BacktestJob['status']] ?? status
}
