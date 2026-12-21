import { ConfirmDialog } from '../shared/ConfirmDialog'
import type { BacktestExperiment } from '../shared/types'

export interface ExperimentRemovePending {
  jobId: string
  experimentName: string
}

interface ExperimentConfirmDialogsProps {
  pendingRemove: ExperimentRemovePending | null
  cancelRemove: () => void
  confirmRemove: () => void
  /** I1-083: 待删除实验组（头部 X 需二次确认，旧实现一次点击即删） */
  deleteExpTarget: BacktestExperiment | null
  onCancelDeleteExp: () => void
  onConfirmDeleteExp: () => void
}

/** 实验树的两个确认对话框（移出实验组 + 删除实验组），抽离装配根控制行数。 */
export function ExperimentConfirmDialogs({
  pendingRemove,
  cancelRemove,
  confirmRemove,
  deleteExpTarget,
  onCancelDeleteExp,
  onConfirmDeleteExp,
}: ExperimentConfirmDialogsProps) {
  return (
    <>
      {/* 任务 9: 移出实验组确认 — 复用现有 ConfirmDialog 风格（非 destructive: 任务本身不删除） */}
      <ConfirmDialog
        open={pendingRemove !== null}
        onClose={cancelRemove}
        onConfirm={confirmRemove}
        title="确认移出实验组"
        description={
          pendingRemove
            ? `确定要将任务 ${pendingRemove.jobId.slice(0, 12)}… 移出实验组「${pendingRemove.experimentName}」吗？任务本身不会被删除。`
            : ''
        }
        confirmText="移出"
      />

      {/* I1-083: 删除实验组二次确认（旧实现头部 X 一次点击即删，
          分组/基线/归档组织不可恢复）。I1-330 (2026-08-17 盲核): destructive
          样式对齐其它不可恢复操作（取消任务/批量删除） */}
      <ConfirmDialog
        open={deleteExpTarget !== null}
        onClose={onCancelDeleteExp}
        onConfirm={onConfirmDeleteExp}
        destructive
        title="确认删除实验组"
        description={
          deleteExpTarget
            ? `确定要删除实验组「${deleteExpTarget.name}」吗？组内 ${deleteExpTarget.job_ids.length} 个任务本身不会被删除。`
            : ''
        }
        confirmText="删除实验组"
      />
    </>
  )
}
