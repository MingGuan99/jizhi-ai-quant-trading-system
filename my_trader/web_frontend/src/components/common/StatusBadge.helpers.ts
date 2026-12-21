/**
 * StatusBadge 的非组件工具 —— variant/label 映射 + 查询函数。
 * 从 ``StatusBadge.tsx`` 拆出来，让 .tsx 只导出组件以满足
 * react-refresh/only-export-components。
 */

export type BadgeVariant =
  | 'default'
  | 'secondary'
  | 'destructive'
  | 'outline'
  | 'up'
  | 'down'
  | 'warning'
  | 'success'
  | 'info'

const STATUS_TO_VARIANT: Record<string, BadgeVariant> = {
  // 订单
  NEW: 'secondary',
  SUBMITTED: 'info',
  ACCEPTED: 'info',
  PARTIALLY_FILLED: 'warning',
  FILLED: 'success',
  REJECTED: 'destructive',
  CANCELED: 'destructive',
  CANCELLED: 'destructive',
  // journal 订单状态日志（xtquant 部成部撤终态，R2F-402 接线）
  CANCELED_PARTIAL: 'warning',
  EXPIRED: 'secondary',
  // 策略
  RUNNING: 'success',
  PAUSED: 'warning',
  STOPPED: 'secondary',
  ERROR: 'destructive',
  // 任务 / 回测
  DONE: 'success',
  FAILED: 'destructive',
  PENDING: 'secondary',
  QUEUED: 'secondary',
  // 算法单常见态
  WORKING: 'info',
}

const STATUS_LABEL: Record<string, string> = {
  NEW: '新建',
  SUBMITTED: '已报',
  ACCEPTED: '已接受',
  PARTIALLY_FILLED: '部成',
  FILLED: '已成',
  REJECTED: '废单',
  CANCELED: '已撤',
  CANCELLED: '已撤',
  CANCELED_PARTIAL: '部成撤',
  EXPIRED: '过期',
  RUNNING: '运行中',
  PAUSED: '暂停',
  STOPPED: '已停止',
  ERROR: '错误',
  DONE: '已完成',
  FAILED: '失败',
  PENDING: '等待中',
  QUEUED: '排队中',
  WORKING: '工作中',
}

export function getStatusVariant(status: string): BadgeVariant {
  return STATUS_TO_VARIANT[status] ?? 'secondary'
}

export function getStatusLabel(status: string): string {
  return STATUS_LABEL[status] ?? status
}
